"""Local Runtime daemon and fail-closed launch authorization."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import socket
import stat
import struct
import subprocess
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable
from pathlib import Path
from typing import Any

from ai_agent_runtime.config import RuntimeConfig
from ai_agent_runtime.domain import (
    DesiredSpec,
    LifecycleState,
    ManagementMode,
    ObservedSpecProposal,
    RolloutObservationCursor,
    RolloutObservationTarget,
    RuntimeBinding,
    UserNotificationCode,
    WrapperIdentity,
    sha256_digest,
)
from ai_agent_runtime.errors import ErrorCode, RuntimeFailureError
from ai_agent_runtime.ipc.protocol import read_frame, validate_version, versioned, write_frame
from ai_agent_runtime.process_safety import (
    file_sha256,
    proc_starttime,
    proc_uid,
    process_executable_evidence,
    profile_fingerprint,
    retire_tmux_session,
    secret_file_fingerprint,
    validate_owned_executable,
    validate_profile_path,
    validate_project_path,
    validate_secret_file,
    verify_claude_child,
    verify_codex_child,
    verify_process_executable_evidence,
    verify_wrapper_identity,
)
from ai_agent_runtime.providers import claude_code
from ai_agent_runtime.providers.codex.baseline import launch_boundary, verify_boundary
from ai_agent_runtime.providers.codex.managed_turn import (
    CodexManagedTurnTransport,
    ManagedTurnTransport,
    ManagedTurnTransportError,
)
from ai_agent_runtime.providers.codex.rollout import (
    RolloutContractError,
    RolloutRangeProof,
    RolloutSignal,
    RolloutSignalKind,
    recover_managed_turn_abort,
    recover_managed_turn_terminal,
    scan_rollout,
    validate_rollout_range_proofs,
)
from ai_agent_runtime.state.store import RuntimeStore
from ai_agent_runtime.systemd_notify import notify, watchdog_loop
from ai_agent_runtime.telegram_upstream.adapter import TelegramUpstreamAdapter
from ai_agent_runtime.telegram_upstream.correlation import (
    phase_a_correlate,
    phase_a_identity_candidates,
    phase_b_verify,
    replaced_start_state,
)
from ai_agent_runtime.telegram_upstream.session_view import (
    SessionViewError,
    discover_managed_profiles,
    project_session_transcripts,
)
from ai_agent_runtime.telegram_upstream.tmux_state import UpstreamTmuxState, read_tmux_states
from ai_agent_runtime.telegram_upstream.topic_config import (
    TopicConfigManagedConflictError,
    TopicConfigUnresolvedConflictError,
    read_topic_config,
    reconcile_managed_topic,
    reconcile_managed_topics,
)

_PEERCRED = struct.Struct("3i")
logger = logging.getLogger(__name__)

_SESSION_VIEW_REFRESH_SECONDS = 5.0
_SESSION_VIEW_PENDING = "projection pending"


def _prepare_runtime_socket(path: Path) -> None:
    """Create a private socket directory and remove only an owned stale socket."""

    parent = path.parent
    parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if parent.is_symlink():
        raise ValueError("Runtime socket directory must not be a symlink")
    parent_metadata = parent.stat()
    if not stat.S_ISDIR(parent_metadata.st_mode) or parent_metadata.st_uid != os.getuid():
        raise ValueError("Runtime socket directory ownership/type is unsafe")
    if parent_metadata.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
        raise ValueError("Runtime socket directory is group/world writable")
    os.chmod(parent, 0o700)
    try:
        metadata = path.lstat()
    except FileNotFoundError:
        return
    if stat.S_ISLNK(metadata.st_mode):
        raise ValueError("Runtime socket path must not be a symlink")
    if not stat.S_ISSOCK(metadata.st_mode) or metadata.st_uid != os.getuid():
        raise ValueError("refusing to replace non-socket or foreign Runtime socket path")
    path.unlink()


def _socket_identity(path: Path) -> tuple[int, int]:
    metadata = path.lstat()
    if not stat.S_ISSOCK(metadata.st_mode) or metadata.st_uid != os.getuid():
        raise ValueError("created Runtime socket ownership/type is unsafe")
    return metadata.st_dev, metadata.st_ino


def _unlink_runtime_socket(path: Path, identity: tuple[int, int]) -> None:
    """Remove the daemon's own socket only if the path still names that inode."""

    try:
        metadata = path.lstat()
    except FileNotFoundError:
        return
    if (
        stat.S_ISSOCK(metadata.st_mode)
        and metadata.st_uid == os.getuid()
        and (metadata.st_dev, metadata.st_ino) == identity
    ):
        path.unlink()


class RuntimeServer:
    def __init__(
        self,
        config: RuntimeConfig,
        *,
        phase_b_timeout: float = 45.0,
        identity_verifier: Callable[[WrapperIdentity], None] = verify_wrapper_identity,
        child_verifier: Callable[..., dict[str, object]] = verify_codex_child,
        claude_child_verifier: Callable[..., dict[str, object]] = verify_claude_child,
        retirement_executor: Callable[[WrapperIdentity], None] = retire_tmux_session,
        turn_transport: ManagedTurnTransport | None = None,
        claude_turn_transport: ManagedTurnTransport | None = None,
        evidence_interval: float = 1.0,
    ) -> None:
        self.config = config
        self.phase_b_timeout = phase_b_timeout
        self.store = RuntimeStore(config.database_path)
        self.boot_id = str(uuid.uuid4())
        self.identity_verifier = identity_verifier
        self.child_verifier = child_verifier
        self.claude_child_verifier = claude_child_verifier
        self.retirement_executor = retirement_executor
        self.turn_transport = turn_transport or CodexManagedTurnTransport(
            tmux_tmpdir=config.effective_tmux_tmpdir
        )
        self.claude_turn_transport = claude_turn_transport or claude_code.ClaudeChannelTransport(
            tmux_tmpdir=config.effective_tmux_tmpdir
        )
        self.evidence_interval = evidence_interval
        self._results: OrderedDict[str, tuple[str, dict[str, Any]]] = OrderedDict()
        self._session_view_error: str | None = (
            _SESSION_VIEW_PENDING if config.sessions_view_root is not None else None
        )
        self._session_view_lock = asyncio.Lock()
        self._rollout_observer_faults: set[str] = set()
        self._claude_observed: dict[str, tuple[int, int, int, int]] = {}
        self._managed_turn_locks: dict[str, asyncio.Lock] = {}
        self._unknown_recovery_sizes: dict[str, int] = {}
        self._stopped_recovery_sizes: dict[str, int] = {}

    def _profile_reference(self, spec: DesiredSpec) -> tuple[Path, str]:
        if spec.provider == "codex":
            profile = validate_profile_path(
                self.config.profiles_root / spec.account_profile,
                root=self.config.profiles_root,
            )
            return profile, profile_fingerprint(profile)
        if spec.provider == "claude_code":
            if spec.account_profile != "deepseek_default":
                raise RuntimeFailureError(ErrorCode.UNSAFE_PROFILE, "unknown DeepSeek profile")
            credential = validate_secret_file(self.config.deepseek_api_key_path)
            return credential, secret_file_fingerprint(credential)
        raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "unsupported managed provider")

    async def serve(self) -> None:
        self._refresh_effective_profile_attestations_once()
        _prepare_runtime_socket(self.config.socket_path)
        server = await asyncio.start_unix_server(self._handle, path=self.config.socket_path)
        os.chmod(self.config.socket_path, 0o600)
        socket_identity = _socket_identity(self.config.socket_path)
        watchdog = asyncio.create_task(watchdog_loop())
        reconciler = asyncio.create_task(self._reconcile_topic_config_loop())
        wrapper_reaper = asyncio.create_task(self._reap_absent_wrappers_loop())
        evidence_collector = asyncio.create_task(self._collect_applied_evidence_loop())
        rollout_observer = asyncio.create_task(self._observe_codex_rollouts_loop())
        session_view = asyncio.create_task(self._session_view_loop())
        channel_input_dispatcher = asyncio.create_task(self._dispatch_channel_inputs_loop())
        retirement = (
            asyncio.create_task(self._retire_pending_loop())
            if self.config.retirement_enabled
            else None
        )
        notify("READY=1")
        try:
            async with server:
                await server.serve_forever()
        finally:
            notify("STOPPING=1")
            watchdog.cancel()
            reconciler.cancel()
            wrapper_reaper.cancel()
            evidence_collector.cancel()
            rollout_observer.cancel()
            session_view.cancel()
            channel_input_dispatcher.cancel()
            if retirement is not None:
                retirement.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await watchdog
            with contextlib.suppress(asyncio.CancelledError):
                await reconciler
            with contextlib.suppress(asyncio.CancelledError):
                await wrapper_reaper
            with contextlib.suppress(asyncio.CancelledError):
                await evidence_collector
            with contextlib.suppress(asyncio.CancelledError):
                await rollout_observer
            with contextlib.suppress(asyncio.CancelledError):
                await session_view
            with contextlib.suppress(asyncio.CancelledError):
                await channel_input_dispatcher
            if retirement is not None:
                with contextlib.suppress(asyncio.CancelledError):
                    await retirement
            _unlink_runtime_socket(self.config.socket_path, socket_identity)
            self.store.close()

    def _refresh_effective_profile_attestations_once(self) -> None:
        """Migrate verified local profile identities to the stable v2 format."""

        for (
            binding_id,
            spec_digest,
            codex_home,
            previous,
        ) in self.store.effective_profile_attestations():
            effective = self.store.get_effective_spec(binding_id)
            if effective is None:
                continue
            spec, _profile, _fingerprint = effective
            if spec.provider == "codex":
                safe_home = validate_profile_path(codex_home, root=self.config.profiles_root)
                current = profile_fingerprint(safe_home)
            elif spec.provider == "claude_code":
                safe_home = validate_secret_file(codex_home)
                current = secret_file_fingerprint(safe_home)
            else:
                raise RuntimeFailureError(ErrorCode.UNSAFE_PROFILE, "unsupported provider profile")
            if current == previous:
                continue
            if not (
                previous.startswith("sha256:")
                or previous.startswith("profile-v2:sha256:")
                or previous.startswith("secret-v1:sha256:")
            ):
                raise RuntimeFailureError(
                    ErrorCode.UNSAFE_PROFILE,
                    f"unsupported profile attestation for binding {binding_id}",
                )
            if not self.store.refresh_effective_profile_fingerprint(
                binding_id=binding_id,
                spec_digest=spec_digest,
                codex_home=safe_home,
                previous_fingerprint=previous,
                profile_fingerprint=current,
            ):
                raise RuntimeFailureError(
                    ErrorCode.AMBIGUOUS,
                    f"profile attestation changed concurrently for binding {binding_id}",
                )

    async def _handle(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        request_id = "unknown"
        try:
            peer_pid, peer_uid = self._validate_peer(writer)
            payload = await read_frame(reader)
            validate_version(payload)
            request_id = _required_str(payload, "request_id")
            action = _required_str(payload, "action")
            request_digest = sha256_digest(payload)
            dynamic_action = action in {
                "heartbeat",
                "control_plane_heartbeat",
                "status",
                "binding_status",
                "binding_attestation",
                "turn_status",
                "channel_input_status",
                "submit_channel_input",
                "stop_turn",
                "prepare_dispatch",
                "outbox_pull",
            }
            if not dynamic_action:
                cached_memory = self._results.get(request_id)
                if cached_memory is not None:
                    cached_digest, cached_response = cached_memory
                    if cached_digest != request_digest:
                        raise RuntimeFailureError(
                            ErrorCode.INVALID_REQUEST,
                            "request_id replayed with different payload",
                        )
                    await write_frame(writer, cached_response)
                    return
                cached_durable = self.store.get_request_result(request_id, request_digest)
                if cached_durable is not None:
                    cached_response = dict(cached_durable)
                    cached_response["daemon_boot_id"] = self.boot_id
                    await write_frame(writer, cached_response)
                    return
            if action == "register":
                response = await self._register(request_id, payload, peer_pid, peer_uid)
            elif action == "verify_started":
                response = await self._verify_started(request_id, payload, peer_pid, peer_uid)
            elif action == "child_exited":
                response = self._child_exited(request_id, payload, peer_pid, peer_uid)
            elif action == "heartbeat":
                response = self._heartbeat(request_id, payload, peer_pid, peer_uid)
            elif action == "control_plane_heartbeat":
                response = self._control_plane_heartbeat(request_id, payload)
            elif action == "status":
                response = self._status(request_id)
            elif action == "binding_status":
                response = self._binding_status(request_id, payload)
            elif action == "binding_attestation":
                response = self._binding_attestation(request_id, payload)
            elif action == "submit_turn":
                response = await self._submit_turn(request_id, payload)
            elif action == "submit_channel_input":
                response = await self._submit_channel_input(request_id, payload)
            elif action == "turn_status":
                response = self._turn_status(request_id, payload)
            elif action == "channel_input_status":
                response = self._channel_input_status(request_id, payload)
            elif action == "stop_turn":
                response = await self._stop_turn(request_id, payload)
            elif action == "prepare_dispatch":
                response = self._prepare_dispatch(request_id, payload)
            elif action == "apply_binding":
                response = self._apply_binding(request_id, payload)
            elif action == "apply_snapshot":
                response = self._apply_snapshot(request_id, payload)
            elif action == "outbox_pull":
                limit = payload.get("limit", 50)
                if not isinstance(limit, int):
                    raise RuntimeFailureError(
                        ErrorCode.INVALID_REQUEST, "outbox limit must be an integer"
                    )
                response = self._ok(
                    request_id,
                    events=self.store.claim_outbox(limit=limit),
                )
            elif action == "outbox_ack":
                self.store.acknowledge_outbox(
                    _required_str(payload, "event_id"),
                    _required_str(payload, "ack_state"),
                )
                response = self._ok(request_id, acknowledged=True)
            else:
                raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, f"unknown action: {action}")
            if not dynamic_action:
                self._cache(request_id, request_digest, response, durable=True)
            await write_frame(writer, response)
        except (ConnectionError, TimeoutError, asyncio.IncompleteReadError):
            # The peer may have timed out or disconnected while a response was
            # being prepared. There is no recipient for an error frame; trying
            # to write one only creates another broken-pipe exception.
            pass
        except RuntimeFailureError as exc:
            with contextlib.suppress(ConnectionError, TimeoutError):
                await write_frame(writer, self._error(request_id, exc.code, exc.detail))
        except (ValueError, KeyError, OSError) as exc:
            with contextlib.suppress(ConnectionError, TimeoutError):
                await write_frame(
                    writer,
                    self._error(request_id, ErrorCode.INVALID_REQUEST, str(exc)),
                )
        finally:
            writer.close()
            with contextlib.suppress(ConnectionError, OSError):
                await writer.wait_closed()

    def _validate_peer(self, writer: asyncio.StreamWriter) -> tuple[int, int]:
        transport_socket = writer.get_extra_info("socket")
        if transport_socket is None:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "missing peer socket")
        raw = transport_socket.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, _PEERCRED.size)
        _pid, uid, _gid = _PEERCRED.unpack(raw)
        if uid != os.getuid():
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "Unix peer UID mismatch")
        return _pid, uid

    async def _register(
        self,
        request_id: str,
        payload: dict[str, Any],
        peer_pid: int,
        peer_uid: int,
    ) -> dict[str, Any]:
        if payload.get("agent_instance_id") != self.config.agent_instance_id:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "AgentInstance namespace mismatch")
        provider = payload.get("provider_hint", "codex")
        if provider not in {"codex", "claude_code"}:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "unsupported provider hint")
        identity = _identity(payload)
        _verify_claimed_peer(identity, peer_pid=peer_pid, peer_uid=peer_uid)
        self.identity_verifier(identity)
        wrapper_executable = process_executable_evidence(identity.pid)
        config_snapshot = read_topic_config(self.config.topic_config_path)
        state_snapshot = read_tmux_states(self.config.tmux_state_path)
        bindings = self.store.list_bindings(self.config.agent_instance_id)
        resume_session_id = payload.get("resume_session_id")
        if resume_session_id is not None and (
            not isinstance(resume_session_id, str) or not resume_session_id
        ):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "invalid resume session id")
        try:
            binding = phase_a_correlate(
                identity=identity,
                bindings=bindings,
                topic_config=config_snapshot,
                resume_session_id=resume_session_id,
                states=state_snapshot,
                provider=provider,
            )
        except RuntimeFailureError as exc:
            candidates = phase_a_identity_candidates(
                identity=identity,
                bindings=bindings,
                resume_session_id=resume_session_id,
                states=state_snapshot,
                provider=provider,
            )
            if exc.code is ErrorCode.UNSUPPORTED_CODEX_SUBPROCESS and len(candidates) == 1:
                self.store.enqueue_user_notification(
                    code=UserNotificationCode.UNSUPPORTED_CODEX_SUBPROCESS,
                    binding=candidates[0],
                    event_ref=config_snapshot.digest,
                )
            raise
        if not binding.configured:
            self.store.enqueue_user_notification(
                code=UserNotificationCode.ONBOARDING_REQUIRED,
                binding=binding,
                event_ref=config_snapshot.digest,
            )
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "binding is not configured")
        effective = self.store.get_launch_spec(binding.binding_id)
        if effective is None:
            raise RuntimeFailureError(
                ErrorCode.UNKNOWN_BINDING, "binding has no verified local spec"
            )
        spec, codex_home, profile_fingerprint = effective
        if spec.provider != provider:
            raise RuntimeFailureError(
                ErrorCode.UNKNOWN_BINDING, "wrapper provider differs from desired provider"
            )
        if spec.agent_instance_id != self.config.agent_instance_id:
            raise RuntimeFailureError(
                ErrorCode.UNKNOWN_BINDING, "effective spec namespace mismatch"
            )
        if resume_session_id is not None:
            owner = self.store.session_owner(resume_session_id)
            if owner != (binding.binding_id, spec.account_profile):
                self.store.enqueue_user_notification(
                    code=UserNotificationCode.RESUME_BINDING_MISMATCH,
                    binding=binding,
                    event_ref=resume_session_id,
                )
                raise RuntimeFailureError(
                    ErrorCode.RESUME_BINDING_MISMATCH,
                    "session does not belong to this binding and account",
                )
        if provider == "codex":
            real_binary = validate_owned_executable(self.config.real_codex)
            real_digest = file_sha256(real_binary)
            if real_digest != self.config.real_codex_sha256:
                raise RuntimeFailureError(
                    ErrorCode.UNSAFE_BINARY,
                    "real Codex digest differs from qualified release tuple",
                )
            safe_profile = validate_profile_path(codex_home, root=self.config.profiles_root)
            try:
                await self._project_session_view()
            except (OSError, ValueError, SessionViewError) as exc:
                self._session_view_error = f"{type(exc).__name__}: {exc}"
                raise RuntimeFailureError(
                    ErrorCode.SESSION_VIEW_UNAVAILABLE,
                    f"qualified upstream transcript view is unavailable: {exc}",
                ) from exc
        else:
            if spec.account_profile != "deepseek_default":
                raise RuntimeFailureError(ErrorCode.UNSAFE_PROFILE, "unknown DeepSeek profile")
            if not self.config.real_claude_version or not self.config.real_claude_sha256:
                raise RuntimeFailureError(
                    ErrorCode.UNSAFE_BINARY, "Claude Code release is not configured"
                )
            real_binary = validate_owned_executable(self.config.real_claude)
            real_digest = file_sha256(real_binary)
            if real_digest != self.config.real_claude_sha256:
                raise RuntimeFailureError(
                    ErrorCode.UNSAFE_BINARY, "real Claude digest differs from configured release"
                )
            safe_profile = validate_secret_file(codex_home)
        instance_id = str(uuid.uuid4())
        launch_context: dict[str, object] = {
            "wrapper_identity": {
                "pid": identity.pid,
                "starttime": identity.starttime,
                "uid": identity.uid,
                "executable": wrapper_executable,
            },
            "desired": {
                "binding_id": spec.binding_id,
                "agent_instance_id": spec.agent_instance_id,
                "project_id": spec.project_id,
                "canonical_cwd": spec.canonical_cwd,
                "provider": spec.provider,
                "account_profile": spec.account_profile,
                "model": spec.model,
                "reasoning_effort": spec.reasoning_effort,
                "generation_id": spec.generation_id,
                "revision": spec.revision,
                "spec_digest": spec.spec_digest,
            },
            "profile_fingerprint": profile_fingerprint,
        }
        if provider == "codex":
            launch_context.update(
                {
                    "codex_home": str(safe_profile),
                    "real_codex": str(real_binary),
                    "real_codex_version": self.config.real_codex_version,
                    "real_codex_sha256": real_digest,
                }
            )
        else:
            launch_context.update(
                {
                    "credential_path": str(safe_profile),
                    "real_claude": str(real_binary),
                    "real_claude_version": self.config.real_claude_version,
                    "real_claude_sha256": real_digest,
                    "deepseek_api_base_url": self.config.deepseek_api_base_url,
                    "claude_config_dir": str(self.config.claude_config_root / spec.account_profile),
                }
            )
        if provider == "codex":
            launch_context["observation_scope"] = "new"
            if resume_session_id is not None:
                try:
                    source = self.store.session_rollout(resume_session_id)
                    launch_context["resume_boundary"] = launch_boundary(*source, resume_session_id)
                    launch_context["observation_scope"] = "resume"
                except (ValueError, OSError) as exc:
                    raise RuntimeFailureError(
                        ErrorCode.RESUME_BINDING_MISMATCH,
                        "cannot pin resume transcript before launch",
                    ) from exc
        if resume_session_id is None:
            previous = replaced_start_state(
                binding=binding,
                identity=identity,
                states=state_snapshot,
                provider=provider,
            )
            if previous is not None:
                launch_context["replaced_session_id"] = previous.session_id
        self.store.record_instance(
            instance_id=instance_id,
            binding_id=binding.binding_id,
            wrapper_pid=identity.pid,
            wrapper_starttime=identity.starttime,
            child_pid=None,
            child_starttime=None,
            tmux_session=identity.tmux_session,
            tmux_pane=identity.tmux_pane,
            lifecycle=LifecycleState.PROVISIONAL_STARTING,
            applied_digest=None,
            launch_spec=launch_context,
            daemon_boot_id=self.boot_id,
            connection_generation=0,
        )
        response = self._ok(
            request_id,
            instance_id=instance_id,
            binding_id=binding.binding_id,
            spec={
                "generation_id": spec.generation_id,
                "revision": spec.revision,
                "spec_digest": spec.spec_digest,
                "account_profile": spec.account_profile,
                "model": spec.model,
                "reasoning_effort": spec.reasoning_effort,
                "profile_fingerprint": profile_fingerprint,
            },
        )
        response_spec = response["spec"]
        assert isinstance(response_spec, dict)
        if provider == "codex":
            response_spec.update(
                {
                    "codex_home": str(safe_profile),
                    "real_codex": str(real_binary),
                    "real_codex_version": self.config.real_codex_version,
                    "real_codex_sha256": real_digest,
                }
            )
        else:
            response_spec.update(
                {
                    "credential_path": str(safe_profile),
                    "real_claude": str(real_binary),
                    "real_claude_version": self.config.real_claude_version,
                    "real_claude_sha256": real_digest,
                    "deepseek_api_base_url": self.config.deepseek_api_base_url,
                    "claude_config_dir": str(self.config.claude_config_root / spec.account_profile),
                }
            )
        return response

    def _apply_binding(self, request_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        raw_binding = payload.get("binding")
        raw_desired = payload.get("desired")
        if not isinstance(raw_binding, dict) or not isinstance(raw_desired, dict):
            raise RuntimeFailureError(
                ErrorCode.INVALID_REQUEST,
                "binding and desired objects are required",
            )
        agent_instance_id = _required_str(raw_binding, "agent_instance_id")
        if agent_instance_id != self.config.agent_instance_id:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "AgentInstance mismatch")
        chat_id = _required_int(raw_binding, "chat_id")
        if chat_id != self.config.forum_chat_id:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "forum chat mismatch")
        thread_id = _required_int(raw_binding, "thread_id")
        if thread_id <= 0:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "thread_id must be positive")
        binding_id = _required_str(raw_binding, "binding_id")
        project_id = _required_str(raw_binding, "project_id")
        requested_cwd = validate_project_path(
            Path(_required_str(raw_binding, "canonical_cwd")),
            allowed_roots=self.config.allowed_project_roots,
        )
        if raw_desired.get("binding_id") != binding_id:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "desired binding_id mismatch")
        spec = _desired_spec(raw_desired)
        if spec.agent_instance_id != agent_instance_id:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "desired AgentInstance mismatch")
        if spec.project_id != project_id or Path(spec.canonical_cwd) != requested_cwd:
            raise RuntimeFailureError(
                ErrorCode.INVALID_REQUEST, "desired project identity mismatch"
            )
        if spec.provider not in {"codex", "claude_code"}:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "unsupported managed provider")
        existing_binding = self.store.get_binding(binding_id)
        if existing_binding is not None:
            if (
                existing_binding.agent_instance_id != agent_instance_id
                or existing_binding.chat_id != chat_id
                or existing_binding.thread_id != thread_id
                or existing_binding.project_id != project_id
            ):
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "binding identity is immutable",
                )
            if Path(existing_binding.canonical_cwd) != requested_cwd:
                raise RuntimeFailureError(
                    ErrorCode.PROJECT_RELOCATION_REQUIRED,
                    "project path change requires explicit relocation",
                )
        for known in self.store.list_bindings(agent_instance_id):
            if (
                known.chat_id == chat_id
                and known.thread_id == thread_id
                and known.binding_id != binding_id
            ):
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "Telegram topic is already assigned to another binding",
                )
        try:
            self.store.validate_effective_spec_update(spec)
        except ValueError as exc:
            code = (
                ErrorCode.GENERATION_RECONCILE_REQUIRED
                if "generation" in str(exc)
                else ErrorCode.INVALID_REQUEST
            )
            raise RuntimeFailureError(code, str(exc)) from exc
        profile_name = spec.account_profile
        if (
            not profile_name
            or profile_name in {".", ".."}
            or Path(profile_name).name != profile_name
        ):
            raise RuntimeFailureError(ErrorCode.UNSAFE_PROFILE, "invalid account profile name")
        codex_home, fingerprint = self._profile_reference(spec)
        adapter = TelegramUpstreamAdapter(
            self.config.upstream_sha,
            self.config.tmux_session_prefix,
        )
        expected_session = adapter.expected_session_name(
            chat_id=chat_id,
            thread_id=thread_id,
        )
        snapshot = None
        for _ in range(3):
            before = read_topic_config(self.config.topic_config_path)
            current_entry = before.topic(thread_id)
            if existing_binding is not None:
                previous_effective = self.store.get_effective_spec(binding_id)
                previous_engine = (
                    "claude"
                    if previous_effective is not None
                    and previous_effective[0].provider == "claude_code"
                    else "codex"
                )
                if (
                    previous_effective is None
                    or current_entry is None
                    or not current_entry.is_managed_candidate
                    or current_entry.engine != previous_engine
                ):
                    raise RuntimeFailureError(
                        ErrorCode.CONFIG_DRIFT,
                        "existing binding provider state drifted; "
                        "CUS will not restore it implicitly",
                    )
            try:
                snapshot = reconcile_managed_topic(
                    self.config.topic_config_path,
                    thread_id=thread_id,
                    cwd=str(requested_cwd),
                    expected_digest=before.digest,
                    backup_dir=self.config.state_dir / "topic-config-backups",
                    provider=spec.provider,
                )
                break
            except KeyError as exc:
                raise RuntimeFailureError(ErrorCode.CONFIG_DRIFT, str(exc)) from exc
            except (TopicConfigManagedConflictError, TopicConfigUnresolvedConflictError) as exc:
                raise RuntimeFailureError(ErrorCode.CONFIG_DRIFT, str(exc)) from exc
            except RuntimeError:
                continue
        if snapshot is None:
            raise RuntimeFailureError(
                ErrorCode.CONFIG_DRIFT,
                "topic_config changed during all reconciliation attempts",
            )
        binding = RuntimeBinding(
            binding_id=binding_id,
            agent_instance_id=agent_instance_id,
            chat_id=chat_id,
            thread_id=thread_id,
            project_id=project_id,
            canonical_cwd=str(requested_cwd),
            expected_tmux_session=expected_session,
            configured=True,
            config_digest=snapshot.digest,
            management_mode=ManagementMode.MANAGED,
        )
        self.store.upsert_binding(binding)
        self.store.put_effective_spec(
            spec,
            codex_home=codex_home,
            profile_fingerprint=fingerprint,
        )
        self.store.mark_control_plane_sync(agent_instance_id)
        return self._ok(
            request_id,
            binding_id=binding_id,
            config_digest=snapshot.digest,
            local_effective={
                "generation_id": spec.generation_id,
                "revision": spec.revision,
                "spec_digest": spec.spec_digest,
                "profile_fingerprint": fingerprint,
            },
        )

    def _apply_snapshot(self, request_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        agent_instance_id = _required_str(payload, "agent_instance_id")
        if agent_instance_id != self.config.agent_instance_id:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "AgentInstance mismatch")
        generation_id = _required_str(payload, "generation_id")
        snapshot_digest = _required_str(payload, "snapshot_digest")
        raw_items = payload.get("bindings")
        unmanaged_present = "unmanaged_bindings" in payload
        raw_unmanaged = payload.get("unmanaged_bindings", [])
        raw_retired = payload.get("retired_binding_ids", [])
        relocations_present = "project_relocations" in payload
        raw_relocations = payload.get("project_relocations", [])
        if (
            not isinstance(raw_items, list)
            or not isinstance(raw_unmanaged, list)
            or not isinstance(raw_retired, list)
            or not isinstance(raw_relocations, list)
        ):
            raise RuntimeFailureError(
                ErrorCode.INVALID_REQUEST,
                "snapshot binding, retirement and relocation fields must be arrays",
            )
        if (
            len(raw_items) + len(raw_unmanaged) > 1000
            or len(raw_retired) > 1000
            or len(raw_relocations) > 1000
        ):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "snapshot is too large")
        if any(not isinstance(value, str) or not value for value in raw_retired):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "invalid retired binding id")
        retired = frozenset(raw_retired)
        if len(retired) != len(raw_retired):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "duplicate retired binding id")
        relocations = self._validate_project_relocations(raw_relocations)
        relocations_by_project = {
            str(relocation["project_id"]): relocation for relocation in relocations
        }
        normalized_items: list[dict[str, Any]] = []
        normalized_unmanaged: list[dict[str, Any]] = []
        prepared: list[tuple[RuntimeBinding, DesiredSpec, Path, str]] = []
        managed_topics: dict[int, str] = {}
        managed_providers: dict[int, str] = {}
        binding_ids: set[str] = set()
        tmux_sessions: set[str] = set()
        for raw_item in raw_items:
            if not isinstance(raw_item, dict):
                raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "snapshot item must be object")
            raw_binding = raw_item.get("binding")
            raw_desired = raw_item.get("desired")
            if not isinstance(raw_binding, dict) or not isinstance(raw_desired, dict):
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "snapshot item requires binding and desired objects",
                )
            binding, spec, codex_home, fingerprint = self._validate_snapshot_item(
                raw_binding,
                raw_desired,
                generation_id=generation_id,
                relocations_by_project=relocations_by_project,
            )
            if binding.thread_id in managed_topics:
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "snapshot contains duplicate Telegram topic",
                )
            if binding.binding_id in binding_ids or binding.expected_tmux_session in tmux_sessions:
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "snapshot contains duplicate binding or tmux identity",
                )
            binding_ids.add(binding.binding_id)
            tmux_sessions.add(binding.expected_tmux_session)
            managed_topics[binding.thread_id] = binding.canonical_cwd
            managed_providers[binding.thread_id] = spec.provider
            prepared.append((binding, spec, codex_home, fingerprint))
            normalized_items.append({"binding": raw_binding, "desired": raw_desired})

        for raw_item in raw_unmanaged:
            if not isinstance(raw_item, dict):
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "unmanaged snapshot item must be object",
                )
            raw_binding = raw_item.get("binding")
            raw_desired = raw_item.get("desired")
            if not isinstance(raw_binding, dict) or not isinstance(raw_desired, dict):
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "unmanaged snapshot item requires binding and desired objects",
                )
            binding, spec, codex_home, fingerprint = self._validate_snapshot_item(
                raw_binding,
                raw_desired,
                generation_id=generation_id,
                relocations_by_project=relocations_by_project,
            )
            if binding.binding_id in binding_ids or binding.expected_tmux_session in tmux_sessions:
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "snapshot contains duplicate binding or tmux identity",
                )
            if binding.thread_id in managed_topics:
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "snapshot contains duplicate Telegram topic",
                )
            binding_ids.add(binding.binding_id)
            tmux_sessions.add(binding.expected_tmux_session)
            prepared.append(
                (
                    RuntimeBinding(
                        binding_id=binding.binding_id,
                        agent_instance_id=binding.agent_instance_id,
                        chat_id=binding.chat_id,
                        thread_id=binding.thread_id,
                        project_id=binding.project_id,
                        canonical_cwd=binding.canonical_cwd,
                        expected_tmux_session=binding.expected_tmux_session,
                        configured=True,
                        management_mode=ManagementMode.UNMANAGED,
                    ),
                    spec,
                    codex_home,
                    fingerprint,
                )
            )
            normalized_unmanaged.append({"binding": raw_binding, "desired": raw_desired})

        prepared_by_id = {
            binding.binding_id: (binding, spec) for binding, spec, _home, _fingerprint in prepared
        }
        for relocation in relocations:
            relocation_binding_ids = relocation["binding_ids"]
            assert isinstance(relocation_binding_ids, list)
            new_cwd = str(relocation["new_canonical_cwd"])
            for binding_id in relocation_binding_ids:
                relocated = prepared_by_id.get(binding_id)
                if relocated is None or (
                    relocated[0].canonical_cwd != new_cwd or relocated[1].canonical_cwd != new_cwd
                ):
                    raise RuntimeFailureError(
                        ErrorCode.INVALID_REQUEST,
                        "project relocation snapshot does not apply the new path",
                    )

        digest_material = {
            "agent_instance_id": agent_instance_id,
            "generation_id": generation_id,
            "bindings": sorted(
                normalized_items,
                key=lambda item: str(item["binding"].get("binding_id", "")),
            ),
            "retired_binding_ids": sorted(retired),
        }
        if unmanaged_present:
            digest_material["unmanaged_bindings"] = sorted(
                normalized_unmanaged,
                key=lambda item: str(item["binding"].get("binding_id", "")),
            )
        if relocations_present:
            digest_material["project_relocations"] = sorted(
                relocations,
                key=lambda item: str(item["relocation_id"]),
            )
        if snapshot_digest != sha256_digest(digest_material):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "snapshot digest mismatch")

        known_ids = {
            binding.binding_id
            for binding in self.store.list_bindings(self.config.agent_instance_id)
        }
        active_ids = {binding.binding_id for binding, _spec, _home, _fp in prepared}
        if retired - known_ids:
            raise RuntimeFailureError(
                ErrorCode.INVALID_REQUEST,
                "snapshot retires an unknown binding",
            )
        if active_ids & retired:
            raise RuntimeFailureError(
                ErrorCode.INVALID_REQUEST,
                "binding cannot be active and retired in the same snapshot",
            )
        if known_ids - active_ids - retired:
            raise RuntimeFailureError(
                ErrorCode.INVALID_REQUEST,
                "snapshot omits existing bindings without explicit retirement",
            )
        for known in self.store.list_bindings(self.config.agent_instance_id):
            collision = next(
                (
                    binding
                    for binding, _spec, _home, _fp in prepared
                    if binding.binding_id != known.binding_id
                    and (
                        binding.thread_id == known.thread_id
                        or binding.expected_tmux_session == known.expected_tmux_session
                    )
                ),
                None,
            )
            if collision is not None:
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "snapshot reuses an existing topic or tmux identity",
                )
        if self.store.namespace_generation(agent_instance_id) == generation_id:
            try:
                for _binding, spec, _home, _fingerprint in prepared:
                    self.store.validate_effective_spec_update(spec)
            except ValueError as exc:
                raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, str(exc)) from exc

        snapshot = read_topic_config(self.config.topic_config_path)
        for binding, _spec, _home, _fingerprint in prepared:
            if binding.management_mode != ManagementMode.UNMANAGED:
                continue
            entry = snapshot.topic(binding.thread_id)
            if entry is None:
                raise RuntimeFailureError(
                    ErrorCode.CONFIG_DRIFT,
                    "unmanaged binding topic is absent",
                )
            if entry.is_managed_candidate:
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "managed provider topic cannot be imported as unmanaged",
                )
            if (
                entry.cwd is None
                or Path(entry.cwd).resolve() != Path(binding.canonical_cwd).resolve()
            ):
                raise RuntimeFailureError(
                    ErrorCode.CONFIG_DRIFT,
                    "unmanaged binding cwd differs from topic config",
                )
        if managed_topics:
            for _ in range(3):
                for binding, _spec, _home, _fingerprint in prepared:
                    existing = self.store.get_binding(binding.binding_id)
                    if existing is None or binding.management_mode == ManagementMode.UNMANAGED:
                        continue
                    entry = snapshot.topic(binding.thread_id)
                    if entry is None or not entry.is_managed_candidate:
                        raise RuntimeFailureError(
                            ErrorCode.CONFIG_DRIFT,
                            "existing binding left codex+tmux; "
                            "CUS snapshot will not restore it implicitly",
                        )
                try:
                    snapshot = reconcile_managed_topics(
                        self.config.topic_config_path,
                        managed_topics=managed_topics,
                        expected_digest=snapshot.digest,
                        backup_dir=self.config.state_dir / "topic-config-backups",
                        providers=managed_providers,
                    )
                    break
                except KeyError as exc:
                    raise RuntimeFailureError(ErrorCode.CONFIG_DRIFT, str(exc)) from exc
                except (TopicConfigManagedConflictError, TopicConfigUnresolvedConflictError) as exc:
                    raise RuntimeFailureError(ErrorCode.CONFIG_DRIFT, str(exc)) from exc
                except RuntimeError:
                    snapshot = read_topic_config(self.config.topic_config_path)
            else:
                raise RuntimeFailureError(
                    ErrorCode.CONFIG_DRIFT,
                    "topic_config changed during all snapshot reconciliation attempts",
                )
        finalized = tuple(
            (
                RuntimeBinding(
                    binding_id=binding.binding_id,
                    agent_instance_id=binding.agent_instance_id,
                    chat_id=binding.chat_id,
                    thread_id=binding.thread_id,
                    project_id=binding.project_id,
                    canonical_cwd=binding.canonical_cwd,
                    expected_tmux_session=binding.expected_tmux_session,
                    configured=True,
                    config_digest=snapshot.digest,
                    management_mode=binding.management_mode,
                ),
                spec,
                codex_home,
                fingerprint,
            )
            for binding, spec, codex_home, fingerprint in prepared
        )
        try:
            self.store.apply_authoritative_snapshot(
                agent_instance_id=agent_instance_id,
                generation_id=generation_id,
                snapshot_digest=snapshot_digest,
                updates=finalized,
                retired_binding_ids=retired,
                project_relocations=tuple(relocations),
            )
        except ValueError as exc:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, str(exc)) from exc
        self.store.mark_control_plane_sync(agent_instance_id)
        return self._ok(
            request_id,
            agent_instance_id=agent_instance_id,
            generation_id=generation_id,
            snapshot_digest=snapshot_digest,
            applied_bindings=sorted(
                binding.binding_id
                for binding, _spec, _home, _fingerprint in finalized
                if binding.management_mode == ManagementMode.MANAGED
            ),
            unmanaged_bindings=sorted(
                binding.binding_id
                for binding, _spec, _home, _fingerprint in finalized
                if binding.management_mode == ManagementMode.UNMANAGED
            ),
            retired_bindings=sorted(retired),
            config_digest=snapshot.digest,
            project_relocations=sorted(
                str(relocation["relocation_id"]) for relocation in relocations
            ),
        )

    def _validate_project_relocations(
        self,
        raw_relocations: list[Any],
    ) -> list[dict[str, object]]:
        known_bindings = self.store.list_bindings(self.config.agent_instance_id)
        relocations: list[dict[str, object]] = []
        relocation_ids: set[str] = set()
        project_ids: set[str] = set()
        for raw in raw_relocations:
            if not isinstance(raw, dict):
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "project relocation must be an object",
                )
            if set(raw) != {
                "relocation_id",
                "agent_instance_id",
                "project_id",
                "old_canonical_cwd",
                "new_canonical_cwd",
                "binding_ids",
            }:
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "project relocation fields mismatch",
                )
            relocation_id = _required_str(raw, "relocation_id")
            agent_instance_id = _required_str(raw, "agent_instance_id")
            project_id = _required_str(raw, "project_id")
            old_cwd = _required_str(raw, "old_canonical_cwd")
            old_path = Path(old_cwd)
            if not old_path.is_absolute() or ".." in old_path.parts or old_path == Path("/"):
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "project relocation old path is unsafe",
                )
            new_path = validate_project_path(
                Path(_required_str(raw, "new_canonical_cwd")),
                allowed_roots=self.config.allowed_project_roots,
            )
            if agent_instance_id != self.config.agent_instance_id:
                raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "AgentInstance mismatch")
            if str(new_path) == old_cwd:
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "project relocation must change the canonical path",
                )
            raw_binding_ids = raw.get("binding_ids")
            if (
                not isinstance(raw_binding_ids, list)
                or not raw_binding_ids
                or any(not isinstance(value, str) or not value for value in raw_binding_ids)
            ):
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "project relocation requires binding ids",
                )
            binding_ids = frozenset(raw_binding_ids)
            if len(binding_ids) != len(raw_binding_ids):
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "project relocation contains duplicate binding ids",
                )
            if relocation_id in relocation_ids or project_id in project_ids:
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "snapshot contains duplicate project relocation",
                )
            relocation_ids.add(relocation_id)
            project_ids.add(project_id)
            project_bindings = tuple(
                binding
                for binding in known_bindings
                if binding.project_id == project_id and binding.configured
            )
            expected_ids = frozenset(binding.binding_id for binding in project_bindings)
            if not project_bindings or binding_ids != expected_ids:
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "project relocation must include every configured project binding",
                )
            if any(
                binding.management_mode != ManagementMode.MANAGED for binding in project_bindings
            ):
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "project relocation requires all bindings to be managed",
                )
            normalized: dict[str, object] = {
                "relocation_id": relocation_id,
                "agent_instance_id": agent_instance_id,
                "project_id": project_id,
                "old_canonical_cwd": old_cwd,
                "new_canonical_cwd": str(new_path),
                "binding_ids": sorted(binding_ids),
            }
            existing_relocation = self.store.get_project_relocation(relocation_id)
            current_paths = {binding.canonical_cwd for binding in project_bindings}
            if existing_relocation is not None:
                if existing_relocation != normalized or current_paths != {str(new_path)}:
                    raise RuntimeFailureError(
                        ErrorCode.INVALID_REQUEST,
                        "project relocation id was reused with different state",
                    )
            else:
                if current_paths != {old_cwd}:
                    raise RuntimeFailureError(
                        ErrorCode.PROJECT_RELOCATION_REQUIRED,
                        "project relocation old path does not match every binding",
                    )
                live = self.store.live_binding_ids(binding_ids)
                if live:
                    raise RuntimeFailureError(
                        ErrorCode.PROJECT_RELOCATION_REQUIRED,
                        "project relocation requires all bindings to be stopped",
                    )
            if any(
                binding.configured
                and binding.project_id != project_id
                and binding.canonical_cwd == str(new_path)
                for binding in known_bindings
            ):
                raise RuntimeFailureError(
                    ErrorCode.INVALID_REQUEST,
                    "project relocation target belongs to another project",
                )
            relocations.append(normalized)
        return relocations

    def _validate_snapshot_item(
        self,
        raw_binding: dict[str, Any],
        raw_desired: dict[str, Any],
        *,
        generation_id: str,
        relocations_by_project: dict[str, dict[str, object]],
    ) -> tuple[RuntimeBinding, DesiredSpec, Path, str]:
        agent_instance_id = _required_str(raw_binding, "agent_instance_id")
        if agent_instance_id != self.config.agent_instance_id:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "AgentInstance mismatch")
        chat_id = _required_int(raw_binding, "chat_id")
        if chat_id != self.config.forum_chat_id:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "forum chat mismatch")
        thread_id = _required_int(raw_binding, "thread_id")
        if thread_id <= 0:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "thread_id must be positive")
        binding_id = _required_str(raw_binding, "binding_id")
        project_id = _required_str(raw_binding, "project_id")
        requested_cwd = validate_project_path(
            Path(_required_str(raw_binding, "canonical_cwd")),
            allowed_roots=self.config.allowed_project_roots,
        )
        spec = _desired_spec(raw_desired)
        if (
            spec.binding_id != binding_id
            or spec.agent_instance_id != agent_instance_id
            or spec.project_id != project_id
            or Path(spec.canonical_cwd) != requested_cwd
        ):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "desired identity mismatch")
        if spec.generation_id != generation_id:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "desired generation mismatch")
        if spec.provider not in {"codex", "claude_code"}:
            raise RuntimeFailureError(
                ErrorCode.INVALID_REQUEST,
                "unsupported managed provider",
            )
        existing = self.store.get_binding(binding_id)
        if existing is not None and (
            existing.agent_instance_id != agent_instance_id
            or existing.chat_id != chat_id
            or existing.thread_id != thread_id
            or existing.project_id != project_id
        ):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "binding identity is immutable")
        if existing is not None and Path(existing.canonical_cwd) != requested_cwd:
            relocation = relocations_by_project.get(project_id)
            binding_ids = relocation.get("binding_ids") if relocation is not None else None
            if (
                relocation is None
                or relocation.get("old_canonical_cwd") != existing.canonical_cwd
                or relocation.get("new_canonical_cwd") != str(requested_cwd)
                or not isinstance(binding_ids, list)
                or binding_id not in binding_ids
            ):
                raise RuntimeFailureError(
                    ErrorCode.PROJECT_RELOCATION_REQUIRED,
                    "project path change requires explicit relocation",
                )
        profile_name = spec.account_profile
        if (
            not profile_name
            or profile_name in {".", ".."}
            or Path(profile_name).name != profile_name
        ):
            raise RuntimeFailureError(ErrorCode.UNSAFE_PROFILE, "invalid account profile name")
        codex_home, fingerprint = self._profile_reference(spec)
        adapter = TelegramUpstreamAdapter(
            self.config.upstream_sha,
            self.config.tmux_session_prefix,
        )
        return (
            RuntimeBinding(
                binding_id=binding_id,
                agent_instance_id=agent_instance_id,
                chat_id=chat_id,
                thread_id=thread_id,
                project_id=project_id,
                canonical_cwd=str(requested_cwd),
                expected_tmux_session=adapter.expected_session_name(
                    chat_id=chat_id,
                    thread_id=thread_id,
                ),
            ),
            spec,
            codex_home,
            fingerprint,
        )

    async def _verify_started(
        self,
        request_id: str,
        payload: dict[str, Any],
        peer_pid: int,
        peer_uid: int,
    ) -> dict[str, Any]:
        instance_id = _required_str(payload, "instance_id")
        binding_id = _required_str(payload, "binding_id")
        binding = self.store.get_binding(binding_id)
        if binding is None:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "binding disappeared")
        identity = _identity(payload)
        _verify_claimed_peer(identity, peer_pid=peer_pid, peer_uid=peer_uid)
        self.identity_verifier(identity)
        child_pid = _required_int(payload, "child_pid")
        child_starttime = _required_int(payload, "child_starttime")
        registered = self.store.get_registered_instance(instance_id)
        if registered is None:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "instance disappeared")
        if (
            registered.binding_id != binding_id
            or registered.wrapper_pid != identity.pid
            or registered.wrapper_starttime != identity.starttime
            or registered.tmux_session != identity.tmux_session
            or registered.tmux_pane != identity.tmux_pane
        ):
            raise RuntimeFailureError(
                ErrorCode.CORRELATION_MISMATCH,
                "started child does not match registered provisional instance",
            )
        launch = registered.launch_spec
        verify_process_executable_evidence(
            identity.pid,
            _wrapper_executable_from_launch(launch),
            verify_digest=True,
        )
        raw_desired = launch.get("desired")
        if not isinstance(raw_desired, dict):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "instance desired spec is invalid")
        spec = _desired_spec(raw_desired)
        replaced_session_id = launch.get("replaced_session_id")
        if replaced_session_id is not None and not isinstance(replaced_session_id, str):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "replaced session id is invalid")
        if spec.provider == "codex":
            process_evidence = self.child_verifier(
                child_pid=child_pid,
                child_starttime=child_starttime,
                wrapper_pid=identity.pid,
                codex_home=Path(_required_str(launch, "codex_home")),
                model=spec.model,
                reasoning_effort=spec.reasoning_effort,
                real_codex=Path(_required_str(launch, "real_codex")),
            )
        elif spec.provider == "claude_code":
            process_evidence = self.claude_child_verifier(
                child_pid=child_pid,
                child_starttime=child_starttime,
                wrapper_pid=identity.pid,
                credential_path=Path(_required_str(launch, "credential_path")),
                config_dir=Path(_required_str(launch, "claude_config_dir")),
                base_url=_required_str(launch, "deepseek_api_base_url"),
                model=spec.model,
                reasoning_effort=spec.reasoning_effort,
                real_claude=Path(_required_str(launch, "real_claude")),
            )
        else:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "unsupported launched provider")
        deadline = asyncio.get_running_loop().time() + self.phase_b_timeout
        last_failure: RuntimeFailureError | None = None
        while asyncio.get_running_loop().time() < deadline:
            try:
                state = phase_b_verify(
                    binding=binding,
                    identity=identity,
                    states=read_tmux_states(self.config.tmux_state_path),
                    topic_config=read_topic_config(self.config.topic_config_path),
                    replaced_session_id=replaced_session_id,
                    provider=spec.provider,
                )
                break
            except RuntimeFailureError as exc:
                if exc.code is ErrorCode.CONFIG_DRIFT:
                    raise
                last_failure = exc
                await asyncio.sleep(0.2)
        else:
            detail = str(last_failure) if last_failure else "Phase B timed out"
            raise RuntimeFailureError(ErrorCode.CORRELATION_MISMATCH, detail)
        self.store.record_instance(
            instance_id=instance_id,
            binding_id=binding_id,
            wrapper_pid=identity.pid,
            wrapper_starttime=identity.starttime,
            child_pid=child_pid,
            child_starttime=child_starttime,
            tmux_session=identity.tmux_session,
            tmux_pane=identity.tmux_pane,
            lifecycle=LifecycleState.IDLE,
            # Phase B proves binding/process correlation, but a new Codex
            # session's rollout identity is not necessarily durable yet.
            # AppliedSpec remains unset until rollout evidence is collected.
            applied_digest=spec.spec_digest if spec.provider == "claude_code" else None,
            daemon_boot_id=self.boot_id,
            connection_generation=registered.connection_generation,
            heartbeat_at=time.time(),
        )
        if spec.provider == "claude_code":
            if state.session_id is None:
                raise RuntimeFailureError(
                    ErrorCode.CORRELATION_MISMATCH,
                    "Claude launch completed without a session id",
                )
            self.store.record_session_provenance(
                session_id=state.session_id,
                binding_id=binding_id,
                account_profile=spec.account_profile,
                rollout_path=state.transcript_path or "",
            )
            self.store.record_process_applied_spec(
                instance_id=instance_id,
                binding_id=binding_id,
                spec=spec,
                evidence={
                    **process_evidence,
                    "profile_fingerprint": _required_str(launch, "profile_fingerprint"),
                    "tmux_session": identity.tmux_session,
                    "tmux_pane": identity.tmux_pane,
                    "session_id": state.session_id,
                    "daemon_boot_id": self.boot_id,
                },
            )
        return self._ok(
            request_id,
            verified=True,
            applied=spec.provider == "claude_code",
            session_id=state.session_id,
            expected_spec_digest=spec.spec_digest,
        )

    def _heartbeat(
        self,
        request_id: str,
        payload: dict[str, Any],
        peer_pid: int,
        peer_uid: int,
    ) -> dict[str, Any]:
        if payload.get("agent_instance_id") != self.config.agent_instance_id:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "AgentInstance namespace mismatch")
        connection_generation = _required_int(payload, "connection_generation")
        if connection_generation < 1:
            raise RuntimeFailureError(
                ErrorCode.INVALID_REQUEST,
                "connection_generation must be positive",
            )
        previous_boot_id = payload.get("previous_daemon_boot_id")
        if previous_boot_id is not None and (
            not isinstance(previous_boot_id, str) or not previous_boot_id
        ):
            raise RuntimeFailureError(
                ErrorCode.INVALID_REQUEST,
                "previous_daemon_boot_id must be null or non-empty string",
            )
        identity = _identity(payload)
        _verify_claimed_peer(identity, peer_pid=peer_pid, peer_uid=peer_uid)
        self.identity_verifier(identity)
        registered = self.store.get_registered_instance(_required_str(payload, "instance_id"))
        if registered is None:
            raise RuntimeFailureError(
                ErrorCode.CORRELATION_MISMATCH,
                "heartbeat instance is not registered",
            )
        verify_process_executable_evidence(
            identity.pid,
            _wrapper_executable_from_launch(registered.launch_spec),
            verify_digest=registered.daemon_boot_id != self.boot_id,
        )
        try:
            lifecycle, heartbeat_at, resynchronized = self.store.heartbeat_instance(
                instance_id=registered.instance_id,
                binding_id=_required_str(payload, "binding_id"),
                wrapper_pid=identity.pid,
                wrapper_starttime=identity.starttime,
                child_pid=_required_int(payload, "child_pid"),
                child_starttime=_required_int(payload, "child_starttime"),
                tmux_session=identity.tmux_session,
                tmux_pane=identity.tmux_pane,
                daemon_boot_id=self.boot_id,
                previous_daemon_boot_id=previous_boot_id,
                connection_generation=connection_generation,
            )
        except KeyError as exc:
            raise RuntimeFailureError(
                ErrorCode.CORRELATION_MISMATCH,
                "heartbeat does not match a registered live instance",
            ) from exc
        return self._ok(
            request_id,
            heartbeat_at=heartbeat_at,
            lifecycle=lifecycle,
            connection_generation=connection_generation,
            resynchronized=resynchronized,
        )

    def _control_plane_heartbeat(
        self,
        request_id: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        agent_instance_id = _required_str(payload, "agent_instance_id")
        if agent_instance_id != self.config.agent_instance_id:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "AgentInstance mismatch")
        last_seen_at = self.store.mark_control_plane_sync(agent_instance_id)
        return self._ok(
            request_id,
            agent_instance_id=agent_instance_id,
            last_seen_at=last_seen_at,
            sync_state="IN_SYNC",
        )

    def _status(self, request_id: str) -> dict[str, Any]:
        report = self.store.status_report(self.config.agent_instance_id)
        try:
            topic_snapshot = read_topic_config(self.config.topic_config_path)
            bound_thread_ids = {
                binding.thread_id
                for binding in self.store.list_bindings(self.config.agent_instance_id)
            }
            report["topic_discovery"] = {
                "status": "OK",
                "config_digest": topic_snapshot.digest,
                "unbound_topics": topic_snapshot.unbound_named_topics(bound_thread_ids),
            }
        except (OSError, ValueError, KeyError, TypeError):
            report["topic_discovery"] = {"status": "ERROR", "unbound_topics": []}
        last_seen_at = self.store.control_plane_last_seen(self.config.agent_instance_id)
        now = time.time()
        age_seconds = None if last_seen_at is None else max(0.0, now - last_seen_at)
        in_sync = (
            age_seconds is not None and age_seconds <= self.config.control_plane_stale_after_seconds
        )
        raw_bindings = report.get("bindings")
        if isinstance(raw_bindings, list) and self._rollout_observer_faults:
            for binding in raw_bindings:
                if isinstance(binding, dict) and any(
                    item["instance_id"] in self._rollout_observer_faults
                    and item["lifecycle"] in {"IDLE", "BUSY"}
                    for item in binding["instances"]
                ):
                    binding["health"] = "CORRELATION_MISMATCH"
        if isinstance(raw_bindings, list) and self._session_view_error is not None:
            for binding in raw_bindings:
                if isinstance(binding, dict) and binding.get("health") == "RUNTIME_HEALTHY":
                    binding["health"] = "ERROR"
        if isinstance(raw_bindings, list) and not in_sync:
            for binding in raw_bindings:
                if isinstance(binding, dict) and binding.get("health") == "RUNTIME_HEALTHY":
                    binding["health"] = "DEGRADED_CUS_SYNC"
        report["control_plane_sync"] = {
            "state": "IN_SYNC" if in_sync else "DEGRADED_CUS_SYNC",
            "last_seen_at": last_seen_at,
            "age_seconds": age_seconds,
            "stale_after_seconds": self.config.control_plane_stale_after_seconds,
        }
        report["session_view"] = {
            "configured": self.config.sessions_view_root is not None,
            "root": str(self.config.sessions_view_root) if self.config.sessions_view_root else None,
            "error": self._session_view_error,
        }
        report["qualification_only"] = {
            "codex_hooks_disabled": self.config.qualification_disable_codex_hooks,
        }
        return self._ok(request_id, status=report)

    def _prepare_dispatch(
        self,
        request_id: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Gate one topic prompt against authoritative desired/applied state."""

        agent_instance_id = _required_str(payload, "agent_instance_id")
        if agent_instance_id != self.config.agent_instance_id:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "AgentInstance mismatch")
        chat_id = _required_int(payload, "chat_id")
        thread_id = _required_int(payload, "thread_id")
        if chat_id != self.config.forum_chat_id:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "forum chat mismatch")
        state = self.store.dispatch_state(
            agent_instance_id=agent_instance_id,
            chat_id=chat_id,
            thread_id=thread_id,
        )
        if state is None or not state.binding.configured:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "topic binding is not configured")
        if state.binding.management_mode is not ManagementMode.MANAGED:
            raise RuntimeFailureError(
                ErrorCode.CONFIG_DRIFT,
                f"topic binding is not managed: {state.binding.management_mode.value}",
            )
        if state.desired_spec_digest is None:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "binding has no desired spec")
        if (
            state.desired_provider is None
            or state.desired_account_profile is None
            or state.desired_model is None
        ):
            raise RuntimeFailureError(ErrorCode.CONFIG_DRIFT, "desired spec identity is incomplete")
        resume_session_id = _optional_str(payload, "resume_session_id", max_length=128)
        resume_allowed = resume_session_id is not None and self.store.session_owner(
            resume_session_id
        ) == (state.binding.binding_id, state.desired_account_profile)
        desired_identity = {
            "provider": state.desired_provider,
            "model": state.desired_model,
        }
        if state.live_instance_count == 0:
            return self._ok(
                request_id,
                decision="START_REQUIRED",
                binding_id=state.binding.binding_id,
                desired_spec_digest=state.desired_spec_digest,
                desired=desired_identity,
                resume_allowed=resume_allowed,
            )
        if state.live_instance_count != 1:
            return self._ok(
                request_id,
                decision="DENY",
                reason="AMBIGUOUS_LIVE_INSTANCES",
                binding_id=state.binding.binding_id,
            )
        effective_digest = state.applied_spec_digest or state.launch_spec_digest
        if effective_digest == state.desired_spec_digest:
            return self._ok(
                request_id,
                decision="ALLOW",
                binding_id=state.binding.binding_id,
                lifecycle=state.lifecycle,
                desired_spec_digest=state.desired_spec_digest,
                desired=desired_identity,
                resume_allowed=resume_allowed,
            )
        if state.lifecycle == LifecycleState.BUSY:
            return self._ok(
                request_id,
                decision="WAIT",
                reason="ACTIVE_TURN_USES_PREVIOUS_SPEC",
                retry_after_ms=500,
                binding_id=state.binding.binding_id,
                desired=desired_identity,
                resume_allowed=resume_allowed,
            )
        if state.lifecycle == LifecycleState.IDLE:
            eligible = any(
                candidate.binding_id == state.binding.binding_id
                and candidate.instance_id not in self._rollout_observer_faults
                and self._verified_retirement_origin(candidate.instance_id)
                for candidate in self.store.retirement_candidates()
            )
            if not eligible:
                return self._ok(
                    request_id,
                    decision="WAIT",
                    reason="RETIREMENT_NOT_VERIFIED",
                    retry_after_ms=500,
                    binding_id=state.binding.binding_id,
                    desired=desired_identity,
                    resume_allowed=resume_allowed,
                )
            return self._ok(
                request_id,
                decision="RECYCLE_REQUIRED",
                reason="IDLE_INSTANCE_USES_PREVIOUS_SPEC",
                binding_id=state.binding.binding_id,
                desired=desired_identity,
                resume_allowed=resume_allowed,
            )
        if state.lifecycle == LifecycleState.PROVISIONAL_STARTING:
            return self._ok(
                request_id,
                decision="WAIT",
                reason="INSTANCE_STARTING",
                retry_after_ms=250,
                binding_id=state.binding.binding_id,
                desired=desired_identity,
                resume_allowed=resume_allowed,
            )
        return self._ok(
            request_id,
            decision="DENY",
            reason="UNSAFE_INSTANCE_STATE",
            binding_id=state.binding.binding_id,
            lifecycle=state.lifecycle,
        )

    def _binding_status(
        self,
        request_id: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Describe one exact binding without depending on an input channel."""

        binding_id = _required_str(payload, "binding_id")
        value = self.store.channel_neutral_binding_status(binding_id)
        if value is None:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "unknown binding")
        if value["live_instance_count"] > 1:
            raise RuntimeFailureError(
                ErrorCode.AMBIGUOUS,
                "binding has multiple live instances",
            )
        return self._ok(request_id, binding=value)

    def _binding_attestation(
        self,
        request_id: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Re-attest the current native session for a server-selected binding.

        This is not an OS identity boundary for same-uid callers.  It gives a
        trusted local coordinator fresh, challenge-bound proof of the exact
        Runtime binding, instance, session, cwd and spec it already selected.
        """

        binding_id = _required_str(payload, "binding_id")
        challenge = _required_str(payload, "challenge")
        if len(challenge) != 64 or any(value not in "0123456789abcdef" for value in challenge):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "challenge must be SHA-256")
        target = self.store.managed_turn_target(binding_id)
        if target is None:
            raise RuntimeFailureError(
                ErrorCode.CORRELATION_MISMATCH,
                "binding has no single fully attested native session",
            )
        if (
            not target["configured"]
            or target["management_mode"] != ManagementMode.MANAGED.value
            or target["desired_spec_digest"] != target["applied_spec_digest"]
        ):
            raise RuntimeFailureError(
                ErrorCode.CORRELATION_MISMATCH,
                "binding spec is not currently applied",
            )
        self._verify_managed_turn_source(binding_id, target)
        issued_at_ms = int(time.time() * 1000)
        expires_at_ms = issued_at_ms + 30_000
        generation = sha256_digest(
            {
                "binding_id": binding_id,
                "instance_id": target["instance_id"],
                "session_id": target["session_id"],
                "canonical_cwd": target["canonical_cwd"],
                "spec_digest": target["desired_spec_digest"],
                "rollout_device": target["rollout_device"],
                "rollout_inode": target["rollout_inode"],
            }
        )
        return self._ok(
            request_id,
            attestation={
                "binding_id": binding_id,
                "configured": True,
                "instance_id": target["instance_id"],
                "session_id": target["session_id"],
                "canonical_cwd": target["canonical_cwd"],
                "spec_digest": target["desired_spec_digest"],
                "generation": generation,
                "challenge": challenge,
                "issued_at_ms": issued_at_ms,
                "expires_at_ms": expires_at_ms,
            },
        )

    def _verify_managed_turn_source(
        self, binding_id: str, target: dict[str, Any]
    ) -> os.stat_result:
        """Re-attest the authoritative native session immediately before I/O."""

        binding = self.store.get_binding(binding_id)
        if binding is None:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "unknown binding")
        try:
            states = read_tmux_states(self.config.tmux_state_path)
        except (OSError, ValueError) as exc:
            raise RuntimeFailureError(
                ErrorCode.CORRELATION_MISMATCH,
                "current upstream session state is unavailable",
            ) from exc
        matches = tuple(
            state
            for state in states
            if state.chat_id == binding.chat_id
            and state.thread_id == binding.thread_id
            and state.session_name == target["tmux_session"]
            and state.provider == "codex"
            and Path(state.cwd).resolve() == Path(binding.canonical_cwd).resolve()
        )
        if len(matches) != 1:
            raise RuntimeFailureError(
                ErrorCode.CORRELATION_MISMATCH,
                "current upstream session is not unique",
            )
        current = matches[0]
        if current.session_id != target["session_id"] or not current.transcript_path:
            raise RuntimeFailureError(
                ErrorCode.CORRELATION_MISMATCH,
                "native session changed and requires fresh attestation",
            )
        try:
            current_rollout = Path(current.transcript_path).resolve(strict=True)
            expected_rollout = Path(str(target["rollout_path"])).resolve(strict=True)
            metadata = current_rollout.stat()
        except OSError as exc:
            raise RuntimeFailureError(
                ErrorCode.CORRELATION_MISMATCH, "current rollout is unavailable"
            ) from exc
        if (
            current_rollout != expected_rollout
            or not stat.S_ISREG(metadata.st_mode)
            or metadata.st_uid != os.getuid()
            or metadata.st_dev != target["rollout_device"]
            or metadata.st_ino != target["rollout_inode"]
        ):
            raise RuntimeFailureError(
                ErrorCode.CORRELATION_MISMATCH,
                "current rollout differs from applied session evidence",
            )
        if str(target["instance_id"]) in self._rollout_observer_faults:
            raise RuntimeFailureError(ErrorCode.CORRELATION_MISMATCH, "observer unavailable")
        evidence = self.store.get_applied_evidence(str(target["instance_id"])) or {}
        if evidence.get("observation_scope") == "resume":
            try:
                verify_boundary(
                    evidence.get("resume_boundary"),
                    current_rollout,
                    metadata.st_dev,
                    metadata.st_ino,
                    str(target["session_id"]),
                )
            except (OSError, ValueError) as exc:
                raise RuntimeFailureError(
                    ErrorCode.CORRELATION_MISMATCH, "resume boundary changed"
                ) from exc
        return metadata

    async def _submit_turn(
        self,
        request_id: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Durably accept and deliver one turn to one evidenced idle binding."""

        binding_id = _required_str(payload, "binding_id")
        idempotency_key = _required_str(payload, "idempotency_key")
        input_text = _required_str(payload, "input")
        metadata = payload.get("metadata")
        if not isinstance(metadata, dict):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "metadata must be an object")
        if len(idempotency_key) > 512 or len(input_text.encode("utf-8")) > 262_144:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "turn payload exceeds limits")
        try:
            metadata_size = len(
                json.dumps(metadata, sort_keys=True, separators=(",", ":")).encode("utf-8")
            )
        except (TypeError, ValueError) as exc:
            raise RuntimeFailureError(
                ErrorCode.INVALID_REQUEST, "metadata is not JSON serializable"
            ) from exc
        if metadata_size > 65_536:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "turn metadata exceeds limits")

        lock = self._managed_turn_locks.setdefault(binding_id, asyncio.Lock())
        async with lock:
            input_sha256 = sha256_digest({"input": input_text})
            try:
                replay = self.store.replay_managed_turn(
                    binding_id=binding_id,
                    idempotency_key=idempotency_key,
                    input_sha256=input_sha256,
                    metadata=metadata,
                )
            except ValueError as exc:
                raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, str(exc)) from exc
            if replay is not None:
                return self._ok(
                    request_id,
                    binding_id=replay["binding_id"],
                    turn_id=replay["turn_id"],
                    instance_id=replay["instance_id"],
                    session_id=replay["session_id"],
                    spec_digest=replay["spec_digest"],
                    state=replay["state"],
                    delivery_state=replay["delivery_state"],
                )
            target = self.store.managed_turn_target(binding_id)
            if target is None:
                raise RuntimeFailureError(
                    ErrorCode.UNKNOWN_BINDING, "binding has no sole evidenced live instance"
                )
            if not target["configured"] or target["management_mode"] != "MANAGED":
                raise RuntimeFailureError(ErrorCode.CONFIG_DRIFT, "binding is not managed")
            if target["lifecycle"] != "IDLE" or target["active_turn_id"] is not None:
                raise RuntimeFailureError(ErrorCode.AMBIGUOUS, "binding is not idle")
            if (
                not target["desired_spec_digest"]
                or target["desired_spec_digest"] != target["applied_spec_digest"]
            ):
                raise RuntimeFailureError(ErrorCode.CONFIG_DRIFT, "applied spec is not current")

            rollout_path = Path(str(target["rollout_path"]))
            rollout_metadata = self._verify_managed_turn_source(binding_id, target)

            try:
                turn, created = self.store.prepare_managed_turn(
                    turn_id=f"rt_{uuid.uuid4().hex}",
                    binding_id=binding_id,
                    idempotency_key=idempotency_key,
                    request_id=request_id,
                    instance_id=str(target["instance_id"]),
                    session_id=str(target["session_id"]),
                    spec_digest=str(target["desired_spec_digest"]),
                    input_sha256=input_sha256,
                    metadata=metadata,
                    rollout_path=str(rollout_path),
                    rollout_device=int(target["rollout_device"]),
                    rollout_inode=int(target["rollout_inode"]),
                    baseline_offset=rollout_metadata.st_size,
                )
            except ValueError as exc:
                if str(exc) == "binding already has an active writer":
                    raise RuntimeFailureError(ErrorCode.AMBIGUOUS, str(exc)) from exc
                raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, str(exc)) from exc
            if created:
                try:
                    await self.turn_transport.submit(
                        session=str(target["tmux_session"]),
                        pane=str(target["tmux_pane"]),
                        input_text=input_text,
                    )
                except ManagedTurnTransportError as exc:
                    observed = self.store.managed_turn(
                        binding_id=binding_id, turn_id=str(turn["turn_id"])
                    )
                    if observed is not None and observed["state"] == "PREPARED":
                        self.store.mark_managed_turn_delivery(
                            str(turn["turn_id"]),
                            state="UNKNOWN" if exc.ambiguous else "FAILED",
                            delivery_state="AMBIGUOUS" if exc.ambiguous else "REJECTED",
                            detail=str(exc),
                        )
                else:
                    observed = self.store.managed_turn(
                        binding_id=binding_id, turn_id=str(turn["turn_id"])
                    )
                    if observed is not None and observed["state"] == "PREPARED":
                        self.store.mark_managed_turn_delivery(
                            str(turn["turn_id"]),
                            state="QUEUED",
                            delivery_state="ENTER_SENT",
                        )
                refreshed = self.store.managed_turn(
                    binding_id=binding_id, turn_id=str(turn["turn_id"])
                )
                if refreshed is None:
                    raise RuntimeFailureError(
                        ErrorCode.CORRELATION_MISMATCH, "accepted turn disappeared"
                    )
                turn = refreshed
            return self._ok(
                request_id,
                binding_id=turn["binding_id"],
                turn_id=turn["turn_id"],
                instance_id=turn["instance_id"],
                session_id=turn["session_id"],
                spec_digest=turn["spec_digest"],
                state=turn["state"],
                delivery_state=turn["delivery_state"],
            )

    def _first_input_target(self, binding: RuntimeBinding) -> dict[str, Any] | None:
        """Authorize only the first input after Phase B, before a transcript exists."""
        state = self.store.dispatch_state(
            agent_instance_id=binding.agent_instance_id,
            chat_id=binding.chat_id,
            thread_id=binding.thread_id,
        )
        if (
            state is None
            or state.live_instance_count != 1
            or state.lifecycle != "IDLE"
            or state.applied_spec_digest is not None
            or not state.desired_spec_digest
            or state.launch_spec_digest != state.desired_spec_digest
            or state.binding.management_mode != ManagementMode.MANAGED
            or not state.binding.configured
            or state.desired_provider != "codex"
        ):
            return None
        pending = [
            i for i in self.store.pending_evidence_instances() if i.binding_id == binding.binding_id
        ]
        if len(pending) != 1:
            return None
        child = pending[0]
        launch = child.launch_spec
        if (
            launch.get("observation_scope") != "new"
            or child.daemon_boot_id != self.boot_id
            or child.instance_id in self._rollout_observer_faults
            or not self.store.first_input_available(child.instance_id)
        ):
            return None
        identity = WrapperIdentity(
            pid=child.wrapper_pid,
            starttime=child.wrapper_starttime,
            uid=os.getuid(),
            tmux_session=child.tmux_session,
            tmux_pane=child.tmux_pane,
            cwd=binding.canonical_cwd,
        )
        self.identity_verifier(identity)
        current = phase_b_verify(
            binding=state.binding,
            identity=identity,
            states=read_tmux_states(self.config.tmux_state_path),
            topic_config=read_topic_config(self.config.topic_config_path),
            replaced_session_id=launch.get("replaced_session_id"),
        )
        if current.session_id is not None or current.transcript_path is not None:
            return None
        spec = _desired_spec(launch["desired"])
        profile = Path(_required_str(launch, "codex_home"))
        binary = Path(_required_str(launch, "real_codex"))
        if profile_fingerprint(profile) != launch.get("profile_fingerprint") or file_sha256(
            binary
        ) != launch.get("real_codex_sha256"):
            return None
        self.child_verifier(
            child_pid=child.child_pid,
            child_starttime=child.child_starttime,
            wrapper_pid=child.wrapper_pid,
            codex_home=profile,
            model=spec.model,
            reasoning_effort=spec.reasoning_effort,
            real_codex=binary,
        )
        return {
            "instance_id": child.instance_id,
            "tmux_session": child.tmux_session,
            "tmux_pane": child.tmux_pane,
            "session_id": "",
            "rollout_path": "",
            "rollout_device": 0,
            "rollout_inode": 0,
            "desired_spec_digest": spec.spec_digest,
            "lifecycle": "IDLE",
            "active_turn_id": None,
        }

    def _channel_target(self, binding_id: str) -> dict[str, Any] | None:
        effective = self.store.get_effective_spec(binding_id)
        if effective is None or effective[0].provider != "claude_code":
            return self.store.managed_turn_target(binding_id)
        spec, _, fingerprint = effective
        binding = self.store.get_binding(binding_id)
        target = self.store.process_channel_target(binding_id)
        if (
            binding is None
            or target is None
            or target["lifecycle"] not in {"IDLE", "BUSY"}
            or target["daemon_boot_id"] != self.boot_id
            or target["applied_spec_digest"] != spec.spec_digest
        ):
            return None
        evidence = self.store.get_applied_evidence(target["instance_id"]) or {}
        session = evidence.get("session_id")
        if (
            not isinstance(session, str)
            or self.store.session_owner(session) != (binding_id, spec.account_profile)
            or evidence.get("provider") != spec.provider
            or evidence.get("account_profile") != spec.account_profile
            or evidence.get("profile_fingerprint") != fingerprint
            or evidence.get("actual_model") != spec.model
            or evidence.get("actual_reasoning_effort") != spec.reasoning_effort
            or any(
                evidence.get(k) != target[k]
                for k in ("child_pid", "child_starttime", "tmux_session", "tmux_pane")
            )
        ):
            return None
        identity = WrapperIdentity(
            pid=target["wrapper_pid"],
            starttime=target["wrapper_starttime"],
            uid=os.getuid(),
            tmux_session=target["tmux_session"],
            tmux_pane=target["tmux_pane"],
            cwd=binding.canonical_cwd,
        )
        try:
            self.identity_verifier(identity)
            if proc_starttime(target["child_pid"]) != target["child_starttime"]:
                return None
            state = phase_b_verify(
                binding=binding,
                identity=identity,
                states=read_tmux_states(self.config.tmux_state_path),
                topic_config=read_topic_config(self.config.topic_config_path),
                provider=spec.provider,
            )
            path = claude_code.transcript_path(
                self.config.claude_config_root / spec.account_profile,
                binding.canonical_cwd,
                session,
            )
            if state.session_id != session or state.transcript_path not in (None, str(path)):
                return None
            info = claude_code.transcript_stat(path)
        except (RuntimeFailureError, OSError, ValueError):
            return None
        return {
            **target,
            "provider": spec.provider,
            "configured": binding.configured,
            "management_mode": binding.management_mode.value,
            "desired_spec_digest": spec.spec_digest,
            "session_id": session,
            "active_turn_id": None,
            "rollout_path": str(path),
            "rollout_device": info.st_dev,
            "rollout_inode": info.st_ino,
            "transcript_stat": info,
        }

    def _channel_source(self, binding_id: str, target: dict[str, Any]) -> os.stat_result:
        if target.get("provider") == "claude_code":
            info: os.stat_result = target["transcript_stat"]
            return info
        return self._verify_managed_turn_source(binding_id, target)

    async def _observe_claude_channels(self) -> None:
        writers = self.store.process_channel_writers("claude_code")
        active = {item["input_id"] for item in writers}
        for stale in self._claude_observed.keys() - active:
            del self._claude_observed[stale]
        for item in writers:
            try:
                await self._observe_claude_channel(item)
            except (OSError, ValueError, TypeError, RuntimeError, KeyError) as exc:
                logger.warning(
                    "Claude evidence unavailable for %s (%s)", item["input_id"], type(exc).__name__
                )

    async def _observe_claude_channel(self, item: dict[str, Any]) -> None:
        session = item["session_id"]
        binding = item["binding_id"]
        instance = item["instance_id"]
        if self.store.session_owner(session) != (binding, item["profile"]):
            return
        path = claude_code.transcript_path(
            self.config.claude_config_root / item["profile"], item["canonical_cwd"], session
        )
        if str(path) != item["rollout_path"]:
            return
        info = claude_code.transcript_stat(path)
        if not info.st_ino:
            return
        if not item["rollout_inode"] and self.store.pin_channel_transcript(
            item["input_id"], str(path), info
        ):
            item["rollout_device"], item["rollout_inode"] = info.st_dev, info.st_ino
        if (info.st_dev, info.st_ino) != (item["rollout_device"], item["rollout_inode"]):
            return
        version = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns)
        if self._claude_observed.get(item["input_id"]) == version:
            return
        turn = await asyncio.to_thread(
            claude_code.read_turn, path, session, item["dispatch_baseline_offset"], info
        )
        if not os.path.samestat(info, path.lstat()):
            return
        if turn is None or turn.result is None:
            self._claude_observed[item["input_id"]] = version
        if turn is None:
            return
        if item["state"] == "UNKNOWN":
            if turn.result is not None and turn.digest == item["input_sha256"]:
                self.store.recover_unknown_channel_input_terminal(
                    input_id=item["input_id"],
                    provider_turn_id=turn.turn_id,
                    result=turn.result,
                    expected_binding_id=binding,
                    expected_instance_id=instance,
                    expected_session_id=session,
                    expected_spec_digest=item["spec_digest"],
                    expected_source_kind=item["source_kind"],
                    expected_source_event_id=item["source_event_id"],
                    expected_source_chat_id=item["source_chat_id"],
                    expected_source_thread_id=item["source_thread_id"],
                    expected_source_actor_id=item["source_actor_id"],
                    expected_input_sha256=turn.digest,
                    expected_rollout_path=str(path),
                    expected_rollout_device=info.st_dev,
                    expected_rollout_inode=info.st_ino,
                    expected_baseline_offset=item["baseline_offset"],
                    expected_dispatch_baseline_offset=item["dispatch_baseline_offset"],
                )
            return
        if item["state"] == "QUEUED":
            if (
                self.store.correlate_channel_input(
                    binding_id=binding,
                    instance_id=instance,
                    provider_turn_id=turn.turn_id,
                    input_sha256=turn.digest,
                    signal_offset=turn.offset,
                )
                != item["input_id"]
            ):
                return
        elif item["provider_turn_id"] != turn.turn_id or item["input_sha256"] != turn.digest:
            return
        if turn.api_error:
            self.store.abort_channel_input(
                instance_id=instance, provider_turn_id=turn.turn_id, reason="Claude API error"
            )
        elif turn.result is not None:
            self.store.complete_channel_input(
                instance_id=instance, provider_turn_id=turn.turn_id, result=turn.result
            )

    async def _submit_channel_input(
        self,
        request_id: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Durably accept one exact external-channel event under Runtime ownership."""

        agent_instance_id = _required_str(payload, "agent_instance_id")
        if agent_instance_id != self.config.agent_instance_id:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "AgentInstance mismatch")
        chat_id = _required_int(payload, "chat_id")
        thread_id = _required_int(payload, "thread_id")
        actor_id = _required_int(payload, "actor_id")
        if isinstance(actor_id, bool):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "actor_id must be an integer")
        if chat_id != self.config.forum_chat_id:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "forum chat mismatch")
        source_kind = _required_str(payload, "source_kind")
        if source_kind != "TELEGRAM":
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "unsupported channel source")
        source_event_id = _required_str(payload, "source_event_id")
        input_text = _required_str(payload, "input")
        if len(source_event_id) > 256 or len(input_text.encode("utf-8")) > 262_144:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "channel input exceeds limits")
        metadata = payload.get("metadata", {})
        if not isinstance(metadata, dict):
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "metadata must be an object")
        state = self.store.dispatch_state(
            agent_instance_id=agent_instance_id,
            chat_id=chat_id,
            thread_id=thread_id,
        )
        if state is None or not state.binding.configured:
            raise RuntimeFailureError(ErrorCode.UNKNOWN_BINDING, "topic binding is not configured")
        if state.desired_provider in {"codex", "claude_code"}:
            original = input_text
            try:
                adapter = (
                    claude_code.ClaudeChannelTransport
                    if state.desired_provider == "claude_code"
                    else CodexManagedTurnTransport
                )
                input_text = adapter.prepare_channel_input(original)
            except ValueError as exc:
                raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, str(exc)) from exc
            # A different raw event with the same rendered text is not a replay.
            if "_runtime_source_sha256" in metadata:
                raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "reserved metadata key")
            if original != input_text:
                metadata = {
                    **metadata,
                    "_runtime_source_sha256": sha256_digest({"input": original}),
                }
        try:
            metadata_size = len(
                json.dumps(metadata, sort_keys=True, separators=(",", ":")).encode("utf-8")
            )
        except (TypeError, ValueError) as exc:
            raise RuntimeFailureError(
                ErrorCode.INVALID_REQUEST, "metadata is not JSON serializable"
            ) from exc
        if metadata_size > 65_536:
            raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "metadata exceeds limits")

        binding_id = state.binding.binding_id
        lock = self._managed_turn_locks.setdefault(binding_id, asyncio.Lock())
        async with lock:
            target = self._channel_target(binding_id)
            if target is None and state.desired_provider in {"codex", "claude_code"}:
                # Phase B and the first channel request can race on a new pane.
                deadline = asyncio.get_running_loop().time() + 2.0
                while (
                    state.lifecycle == "PROVISIONAL_STARTING"
                    and asyncio.get_running_loop().time() < deadline
                ):
                    await asyncio.sleep(0.05)
                    refreshed_state = self.store.dispatch_state(
                        agent_instance_id=agent_instance_id, chat_id=chat_id, thread_id=thread_id
                    )
                    if refreshed_state is None or refreshed_state.binding != state.binding:
                        raise RuntimeFailureError(
                            ErrorCode.CONFIG_DRIFT, "binding changed at launch"
                        )
                    state = refreshed_state
                if state.desired_provider == "codex":
                    self._collect_applied_evidence_once(only_binding=binding_id)
                target = self._channel_target(binding_id)
            first = target is None
            if target is None:
                target = self._first_input_target(state.binding)
                if target is None:
                    raise RuntimeFailureError(
                        ErrorCode.UNKNOWN_BINDING, "binding has no sole evidenced live instance"
                    )
                baseline = 0
            else:
                if not target["configured"] or target["management_mode"] != "MANAGED":
                    raise RuntimeFailureError(ErrorCode.CONFIG_DRIFT, "binding is not managed")
                if (
                    not target["desired_spec_digest"]
                    or target["desired_spec_digest"] != target["applied_spec_digest"]
                ):
                    raise RuntimeFailureError(ErrorCode.CONFIG_DRIFT, "applied spec is not current")
                baseline = self._channel_source(binding_id, target).st_size
            input_sha256 = sha256_digest({"input": input_text})
            deterministic_id = sha256_digest(
                {
                    "binding_id": binding_id,
                    "source_kind": source_kind,
                    "source_event_id": source_event_id,
                }
            ).removeprefix("sha256:")
            item, _created = self.store.enqueue_channel_input(
                input_id=f"ci_{deterministic_id}",
                binding_id=binding_id,
                source_kind=source_kind,
                source_event_id=source_event_id,
                source_chat_id=chat_id,
                source_thread_id=thread_id,
                source_actor_id=actor_id,
                request_id=request_id,
                instance_id=str(target["instance_id"]),
                session_id=str(target["session_id"]),
                spec_digest=str(target["desired_spec_digest"]),
                input_text=input_text,
                input_sha256=input_sha256,
                metadata=metadata,
                rollout_path=str(target["rollout_path"]),
                rollout_device=int(target["rollout_device"]),
                rollout_inode=int(target["rollout_inode"]),
                baseline_offset=baseline,
                claim_now=(target["lifecycle"] == "IDLE" and target["active_turn_id"] is None),
                followup_turn_id=(
                    target["active_turn_id"]
                    if not first
                    and state.desired_provider == "codex"
                    and payload.get("allow_followup") is True
                    and target["lifecycle"] == "BUSY"
                    and CodexManagedTurnTransport.supports_followup(
                        target["codex_version"], input_text
                    )
                    else None
                ),
            )
            if _created and item["state"] in {"PREPARED", "FOLLOWUP"}:
                if item["state"] == "FOLLOWUP":
                    await self._send_claimed_channel_input(
                        binding_id, str(item["input_id"]), target, {"input_text": input_text}
                    )
                elif first:
                    private = self.store.begin_channel_input_delivery(str(item["input_id"]))
                    await self._send_claimed_channel_input(
                        binding_id, str(item["input_id"]), target, private
                    )
                else:
                    await self._deliver_channel_input(binding_id, str(item["input_id"]))
                refreshed = self.store.channel_input(
                    binding_id=binding_id, input_id=str(item["input_id"])
                )
                if refreshed is None:
                    raise RuntimeFailureError(
                        ErrorCode.CORRELATION_MISMATCH, "accepted channel input disappeared"
                    )
                item = refreshed
            return self._ok(
                request_id,
                binding_id=binding_id,
                input_id=item["input_id"],
                recovery_pending=self.store.channel_recovery_pending(str(item["input_id"])),
                state=item["state"],
                delivery_state=item["delivery_state"],
                source_kind=item["source_kind"],
                source_event_id=item["source_event_id"],
                instance_id=item["instance_id"],
                session_id=item["session_id"],
                spec_digest=item["spec_digest"],
                provider_turn_id=item["provider_turn_id"],
                result_sha256=item["result_sha256"],
                detail=item["detail"],
            )

    async def _deliver_channel_input(self, binding_id: str, input_id: str) -> None:
        target = self._channel_target(binding_id)
        current = self.store.channel_input(binding_id=binding_id, input_id=input_id)
        if target is None or current is None:
            if current is not None and current["state"] == "PREPARED":
                self.store.begin_channel_input_delivery(input_id)
                self.store.finish_channel_input_delivery(
                    input_id,
                    state="FAILED",
                    delivery_state="REJECTED",
                    detail="channel target disappeared before delivery",
                )
            return
        exact_target = (
            str(current["instance_id"]),
            str(current["session_id"]),
            str(current["spec_digest"]),
        ) == (
            str(target["instance_id"]),
            str(target["session_id"]),
            str(target["desired_spec_digest"]),
        )
        if not exact_target:
            self.store.begin_channel_input_delivery(input_id)
            self.store.finish_channel_input_delivery(
                input_id,
                state="FAILED",
                delivery_state="REJECTED",
                detail="channel target changed before delivery",
            )
            return
        try:
            rollout_metadata = self._channel_source(binding_id, target)
        except (RuntimeFailureError, OSError, ValueError) as exc:
            detail = exc.detail if isinstance(exc, RuntimeFailureError) else str(exc)
            self.store.begin_channel_input_delivery(input_id)
            self.store.finish_channel_input_delivery(
                input_id,
                state="FAILED",
                delivery_state="REJECTED",
                detail=f"channel target attestation failed: {detail}",
            )
            return
        if target.get("provider") == "claude_code" and rollout_metadata.st_ino:
            self.store.pin_channel_transcript(
                input_id, str(target["rollout_path"]), rollout_metadata
            )
        try:
            private = self.store.begin_channel_input_delivery(
                input_id,
                dispatch_baseline_offset=rollout_metadata.st_size,
                expected_rollout_path=str(target["rollout_path"]),
                expected_rollout_device=rollout_metadata.st_dev,
                expected_rollout_inode=rollout_metadata.st_ino,
            )
        except KeyError:
            self.store.begin_channel_input_delivery(input_id)
            self.store.finish_channel_input_delivery(
                input_id,
                state="FAILED",
                delivery_state="REJECTED",
                detail="channel transcript changed before delivery",
            )
            return
        await self._send_claimed_channel_input(binding_id, input_id, target, private)

    async def _send_claimed_channel_input(
        self,
        binding_id: str,
        input_id: str,
        target: dict[str, Any],
        private: dict[str, Any],
    ) -> None:
        try:
            transport = (
                self.claude_turn_transport
                if target.get("provider") == "claude_code"
                else self.turn_transport
            )
            await transport.submit(
                session=str(target["tmux_session"]),
                pane=str(target["tmux_pane"]),
                input_text=str(private["input_text"]),
            )
        except ManagedTurnTransportError as exc:
            observed = self.store.channel_input(binding_id=binding_id, input_id=input_id)
            if observed is not None and observed["state"] in {"PREPARED", "FOLLOWUP"}:
                self.store.finish_channel_input_delivery(
                    input_id,
                    state="UNKNOWN" if exc.ambiguous else "FAILED",
                    delivery_state="AMBIGUOUS" if exc.ambiguous else "REJECTED",
                    detail=str(exc),
                )
        else:
            observed = self.store.channel_input(binding_id=binding_id, input_id=input_id)
            if observed is not None and observed["state"] in {"PREPARED", "FOLLOWUP"}:
                self.store.finish_channel_input_delivery(
                    input_id,
                    state="QUEUED",
                    delivery_state="ENTER_SENT",
                )

    def _channel_input_status(self, request_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        binding_id = _required_str(payload, "binding_id")
        input_id = _required_str(payload, "input_id")
        item = self.store.channel_input(binding_id=binding_id, input_id=input_id)
        if item is None:
            raise RuntimeFailureError(ErrorCode.CORRELATION_MISMATCH, "unknown channel input")
        item["recovery_pending"] = self.store.channel_recovery_pending(input_id)
        return self._ok(request_id, **item)

    async def _dispatch_channel_inputs_loop(self) -> None:
        while True:
            await self._observe_claude_channels()
            self.store.expire_unconfirmed_inputs(before=time.time() - 60.0)
            for binding_id in self.store.deferred_channel_input_bindings():
                try:
                    lock = self._managed_turn_locks.setdefault(binding_id, asyncio.Lock())
                    if lock.locked():
                        continue
                    async with lock:
                        binding_status = self.store.channel_neutral_binding_status(binding_id)
                        if (
                            binding_status is None
                            or not binding_status["configured"]
                            or binding_status["management_mode"] != "MANAGED"
                        ):
                            self.store.cancel_deferred_channel_inputs(
                                binding_id,
                                detail="binding was removed before deferred channel delivery",
                            )
                            continue
                        target = self._channel_target(binding_id)
                        if (
                            target is None
                            or target["management_mode"] != "MANAGED"
                            or target["lifecycle"] != "IDLE"
                            or target["active_turn_id"] is not None
                            or target["desired_spec_digest"] != target["applied_spec_digest"]
                        ):
                            continue
                        claimed = self.store.claim_deferred_channel_input(
                            binding_id=binding_id,
                            instance_id=str(target["instance_id"]),
                            session_id=str(target["session_id"]),
                            spec_digest=str(target["desired_spec_digest"]),
                        )
                        if claimed is not None and claimed["state"] == "PREPARED":
                            await self._deliver_channel_input(binding_id, str(claimed["input_id"]))
                except (KeyError, OSError, RuntimeError, ValueError) as exc:
                    logger.error(
                        "Deferred channel input dispatch blocked for binding %s: %s",
                        binding_id,
                        exc,
                    )
            await asyncio.sleep(self.evidence_interval)

    def _turn_status(self, request_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        binding_id = _required_str(payload, "binding_id")
        turn_id = _required_str(payload, "turn_id")
        turn = self.store.managed_turn(binding_id=binding_id, turn_id=turn_id)
        if turn is None:
            raise RuntimeFailureError(ErrorCode.CORRELATION_MISMATCH, "unknown managed turn")
        return self._ok(
            request_id,
            binding_id=binding_id,
            turn_id=turn_id,
            state=turn["state"],
            result=turn["result"],
            result_sha256=turn["result_sha256"],
            instance_id=turn["instance_id"],
            session_id=turn["session_id"],
            spec_digest=turn["spec_digest"],
            provider_turn_id=turn["provider_turn_id"],
            detail=turn["detail"],
        )

    async def _stop_turn(
        self,
        request_id: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        binding_id = _required_str(payload, "binding_id")
        turn_id = _required_str(payload, "turn_id")
        lock = self._managed_turn_locks.setdefault(binding_id, asyncio.Lock())
        async with lock:
            turn = self.store.stop_managed_turn(binding_id=binding_id, turn_id=turn_id)
            if turn is None:
                raise RuntimeFailureError(ErrorCode.CORRELATION_MISMATCH, "unknown managed turn")
            if turn["state"] == "STOPPED":
                return self._ok(request_id, binding_id=binding_id, turn_id=turn_id, stopped=True)
            if turn["state"] in {"COMPLETED", "FAILED"}:
                return self._ok(request_id, binding_id=binding_id, turn_id=turn_id, stopped=False)
            if turn["state"] == "PREPARED" and turn["delivery_state"] == "NOT_ATTEMPTED":
                self.store.mark_managed_turn_stopped(turn_id, detail="stopped before delivery")
                return self._ok(request_id, binding_id=binding_id, turn_id=turn_id, stopped=True)

            target = self.store.managed_turn_target(binding_id)
            provider_turn_id = turn["provider_turn_id"]
            exact_running = (
                target is not None
                and target["instance_id"] == turn["instance_id"]
                and provider_turn_id is not None
                and target["active_turn_id"] == provider_turn_id
            )
            if turn["state"] != "STOP_REQUESTED":
                try:
                    self.store.mark_managed_turn_stop_requested(
                        turn_id,
                        detail="stop intent persisted; awaiting exact provider turn",
                    )
                except KeyError:
                    refreshed = self.store.managed_turn(binding_id=binding_id, turn_id=turn_id)
                    return self._ok(
                        request_id,
                        binding_id=binding_id,
                        turn_id=turn_id,
                        stopped=bool(refreshed and refreshed["state"] == "STOPPED"),
                        reason="TURN_CHANGED_WHILE_REQUESTING_STOP",
                    )
                refreshed = self.store.managed_turn(binding_id=binding_id, turn_id=turn_id)
                if refreshed is None:
                    raise RuntimeFailureError(
                        ErrorCode.CORRELATION_MISMATCH, "stop intent disappeared"
                    )
                turn = refreshed
            stop_delivery_state = turn["stop_delivery_state"]
            if stop_delivery_state in {"SENDING", "SENT", "AMBIGUOUS"}:
                return self._ok(
                    request_id,
                    binding_id=binding_id,
                    turn_id=turn_id,
                    stopped=False,
                    reason="STOP_REQUESTED_AWAITING_EXACT_TERMINAL_EVIDENCE",
                )
            if not exact_running:
                return self._ok(
                    request_id,
                    binding_id=binding_id,
                    turn_id=turn_id,
                    stopped=False,
                    reason="STOP_INTENT_PENDING_EXACT_ACTIVE_TURN",
                )
            assert target is not None
            try:
                self.store.begin_managed_turn_stop_delivery(turn_id)
            except KeyError:
                return self._ok(
                    request_id,
                    binding_id=binding_id,
                    turn_id=turn_id,
                    stopped=False,
                    reason="STOP_DELIVERY_STATE_CHANGED",
                )
            try:
                await self.turn_transport.stop(
                    session=str(target["tmux_session"]),
                    pane=str(target["tmux_pane"]),
                )
            except ManagedTurnTransportError as exc:
                refreshed = self.store.managed_turn(binding_id=binding_id, turn_id=turn_id)
                if refreshed is not None and refreshed["state"] == "STOPPED":
                    return self._ok(
                        request_id,
                        binding_id=binding_id,
                        turn_id=turn_id,
                        stopped=True,
                    )
                try:
                    self.store.finish_managed_turn_stop_delivery(
                        turn_id,
                        state="AMBIGUOUS" if exc.ambiguous else "PENDING_TARGET",
                        detail=str(exc),
                    )
                except KeyError:
                    refreshed = self.store.managed_turn(binding_id=binding_id, turn_id=turn_id)
                    if refreshed is not None and refreshed["state"] == "STOPPED":
                        return self._ok(
                            request_id,
                            binding_id=binding_id,
                            turn_id=turn_id,
                            stopped=True,
                        )
                    return self._ok(
                        request_id,
                        binding_id=binding_id,
                        turn_id=turn_id,
                        stopped=False,
                        reason="STOP_DELIVERY_STATE_CHANGED",
                    )
                return self._ok(
                    request_id,
                    binding_id=binding_id,
                    turn_id=turn_id,
                    stopped=False,
                    reason=str(exc),
                )
            refreshed = self.store.managed_turn(binding_id=binding_id, turn_id=turn_id)
            if refreshed is not None and refreshed["state"] == "STOPPED":
                return self._ok(
                    request_id,
                    binding_id=binding_id,
                    turn_id=turn_id,
                    stopped=True,
                )
            try:
                self.store.finish_managed_turn_stop_delivery(
                    turn_id,
                    state="SENT",
                    detail="stop sent; awaiting exact provider terminal evidence",
                )
            except KeyError:
                refreshed = self.store.managed_turn(binding_id=binding_id, turn_id=turn_id)
                if refreshed is not None and refreshed["state"] == "STOPPED":
                    return self._ok(
                        request_id,
                        binding_id=binding_id,
                        turn_id=turn_id,
                        stopped=True,
                    )
                return self._ok(
                    request_id,
                    binding_id=binding_id,
                    turn_id=turn_id,
                    stopped=False,
                    reason="STOP_DELIVERY_STATE_CHANGED",
                )
            return self._ok(
                request_id,
                binding_id=binding_id,
                turn_id=turn_id,
                stopped=False,
                reason="STOP_REQUESTED_AWAITING_EXACT_TERMINAL_EVIDENCE",
            )

    def _session_view_profiles(self) -> dict[str, Path]:
        """Read the stable managed Codex profile set on the event-loop thread.

        A binding can switch accounts without invalidating transcript links that
        Runtime previously projected from another admitted account.  Provider
        selection still comes exclusively from each binding's effective spec;
        this broader read-only view does not authorize launches.
        """

        return discover_managed_profiles(self.config.profiles_root)

    def _project_session_view_once(self) -> None:
        view_root = self.config.sessions_view_root
        if view_root is None:
            return
        profiles = self._session_view_profiles()
        if profiles:
            result = project_session_transcripts(profiles=profiles, view_root=view_root)
            if result.removed:
                logger.info("Pruned %d archived transcript links from session view", result.removed)
        self._session_view_error = None

    async def _project_session_view(self) -> None:
        """Refresh the filesystem view without blocking IPC or watchdog pings."""

        async with self._session_view_lock:
            view_root = self.config.sessions_view_root
            if view_root is None:
                return
            # RuntimeStore owns a thread-affine SQLite connection. Resolve the
            # small profile set on the event-loop thread, then offload only the
            # bounded filesystem projection.
            profiles = self._session_view_profiles()
            if not profiles:
                self._session_view_error = None
                return
            projection = asyncio.create_task(
                asyncio.to_thread(
                    project_session_transcripts,
                    profiles=profiles,
                    view_root=view_root,
                )
            )
            try:
                result = await asyncio.shield(projection)
            except asyncio.CancelledError:
                # A worker thread cannot be cancelled. Wait for its bounded
                # filesystem transaction so a restarted daemon never projects
                # the same view concurrently with the old process.
                await projection
                raise
            if result.removed:
                logger.info("Pruned %d archived transcript links from session view", result.removed)
            self._session_view_error = None

    async def _session_view_loop(self) -> None:
        while True:
            try:
                await self._project_session_view()
            except (OSError, ValueError, SessionViewError) as exc:
                detail = f"{type(exc).__name__}: {exc}"
                if detail != self._session_view_error:
                    logger.error("Transcript projection failed: %s", detail)
                self._session_view_error = detail
            await asyncio.sleep(_SESSION_VIEW_REFRESH_SECONDS)

    def _child_exited(
        self,
        request_id: str,
        payload: dict[str, Any],
        peer_pid: int,
        peer_uid: int,
    ) -> dict[str, Any]:
        identity = _identity(payload)
        _verify_claimed_peer(identity, peer_pid=peer_pid, peer_uid=peer_uid)
        self.identity_verifier(identity)
        instance_id = _required_str(payload, "instance_id")
        binding_id = _required_str(payload, "binding_id")
        child_pid = _required_int(payload, "child_pid")
        child_starttime = _required_int(payload, "child_starttime")
        exit_code = _required_int(payload, "exit_code")
        registered = self.store.get_registered_instance(instance_id)
        if registered is None or (
            registered.binding_id != binding_id
            or registered.wrapper_pid != identity.pid
            or registered.wrapper_starttime != identity.starttime
            or registered.tmux_session != identity.tmux_session
            or registered.tmux_pane != identity.tmux_pane
        ):
            raise RuntimeFailureError(
                ErrorCode.CORRELATION_MISMATCH,
                "exited child does not match registered wrapper instance",
            )
        verify_process_executable_evidence(
            identity.pid,
            _wrapper_executable_from_launch(registered.launch_spec),
            verify_digest=False,
        )
        self.store.mark_instance_exited(
            instance_id=instance_id,
            binding_id=binding_id,
            wrapper_pid=identity.pid,
            wrapper_starttime=identity.starttime,
            child_pid=child_pid,
            child_starttime=child_starttime,
        )
        return self._ok(request_id, instance_id=instance_id, exit_code=exit_code)

    async def _reconcile_topic_config_loop(self) -> None:
        while True:
            with contextlib.suppress(OSError, ValueError):
                self._reconcile_topic_config_once()
            await asyncio.sleep(1.0)

    async def _reap_absent_wrappers_loop(self) -> None:
        while True:
            self._reap_absent_wrappers_once()
            await asyncio.sleep(self.evidence_interval)

    def _reap_absent_wrappers_once(self) -> None:
        for instance_id, pid, starttime, uid, _lifecycle in self.store.active_wrapper_identities():
            try:
                process_matches = proc_uid(pid) == uid and proc_starttime(pid) == starttime
            except (OSError, ValueError):
                process_matches = False
            if not process_matches:
                self.store.mark_instance_wrapper_absent(
                    instance_id=instance_id,
                    wrapper_pid=pid,
                    wrapper_starttime=starttime,
                )

        for identity in self.store.orphaned_channel_instances():
            try:
                if proc_starttime(identity["child_pid"]) == identity["child_starttime"]:
                    continue
            except ProcessLookupError:
                pass
            except FileNotFoundError:
                pass
            except (OSError, ValueError, IndexError):
                # No positive evidence of exit. Leave the claim for reconciliation.
                continue
            self.store.mark_instance_exited(**identity)

    def _reconcile_topic_config_once(self) -> None:
        snapshot = read_topic_config(self.config.topic_config_path)
        for binding in self.store.list_bindings(self.config.agent_instance_id):
            entry = snapshot.topic(binding.thread_id)
            effective = self.store.get_effective_spec(binding.binding_id)
            if entry is None or effective is None:
                mode = ManagementMode.CONFIG_DRIFT
            elif entry.engine != (
                "claude" if effective[0].provider == "claude_code" else effective[0].provider
            ):
                mode = ManagementMode.UNMANAGED
            elif (
                entry.cwd is not None
                and Path(entry.cwd).resolve() == Path(binding.canonical_cwd).resolve()
            ):
                mode = (
                    ManagementMode.MANAGED
                    if entry.exec_mode == "tmux"
                    else ManagementMode.UNSUPPORTED_CODEX_SUBPROCESS
                )
            else:
                mode = ManagementMode.CONFIG_DRIFT
            self.store.update_binding_observation(
                binding.binding_id,
                config_digest=snapshot.digest,
                management_mode=mode,
            )
            if mode == ManagementMode.UNSUPPORTED_CODEX_SUBPROCESS:
                self.store.enqueue_user_notification(
                    code=UserNotificationCode.UNSUPPORTED_CODEX_SUBPROCESS,
                    binding=binding,
                    event_ref=snapshot.digest,
                )

    async def _collect_applied_evidence_loop(self) -> None:
        while True:
            with contextlib.suppress(OSError, ValueError, RuntimeFailureError):
                self._collect_applied_evidence_once()
            await asyncio.sleep(self.evidence_interval)

    def _collect_applied_evidence_once(self, *, only_binding: str | None = None) -> None:
        states = read_tmux_states(self.config.tmux_state_path)
        if only_binding is None:
            self._revoke_stale_applied_evidence(states)
        for instance in self.store.pending_evidence_instances():
            if only_binding is not None and instance.binding_id != only_binding:
                continue
            binding = self.store.get_binding(instance.binding_id)
            if binding is None:
                continue
            matches = tuple(
                state
                for state in states
                if state.chat_id == binding.chat_id
                and state.thread_id == binding.thread_id
                and state.session_name == instance.tmux_session
                and state.provider == "codex"
                and Path(state.cwd).resolve() == Path(binding.canonical_cwd).resolve()
            )
            if len(matches) != 1:
                continue
            state = matches[0]
            if not state.session_id or not state.transcript_path:
                continue
            launch = instance.launch_spec
            raw_desired = launch.get("desired")
            if not isinstance(raw_desired, dict):
                continue
            spec = _desired_spec(raw_desired)
            codex_home = Path(_required_str(launch, "codex_home"))
            expected_fingerprint = _required_str(launch, "profile_fingerprint")
            current_fingerprint = profile_fingerprint(codex_home)
            profile_reattestation: tuple[str, str] | None = None
            if current_fingerprint != expected_fingerprint:
                if not expected_fingerprint.startswith("sha256:"):
                    continue
                profile_reattestation = (expected_fingerprint, current_fingerprint)
                expected_fingerprint = current_fingerprint
            if not expected_fingerprint.startswith("profile-v2:sha256:"):
                continue
            real_codex = Path(_required_str(launch, "real_codex"))
            expected_binary_digest = _required_str(launch, "real_codex_sha256")
            if file_sha256(real_codex) != expected_binary_digest:
                continue
            rollout_path = Path(state.transcript_path).resolve(strict=True)
            rollout_stat = rollout_path.stat()
            if not stat.S_ISREG(rollout_stat.st_mode):
                continue
            if rollout_stat.st_uid != os.getuid():
                continue
            scope = launch.get("observation_scope")
            boundary = launch.get("resume_boundary")
            if scope == "resume":
                try:
                    verify_boundary(
                        boundary,
                        rollout_path,
                        rollout_stat.st_dev,
                        rollout_stat.st_ino,
                        state.session_id,
                    )
                except (ValueError, OSError):
                    if instance.instance_id not in self._rollout_observer_faults:
                        logger.error(
                            "Resume transcript mismatch for instance %s", instance.instance_id
                        )
                        self._rollout_observer_faults.add(instance.instance_id)
                    continue
            elif self.store.session_owner(state.session_id) is not None:
                # A fresh launch never inherits a previously registered transcript.
                continue
            # Bind a first receipt only to a file actually open in this child.
            if self.store.has_initial_input(instance.instance_id) and (
                scope != "new" or not _child_owns_rollout(instance.child_pid, rollout_stat)
            ):
                continue
            process_evidence = self.child_verifier(
                child_pid=instance.child_pid,
                child_starttime=instance.child_starttime,
                wrapper_pid=instance.wrapper_pid,
                codex_home=codex_home,
                model=spec.model,
                reasoning_effort=spec.reasoning_effort,
                real_codex=real_codex,
            )
            evidence: dict[str, object] = {
                **process_evidence,
                "spec_digest": spec.spec_digest,
                "account_profile": spec.account_profile,
                "profile_fingerprint": expected_fingerprint,
                "real_codex_version": _required_str(launch, "real_codex_version"),
                "real_codex_sha256": expected_binary_digest,
                "session_id": state.session_id,
                "rollout_path": str(rollout_path),
                "observation_scope": scope,
                "resume_boundary": boundary,
                "rollout_device": rollout_stat.st_dev,
                "rollout_inode": rollout_stat.st_ino,
                "wrapper_pid": instance.wrapper_pid,
                "wrapper_starttime": instance.wrapper_starttime,
                "wrapper_identity": instance.launch_spec.get("wrapper_identity"),
                "daemon_boot_id": instance.daemon_boot_id,
                "connection_generation": instance.connection_generation,
                "tmux_session": instance.tmux_session,
                "tmux_pane": instance.tmux_pane,
            }
            self.store.record_applied_spec(
                instance_id=instance.instance_id,
                binding_id=instance.binding_id,
                spec=spec,
                evidence=evidence,
                session_id=state.session_id,
                account_profile=spec.account_profile,
                rollout_path=str(rollout_path),
                rollout_device=rollout_stat.st_dev,
                rollout_inode=rollout_stat.st_ino,
                profile_reattestation=profile_reattestation,
            )

    def _revoke_stale_applied_evidence(self, states: tuple[UpstreamTmuxState, ...]) -> None:
        """Do not keep a previous rollout attached to a newly respawned child."""

        for target in self.store.rollout_observation_targets():
            binding = self.store.get_binding(target.binding_id)
            if binding is None:
                continue
            matching = tuple(
                state
                for state in states
                if state.chat_id == binding.chat_id
                and state.thread_id == binding.thread_id
                and state.session_name == target.tmux_session
                and state.provider == "codex"
                and Path(state.cwd).resolve() == Path(binding.canonical_cwd).resolve()
            )
            current_path: Path | None = None
            if len(matching) == 1 and matching[0].transcript_path:
                with contextlib.suppress(OSError, RuntimeError):
                    current_path = Path(matching[0].transcript_path).resolve(strict=True)
            if (
                len(matching) != 1
                or matching[0].session_id != target.session_id
                or current_path != Path(target.rollout_path)
            ):
                self.store.revoke_stale_applied_spec(
                    instance_id=target.instance_id,
                    session_id=target.session_id,
                    rollout_path=target.rollout_path,
                )

    async def _observe_codex_rollouts_loop(self) -> None:
        while True:
            for target in self.store.rollout_observation_targets():
                try:
                    self._observe_codex_rollout(target)
                    self._rollout_observer_faults.discard(target.instance_id)
                except (OSError, ValueError, RolloutContractError) as exc:
                    if target.instance_id not in self._rollout_observer_faults:
                        logger.error(
                            "Codex rollout observer blocked for instance %s: %s",
                            target.instance_id,
                            exc,
                        )
                        self._rollout_observer_faults.add(target.instance_id)
            await asyncio.sleep(self.evidence_interval)

    def _verified_retirement_origin(self, instance_id: str) -> bool:
        evidence: dict[str, Any] = self.store.get_applied_evidence(instance_id) or {}
        if evidence.get("observed_event_id") and not evidence.get("observed_current_launch"):
            return False
        if evidence.get("observation_scope") == "resume":
            try:
                verify_boundary(
                    evidence.get("resume_boundary"),
                    Path(evidence["rollout_path"]),
                    evidence["rollout_device"],
                    evidence["rollout_inode"],
                    evidence["session_id"],
                )
            except (OSError, ValueError, KeyError, TypeError):
                return False
        return True

    async def _retire_pending_loop(self) -> None:
        while True:
            await self._retire_pending_once()
            await asyncio.sleep(self.evidence_interval)

    async def _retire_pending_once(self) -> None:
        for candidate in self.store.retirement_candidates():
            binding = self.store.get_binding(candidate.binding_id)
            if binding is None:
                continue
            try:
                snapshot = read_topic_config(self.config.topic_config_path)
                entry = snapshot.topic(binding.thread_id)
                effective = self.store.get_effective_spec(binding.binding_id)
                expected_engine = (
                    "claude"
                    if effective is not None and effective[0].provider == "claude_code"
                    else "codex"
                )
                config_is_current = (
                    entry is not None
                    and entry.engine == expected_engine
                    and entry.exec_mode == "tmux"
                    and entry.cwd is not None
                    and Path(entry.cwd).resolve() == Path(binding.canonical_cwd).resolve()
                    and binding.management_mode == ManagementMode.MANAGED
                    and binding.config_digest == snapshot.digest
                )
            except (OSError, ValueError):
                config_is_current = False
            if not config_is_current:
                continue
            identity = WrapperIdentity(
                pid=candidate.wrapper_pid,
                starttime=candidate.wrapper_starttime,
                uid=os.getuid(),
                tmux_session=candidate.tmux_session,
                tmux_pane=candidate.tmux_pane,
                cwd=candidate.canonical_cwd,
            )
            try:
                lock = self._managed_turn_locks.setdefault(candidate.binding_id, asyncio.Lock())
                async with lock:
                    if candidate.instance_id in self._rollout_observer_faults:
                        continue
                    if candidate not in self.store.retirement_candidates():
                        continue
                    evidence = self.store.get_applied_evidence(candidate.instance_id) or {}
                    if evidence.get("observed_event_id") and not evidence.get(
                        "observed_current_launch"
                    ):
                        continue
                    if evidence.get("provider") == "codex":
                        self._revoke_stale_applied_evidence(
                            read_tmux_states(self.config.tmux_state_path)
                        )
                        target = next(
                            (
                                t
                                for t in self.store.rollout_observation_targets()
                                if t.instance_id == candidate.instance_id
                            ),
                            None,
                        )
                        if target is None:
                            continue
                        self._observe_codex_rollout(target)
                        cursor = self.store.rollout_observation_cursor(
                            instance_id=target.instance_id,
                            rollout_device=target.rollout_device,
                            rollout_inode=target.rollout_inode,
                        )
                        stat_now = Path(target.rollout_path).stat()
                        if (stat_now.st_dev, stat_now.st_ino, stat_now.st_size) != (
                            target.rollout_device,
                            target.rollout_inode,
                            cursor.offset,
                        ) or candidate not in self.store.retirement_candidates():
                            continue
                    await asyncio.to_thread(self.retirement_executor, identity)
                    self.store.mark_instance_retired(candidate)
            except (OSError, ValueError, RuntimeFailureError, subprocess.SubprocessError):
                continue

    def _observe_codex_rollout(self, target: RolloutObservationTarget) -> None:
        evidence = self.store.get_applied_evidence(target.instance_id) or {}
        scope = evidence.get("observation_scope")
        boundary = evidence.get("resume_boundary")
        start = 0
        if scope == "resume" or boundary is not None:
            start = verify_boundary(
                boundary,
                Path(target.rollout_path),
                target.rollout_device,
                target.rollout_inode,
                target.session_id,
            )
        cursor = self.store.rollout_observation_cursor(
            instance_id=target.instance_id,
            rollout_device=target.rollout_device,
            rollout_inode=target.rollout_inode,
        )
        if scope is None and cursor.offset == 0 and evidence.get("wrapper_identity"):
            raise RolloutContractError("missing launch boundary and durable observer cursor")
        if cursor.offset < start:
            raise RolloutContractError("observer precedes launch boundary")
        self._recover_stopped_codex_turns(target)
        self._recover_unknown_codex_turns(target)
        scanned = scan_rollout(
            Path(target.rollout_path),
            codex_version=target.codex_version,
            start_offset=cursor.offset,
            expected_device=target.rollout_device,
            expected_inode=target.rollout_inode,
        )
        if scanned.skipped_oversized_records:
            logger.warning(
                "Skipped %d oversized non-lifecycle Codex rollout record(s) for instance %s",
                scanned.skipped_oversized_records,
                target.instance_id,
            )
        lifecycle = target.lifecycle
        active_turn_id = cursor.active_turn_id
        pending_model = cursor.pending_model
        pending_effort = cursor.pending_reasoning_effort
        pending_evidence = cursor.pending_evidence_digest
        pending_turn_id = cursor.pending_turn_id
        if active_turn_id is not None and self.store.active_input_provider_state(
            instance_id=target.instance_id,
            provider_turn_id=active_turn_id,
        ) in {"COMPLETED", "FAILED", "STOPPED"}:
            lifecycle = LifecycleState.IDLE
            active_turn_id = None
            if pending_turn_id == cursor.active_turn_id:
                pending_model = None
                pending_effort = None
                pending_evidence = None
                pending_turn_id = None
        for signal in scanned.signals:
            if signal.kind == RolloutSignalKind.TURN_STARTED and signal.turn_id is not None:
                lifecycle = LifecycleState.BUSY
                active_turn_id = signal.turn_id
            elif (
                signal.kind == RolloutSignalKind.TURN_INPUT
                and lifecycle == LifecycleState.BUSY
                and active_turn_id is not None
                and signal.input_sha256 is not None
            ):
                correlated = self.store.correlate_managed_turn(
                    binding_id=target.binding_id,
                    instance_id=target.instance_id,
                    provider_turn_id=active_turn_id,
                    signal_offset=signal.end_offset,
                    input_sha256=signal.input_sha256,
                )
                if correlated is None:
                    self.store.correlate_channel_input(
                        binding_id=target.binding_id,
                        instance_id=target.instance_id,
                        provider_turn_id=active_turn_id,
                        signal_offset=signal.end_offset,
                        input_sha256=signal.input_sha256,
                    )
            elif (
                signal.kind == RolloutSignalKind.TURN_CONTEXT
                and lifecycle == LifecycleState.BUSY
                and signal.turn_id == active_turn_id
            ):
                pending_model = signal.model
                pending_effort = signal.reasoning_effort
                pending_evidence = signal.evidence_digest
                pending_turn_id = signal.turn_id
            elif (
                signal.kind == RolloutSignalKind.TURN_COMPLETED
                and signal.turn_id is not None
                and signal.turn_id == active_turn_id
            ):
                completed = self.store.complete_managed_turn(
                    instance_id=target.instance_id,
                    provider_turn_id=signal.turn_id,
                    result=signal.result,
                )
                if completed is None:
                    self.store.complete_channel_input(
                        instance_id=target.instance_id,
                        provider_turn_id=signal.turn_id,
                        result=signal.result,
                    )
                lifecycle = LifecycleState.IDLE
                active_turn_id = None
            elif (
                signal.kind == RolloutSignalKind.TURN_ABORTED
                and signal.turn_id is not None
                and signal.turn_id == active_turn_id
            ):
                aborted = self.store.abort_managed_turn(
                    instance_id=target.instance_id,
                    provider_turn_id=signal.turn_id,
                    reason=signal.abort_reason,
                )
                if aborted is None:
                    self.store.abort_channel_input(
                        instance_id=target.instance_id,
                        provider_turn_id=signal.turn_id,
                        reason=signal.abort_reason,
                    )
                lifecycle = LifecycleState.IDLE
                active_turn_id = None
                if pending_turn_id == signal.turn_id:
                    pending_model = None
                    pending_effort = None
                    pending_evidence = None
                    pending_turn_id = None

        sequence = cursor.observation_sequence
        last_model = cursor.last_model or target.applied_model
        last_effort = cursor.last_reasoning_effort or target.applied_reasoning_effort
        if (
            scanned.at_eof
            and pending_model is not None
            and pending_effort is not None
            and pending_evidence is not None
            and pending_turn_id is not None
        ):
            effective = self.store.get_effective_spec(target.binding_id)
            if effective is None:
                raise ValueError("observed binding has no local effective spec")
            spec, _codex_home, _profile_fingerprint = effective
            observed = (pending_model, pending_effort)
            if (
                scope in {"new", "resume"}
                and observed != (last_model, last_effort)
                and observed
                != (
                    spec.model,
                    spec.reasoning_effort,
                )
            ):
                sequence += 1
                evidence_digest = sha256_digest(
                    {
                        "instance_id": target.instance_id,
                        "rollout_device": target.rollout_device,
                        "rollout_inode": target.rollout_inode,
                        "session_id": target.session_id,
                        "turn_id": pending_turn_id,
                        "provider_evidence_digest": pending_evidence,
                        "launch_boundary": boundary,
                        "observed_end": scanned.next_offset,
                    }
                )
                self.store.record_observed_proposal(
                    ObservedSpecProposal(
                        binding_id=target.binding_id,
                        base_generation_id=spec.generation_id,
                        base_revision=spec.revision,
                        base_spec_digest=spec.spec_digest,
                        model=pending_model,
                        reasoning_effort=pending_effort,
                        instance_id=target.instance_id,
                        observation_sequence=sequence,
                        evidence_digest=evidence_digest,
                    ),
                    current_launch=True,
                )
            last_model = pending_model
            last_effort = pending_effort
            pending_model = None
            pending_effort = None
            pending_evidence = None
            pending_turn_id = None
        self.store.save_rollout_observation_cursor(
            instance_id=target.instance_id,
            rollout_device=target.rollout_device,
            rollout_inode=target.rollout_inode,
            cursor=RolloutObservationCursor(
                offset=scanned.next_offset,
                observation_sequence=sequence,
                last_model=last_model,
                last_reasoning_effort=last_effort,
                active_turn_id=active_turn_id,
                pending_model=pending_model,
                pending_reasoning_effort=pending_effort,
                pending_evidence_digest=pending_evidence,
                pending_turn_id=pending_turn_id,
            ),
            lifecycle=str(lifecycle),
        )

    def _recover_unknown_codex_turns(self, target: RolloutObservationTarget) -> None:
        """Reconcile old UNKNOWN rows without provider input or cursor rewind."""

        for turn in self.store.unknown_managed_turn_recovery_candidates(
            instance_id=target.instance_id
        ):
            if (
                turn["binding_id"] != target.binding_id
                or turn["session_id"] != target.session_id
                or turn["rollout_path"] != target.rollout_path
                or turn["rollout_device"] != target.rollout_device
                or turn["rollout_inode"] != target.rollout_inode
                or turn["spec_digest"] != target.applied_spec_digest
            ):
                continue
            rollout_size = Path(target.rollout_path).stat().st_size
            turn_id = str(turn["turn_id"])
            if self._unknown_recovery_sizes.get(turn_id) == rollout_size:
                continue
            self._unknown_recovery_sizes[turn_id] = rollout_size
            offset = int(turn["baseline_offset"])
            signals: list[RolloutSignal] = []
            range_proofs: list[RolloutRangeProof] = []
            for _ in range(32):
                scanned = scan_rollout(
                    Path(target.rollout_path),
                    codex_version=target.codex_version,
                    start_offset=offset,
                    expected_device=target.rollout_device,
                    expected_inode=target.rollout_inode,
                )
                if scanned.skipped_oversized_records or scanned.range_proof is None:
                    break
                range_proofs.append(scanned.range_proof)
                signals.extend(scanned.signals)
                if len(signals) > 1024:
                    break
                recovered = recover_managed_turn_terminal(
                    tuple(signals),
                    expected_input_sha256=str(turn["input_sha256"]),
                )
                if recovered is not None:
                    validate_rollout_range_proofs(
                        Path(target.rollout_path),
                        expected_device=target.rollout_device,
                        expected_inode=target.rollout_inode,
                        proofs=range_proofs,
                    )
                    self.store.recover_unknown_managed_turn_terminal(
                        turn_id=turn_id,
                        provider_turn_id=recovered.provider_turn_id,
                        result=recovered.result,
                        expected_instance_id=target.instance_id,
                        expected_session_id=target.session_id,
                        expected_spec_digest=target.applied_spec_digest,
                        expected_input_sha256=str(turn["input_sha256"]),
                        expected_rollout_path=target.rollout_path,
                        expected_rollout_device=target.rollout_device,
                        expected_rollout_inode=target.rollout_inode,
                        expected_baseline_offset=int(turn["baseline_offset"]),
                    )
                    break
                if scanned.at_eof or scanned.next_offset <= offset:
                    break
                offset = scanned.next_offset

        for item in self.store.unknown_channel_input_recovery_candidates(
            instance_id=target.instance_id
        ):
            if (
                item["binding_id"] != target.binding_id
                or item["session_id"] != target.session_id
                or item["rollout_path"] != target.rollout_path
                or item["rollout_device"] != target.rollout_device
                or item["rollout_inode"] != target.rollout_inode
                or item["spec_digest"] != target.applied_spec_digest
            ):
                continue
            rollout_size = Path(target.rollout_path).stat().st_size
            input_id = str(item["input_id"])
            recovery_key = f"channel:{input_id}"
            if self._unknown_recovery_sizes.get(recovery_key) == rollout_size:
                continue
            self._unknown_recovery_sizes[recovery_key] = rollout_size
            offset = int(item["dispatch_baseline_offset"])
            signals = []
            range_proofs = []
            for _ in range(32):
                scanned = scan_rollout(
                    Path(target.rollout_path),
                    codex_version=target.codex_version,
                    start_offset=offset,
                    expected_device=target.rollout_device,
                    expected_inode=target.rollout_inode,
                )
                if scanned.skipped_oversized_records or scanned.range_proof is None:
                    break
                range_proofs.append(scanned.range_proof)
                signals.extend(scanned.signals)
                if len(signals) > 1024:
                    break
                recovered = recover_managed_turn_terminal(
                    tuple(signals),
                    expected_input_sha256=str(item["input_sha256"]),
                )
                if recovered is not None:
                    validate_rollout_range_proofs(
                        Path(target.rollout_path),
                        expected_device=target.rollout_device,
                        expected_inode=target.rollout_inode,
                        proofs=range_proofs,
                    )
                    self.store.recover_unknown_channel_input_terminal(
                        input_id=input_id,
                        provider_turn_id=recovered.provider_turn_id,
                        result=recovered.result,
                        expected_binding_id=target.binding_id,
                        expected_source_kind=str(item["source_kind"]),
                        expected_source_event_id=str(item["source_event_id"]),
                        expected_source_chat_id=int(item["source_chat_id"]),
                        expected_source_thread_id=int(item["source_thread_id"]),
                        expected_source_actor_id=int(item["source_actor_id"]),
                        expected_instance_id=target.instance_id,
                        expected_session_id=target.session_id,
                        expected_spec_digest=target.applied_spec_digest,
                        expected_input_sha256=str(item["input_sha256"]),
                        expected_rollout_path=target.rollout_path,
                        expected_rollout_device=target.rollout_device,
                        expected_rollout_inode=target.rollout_inode,
                        expected_baseline_offset=int(item["baseline_offset"]),
                        expected_dispatch_baseline_offset=int(item["dispatch_baseline_offset"]),
                    )
                    break
                if scanned.at_eof or scanned.next_offset <= offset:
                    break
                offset = scanned.next_offset

    def _recover_stopped_codex_turns(self, target: RolloutObservationTarget) -> None:
        """Reconcile exact interrupted stop evidence without rewinding the live cursor."""

        for turn in self.store.stopped_managed_turn_recovery_candidates(
            instance_id=target.instance_id
        ):
            if (
                turn["binding_id"] != target.binding_id
                or turn["session_id"] != target.session_id
                or turn["rollout_path"] != target.rollout_path
                or turn["rollout_device"] != target.rollout_device
                or turn["rollout_inode"] != target.rollout_inode
                or turn["spec_digest"] != target.applied_spec_digest
            ):
                continue
            rollout_size = Path(target.rollout_path).stat().st_size
            turn_id = str(turn["turn_id"])
            if self._stopped_recovery_sizes.get(turn_id) == rollout_size:
                continue
            self._stopped_recovery_sizes[turn_id] = rollout_size
            offset = int(turn["baseline_offset"])
            signals: list[RolloutSignal] = []
            range_proofs: list[RolloutRangeProof] = []
            for _ in range(32):
                scanned = scan_rollout(
                    Path(target.rollout_path),
                    codex_version=target.codex_version,
                    start_offset=offset,
                    expected_device=target.rollout_device,
                    expected_inode=target.rollout_inode,
                )
                if scanned.skipped_oversized_records or scanned.range_proof is None:
                    break
                range_proofs.append(scanned.range_proof)
                signals.extend(scanned.signals)
                if len(signals) > 1024:
                    break
                recovered = recover_managed_turn_abort(
                    tuple(signals),
                    expected_provider_turn_id=str(turn["provider_turn_id"]),
                    expected_input_sha256=str(turn["input_sha256"]),
                )
                if recovered is not None:
                    validate_rollout_range_proofs(
                        Path(target.rollout_path),
                        expected_device=target.rollout_device,
                        expected_inode=target.rollout_inode,
                        proofs=range_proofs,
                    )
                    committed = self.store.recover_stopped_managed_turn_abort(
                        turn_id=turn_id,
                        expected_binding_id=target.binding_id,
                        expected_instance_id=target.instance_id,
                        expected_session_id=target.session_id,
                        expected_spec_digest=target.applied_spec_digest,
                        expected_input_sha256=str(turn["input_sha256"]),
                        expected_rollout_path=target.rollout_path,
                        expected_rollout_device=target.rollout_device,
                        expected_rollout_inode=target.rollout_inode,
                        expected_baseline_offset=int(turn["baseline_offset"]),
                        expected_provider_turn_id=recovered.provider_turn_id,
                        expected_delivery_state=str(turn["delivery_state"]),
                        expected_stop_delivery_state=str(turn["stop_delivery_state"]),
                    )
                    if not committed:
                        # A legitimate delivery-state transition may race the
                        # proof.  The full-row CAS correctly rejects the stale
                        # witness, but the same immutable terminal bytes must be
                        # retried against a fresh row even if the rollout size is
                        # unchanged.
                        self._stopped_recovery_sizes.pop(turn_id, None)
                    break
                if scanned.at_eof or scanned.next_offset <= offset:
                    break
                offset = scanned.next_offset

    def _cache(
        self,
        request_id: str,
        request_digest: str,
        result: dict[str, Any],
        *,
        durable: bool,
    ) -> None:
        self._results[request_id] = (request_digest, result)
        self._results.move_to_end(request_id)
        if durable:
            self.store.put_request_result(request_id, request_digest, result)
        while len(self._results) > 1024:
            self._results.popitem(last=False)

    def _ok(self, request_id: str, **payload: Any) -> dict[str, Any]:
        return versioned(
            "response",
            request_id,
            ok=True,
            daemon_boot_id=self.boot_id,
            **payload,
        )

    def _error(self, request_id: str, code: ErrorCode, detail: str) -> dict[str, Any]:
        return versioned(
            "response",
            request_id,
            ok=False,
            daemon_boot_id=self.boot_id,
            error={"code": code, "detail": detail},
        )


def _wrapper_executable_from_launch(launch: dict[str, Any]) -> object:
    wrapper_identity = launch.get("wrapper_identity")
    if not isinstance(wrapper_identity, dict):
        raise RuntimeFailureError(
            ErrorCode.CORRELATION_MISMATCH,
            "registered wrapper process identity is absent",
        )
    return wrapper_identity.get("executable")


def _identity(payload: dict[str, Any]) -> WrapperIdentity:
    wrapper = payload.get("wrapper")
    if not isinstance(wrapper, dict):
        raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "wrapper identity is required")
    return WrapperIdentity(
        pid=_required_int(wrapper, "pid"),
        starttime=_required_int(wrapper, "starttime"),
        uid=_required_int(wrapper, "uid"),
        tmux_session=_required_str(payload, "tmux_session"),
        tmux_pane=_required_str(payload, "tmux_pane"),
        cwd=_required_str(payload, "cwd"),
    )


def _required_str(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, f"{key} must be a non-empty string")
    return value


def _required_int(payload: dict[str, Any], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int):
        raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, f"{key} must be an integer")
    return value


def _verify_claimed_peer(
    identity: WrapperIdentity,
    *,
    peer_pid: int,
    peer_uid: int,
) -> None:
    if identity.pid != peer_pid or identity.uid != peer_uid:
        raise RuntimeFailureError(
            ErrorCode.INVALID_REQUEST,
            "claimed wrapper PID/UID does not match Unix peer credentials",
        )


def _desired_spec(payload: dict[str, Any]) -> DesiredSpec:
    try:
        spec = DesiredSpec(
            binding_id=_required_str(payload, "binding_id"),
            agent_instance_id=_required_str(payload, "agent_instance_id"),
            project_id=_required_str(payload, "project_id"),
            canonical_cwd=_required_str(payload, "canonical_cwd"),
            provider=_required_str(payload, "provider"),
            account_profile=_required_str(payload, "account_profile"),
            model=_required_str(payload, "model"),
            reasoning_effort=_required_str(payload, "reasoning_effort"),
            generation_id=_required_str(payload, "generation_id"),
            revision=_required_int(payload, "revision"),
            spec_digest=_required_str(payload, "spec_digest"),
            source_kind=_optional_str(payload, "source_kind", max_length=64),
            source_ref=_optional_str(payload, "source_ref", max_length=256),
        )
    except TypeError as exc:
        raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, str(exc)) from exc
    if not spec.verify_digest():
        raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, "desired spec digest mismatch")
    return spec


def _optional_str(
    payload: dict[str, Any],
    key: str,
    *,
    max_length: int,
) -> str | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, str) or not value or len(value) > max_length:
        raise RuntimeFailureError(ErrorCode.INVALID_REQUEST, f"invalid {key}")
    return value


def _child_owns_rollout(pid: int, expected: os.stat_result) -> bool:
    try:
        for fd in Path(f"/proc/{pid}/fd").iterdir():
            try:
                meta = fd.stat()
            except OSError:
                continue
            if (meta.st_dev, meta.st_ino) == (expected.st_dev, expected.st_ino):
                return True
    except OSError:
        return False
    return False
