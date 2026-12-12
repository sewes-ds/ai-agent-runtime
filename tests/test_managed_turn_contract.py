import asyncio
import contextlib
import json
import os
import uuid
from dataclasses import replace
from pathlib import Path

import pytest

from ai_agent_runtime.config import RuntimeConfig
from ai_agent_runtime.daemon import server as server_module
from ai_agent_runtime.daemon.server import RuntimeServer
from ai_agent_runtime.domain import (
    DesiredSpec,
    RolloutObservationCursor,
    RuntimeBinding,
    sha256_digest,
)
from ai_agent_runtime.ipc.client import request
from ai_agent_runtime.ipc.protocol import versioned
from ai_agent_runtime.process_safety import proc_starttime, profile_fingerprint
from ai_agent_runtime.providers.codex.managed_turn import ManagedTurnTransportError
from ai_agent_runtime.providers.codex.rollout import RolloutContractError
from ai_agent_runtime.state.store import RuntimeStore
from ai_agent_runtime.telegram_upstream.topic_config import read_topic_config


class RecordingTransport:
    def __init__(self) -> None:
        self.submissions: list[tuple[str, str, str]] = []
        self.stops: list[tuple[str, str]] = []

    async def submit(self, *, session: str, pane: str, input_text: str) -> None:
        self.submissions.append((session, pane, input_text))

    async def stop(self, *, session: str, pane: str) -> None:
        self.stops.append((session, pane))


def _append(path: Path, record: object) -> None:
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(record) + "\n")


def _managed_daemon(
    tmp_path: Path, transport: RecordingTransport
) -> tuple[RuntimeServer, Path, DesiredSpec]:
    project = tmp_path / "project"
    project.mkdir()
    profiles_root = tmp_path / "profiles"
    profile = profiles_root / "work"
    profile.mkdir(parents=True)
    topic_config = tmp_path / "topics.json"
    topic_config.write_text(
        json.dumps(
            {
                "topics": {
                    "42": {
                        "cwd": str(project),
                        "engine": "codex",
                        "exec_mode": "tmux",
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    tmux_state = tmp_path / "tmux-state.json"
    tmux_state.write_text("{}", encoding="utf-8")
    config = replace(
        RuntimeConfig.defaults(),
        agent_instance_id="agent-1",
        forum_chat_id=-1001,
        state_dir=tmp_path / "state",
        database_path=tmp_path / "state/runtime.sqlite",
        socket_path=tmp_path / "run/runtime.sock",
        topic_config_path=topic_config,
        tmux_state_path=tmux_state,
        profiles_root=profiles_root,
        retirement_enabled=False,
    )
    daemon = RuntimeServer(
        config,
        turn_transport=transport,
        evidence_interval=1000.0,
        child_verifier=lambda **kwargs: {
            "actual_codex_home": str(kwargs["codex_home"]),
            "actual_model": kwargs["model"],
            "actual_reasoning_effort": kwargs["reasoning_effort"],
        },
    )
    binding = RuntimeBinding(
        binding_id="binding-1",
        agent_instance_id="agent-1",
        chat_id=-1001,
        thread_id=42,
        project_id="project-1",
        canonical_cwd=str(project),
        expected_tmux_session="cc-n1001-42",
        config_digest=read_topic_config(topic_config).digest,
    )
    daemon.store.upsert_binding(binding)
    spec = DesiredSpec.build(
        binding_id=binding.binding_id,
        agent_instance_id=binding.agent_instance_id,
        project_id=binding.project_id,
        canonical_cwd=binding.canonical_cwd,
        provider="codex",
        account_profile="work",
        model="gpt-test",
        reasoning_effort="high",
        generation_id="gen-1",
        revision=1,
    )
    daemon.store.put_effective_spec(
        spec,
        codex_home=profile,
        profile_fingerprint=profile_fingerprint(profile),
    )
    pid = os.getpid()
    daemon.store.record_instance(
        instance_id="instance-1",
        binding_id=binding.binding_id,
        wrapper_pid=pid,
        wrapper_starttime=proc_starttime(pid),
        child_pid=pid,
        child_starttime=proc_starttime(pid),
        tmux_session=binding.expected_tmux_session,
        tmux_pane="%1",
        lifecycle="IDLE",
        applied_digest=spec.spec_digest,
    )
    rollout = tmp_path / "rollout.jsonl"
    rollout.write_text("{}\n", encoding="utf-8")
    rollout.chmod(0o600)
    rollout_stat = rollout.stat()
    daemon.store.record_applied_spec(
        instance_id="instance-1",
        binding_id=binding.binding_id,
        spec=spec,
        evidence={
            "rollout_path": str(rollout),
            "rollout_device": rollout_stat.st_dev,
            "rollout_inode": rollout_stat.st_ino,
            "session_id": "session-1",
            "real_codex_version": "codex-cli 0.174.0",
        },
        session_id="session-1",
        account_profile="work",
        rollout_path=str(rollout),
        rollout_device=rollout_stat.st_dev,
        rollout_inode=rollout_stat.st_ino,
    )
    tmux_state.write_text(
        json.dumps(
            {
                "-1001:42": {
                    "session_name": "cc-n1001-42",
                    "cwd": str(project),
                    "provider": "codex",
                    "session_id": "session-1",
                    "transcript_path": str(rollout),
                }
            }
        ),
        encoding="utf-8",
    )
    return daemon, rollout, spec


async def _exact_running_turn(
    daemon: RuntimeServer,
    rollout: Path,
    *,
    provider_turn_id: str = "provider-active-stop",
    request_stop: bool = True,
) -> str:
    accepted = await daemon._submit_turn(
        "submit-active-stop",
        {
            "binding_id": "binding-1",
            "idempotency_key": "active-stop",
            "input": "bounded active stop input",
            "metadata": {},
        },
    )
    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {"type": "task_started", "turn_id": provider_turn_id},
        },
    )
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [
                    {"type": "input_text", "text": "bounded active stop input"}
                ],
            },
        },
    )
    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
    turn_id = str(accepted["turn_id"])
    running = daemon.store.managed_turn(binding_id="binding-1", turn_id=turn_id)
    assert running is not None
    assert running["state"] == "RUNNING"
    assert running["provider_turn_id"] == provider_turn_id
    if not request_stop:
        return turn_id
    stopped = await daemon._stop_turn(
        "stop-active-turn",
        {"binding_id": "binding-1", "turn_id": turn_id},
    )
    assert stopped["stopped"] is False
    assert stopped["reason"] == "STOP_REQUESTED_AWAITING_EXACT_TERMINAL_EVIDENCE"
    pending = daemon.store.managed_turn(binding_id="binding-1", turn_id=turn_id)
    assert pending is not None
    assert pending["state"] == "STOP_REQUESTED"
    assert pending["stop_delivery_state"] == "SENT"
    return turn_id


@pytest.mark.asyncio
async def test_managed_turn_socket_lifecycle_is_idempotent_and_exact(tmp_path: Path) -> None:
    transport = RecordingTransport()
    daemon, rollout, spec = _managed_daemon(tmp_path, transport)
    server_task = asyncio.create_task(daemon.serve())
    try:
        for _ in range(100):
            if daemon.config.socket_path.exists():
                break
            await asyncio.sleep(0.01)

        submit = versioned(
            "submit_turn",
            str(uuid.uuid4()),
            binding_id="binding-1",
            idempotency_key="task-1:event-1",
            input="technical acceptance prompt",
            metadata={"task_id": "task-1", "event_id": "event-1"},
        )
        accepted = await request(daemon.config.socket_path, submit)
        assert accepted["ok"] is True, accepted
        assert accepted["state"] == "QUEUED"
        assert accepted["spec_digest"] == spec.spec_digest
        assert transport.submissions == [("cc-n1001-42", "%1", "technical acceptance prompt")]

        replay = dict(submit)
        replay["request_id"] = str(uuid.uuid4())
        replayed = await request(daemon.config.socket_path, replay)
        assert replayed["turn_id"] == accepted["turn_id"]
        assert len(transport.submissions) == 1

        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {"type": "task_started", "turn_id": "provider-turn-1"},
            },
        )
        _append(
            rollout,
            {
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "technical acceptance prompt"}],
                },
            },
        )
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
        running_replay = dict(submit)
        running_replay["request_id"] = str(uuid.uuid4())
        replayed_while_busy = await request(daemon.config.socket_path, running_replay)
        assert replayed_while_busy["ok"] is True
        assert replayed_while_busy["turn_id"] == accepted["turn_id"]
        assert replayed_while_busy["state"] == "RUNNING"
        assert len(transport.submissions) == 1
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {
                    "type": "task_complete",
                    "turn_id": "provider-turn-1",
                    "last_agent_message": "verified result",
                },
            },
        )
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
        completed = await request(
            daemon.config.socket_path,
            versioned(
                "turn_status",
                str(uuid.uuid4()),
                binding_id="binding-1",
                turn_id=accepted["turn_id"],
            ),
        )
        assert completed["state"] == "COMPLETED"
        assert completed["provider_turn_id"] == "provider-turn-1"
        assert completed["result"] == "verified result"
        assert completed["result_sha256"].startswith("sha256:")

        second = await request(
            daemon.config.socket_path,
            versioned(
                "submit_turn",
                str(uuid.uuid4()),
                binding_id="binding-1",
                idempotency_key="task-1:event-2",
                input="long running prompt",
                metadata={"task_id": "task-1", "event_id": "event-2"},
            ),
        )
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {"type": "task_started", "turn_id": "provider-turn-2"},
            },
        )
        _append(
            rollout,
            {
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "long running prompt"}],
                },
            },
        )
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
        stopped = await request(
            daemon.config.socket_path,
            versioned(
                "stop_turn",
                str(uuid.uuid4()),
                binding_id="binding-1",
                turn_id=second["turn_id"],
            ),
        )
        assert stopped["stopped"] is False
        assert stopped["reason"] == "STOP_REQUESTED_AWAITING_EXACT_TERMINAL_EVIDENCE"
        assert transport.stops == [("cc-n1001-42", "%1")]
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {
                    "type": "task_complete",
                    "turn_id": "provider-turn-2",
                    "last_agent_message": "late result must not be accepted",
                },
            },
        )
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
        confirmed = await request(
            daemon.config.socket_path,
            versioned(
                "stop_turn",
                str(uuid.uuid4()),
                binding_id="binding-1",
                turn_id=second["turn_id"],
            ),
        )
        assert confirmed["stopped"] is True
        stopped_status = await request(
            daemon.config.socket_path,
            versioned(
                "turn_status",
                str(uuid.uuid4()),
                binding_id="binding-1",
                turn_id=second["turn_id"],
            ),
        )
        assert stopped_status["state"] == "STOPPED"
    finally:
        server_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await server_task


def test_restart_changes_in_flight_prepared_delivery_to_unknown(tmp_path: Path) -> None:
    transport = RecordingTransport()
    daemon, rollout, spec = _managed_daemon(tmp_path, transport)
    target = daemon.store.managed_turn_target("binding-1")
    assert target is not None
    rollout_stat = rollout.stat()
    prepared, created = daemon.store.prepare_managed_turn(
        turn_id="rt_prepared",
        binding_id="binding-1",
        idempotency_key="restart-case",
        request_id="request-1",
        instance_id=str(target["instance_id"]),
        session_id=str(target["session_id"]),
        spec_digest=spec.spec_digest,
        input_sha256="sha256:input",
        metadata={"test": "restart"},
        rollout_path=str(rollout),
        rollout_device=rollout_stat.st_dev,
        rollout_inode=rollout_stat.st_ino,
        baseline_offset=rollout_stat.st_size,
    )
    assert created is True
    assert prepared["state"] == "PREPARED"

    restarted = RuntimeStore(daemon.config.database_path)
    recovered = restarted.managed_turn(binding_id="binding-1", turn_id="rt_prepared")
    assert recovered is not None
    assert recovered["state"] == "UNKNOWN"
    assert recovered["detail"] == "daemon restarted during delivery"


def test_restart_makes_in_flight_stop_delivery_ambiguous_without_retry(tmp_path: Path) -> None:
    daemon, rollout, spec = _managed_daemon(tmp_path, RecordingTransport())
    target = daemon.store.managed_turn_target("binding-1")
    assert target is not None
    rollout_stat = rollout.stat()
    input_sha256 = sha256_digest({"input": "work"})
    turn, created = daemon.store.prepare_managed_turn(
        turn_id="rt_stopping",
        binding_id="binding-1",
        idempotency_key="stop-restart",
        request_id="request-stop-restart",
        instance_id=str(target["instance_id"]),
        session_id=str(target["session_id"]),
        spec_digest=spec.spec_digest,
        input_sha256=input_sha256,
        metadata={},
        rollout_path=str(rollout),
        rollout_device=rollout_stat.st_dev,
        rollout_inode=rollout_stat.st_ino,
        baseline_offset=rollout_stat.st_size,
    )
    assert created is True
    daemon.store.mark_managed_turn_delivery(
        str(turn["turn_id"]), state="QUEUED", delivery_state="ENTER_SENT"
    )
    correlated = daemon.store.correlate_managed_turn(
        binding_id="binding-1",
        instance_id=str(target["instance_id"]),
        provider_turn_id="provider-stopping",
        signal_offset=rollout_stat.st_size + 1,
        input_sha256=input_sha256,
    )
    assert correlated == "rt_stopping"
    daemon.store.mark_managed_turn_stop_requested("rt_stopping")
    daemon.store.begin_managed_turn_stop_delivery("rt_stopping")
    daemon.store.close()

    restarted = RuntimeStore(daemon.config.database_path)
    recovered = restarted.managed_turn(binding_id="binding-1", turn_id="rt_stopping")
    assert recovered is not None
    assert recovered["state"] == "STOP_REQUESTED"
    assert recovered["stop_delivery_state"] == "AMBIGUOUS"
    restarted.close()


@pytest.mark.asyncio
async def test_submit_rejects_native_session_changed_by_clear(tmp_path: Path) -> None:
    transport = RecordingTransport()
    daemon, _rollout, _spec = _managed_daemon(tmp_path, transport)
    changed = tmp_path / "changed-rollout.jsonl"
    changed.write_text("{}\n")
    changed.chmod(0o600)
    state = json.loads(daemon.config.tmux_state_path.read_text())
    state["-1001:42"]["session_id"] = "session-after-clear"
    state["-1001:42"]["transcript_path"] = str(changed)
    daemon.config.tmux_state_path.write_text(json.dumps(state))
    with pytest.raises(Exception, match="fresh attestation"):
        await daemon._submit_turn(
            "request-clear",
            {
                "binding_id": "binding-1",
                "idempotency_key": "clear",
                "input": "must not reach old rollout",
                "metadata": {},
            },
        )
    assert transport.submissions == []


@pytest.mark.asyncio
async def test_ambiguous_delivery_never_adopts_a_later_unrelated_turn(tmp_path: Path) -> None:
    class AmbiguousTransport(RecordingTransport):
        async def submit(self, *, session: str, pane: str, input_text: str) -> None:
            raise ManagedTurnTransportError("unknown paste outcome", ambiguous=True)

    daemon, rollout, _spec = _managed_daemon(tmp_path, AmbiguousTransport())
    accepted = await daemon._submit_turn(
        "request-unknown",
        {
            "binding_id": "binding-1",
            "idempotency_key": "unknown",
            "input": "intended input",
            "metadata": {},
        },
    )
    _append(
        rollout,
        {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "manual"}},
    )
    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {
                "type": "task_complete",
                "turn_id": "manual",
                "last_agent_message": "unrelated",
            },
        },
    )
    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
    turn = daemon.store.managed_turn(binding_id="binding-1", turn_id=str(accepted["turn_id"]))
    assert turn is not None
    assert turn["state"] == "UNKNOWN"
    assert turn["provider_turn_id"] is None


@pytest.mark.asyncio
async def test_queued_delivery_rejects_post_baseline_turn_with_other_input(tmp_path: Path) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    accepted = await daemon._submit_turn(
        "request-owned",
        {
            "binding_id": "binding-1",
            "idempotency_key": "owned",
            "input": "actual managed prompt",
            "metadata": {},
        },
    )
    _append(
        rollout,
        {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "other"}},
    )
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "other channel input"}],
            },
        },
    )
    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
    turn = daemon.store.managed_turn(binding_id="binding-1", turn_id=str(accepted["turn_id"]))
    assert turn is not None
    assert turn["state"] == "UNKNOWN"
    assert turn["provider_turn_id"] is None


@pytest.mark.asyncio
async def test_early_stop_retries_same_request_after_exact_input_correlation(
    tmp_path: Path,
) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    daemon.config.socket_path.parent.mkdir(parents=True, exist_ok=True)
    server = await asyncio.start_unix_server(daemon._handle, path=daemon.config.socket_path)
    async with server:
        accepted = await request(
            daemon.config.socket_path,
            versioned(
                "submit_turn",
                "submit-early-stop",
                binding_id="binding-1",
                idempotency_key="early-stop",
                input="work",
                metadata={},
            ),
        )
        stop = versioned(
            "stop_turn",
            "stable-stop",
            binding_id="binding-1",
            turn_id=accepted["turn_id"],
        )
        first = await request(daemon.config.socket_path, stop)
        assert first["stopped"] is False
        assert first["reason"] == "STOP_INTENT_PENDING_EXACT_ACTIVE_TURN"
        cached = daemon.store._connection.execute(
            "SELECT COUNT(*) FROM request_results WHERE request_id='stable-stop'"
        ).fetchone()
        assert cached is not None and cached[0] == 0
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {"type": "task_started", "turn_id": "provider-work"},
            },
        )
        _append(
            rollout,
            {
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "work"}],
                },
            },
        )
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
        second = await request(daemon.config.socket_path, stop)
        assert second["stopped"] is False
        assert transport.stops == [("cc-n1001-42", "%1")]
        status = daemon.store.managed_turn(binding_id="binding-1", turn_id=str(accepted["turn_id"]))
        assert status is not None
        assert status["state"] == "STOP_REQUESTED"
        assert status["stop_delivery_state"] == "SENT"
    daemon.store.close()


@pytest.mark.asyncio
async def test_early_stop_intent_survives_runtime_restart_until_exact_correlation(
    tmp_path: Path,
) -> None:
    first_transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, first_transport)
    accepted = await daemon._submit_turn(
        "submit-before-restart",
        {
            "binding_id": "binding-1",
            "idempotency_key": "restart-stop",
            "input": "restart work",
            "metadata": {},
        },
    )
    pending = await daemon._stop_turn(
        "same-stop-after-restart",
        {"binding_id": "binding-1", "turn_id": accepted["turn_id"]},
    )
    assert pending["reason"] == "STOP_INTENT_PENDING_EXACT_ACTIVE_TURN"
    daemon.store.close()

    restarted_transport = RecordingTransport()
    restarted = RuntimeServer(
        daemon.config,
        phase_b_timeout=0.1,
        identity_verifier=lambda _identity: None,
        child_verifier=lambda **_kwargs: {},
        retirement_executor=lambda _identity: None,
        turn_transport=restarted_transport,
        evidence_interval=0.01,
    )
    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {"type": "task_started", "turn_id": "provider-restart-work"},
        },
    )
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "restart work"}],
            },
        },
    )
    restarted._observe_codex_rollout(restarted.store.rollout_observation_targets()[0])
    delivered = await restarted._stop_turn(
        "same-stop-after-restart",
        {"binding_id": "binding-1", "turn_id": accepted["turn_id"]},
    )
    assert delivered["reason"] == "STOP_REQUESTED_AWAITING_EXACT_TERMINAL_EVIDENCE"
    assert restarted_transport.stops == [("cc-n1001-42", "%1")]
    restarted.store.close()


@pytest.mark.asyncio
async def test_exact_input_seen_before_submit_ack_is_not_lost(tmp_path: Path) -> None:
    class ObservingSubmitTransport(RecordingTransport):
        daemon: RuntimeServer
        rollout: Path

        async def submit(self, *, session: str, pane: str, input_text: str) -> None:
            await super().submit(session=session, pane=pane, input_text=input_text)
            _append(
                self.rollout,
                {
                    "type": "event_msg",
                    "payload": {"type": "task_started", "turn_id": "provider-fast"},
                },
            )
            _append(
                self.rollout,
                {
                    "type": "response_item",
                    "payload": {
                        "type": "message",
                        "role": "user",
                        "content": [{"type": "input_text", "text": input_text}],
                    },
                },
            )
            self.daemon._observe_codex_rollout(self.daemon.store.rollout_observation_targets()[0])
            _append(
                self.rollout,
                {
                    "type": "event_msg",
                    "payload": {
                        "type": "task_complete",
                        "turn_id": "provider-fast",
                        "last_agent_message": "done",
                    },
                },
            )
            self.daemon._observe_codex_rollout(self.daemon.store.rollout_observation_targets()[0])

    transport = ObservingSubmitTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    transport.daemon = daemon
    transport.rollout = rollout
    accepted = await daemon._submit_turn(
        "submit-fast",
        {
            "binding_id": "binding-1",
            "idempotency_key": "fast",
            "input": "work",
            "metadata": {},
        },
    )
    turn = daemon.store.managed_turn(binding_id="binding-1", turn_id=str(accepted["turn_id"]))
    assert turn is not None
    assert turn["state"] == "COMPLETED"
    assert turn["provider_turn_id"] == "provider-fast"
    assert turn["delivery_state"] == "ENTER_SENT"
    daemon.store.close()


@pytest.mark.asyncio
async def test_foreign_input_seen_before_submit_ack_stays_quarantined(
    tmp_path: Path,
) -> None:
    class ForeignInputTransport(RecordingTransport):
        daemon: RuntimeServer
        rollout: Path

        async def submit(self, *, session: str, pane: str, input_text: str) -> None:
            await super().submit(session=session, pane=pane, input_text=input_text)
            _append(
                self.rollout,
                {
                    "type": "event_msg",
                    "payload": {"type": "task_started", "turn_id": "provider-foreign"},
                },
            )
            _append(
                self.rollout,
                {
                    "type": "response_item",
                    "payload": {
                        "type": "message",
                        "role": "user",
                        "content": [{"type": "input_text", "text": "not the input"}],
                    },
                },
            )
            self.daemon._observe_codex_rollout(self.daemon.store.rollout_observation_targets()[0])

    transport = ForeignInputTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    transport.daemon = daemon
    transport.rollout = rollout
    accepted = await daemon._submit_turn(
        "submit-foreign-race",
        {
            "binding_id": "binding-1",
            "idempotency_key": "foreign-race",
            "input": "owned input",
            "metadata": {},
        },
    )
    turn = daemon.store.managed_turn(binding_id="binding-1", turn_id=str(accepted["turn_id"]))
    assert turn is not None
    assert turn["state"] == "UNKNOWN"
    assert turn["provider_turn_id"] is None
    assert turn["delivery_state"] == "NOT_ATTEMPTED"
    daemon.store.close()


@pytest.mark.asyncio
async def test_terminal_during_stop_delivery_returns_stopped(tmp_path: Path) -> None:
    class CompletingStopTransport(RecordingTransport):
        daemon: RuntimeServer
        rollout: Path

        async def stop(self, *, session: str, pane: str) -> None:
            await super().stop(session=session, pane=pane)
            _append(
                self.rollout,
                {
                    "type": "event_msg",
                    "payload": {
                        "type": "task_complete",
                        "turn_id": "provider-stop-race",
                        "last_agent_message": "late result",
                    },
                },
            )
            self.daemon._observe_codex_rollout(self.daemon.store.rollout_observation_targets()[0])

    transport = CompletingStopTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    transport.daemon = daemon
    transport.rollout = rollout
    accepted = await daemon._submit_turn(
        "submit-stop-race",
        {
            "binding_id": "binding-1",
            "idempotency_key": "stop-race",
            "input": "work",
            "metadata": {},
        },
    )
    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {"type": "task_started", "turn_id": "provider-stop-race"},
        },
    )
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "work"}],
            },
        },
    )
    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
    stopped = await daemon._stop_turn(
        "stop-race",
        {"binding_id": "binding-1", "turn_id": accepted["turn_id"]},
    )
    assert stopped["ok"] is True
    assert stopped["stopped"] is True
    assert transport.stops == [("cc-n1001-42", "%1")]
    turn = daemon.store.managed_turn(binding_id="binding-1", turn_id=str(accepted["turn_id"]))
    assert turn is not None
    assert turn["state"] == "STOPPED"
    assert turn["result"] is None
    daemon.store.close()


@pytest.mark.asyncio
async def test_exact_terminal_wins_when_stop_ack_is_ambiguous(tmp_path: Path) -> None:
    class CompletingThenFailingStopTransport(RecordingTransport):
        daemon: RuntimeServer
        rollout: Path

        async def stop(self, *, session: str, pane: str) -> None:
            await super().stop(session=session, pane=pane)
            _append(
                self.rollout,
                {
                    "type": "event_msg",
                    "payload": {
                        "type": "task_complete",
                        "turn_id": "provider-stop-error-race",
                        "last_agent_message": "late result",
                    },
                },
            )
            self.daemon._observe_codex_rollout(self.daemon.store.rollout_observation_targets()[0])
            raise ManagedTurnTransportError(
                "synthetic timeout after exact terminal", ambiguous=True
            )

    transport = CompletingThenFailingStopTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    transport.daemon = daemon
    transport.rollout = rollout
    accepted = await daemon._submit_turn(
        "submit-stop-error-race",
        {
            "binding_id": "binding-1",
            "idempotency_key": "stop-error-race",
            "input": "work",
            "metadata": {},
        },
    )
    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {
                "type": "task_started",
                "turn_id": "provider-stop-error-race",
            },
        },
    )
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "work"}],
            },
        },
    )
    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
    stopped = await daemon._stop_turn(
        "stop-error-race",
        {"binding_id": "binding-1", "turn_id": accepted["turn_id"]},
    )
    assert stopped["ok"] is True
    assert stopped["stopped"] is True
    assert transport.stops == [("cc-n1001-42", "%1")]
    turn = daemon.store.managed_turn(binding_id="binding-1", turn_id=str(accepted["turn_id"]))
    assert turn is not None
    assert turn["state"] == "STOPPED"
    assert turn["result"] is None
    daemon.store.close()


def _make_unknown_delivered_turn(
    daemon: RuntimeServer, rollout: Path, *, input_text: str, turn_id: str
) -> None:
    target = daemon.store.managed_turn_target("binding-1")
    assert target is not None
    effective = daemon.store.get_effective_spec("binding-1")
    assert effective is not None
    rollout_stat = rollout.stat()
    prepared, created = daemon.store.prepare_managed_turn(
        turn_id=turn_id,
        binding_id="binding-1",
        idempotency_key=turn_id,
        request_id=f"request-{turn_id}",
        instance_id=str(target["instance_id"]),
        session_id=str(target["session_id"]),
        spec_digest=effective[0].spec_digest,
        input_sha256=sha256_digest({"input": input_text}),
        metadata={},
        rollout_path=str(rollout),
        rollout_device=rollout_stat.st_dev,
        rollout_inode=rollout_stat.st_ino,
        baseline_offset=rollout_stat.st_size,
    )
    assert created is True
    daemon.store.mark_managed_turn_delivery(
        str(prepared["turn_id"]),
        state="UNKNOWN",
        delivery_state="ENTER_SENT",
        detail="synthetic pre-fix mismatch",
    )


def test_unknown_terminal_recovery_rechecks_durable_witness(tmp_path: Path) -> None:
    daemon, rollout, _spec = _managed_daemon(tmp_path, RecordingTransport())
    _make_unknown_delivered_turn(
        daemon, rollout, input_text="exact managed input", turn_id="rt-witness"
    )
    candidate = daemon.store.unknown_managed_turn_recovery_candidates(instance_id="instance-1")[0]

    changed = daemon.store.recover_unknown_managed_turn_terminal(
        turn_id="rt-witness",
        provider_turn_id="p-witness",
        result="must not commit",
        expected_instance_id=str(candidate["instance_id"]),
        expected_session_id="changed-session",
        expected_spec_digest=str(candidate["spec_digest"]),
        expected_input_sha256=str(candidate["input_sha256"]),
        expected_rollout_path=str(candidate["rollout_path"]),
        expected_rollout_device=int(candidate["rollout_device"]),
        expected_rollout_inode=int(candidate["rollout_inode"]),
        expected_baseline_offset=int(candidate["baseline_offset"]),
    )

    assert changed is False
    turn = daemon.store.managed_turn(binding_id="binding-1", turn_id="rt-witness")
    assert turn is not None
    assert turn["state"] == "UNKNOWN"
    assert turn["provider_turn_id"] is None


def test_unknown_turn_recovers_only_from_exact_terminal_rollout(tmp_path: Path) -> None:
    daemon, rollout, _spec = _managed_daemon(tmp_path, RecordingTransport())
    _make_unknown_delivered_turn(
        daemon, rollout, input_text="exact managed input", turn_id="rt-recover"
    )
    _append(
        rollout,
        {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "p1"}},
    )
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [
                    {
                        "type": "input_text",
                        "text": "<environment_context>provider context</environment_context>",
                    }
                ],
                "internal_chat_message_metadata_passthrough": {
                    "content_item_kinds": ["environments.environment_context"],
                    "content_item_metadata": [{"provenance": {"hook": False, "type": "harness"}}],
                    "turn_id": "p1",
                },
            },
        },
    )
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "exact managed input"}],
                "internal_chat_message_metadata_passthrough": {
                    "content_item_kinds": ["user.text"],
                    "content_item_metadata": [{"provenance": {"type": "user"}}],
                    "turn_id": "p1",
                },
            },
        },
    )
    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {
                "type": "task_complete",
                "turn_id": "p1",
                "last_agent_message": "exact result",
            },
        },
    )

    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])

    turn = daemon.store.managed_turn(binding_id="binding-1", turn_id="rt-recover")
    assert turn is not None
    assert turn["state"] == "COMPLETED"
    assert turn["provider_turn_id"] == "p1"
    assert turn["result"] == "exact result"
    assert turn["detail"] == (
        "recovered from exact terminal rollout evidence; prior_detail=synthetic pre-fix mismatch"
    )
    status = daemon.store.channel_neutral_binding_status("binding-1")
    assert status is not None
    assert status["busy"] is False
    assert status["active_turn_id"] is None


@pytest.mark.asyncio
async def test_exact_turn_aborted_confirms_active_stop_once(tmp_path: Path) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    try:
        turn_id = await _exact_running_turn(daemon, rollout)
        assert transport.stops == [("cc-n1001-42", "%1")]
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {
                    "type": "turn_aborted",
                    "turn_id": "provider-active-stop",
                    "reason": "interrupted",
                },
            },
        )
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
        stopped = daemon.store.managed_turn(binding_id="binding-1", turn_id=turn_id)
        assert stopped is not None
        assert stopped["state"] == "STOPPED"
        assert stopped["result"] is None
        assert stopped["detail"] in {
            "exact provider turn aborted after stop request",
            "recovered exact provider turn_aborted after stop request",
        }
        status = daemon.store.channel_neutral_binding_status("binding-1")
        assert status is not None
        assert status["busy"] is False
        repeat = await daemon._stop_turn(
            "repeat-stop-after-terminal",
            {"binding_id": "binding-1", "turn_id": turn_id},
        )
        assert repeat["stopped"] is True
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
        assert transport.stops == [("cc-n1001-42", "%1")]
    finally:
        daemon.store.close()


@pytest.mark.asyncio
async def test_exact_abort_recovery_allows_post_correlation_followup_metadata(
    tmp_path: Path,
) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    try:
        turn_id = await _exact_running_turn(daemon, rollout)
        _append(
            rollout,
            {
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [
                        {"type": "input_text", "text": "queued follow-up metadata"}
                    ],
                },
            },
        )
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {
                    "type": "turn_aborted",
                    "turn_id": "provider-active-stop",
                    "reason": "interrupted",
                },
            },
        )
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
        stopped = daemon.store.managed_turn(binding_id="binding-1", turn_id=turn_id)
        assert stopped is not None
        assert stopped["state"] == "STOPPED"
        assert stopped["result"] is None
        assert transport.stops == [("cc-n1001-42", "%1")]
    finally:
        daemon.store.close()


@pytest.mark.asyncio
async def test_restart_recovers_abort_after_old_parser_advanced_cursor(
    tmp_path: Path,
) -> None:
    first_transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, first_transport)
    turn_id = await _exact_running_turn(daemon, rollout)
    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {
                "type": "turn_aborted",
                "turn_id": "provider-active-stop",
                "reason": "interrupted",
            },
        },
    )
    target = daemon.store.rollout_observation_targets()[0]
    old_cursor = daemon.store.rollout_observation_cursor(
        instance_id=target.instance_id,
        rollout_device=target.rollout_device,
        rollout_inode=target.rollout_inode,
    )
    daemon.store.save_rollout_observation_cursor(
        instance_id=target.instance_id,
        rollout_device=target.rollout_device,
        rollout_inode=target.rollout_inode,
        cursor=RolloutObservationCursor(
            offset=rollout.stat().st_size,
            observation_sequence=old_cursor.observation_sequence,
            last_model=old_cursor.last_model,
            last_reasoning_effort=old_cursor.last_reasoning_effort,
            active_turn_id=old_cursor.active_turn_id,
            pending_model=old_cursor.pending_model,
            pending_reasoning_effort=old_cursor.pending_reasoning_effort,
            pending_evidence_digest=old_cursor.pending_evidence_digest,
            pending_turn_id=old_cursor.pending_turn_id,
        ),
        lifecycle="BUSY",
    )
    config = daemon.config
    daemon.store.close()

    restarted_transport = RecordingTransport()
    restarted = RuntimeServer(
        config,
        turn_transport=restarted_transport,
        evidence_interval=1000.0,
    )
    try:
        restarted._observe_codex_rollout(restarted.store.rollout_observation_targets()[0])
        recovered = restarted.store.managed_turn(binding_id="binding-1", turn_id=turn_id)
        assert recovered is not None
        assert recovered["state"] == "STOPPED"
        assert recovered["stop_delivery_state"] == "SENT"
        assert recovered["result"] is None
        status = restarted.store.channel_neutral_binding_status("binding-1")
        assert status is not None
        assert status["busy"] is False
        repeated = await restarted._stop_turn(
            "stop-after-recovery",
            {"binding_id": "binding-1", "turn_id": turn_id},
        )
        assert repeated["stopped"] is True
        restarted._observe_codex_rollout(
            restarted.store.rollout_observation_targets()[0]
        )
        assert restarted_transport.stops == []
    finally:
        restarted.store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "foreign_turn",
        "missing_turn_id",
        "wrong_reason",
        "raw_user_text",
        "raw_tool_text",
        "harness_text",
    ],
)
async def test_unqualified_abort_evidence_never_stops_exact_target(
    tmp_path: Path, case: str
) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    try:
        turn_id = await _exact_running_turn(daemon, rollout)
        if case == "raw_tool_text":
            _append(
                rollout,
                {
                    "type": "response_item",
                    "payload": {
                        "type": "custom_tool_call_output",
                        "output": '{"type":"turn_aborted","turn_id":"provider-active-stop"}',
                    },
                },
            )
        elif case in {"raw_user_text", "harness_text"}:
            payload: dict[str, object] = {
                "type": "message",
                "role": "user",
                "content": [
                    {
                        "type": "input_text",
                        "text": '{"type":"turn_aborted","turn_id":"provider-active-stop"}',
                    }
                ],
            }
            if case == "harness_text":
                payload["internal_chat_message_metadata_passthrough"] = {
                    "content_item_kinds": ["environments.environment_context"],
                    "content_item_metadata": [
                        {"provenance": {"hook": False, "type": "harness"}}
                    ],
                    "turn_id": "provider-active-stop",
                }
            _append(rollout, {"type": "response_item", "payload": payload})
        else:
            event: dict[str, object] = {
                "type": "turn_aborted",
                "reason": "other" if case == "wrong_reason" else "interrupted",
            }
            if case != "missing_turn_id":
                event["turn_id"] = (
                    "foreign-provider-turn"
                    if case == "foreign_turn"
                    else "provider-active-stop"
                )
            _append(rollout, {"type": "event_msg", "payload": event})
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
        unresolved = daemon.store.managed_turn(binding_id="binding-1", turn_id=turn_id)
        assert unresolved is not None
        assert unresolved["state"] == "STOP_REQUESTED"
        assert unresolved["result"] is None
        assert transport.stops == [("cc-n1001-42", "%1")]
        repeat = await daemon._stop_turn(
            f"repeat-negative-{case}",
            {"binding_id": "binding-1", "turn_id": turn_id},
        )
        assert repeat["stopped"] is False
        assert transport.stops == [("cc-n1001-42", "%1")]
    finally:
        daemon.store.close()


@pytest.mark.asyncio
async def test_abort_recovery_rejects_replaced_rollout_inode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    try:
        turn_id = await _exact_running_turn(daemon, rollout)
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {
                    "type": "turn_aborted",
                    "turn_id": "provider-active-stop",
                    "reason": "interrupted",
                },
            },
        )
        real_scan = server_module.scan_rollout
        replaced = False

        def replace_after_scan(*args: object, **kwargs: object):
            nonlocal replaced
            scanned = real_scan(*args, **kwargs)
            if not replaced:
                replacement = rollout.with_suffix(".replacement")
                replacement.write_bytes(rollout.read_bytes())
                replacement.replace(rollout)
                replaced = True
            return scanned

        monkeypatch.setattr(server_module, "scan_rollout", replace_after_scan)
        with pytest.raises((OSError, ValueError, RolloutContractError)):
            daemon._recover_stopped_codex_turns(
                daemon.store.rollout_observation_targets()[0]
            )
        unresolved = daemon.store.managed_turn(binding_id="binding-1", turn_id=turn_id)
        assert replaced is True
        assert unresolved is not None
        assert unresolved["state"] == "STOP_REQUESTED"
        assert unresolved["result"] is None
        assert transport.stops == [("cc-n1001-42", "%1")]
    finally:
        daemon.store.close()


@pytest.mark.asyncio
async def test_abort_recovery_current_row_cas_rejects_changed_witness(
    tmp_path: Path,
) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    try:
        turn_id = await _exact_running_turn(daemon, rollout)
        candidate = daemon.store.stopped_managed_turn_recovery_candidates(
            instance_id="instance-1"
        )[0]
        changed = daemon.store.recover_stopped_managed_turn_abort(
            turn_id=turn_id,
            expected_binding_id=str(candidate["binding_id"]),
            expected_instance_id=str(candidate["instance_id"]),
            expected_session_id="changed-session",
            expected_spec_digest=str(candidate["spec_digest"]),
            expected_input_sha256=str(candidate["input_sha256"]),
            expected_rollout_path=str(candidate["rollout_path"]),
            expected_rollout_device=int(candidate["rollout_device"]),
            expected_rollout_inode=int(candidate["rollout_inode"]),
            expected_baseline_offset=int(candidate["baseline_offset"]),
            expected_provider_turn_id=str(candidate["provider_turn_id"]),
            expected_delivery_state=str(candidate["delivery_state"]),
            expected_stop_delivery_state=str(candidate["stop_delivery_state"]),
        )
        assert changed is False
        unresolved = daemon.store.managed_turn(binding_id="binding-1", turn_id=turn_id)
        assert unresolved is not None
        assert unresolved["state"] == "STOP_REQUESTED"
        assert unresolved["result"] is None
    finally:
        daemon.store.close()


@pytest.mark.asyncio
async def test_abort_recovery_retries_same_bytes_after_delivery_state_cas_race(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    try:
        turn_id = await _exact_running_turn(daemon, rollout, request_stop=False)
        daemon.store.mark_managed_turn_stop_requested(turn_id)
        daemon.store.begin_managed_turn_stop_delivery(turn_id)
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {
                    "type": "turn_aborted",
                    "turn_id": "provider-active-stop",
                    "reason": "interrupted",
                },
            },
        )
        real_recover = daemon.store.recover_stopped_managed_turn_abort
        calls = 0

        def finish_delivery_before_first_cas(**kwargs: object) -> bool:
            nonlocal calls
            calls += 1
            if calls == 1:
                daemon.store.finish_managed_turn_stop_delivery(
                    turn_id,
                    state="SENT",
                    detail="synthetic delivery acknowledgement race",
                )
            return real_recover(**kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(
            daemon.store,
            "recover_stopped_managed_turn_abort",
            finish_delivery_before_first_cas,
        )
        target = daemon.store.rollout_observation_targets()[0]
        daemon._recover_stopped_codex_turns(target)
        raced = daemon.store.managed_turn(binding_id="binding-1", turn_id=turn_id)
        assert raced is not None
        assert raced["state"] == "STOP_REQUESTED"
        assert raced["stop_delivery_state"] == "SENT"
        daemon._recover_stopped_codex_turns(target)
        recovered = daemon.store.managed_turn(binding_id="binding-1", turn_id=turn_id)
        assert recovered is not None
        assert recovered["state"] == "STOPPED"
        assert calls == 2
        assert transport.stops == []
    finally:
        daemon.store.close()


@pytest.mark.parametrize("case", ["foreign", "partial", "later_exact"])
def test_unknown_turn_recovery_remains_fail_closed_without_unique_exact_terminal(
    tmp_path: Path, case: str
) -> None:
    daemon, rollout, _spec = _managed_daemon(tmp_path, RecordingTransport())
    _make_unknown_delivered_turn(
        daemon, rollout, input_text="exact managed input", turn_id="rt-unresolved"
    )
    _append(
        rollout,
        {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "p1"}},
    )
    observed_input = "exact managed input" if case == "partial" else "foreign input"
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": observed_input}],
            },
        },
    )
    if case != "partial":
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {"type": "task_complete", "turn_id": "p1"},
            },
        )
    if case == "later_exact":
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {"type": "task_started", "turn_id": "p2"},
            },
        )
        _append(
            rollout,
            {
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "exact managed input"}],
                },
            },
        )
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {"type": "task_complete", "turn_id": "p2"},
            },
        )

    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])

    turn = daemon.store.managed_turn(binding_id="binding-1", turn_id="rt-unresolved")
    assert turn is not None
    assert turn["state"] == "UNKNOWN"
    assert turn["provider_turn_id"] is None
    status = daemon.store.channel_neutral_binding_status("binding-1")
    assert status is not None
    assert status["busy"] is True
