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
    tmp_path: Path, transport: RecordingTransport, *, version: str = "codex-cli 0.174.0"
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
            "real_codex_version": version,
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
                "content": [{"type": "input_text", "text": "bounded active stop input"}],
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


def _telegram_input_payload(event_id: str, text: str) -> dict[str, object]:
    return {
        "agent_instance_id": "agent-1",
        "chat_id": -1001,
        "thread_id": 42,
        "actor_id": 9001,
        "source_kind": "TELEGRAM",
        "source_event_id": event_id,
        "input": text,
        "metadata": {"transport": "telegram"},
    }


@pytest.mark.asyncio
async def test_channel_first_owns_result_and_blocks_managed_writer(tmp_path: Path) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)

    accepted = await daemon._submit_channel_input(
        "telegram-request-1", _telegram_input_payload("-1001:42:700", "direct dialogue")
    )
    assert accepted["state"] == "QUEUED"
    assert transport.submissions == [("cc-n1001-42", "%1", "direct dialogue")]
    replay = await daemon._submit_channel_input(
        "telegram-request-retry", _telegram_input_payload("-1001:42:700", "direct dialogue")
    )
    assert replay["input_id"] == accepted["input_id"]
    assert replay["state"] == "QUEUED"
    assert len(transport.submissions) == 1

    with pytest.raises(Exception, match="active writer"):
        await daemon._submit_turn(
            "managed-loses-race",
            {
                "binding_id": "binding-1",
                "idempotency_key": "managed-loses-race",
                "input": "must not enter direct turn",
                "metadata": {},
            },
        )

    _append(
        rollout,
        {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "direct-1"}},
    )
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "direct dialogue"}],
            },
        },
    )
    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
    running = daemon.store.channel_input(binding_id="binding-1", input_id=str(accepted["input_id"]))
    assert running is not None and running["state"] == "RUNNING"

    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {
                "type": "task_complete",
                "turn_id": "direct-1",
                "last_agent_message": "telegram-owned answer",
            },
        },
    )
    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
    completed = daemon.store.channel_input(
        binding_id="binding-1", input_id=str(accepted["input_id"])
    )
    assert completed is not None and completed["state"] == "COMPLETED"
    assert completed["result_sha256"] == sha256_digest({"result": "telegram-owned answer"})

    managed = await daemon._submit_turn(
        "managed-after-direct",
        {
            "binding_id": "binding-1",
            "idempotency_key": "managed-after-direct",
            "input": "managed now owns the next result",
            "metadata": {},
        },
    )
    assert managed["state"] == "QUEUED"


@pytest.mark.asyncio
async def test_managed_first_durably_defers_channel_then_fifo_dispatches(tmp_path: Path) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    managed = await daemon._submit_turn(
        "managed-first",
        {
            "binding_id": "binding-1",
            "idempotency_key": "managed-first",
            "input": "managed work",
            "metadata": {},
        },
    )
    deferred = await daemon._submit_channel_input(
        "telegram-deferred", _telegram_input_payload("-1001:42:701", "wait behind managed")
    )
    assert deferred["state"] == "DEFERRED"
    assert len(transport.submissions) == 1

    _append(
        rollout,
        {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "managed-1"}},
    )
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "managed work"}],
            },
        },
    )
    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {
                "type": "task_complete",
                "turn_id": "managed-1",
                "last_agent_message": "managed result",
            },
        },
    )
    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
    managed_status = daemon.store.managed_turn(
        binding_id="binding-1", turn_id=str(managed["turn_id"])
    )
    assert managed_status is not None and managed_status["state"] == "COMPLETED"

    target = daemon.store.managed_turn_target("binding-1")
    assert target is not None and target["lifecycle"] == "IDLE"
    claimed = daemon.store.claim_deferred_channel_input(
        binding_id="binding-1",
        instance_id=str(target["instance_id"]),
        session_id=str(target["session_id"]),
        spec_digest=str(target["desired_spec_digest"]),
    )
    assert claimed is not None and claimed["state"] == "PREPARED"
    await daemon._deliver_channel_input("binding-1", str(deferred["input_id"]))
    assert transport.submissions[-1] == ("cc-n1001-42", "%1", "wait behind managed")


@pytest.mark.asyncio
async def test_simultaneous_channel_and_managed_submit_have_one_writer(tmp_path: Path) -> None:
    class PausingTransport(RecordingTransport):
        def __init__(self) -> None:
            super().__init__()
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def submit(self, *, session: str, pane: str, input_text: str) -> None:
            self.submissions.append((session, pane, input_text))
            self.started.set()
            await self.release.wait()

    transport = PausingTransport()
    daemon, _rollout, _spec = _managed_daemon(tmp_path, transport)
    channel_task = asyncio.create_task(
        daemon._submit_channel_input(
            "simultaneous-channel",
            _telegram_input_payload("-1001:42:702", "atomic channel winner"),
        )
    )
    await transport.started.wait()
    managed_task = asyncio.create_task(
        daemon._submit_turn(
            "simultaneous-managed",
            {
                "binding_id": "binding-1",
                "idempotency_key": "simultaneous-managed",
                "input": "atomic managed loser",
                "metadata": {},
            },
        )
    )
    await asyncio.sleep(0)
    assert not managed_task.done()
    transport.release.set()
    channel = await channel_task
    assert channel["state"] == "QUEUED"
    with pytest.raises(Exception, match="active writer"):
        await managed_task
    assert transport.submissions == [("cc-n1001-42", "%1", "atomic channel winner")]


def test_channel_restart_preserves_deferral_and_marks_sending_unknown(tmp_path: Path) -> None:
    daemon, rollout, spec = _managed_daemon(tmp_path, RecordingTransport())
    target = daemon.store.managed_turn_target("binding-1")
    assert target is not None
    rollout_stat = rollout.stat()
    managed, _ = daemon.store.prepare_managed_turn(
        turn_id="rt_restart_owner",
        binding_id="binding-1",
        idempotency_key="restart-owner",
        request_id="restart-owner",
        instance_id="instance-1",
        session_id="session-1",
        spec_digest=spec.spec_digest,
        input_sha256=sha256_digest({"input": "managed"}),
        metadata={},
        rollout_path=str(rollout),
        rollout_device=rollout_stat.st_dev,
        rollout_inode=rollout_stat.st_ino,
        baseline_offset=rollout_stat.st_size,
    )
    deferred, _ = daemon.store.enqueue_channel_input(
        input_id="ci_deferred_restart",
        binding_id="binding-1",
        source_kind="TELEGRAM",
        source_event_id="-1001:42:703",
        source_chat_id=-1001,
        source_thread_id=42,
        source_actor_id=9001,
        request_id="deferred-restart",
        instance_id="instance-1",
        session_id="session-1",
        spec_digest=spec.spec_digest,
        input_text="durable deferred",
        input_sha256=sha256_digest({"input": "durable deferred"}),
        metadata={},
        rollout_path=str(rollout),
        rollout_device=rollout_stat.st_dev,
        rollout_inode=rollout_stat.st_ino,
        baseline_offset=rollout_stat.st_size,
        claim_now=True,
    )
    assert managed["state"] == "PREPARED"
    assert deferred["state"] == "DEFERRED"
    daemon.store.close()

    restarted = RuntimeStore(daemon.config.database_path)
    deferred_after = restarted.channel_input(binding_id="binding-1", input_id="ci_deferred_restart")
    assert deferred_after is not None and deferred_after["state"] == "DEFERRED"
    owner = restarted.managed_turn(binding_id="binding-1", turn_id="rt_restart_owner")
    assert owner is not None and owner["state"] == "UNKNOWN"
    restarted.close()


def test_channel_restart_never_retries_sending_or_replayed_event(tmp_path: Path) -> None:
    daemon, rollout, spec = _managed_daemon(tmp_path, RecordingTransport())
    rollout_stat = rollout.stat()
    prepared, created = daemon.store.enqueue_channel_input(
        input_id="ci_sending_restart",
        binding_id="binding-1",
        source_kind="TELEGRAM",
        source_event_id="-1001:42:705",
        source_chat_id=-1001,
        source_thread_id=42,
        source_actor_id=9001,
        request_id="sending-restart",
        instance_id="instance-1",
        session_id="session-1",
        spec_digest=spec.spec_digest,
        input_text="ambiguous across restart",
        input_sha256=sha256_digest({"input": "ambiguous across restart"}),
        metadata={},
        rollout_path=str(rollout),
        rollout_device=rollout_stat.st_dev,
        rollout_inode=rollout_stat.st_ino,
        baseline_offset=rollout_stat.st_size,
        claim_now=True,
    )
    assert created is True and prepared["state"] == "PREPARED"
    daemon.store.begin_channel_input_delivery("ci_sending_restart")
    daemon.store.close()

    restarted = RuntimeStore(daemon.config.database_path)
    unknown = restarted.channel_input(binding_id="binding-1", input_id="ci_sending_restart")
    assert unknown is not None
    assert unknown["state"] == "UNKNOWN"
    assert unknown["delivery_state"] == "AMBIGUOUS"
    replay, replay_created = restarted.enqueue_channel_input(
        input_id="ci_different_id_is_ignored",
        binding_id="binding-1",
        source_kind="TELEGRAM",
        source_event_id="-1001:42:705",
        source_chat_id=-1001,
        source_thread_id=42,
        source_actor_id=9001,
        request_id="sending-restart-retry",
        instance_id="instance-1",
        session_id="session-1",
        spec_digest=spec.spec_digest,
        input_text="ambiguous across restart",
        input_sha256=sha256_digest({"input": "ambiguous across restart"}),
        metadata={},
        rollout_path=str(rollout),
        rollout_device=rollout_stat.st_dev,
        rollout_inode=rollout_stat.st_ino,
        baseline_offset=rollout_stat.st_size,
        claim_now=True,
    )
    assert replay_created is False
    assert replay["input_id"] == "ci_sending_restart"
    assert replay["state"] == "UNKNOWN"
    _append(
        rollout,
        {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "recovered-ci"}},
    )
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "ambiguous across restart"}],
            },
        },
    )
    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {
                "type": "task_complete",
                "turn_id": "recovered-ci",
                "last_agent_message": "exact recovered channel result",
            },
        },
    )
    daemon.store = restarted
    daemon._recover_unknown_codex_turns(restarted.rollout_observation_targets()[0])
    recovered = restarted.channel_input(binding_id="binding-1", input_id="ci_sending_restart")
    assert recovered is not None
    assert recovered["state"] == "COMPLETED"
    assert recovered["provider_turn_id"] == "recovered-ci"
    assert recovered["result_sha256"] == sha256_digest({"result": "exact recovered channel result"})
    restarted.close()


def test_deferred_channel_input_does_not_rebind_to_replacement_session(tmp_path: Path) -> None:
    daemon, rollout, spec = _managed_daemon(tmp_path, RecordingTransport())
    target = daemon.store.managed_turn_target("binding-1")
    assert target is not None
    rollout_stat = rollout.stat()
    deferred, _ = daemon.store.enqueue_channel_input(
        input_id="ci_stale_binding",
        binding_id="binding-1",
        source_kind="TELEGRAM",
        source_event_id="-1001:42:704",
        source_chat_id=-1001,
        source_thread_id=42,
        source_actor_id=9001,
        request_id="stale-binding",
        instance_id="instance-1",
        session_id="session-1",
        spec_digest=spec.spec_digest,
        input_text="must not move",
        input_sha256=sha256_digest({"input": "must not move"}),
        metadata={},
        rollout_path=str(rollout),
        rollout_device=rollout_stat.st_dev,
        rollout_inode=rollout_stat.st_ino,
        baseline_offset=rollout_stat.st_size,
        claim_now=False,
    )
    assert deferred["state"] == "DEFERRED"
    stale = daemon.store.claim_deferred_channel_input(
        binding_id="binding-1",
        instance_id="replacement-instance",
        session_id="replacement-session",
        spec_digest="sha256:replacement",
    )
    assert stale is not None
    assert stale["state"] == "CANCELLED"
    assert stale["delivery_state"] == "STALE_BINDING"


def test_writer_claim_isolation_does_not_block_unrelated_binding(tmp_path: Path) -> None:
    daemon, rollout, spec = _managed_daemon(tmp_path, RecordingTransport())
    project_two = tmp_path / "project-two"
    project_two.mkdir()
    binding_two = RuntimeBinding(
        binding_id="binding-2",
        agent_instance_id="agent-1",
        chat_id=-1001,
        thread_id=43,
        project_id="project-2",
        canonical_cwd=str(project_two),
        expected_tmux_session="cc-n1001-43",
    )
    daemon.store.upsert_binding(binding_two)
    pid = os.getpid()
    daemon.store.record_instance(
        instance_id="instance-2",
        binding_id="binding-2",
        wrapper_pid=pid,
        wrapper_starttime=proc_starttime(pid),
        child_pid=pid,
        child_starttime=proc_starttime(pid),
        tmux_session="cc-n1001-43",
        tmux_pane="%2",
        lifecycle="IDLE",
        applied_digest=spec.spec_digest,
    )
    rollout_stat = rollout.stat()
    first, first_created = daemon.store.prepare_managed_turn(
        turn_id="rt_binding_1",
        binding_id="binding-1",
        idempotency_key="binding-1",
        request_id="binding-1",
        instance_id="instance-1",
        session_id="session-1",
        spec_digest=spec.spec_digest,
        input_sha256=sha256_digest({"input": "first"}),
        metadata={},
        rollout_path=str(rollout),
        rollout_device=rollout_stat.st_dev,
        rollout_inode=rollout_stat.st_ino,
        baseline_offset=rollout_stat.st_size,
    )
    second, second_created = daemon.store.prepare_managed_turn(
        turn_id="rt_binding_2",
        binding_id="binding-2",
        idempotency_key="binding-2",
        request_id="binding-2",
        instance_id="instance-2",
        session_id="session-2",
        spec_digest=spec.spec_digest,
        input_sha256=sha256_digest({"input": "second"}),
        metadata={},
        rollout_path=str(rollout),
        rollout_device=rollout_stat.st_dev,
        rollout_inode=rollout_stat.st_ino,
        baseline_offset=rollout_stat.st_size,
    )
    assert first_created is True and first["state"] == "PREPARED"
    assert second_created is True and second["state"] == "PREPARED"


def test_deferred_channel_inputs_claim_in_exact_fifo_order(tmp_path: Path) -> None:
    daemon, rollout, spec = _managed_daemon(tmp_path, RecordingTransport())
    rollout_stat = rollout.stat()
    owner, _ = daemon.store.prepare_managed_turn(
        turn_id="rt_fifo_owner",
        binding_id="binding-1",
        idempotency_key="fifo-owner",
        request_id="fifo-owner",
        instance_id="instance-1",
        session_id="session-1",
        spec_digest=spec.spec_digest,
        input_sha256=sha256_digest({"input": "owner"}),
        metadata={},
        rollout_path=str(rollout),
        rollout_device=rollout_stat.st_dev,
        rollout_inode=rollout_stat.st_ino,
        baseline_offset=rollout_stat.st_size,
    )
    for ordinal in (1, 2):
        item, _ = daemon.store.enqueue_channel_input(
            input_id=f"ci_fifo_{ordinal}",
            binding_id="binding-1",
            source_kind="TELEGRAM",
            source_event_id=f"-1001:42:{710 + ordinal}",
            source_chat_id=-1001,
            source_thread_id=42,
            source_actor_id=9001,
            request_id=f"fifo-{ordinal}",
            instance_id="instance-1",
            session_id="session-1",
            spec_digest=spec.spec_digest,
            input_text=f"fifo {ordinal}",
            input_sha256=sha256_digest({"input": f"fifo {ordinal}"}),
            metadata={},
            rollout_path=str(rollout),
            rollout_device=rollout_stat.st_dev,
            rollout_inode=rollout_stat.st_ino,
            baseline_offset=rollout_stat.st_size,
            claim_now=True,
        )
        assert item["state"] == "DEFERRED"
    daemon.store.mark_managed_turn_stopped(str(owner["turn_id"]))

    first = daemon.store.claim_deferred_channel_input(
        binding_id="binding-1",
        instance_id="instance-1",
        session_id="session-1",
        spec_digest=spec.spec_digest,
    )
    assert first is not None and first["input_id"] == "ci_fifo_1"
    daemon.store.begin_channel_input_delivery("ci_fifo_1")
    daemon.store.finish_channel_input_delivery(
        "ci_fifo_1", state="FAILED", delivery_state="REJECTED", detail="test release"
    )
    second = daemon.store.claim_deferred_channel_input(
        binding_id="binding-1",
        instance_id="instance-1",
        session_id="session-1",
        spec_digest=spec.spec_digest,
    )
    assert second is not None and second["input_id"] == "ci_fifo_2"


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
                    "content": [{"type": "input_text", "text": "queued follow-up metadata"}],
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
        restarted._observe_codex_rollout(restarted.store.rollout_observation_targets()[0])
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
                    "content_item_metadata": [{"provenance": {"hook": False, "type": "harness"}}],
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
                    "foreign-provider-turn" if case == "foreign_turn" else "provider-active-stop"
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
            daemon._recover_stopped_codex_turns(daemon.store.rollout_observation_targets()[0])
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
        candidate = daemon.store.stopped_managed_turn_recovery_candidates(instance_id="instance-1")[
            0
        ]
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


@pytest.mark.asyncio
async def test_new_channel_input_cannot_overtake_deferred_fifo_head(tmp_path: Path) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    await daemon._submit_turn(
        "managed",
        {
            "binding_id": "binding-1",
            "idempotency_key": "managed",
            "input": "managed",
            "metadata": {},
        },
    )
    older = await daemon._submit_channel_input(
        "old", _telegram_input_payload("old", "first Telegram")
    )
    assert older["state"] == "DEFERRED"
    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {"type": "task_started", "turn_id": "managed-provider"},
        },
    )
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "managed"}],
            },
        },
    )
    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {
                "type": "task_complete",
                "turn_id": "managed-provider",
                "last_agent_message": "managed-only answer",
            },
        },
    )
    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])

    newer = await daemon._submit_channel_input(
        "new", _telegram_input_payload("new", "second Telegram")
    )
    assert newer["state"] == "DEFERRED"
    assert [submission[2] for submission in transport.submissions] == ["managed"]


@pytest.mark.asyncio
async def test_channel_unknown_recovery_uses_post_wait_dispatch_witness(
    tmp_path: Path,
) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    await daemon._submit_turn(
        "managed",
        {
            "binding_id": "binding-1",
            "idempotency_key": "managed",
            "input": "status",
            "metadata": {},
        },
    )
    channel = await daemon._submit_channel_input(
        "channel", _telegram_input_payload("channel-status", "status")
    )
    assert channel["state"] == "DEFERRED"
    _append(
        rollout,
        {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "prior"}},
    )
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "status"}],
            },
        },
    )
    _append(
        rollout,
        {
            "type": "event_msg",
            "payload": {
                "type": "task_complete",
                "turn_id": "prior",
                "last_agent_message": "managed-only answer",
            },
        },
    )
    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
    target = daemon.store.managed_turn_target("binding-1")
    assert target is not None
    claimed = daemon.store.claim_deferred_channel_input(
        binding_id="binding-1",
        instance_id=str(target["instance_id"]),
        session_id=str(target["session_id"]),
        spec_digest=str(target["desired_spec_digest"]),
    )
    assert claimed is not None and claimed["input_id"] == channel["input_id"]

    async def uncertain(**_kwargs: object) -> None:
        raise ManagedTurnTransportError("synthetic ambiguous send", ambiguous=True)

    transport.submit = uncertain  # type: ignore[method-assign]
    await daemon._deliver_channel_input("binding-1", str(channel["input_id"]))
    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
    after = daemon.store.channel_input(binding_id="binding-1", input_id=str(channel["input_id"]))
    assert after is not None
    assert after["state"] == "UNKNOWN"
    assert after["provider_turn_id"] is None


@pytest.mark.asyncio
async def test_channel_timeout_preserves_claim_and_blocks_retirement(tmp_path: Path) -> None:
    transport = RecordingTransport()
    daemon, _, spec = _managed_daemon(tmp_path, transport)
    payload = _telegram_input_payload("-1001:42:700", "dialogue")
    first = await daemon._submit_channel_input("first", payload)
    assert first["state"] == "QUEUED"

    def delivery() -> object:
        return daemon._status("check")["status"]["bindings"][0]["channel_delivery"]

    assert delivery() == "PENDING"
    assert daemon.store.expire_unconfirmed_inputs(before=0) == 0
    assert daemon.store.expire_unconfirmed_inputs(before=10**11) == 1
    assert delivery() == "UNKNOWN"
    replay = await daemon._submit_channel_input("second", payload)
    assert replay["state"] == "UNKNOWN" and replay["delivery_state"] == "AMBIGUOUS"
    assert replay["recovery_pending"] is True
    assert len(transport.submissions) == 1
    current = daemon.store.get_effective_spec("binding-1")
    assert current is not None
    changed = DesiredSpec.build(
        binding_id=spec.binding_id,
        agent_instance_id=spec.agent_instance_id,
        project_id=spec.project_id,
        canonical_cwd=spec.canonical_cwd,
        provider=spec.provider,
        account_profile=spec.account_profile,
        model="next",
        reasoning_effort=spec.reasoning_effort,
        generation_id=spec.generation_id,
        revision=spec.revision + 1,
    )
    daemon.store.put_effective_spec(changed, codex_home=current[1], profile_fingerprint=current[2])
    assert daemon.store.retirement_candidates() == ()
    result = daemon._prepare_dispatch(
        "dispatch",
        {
            "agent_instance_id": spec.agent_instance_id,
            "chat_id": -1001,
            "thread_id": 42,
        },
    )
    assert result["decision"] == "WAIT"
    daemon.store.close()


@pytest.mark.asyncio
async def test_first_channel_input_needs_phase_b_then_exact_child_file(tmp_path: Path) -> None:
    from dataclasses import asdict
    from time import time

    from ai_agent_runtime.process_safety import file_sha256

    transport = RecordingTransport()
    daemon, rollout, spec = _managed_daemon(tmp_path, transport)
    daemon.identity_verifier = lambda _identity: None
    existing = daemon.store.get_effective_spec("binding-1")
    assert existing is not None
    _, profile, fingerprint = existing
    assert daemon.store.revoke_stale_applied_spec(
        instance_id="instance-1", session_id="session-1", rollout_path=str(rollout)
    )
    path = daemon.config.tmux_state_path
    states = json.loads(path.read_text())
    states["-1001:42"].update(session_id=None, transcript_path=None)
    path.write_text(json.dumps(states))
    pid = os.getpid()
    binary = tmp_path / "binary"
    binary.write_text("test")
    launch = dict(
        desired=asdict(spec),
        observation_scope="new",
        codex_home=str(profile),
        profile_fingerprint=fingerprint,
        real_codex=str(binary),
        real_codex_version="codex-cli 0.177.3",
        real_codex_sha256=file_sha256(binary),
    )

    def register() -> None:
        daemon.store.record_instance(
            instance_id="instance-1",
            binding_id="binding-1",
            wrapper_pid=pid,
            wrapper_starttime=proc_starttime(pid),
            child_pid=pid,
            child_starttime=proc_starttime(pid),
            tmux_session="cc-n1001-42",
            tmux_pane="%1",
            lifecycle="IDLE",
            applied_digest=None,
            launch_spec=launch,
            daemon_boot_id=daemon.boot_id,
            heartbeat_at=time(),
        )

    payload = _telegram_input_payload("-1001:42:700", "first")
    launch["observation_scope"] = "resume"
    register()
    with pytest.raises(server_module.RuntimeFailureError):
        await daemon._submit_channel_input("no-resume", payload)
    launch["observation_scope"] = "new"
    register()
    from unittest.mock import AsyncMock, patch

    rejected = _telegram_input_payload("-1001:42:699", "blocked")
    reject = AsyncMock(side_effect=ManagedTurnTransportError("blocked", ambiguous=False))
    with patch.object(transport, "submit", reject):
        failed = await daemon._submit_channel_input("reject", rejected)
        assert (failed["state"], failed["delivery_state"]) == ("FAILED", "REJECTED")
        assert daemon.store.first_input_available("instance-1")
        replay = await daemon._submit_channel_input("replay", rejected)
        assert replay["input_id"] == failed["input_id"]
        reject.assert_awaited_once()
    receipt = await daemon._submit_channel_input("first", payload)
    assert receipt["state"] == "QUEUED"
    assert not daemon.store.get_applied_evidence("instance-1")
    with pytest.raises(server_module.RuntimeFailureError):
        await daemon._submit_channel_input("duplicate", payload)
    assert len(transport.submissions) == 1
    fresh = tmp_path / "fresh.jsonl"
    _append(fresh, {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "t"}})
    _append(
        fresh,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "first"}],
            },
        },
    )
    _append(
        fresh,
        {
            "type": "event_msg",
            "payload": {"type": "task_complete", "turn_id": "t", "last_agent_message": "ok"},
        },
    )
    states["-1001:42"].update(session_id="fresh", transcript_path=str(fresh))
    path.write_text(json.dumps(states))
    daemon._collect_applied_evidence_once()
    assert not daemon.store.get_applied_evidence("instance-1")
    with fresh.open("ab"):
        daemon._collect_applied_evidence_once()
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
    result = daemon.store.channel_input(binding_id="binding-1", input_id=receipt["input_id"])
    assert result and result["state"] == "COMPLETED" and result["provider_turn_id"] == "t"
    assert result["session_id"] == "fresh"
    assert len(transport.submissions) == 1
    daemon.store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["match", "other", "no_opt_in", "command", "restart", "race", "abort"]
)
async def test_channel_followup_requires_exact_live_owner(tmp_path: Path, case: str) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    parent = await daemon._submit_channel_input("first", _telegram_input_payload("1", "initial"))

    def signal(kind: str, turn: str) -> None:
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {"type": kind, "turn_id": turn, "last_agent_message": "ok"},
            },
        )

    def message(text: str) -> None:
        _append(
            rollout,
            {
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": text}],
                },
            },
        )
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])

    signal("task_started", "turn-a")
    message("initial")
    payload = _telegram_input_payload("2", "/clear" if case == "command" else "clarification")
    if case != "no_opt_in":
        payload["allow_followup"] = True
    if case == "other":
        payload["actor_id"] = 99
    child = await daemon._submit_channel_input("second", payload)
    repeat = await daemon._submit_channel_input("retry", payload)
    assert repeat["input_id"] == child["input_id"]
    blocked = case in {"other", "no_opt_in", "command"}
    assert child["state"] == ("DEFERRED" if blocked else "FOLLOWUP")
    third = await daemon._submit_channel_input(
        "third", {**_telegram_input_payload("3", "later"), "allow_followup": True}
    )
    assert third["state"] == "DEFERRED"
    assert len(transport.submissions) == (1 if blocked else 2)
    if blocked:
        return
    report = daemon._status("check")["status"]["bindings"][0]
    assert report["channel_delivery"] == "PENDING"
    assert report["channel_delivery_reason"] == "FOLLOWUP"
    assert report["channel_delivery_age_seconds"] >= 0
    daemon.store._connection.execute(
        "UPDATE channel_inputs SET created_at=created_at-61 WHERE state='FOLLOWUP'"
    )
    daemon.store._connection.commit()
    report = daemon._status("check")["status"]["bindings"][0]
    assert report["channel_delivery"] == "UNKNOWN"
    assert report["channel_delivery_reason"] == "FOLLOWUP_OVERDUE"
    if case == "restart":
        path = daemon.store.path
        daemon.store.close()
        daemon.store = RuntimeStore(path)
    if case in {"race", "abort"}:
        signal("task_complete" if case == "race" else "turn_aborted", "turn-a")
        signal("task_started", "turn-b")
    else:
        assert (
            daemon.store.correlate_channel_input(
                binding_id="binding-1",
                instance_id="instance-1",
                provider_turn_id="turn-a",
                signal_offset=0,
                input_sha256=sha256_digest({"input": "clarification"}),
            )
            is None
        )
        message("unrelated")
        assert (await daemon._submit_channel_input("retry", payload))["state"] == "FOLLOWUP"
    message("clarification")
    result = await daemon._submit_channel_input("retry", payload)
    original = daemon.store.channel_input(binding_id="binding-1", input_id=parent["input_id"])
    assert original
    if case in {"race", "abort"}:
        assert result["state"] == "RUNNING" and result["provider_turn_id"] == "turn-b"
        assert original["state"] == ("COMPLETED" if case == "race" else "FAILED")
    else:
        assert result["state"] == "STEERED" and result["provider_turn_id"] is None
        assert original["state"] == "RUNNING"
    assert len(transport.submissions) == 2


@pytest.mark.asyncio
async def test_channel_claim_requires_confirmed_child_exit(tmp_path: Path) -> None:
    transport = RecordingTransport()
    daemon, rollout, _spec = _managed_daemon(tmp_path, transport)
    parent = await daemon._submit_channel_input("first", _telegram_input_payload("1", "initial"))
    _append(rollout, {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "a"}})
    _append(
        rollout,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "initial"}],
            },
        },
    )
    daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
    pid = os.getpid()
    start = proc_starttime(pid)
    store = daemon.store
    assert store.mark_instance_wrapper_absent(
        instance_id="instance-1",
        wrapper_pid=pid,
        wrapper_starttime=start,
    )
    daemon._reap_absent_wrappers_once()
    assert store.channel_neutral_binding_status("binding-1")["busy"]
    identity = store.orphaned_channel_instances()[0]
    with pytest.raises(KeyError):
        store.mark_instance_exited(**{**identity, "child_starttime": start + 1})
    assert store.channel_neutral_binding_status("binding-1")["busy"]
    store.mark_instance_exited(**identity)
    store.close()
    store = RuntimeStore(store.path)
    receipt = store.channel_input(binding_id="binding-1", input_id=parent["input_id"])
    assert receipt and (receipt["state"], receipt["delivery_state"]) == ("FAILED", "AMBIGUOUS")
    assert receipt["result_sha256"] is None
    assert not store.channel_neutral_binding_status("binding-1")["busy"]
    assert len(transport.submissions) == 1
    store.close()


@pytest.mark.asyncio
async def test_telegram_canonical_hash_preserves_source_identity(tmp_path: Path) -> None:
    transport = RecordingTransport()
    daemon, _, _spec = _managed_daemon(tmp_path, transport)
    raw = "\r\n First   \r\n\r\n  second  line\n"
    expected = "First\n\n  second  line"
    payload = _telegram_input_payload("source", raw)
    first = await daemon._submit_channel_input("first", payload)
    replay = await daemon._submit_channel_input("retry", payload)
    assert replay["input_id"] == first["input_id"]
    status = daemon._channel_input_status("status", first)
    assert status["input_sha256"] == sha256_digest({"input": expected})
    assert not status["recovery_pending"]
    with pytest.raises(ValueError, match="different channel input"):
        await daemon._submit_channel_input("changed", _telegram_input_payload("source", expected))
    assert transport.submissions == [("cc-n1001-42", "%1", expected)]
    daemon.store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("text", [" /clear ", "\r\n ", "a\tb", "a\rb"])
async def test_unsafe_telegram_input_does_not_claim_writer(tmp_path: Path, text: str) -> None:
    transport = RecordingTransport()
    daemon, _, _spec = _managed_daemon(tmp_path, transport)
    with pytest.raises(server_module.RuntimeFailureError, match="unsupported channel text"):
        await daemon._submit_channel_input("bad", _telegram_input_payload("bad", text))
    good = await daemon._submit_channel_input("good", _telegram_input_payload("good", "next"))
    assert good["state"] == "QUEUED"
    assert transport.submissions == [("cc-n1001-42", "%1", "next")]
    daemon.store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("lost_ack", [False, True])
async def test_channel_combined_context_releases_next_input_once(
    tmp_path: Path, lost_ack: bool
) -> None:
    transport = RecordingTransport()
    daemon, rollout, _ = _managed_daemon(tmp_path, transport, version="codex-cli 0.177.3")
    try:
        payload = _telegram_input_payload("event-a", "request")
        ticket = await daemon._submit_channel_input("first", payload)
        assert ticket["state"] == "QUEUED"
        if lost_ack:
            assert daemon.store.expire_unconfirmed_inputs(before=10**11) == 1
        _append(rollout, {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "t"}})
        _append(
            rollout,
            {
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": t} for t in ("project", "env")],
                    "internal_chat_message_metadata_passthrough": {
                        "content_item_kinds": [
                            "agents_md.instructions",
                            "environments.environment_context",
                        ],
                        "content_item_metadata": [
                            {"provenance": {"type": "agents_md"}},
                            {"provenance": {"type": "harness", "hook": False}},
                        ],
                    },
                },
            },
        )
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
        _append(
            rollout,
            {
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "request"}],
                },
            },
        )
        _append(
            rollout,
            {
                "type": "event_msg",
                "payload": {
                    "type": "task_complete",
                    "turn_id": "t",
                    "last_agent_message": "done",
                },
            },
        )
        daemon._observe_codex_rollout(daemon.store.rollout_observation_targets()[0])
        replay = await daemon._submit_channel_input("duplicate", payload)
        assert replay["state"] == "COMPLETED"
        assert replay["provider_turn_id"] == "t"
        assert replay["result_sha256"] == sha256_digest({"result": "done"})
        next_ticket = await daemon._submit_channel_input(
            "next", _telegram_input_payload("event-b", "next")
        )
        assert next_ticket["state"] == "QUEUED"
        assert [item[2] for item in transport.submissions] == ["request", "next"]
    finally:
        daemon.store.close()
