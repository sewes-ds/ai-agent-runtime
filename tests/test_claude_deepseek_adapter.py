from __future__ import annotations

import hashlib
import json
import os
import stat
import time
import uuid
from dataclasses import replace
from pathlib import Path

import pytest
from test_managed_turn_contract import RecordingTransport, _append, _telegram_input_payload
from test_managed_turn_transport import FakeTmux

from ai_agent_runtime.claude_wrapper.main import (
    _config_path,
    _rewrite_model,
    _tui_session_id,
    _write_provider_runtime_metadata,
)
from ai_agent_runtime.config import RuntimeConfig
from ai_agent_runtime.daemon.server import RuntimeServer
from ai_agent_runtime.domain import DesiredSpec, sha256_digest
from ai_agent_runtime.errors import RuntimeFailureError
from ai_agent_runtime.process_safety import proc_starttime
from ai_agent_runtime.providers.claude_code import ClaudeChannelTransport, transcript_path
from ai_agent_runtime.telegram_upstream.topic_config import read_topic_config


def _config(tmp_path: Path, topic_config: Path, credential: Path) -> RuntimeConfig:
    real_codex = tmp_path / "codex-real"
    real_codex.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    real_codex.chmod(0o700)
    return RuntimeConfig(
        agent_instance_id="agent-1",
        forum_chat_id=-1001,
        state_dir=tmp_path / "state",
        socket_path=tmp_path / "run/runtime.sock",
        database_path=tmp_path / "state/runtime.sqlite",
        real_codex=real_codex,
        real_codex_version="test",
        real_codex_sha256=f"sha256:{hashlib.sha256(real_codex.read_bytes()).hexdigest()}",
        profiles_root=tmp_path / "profiles",
        topic_config_path=topic_config,
        tmux_state_path=tmp_path / "tmux-state.json",
        upstream_sha="0" * 40,
        deepseek_api_key_path=credential,
        allowed_project_roots=(tmp_path,),
    )


def test_claude_wrapper_replaces_only_runtime_owned_model() -> None:
    original = ["--resume", str(uuid.uuid4()), "--allowedTools", "Read", "--model=old"]
    rewritten = _rewrite_model(original, "deepseek-flash")
    assert rewritten == [
        "--resume",
        original[1],
        "--allowedTools",
        "Read",
        "--model",
        "deepseek-flash",
    ]


def test_claude_wrapper_finds_instance_config_from_both_stable_path_shapes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("AI_AGENT_RUNTIME_CONFIG", raising=False)
    expected = Path.home() / ".config/ai-agent-runtime/instances/ta_prod_01.toml"
    assert _config_path("/safe/bin/claude-wrapper@ta_prod_01") == expected
    assert _config_path("/safe/instances/ta_prod_01/bin/claude-wrapper") == expected


def test_claude_wrapper_publishes_private_runtime_metadata(tmp_path: Path) -> None:
    session_id = str(uuid.uuid4())
    sessions = tmp_path / "tmux_sessions"
    session_dir = sessions / "cc-n1001-42"
    session_dir.mkdir(parents=True)
    config_dir = tmp_path / "claude-config" / "deepseek_default"

    path = _write_provider_runtime_metadata(
        tmux_state_path=sessions / "state.json",
        tmux_session="cc-n1001-42",
        config_dir=config_dir,
        session_id=session_id,
    )

    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert json.loads(path.read_text(encoding="utf-8")) == {
        "schema_version": 1,
        "provider": "claude_code",
        "session_id": session_id,
        "config_dir": str(config_dir),
    }
    assert _tui_session_id(["--session-id", session_id]) == session_id
    assert _tui_session_id(["--resume", session_id]) == session_id


def test_claude_wrapper_rejects_metadata_path_escape(tmp_path: Path) -> None:
    sessions = tmp_path / "tmux_sessions"
    sessions.mkdir()

    with pytest.raises(ValueError, match="tmux session name"):
        _write_provider_runtime_metadata(
            tmux_state_path=sessions / "state.json",
            tmux_session="../escape",
            config_dir=tmp_path / "claude-config",
            session_id=str(uuid.uuid4()),
        )


def _applied(tmp_path: Path) -> tuple[RuntimeServer, DesiredSpec]:
    project = tmp_path / "project"
    project.mkdir(mode=0o700)
    credential = tmp_path / "deepseek.token"
    credential.write_text("secret-for-test\n", encoding="utf-8")
    credential.chmod(0o600)
    topic_config = tmp_path / "topic_config.json"
    topic_config.write_text(
        json.dumps(
            {
                "topics": {
                    "42": {
                        "name": "DeepSeek",
                        "cwd": str(project),
                        "engine": "codex",
                        "exec_mode": "tmux",
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    config = _config(tmp_path, topic_config, credential)
    config.profiles_root.mkdir(mode=0o700)
    daemon = RuntimeServer(
        replace(config, claude_config_root=tmp_path / "cli"), identity_verifier=lambda _: None
    )
    spec = DesiredSpec.build(
        binding_id="binding-1",
        agent_instance_id="agent-1",
        project_id="project-1",
        canonical_cwd=str(project),
        provider="claude_code",
        account_profile="deepseek_default",
        model="deepseek-flash",
        reasoning_effort="max",
        generation_id="gen-1",
        revision=1,
    )
    response = daemon._apply_binding(
        "request-1",
        {
            "binding": {
                "binding_id": spec.binding_id,
                "agent_instance_id": spec.agent_instance_id,
                "chat_id": -1001,
                "thread_id": 42,
                "project_id": spec.project_id,
                "canonical_cwd": spec.canonical_cwd,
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
        },
    )
    assert response["ok"] is True
    return daemon, spec


def test_apply_binding_projects_claude_provider_to_upstream_engine(tmp_path: Path) -> None:
    daemon, spec = _applied(tmp_path)
    topic_config = daemon.config.topic_config_path
    credential = daemon.config.deepseek_api_key_path
    try:
        topic = read_topic_config(topic_config).topic(42)
        assert topic is not None
        assert topic.engine == "claude"
        effective = daemon.store.get_effective_spec(spec.binding_id)
        assert effective is not None
        assert effective[0].provider == "claude_code"
        assert effective[1] == credential.resolve()
        assert effective[2].startswith("secret-v1:sha256:")
    finally:
        daemon.store.close()


def _channel(tmp_path: Path) -> tuple[RuntimeServer, Path, RecordingTransport]:
    d, spec = _applied(tmp_path)
    transport = RecordingTransport()
    d.claude_turn_transport = transport
    sid = str(uuid.uuid4())
    profile = spec.account_profile
    path = transcript_path(d.config.claude_config_root / profile, spec.canonical_cwd, sid)
    path.parent.mkdir(parents=True)
    name = "cc-n1001-42"
    d.config.tmux_state_path.write_text(
        json.dumps(
            {
                "-1001:42": {
                    "session_name": name,
                    "provider": "claude",
                    "session_id": sid,
                    "cwd": spec.canonical_cwd,
                }
            }
        )
    )
    pid = os.getpid()
    start = proc_starttime(pid)
    identity = dict(child_pid=pid, child_starttime=start, tmux_session=name, tmux_pane="%7")
    d.store.record_instance(
        instance_id="native",
        binding_id=spec.binding_id,
        wrapper_pid=pid,
        wrapper_starttime=start,
        lifecycle="IDLE",
        applied_digest=spec.spec_digest,
        daemon_boot_id=d.boot_id,
        heartbeat_at=time.time(),
        **identity,
    )
    d.store.record_session_provenance(
        session_id=sid, binding_id=spec.binding_id, account_profile=profile, rollout_path=""
    )
    effective = d.store.get_effective_spec(spec.binding_id)
    assert effective
    d.store.record_process_applied_spec(
        instance_id="native",
        binding_id=spec.binding_id,
        spec=spec,
        evidence={**identity, "session_id": sid, "profile_fingerprint": effective[2]},
    )
    return d, path, transport


def _entry(
    path: Path, role: str, content: object, parent: str | None = None, **extra: object
) -> str:
    uid = str(uuid.uuid4())
    _append(
        path,
        {
            "sessionId": path.stem,
            "uuid": uid,
            "parentUuid": parent,
            "type": role,
            "message": {"role": role, "content": content, "stop_reason": "end_turn"},
            **extra,
        },
    )
    return uid


@pytest.mark.asyncio
async def test_claude_channel_first_enter_exact_turn_and_queue(tmp_path: Path) -> None:
    d, path, transport = _channel(tmp_path)
    try:
        payload = _telegram_input_payload("one", " first \r\nline ")
        first = await d._submit_channel_input("1", payload)
        assert not path.exists()
        assert first["state"] == "QUEUED"
        assert (await d._submit_channel_input("2", payload))["input_id"] == first["input_id"]
        second = await d._submit_channel_input("3", _telegram_input_payload("two", "second"))
        assert second["state"] == "DEFERRED"
        assert [x[2] for x in transport.submissions] == ["first\nline"]
        _entry(path, "user", "ignored", isSidechain=True)
        uid = _entry(path, "user", "first\nline")
        _entry(path, "assistant", [], str(uuid.uuid4()))
        await d._observe_claude_channels()
        running = d.store.channel_input(binding_id="binding-1", input_id=first["input_id"])
        assert running and running["state"] == "RUNNING"
        assert running["provider_turn_id"] == f"claude:{path.stem}:{uid}"
        tool = _entry(path, "user", [{"type": "tool_result"}], uid)
        _entry(path, "assistant", [{"type": "text", "text": "ok"}], tool)
        await d._observe_claude_channels()
        done = d.store.channel_input(binding_id="binding-1", input_id=first["input_id"])
        assert done and done["state"] == "COMPLETED"
        claim = d.store.claim_deferred_channel_input(
            binding_id="binding-1",
            instance_id="native",
            session_id=path.stem,
            spec_digest=first["spec_digest"],
        )
        assert claim
        await d._deliver_channel_input("binding-1", claim["input_id"])
        await d._observe_claude_channels()
        assert [x[2] for x in transport.submissions] == ["first\nline", "second"]
        assert d.store.process_channel_writers("claude_code")[0]["state"] == "QUEUED"
    finally:
        d.store.close()


@pytest.mark.asyncio
async def test_claude_rejects_stale_session_and_command_before_paste(tmp_path: Path) -> None:
    d, path, transport = _channel(tmp_path)
    try:
        with pytest.raises(RuntimeFailureError):
            await d._submit_channel_input("a", _telegram_input_payload("a", " /clear"))
        state = d.config.tmux_state_path
        state.write_text(state.read_text().replace(path.stem, str(uuid.uuid4())))
        with pytest.raises(RuntimeFailureError):
            await d._submit_channel_input("b", _telegram_input_payload("b", "hello"))
        assert not transport.submissions
    finally:
        d.store.close()


@pytest.mark.asyncio
async def test_claude_recovery_requires_first_matching_prompt_and_same_inode(
    tmp_path: Path,
) -> None:
    d, path, transport = _channel(tmp_path)
    try:
        path.touch()
        await d._submit_channel_input("1", _telegram_input_payload("a", "hello"))
        d.store.expire_unconfirmed_inputs(before=time.time() + 1)
        backup = path.with_suffix(".old")
        path.rename(backup)
        uid = _entry(path, "user", "hello")
        _entry(path, "assistant", [{"type": "text", "text": "wrong"}], uid)
        await d._observe_claude_channels()
        assert d.store.process_channel_writers("claude_code")[0]["state"] == "UNKNOWN"
        backup.replace(path)
        uid = _entry(path, "user", "hello")
        _entry(path, "assistant", [{"type": "text", "text": "ok"}], uid)
        await d._observe_claude_channels()
        assert not d.store.process_channel_writers("claude_code")
        assert len(transport.submissions) == 1
    finally:
        d.store.close()


@pytest.mark.asyncio
async def test_claude_editor_matches_only_its_own_paste() -> None:
    rule = "─" * 60

    def box(content: str) -> bytes:
        return f"{rule}\n\u276f\u00a0{content}\n{rule}\n".encode()

    tmux = FakeTmux([box(""), box("one\n  two")])
    transport = ClaudeChannelTransport(runner=tmux, settle_seconds=0)
    await transport.submit(session="managed-session", pane="%7", input_text="one\ntwo")
    assert [cmd[1] for cmd in tmux.commands].count("send-keys") == 1
    assert not transport._paste_visible(box("").decode(), box("[Pasted text #1]").decode(), "short")


@pytest.mark.asyncio
async def test_claude_api_error_releases_writer_without_resubmitting(tmp_path: Path) -> None:
    d, path, transport = _channel(tmp_path)
    try:
        first = await d._submit_channel_input("1", _telegram_input_payload("a", "hello"))
        uid = _entry(path, "user", "hello")
        await d._observe_claude_channels()
        assert d.store.process_channel_target("binding-1")["lifecycle"] == "BUSY"
        _entry(path, "assistant", [{"type": "text", "text": "error"}], uid, isApiErrorMessage=True)
        await d._observe_claude_channels()
        status = d.store.channel_input(binding_id="binding-1", input_id=first["input_id"])
        assert status and status["state"] == "FAILED"
        assert not d.store.process_channel_writers("claude_code")
        assert d.store.process_channel_target("binding-1")["lifecycle"] == "IDLE"
        assert len(transport.submissions) == 1
    finally:
        d.store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("final_text", ["actual response", ""])
async def test_claude_thinking_end_turn_does_not_release_writer(
    tmp_path: Path, final_text: str
) -> None:
    d, path, transport = _channel(tmp_path)
    try:
        first = await d._submit_channel_input("1", _telegram_input_payload("a", "hello"))
        uid = _entry(path, "user", "hello")
        thinking = _entry(path, "assistant", [{"type": "thinking"}], uid)
        await d._observe_claude_channels()
        assert d.store.process_channel_writers("claude_code")[0]["state"] == "RUNNING"
        second = await d._submit_channel_input("2", _telegram_input_payload("b", "next"))
        assert second["state"] == "DEFERRED"
        if final_text:
            _entry(path, "assistant", [{"type": "text", "text": final_text}], thinking)
        else:
            _entry(path, "system", [], str(uuid.uuid4()), subtype="turn_duration")
            await d._observe_claude_channels()
            assert d.store.process_channel_writers("claude_code")
            _entry(path, "system", [], thinking, subtype="turn_duration")
        await d._observe_claude_channels()
        status = d.store.channel_input(binding_id="binding-1", input_id=first["input_id"])
        assert status and status["state"] == "COMPLETED"
        assert status["result_sha256"] == sha256_digest({"result": final_text})
        assert len(transport.submissions) == 1
    finally:
        d.store.close()
