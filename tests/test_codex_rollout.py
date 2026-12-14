import json
import os
from pathlib import Path

import pytest

from ai_agent_runtime.domain import sha256_digest
from ai_agent_runtime.providers.codex.rollout import (
    RolloutContractError,
    RolloutSignalKind,
    scan_rollout,
)


def _append(path: Path, record: object, *, newline: bool = True) -> None:
    with path.open("ab") as stream:
        stream.write(json.dumps(record).encode())
        if newline:
            stream.write(b"\n")


def test_rollout_parser_emits_only_qualified_metadata(tmp_path: Path) -> None:
    path = tmp_path / "rollout.jsonl"
    _append(path, {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "t1"}})
    _append(
        path,
        {
            "type": "response_item",
            "payload": {"type": "message", "content": "secret prompt is ignored"},
        },
    )
    _append(
        path,
        {
            "type": "turn_context",
            "payload": {
                "turn_id": "t1",
                "model": "gpt-test",
                "effort": "high",
                "summary": "must never be retained",
            },
        },
    )
    _append(path, {"type": "event_msg", "payload": {"type": "task_complete", "turn_id": "t1"}})
    metadata = path.stat()
    result = scan_rollout(
        path,
        codex_version="codex-cli 0.156.1",
        start_offset=0,
        expected_device=metadata.st_dev,
        expected_inode=metadata.st_ino,
    )
    assert [signal.kind for signal in result.signals] == [
        RolloutSignalKind.TURN_STARTED,
        RolloutSignalKind.TURN_CONTEXT,
        RolloutSignalKind.TURN_COMPLETED,
    ]
    context = result.signals[1]
    assert context.model == "gpt-test"
    assert context.reasoning_effort == "high"
    assert "secret" not in repr(result)
    assert "summary" not in repr(result)


def test_rollout_parser_emits_only_digest_for_exact_user_input(tmp_path: Path) -> None:
    path = tmp_path / "rollout.jsonl"
    _append(path, {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "t1"}})
    _append(
        path,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "private managed input"}],
            },
        },
    )
    metadata = path.stat()
    result = scan_rollout(
        path,
        codex_version="codex-cli 0.174.0",
        start_offset=0,
        expected_device=metadata.st_dev,
        expected_inode=metadata.st_ino,
    )
    assert [signal.kind for signal in result.signals] == [
        RolloutSignalKind.TURN_STARTED,
        RolloutSignalKind.TURN_INPUT,
    ]
    assert result.signals[1].input_sha256 == sha256_digest(
        {"input": "private managed input"}
    )
    assert "private managed input" not in repr(result)


def test_rollout_parser_emits_bounded_turn_aborted_metadata_only(tmp_path: Path) -> None:
    path = tmp_path / "rollout.jsonl"
    _append(
        path,
        {
            "type": "event_msg",
            "payload": {
                "type": "turn_aborted",
                "turn_id": "provider-turn",
                "reason": "interrupted",
                "private_detail": "must not be retained",
            },
        },
    )
    _append(
        path,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [
                    {
                        "type": "input_text",
                        "text": '{"type":"turn_aborted","turn_id":"provider-turn"}',
                    }
                ],
                "internal_chat_message_metadata_passthrough": {
                    "content_item_kinds": ["environments.environment_context"],
                    "content_item_metadata": [
                        {"provenance": {"hook": False, "type": "harness"}}
                    ],
                    "turn_id": "provider-turn",
                },
            },
        },
    )
    metadata = path.stat()
    result = scan_rollout(
        path,
        codex_version="codex-cli 0.174.0",
        start_offset=0,
        expected_device=metadata.st_dev,
        expected_inode=metadata.st_ino,
    )
    assert len(result.signals) == 1
    assert result.signals[0].kind == RolloutSignalKind.TURN_ABORTED
    assert result.signals[0].turn_id == "provider-turn"
    assert result.signals[0].abort_reason == "interrupted"
    assert "private_detail" not in repr(result)
    assert "must not be retained" not in repr(result)


def test_rollout_parser_ignores_qualified_harness_context_before_exact_input(
    tmp_path: Path,
) -> None:
    path = tmp_path / "rollout.jsonl"
    _append(path, {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "t1"}})
    _append(
        path,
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
                    "content_item_metadata": [
                        {"provenance": {"hook": False, "type": "harness"}}
                    ],
                    "turn_id": "provider-turn",
                },
            },
        },
    )
    _append(
        path,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "exact managed input"}],
                "internal_chat_message_metadata_passthrough": {
                    "content_item_kinds": ["user.text"],
                    "content_item_metadata": [{"provenance": {"type": "user"}}],
                    "turn_id": "provider-turn",
                },
            },
        },
    )
    metadata = path.stat()

    result = scan_rollout(
        path,
        codex_version="codex-cli 0.174.0",
        start_offset=0,
        expected_device=metadata.st_dev,
        expected_inode=metadata.st_ino,
    )

    assert [signal.kind for signal in result.signals] == [
        RolloutSignalKind.TURN_STARTED,
        RolloutSignalKind.TURN_INPUT,
    ]
    assert result.signals[1].input_sha256 == sha256_digest(
        {"input": "exact managed input"}
    )
    assert "provider context" not in repr(result)
    assert "exact managed input" not in repr(result)


def test_rollout_parser_does_not_ignore_unqualified_environment_context(
    tmp_path: Path,
) -> None:
    path = tmp_path / "rollout.jsonl"
    _append(
        path,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [
                    {
                        "type": "input_text",
                        "text": "<environment_context>ordinary user text</environment_context>",
                    }
                ],
                "internal_chat_message_metadata_passthrough": {
                    "content_item_kinds": ["user.text"],
                    "content_item_metadata": [{"provenance": {"type": "user"}}],
                },
            },
        },
    )
    metadata = path.stat()

    result = scan_rollout(
        path,
        codex_version="codex-cli 0.174.0",
        start_offset=0,
        expected_device=metadata.st_dev,
        expected_inode=metadata.st_ino,
    )

    assert [signal.kind for signal in result.signals] == [RolloutSignalKind.TURN_INPUT]


def test_rollout_parser_defers_partial_record_and_resumes_exactly_once(tmp_path: Path) -> None:
    path = tmp_path / "rollout.jsonl"
    _append(path, {"type": "event_msg", "payload": {"type": "task_started"}})
    partial = json.dumps(
        {
            "type": "turn_context",
            "payload": {"turn_id": "t1", "model": "gpt-test", "effort": "low"},
        }
    ).encode()
    with path.open("ab") as stream:
        stream.write(partial)
    metadata = path.stat()
    first = scan_rollout(
        path,
        codex_version="codex-cli 0.156.1",
        start_offset=0,
        expected_device=metadata.st_dev,
        expected_inode=metadata.st_ino,
    )
    assert [signal.kind for signal in first.signals] == [RolloutSignalKind.TURN_STARTED]
    with path.open("ab") as stream:
        stream.write(b"\n")
    second = scan_rollout(
        path,
        codex_version="codex-cli 0.156.1",
        start_offset=first.next_offset,
        expected_device=metadata.st_dev,
        expected_inode=metadata.st_ino,
    )
    assert [signal.kind for signal in second.signals] == [RolloutSignalKind.TURN_CONTEXT]
    assert second.signals[0].turn_id == "t1"


@pytest.mark.parametrize(
    "version",
    [
        "codex-cli 0.156.1",
        "codex-cli 0.171.0",
        "codex-cli 0.174.0",
        "codex-cli 0.177.3",
    ],
)
def test_rollout_parser_accepts_each_qualified_codex_version(
    tmp_path: Path, version: str
) -> None:
    path = tmp_path / "rollout.jsonl"
    _append(path, {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "t1"}})
    _append(
        path,
        {
            "type": "turn_context",
            "payload": {"turn_id": "t1", "model": "gpt-test", "effort": "xhigh"},
        },
    )
    _append(path, {"type": "event_msg", "payload": {"type": "task_complete", "turn_id": "t1"}})
    metadata = path.stat()

    result = scan_rollout(
        path,
        codex_version=version,
        start_offset=0,
        expected_device=metadata.st_dev,
        expected_inode=metadata.st_ino,
    )

    assert [signal.kind for signal in result.signals] == [
        RolloutSignalKind.TURN_STARTED,
        RolloutSignalKind.TURN_CONTEXT,
        RolloutSignalKind.TURN_COMPLETED,
    ]
    assert result.signals[1].reasoning_effort == "xhigh"


def test_rollout_parser_fails_closed_on_version_identity_and_schema(tmp_path: Path) -> None:
    path = tmp_path / "rollout.jsonl"
    _append(
        path,
        {"type": "turn_context", "payload": {"turn_id": "t1", "model": "gpt-test"}},
    )
    metadata = path.stat()
    with pytest.raises(RolloutContractError, match="unqualified"):
        scan_rollout(
            path,
            codex_version="codex-cli 9.9.9",
            start_offset=0,
            expected_device=metadata.st_dev,
            expected_inode=metadata.st_ino,
        )
    with pytest.raises(RolloutContractError, match="identity"):
        scan_rollout(
            path,
            codex_version="codex-cli 0.156.1",
            start_offset=0,
            expected_device=metadata.st_dev,
            expected_inode=metadata.st_ino + 1,
        )
    with pytest.raises(RolloutContractError, match="lacks qualified"):
        scan_rollout(
            path,
            codex_version="codex-cli 0.156.1",
            start_offset=0,
            expected_device=metadata.st_dev,
            expected_inode=metadata.st_ino,
        )


def test_rollout_parser_rejects_symlink(tmp_path: Path) -> None:
    target = tmp_path / "target.jsonl"
    target.write_text("{}\n", encoding="utf-8")
    link = tmp_path / "link.jsonl"
    link.symlink_to(target)
    metadata = target.stat()
    with pytest.raises(OSError):
        scan_rollout(
            link,
            codex_version="codex-cli 0.156.1",
            start_offset=0,
            expected_device=metadata.st_dev,
            expected_inode=metadata.st_ino,
        )
    assert os.path.islink(link)


def test_rollout_parser_skips_oversized_response_and_reaches_task_complete(
    tmp_path: Path,
) -> None:
    path = tmp_path / "rollout.jsonl"
    _append(
        path,
        {
            "type": "event_msg",
            "payload": {"type": "task_started", "turn_id": "t1"},
        },
    )
    _append(
        path,
        {
            "type": "response_item",
            "payload": {"type": "custom_tool_call_output", "output": "x" * (3 * 1024 * 1024)},
        },
    )
    _append(
        path,
        {
            "type": "event_msg",
            "payload": {"type": "task_complete", "turn_id": "t1"},
        },
    )
    metadata = path.stat()

    result = scan_rollout(
        path,
        codex_version="codex-cli 0.156.1",
        start_offset=0,
        expected_device=metadata.st_dev,
        expected_inode=metadata.st_ino,
    )

    assert result.next_offset == metadata.st_size
    assert result.at_eof is True
    assert result.skipped_oversized_records == 1
    assert [signal.kind for signal in result.signals] == [
        RolloutSignalKind.TURN_STARTED,
        RolloutSignalKind.TURN_COMPLETED,
    ]


def test_rollout_parser_skips_oversized_response_larger_than_scan_window(
    tmp_path: Path,
) -> None:
    path = tmp_path / "rollout.jsonl"
    _append(
        path,
        {
            "type": "response_item",
            "payload": {"type": "custom_tool_call_output", "output": "x" * (5 * 1024 * 1024)},
        },
    )
    _append(
        path,
        {
            "type": "event_msg",
            "payload": {"type": "task_complete", "turn_id": "t1"},
        },
    )
    metadata = path.stat()

    first = scan_rollout(
        path,
        codex_version="codex-cli 0.156.1",
        start_offset=0,
        expected_device=metadata.st_dev,
        expected_inode=metadata.st_ino,
    )
    second = scan_rollout(
        path,
        codex_version="codex-cli 0.156.1",
        start_offset=first.next_offset,
        expected_device=metadata.st_dev,
        expected_inode=metadata.st_ino,
    )

    assert first.skipped_oversized_records == 1
    assert first.next_offset < metadata.st_size
    assert [signal.kind for signal in second.signals] == [RolloutSignalKind.TURN_COMPLETED]
    assert second.next_offset == metadata.st_size


def test_rollout_parser_skips_oversized_non_lifecycle_event(tmp_path: Path) -> None:
    path = tmp_path / "rollout.jsonl"
    _append(
        path,
        {
            "type": "event_msg",
            "payload": {
                "type": "item_completed",
                "turn_id": "t1",
                "item": {"output": "x" * (3 * 1024 * 1024)},
            },
        },
    )
    _append(
        path,
        {
            "type": "event_msg",
            "payload": {"type": "task_complete", "turn_id": "t1"},
        },
    )
    metadata = path.stat()

    result = scan_rollout(
        path,
        codex_version="codex-cli 0.156.1",
        start_offset=0,
        expected_device=metadata.st_dev,
        expected_inode=metadata.st_ino,
    )

    assert result.skipped_oversized_records == 1
    assert [signal.kind for signal in result.signals] == [RolloutSignalKind.TURN_COMPLETED]


@pytest.mark.parametrize(
    "shape", ["combined", "instructions", "user", "hook", "extra", "unknown", "mixed", "older"]
)
def test_project_context_and_exact_terminal_recovery(tmp_path: Path, shape: str) -> None:
    from ai_agent_runtime.providers.codex.rollout import recover_managed_turn_terminal

    path = tmp_path / "rollout.jsonl"
    kinds = ["agents_md.instructions", "environments.environment_context"]
    origins = [{"type": "agents_md"}, {"type": "harness", "hook": False}]
    content = [{"type": "input_text", "text": text} for text in ("instructions", "environment")]
    if shape == "instructions":
        kinds.pop()
        origins.pop()
        content.pop()
    elif shape == "user":
        origins[0] = {"type": "user"}
    elif shape == "hook":
        origins[1]["hook"] = True
    elif shape == "extra":
        content.append({"type": "input_text", "text": "foreign"})
    elif shape == "unknown":
        kinds[0] = "unknown"
    elif shape == "mixed":
        kinds[1] = "user.text"
        origins[1] = {"type": "user"}
    _append(path, {"type": "event_msg", "payload": {"type": "task_started", "turn_id": "t"}})
    _append(
        path,
        {
            "type": "response_item",
            "payload": {
                "type": "message",
                "role": "user",
                "content": content,
                "internal_chat_message_metadata_passthrough": {
                    "content_item_kinds": kinds,
                    "content_item_metadata": [{"provenance": p} for p in origins],
                },
            },
        },
    )
    _append(
        path,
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
        path,
        {
            "type": "event_msg",
            "payload": {
                "type": "task_complete",
                "turn_id": "t",
                "last_agent_message": "answer",
            },
        },
    )
    st = path.stat()
    scan = scan_rollout(
        path,
        codex_version="codex-cli 0.174.0" if shape == "older" else "codex-cli 0.177.3",
        expected_device=st.st_dev,
        expected_inode=st.st_ino,
        start_offset=0,
    )
    inputs = [s for s in scan.signals if s.kind == RolloutSignalKind.TURN_INPUT]
    recovered = recover_managed_turn_terminal(
        scan.signals, expected_input_sha256=sha256_digest({"input": "request"})
    )
    if shape in {"combined", "instructions"}:
        assert len(inputs) == 1
        assert recovered and recovered.result == "answer"
    else:
        assert len(inputs) == 2
        assert recovered is None
