"""Metadata-only parser for version-qualified Codex rollout events."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

from ai_agent_runtime.domain import sha256_digest

QUALIFIED_CODEX_VERSIONS = frozenset(
    {
        "codex-cli 0.156.1",
        "codex-cli 0.171.0",
        "codex-cli 0.174.0",
        "codex-cli 0.177.3",
    }
)


class RolloutSignalKind(StrEnum):
    TURN_STARTED = "TURN_STARTED"
    TURN_INPUT = "TURN_INPUT"
    TURN_CONTEXT = "TURN_CONTEXT"
    TURN_COMPLETED = "TURN_COMPLETED"
    TURN_ABORTED = "TURN_ABORTED"


@dataclass(frozen=True, slots=True)
class RolloutSignal:
    kind: RolloutSignalKind
    end_offset: int
    turn_id: str | None
    model: str | None = None
    reasoning_effort: str | None = None
    evidence_digest: str | None = None
    result: str | None = None
    input_sha256: str | None = None
    abort_reason: str | None = None


@dataclass(frozen=True, slots=True)
class RolloutScan:
    next_offset: int
    signals: tuple[RolloutSignal, ...]
    at_eof: bool
    skipped_oversized_records: int = 0
    range_proof: RolloutRangeProof | None = None


@dataclass(frozen=True, slots=True)
class RolloutRangeProof:
    start_offset: int
    end_offset: int
    content_sha256: str


@dataclass(frozen=True, slots=True)
class RecoveredManagedTurnTerminal:
    provider_turn_id: str
    result: str | None


@dataclass(frozen=True, slots=True)
class RecoveredManagedTurnAbort:
    provider_turn_id: str
    reason: str


class RolloutContractError(ValueError):
    pass


def validate_rollout_range_proofs(
    path: Path,
    *,
    expected_device: int,
    expected_inode: int,
    proofs: Sequence[RolloutRangeProof],
) -> None:
    """Revalidate the exact source bytes immediately before state recovery."""

    if not proofs:
        raise RolloutContractError("rollout recovery has no byte-range proof")
    flags = os.O_RDONLY | os.O_CLOEXEC
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags)
    try:
        metadata = os.fstat(fd)
        if (
            not stat.S_ISREG(metadata.st_mode)
            or metadata.st_uid != os.getuid()
            or metadata.st_dev != expected_device
            or metadata.st_ino != expected_inode
        ):
            raise RolloutContractError("rollout recovery source identity changed")
        previous_end: int | None = None
        for proof in proofs:
            if (
                proof.start_offset < 0
                or proof.end_offset <= proof.start_offset
                or (previous_end is not None and proof.start_offset != previous_end)
                or proof.end_offset > metadata.st_size
            ):
                raise RolloutContractError("rollout recovery range is invalid")
            digest = hashlib.sha256()
            offset = proof.start_offset
            while offset < proof.end_offset:
                chunk = os.pread(fd, min(1024 * 1024, proof.end_offset - offset), offset)
                if not chunk:
                    raise RolloutContractError("rollout recovery range was truncated")
                digest.update(chunk)
                offset += len(chunk)
            if digest.hexdigest() != proof.content_sha256:
                raise RolloutContractError("rollout recovery source bytes changed")
            previous_end = proof.end_offset
    finally:
        os.close(fd)


def recover_managed_turn_terminal(
    signals: tuple[RolloutSignal, ...], *, expected_input_sha256: str
) -> RecoveredManagedTurnTerminal | None:
    """Prove one previously ambiguous turn from immutable rollout metadata.

    Recovery is deliberately stricter than ordinary forward observation.  The
    first complete provider turn after the stored baseline must contain exactly
    one qualified user input, that input must have the expected digest, and the
    same provider turn must then terminate.  A foreign, duplicate, partial, or
    structurally inconsistent sequence remains unresolved.
    """

    active_turn_id: str | None = None
    exact_input_seen = False
    for signal in signals:
        if signal.kind == RolloutSignalKind.TURN_STARTED:
            if active_turn_id is not None or signal.turn_id is None:
                return None
            active_turn_id = signal.turn_id
            continue
        if signal.kind == RolloutSignalKind.TURN_INPUT:
            if (
                active_turn_id is None
                or exact_input_seen
                or signal.input_sha256 != expected_input_sha256
            ):
                return None
            exact_input_seen = True
            continue
        if signal.kind == RolloutSignalKind.TURN_CONTEXT:
            if active_turn_id is None or signal.turn_id != active_turn_id:
                return None
            continue
        if signal.kind == RolloutSignalKind.TURN_COMPLETED:
            if active_turn_id is None or signal.turn_id != active_turn_id or not exact_input_seen:
                return None
            return RecoveredManagedTurnTerminal(
                provider_turn_id=active_turn_id,
                result=signal.result,
            )
    return None


def recover_managed_turn_abort(
    signals: tuple[RolloutSignal, ...],
    *,
    expected_provider_turn_id: str,
    expected_input_sha256: str,
) -> RecoveredManagedTurnAbort | None:
    """Prove that the exact correlated managed turn ended by interruption.

    This recovery is used only after Runtime has already persisted both the
    exact provider turn correlation and a stop intent.  Re-reading starts at
    the managed turn's immutable pre-submit baseline so a cursor that advanced
    under an older parser does not lose the provider terminal record.  A
    foreign input before correlation, a partial turn, a different terminal, or
    a non-interrupted abort fails closed.  Additional user-role metadata after
    the exact input cannot replace the required structured abort.
    """

    active_turn_id: str | None = None
    exact_input_seen = False
    for signal in signals:
        if signal.kind == RolloutSignalKind.TURN_STARTED:
            if active_turn_id is not None or signal.turn_id != expected_provider_turn_id:
                return None
            active_turn_id = signal.turn_id
            continue
        if signal.kind == RolloutSignalKind.TURN_INPUT:
            if active_turn_id != expected_provider_turn_id:
                return None
            if exact_input_seen:
                # The exact provider turn is already durably correlated.  Codex
                # may append further user-role metadata (for example a queued
                # follow-up) before recording the structured abort.  Such input
                # is neither terminal evidence nor a new provider turn and must
                # not hide the later exact turn_aborted record.
                continue
            if signal.input_sha256 != expected_input_sha256:
                return None
            exact_input_seen = True
            continue
        if signal.kind == RolloutSignalKind.TURN_CONTEXT:
            if active_turn_id is None or signal.turn_id != active_turn_id:
                return None
            continue
        if signal.kind == RolloutSignalKind.TURN_COMPLETED:
            return None
        if signal.kind == RolloutSignalKind.TURN_ABORTED:
            if (
                active_turn_id != expected_provider_turn_id
                or signal.turn_id != active_turn_id
                or not exact_input_seen
                or signal.abort_reason != "interrupted"
            ):
                return None
            return RecoveredManagedTurnAbort(
                provider_turn_id=active_turn_id,
                reason=signal.abort_reason,
            )
    return None


_OUTER_TYPE = re.compile(rb'"type"\s*:\s*"([^"\\]+)"')
_SIGNAL_RECORD_TYPES = frozenset({b"event_msg", b"turn_context"})
_LIFECYCLE_EVENT_TYPES = frozenset(
    {
        b"task_started",
        b"turn_started",
        b"task_complete",
        b"turn_complete",
        b"turn_aborted",
    }
)
_TYPE_PREFIX_BYTES = 8192


def _oversized_record_is_ignorable(prefix: bytes) -> bool:
    """Classify a qualified Codex record without retaining its large payload.

    Qualified Codex releases emit the top-level ``type`` before ``payload``. Lifecycle
    evidence lives only in ``event_msg`` and ``turn_context`` records, both of
    which are bounded metadata records. Large response/tool records may contain
    arbitrary user data and are intentionally skipped rather than decoded.
    """

    matches = tuple(_OUTER_TYPE.finditer(prefix[:_TYPE_PREFIX_BYTES]))
    if not matches:
        raise RolloutContractError("oversized rollout record lacks a bounded outer type")
    outer_type = matches[0].group(1)
    if outer_type not in _SIGNAL_RECORD_TYPES:
        return True
    if outer_type == b"turn_context":
        return False
    if len(matches) < 2:
        raise RolloutContractError("oversized event record lacks a bounded event type")
    return matches[1].group(1) not in _LIFECYCLE_EVENT_TYPES


def _skip_oversized_record(fd: int, initial: bytes, *, max_bytes: int) -> tuple[int, bool]:
    """Return bytes through the record newline, using bounded memory.

    A missing newline means the writer has not completed the record yet; in
    that case the caller must retain its previous durable cursor.
    """

    if not _oversized_record_is_ignorable(initial):
        raise RolloutContractError("qualified lifecycle record exceeds maximum size")
    consumed = len(initial)
    while True:
        chunk = os.read(fd, max_bytes)
        newline = chunk.find(b"\n")
        if newline >= 0:
            return consumed + newline + 1, True
        consumed += len(chunk)
        if not chunk:
            return consumed, False


def scan_rollout(
    path: Path,
    *,
    codex_version: str,
    start_offset: int,
    expected_device: int,
    expected_inode: int,
    max_bytes: int = 4 * 1024 * 1024,
    max_line_bytes: int = 2 * 1024 * 1024,
) -> RolloutScan:
    """Read only complete JSONL records and retain no prompt/transcript content."""

    if codex_version not in QUALIFIED_CODEX_VERSIONS:
        raise RolloutContractError(f"unqualified Codex rollout version: {codex_version}")
    if start_offset < 0 or max_bytes < 1 or max_line_bytes < 1:
        raise RolloutContractError("invalid rollout scan bounds")
    flags = os.O_RDONLY | os.O_CLOEXEC
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags)
    try:
        metadata = os.fstat(fd)
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_uid != os.getuid():
            raise RolloutContractError("rollout must be an owned regular file")
        if metadata.st_dev != expected_device or metadata.st_ino != expected_inode:
            raise RolloutContractError("rollout identity changed")
        if start_offset > metadata.st_size:
            raise RolloutContractError("rollout was truncated")
        os.lseek(fd, start_offset, os.SEEK_SET)
        chunk = os.read(fd, max_bytes)
        file_size = metadata.st_size
        if b"\n" not in chunk and len(chunk) > max_line_bytes:
            skipped_length, complete = _skip_oversized_record(
                fd,
                chunk,
                max_bytes=max_bytes,
            )
            if not complete:
                return RolloutScan(
                    next_offset=start_offset,
                    signals=(),
                    at_eof=True,
                )
            next_offset = start_offset + skipped_length
            return RolloutScan(
                next_offset=next_offset,
                signals=(),
                at_eof=next_offset >= file_size,
                skipped_oversized_records=1,
            )
    finally:
        os.close(fd)
    complete_length = chunk.rfind(b"\n") + 1
    if complete_length == 0:
        if len(chunk) > max_line_bytes:
            raise RolloutContractError("rollout line exceeds maximum size")
        return RolloutScan(
            next_offset=start_offset,
            signals=(),
            at_eof=start_offset + len(chunk) >= file_size,
        )

    signals: list[RolloutSignal] = []
    consumed = 0
    skipped_oversized_records = 0
    for raw_line in chunk[:complete_length].splitlines(keepends=True):
        consumed += len(raw_line)
        if len(raw_line) > max_line_bytes:
            if not _oversized_record_is_ignorable(raw_line):
                raise RolloutContractError("qualified lifecycle record exceeds maximum size")
            skipped_oversized_records += 1
            continue
        try:
            record = json.loads(raw_line)
        except json.JSONDecodeError as exc:
            raise RolloutContractError("invalid complete rollout JSON record") from exc
        signal = _signal_from_record(
            record, end_offset=start_offset + consumed, codex_version=codex_version
        )
        if signal is not None:
            signals.append(signal)
    return RolloutScan(
        next_offset=start_offset + complete_length,
        signals=tuple(signals),
        at_eof=start_offset + complete_length >= file_size,
        skipped_oversized_records=skipped_oversized_records,
        range_proof=RolloutRangeProof(
            start_offset=start_offset,
            end_offset=start_offset + complete_length,
            content_sha256=hashlib.sha256(chunk[:complete_length]).hexdigest(),
        ),
    )


def _signal_from_record(
    record: object, *, end_offset: int, codex_version: str
) -> RolloutSignal | None:
    if not isinstance(record, dict):
        return None
    payload = record.get("payload")
    if record.get("type") == "event_msg" and isinstance(payload, dict):
        event_type = payload.get("type")
        turn_id = _optional_string(payload.get("turn_id"))
        if event_type in {"task_started", "turn_started"}:
            return RolloutSignal(
                kind=RolloutSignalKind.TURN_STARTED,
                end_offset=end_offset,
                turn_id=turn_id,
            )
        if event_type in {"task_complete", "turn_complete"}:
            result = payload.get("last_agent_message")
            return RolloutSignal(
                kind=RolloutSignalKind.TURN_COMPLETED,
                end_offset=end_offset,
                turn_id=turn_id,
                result=result if isinstance(result, str) else None,
            )
        if event_type == "turn_aborted":
            return RolloutSignal(
                kind=RolloutSignalKind.TURN_ABORTED,
                end_offset=end_offset,
                turn_id=turn_id,
                abort_reason=_optional_string(payload.get("reason")),
            )
        return None
    if (
        record.get("type") == "response_item"
        and isinstance(payload, dict)
        and payload.get("type") == "message"
        and payload.get("role") == "user"
    ):
        if _is_codex_harness_context(payload, codex_version):
            return None
        input_text = _user_message_text(payload.get("content"))
        if input_text is None:
            return None
        return RolloutSignal(
            kind=RolloutSignalKind.TURN_INPUT,
            end_offset=end_offset,
            turn_id=None,
            input_sha256=sha256_digest({"input": input_text}),
        )
    if record.get("type") != "turn_context" or not isinstance(payload, dict):
        return None
    model = _optional_string(payload.get("model"))
    effort = _optional_string(payload.get("effort"))
    turn_id = _optional_string(payload.get("turn_id"))
    if model is None or effort is None or turn_id is None:
        raise RolloutContractError("turn_context lacks qualified model/effort/turn identity")
    evidence = {
        "end_offset": end_offset,
        "event_type": "turn_context",
        "model": model,
        "reasoning_effort": effort,
        "turn_id": turn_id,
    }
    return RolloutSignal(
        kind=RolloutSignalKind.TURN_CONTEXT,
        end_offset=end_offset,
        turn_id=turn_id,
        model=model,
        reasoning_effort=effort,
        evidence_digest=sha256_digest(evidence),
    )


def _optional_string(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _is_codex_harness_context(payload: dict[str, Any], codex_version: str) -> bool:
    """Ignore only complete, version-qualified provider context records.

    User input and provider context share the user role. Match every block
    against its provenance, never against a prefix in user-controlled text.
    """
    metadata = payload.get("internal_chat_message_metadata_passthrough")
    if not isinstance(metadata, dict):
        return False
    kinds = metadata.get("content_item_kinds")
    items = metadata.get("content_item_metadata")
    content = payload.get("content")
    if not isinstance(items, list) or not isinstance(content, list):
        return False
    if len(content) != len(items) or not all(
        isinstance(block, dict)
        and block.get("type") == "input_text"
        and isinstance(block.get("text"), str)
        for block in content
    ):
        return False
    if not all(isinstance(item, dict) for item in items):
        return False
    origins = [item.get("provenance") for item in items]
    environment = {"type": "harness", "hook": False}
    # Python equates 0 with False. The hook marker must be a JSON boolean.
    if any(
        not isinstance(origin, dict) or ("hook" in origin and origin["hook"] is not False)
        for origin in origins
    ):
        return False
    if kinds == ["environments.environment_context"]:
        return origins == [environment]
    if codex_version != "codex-cli 0.177.3":
        return False
    instructions = {"type": "agents_md"}
    if kinds == ["agents_md.instructions"]:
        return origins == [instructions]
    return (
        kinds == ["agents_md.instructions", "environments.environment_context"]
        and origins == [instructions, environment]
    )


def _user_message_text(content: object) -> str | None:
    """Extract exact text only long enough to hash it for turn ownership.

    The scanner never includes the prompt in a signal or durable state.  A
    non-text/mixed user message is deliberately not eligible for managed-turn
    correlation.
    """

    if isinstance(content, str):
        return content
    if not isinstance(content, list) or not content:
        return None
    parts: list[str] = []
    for item in content:
        if (
            not isinstance(item, dict)
            or item.get("type") not in {"input_text", "text"}
            or not isinstance(item.get("text"), str)
        ):
            return None
        parts.append(item["text"])
    return "".join(parts)
