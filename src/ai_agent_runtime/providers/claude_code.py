"""Claude Code editor and native session transcript evidence."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import stat
import subprocess
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from ai_agent_runtime.domain import sha256_digest
from ai_agent_runtime.providers.tmux import (
    ManagedTurnTransportError,
    TmuxTurnTransport,
    _supported_text,
)


class ClaudeChannelTransport(TmuxTurnTransport):
    prompt_re = re.compile(r"^\u276f\s?(.*)$")
    prompt_spaces = (" ", "\u00a0")

    async def _wrap_width(self, session: str, pane: str, width: int) -> int | None:
        # Claude hides a run of spaces at a soft wrap. Do not treat arbitrary
        # whitespace as equivalent. Only reflow a private, detached window
        # with inherited sizing. Never resize another pane or an attached UI.
        fields = (
            "#{session_name}\t#{pane_id}\t#{window_width}\t#{window_panes}\t"
            "#{session_attached}\t#{window_linked}\t#{pane_in_mode}\t#{window_zoomed_flag}"
        )
        result = await self._run(["tmux", "display-message", "-p", "-t", pane, fields])
        parts = result.stdout.decode(errors="replace").strip().split("\t")
        if (
            len(parts) != 8
            or parts[:2] != [session, pane]
            or parts[3:] != ["1", "0", "0", "0", "0"]
            or not parts[2].isdecimal()
            or not 1 <= int(parts[2]) < width
        ):
            return None
        sizing = await self._run(["tmux", "show-options", "-w", "-t", pane, "window-size"])
        return None if sizing.stdout.strip() else int(parts[2])

    async def submit(self, *, session: str, pane: str, input_text: str) -> None:
        # The UTF-8 byte count bounds the rendered columns of printable text.
        # Exclude oversized pastes and avoid any geometry changes on short input.
        width = (
            max((len(line.encode()) for line in input_text.split("\n") if "  " in line), default=0)
            + 12
        )
        old_width = None
        if 12 < width <= 1024 and _supported_text(input_text):
            try:
                old_width = await self._wrap_width(session, pane, width)
            except (OSError, subprocess.SubprocessError) as exc:
                raise ManagedTurnTransportError(
                    "Claude window sizing unavailable", ambiguous=False
                ) from exc
        if old_width is None:
            await super().submit(session=session, pane=pane, input_text=input_text)
            return

        before = await self._capture(pane)
        self._require_empty_editor(before)
        await self._verify_target(session, pane, screen=before, empty=True)
        try:
            try:
                await self._run(["tmux", "resize-window", "-t", pane, "-x", str(width)])
            except (OSError, subprocess.SubprocessError) as exc:
                raise ManagedTurnTransportError(
                    "Claude window reflow failed", ambiguous=False
                ) from exc
            await asyncio.sleep(self._settle_seconds)
            # Original checks still apply after redraw, including target identity,
            # empty editor and two matching captures before the sole Enter.
            await super().submit(session=session, pane=pane, input_text=input_text)
        finally:
            try:
                await self._run(
                    [
                        "tmux",
                        "resize-window",
                        "-t",
                        pane,
                        "-x",
                        str(old_width),
                        ";",
                        "set-window-option",
                        "-u",
                        "-t",
                        pane,
                        "window-size",
                    ]
                )
            except (OSError, subprocess.SubprocessError):
                # Cleanup must not turn a successful Enter into a retry.
                logging.getLogger(__name__).warning("Claude window size restoration failed")

    @staticmethod
    def prepare_channel_input(text: str) -> str:
        lines = text.replace("\r\n", "\n").split("\n")
        prepared = "\n".join(line.rstrip(" ") for line in lines).strip(" \n\u00a0\u202f")
        if not _supported_text(prepared) or prepared.startswith(("/", "!")):
            raise ValueError("unsupported Claude channel text or local command")
        return prepared

    def _require_empty_editor(self, before: str) -> None:
        super()._require_empty_editor(before)
        if "esc to interrupt" in before.lower().split("\u276f")[-1]:
            raise ManagedTurnTransportError("Claude is busy", ambiguous=False)

    @classmethod
    def _paste_visible(cls, before: str, after: str, text: str) -> bool:
        composer = cls._input_composer(after)
        if not composer or not cls._input_is_empty(before):
            return False
        first, rest = composer
        if rest:
            return cls._wrapped_paste_visible(after, text)
        if first == text:
            return True
        # Claude collapses a large bracketed paste to a numbered chip.
        count = text.count("\n")
        suffix = f" +{count} lines" if count else ""
        return bool(
            (len(text.encode()) >= 1000 or count >= 3)
            and re.fullmatch(r"\[Pasted text #[1-9]\d*" + re.escape(suffix) + r"\]", first)
        )


def transcript_path(config_dir: Path, cwd: str, session_id: str) -> Path:
    if str(UUID(session_id, version=4)) != session_id:
        raise ValueError("invalid Claude session id")
    slug = re.sub("[^a-zA-Z0-9-]", "-", str(cwd))
    path = config_dir / "projects" / slug / f"{session_id}.jsonl"
    if not path.is_absolute() or path.resolve() != path:
        raise ValueError("invalid Claude transcript path")
    return path


def transcript_stat(path: Path) -> os.stat_result:
    try:
        info = path.lstat()
    except FileNotFoundError:
        # A fresh Claude session creates this file only after Enter.
        return os.stat_result((0,) * 10)
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1:
        raise ValueError("invalid Claude transcript")
    return info


@dataclass(frozen=True)
class ClaudeTurn:
    turn_id: str
    digest: str
    offset: int
    result: str | None = None
    api_error: bool = False


def read_turn(
    path: Path, session_id: str, baseline: int, info: os.stat_result
) -> ClaudeTurn | None:
    """Follow the first main-chain prompt after dispatch, never a later text match."""
    if info.st_size <= baseline:
        return None
    turn = None
    chain: set[str] = set()
    empty_terminal: str | None = None
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        if not os.path.samestat(info, os.fstat(stream.fileno())):
            raise ValueError("Claude transcript changed")
        stream.seek(baseline)
        if baseline:
            stream.seek(baseline - 1)
            if stream.read(1) != b"\n":
                raise ValueError("incomplete Claude dispatch boundary")
        while stream.tell() < info.st_size:
            raw = stream.readline(min(16 * 1024**2, info.st_size - stream.tell()))
            if not raw.endswith(b"\n"):
                break
            row = json.loads(raw)
            if not isinstance(row, dict) or row.get("isSidechain"):
                continue
            uid = row.get("uuid")
            if not isinstance(uid, str) or not uid:
                continue
            if row.get("sessionId") != session_id:
                raise ValueError("unexpected Claude session")
            kind = row.get("type")
            message = row.get("message")
            if not isinstance(message, dict):
                message = {}
            content = message.get("content")
            if kind == "user" and not row.get("isMeta"):
                if isinstance(content, list) and not any(
                    isinstance(block, dict) and block.get("type") == "tool_result"
                    for block in content
                ):
                    content = "\n".join(
                        str(block.get("text", ""))
                        for block in content
                        if isinstance(block, dict) and block.get("type") == "text"
                    )
                if isinstance(content, str):
                    if turn or message.get("role") != "user" or str(UUID(uid)) != uid:
                        raise ValueError("ambiguous Claude input")
                    turn = ClaudeTurn(
                        f"claude:{session_id}:{uid}",
                        sha256_digest({"input": content}),
                        stream.tell(),
                    )
                    chain.add(uid)
                    continue
            if not turn or row.get("parentUuid") not in chain:
                continue
            chain.add(uid)
            if (
                kind == "system"
                and row.get("subtype") == "turn_duration"
                and empty_terminal is not None
                and row.get("parentUuid") == empty_terminal
            ):
                return ClaudeTurn(turn.turn_id, turn.digest, turn.offset, "")
            if (
                kind == "assistant"
                and message.get("role") == "assistant"
                and message.get("stop_reason")
                in (
                    "end_turn",
                    "stop_sequence",
                    "max_tokens",
                    "model_context_window_exceeded",
                    "refusal",
                )
                and isinstance(content, list)
            ):
                result = "\n".join(
                    str(block.get("text", ""))
                    for block in content
                    if isinstance(block, dict) and block.get("type") == "text"
                )
                # Claude may persist a thinking block and its later answer
                # as separate rows carrying the same end_turn stop reason.
                # An empty fragment alone cannot release the channel writer.
                if (
                    not result
                    and message.get("stop_reason") == "end_turn"
                    and row.get("isApiErrorMessage") is not True
                ):
                    empty_terminal = uid
                    continue
                return ClaudeTurn(
                    turn.turn_id,
                    turn.digest,
                    turn.offset,
                    result,
                    row.get("isApiErrorMessage") is True,
                )
    return turn
