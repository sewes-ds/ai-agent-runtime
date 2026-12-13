"""Fail-closed Codex TUI transport for Runtime-owned managed turns."""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import subprocess
import uuid
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Protocol

_TMUX_TIMEOUT_SECONDS = 5.0
_MODAL_RE = re.compile(
    r"(?:Esc to (?:cancel|clear|exit|dismiss|close)|Enter to confirm)",
    re.IGNORECASE,
)
_PROMPT_RE = re.compile("^\N{SINGLE RIGHT-POINTING ANGLE QUOTATION MARK}\\s?(.*)$")
_SEPARATOR_RE = re.compile(r"^[─━—-]{20,}\s*$")
_PASTED_RE = re.compile(
    r"^\[Pasted (?:Content|text)(?: #?\d+)? "
    r"(?P<count>\d+(?:\.\d+)?k?|\d[\d,]*) chars\]$",
    re.IGNORECASE,
)
_EMPTY_INPUT_PLACEHOLDERS = frozenset({"", "Ask Codex to do anything"})


def _supported_text(text: str) -> bool:
    # Preserve the exact bytes of non-breaking spaces and joined emoji.
    return bool(text.strip()) and all(
        char.isprintable() or char in "\n\u00a0\u202f\u200d" for char in text
    )


class ManagedTurnTransportError(RuntimeError):
    """A delivery failure with an explicit mutation/ambiguity boundary."""

    def __init__(self, detail: str, *, ambiguous: bool) -> None:
        super().__init__(detail)
        self.ambiguous = ambiguous


class _CursorNotReadyError(ManagedTurnTransportError):
    """The editor and cursor may have been sampled across a redraw."""


class ManagedTurnTransport(Protocol):
    async def submit(self, *, session: str, pane: str, input_text: str) -> None: ...

    async def stop(self, *, session: str, pane: str) -> None: ...


class CodexManagedTurnTransport:
    @staticmethod
    def prepare_channel_input(text: str) -> str:
        """Freeze the Telegram text before hashing, queuing or native delivery.

        The CLI trims the prompt and pane captures omit line-end padding.
        Preserve blank lines and indentation within the message. Never promote
        a padded slash command into an executable command.
        """
        lines = text.replace("\r\n", "\n").split("\n")
        prepared = "\n".join(line.rstrip(" ") for line in lines).strip(" \n\u00a0\u202f")
        if (
            not _supported_text(prepared)
            or prepared in _EMPTY_INPUT_PLACEHOLDERS
            or (prepared != text and prepared.startswith("/"))
        ):
            raise ValueError("unsupported channel text or padded command")
        return prepared

    @staticmethod
    def supports_followup(version: str, text: str) -> bool:
        return version in {
            "codex-cli 0.174.0",
            "codex-cli 0.177.3",
        } and not text.lstrip().startswith("/")

    def __init__(
        self,
        *,
        tmux_tmpdir: Path | None = None,
        runner: Callable[..., subprocess.CompletedProcess[bytes]] = subprocess.run,
        settle_seconds: float = 0.2,
    ) -> None:
        self._tmux_tmpdir = tmux_tmpdir
        self._runner = runner
        self._settle_seconds = settle_seconds

    async def _run(
        self,
        command: Sequence[str],
        *,
        input_bytes: bytes | None = None,
        check: bool = True,
    ) -> subprocess.CompletedProcess[bytes]:
        environment = None
        if self._tmux_tmpdir is not None:
            environment = os.environ.copy()
            environment["TMUX_TMPDIR"] = str(self._tmux_tmpdir)
        return await asyncio.to_thread(
            self._runner,
            list(command),
            input=input_bytes,
            capture_output=True,
            check=check,
            env=environment,
            timeout=_TMUX_TIMEOUT_SECONDS,
        )

    async def _verify_target(
        self, session: str, pane: str, *, screen: str | None = None, empty: bool = False
    ) -> None:
        try:
            fields = "#{session_name}\t#{pane_id}\t#{cursor_x}\t#{cursor_y}"
            result = await self._run(["tmux", "display-message", "-p", "-t", pane, fields])
        except (OSError, subprocess.SubprocessError) as exc:
            raise ManagedTurnTransportError("tmux target is unavailable", ambiguous=False) from exc
        observed = result.stdout.decode("utf-8", errors="replace").strip().split("\t")
        if len(observed) != 4 or observed[:2] != [session, pane]:
            raise ManagedTurnTransportError("tmux target identity mismatch", ambiguous=False)

        if screen is None:
            return
        # A stale box can remain below or above the actual editor after redraw.
        # The cursor must be inside the specific box used to prove this mutation.
        lines = screen.splitlines()
        borders = [i for i, line in enumerate(lines) if _SEPARATOR_RE.fullmatch(line)]
        if len(borders) >= 2 and all(value.isdecimal() for value in observed[2:]):
            top, bottom = borders[-2:]
            x, y = map(int, observed[2:])
            if (
                top < y < bottom
                and lines[top] == lines[bottom]
                and lines[top + 1].startswith("\N{SINGLE RIGHT-POINTING ANGLE QUOTATION MARK}")
                and not any(_PROMPT_RE.match(line) for line in lines[top + 2 :])
                and (not empty or (bottom == top + 2 and x == 2))
            ):
                return
        raise _CursorNotReadyError("cannot confirm active input cursor", ambiguous=False)

    async def _capture(self, pane: str) -> str:
        try:
            result = await self._run(["tmux", "capture-pane", "-p", "-t", pane])
        except (OSError, subprocess.SubprocessError) as exc:
            raise ManagedTurnTransportError("tmux pane capture failed", ambiguous=False) from exc
        return result.stdout.decode("utf-8", errors="replace")

    @staticmethod
    def _input_composer(pane: str) -> tuple[str, tuple[str, ...]] | None:
        """Return the visible first line and every continuation line.

        Codex renders a multi-line unsent draft with only the first line prefixed
        by its single-angle prompt glyph. Treating that first line as the whole
        composer would allow a managed paste to append to, and then submit, a
        user's hidden continuation lines. The horizontal rule terminates the
        composer in normal TUI output;
        a capture without a rule is conservatively treated as composer content.
        """

        lines = pane.splitlines()[-80:]
        for index in range(len(lines) - 1, -1, -1):
            line = lines[index]
            match = _PROMPT_RE.match(line)
            if match:
                continuation: list[str] = []
                for following in lines[index + 1 :]:
                    if _SEPARATOR_RE.fullmatch(following):
                        break
                    if following.strip():
                        continuation.append(following.rstrip())
                return match.group(1).rstrip(), tuple(continuation)
        return None

    @classmethod
    def _input_bar(cls, pane: str) -> str | None:
        composer = cls._input_composer(pane)
        return composer[0] if composer is not None else None

    @classmethod
    def _input_is_empty(cls, pane: str) -> bool:
        composer = cls._input_composer(pane)
        return bool(
            composer is not None
            and composer[0].strip() in _EMPTY_INPUT_PLACEHOLDERS
            and not composer[1]
        )

    @staticmethod
    def _compact_character_count(length: int) -> frozenset[str]:
        """Return only deterministic Codex labels derived from the exact length.

        Codex renders small pastes as an exact integer and large pastes as a
        decimal SI count.  Accepting a generic paste marker would let a short or
        foreign paste authorize Enter for a different managed payload.
        """

        exact = f"{length:,}"
        if length < 1_000:
            return frozenset({str(length), exact})
        compact = f"{length / 1_000:.1f}".rstrip("0").rstrip(".") + "k"
        compact_one_decimal = f"{length / 1_000:.1f}k"
        rounded_up = f"{((length + 99) // 100) / 10:.1f}".rstrip("0").rstrip(".") + "k"
        rounded_up_one_decimal = f"{((length + 99) // 100) / 10:.1f}k"
        return frozenset(
            {
                str(length),
                exact,
                compact,
                compact_one_decimal,
                rounded_up,
                rounded_up_one_decimal,
            }
        )

    @staticmethod
    def _wrapped_paste_visible(after: str, text: str) -> bool:
        """Match every visible row, including explicit breaks and soft wraps.

        A soft wrap can consume one separating space, or split a word (for
        example at a hyphen). Preserve all interior whitespace. Neither a
        clipped view nor a second draft outside the expected string is proof.
        """
        if not _supported_text(text) or text != text.strip(" \n"):
            return False
        lines = after.splitlines()[-80:]
        borders = [i for i, line in enumerate(lines) if _SEPARATOR_RE.fullmatch(line)]
        if len(borders) < 2:
            return False
        top, bottom = borders[-2:]
        # A previous boxed composer can remain in scrollback while a new
        # prompt is still being drawn. Only the last prompt may prove a paste.
        latest = next(
            (i for i in range(len(lines) - 1, -1, -1) if _PROMPT_RE.match(lines[i])),
            None,
        )
        if latest != top + 1:
            return False
        rows = lines[top + 1 : bottom]
        if (
            len(rows) < 2
            or not rows[0].startswith("\N{SINGLE RIGHT-POINTING ANGLE QUOTATION MARK} ")
            or any(row and not row.startswith("  ") for row in rows[1:])
            or lines[top] != lines[bottom]
        ):
            return False
        offset = 0
        for index, row in enumerate(rows):
            part = row[2:]
            hard_break = index > 0 and text.startswith("\n", offset)
            if hard_break:
                offset += 1
                # A blank row must be an actual empty line in the input.
                if not part and not text.startswith("\n", offset):
                    return False
            elif not part or part != part.strip(" "):
                return False
            elif index and text.startswith(" ", offset):
                offset += 1
            if not text.startswith(part, offset):
                return False
            offset += len(part)
        return offset == len(text)

    @classmethod
    def _paste_visible(cls, before: str, after: str, text: str) -> bool:
        composer = cls._input_composer(after)
        if composer is None:
            return False
        after_bar, continuation = composer
        if continuation:
            if "\n" in text and not cls._input_is_empty(before):
                return False
            return cls._wrapped_paste_visible(after, text)
        if "\n" not in text and after_bar == text:
            return True
        marker = _PASTED_RE.fullmatch(after_bar.strip())
        return bool(marker and marker.group("count") in cls._compact_character_count(len(text)))

    def _require_empty_editor(self, before: str) -> None:
        if _MODAL_RE.search("\n".join(before.splitlines()[-20:])):
            raise ManagedTurnTransportError("interactive modal blocks delivery", ambiguous=False)
        if not self._input_is_empty(before):
            raise ManagedTurnTransportError(
                "Codex input bar is absent or contains an unowned draft", ambiguous=False
            )

    async def submit(self, *, session: str, pane: str, input_text: str) -> None:
        """Paste once and press Enter once, never retrying an ambiguous mutation."""

        await self._verify_target(session, pane)
        before = await self._capture(pane)
        self._require_empty_editor(before)

        buffer_name = f"runtime-turn-{uuid.uuid4().hex}"
        loaded = False
        pasted = False
        if (
            not _supported_text(input_text)
            or input_text != input_text.strip()
            or " \n" in input_text
        ):
            raise ManagedTurnTransportError(
                "unsupported control or invisible characters in input padding", ambiguous=False
            )
        try:
            await self._run(
                ["tmux", "load-buffer", "-b", buffer_name, "-"],
                input_bytes=input_text.encode("utf-8"),
            )
            loaded = True
            for attempt in range(3):
                if attempt:
                    await asyncio.sleep(self._settle_seconds)
                    before = await self._capture(pane)
                    self._require_empty_editor(before)
                try:
                    await self._verify_target(session, pane, screen=before, empty=True)
                    break
                except _CursorNotReadyError:
                    if attempt == 2:
                        raise
            await self._run(["tmux", "paste-buffer", "-p", "-b", buffer_name, "-t", pane])
            pasted = True
        except (OSError, subprocess.SubprocessError) as exc:
            raise ManagedTurnTransportError(
                "tmux bracketed paste failed", ambiguous=loaded
            ) from exc
        finally:
            if loaded:
                with contextlib.suppress(OSError, subprocess.SubprocessError):
                    await self._run(["tmux", "delete-buffer", "-b", buffer_name], check=False)

        # Redraws can take several frames. Only repeat read-only observations.
        for _ in range(3):
            await asyncio.sleep(self._settle_seconds)
            try:
                after = await self._capture(pane)
                if _MODAL_RE.search("\n".join(after.splitlines()[-20:])):
                    raise ManagedTurnTransportError("modal appeared after paste", ambiguous=True)
                if not self._input_is_empty(after) and self._paste_visible(
                    before, after, input_text
                ):
                    try:
                        await self._verify_target(session, pane, screen=after)
                    except _CursorNotReadyError:
                        # Re-read both observations. Session or pane mismatch,
                        # a modal, and capture errors must still stop immediately.
                        continue
                    break
            except ManagedTurnTransportError as exc:
                raise ManagedTurnTransportError(str(exc), ambiguous=pasted) from exc
        else:
            raise ManagedTurnTransportError("pasted input is not verifiable", ambiguous=True)
        try:
            await self._run(["tmux", "send-keys", "-t", pane, "Enter"])
        except (OSError, subprocess.SubprocessError) as exc:
            raise ManagedTurnTransportError("Enter delivery is uncertain", ambiguous=True) from exc

    async def stop(self, *, session: str, pane: str) -> None:
        await self._verify_target(session, pane)
        try:
            await self._run(["tmux", "send-keys", "-t", pane, "Escape"])
        except (OSError, subprocess.SubprocessError) as exc:
            raise ManagedTurnTransportError("stop delivery is uncertain", ambiguous=True) from exc
