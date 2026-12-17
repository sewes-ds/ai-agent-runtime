"""Fail-closed tmux TUI transport for Runtime-owned managed turns."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import re
import subprocess
import unicodedata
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


class TmuxTurnTransport:
    """Single-writer bracketed paste with provider-specific editor evidence."""

    empty_placeholders = frozenset({""})
    prompt_re = _PROMPT_RE
    prompt_spaces: tuple[str, ...] = (" ",)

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
                and self.prompt_re.match(lines[top + 1])
                and not any(self.prompt_re.match(line) for line in lines[top + 2 :])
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

    @classmethod
    def _input_composer(cls, pane: str) -> tuple[str, tuple[str, ...]] | None:
        """Return the visible first line and every continuation line.

        The CLI renders a multi-line unsent draft with only the first line prefixed
        by its single-angle prompt glyph. Treating that first line as the whole
        composer would allow a managed paste to append to, and then submit, a
        user's hidden continuation lines. The horizontal rule terminates the
        composer in normal TUI output;
        a capture without a rule is conservatively treated as composer content.
        """

        lines = pane.splitlines()[-80:]
        for index in range(len(lines) - 1, -1, -1):
            line = lines[index]
            match = cls.prompt_re.match(line)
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
            and composer[0].strip() in cls.empty_placeholders
            and not composer[1]
        )

    @classmethod
    def _wrapped_paste_visible(cls, after: str, text: str) -> bool:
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
            (i for i in range(len(lines) - 1, -1, -1) if cls.prompt_re.match(lines[i])),
            None,
        )
        if latest != top + 1:
            return False
        rows = lines[top + 1 : bottom]
        if (
            len(rows) < 2
            or rows[0][1:2] not in cls.prompt_spaces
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
        raise NotImplementedError

    def _require_empty_editor(self, before: str) -> None:
        if _MODAL_RE.search("\n".join(before.splitlines()[-20:])):
            raise ManagedTurnTransportError("interactive modal blocks delivery", ambiguous=False)
        if not self._input_is_empty(before):
            raise ManagedTurnTransportError(
                "TUI input bar is absent or contains an unowned draft", ambiguous=False
            )

    async def _wrap_width(self, session: str, pane: str, width: int) -> int | None:
        # Editors can hide a run of spaces at a soft wrap. Do not treat arbitrary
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
        """Keep a space run visible without weakening exact draft checks."""
        # Terminal cells, not bytes: a 755-column Cyrillic message can exceed
        # 1 KiB in UTF-8 without reaching the provider's paste-chip threshold.
        # Leave room for the prompt and margins. Count combining sequences
        # conservatively; the actual text still has to match on screen.
        width = 0
        if "  " in input_text:
            for line in input_text.split("\n"):
                if "  " not in line:
                    continue
                columns = sum(2 if unicodedata.east_asian_width(c) in "WF" else 1 for c in line)
                width = max(width, columns + 12)
        old_width = None
        if 0 < width <= 1024 and _supported_text(input_text):
            try:
                old_width = await self._wrap_width(session, pane, width)
            except (OSError, subprocess.SubprocessError) as exc:
                raise ManagedTurnTransportError(
                    "tmux window sizing unavailable", ambiguous=False
                ) from exc
        if old_width is None:
            await self._submit_once(session=session, pane=pane, input_text=input_text)
            return

        before = await self._capture(pane)
        self._require_empty_editor(before)
        await self._verify_target(session, pane, screen=before, empty=True)
        try:
            try:
                await self._run(["tmux", "resize-window", "-t", pane, "-x", str(width)])
            except (OSError, subprocess.SubprocessError) as exc:
                raise ManagedTurnTransportError(
                    "tmux window reflow failed", ambiguous=False
                ) from exc
            # A resize request can return before the editor has redrawn.
            # Do not paste into a stale box or a draft that appeared meanwhile.
            for _ in range(5):
                await asyncio.sleep(self._settle_seconds)
                screen = await self._capture(pane)
                self._require_empty_editor(screen)
                rules = [line for line in screen.splitlines() if _SEPARATOR_RE.fullmatch(line)]
                if len(rules) >= 2 and len(rules[-1].rstrip()) == width:
                    await self._verify_target(session, pane, screen=screen, empty=True)
                    break
            else:
                raise ManagedTurnTransportError("tmux reflow not visible", ambiguous=False)
            # Original checks still apply after redraw, including target identity,
            # empty editor and two matching captures before the sole Enter.
            await self._submit_once(session=session, pane=pane, input_text=input_text)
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
                logging.getLogger(__name__).warning("tmux window size restoration failed")

    async def _submit_once(self, *, session: str, pane: str, input_text: str) -> None:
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

        try:
            async with asyncio.timeout(2.5):
                await self._confirm_paste(session, pane, before, input_text)
        except TimeoutError as exc:
            raise ManagedTurnTransportError(
                "paste observation timed out before Enter", ambiguous=True
            ) from exc
        except ManagedTurnTransportError as exc:
            raise ManagedTurnTransportError(str(exc), ambiguous=pasted) from exc
        try:
            await self._run(["tmux", "send-keys", "-t", pane, "Enter"])
        except (OSError, subprocess.SubprocessError) as exc:
            raise ManagedTurnTransportError("Enter delivery is uncertain", ambiguous=True) from exc

    async def _confirm_paste(
        self, session: str, pane: str, before: str, input_text: str
    ) -> None:
        # A single redraw can briefly show an old box. Only repeat read-only
        # observations. A changed target or modal ends verification immediately.
        matched = False
        for _ in range(10):
            await asyncio.sleep(self._settle_seconds)
            after = await self._capture(pane)
            if _MODAL_RE.search("\n".join(after.splitlines()[-20:])):
                raise ManagedTurnTransportError("modal appeared after paste", ambiguous=True)
            if self._input_is_empty(after) or not self._paste_visible(before, after, input_text):
                matched = False
                await self._verify_target(session, pane)
                continue
            try:
                await self._verify_target(session, pane, screen=after)
            except _CursorNotReadyError:
                matched = False
                continue
            if matched:
                return
            matched = True
        raise ManagedTurnTransportError(
            "pasted input is not verifiable before Enter", ambiguous=True
        )

    async def stop(self, *, session: str, pane: str) -> None:
        await self._verify_target(session, pane)
        try:
            await self._run(["tmux", "send-keys", "-t", pane, "Escape"])
        except (OSError, subprocess.SubprocessError) as exc:
            raise ManagedTurnTransportError("stop delivery is uncertain", ambiguous=True) from exc
