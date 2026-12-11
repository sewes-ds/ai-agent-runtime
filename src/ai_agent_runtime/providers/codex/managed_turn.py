"""Fail-closed Codex TUI transport for Runtime-owned managed turns."""

from __future__ import annotations

import asyncio
import contextlib
import re
import subprocess
import uuid
from collections.abc import Callable, Sequence
from typing import Protocol

_TMUX_TIMEOUT_SECONDS = 5.0
_BRACKETED_PASTE_END = "\x1b[201~"
_MODAL_RE = re.compile(
    r"(?:Esc to (?:cancel|clear|exit|dismiss|close)|Enter to confirm)",
    re.IGNORECASE,
)
_PROMPT_RE = re.compile("^\\s*\N{SINGLE RIGHT-POINTING ANGLE QUOTATION MARK}\\s?(.*)$")
_PASTED_RE = re.compile(r"\[Pasted (?:Content|text)(?: #?\d+)?[^]]*\]", re.IGNORECASE)


class ManagedTurnTransportError(RuntimeError):
    """A delivery failure with an explicit mutation/ambiguity boundary."""

    def __init__(self, detail: str, *, ambiguous: bool) -> None:
        super().__init__(detail)
        self.ambiguous = ambiguous


class ManagedTurnTransport(Protocol):
    async def submit(self, *, session: str, pane: str, input_text: str) -> None: ...

    async def stop(self, *, session: str, pane: str) -> None: ...


class CodexManagedTurnTransport:
    def __init__(
        self,
        *,
        runner: Callable[..., subprocess.CompletedProcess[bytes]] = subprocess.run,
        settle_seconds: float = 0.2,
    ) -> None:
        self._runner = runner
        self._settle_seconds = settle_seconds

    async def _run(
        self,
        command: Sequence[str],
        *,
        input_bytes: bytes | None = None,
        check: bool = True,
    ) -> subprocess.CompletedProcess[bytes]:
        return await asyncio.to_thread(
            self._runner,
            list(command),
            input=input_bytes,
            capture_output=True,
            check=check,
            timeout=_TMUX_TIMEOUT_SECONDS,
        )

    async def _verify_target(self, session: str, pane: str) -> None:
        try:
            result = await self._run(
                ["tmux", "display-message", "-p", "-t", pane, "#{session_name}\t#{pane_id}"]
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise ManagedTurnTransportError("tmux target is unavailable", ambiguous=False) from exc
        observed = result.stdout.decode("utf-8", errors="replace").strip().split("\t")
        if observed != [session, pane]:
            raise ManagedTurnTransportError("tmux target identity mismatch", ambiguous=False)

    async def _capture(self, pane: str) -> str:
        try:
            result = await self._run(["tmux", "capture-pane", "-p", "-S", "-80", "-t", pane])
        except (OSError, subprocess.SubprocessError) as exc:
            raise ManagedTurnTransportError("tmux pane capture failed", ambiguous=False) from exc
        return result.stdout.decode("utf-8", errors="replace")

    @staticmethod
    def _input_bar(pane: str) -> str | None:
        for line in reversed(pane.splitlines()[-80:]):
            match = _PROMPT_RE.match(line)
            if match:
                return match.group(1).strip()
        return None

    @classmethod
    def _paste_visible(cls, before: str, after: str, text: str) -> bool:
        before_bar = cls._input_bar(before) or ""
        after_bar = cls._input_bar(after)
        if after_bar is None:
            return False
        head = " ".join(text.split())[:48]
        normalized_after = " ".join(after_bar.split())
        normalized_before = " ".join(before_bar.split())
        if head and head in normalized_after and head not in normalized_before:
            return True
        return len(_PASTED_RE.findall(after_bar)) > len(_PASTED_RE.findall(before_bar))

    async def submit(self, *, session: str, pane: str, input_text: str) -> None:
        """Paste once and press Enter once, never retrying an ambiguous mutation."""

        await self._verify_target(session, pane)
        before = await self._capture(pane)
        if _MODAL_RE.search("\n".join(before.splitlines()[-20:])):
            raise ManagedTurnTransportError("interactive modal blocks delivery", ambiguous=False)
        if self._input_bar(before) is None:
            raise ManagedTurnTransportError("Codex input bar is not visible", ambiguous=False)

        buffer_name = f"runtime-turn-{uuid.uuid4().hex}"
        loaded = False
        pasted = False
        sanitized = input_text.replace(_BRACKETED_PASTE_END, "")
        try:
            await self._run(
                ["tmux", "load-buffer", "-b", buffer_name, "-"],
                input_bytes=sanitized.encode("utf-8"),
            )
            loaded = True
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

        await asyncio.sleep(self._settle_seconds)
        try:
            after = await self._capture(pane)
        except ManagedTurnTransportError as exc:
            raise ManagedTurnTransportError(str(exc), ambiguous=pasted) from exc
        if _MODAL_RE.search("\n".join(after.splitlines()[-20:])):
            raise ManagedTurnTransportError("modal appeared after paste", ambiguous=True)
        if not self._paste_visible(before, after, sanitized):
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
