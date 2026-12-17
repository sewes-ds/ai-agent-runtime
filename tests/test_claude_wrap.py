"""Preserve repeated spaces even when the editor hides them on a line break."""

import subprocess

import pytest
from test_managed_turn_transport import FakeTmux

from ai_agent_runtime.providers.claude_code import ClaudeChannelTransport
from ai_agent_runtime.providers.tmux import ManagedTurnTransportError

TEXT = "проверка " * 7 + "слово  дальше"


def box(text: str, width: int = 60) -> bytes:
    rule = "─" * width
    return f"{rule}\n\u276f\u00a0{text}\n{rule}\n".encode()


class Window(FakeTmux):
    def __init__(self, *, visible: str = TEXT, private: bool = True, local: bool = False):
        self.width = len(TEXT) + 12
        self.private = private
        self.local = local
        self.resizes: list[str] = []
        super().__init__(
            [box(""), box("", self.width), box("", self.width), box(visible, self.width)]
        )

    def __call__(self, command, **kwargs):
        if command[1] == "display-message" and "window_panes" in command[-1]:
            data = f"managed-session\t%7\t60\t1\t{int(not self.private)}\t0\t0\t0\n"
            return subprocess.CompletedProcess(command, 0, stdout=data.encode())
        if command[1] == "show-options":
            return subprocess.CompletedProcess(command, 0, stdout=b"manual" if self.local else b"")
        if command[1] == "resize-window":
            self.resizes.append(command[5])
        return super().__call__(command, **kwargs)


async def send(window: Window) -> None:
    await ClaudeChannelTransport(runner=window, settle_seconds=0).submit(
        session="managed-session", pane="%7", input_text=TEXT
    )


async def test_reflow_preserves_bytes_and_restores_inherited_size() -> None:
    window = Window()
    await send(window)
    assert window.resizes == [str(window.width), "60"]
    assert window.commands[-1][-5:] == ["set-window-option", "-u", "-t", "%7", "window-size"]
    assert window.loaded == TEXT.encode()
    assert [cmd[1] for cmd in window.commands].count("paste-buffer") == 1
    assert [cmd[-1] for cmd in window.commands].count("Enter") == 1


@pytest.mark.parametrize("private,local", [(False, False), (True, True)])
async def test_never_resize_shared_or_explicitly_sized_window(private: bool, local: bool) -> None:
    window = Window(private=private, local=local)
    window.captures = [box(""), box(TEXT.replace("  ", "\n  "))]
    with pytest.raises(ManagedTurnTransportError, match="not verifiable"):
        await send(window)
    assert not window.resizes
    assert not any(cmd[-1] == "Enter" for cmd in window.commands)


@pytest.mark.parametrize("shown", [TEXT.replace("  ", " "), TEXT + "!", TEXT[:-1]])
async def test_reflow_rejects_different_drafts(shown: str) -> None:
    window = Window(visible=shown)
    with pytest.raises(ManagedTurnTransportError, match="not verifiable"):
        await send(window)
    assert window.resizes == [str(window.width), "60"]
    assert not any(cmd[-1] == "Enter" for cmd in window.commands)


async def test_reflow_does_not_append_to_existing_draft() -> None:
    window = Window()
    window.captures[1] = box("draft")
    with pytest.raises(ManagedTurnTransportError, match="unowned draft"):
        await send(window)
    assert window.resizes == [str(window.width), "60"]
    assert window.loaded is None


@pytest.mark.parametrize("provider", ["codex", "claude"])
@pytest.mark.parametrize("altered", [True, False])
async def test_long_cyrillic_draft_in_both_editors(provider: str, altered: bool) -> None:
    from ai_agent_runtime.providers.codex.managed_turn import CodexManagedTurnTransport

    transport = CodexManagedTurnTransport if provider == "codex" else ClaudeChannelTransport
    prefix = "\u203a " if provider == "codex" else "\u276f\u00a0"
    text = "ж" * 391 + "  " + "д" * 265 + "  " + "щ" * 95
    assert len(text) == 755 and len(text.encode()) > 1024
    shown = text.replace("  ", " ", 1) if altered else text
    width = len(text) + 12

    def editor(contents: str, columns: int) -> bytes:
        rule = "─" * columns
        return f"{rule}\n{prefix}{contents}\n{rule}\n".encode()

    window = Window()
    window.captures = [
        editor("", 60),
        editor("", 60),  # stale screen while the child handles SIGWINCH
        editor("", width),
        editor("", width),
        editor(shown, width),
    ]
    send_once = transport(runner=window, settle_seconds=0).submit(
        session="managed-session", pane="%7", input_text=text
    )
    if altered:
        with pytest.raises(ManagedTurnTransportError, match="not verifiable"):
            await send_once
    else:
        await send_once
    assert window.resizes == [str(width), "60"]
    assert window.loaded == text.encode()
    assert [cmd[1] for cmd in window.commands].count("paste-buffer") == 1
    assert [cmd[-1] for cmd in window.commands].count("Enter") == int(not altered)


async def test_unconfirmed_reflow_never_mutates_editor() -> None:
    window = Window()
    window.captures = [box("")]
    with pytest.raises(ManagedTurnTransportError, match="reflow not visible") as error:
        await send(window)
    assert not error.value.ambiguous
    assert window.loaded is None
    assert window.resizes == [str(window.width), "60"]
