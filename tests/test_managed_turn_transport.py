import subprocess

import pytest

from ai_agent_runtime.providers.codex.managed_turn import (
    CodexManagedTurnTransport,
    ManagedTurnTransportError,
)


class FakeTmux:
    def __init__(self, captures: list[bytes]) -> None:
        self.captures = captures
        self.commands: list[list[str]] = []
        self.loaded: bytes | None = None

    def __call__(self, command, **kwargs):
        self.commands.append(command)
        if command[1] == "display-message":
            output = b"managed-session\t%7\n"
        elif command[1] == "capture-pane":
            output = self.captures.pop(0)
        elif command[1] == "load-buffer":
            self.loaded = kwargs["input"]
            output = b""
        else:
            output = b""
        return subprocess.CompletedProcess(command, 0, stdout=output, stderr=b"")


@pytest.mark.asyncio
async def test_transport_verifies_target_and_paste_before_single_enter() -> None:
    tmux = FakeTmux([b"history\n\xe2\x80\xba \n", b"history\n\xe2\x80\xba hello world\n"])
    transport = CodexManagedTurnTransport(runner=tmux, settle_seconds=0)
    await transport.submit(session="managed-session", pane="%7", input_text="hello world")
    assert tmux.loaded == b"hello world"
    assert [command[1] for command in tmux.commands].count("paste-buffer") == 1
    assert [command[1] for command in tmux.commands].count("send-keys") == 1
    assert tmux.commands[-1][-1] == "Enter"


@pytest.mark.asyncio
async def test_transport_preserves_unicode_multiline_and_long_paste_exactly() -> None:
    text = "Первая строка  с двумя пробелами\nВторая строка 🧭\n" + (  # noqa: RUF001
        "д" * 12_000
    )
    tmux = FakeTmux(
        [
            b"history\n\xe2\x80\xba \n",
            b"history\n\xe2\x80\xba [Pasted Content #1 12.1k chars]\n",
        ]
    )
    transport = CodexManagedTurnTransport(runner=tmux, settle_seconds=0)
    await transport.submit(session="managed-session", pane="%7", input_text=text)
    assert tmux.loaded == text.encode("utf-8")
    assert [command[1] for command in tmux.commands].count("paste-buffer") == 1
    assert [command[1] for command in tmux.commands].count("send-keys") == 1


@pytest.mark.asyncio
async def test_transport_never_pastes_or_enters_when_modal_is_visible() -> None:
    tmux = FakeTmux([b"dialog\nEsc to cancel\n"])
    transport = CodexManagedTurnTransport(runner=tmux, settle_seconds=0)
    with pytest.raises(ManagedTurnTransportError) as failure:
        await transport.submit(session="managed-session", pane="%7", input_text="do not send")
    assert failure.value.ambiguous is False
    assert "load-buffer" not in [command[1] for command in tmux.commands]
    assert "send-keys" not in [command[1] for command in tmux.commands]


@pytest.mark.asyncio
async def test_transport_stop_targets_exact_verified_pane_once() -> None:
    tmux = FakeTmux([])
    transport = CodexManagedTurnTransport(runner=tmux, settle_seconds=0)
    await transport.stop(session="managed-session", pane="%7")
    assert tmux.commands[-1] == ["tmux", "send-keys", "-t", "%7", "Escape"]
