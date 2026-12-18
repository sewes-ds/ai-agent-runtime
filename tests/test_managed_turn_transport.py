import subprocess
from pathlib import Path

import pytest

from ai_agent_runtime.providers.codex.managed_turn import (
    CodexManagedTurnTransport,
    ManagedTurnTransportError,
)

PROMPT = "\N{SINGLE RIGHT-POINTING ANGLE QUOTATION MARK}"


def editor(content: str = "") -> bytes:
    rule = "─" * 60
    return f"{rule}\n{PROMPT} {content}\n{rule}\n".encode()


class FakeTmux:
    def __init__(self, captures: list[bytes]) -> None:
        self.captures = captures
        self.commands: list[list[str]] = []
        self.kwargs: list[dict[str, object]] = []
        self.loaded: bytes | None = None

    def __call__(self, command, **kwargs):
        self.commands.append(command)
        self.kwargs.append(kwargs)
        if command[1] == "display-message":
            output = b"managed-session\t%7\t2\t1\n"
        elif command[1] == "capture-pane":
            output = self.captures.pop(0) if len(self.captures) > 1 else self.captures[0]
        elif command[1] == "load-buffer":
            self.loaded = kwargs["input"]
            output = b""
        else:
            output = b""
        return subprocess.CompletedProcess(command, 0, stdout=output, stderr=b"")


@pytest.mark.asyncio
async def test_transport_verifies_target_and_paste_before_single_enter() -> None:
    tmux = FakeTmux([editor(), editor("hello world")])
    transport = CodexManagedTurnTransport(runner=tmux, settle_seconds=0)
    await transport.submit(session="managed-session", pane="%7", input_text="hello world")
    assert tmux.loaded == b"hello world"
    assert [command[1] for command in tmux.commands].count("paste-buffer") == 1
    assert [command[1] for command in tmux.commands].count("send-keys") == 1
    assert tmux.commands[-1][-1] == "Enter"


@pytest.mark.asyncio
async def test_transport_selects_the_qualified_runtime_tmux_directory() -> None:
    tmux = FakeTmux([editor(), editor("exact")])
    tmux_tmpdir = Path("/run/user/1000/ai-agent-runtime/ta_prod_01/tmux")
    transport = CodexManagedTurnTransport(tmux_tmpdir=tmux_tmpdir, runner=tmux, settle_seconds=0)

    await transport.submit(session="managed-session", pane="%7", input_text="exact")

    assert tmux.kwargs
    assert all(call["env"]["TMUX_TMPDIR"] == str(tmux_tmpdir) for call in tmux.kwargs)


@pytest.mark.asyncio
async def test_transport_preserves_unicode_multiline_and_long_paste_exactly() -> None:
    text = "Первая строка  с двумя пробелами\nВторая строка 🧭\n" + (  # noqa: RUF001
        "д" * 12_000
    )
    tmux = FakeTmux(
        [
            editor(),
            editor("[Pasted Content #1 12.1k chars]"),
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
async def test_transport_never_modifies_a_nonempty_unowned_draft() -> None:
    tmux = FakeTmux([f"history\n{PROMPT} MY UNSENT DRAFT\n".encode()])
    transport = CodexManagedTurnTransport(runner=tmux, settle_seconds=0)
    with pytest.raises(ManagedTurnTransportError) as failure:
        await transport.submit(session="managed-session", pane="%7", input_text="managed")
    assert failure.value.ambiguous is False
    assert "paste-buffer" not in [command[1] for command in tmux.commands]
    assert "send-keys" not in [command[1] for command in tmux.commands]


@pytest.mark.asyncio
async def test_transport_never_modifies_hidden_multiline_draft_continuations() -> None:
    tmux = FakeTmux([f"history\n{PROMPT} \n  UNSENT SECOND LINE\n".encode()])
    transport = CodexManagedTurnTransport(runner=tmux, settle_seconds=0)
    with pytest.raises(ManagedTurnTransportError) as failure:
        await transport.submit(session="managed-session", pane="%7", input_text="managed")
    assert failure.value.ambiguous is False
    assert "paste-buffer" not in [command[1] for command in tmux.commands]
    assert "send-keys" not in [command[1] for command in tmux.commands]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("text", "after"),
    [
        (
            "a" * 48 + " expected suffix",
            PROMPT + " " + "a" * 48 + " changed suffix\n",
        ),
        ("a" * 1_200, PROMPT + " [Pasted Content 1 chars]\n"),
    ],
)
async def test_transport_requires_complete_supported_paste_presentation(
    text: str, after: str
) -> None:
    tmux = FakeTmux([editor(), editor(after[2:].rstrip())])
    transport = CodexManagedTurnTransport(runner=tmux, settle_seconds=0)
    with pytest.raises(ManagedTurnTransportError) as failure:
        await transport.submit(session="managed-session", pane="%7", input_text=text)
    assert failure.value.ambiguous is True
    assert not any(command[1] == "send-keys" for command in tmux.commands)


@pytest.mark.asyncio
async def test_transport_stop_targets_exact_verified_pane_once() -> None:
    tmux = FakeTmux([])
    transport = CodexManagedTurnTransport(runner=tmux, settle_seconds=0)
    await transport.stop(session="managed-session", pane="%7")
    assert tmux.commands[-1] == ["tmux", "send-keys", "-t", "%7", "Escape"]


@pytest.mark.asyncio
async def test_exact_wrapped_single_line_paste_enters_once() -> None:
    rule = "─" * 40
    text = 'message {"id": "test-key", "body": "ответ  здесь"}'
    screen = (
        f'{rule}\n{PROMPT} message {{"id": "test-\n  key", "body":\n  "ответ  здесь"}}\n{rule}\n'
    )
    tmux = FakeTmux([editor(), screen.encode()])
    await CodexManagedTurnTransport(runner=tmux, settle_seconds=0).submit(
        session="managed-session", pane="%7", input_text=text
    )
    assert tmux.loaded == text.encode()
    assert [command[1] for command in tmux.commands].count("send-keys") == 1


@pytest.mark.parametrize(
    ("text", "rows"),
    [
        ("hello world", "hello\n  changed"),
        ("hello", "hello\n  appended"),
        ("hello world", "hello\n  world\n  more"),
        ("hello world", "hello\nworld"),
        ("hello world", "hello\n\n  world"),
        ("hello world", "hello\n  wor"),
        ("hello world", "hello\n  WOrld"),
        ("hello", "[Pasted Content 5 chars]\n  extra"),
    ],
)
def test_wrapped_paste_fails_closed(text: str, rows: str) -> None:
    rule = "─" * 40
    after = f"{rule}\n{PROMPT} {rows}\n{rule}\n"
    assert not CodexManagedTurnTransport._paste_visible(editor().decode(), after, text)


@pytest.mark.parametrize("text", ["hello  world", "hello\nworld"])
def test_wrapped_paste_requires_evidence_of_empty_editor(text: str) -> None:
    after = editor("hello\n  world").decode()
    assert not CodexManagedTurnTransport._paste_visible("", after, text)
    assert not CodexManagedTurnTransport._paste_visible(editor("draft").decode(), after, text)


@pytest.mark.asyncio
async def test_stale_box_above_active_wrapped_draft_never_authorizes_enter() -> None:
    rule = "─" * 40
    history = f"{rule}\n{PROMPT} expected\n  request\n{rule}\n"
    active = f"{PROMPT} another\n  draft\n"
    tmux = FakeTmux([editor(), (history + active).encode()])
    with pytest.raises(ManagedTurnTransportError) as failure:
        await CodexManagedTurnTransport(runner=tmux, settle_seconds=0).submit(
            session="managed-session", pane="%7", input_text="expected request"
        )
    assert failure.value.ambiguous
    assert not any(command[1] == "send-keys" for command in tmux.commands)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("text", "rows"),
    [
        (
            "[Photo with caption]: вопрос\nFile: [/tmp/image.jpg]",
            "[Photo with caption]: вопрос\n  File: [/tmp/image.jpg]",
        ),
        (
            "caption with wrap\nFile: [/tmp/long-name.jpg]",
            "caption with\n  wrap\n  File: [/tmp/long-\n  name.jpg]",
        ),
        ("two\u00a0words 👩\u200d💻\nfile", "two\u00a0words 👩\u200d💻\n  file"),
        (f"first\n{PROMPT} second", f"first\n  {PROMPT} second"),
        ("first\n" + "-" * 25, "first\n  " + "-" * 25),
        ("first\n\n  next", "first\n\n    next"),
    ],
)
async def test_exact_multiline_paste_enters_once(text: str, rows: str) -> None:
    rule = "─" * 60
    after = f"{rule}\n{PROMPT} {rows}\n{rule}\n"
    tmux = FakeTmux([editor(), after.encode()])
    await CodexManagedTurnTransport(runner=tmux, settle_seconds=0).submit(
        session="managed-session", pane="%7", input_text=text
    )
    assert tmux.loaded == text.encode()
    assert [cmd[-1] for cmd in tmux.commands if cmd[1] == "send-keys"] == ["Enter"]


@pytest.mark.parametrize(
    "rows",
    [
        "caption file",
        "caption\n  fil",
        "caption\n  file\n  extra",
        "caption\n\n  file",
        "caption\n  wrong",
        "caption\nfile",
    ],
)
def test_multiline_mismatch_is_not_proof(rows: str) -> None:
    rule = "─" * 60
    after = f"{rule}\n{PROMPT} {rows}\n{rule}\n"
    assert not CodexManagedTurnTransport._paste_visible(f"{PROMPT} \n", after, "caption\nfile")


@pytest.mark.asyncio
@pytest.mark.parametrize("text", ["bad\rtext", "foreign\x1b[201~text", "bad\x00text"])
async def test_controls_rejected_before_paste(text: str) -> None:
    tmux = FakeTmux([editor()])
    with pytest.raises(ManagedTurnTransportError) as error:
        await CodexManagedTurnTransport(runner=tmux, settle_seconds=0).submit(
            session="managed-session", pane="%7", input_text=text
        )
    assert not error.value.ambiguous
    assert not {"load-buffer", "paste-buffer", "send-keys"} & {c[1] for c in tmux.commands}


@pytest.mark.asyncio
async def test_slow_redraw_rereads_only_without_second_paste() -> None:
    blank = editor()
    tmux = FakeTmux([blank, blank, editor("he"), editor("hello")])
    await CodexManagedTurnTransport(runner=tmux, settle_seconds=0).submit(
        session="managed-session", pane="%7", input_text="hello"
    )
    actions = [c[1] for c in tmux.commands]
    assert actions.count("capture-pane") == 5
    assert actions.count("paste-buffer") == actions.count("send-keys") == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("change_at", [2, 3])
async def test_changed_pane_before_paste_or_enter(change_at: int) -> None:
    tmux = FakeTmux([editor(), editor("hello")])

    def change_target(command, **kwargs):
        result = tmux(command, **kwargs)
        if (
            command[1] == "display-message"
            and sum(c[1] == "display-message" for c in tmux.commands) == change_at
        ):
            result.stdout = b"other-session\t%7\n"
        return result

    with pytest.raises(ManagedTurnTransportError) as error:
        await CodexManagedTurnTransport(runner=change_target, settle_seconds=0).submit(
            session="managed-session", pane="%7", input_text="hello"
        )
    assert error.value.ambiguous == (change_at == 3)
    assert sum(c[1] == "paste-buffer" for c in tmux.commands) == change_at - 2
    assert not any(c[1] == "send-keys" for c in tmux.commands)


@pytest.mark.asyncio
@pytest.mark.parametrize("text", ["hello\n", " hello", "hello  \nline", "a\tb", " /clear "])
async def test_unprepared_text_never_mutates_draft(text: str) -> None:
    tmux = FakeTmux([editor()])
    with pytest.raises(ManagedTurnTransportError) as error:
        await CodexManagedTurnTransport(runner=tmux, settle_seconds=0).submit(
            session="managed-session", pane="%7", input_text=text
        )
    assert not error.value.ambiguous
    assert not {"load-buffer", "paste-buffer", "send-keys"} & {c[1] for c in tmux.commands}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "draft", ["\n", f"foreign\n  {PROMPT} ", f"hi\n  {PROMPT} Ask Codex to do anything"]
)
async def test_nested_or_blank_continuation_does_not_authorize_paste(draft: str) -> None:
    tmux = FakeTmux([editor(draft)])
    with pytest.raises(ManagedTurnTransportError) as error:
        await CodexManagedTurnTransport(runner=tmux, settle_seconds=0).submit(
            session="managed-session", pane="%7", input_text="hello"
        )
    assert not error.value.ambiguous
    assert not {"paste-buffer", "send-keys"} & {c[1] for c in tmux.commands}


@pytest.mark.asyncio
async def test_stale_box_below_actual_cursor_never_authorizes_enter() -> None:
    tmux = FakeTmux([editor(), editor("foreign") + editor("hello")])
    with pytest.raises(ManagedTurnTransportError) as error:
        await CodexManagedTurnTransport(runner=tmux, settle_seconds=0).submit(
            session="managed-session", pane="%7", input_text="hello"
        )
    assert error.value.ambiguous
    assert "send-keys" not in [c[1] for c in tmux.commands]


@pytest.mark.asyncio
async def test_redraw_between_cursor_and_screen_requires_fresh_box() -> None:
    tmux = FakeTmux([editor(), editor("old") + editor("hello"), editor("hello")])
    await CodexManagedTurnTransport(runner=tmux, settle_seconds=0).submit(
        session="managed-session", pane="%7", input_text="hello"
    )
    actions = [c[1] for c in tmux.commands]
    assert actions.count("capture-pane") == 4
    assert actions.count("paste-buffer") == actions.count("send-keys") == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("fresh", ["", "other draft"])
async def test_pre_paste_redraw_must_recheck_empty_editor(fresh: str) -> None:
    tmux = FakeTmux([editor("old") + editor(), editor(fresh), editor("hello")])
    transport = CodexManagedTurnTransport(runner=tmux, settle_seconds=0)
    if fresh:
        with pytest.raises(ManagedTurnTransportError) as error:
            await transport.submit(session="managed-session", pane="%7", input_text="hello")
        assert not error.value.ambiguous
    else:
        await transport.submit(session="managed-session", pane="%7", input_text="hello")
    actions = [c[1] for c in tmux.commands]
    assert actions.count("load-buffer") == actions.count("delete-buffer") == 1
    assert actions.count("paste-buffer") == actions.count("send-keys") == int(not fresh)


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", ["codex", "claude"])
@pytest.mark.parametrize("frames", [3, 5, 50])
async def test_delayed_paste_is_bounded_and_never_replayed(provider: str, frames: int) -> None:
    from ai_agent_runtime.providers.claude_code import ClaudeChannelTransport

    def box(text: str = "") -> bytes:
        if provider == "codex":
            return editor(text)
        rule = "─" * 60
        return f"{rule}\n\u276f\u00a0{text}\n{rule}\n".encode()

    tmux = FakeTmux([box()] * (frames + 1) + [box("hello")])
    cls = CodexManagedTurnTransport if provider == "codex" else ClaudeChannelTransport
    transport = cls(runner=tmux, settle_seconds=0)
    if frames < 50:
        await transport.submit(session="managed-session", pane="%7", input_text="hello")
    else:
        with pytest.raises(ManagedTurnTransportError) as err:
            await transport.submit(session="managed-session", pane="%7", input_text="hello")
        assert err.value.ambiguous
    actions = [c[1] for c in tmux.commands]
    assert actions.count("paste-buffer") == 1
    assert actions.count("send-keys") == int(frames < 50)
    assert actions.count("capture-pane") <= 12


@pytest.mark.asyncio
async def test_transient_match_followed_by_foreign_draft_never_enters() -> None:
    tmux = FakeTmux([editor(), editor("hello"), editor("different")])
    with pytest.raises(ManagedTurnTransportError) as failure:
        await CodexManagedTurnTransport(runner=tmux, settle_seconds=0).submit(
            session="managed-session", pane="%7", input_text="hello"
        )
    assert failure.value.ambiguous
    actions = [c[1] for c in tmux.commands]
    assert actions.count("paste-buffer") == 1
    assert "send-keys" not in actions
