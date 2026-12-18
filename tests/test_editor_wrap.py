"""A soft wrap can hide spaces without changing the bracketed paste."""

import pytest
from test_managed_turn_transport import FakeTmux

from ai_agent_runtime.providers.claude_code import ClaudeChannelTransport
from ai_agent_runtime.providers.codex.managed_turn import CodexManagedTurnTransport
from ai_agent_runtime.providers.tmux import ManagedTurnTransportError, TmuxTurnTransport

pytestmark = pytest.mark.parametrize(
    ("transport", "prefix"),
    [(CodexManagedTurnTransport, "\u203a "), (ClaudeChannelTransport, "\u276f\u00a0")],
)


def editor(prefix: str, contents: str = "") -> bytes:
    rule = "─" * 200
    return f"{rule}\n{prefix}{contents}\n{rule}\n".encode()


# Synthetic rows preserve the positions of both space runs in a 755-character
# Cyrillic message. Only the first run disappears at the second soft wrap.
ROWS = ("ж" * 193, "д" * 197, "ш" * 194, "ж" * 70 + "  " + "д" * 95)
SHOWN = "\n  ".join(ROWS)
TEXT = ROWS[0] + " " + ROWS[1] + "  " + ROWS[2] + " " + ROWS[3]


@pytest.mark.parametrize(
    ("text", "shown"),
    [
        (TEXT, SHOWN),
        (TEXT, TEXT),
        (TEXT.replace("  ", "     ", 1), SHOWN),
        (TEXT + "\n\n  end", SHOWN + "\n\n    end"),
        (
            "я" * 192 + "  " + "слово " * 53 + "готово!",
            "я" * 192 + "\n  " + "слово " * 32 + "слово\n  " + "слово " * 20 + "готово!",
        ),
    ],
)
async def test_wrap_preserves_original_bytes_without_resizing(
    transport: type[TmuxTurnTransport], prefix: str, text: str, shown: str
) -> None:
    window = FakeTmux([editor(prefix), editor(prefix, shown)])
    await transport(runner=window, settle_seconds=0).submit(
        session="managed-session", pane="%7", input_text=text
    )
    assert window.loaded == text.encode()
    actions = [cmd[1] for cmd in window.commands]
    assert actions.count("paste-buffer") == 1
    assert actions.count("capture-pane") == 3
    assert not {"resize-window", "set-window-option", "resize-pane"}.intersection(actions)
    assert [cmd[-1] for cmd in window.commands if cmd[1] == "send-keys"] == ["Enter"]


@pytest.mark.parametrize(
    "shown",
    [
        SHOWN.replace("ж  д", "ж д"),
        SHOWN.replace("ш", "щ", 1),
        SHOWN[:-1],
        SHOWN + "!",
        SHOWN + "\n  extra",
        SHOWN.replace("\n  ", "\n", 1),
        SHOWN.replace("\n  ", "\n\n  ", 1),
        SHOWN.replace("\n  ", "\u00a0\n  ", 1),
        TEXT.replace("  ", " ", 1),
    ],
)
async def test_changed_or_clipped_draft_never_enters(
    transport: type[TmuxTurnTransport], prefix: str, shown: str
) -> None:
    # Even a single correct observation followed by a mismatch is insufficient.
    window = FakeTmux([editor(prefix), editor(prefix, SHOWN), editor(prefix, shown)])
    with pytest.raises(ManagedTurnTransportError, match="not verifiable") as failure:
        await transport(runner=window, settle_seconds=0).submit(
            session="managed-session", pane="%7", input_text=TEXT
        )
    assert failure.value.ambiguous
    assert window.loaded == TEXT.encode()
    assert [cmd[1] for cmd in window.commands].count("paste-buffer") == 1
    assert not any(cmd[1] == "send-keys" for cmd in window.commands)


async def test_existing_draft_blocks_paste(transport: type[TmuxTurnTransport], prefix: str) -> None:
    window = FakeTmux([editor(prefix, "draft")])
    with pytest.raises(ManagedTurnTransportError, match="unowned draft") as failure:
        await transport(runner=window, settle_seconds=0).submit(
            session="managed-session", pane="%7", input_text=TEXT
        )
    assert not failure.value.ambiguous
    assert window.loaded is None
    assert not any(cmd[1] in {"paste-buffer", "send-keys"} for cmd in window.commands)
