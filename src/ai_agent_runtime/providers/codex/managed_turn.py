"""Codex composer verification for Runtime-owned managed turns."""

import re

from ai_agent_runtime.providers.tmux import (
    ManagedTurnTransport as ManagedTurnTransport,
)
from ai_agent_runtime.providers.tmux import (
    ManagedTurnTransportError as ManagedTurnTransportError,
)
from ai_agent_runtime.providers.tmux import (
    TmuxTurnTransport,
    _supported_text,
)

_PASTED_RE = re.compile(
    r"^\[Pasted (?:Content|text)(?: #?\d+)? "
    r"(?P<count>\d+(?:\.\d+)?k?|\d[\d,]*) chars\]$",
    re.IGNORECASE,
)
_EMPTY_INPUT_PLACEHOLDERS = frozenset({"", "Ask Codex to do anything"})


class CodexManagedTurnTransport(TmuxTurnTransport):
    empty_placeholders = _EMPTY_INPUT_PLACEHOLDERS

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
