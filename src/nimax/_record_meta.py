"""RecordMeta flag for opt-in cassette metadata fields."""

from __future__ import annotations

import enum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable


class RecordMeta(enum.Flag):
    """Selects which informational metadata fields are written to cassettes.

    None of these fields are read during replay; they exist purely for humans
    inspecting a cassette. All are off by default so re-recording produces
    minimal diffs. Combine members with ``|``.

    NONE       — Write no metadata (default).
    TIMESTAMPS — ``recorded_at`` on each HTTP interaction and
                 ``handshake_recorded_at`` on each WebSocket session.
    OFFSETS    — ``offset_ms`` on each WebSocket frame (milliseconds since the
                 handshake).
    VERSION    — Top-level ``nimax_version``.
    ALL        — ``TIMESTAMPS | OFFSETS | VERSION``.

    In ``[tool.nimax]`` configuration use a list of member names (case-insensitive),
    e.g. ``record_metadata = ["timestamps", "offsets"]``, or the string
    ``"all"`` / ``"none"``.
    """

    NONE = 0
    TIMESTAMPS = enum.auto()
    OFFSETS = enum.auto()
    VERSION = enum.auto()
    ALL = TIMESTAMPS | OFFSETS | VERSION

    @classmethod
    def valid_names(cls) -> list[str]:
        """Lower-case names accepted by :meth:`from_names`."""
        return [name.lower() for name in cls.__members__]

    @classmethod
    def from_names(cls, names: str | Iterable[str]) -> RecordMeta:
        """Build a flag from member names (case-insensitive).

        :param names: A single name (e.g. ``"all"``) or an iterable of names
                      (e.g. ``["timestamps", "offsets"]``).
        :raises ValueError: If any name is not a member.
        :raises TypeError:  If *names* is not a string or iterable of strings.
        """
        if isinstance(names, str):
            items: list[object] = [names]
        elif isinstance(names, (list, tuple, set, frozenset)):
            items = list(names)
        else:
            msg = (
                f"Invalid record_metadata value {names!r}: expected a name or list of names. "
                f"Valid names: {', '.join(cls.valid_names())}"
            )
            raise TypeError(msg)
        result = cls.NONE
        for item in items:
            if not isinstance(item, str):
                msg = (
                    f"Invalid record_metadata entry {item!r}: expected a string. "
                    f"Valid names: {', '.join(cls.valid_names())}"
                )
                raise TypeError(msg)
            member = cls.__members__.get(item.strip().upper())
            if member is None:
                msg = (
                    f"Unknown record_metadata name {item!r}. "
                    f"Valid names: {', '.join(cls.valid_names())}"
                )
                raise ValueError(msg)
            result |= member
        return result
