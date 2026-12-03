"""NimaxRecorder: programmatic API for wrapping a session with a cassette."""

from __future__ import annotations

import contextlib
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar

from nimax._cassette import DEFAULT_MATCH_ON, Cassette
from nimax._matchers import BUILTIN_MATCHERS, BaseMatcher
from nimax._record_meta import RecordMeta
from nimax._record_mode import RecordMode
from nimax._serializers import BUILTIN_SERIALIZERS, BaseSerializer, JSONSerializer

if TYPE_CHECKING:
    from collections.abc import Generator, Iterable

    import niquests

    from nimax._placeholders import Placeholder
    from nimax._websocket import IdExtractor


class NimaxRecorder:
    """Wraps a niquests session to provide cassette recording and replay.

    Usage::

        recorder = NimaxRecorder(session)
        with recorder.use_cassette("my_test") as cassette:
            resp = session.get("https://example.com")

    The recorder patches ``niquests.Session.send`` and
    ``niquests.AsyncSession.send`` class-wide for the duration of the context,
    so any sessions created inside the block are also intercepted.

    Custom matchers and serializers can be registered at the class level::

        NimaxRecorder.register_matcher(MyMatcher)
        NimaxRecorder.register_serializer(MySerializer)
    """

    _matchers: ClassVar[dict[str, type[BaseMatcher]]] = dict(BUILTIN_MATCHERS)
    _serializers: ClassVar[dict[str, type[BaseSerializer]]] = dict(BUILTIN_SERIALIZERS)

    def __init__(self, session: niquests.Session | niquests.AsyncSession) -> None:
        self._session = session

    @classmethod
    def register_matcher(cls, matcher: type[BaseMatcher]) -> None:
        """Register a custom matcher, making it available by name."""
        cls._matchers[matcher.name] = matcher

    @classmethod
    def register_serializer(cls, serializer: type[BaseSerializer]) -> None:
        """Register a custom serializer, making it available by extension."""
        cls._serializers[serializer.extension] = serializer

    @contextlib.contextmanager
    def use_cassette(  # noqa: PLR0913
        self,
        name: str,
        *,
        cassette_dir: Path | str = "cassettes",
        record_mode: RecordMode = RecordMode.ONCE,
        match_on: Iterable[str] = DEFAULT_MATCH_ON,
        serializer: BaseSerializer | None = None,
        placeholders: list[Placeholder] | None = None,
        ws_id_extractor: str | IdExtractor | None = None,
        record_metadata: RecordMeta = RecordMeta.NONE,
    ) -> Generator[Cassette, None, None]:
        """Context manager that activates a named cassette for the session.

        :param name:         Cassette name (used as the filename stem).
        :param cassette_dir: Directory to store cassette files.
        :param record_mode:  When to record vs replay.
        :param match_on:     Iterable of matcher names.
        :param serializer:   Explicit serializer (defaults to JSON).
        :param placeholders: Sensitive values to redact in the cassette.
        :param ws_id_extractor: Optional correlation-id extractor for WebSocket
                             replay — a dotted JSON path (e.g. ``"id"``) or a
                             callable ``(payload: str | bytes) -> Any | None``.
                             See :class:`Cassette` for details.
        :param record_metadata: :class:`RecordMeta` flags selecting which
                             informational metadata fields are written.
                             Defaults to ``RecordMeta.NONE``.
        """
        resolved_serializer = serializer or JSONSerializer()
        path = Path(cassette_dir) / f"{name}.{resolved_serializer.extension}"
        cassette = Cassette(
            path=path,
            record_mode=record_mode,
            match_on=frozenset(match_on),
            serializer=resolved_serializer,
            placeholders=placeholders,
            matcher_registry=type(self)._matchers,  # noqa: SLF001
            serializer_registry=type(self)._serializers,  # noqa: SLF001
            ws_id_extractor=ws_id_extractor,
            record_metadata=record_metadata,
        )
        with cassette:
            yield cassette

    # Convenience: expose session on the recorder for use inside the context
    @property
    def session(self) -> niquests.Session | niquests.AsyncSession:
        return self._session
