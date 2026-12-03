"""Unit tests for Frame and WebSocketSession data models."""

from __future__ import annotations

import json

import pytest

from nimax import RecordMeta
from nimax._websocket import Frame, WebSocketSession, dotted_json_id_extractor

# ── Frame ─────────────────────────────────────────────────────────────────────


class TestFrame:
    def test_to_dict_basic(self) -> None:
        f = Frame(direction="recv", type="text", payload="hello", offset_ms=100)
        assert f.to_dict() == {
            "direction": "recv",
            "type": "text",
            "payload": "hello",
        }

    def test_to_dict_with_offsets(self) -> None:
        f = Frame(direction="recv", type="text", payload="hello", offset_ms=100)
        assert f.to_dict(meta=RecordMeta.OFFSETS) == {
            "direction": "recv",
            "type": "text",
            "payload": "hello",
            "offset_ms": 100,
        }

    @pytest.mark.parametrize("meta", [RecordMeta.TIMESTAMPS, RecordMeta.VERSION])
    def test_to_dict_other_members_omit_offset(self, meta: RecordMeta) -> None:
        f = Frame(direction="recv", type="text", payload="hello", offset_ms=100)
        assert "offset_ms" not in f.to_dict(meta=meta)

    def test_to_dict_includes_close_fields_when_set(self) -> None:
        f = Frame(
            direction="recv",
            type="close",
            payload=None,
            offset_ms=0,
            close_code=1000,
            close_reason="Normal",
        )
        d = f.to_dict()
        assert d["close_code"] == 1000
        assert d["close_reason"] == "Normal"

    def test_to_dict_omits_none_close_fields(self) -> None:
        f = Frame(direction="send", type="text", payload="hi")
        d = f.to_dict()
        assert "close_code" not in d
        assert "close_reason" not in d

    def test_from_dict_full(self) -> None:
        d = {"direction": "recv", "type": "text", "payload": "hello", "offset_ms": 50}
        f = Frame.from_dict(d)
        assert f.direction == "recv"
        assert f.type == "text"
        assert f.payload == "hello"
        assert f.offset_ms == 50

    def test_from_dict_defaults(self) -> None:
        f = Frame.from_dict({"direction": "recv", "payload": "x"})
        assert f.type == "text"
        assert f.offset_ms == 0
        assert f.close_code is None
        assert f.close_reason is None

    def test_round_trip(self) -> None:
        f = Frame(direction="send", type="binary", payload="abc", offset_ms=10)
        assert Frame.from_dict(f.to_dict(meta=RecordMeta.ALL)) == f

    def test_round_trip_without_offsets_defaults_zero(self) -> None:
        f = Frame(direction="send", type="binary", payload="abc", offset_ms=10)
        assert Frame.from_dict(f.to_dict()).offset_ms == 0


# ── WebSocketSession ──────────────────────────────────────────────────────────


class TestWebSocketSession:
    def _session(self) -> WebSocketSession:
        s = WebSocketSession(
            uri="ws://example.com/chat",
            handshake_recorded_at="2026-01-01T00:00:00Z",
            protocol=None,
        )
        s.frames = [
            Frame(direction="send", type="text", payload="q1"),
            Frame(direction="recv", type="text", payload="r1"),
            Frame(direction="send", type="text", payload="q2"),
            Frame(direction="recv", type="text", payload="r2"),
        ]
        return s

    def test_claim_first_time_returns_true(self) -> None:
        s = WebSocketSession(uri="ws://x", handshake_recorded_at="", protocol=None)
        assert s.claim() is True

    def test_claim_second_time_returns_false(self) -> None:
        s = WebSocketSession(uri="ws://x", handshake_recorded_at="", protocol=None)
        s.claim()
        assert s.claim() is False

    def test_next_recv_skips_send_frames(self) -> None:
        s = self._session()
        f = s.next_recv_frame()
        assert f is not None
        assert f.payload == "r1"

    def test_next_recv_advances_cursor(self) -> None:
        s = self._session()
        s.next_recv_frame()
        f = s.next_recv_frame()
        assert f is not None
        assert f.payload == "r2"

    def test_next_recv_returns_none_when_exhausted(self) -> None:
        s = self._session()
        s.next_recv_frame()
        s.next_recv_frame()
        assert s.next_recv_frame() is None

    def test_next_recv_empty_session(self) -> None:
        s = WebSocketSession(uri="ws://x", handshake_recorded_at="", protocol=None)
        assert s.next_recv_frame() is None

    def test_to_dict_round_trip(self) -> None:
        s = self._session()
        s2 = WebSocketSession.from_dict(s.to_dict(meta=RecordMeta.ALL))
        assert s2.uri == s.uri
        assert s2.handshake_recorded_at == s.handshake_recorded_at
        assert len(s2.frames) == len(s.frames)
        assert s2.frames[1].payload == "r1"

    def test_to_dict_default_omits_metadata(self) -> None:
        d = self._session().to_dict()
        assert "handshake_recorded_at" not in d
        assert all("offset_ms" not in f for f in d["frames"])

    def test_to_dict_timestamps_only(self) -> None:
        d = self._session().to_dict(meta=RecordMeta.TIMESTAMPS)
        assert d["handshake_recorded_at"] == "2026-01-01T00:00:00Z"
        assert all("offset_ms" not in f for f in d["frames"])

    def test_to_dict_offsets_only(self) -> None:
        d = self._session().to_dict(meta=RecordMeta.OFFSETS)
        assert "handshake_recorded_at" not in d
        assert all("offset_ms" in f for f in d["frames"])

    def test_from_dict_without_metadata(self) -> None:
        s = WebSocketSession.from_dict(self._session().to_dict())
        assert s.handshake_recorded_at == ""
        assert all(f.offset_ms == 0 for f in s.frames)

    def test_from_dict_legacy_url_key(self) -> None:
        d = {
            "url": "ws://legacy.example.com",
            "handshake_recorded_at": "",
            "protocol": None,
            "frames": [],
        }
        s = WebSocketSession.from_dict(d)
        assert s.uri == "ws://legacy.example.com"

    def test_from_dict_uri_preferred_over_url(self) -> None:
        d = {
            "uri": "ws://current.example.com",
            "url": "ws://old.example.com",
            "handshake_recorded_at": "",
            "protocol": None,
            "frames": [],
        }
        s = WebSocketSession.from_dict(d)
        assert s.uri == "ws://current.example.com"

    def test_frame_defaults_applied_on_load(self) -> None:
        d = {
            "uri": "ws://x",
            "handshake_recorded_at": "",
            "protocol": None,
            "frames": [{"direction": "recv", "payload": "hi"}],
        }
        s = WebSocketSession.from_dict(d)
        assert s.frames[0].type == "text"
        assert s.frames[0].offset_ms == 0


# ── dotted_json_id_extractor ──────────────────────────────────────────────────


class TestDottedJsonIdExtractor:
    def test_top_level_key(self) -> None:
        extractor = dotted_json_id_extractor("id")
        assert extractor(json.dumps({"id": "42", "op": "x"})) == "42"

    def test_nested_path(self) -> None:
        extractor = dotted_json_id_extractor("params.id")
        assert extractor(json.dumps({"params": {"id": "7"}})) == "7"

    def test_missing_key_returns_none(self) -> None:
        extractor = dotted_json_id_extractor("id")
        assert extractor(json.dumps({"op": "no id here"})) is None

    def test_null_value_returns_none(self) -> None:
        extractor = dotted_json_id_extractor("id")
        assert extractor(json.dumps({"id": None})) is None

    def test_non_dict_payload_returns_none(self) -> None:
        extractor = dotted_json_id_extractor("id")
        assert extractor(json.dumps(["not", "a", "dict"])) is None

    def test_bytes_payload_supported(self) -> None:
        extractor = dotted_json_id_extractor("id")
        assert extractor(json.dumps({"id": "9"}).encode()) == "9"

    def test_malformed_json_raises(self) -> None:
        extractor = dotted_json_id_extractor("id")
        with pytest.raises(json.JSONDecodeError):
            extractor("not json at all")
