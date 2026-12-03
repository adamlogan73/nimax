"""Integration tests for opt-in cassette metadata (RecordMeta)."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import niquests
import pytest

from nimax import NimaxRecorder, RecordMeta, RecordMode
from nimax._cassette import Cassette
from nimax._websocket import Frame
from tests._utils import FakeRequest, fake_response, minimal_cassette, write_cassette

if TYPE_CHECKING:
    from pathlib import Path


def _record_and_load(path: Path, meta: RecordMeta) -> dict[str, Any]:
    """Record one HTTP interaction and one WS session, save, and return the JSON."""
    cassette = Cassette(path=path, record_mode=RecordMode.ALL, record_metadata=meta)
    cassette.save_interaction(
        method="GET",
        url="https://example.com/api",
        resp=fake_response(status_code=200, body="ok"),
    )
    ws_session, _ = cassette.record_ws("ws://example.com/chat")
    ws_session.frames.append(Frame(direction="send", type="text", payload="hi", offset_ms=1))
    ws_session.frames.append(Frame(direction="recv", type="text", payload="yo", offset_ms=2))
    cassette.save()
    return json.loads(path.read_text())


def _present_keys(data: dict[str, Any]) -> dict[str, bool]:
    http = data["http_interactions"][0]
    ws = data["websocket_sessions"][0]
    return {
        "nimax_version": "nimax_version" in data,
        "recorded_at": "recorded_at" in http,
        "handshake_recorded_at": "handshake_recorded_at" in ws,
        "offset_ms": all("offset_ms" in f for f in ws["frames"]),
        "offset_ms_any": any("offset_ms" in f for f in ws["frames"]),
    }


class TestCassetteRecordMetadata:
    def test_default_writes_no_metadata(self, tmp_path: Path) -> None:
        path = tmp_path / "c.json"
        cassette = Cassette(path=path, record_mode=RecordMode.ALL)
        cassette.save_interaction(
            method="GET",
            url="https://example.com/api",
            resp=fake_response(status_code=200),
        )
        ws_session, _ = cassette.record_ws("ws://example.com/chat")
        ws_session.frames.append(Frame(direction="send", type="text", payload="hi"))
        cassette.save()
        keys = _present_keys(json.loads(path.read_text()))
        assert not any(keys.values())

    @pytest.mark.parametrize(
        ("meta", "expected"),
        [
            (RecordMeta.NONE, set()),
            (RecordMeta.TIMESTAMPS, {"recorded_at", "handshake_recorded_at"}),
            (RecordMeta.OFFSETS, {"offset_ms", "offset_ms_any"}),
            (RecordMeta.VERSION, {"nimax_version"}),
            (
                RecordMeta.ALL,
                {
                    "nimax_version",
                    "recorded_at",
                    "handshake_recorded_at",
                    "offset_ms",
                    "offset_ms_any",
                },
            ),
        ],
    )
    def test_each_member_writes_only_its_keys(
        self,
        tmp_path: Path,
        meta: RecordMeta,
        expected: set[str],
    ) -> None:
        keys = _present_keys(_record_and_load(path=tmp_path / "c.json", meta=meta))
        assert {k for k, present in keys.items() if present} == expected

    def test_all_writes_values(self, tmp_path: Path) -> None:
        data = _record_and_load(path=tmp_path / "c.json", meta=RecordMeta.ALL)
        assert data["nimax_version"]
        assert data["http_interactions"][0]["recorded_at"]
        assert data["websocket_sessions"][0]["handshake_recorded_at"]
        assert [f["offset_ms"] for f in data["websocket_sessions"][0]["frames"]] == [1, 2]

    def test_old_cassette_with_metadata_still_loads(self, cassette_dir: Path) -> None:
        path = cassette_dir / "old.json"
        data = minimal_cassette()
        data["websocket_sessions"] = [
            {
                "uri": "ws://example.com/chat",
                "handshake_recorded_at": "2026-01-01T00:00:00Z",
                "protocol": None,
                "frames": [{"direction": "recv", "type": "text", "payload": "x", "offset_ms": 5}],
            },
        ]
        write_cassette(path, data)
        cassette = Cassette(path=path, record_mode=RecordMode.NONE)
        assert cassette._interactions[0].recorded_at == "2026-01-01T00:00:00Z"
        assert cassette._ws_sessions[0].handshake_recorded_at == "2026-01-01T00:00:00Z"
        assert cassette._ws_sessions[0].frames[0].offset_ms == 5
        assert cassette.find_match(FakeRequest()) is not None

    def test_cassette_without_version_or_metadata_loads(self, cassette_dir: Path) -> None:
        path = cassette_dir / "bare.json"
        data = minimal_cassette()
        del data["nimax_version"]
        del data["http_interactions"][0]["recorded_at"]
        write_cassette(path, data)
        with Cassette(path=path, record_mode=RecordMode.NONE):
            resp = niquests.Session().get("https://example.com/api")
        assert resp.status_code == 200

    def test_rerecord_new_episodes_drops_old_metadata(self, cassette_dir: Path) -> None:
        path = cassette_dir / "old.json"
        write_cassette(path, minimal_cassette())
        Cassette(path=path, record_mode=RecordMode.NEW_EPISODES).save()
        data = json.loads(path.read_text())
        assert "nimax_version" not in data
        assert "recorded_at" not in data["http_interactions"][0]

    def test_timestamps_skip_legacy_entries_without_one(self, cassette_dir: Path) -> None:
        path = cassette_dir / "legacy.json"
        data = minimal_cassette()
        del data["http_interactions"][0]["recorded_at"]
        data["websocket_sessions"] = [{"uri": "ws://example.com/chat", "frames": []}]
        write_cassette(path, data)
        Cassette(
            path=path,
            record_mode=RecordMode.NEW_EPISODES,
            record_metadata=RecordMeta.TIMESTAMPS,
        ).save()
        saved = json.loads(path.read_text())
        assert "recorded_at" not in saved["http_interactions"][0]
        assert "handshake_recorded_at" not in saved["websocket_sessions"][0]


class TestRecorderRecordMetadata:
    def test_threads_record_metadata_to_cassette(self, cassette_dir: Path) -> None:
        recorder = NimaxRecorder(niquests.Session())
        with recorder.use_cassette(
            "x",
            cassette_dir=cassette_dir,
            record_mode=RecordMode.ALL,
            record_metadata=RecordMeta.VERSION,
        ) as cassette:
            assert cassette._record_metadata == RecordMeta.VERSION
        assert "nimax_version" in json.loads((cassette_dir / "x.json").read_text())

    def test_default_is_none(self, cassette_dir: Path) -> None:
        recorder = NimaxRecorder(niquests.Session())
        with recorder.use_cassette(
            "x",
            cassette_dir=cassette_dir,
            record_mode=RecordMode.ALL,
        ) as cassette:
            assert cassette._record_metadata == RecordMeta.NONE
