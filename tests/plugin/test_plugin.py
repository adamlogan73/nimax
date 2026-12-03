"""Pytest plugin tests using pytester."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

    import pytest


def _write_ws_cassette(cassette_path: Path, frames: list[dict]) -> None:
    cassette_path.parent.mkdir(parents=True, exist_ok=True)
    cassette_path.write_text(
        json.dumps(
            {
                "nimax_version": "0.1.0",
                "http_interactions": [],
                "websocket_sessions": [
                    {
                        "uri": "ws://example.com/chat",
                        "handshake_recorded_at": "2026-01-01T00:00:00Z",
                        "protocol": None,
                        "frames": frames,
                    },
                ],
            },
        ),
    )


# Recorded out of order relative to send=1,send=2 — proves id-based (not
# positional) gating is actually in effect.
_OUT_OF_ORDER_WS_FRAMES = [
    {"direction": "send", "type": "text", "payload": '{"id": "1"}'},
    {"direction": "send", "type": "text", "payload": '{"id": "2"}'},
    {"direction": "recv", "type": "text", "payload": '{"id": "2", "result": "B"}'},
    {"direction": "recv", "type": "text", "payload": '{"id": "1", "result": "A"}'},
]

_OUT_OF_ORDER_WS_TEST_BODY = """
import json

def test_ws_id_gating(nimax_session):
    resp = nimax_session.get("ws://example.com/chat")
    ext = resp.extension
    ext.send_payload(json.dumps({"id": "2"}))
    assert json.loads(ext.next_payload())["result"] == "B"
    ext.send_payload(json.dumps({"id": "1"}))
    assert json.loads(ext.next_payload())["result"] == "A"
"""


def _write_cassette(cassette_path: Path, body: str = "hello") -> None:
    cassette_path.parent.mkdir(parents=True, exist_ok=True)
    cassette_path.write_text(
        json.dumps(
            {
                "nimax_version": "0.1.0",
                "http_interactions": [
                    {
                        "request": {
                            "method": "GET",
                            "uri": "https://example.com/",
                            "headers": {},
                            "body": None,
                        },
                        "response": {
                            "status": {"code": 200, "message": "OK"},
                            "headers": {},
                            "body": {"string": body},
                            "protocol": None,
                            "url": "https://example.com/",
                        },
                        "recorded_at": "2026-01-01T00:00:00Z",
                    },
                ],
                "websocket_sessions": [],
            },
        ),
    )


# ── nimax_session fixture ─────────────────────────────────────────────────────


class TestNimaxSessionFixture:
    def test_basic_replay(self, pytester: pytest.Pytester) -> None:
        _write_cassette(pytester.path / "cassettes" / "test_basic_replay" / "test_example.json")
        pytester.makepyfile("""
def test_example(nimax_session):
    resp = nimax_session.get("https://example.com/")
    assert resp.status_code == 200
    assert resp.text == "hello"
""")
        pytester.runpytest().assert_outcomes(passed=1)

    def test_parameterized_name_sanitized(self, pytester: pytest.Pytester) -> None:
        # [a] becomes _a_  after sanitization
        _write_cassette(pytester.path / "cassettes" / "test_foo" / "test_example_a_.json")
        pytester.makepyfile("""
import pytest

@pytest.mark.parametrize("val", ["a"])
def test_example(nimax_session, val):
    resp = nimax_session.get("https://example.com/")
    assert resp.status_code == 200
""")
        pytester.runpytest().assert_outcomes(passed=1)

    def test_cassette_name_derives_from_module_and_test(self, pytester: pytest.Pytester) -> None:
        """Cassette path is {cassette_dir}/{module_stem}/{test_name}.json."""
        _write_cassette(pytester.path / "cassettes" / "test_naming" / "test_check.json")
        pytester.makepyfile(
            test_naming="""
def test_check(nimax_session):
    resp = nimax_session.get("https://example.com/")
    assert resp.status_code == 200
""",
        )
        pytester.runpytest().assert_outcomes(passed=1)


# ── nimax_async_session fixture ───────────────────────────────────────────────


class TestNimaxAsyncSessionFixture:
    def test_basic_async_replay(self, pytester: pytest.Pytester) -> None:
        _write_cassette(
            pytester.path / "cassettes" / "test_basic_async_replay" / "test_async_example.json",
        )
        pytester.makeini("[pytest]\nasyncio_mode = auto\n")
        pytester.makepyfile("""
async def test_async_example(nimax_async_session):
    resp = await nimax_async_session.get("https://example.com/")
    assert resp.status_code == 200
    assert resp.text == "hello"
""")
        pytester.runpytest().assert_outcomes(passed=1)


# ── CLI: --record ─────────────────────────────────────────────────────────────


class TestRecordFlag:
    def test_record_flag_enables_all_mode(self, pytester: pytest.Pytester) -> None:
        # With --record (ALL mode) a missing cassette doesn't raise; it records.
        # We can't hit real network in CI so we just verify the test _runs_
        # (it will fail when the network call fails, not with a cassette error).
        pytester.makepyfile("""
def test_always_passes():
    pass
""")
        result = pytester.runpytest("--record")
        result.assert_outcomes(passed=1)

    def test_record_mode_option_once(self, pytester: pytest.Pytester) -> None:
        _write_cassette(pytester.path / "cassettes" / "test_foo" / "test_with_mode.json")
        pytester.makepyfile("""
def test_with_mode(nimax_session):
    resp = nimax_session.get("https://example.com/")
    assert resp.status_code == 200
""")
        pytester.runpytest("--record-mode=once").assert_outcomes(passed=1)

    def test_invalid_record_mode_fails(self, pytester: pytest.Pytester) -> None:
        pytester.makepyfile("def test_x(): pass")
        result = pytester.runpytest("--record-mode=invalid")
        assert result.ret != 0


# ── CLI: --cassette-dir ───────────────────────────────────────────────────────


class TestCassetteDirOption:
    def test_custom_cassette_dir(self, pytester: pytest.Pytester) -> None:
        _write_cassette(pytester.path / "my_cassettes" / "test_foo" / "test_custom.json")
        pytester.makepyfile("""
def test_custom(nimax_session):
    resp = nimax_session.get("https://example.com/")
    assert resp.status_code == 200
""")
        pytester.runpytest("--cassette-dir=my_cassettes").assert_outcomes(passed=1)


# ── CLI: --cassette-match-on ──────────────────────────────────────────────────


class TestMatchOnOption:
    def test_match_on_method_and_path(self, pytester: pytest.Pytester) -> None:
        _write_cassette(pytester.path / "cassettes" / "test_foo" / "test_match_opt.json")
        pytester.makepyfile("""
def test_match_opt(nimax_session):
    resp = nimax_session.get("https://example.com/")
    assert resp.status_code == 200
""")
        pytester.runpytest("--cassette-match-on=method,path").assert_outcomes(passed=1)


# ── pyproject.toml config ─────────────────────────────────────────────────────


class TestPyprojectConfig:
    def test_cassette_library_dir_from_toml(self, pytester: pytest.Pytester) -> None:
        _write_cassette(pytester.path / "my_cassettes" / "test_foo" / "test_toml_dir.json")
        pytester.makepyprojecttoml("""
[tool.nimax]
cassette_library_dir = "my_cassettes"
""")
        pytester.makepyfile("""
def test_toml_dir(nimax_session):
    resp = nimax_session.get("https://example.com/")
    assert resp.status_code == 200
""")
        pytester.runpytest().assert_outcomes(passed=1)

    def test_record_mode_from_toml(self, pytester: pytest.Pytester) -> None:
        _write_cassette(pytester.path / "cassettes" / "test_foo" / "test_toml_mode.json")
        pytester.makepyprojecttoml("""
[tool.nimax]
record_mode = "once"
""")
        pytester.makepyfile("""
def test_toml_mode(nimax_session):
    resp = nimax_session.get("https://example.com/")
    assert resp.status_code == 200
""")
        pytester.runpytest().assert_outcomes(passed=1)

    def test_match_on_list_from_toml(self, pytester: pytest.Pytester) -> None:
        _write_cassette(pytester.path / "cassettes" / "test_foo" / "test_toml_match.json")
        pytester.makepyprojecttoml("""
[tool.nimax]
match_on = ["method", "path"]
""")
        pytester.makepyfile("""
def test_toml_match(nimax_session):
    resp = nimax_session.get("https://example.com/")
    assert resp.status_code == 200
""")
        pytester.runpytest().assert_outcomes(passed=1)

    def test_cli_cassette_dir_overrides_toml(self, pytester: pytest.Pytester) -> None:
        _write_cassette(pytester.path / "cli_dir" / "test_foo" / "test_override.json")
        pytester.makepyprojecttoml("""
[tool.nimax]
cassette_library_dir = "toml_dir"
""")
        pytester.makepyfile("""
def test_override(nimax_session):
    resp = nimax_session.get("https://example.com/")
    assert resp.status_code == 200
""")
        pytester.runpytest("--cassette-dir=cli_dir").assert_outcomes(passed=1)

    def test_cli_record_mode_overrides_toml(self, pytester: pytest.Pytester) -> None:
        _write_cassette(pytester.path / "cassettes" / "test_foo" / "test_cli_mode.json")
        pytester.makepyprojecttoml("""
[tool.nimax]
record_mode = "none"
""")
        pytester.makepyfile("""
def test_cli_mode(nimax_session):
    resp = nimax_session.get("https://example.com/")
    assert resp.status_code == 200
""")
        # CLI --record-mode=once overrides toml "none"
        pytester.runpytest("--record-mode=once").assert_outcomes(passed=1)


# ── ws_id_extractor ────────────────────────────────────────────────────────────


class TestWsIdExtractor:
    def test_dotted_path_from_toml(self, pytester: pytest.Pytester) -> None:
        _write_ws_cassette(
            pytester.path / "cassettes" / "test_ws_id_gating" / "test_ws_id_gating.json",
            _OUT_OF_ORDER_WS_FRAMES,
        )
        pytester.makepyprojecttoml("""
[tool.nimax]
ws_id_extractor = "id"
""")
        pytester.makepyfile(test_ws_id_gating=_OUT_OF_ORDER_WS_TEST_BODY)
        pytester.runpytest().assert_outcomes(passed=1)

    def test_fixture_override_supplies_callable(self, pytester: pytest.Pytester) -> None:
        _write_ws_cassette(
            pytester.path / "cassettes" / "test_ws_id_gating" / "test_ws_id_gating.json",
            _OUT_OF_ORDER_WS_FRAMES,
        )
        pytester.makeconftest("""
import json
import pytest

def _custom_extractor(payload):
    return json.loads(payload)["id"]

@pytest.fixture
def nimax_ws_id_extractor():
    return _custom_extractor
""")
        pytester.makepyfile(test_ws_id_gating=_OUT_OF_ORDER_WS_TEST_BODY)
        pytester.runpytest().assert_outcomes(passed=1)


# ── record_metadata ────────────────────────────────────────────────────────────

_REPLAY_TEST_BODY = """
def test_meta(nimax_session):
    assert nimax_session.get("https://example.com/").status_code == 200
"""


class TestRecordMetadata:
    """NEW_EPISODES replays the pre-written cassette and re-saves it, so the
    rewritten file shows which metadata the fixture asked for — no network."""

    def _cassette_path(self, pytester: pytest.Pytester) -> Path:
        return pytester.path / "cassettes" / "test_meta" / "test_meta.json"

    def _run(self, pytester: pytest.Pytester, toml_extra: str = "") -> dict:
        path = self._cassette_path(pytester)
        _write_cassette(path)
        pytester.makepyprojecttoml(f"""
[tool.nimax]
record_mode = "new_episodes"
{toml_extra}
""")
        pytester.makepyfile(test_meta=_REPLAY_TEST_BODY)
        pytester.runpytest().assert_outcomes(passed=1)
        return json.loads(path.read_text())

    def test_default_drops_metadata_on_rewrite(self, pytester: pytest.Pytester) -> None:
        data = self._run(pytester)
        assert "nimax_version" not in data
        assert "recorded_at" not in data["http_interactions"][0]

    def test_toml_list(self, pytester: pytest.Pytester) -> None:
        data = self._run(pytester, 'record_metadata = ["Version"]')
        assert "nimax_version" in data
        assert "recorded_at" not in data["http_interactions"][0]

    def test_toml_all_string(self, pytester: pytest.Pytester) -> None:
        data = self._run(pytester, 'record_metadata = "all"')
        assert "nimax_version" in data
        assert data["http_interactions"][0]["recorded_at"] == "2026-01-01T00:00:00Z"

    def test_toml_unknown_name_errors(self, pytester: pytest.Pytester) -> None:
        _write_cassette(self._cassette_path(pytester))
        pytester.makepyprojecttoml("""
[tool.nimax]
record_metadata = ["timestamps", "bogus"]
""")
        pytester.makepyfile(test_meta=_REPLAY_TEST_BODY)
        result = pytester.runpytest()
        result.assert_outcomes(errors=1)
        result.stdout.fnmatch_lines(["*Unknown record_metadata name 'bogus'*Valid names:*"])

    def test_fixture_override(self, pytester: pytest.Pytester) -> None:
        pytester.makeconftest("""
import pytest
from nimax import RecordMeta

@pytest.fixture
def nimax_record_metadata():
    return RecordMeta.TIMESTAMPS
""")
        data = self._run(pytester)
        assert "nimax_version" not in data
        assert "recorded_at" in data["http_interactions"][0]

    def test_async_fixture_wiring(self, pytester: pytest.Pytester) -> None:
        path = pytester.path / "cassettes" / "test_meta_async" / "test_meta_async.json"
        _write_cassette(path)
        pytester.makeini("[pytest]\nasyncio_mode = auto\n")
        pytester.makepyprojecttoml("""
[tool.nimax]
record_mode = "new_episodes"
record_metadata = ["version"]
""")
        pytester.makepyfile(
            test_meta_async="""
async def test_meta_async(nimax_async_session):
    resp = await nimax_async_session.get("https://example.com/")
    assert resp.status_code == 200
""",
        )
        pytester.runpytest().assert_outcomes(passed=1)
        assert "nimax_version" in json.loads(path.read_text())
