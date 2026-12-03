"""Unit tests for the RecordMeta flag."""

from __future__ import annotations

from typing import Any

import pytest

from nimax import RecordMeta


def test_default_none_is_falsy() -> None:
    assert not RecordMeta.NONE


def test_all_combines_every_member() -> None:
    assert RecordMeta.ALL == RecordMeta.TIMESTAMPS | RecordMeta.OFFSETS | RecordMeta.VERSION


def test_valid_names() -> None:
    assert RecordMeta.valid_names() == ["none", "timestamps", "offsets", "version", "all"]


class TestFromNames:
    def test_list(self) -> None:
        assert (
            RecordMeta.from_names(["timestamps", "offsets"])
            == RecordMeta.TIMESTAMPS | RecordMeta.OFFSETS
        )

    def test_empty_list_is_none(self) -> None:
        assert RecordMeta.from_names([]) == RecordMeta.NONE

    @pytest.mark.parametrize("value", ["all", "ALL", "All", ["all"]])
    def test_all(self, value: str | list[str]) -> None:
        assert RecordMeta.from_names(value) == RecordMeta.ALL

    @pytest.mark.parametrize("value", ["none", "None", ["none"]])
    def test_none(self, value: str | list[str]) -> None:
        assert RecordMeta.from_names(value) == RecordMeta.NONE

    def test_case_insensitive_and_stripped(self) -> None:
        assert RecordMeta.from_names([" Version ", "OFFSETS"]) == (
            RecordMeta.VERSION | RecordMeta.OFFSETS
        )

    def test_single_member_string(self) -> None:
        assert RecordMeta.from_names("timestamps") == RecordMeta.TIMESTAMPS

    def test_unknown_name_lists_valid_names(self) -> None:
        with pytest.raises(ValueError, match=r"'bogus'.*timestamps, offsets, version"):
            RecordMeta.from_names(["timestamps", "bogus"])

    def test_non_string_entry_raises_type_error(self) -> None:
        bad: Any = [1]
        with pytest.raises(TypeError, match="expected a string"):
            RecordMeta.from_names(bad)

    def test_non_iterable_raises_type_error(self) -> None:
        bad: Any = 1
        with pytest.raises(TypeError):
            RecordMeta.from_names(bad)
