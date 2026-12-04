"""Allocator settings that hand freed DuckDB memory back to the OS.

Board 86bd08byt (2026-12-04): after ``TableRegistry._merge_entity_table``
folded a 467-column source into an 85k-row entity table, DuckDB's own
``memory_usage`` dropped back to one copy while the process kept 3-5x that
resident -- and ``DROP TABLE`` did not give it back either.  Only closing
the connection did.  ``allocator_background_threads`` plus a low
``allocator_flush_threshold`` returned it within a second with the
connection still open, so they are on by default and these tests pin that.

The fast tests check the config and the live setting; the slow one measures
RSS on a scaled-down version of the merge shape.
"""

from __future__ import annotations

import gc
import time
from pathlib import Path

import pytest
from pycypher.backends.duckdb_backend import (
    DuckDBBackend,
    _allocator_config,
    _spill_config,
    create_duckdb_connection,
)
from pycypher.backends.table_registry import TableRegistry

BG_VAR = "PYCYPHER_DUCKDB_ALLOCATOR_BACKGROUND_THREADS"
FLUSH_VAR = "PYCYPHER_DUCKDB_ALLOCATOR_FLUSH_THRESHOLD"


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(BG_VAR, raising=False)
    monkeypatch.delenv(FLUSH_VAR, raising=False)


def _setting(con, name: str) -> object:
    return con.execute(f"SELECT current_setting('{name}')").fetchone()[0]


class TestConfig:
    def test_on_by_default(self) -> None:
        assert _allocator_config() == {
            "allocator_background_threads": True,
            "allocator_flush_threshold": "16MB",
        }

    def test_env_opt_out(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(BG_VAR, "false")
        assert _allocator_config()["allocator_background_threads"] is False

    def test_env_threshold_override(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(FLUSH_VAR, "128MB")
        assert _allocator_config()["allocator_flush_threshold"] == "128MB"

    def test_invalid_bool_names_its_variable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(BG_VAR, "maybe")
        with pytest.raises(ValueError, match=BG_VAR):
            _allocator_config()

    def test_spill_config_is_untouched(self) -> None:
        # The spill settings keep their "omitted unless set" contract; the
        # allocator defaults live in their own helper.
        assert (
            _spill_config(
                memory_limit=None,
                temp_directory=None,
                max_temp_directory_size=None,
                preserve_insertion_order=None,
            )
            == {}
        )


class TestLiveConnection:
    def test_backend_connection_has_the_settings(self) -> None:
        backend = DuckDBBackend()
        try:
            assert (
                _setting(backend._conn, "allocator_background_threads") is True
            )
            assert str(
                _setting(backend._conn, "allocator_flush_threshold")
            ).startswith("15.")  # 16MB == 15.2 MiB
        finally:
            backend.close()

    def test_shared_connection_has_the_settings(self) -> None:
        con = create_duckdb_connection()
        try:
            assert _setting(con, "allocator_background_threads") is True
        finally:
            con.close()

    def test_cycled_connection_keeps_the_settings(self, tmp_path) -> None:
        backend = DuckDBBackend(database_path=str(tmp_path / "scratch.duckdb"))
        try:
            backend.cycle_connection()
            assert (
                _setting(backend._conn, "allocator_background_threads") is True
            )
        finally:
            backend.close()

    def test_opt_out_reaches_duckdb(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(BG_VAR, "off")
        backend = DuckDBBackend()
        try:
            assert (
                _setting(backend._conn, "allocator_background_threads")
                is False
            )
        finally:
            backend.close()


def _rss_mib() -> int:
    with Path("/proc/self/status").open() as fh:
        for line in fh:
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) // 1024
    msg = "no VmRSS line in /proc/self/status"
    raise RuntimeError(msg)


def _merge_then_drop(con, rows: int, wide: int) -> tuple[int, int, int]:
    """Return (rss before, rss right after the merge, rss after drop + idle)."""
    reg = TableRegistry(con)
    before = _rss_mib()
    # Synthetic shapes built from ints only -- nothing user-supplied.
    narrow = ", ".join(f"random() AS n{i}" for i in range(10))
    reg.register_relation(
        "T",
        con.sql(f"SELECT range::BIGINT AS id, {narrow} FROM range({rows})"),  # noqa: S608
        id_col="id",
    )
    cols = ", ".join(f"random() AS w{i}" for i in range(wide))
    reg.register_relation(
        "T",
        con.sql(f"SELECT range::BIGINT AS id, {cols} FROM range({rows})"),  # noqa: S608
        id_col="id",
    )
    after_merge = _rss_mib()
    con.execute('DROP TABLE "_streaming_source_T"')
    gc.collect()
    time.sleep(1.5)
    return before, after_merge, _rss_mib()


@pytest.mark.slow
class TestReleaseIsMeasurable:
    """A scaled-down 86bd08byt shape: the drop must actually give memory back.

    Linux-only by construction (``/proc/self/status``); the number asserted
    is deliberately loose -- the point is "most of it came back", not a
    byte count.  Without the settings the same shape kept >90% of the
    merge's growth after the drop on 2026-12-04.
    """

    ROWS = 40_000
    WIDE = 200

    def test_rss_falls_back_after_drop_with_settings_on(self) -> None:
        backend = DuckDBBackend()
        try:
            before, peak, after = _merge_then_drop(
                backend._conn, self.ROWS, self.WIDE
            )
        finally:
            backend.close()
        grew = peak - before
        assert grew > 100, (
            f"merge did not grow RSS enough to measure: {grew} MiB"
        )
        kept = after - before
        assert kept < 0.5 * grew, (
            f"RSS kept {kept} MiB of the merge's {grew} MiB after DROP TABLE; "
            "the allocator settings should have returned most of it"
        )
