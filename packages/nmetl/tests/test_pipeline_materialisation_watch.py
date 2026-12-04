"""A streaming run logs every forced pandas materialisation it makes.

Board 86bd08byt: the memory that survives a DuckDB connection cycle in the
real pipeline must be held on the Python side, and ``DuckDBLazyFrame``
materialises a whole table to pandas on any attribute access and caches it
for the object's lifetime. ``_MaterialisationWatch`` wraps the existing
``count_materialisations`` tripwire around ``_try_streaming_run`` so the
log names each such copy and the line that made it.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import pandas as pd
import pytest
from click.testing import CliRunner
from nmetl.cli import pipeline as pipeline_module
from nmetl.nmetl_cli import cli
from pycypher.backends.duckdb_backend import DuckDBBackend, DuckDBLazyFrame

if TYPE_CHECKING:
    from pathlib import Path

Watch = pipeline_module._MaterialisationWatch


@pytest.fixture(autouse=True)
def _default_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(Watch.ENV_VAR, raising=False)


def _force_one_materialisation(backend: DuckDBBackend) -> None:
    frame = DuckDBLazyFrame(
        backend._conn.sql("SELECT 1 AS x, 2 AS y"), backend._conn
    )
    frame.to_pandas()


class TestWatch:
    def test_reports_each_event_with_its_origin(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="shared.logger")
        backend = DuckDBBackend()
        watch = Watch().start()
        try:
            _force_one_materialisation(backend)
            watch.report("entity Tract from /data/tracts.parquet")
            watch.summary()
        finally:
            watch.stop()
            backend.close()
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warnings) == 1, caplog.text
        message = warnings[0].getMessage()
        assert message.startswith(
            "Forced materialisation during entity Tract from "
            "/data/tracts.parquet: 2 columns x 1 rows at "
        )
        assert "test_pipeline_materialisation_watch.py:" in message
        assert "process_rss=" in message
        assert "Materialisations during streaming run: count=1 rows=1" in (
            caplog.text
        )

    def test_report_only_logs_new_events(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.WARNING, logger="shared.logger")
        backend = DuckDBBackend()
        watch = Watch().start()
        try:
            _force_one_materialisation(backend)
            watch.report("first")
            watch.report("second")
            _force_one_materialisation(backend)
            watch.report("third")
        finally:
            watch.stop()
            backend.close()
        phases = [
            r.getMessage().split(" during ")[1].split(":")[0]
            for r in caplog.records
            if r.getMessage().startswith("Forced materialisation")
        ]
        assert phases == ["first", "third"]

    def test_env_opt_out_opens_no_scope_and_logs_nothing(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        monkeypatch.setenv(Watch.ENV_VAR, "0")
        caplog.set_level(logging.INFO, logger="shared.logger")
        backend = DuckDBBackend()
        watch = Watch().start()
        try:
            assert watch.log is None
            _force_one_materialisation(backend)
            watch.report("anything")
            watch.summary()
        finally:
            watch.stop()
            backend.close()
        assert "materialisation" not in caplog.text.lower()

    def test_stop_without_start_is_harmless(self) -> None:
        Watch().stop()

    def test_caps_a_flood_of_events(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.WARNING, logger="shared.logger")
        backend = DuckDBBackend()
        watch = Watch().start()
        try:
            for _ in range(Watch.MAX_EVENTS_PER_REPORT + 3):
                _force_one_materialisation(backend)
            watch.report("flood")
        finally:
            watch.stop()
            backend.close()
        forced = [
            r for r in caplog.records if r.getMessage().startswith("Forced")
        ]
        assert len(forced) == Watch.MAX_EVENTS_PER_REPORT
        assert "... and 3 more forced materialisations during flood" in (
            caplog.text
        )


def _write_pipeline(tmp_path: Path) -> Path:
    a = tmp_path / "a.parquet"
    b = tmp_path / "b.parquet"
    knows = tmp_path / "knows.parquet"
    pd.DataFrame({"id": [1, 2], "name": ["Alice", "Bob"]}).to_parquet(a)
    pd.DataFrame({"id": [1, 2], "name": ["Carol", "Dan"]}).to_parquet(b)
    pd.DataFrame({"__SOURCE__": [1, 2], "__TARGET__": [1, 2]}).to_parquet(
        knows
    )
    out = tmp_path / "out.parquet"
    cfg = tmp_path / "pipeline.yaml"
    cfg.write_text(
        f"""\
version: "1.0"
backend_engine: duckdb
relation_engine: true
sources:
  entities:
    - id: a_src
      uri: "{a}"
      entity_type: A
      id_col: id
    - id: b_src
      uri: "{b}"
      entity_type: B
      id_col: id
  relationships:
    - id: knows_src
      uri: "{knows}"
      relationship_type: KNOWS
      source_col: "__SOURCE__"
      target_col: "__TARGET__"
      source_entity_type: A
      target_entity_type: B
queries:
  - id: q_rel
    inline: "MATCH (a:A)-[:KNOWS]->(b:B) RETURN a.name AS aname, b.name AS bname"
output:
  - query_id: q_rel
    uri: "{out}"
    format: parquet
""",
    )
    return cfg


class TestStreamingRun:
    def test_run_ends_with_a_materialisation_summary(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="shared.logger")
        cfg = _write_pipeline(tmp_path)
        result = CliRunner().invoke(cli, ["run", str(cfg)])
        assert result.exit_code == 0, result.output
        summaries = [
            r.getMessage()
            for r in caplog.records
            if r.getMessage().startswith(
                "Materialisations during streaming run: count="
            )
        ]
        assert len(summaries) == 1, caplog.text
        # The ordinary streaming path must not make pandas copies at all;
        # if this ever fails, the WARNING lines above it in caplog name the
        # exact line that did.
        assert summaries[0].startswith(
            "Materialisations during streaming run: count=0 rows=0"
        ), caplog.text

    def test_env_opt_out_removes_the_summary(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setenv(Watch.ENV_VAR, "false")
        caplog.set_level(logging.INFO, logger="shared.logger")
        cfg = _write_pipeline(tmp_path)
        result = CliRunner().invoke(cli, ["run", str(cfg)])
        assert result.exit_code == 0, result.output
        assert "Materialisations during streaming run" not in caplog.text
