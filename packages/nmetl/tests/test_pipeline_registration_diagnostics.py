"""Streaming registration says what it is doing and what it costs.

Board 86bd3p5ng: five national runs OOM'd or segfaulted after one to two
and a half hours of total log silence, with no record of which source was
mid-registration and no process-level memory figure anywhere in the log.
These tests pin the three things ``_try_streaming_run`` now does about
that: a log line naming each source before it registers, the in-flight
source's name (and RSS) on the error raised when one fails, and a
heartbeat thread that logs elapsed time, the in-flight source and RSS on
a fixed period while a registration is running.
"""

from __future__ import annotations

import logging
import sys
import time
from typing import TYPE_CHECKING

import pandas as pd
import pytest
from click.testing import CliRunner
from nmetl.cli import pipeline as pipeline_module
from nmetl.nmetl_cli import cli

if TYPE_CHECKING:
    from pathlib import Path


def _write_pipeline(tmp_path: Path, *, entity_uri: str | None = None) -> Path:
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
      uri: "{entity_uri or a}"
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


class TestProcessMemory:
    def test_summary_reports_rss_and_high_water_mark_in_mib(self) -> None:
        figures = pipeline_module._process_memory()
        assert figures["hwm"] > 0
        if sys.platform == "linux":
            assert figures["rss"] > 0
            assert figures["rss"] <= figures["hwm"]
        summary = pipeline_module._process_memory_summary()
        assert "process_rss=" in summary
        assert "process_hwm=" in summary
        assert summary.endswith("MiB")


class TestRegistrationHeartbeat:
    def test_logs_the_in_flight_source_and_rss_on_its_period(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="shared.logger")
        with pipeline_module._RegistrationHeartbeat(interval=0.05) as hb:
            hb.begin("entity Tract from /data/tracts.parquet")
            time.sleep(0.3)
        beats = [
            r.getMessage()
            for r in caplog.records
            if "Registration heartbeat" in r.getMessage()
        ]
        assert beats, caplog.text
        assert (
            "registering=entity Tract from /data/tracts.parquet" in beats[-1]
        )
        assert "process_rss=" in beats[-1]
        assert "elapsed=" in beats[-1]

    def test_between_sources_is_named_as_such(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="shared.logger")
        with pipeline_module._RegistrationHeartbeat(interval=0.05) as hb:
            hb.begin("entity A from a.parquet")
            hb.end()
            time.sleep(0.2)
        assert "registering=<between sources>" in caplog.text

    def test_zero_interval_starts_no_thread(self) -> None:
        with pipeline_module._RegistrationHeartbeat(interval=0) as hb:
            assert hb._thread is None

    def test_env_var_sets_the_period_and_defaults_to_a_minute(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv(
            pipeline_module._RegistrationHeartbeat.ENV_VAR, raising=False
        )
        assert pipeline_module._RegistrationHeartbeat().interval == 60.0
        monkeypatch.setenv(
            pipeline_module._RegistrationHeartbeat.ENV_VAR, "12.5"
        )
        assert pipeline_module._RegistrationHeartbeat().interval == 12.5
        monkeypatch.setenv(
            pipeline_module._RegistrationHeartbeat.ENV_VAR, "not-a-number"
        )
        assert pipeline_module._RegistrationHeartbeat().interval == 60.0


class TestRegistrationLoop:
    def test_every_source_is_named_before_it_registers(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="shared.logger")
        cfg = _write_pipeline(tmp_path)
        result = CliRunner().invoke(cli, ["run", str(cfg)])
        assert result.exit_code == 0, result.output
        messages = [r.getMessage() for r in caplog.records]
        assert any(
            m.startswith("Registering entity A from ") for m in messages
        ), caplog.text
        assert any(
            m.startswith("Registering entity B from ") for m in messages
        ), caplog.text
        assert any(
            m.startswith("Registering relationship KNOWS from ")
            for m in messages
        ), caplog.text

    def test_failure_names_the_source_that_was_registering(
        self, tmp_path: Path
    ) -> None:
        missing = tmp_path / "does_not_exist.parquet"
        cfg = _write_pipeline(tmp_path, entity_uri=str(missing))
        result = CliRunner().invoke(cli, ["run", str(cfg)])
        assert result.exit_code != 0
        assert "Could not register a data source for streaming" in (
            result.output
        )
        assert f"(entity A from {missing})" in result.output, result.output
        assert "process_rss=" in result.output
