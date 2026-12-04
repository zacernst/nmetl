"""Pipeline management commands for nmetl CLI.

Contains the ``run``, ``validate``, and ``list-queries`` command
implementations.  Shared helpers (error formatting, config loading) are
imported from :mod:`nmetl.cli.common`.
"""

from __future__ import annotations

import os
import re
import sys
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import click

from nmetl.cli.common import (
    ErrorPolicyTracker,
    cli_error,
    get_pipeline_error_label,
    load_config,
)
from pycypher.ingestion.data_sources import SQL_SCHEMES
from pycypher.ingestion.security import mask_uri_credentials

# URI schemes that are fetched via fsspec rather than the local filesystem.
_REMOTE_SCHEMES: frozenset[str] = frozenset(
    {"s3", "gs", "gcs", "abfss", "az", "http", "https", "ftp", "sftp"}
)

_CYCLE_EVERY_ENV_VAR = "PYCYPHER_DUCKDB_CYCLE_EVERY"


def _cycle_every() -> int | None:
    """Sources per DuckDB connection cycle during streaming registration.

    ``None`` disables cycling entirely, which is the default: a streaming
    run with enough entity/relationship sources keeps every one's table
    resident on a single connection for the whole run (board 86bcqr38m /
    86bcqm58n — the national CJARS pipeline OOMs this way), but cycling buys
    nothing unless a memory budget is also set (closing a connection reclaims
    buffer-pool pages; DuckDB has nothing to evict in the first place without
    ``PYCYPHER_DUCKDB_MEMORY_LIMIT``), so this stays opt-in rather than
    defaulting on.
    """
    raw = os.environ.get(_CYCLE_EVERY_ENV_VAR, "").strip()
    if not raw:
        return None
    try:
        n = int(raw)
    except ValueError:
        return None
    return n if n > 0 else None


def _log_cycle_memory(context: Any) -> None:
    """Log DuckDB's own tracked memory usage right after a connection cycle.

    Diagnostic for board 86bcqr38m: process RSS keeps climbing across a
    streaming run even with cycling on, and it isn't yet known whether
    DuckDB's own accounting resets each cycle (pointing at something
    outside DuckDB — e.g. Python/pyarrow buffers not being released) or
    keeps climbing too (pointing at the cycle itself not reclaiming what
    it should). ``PRAGMA database_size`` reports the connection's current
    total, independent of process RSS.
    """
    from shared.logger import LOGGER

    row = context.backend.connection.execute("PRAGMA database_size").fetchone()
    memory_usage, memory_limit = row[7], row[8]
    LOGGER.info(
        "Cycled DuckDB connection; memory_usage=%s memory_limit=%s %s",
        memory_usage,
        memory_limit,
        _process_memory_summary(),
    )


def _process_memory() -> dict[str, int]:
    """Return the process's own memory figures, in MiB.

    ``rss`` is current resident set size and ``hwm`` its high-water mark
    (``VmHWM``), both from ``/proc/self/status`` where that exists; on
    other platforms only ``hwm`` is available, via ``resource``. Board
    86bd3p5ng: five national runs OOM'd while DuckDB's own accounting
    stayed trivial, so the OS-level figure is the one that matters and
    the pipeline never logged it. No new dependency.
    """
    figures: dict[str, int] = {}
    try:
        with Path("/proc/self/status").open() as status:
            for line in status:
                if line.startswith("VmRSS:"):
                    figures["rss"] = int(line.split()[1]) // 1024
                elif line.startswith("VmHWM:"):
                    figures["hwm"] = int(line.split()[1]) // 1024
    except OSError:
        pass
    if "hwm" not in figures:
        import resource

        ru_maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        # Linux reports KiB, macOS bytes.
        divisor = 1024 if sys.platform != "darwin" else 1024 * 1024
        figures["hwm"] = ru_maxrss // divisor
    return figures


def _process_memory_summary() -> str:
    figures = _process_memory()
    rss = figures.get("rss")
    rss_text = f"{rss}MiB" if rss is not None else "n/a"
    return f"process_rss={rss_text} process_hwm={figures['hwm']}MiB"


class _RegistrationHeartbeat:
    """Log elapsed time, RSS and the in-flight source while registering.

    Every crash so far was preceded by one to two and a half hours with no
    log output at all, because logging only happens *between* sources and
    the expensive step is inside one. This thread logs on a fixed period
    for as long as a registration is in flight, so a post-mortem log shows
    what was registering and how RSS moved in the minutes before the end.
    Set ``PYCYPHER_REGISTRATION_HEARTBEAT_SECONDS`` to change the period;
    ``0`` disables it.
    """

    ENV_VAR = "PYCYPHER_REGISTRATION_HEARTBEAT_SECONDS"
    DEFAULT_SECONDS = 60.0

    def __init__(self, interval: float | None = None) -> None:
        self.interval = (
            self._interval_from_env() if interval is None else interval
        )
        self.current: str | None = None
        self._started_at = time.monotonic()
        self._source_started_at = self._started_at
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    @classmethod
    def _interval_from_env(cls) -> float:
        raw = os.environ.get(cls.ENV_VAR)
        if raw is None or not raw.strip():
            return cls.DEFAULT_SECONDS
        try:
            value = float(raw)
        except ValueError:
            return cls.DEFAULT_SECONDS
        return max(value, 0.0)

    def __enter__(self) -> _RegistrationHeartbeat:
        if self.interval > 0:
            self._thread = threading.Thread(
                target=self._run, name="registration-heartbeat", daemon=True
            )
            self._thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=self.interval + 1)

    def begin(self, identity: str) -> None:
        """Record that *identity* is now the source being registered."""
        self.current = identity
        self._source_started_at = time.monotonic()

    def end(self) -> None:
        self.current = None

    def _run(self) -> None:
        from shared.logger import LOGGER

        while not self._stop.wait(self.interval):
            now = time.monotonic()
            LOGGER.info(
                "Registration heartbeat: elapsed=%.0fs registering=%s "
                "(for %.0fs) %s",
                now - self._started_at,
                self.current or "<between sources>",
                now - self._source_started_at,
                _process_memory_summary(),
            )


class _MaterialisationWatch:
    """Report every forced lazy-frame materialisation during a streaming run.

    Board 86bd08byt: a synthetic merge at production shape showed DuckDB
    freeing its memory after a wide merge while the process kept 3-5x that
    resident, and closing the connection released all of it -- yet the real
    pipeline's own note says cycling freed "~207MB, once". Whatever held
    the 11-17 GB in the crashed runs therefore survives a connection cycle,
    which means it lives on the Python side. The prime suspect is
    :class:`~pycypher.backends.duckdb_backend.DuckDBLazyFrame`: any pandas
    attribute or item access on a registered table's frame materialises
    the whole table with ``fetchdf()`` and caches it for the object's
    lifetime. The repo already counts those through
    :func:`~pycypher.backends.duckdb_backend.count_materialisations`; this
    opens that scope around the whole streaming run and logs each event
    with the ``file:line`` that forced it, so a run's log names every
    pandas copy it made.

    On by default (a forced materialisation in a streaming run is the
    out-of-core guarantee being lost, so it is worth a WARNING); set
    ``PYCYPHER_LOG_MATERIALISATIONS=0`` to disable. The stack walk runs
    once per event, so a clean run pays nothing. Not a context manager on
    purpose: ``_try_streaming_run``'s body is long and already nested, so
    the caller starts it before registration and stops it in its
    ``finally``.
    """

    ENV_VAR = "PYCYPHER_LOG_MATERIALISATIONS"
    MAX_EVENTS_PER_REPORT = 20

    def __init__(self, enabled: bool | None = None) -> None:
        self.enabled = self._enabled_from_env() if enabled is None else enabled
        self.log: Any = None
        self._scope: Any = None
        self._reported = 0

    @classmethod
    def _enabled_from_env(cls) -> bool:
        raw = os.environ.get(cls.ENV_VAR, "").strip().lower()
        return raw not in {"0", "false", "no", "off"}

    def start(self) -> _MaterialisationWatch:
        """Open the counting scope (no-op when disabled)."""
        if self.enabled and self._scope is None:
            from pycypher.backends.duckdb_backend import count_materialisations

            self._scope = count_materialisations(capture_stack=True)
            self.log = self._scope.__enter__()
        return self

    def stop(self) -> None:
        """Close the counting scope; safe to call when never started."""
        if self._scope is not None:
            self._scope.__exit__(None, None, None)
            self._scope = None

    def report(self, phase: str) -> None:
        """Log every materialisation recorded since the last report."""
        if self.log is None:
            return
        from shared.logger import LOGGER

        new = self.log.events[self._reported :]
        self._reported = len(self.log.events)
        for event in new[: self.MAX_EVENTS_PER_REPORT]:
            LOGGER.warning(
                "Forced materialisation during %s: %d columns x %d rows "
                "at %s %s",
                phase,
                len(event.columns),
                event.rows,
                event.origin or "<unknown origin>",
                _process_memory_summary(),
            )
        if len(new) > self.MAX_EVENTS_PER_REPORT:
            LOGGER.warning(
                "... and %d more forced materialisations during %s",
                len(new) - self.MAX_EVENTS_PER_REPORT,
                phase,
            )

    def summary(self) -> None:
        """Log the run's totals."""
        if self.log is None:
            return
        from shared.logger import LOGGER

        LOGGER.info(
            "Materialisations during streaming run: count=%d rows=%d %s",
            self.log.count,
            self.log.rows,
            _process_memory_summary(),
        )


def _load_query_text(source: str, config_dir: Path) -> str:
    """Load Cypher query text from a URI or relative path.

    Dispatch rules:
    * Remote URI (s3://, gs://, https://, ftp://, …) — read via fsspec.
    * ``file://`` URI — strip scheme, treat remainder as a local absolute path.
    * Bare relative path — resolve relative to *config_dir*.

    The path-traversal security check is applied only to local paths; remote
    URIs are governed by the credentials / IAM policy of the runtime environment.

    Args:
        source: The ``source`` field value from ``QueryConfig``.
        config_dir: Absolute path to the directory containing the pipeline
            config file; used to resolve relative *source* paths.

    Returns:
        The UTF-8 decoded contents of the ``.cypher`` file.

    Raises:
        FileNotFoundError: Local path does not exist.
        ValueError: Local path escapes *config_dir* (path-traversal guard).
        OSError: Permission denied or other I/O error.
    """
    parsed = urlparse(source)
    scheme = parsed.scheme.lower()

    if scheme in _REMOTE_SCHEMES:
        import fsspec  # noqa: PLC0415 — optional dep, imported lazily

        with fsspec.open(source, "r", encoding="utf-8") as fh:
            return fh.read()

    # Local path: strip file:// if present, then resolve.
    if scheme == "file":
        local_path = Path(parsed.path)
    else:
        local_path = Path(source)

    if not local_path.is_absolute():
        local_path = (config_dir / local_path).resolve()

    try:
        local_path.relative_to(config_dir.resolve())
    except ValueError:
        msg = (
            f"Query source {source!r} escapes the config directory "
            f"{config_dir}. Use an absolute URI (e.g. file:///abs/path) or "
            "keep the path within the config directory."
        )
        raise ValueError(msg) from None

    return local_path.read_text(encoding="utf-8")


# Exception types caught during query execution
_QUERY_EXEC_ERRORS: tuple[type[BaseException], ...] = (
    ValueError,
    KeyError,
    RuntimeError,
    TypeError,
    AttributeError,
    ImportError,
    MemoryError,
    RecursionError,
    OSError,
)

# Exception types caught during output writing
_OUTPUT_ERRORS: tuple[type[BaseException], ...] = (
    PermissionError,
    FileNotFoundError,
    ValueError,
    OSError,
    TypeError,
    UnicodeError,
    ImportError,
    MemoryError,
    AttributeError,
)

# Labels for each output exception type
_OUTPUT_ERROR_LABELS: dict[type[BaseException], str] = {
    PermissionError: "permission denied",
    FileNotFoundError: "output directory not found",
    ValueError: "invalid output format",
    OSError: "file system error writing to",
    TypeError: "data serialization error writing to",
    UnicodeError: "data serialization error writing to",
    ImportError: "data serialization error writing to",
    MemoryError: "data serialization error writing to",
    AttributeError: "data serialization error writing to",
}


# ---------------------------------------------------------------------------
# User-function loading (resolves PipelineConfig.functions)
# ---------------------------------------------------------------------------


def _register_user_functions(function_configs: list[Any]) -> None:
    """Import and register every callable declared under ``functions:``.

    Two YAML forms are supported (see :class:`FunctionConfig`):

    * ``callable: "pkg.mod.fn"`` — register one function.
    * ``module: "pkg.mod"`` with ``names: [...]`` or ``names: "*"`` — register
      a list of functions, or every public ``def``-defined callable in that
      module.

    Each callable is wrapped row-wise via
    :func:`pycypher.scalar_functions.user_functions.register_user_function`,
    so users can write plain scalar Python (one value in, one value out).
    Failures (bad import path, missing attribute) raise :class:`ImportError`
    or :class:`AttributeError` and are surfaced via :func:`cli_error`.
    """
    if not function_configs:
        return

    import importlib
    import inspect

    from pycypher.scalar_functions.user_functions import (
        register_user_function,
    )

    n = len(function_configs)
    click.echo(f"Registering user-defined functions from {n} entry/entries …")

    for cfg in function_configs:
        if cfg.callable:
            mod_path, _, attr = cfg.callable.rpartition(".")
            if not mod_path:
                cli_error(
                    f"functions.callable {cfg.callable!r} is not a dotted path",
                )
            try:
                module = importlib.import_module(mod_path)
            except ImportError as exc:
                cli_error(
                    f"failed to import module {mod_path!r} for "
                    f"functions.callable={cfg.callable!r}: {exc}",
                )
            if not hasattr(module, attr):
                cli_error(
                    f"module {mod_path!r} has no attribute {attr!r} "
                    f"(functions.callable={cfg.callable!r})",
                )
            func = getattr(module, attr)
            if not callable(func):
                cli_error(
                    f"functions.callable={cfg.callable!r} resolved to a "
                    f"non-callable object of type {type(func).__name__}",
                )
            register_user_function(func)
            click.echo(f"  registered {cfg.callable}")
            continue

        # Module + names form.
        try:
            module = importlib.import_module(cfg.module)
        except ImportError as exc:
            cli_error(
                f"failed to import module {cfg.module!r}: {exc}",
            )

        if cfg.names == "*":
            # Every public, non-underscore function *defined in* this module
            # (skip re-exports from other modules).
            names_to_register = [
                name
                for name, obj in inspect.getmembers(module, inspect.isfunction)
                if not name.startswith("_")
                and getattr(obj, "__module__", None) == module.__name__
            ]
        else:
            assert isinstance(cfg.names, list)  # check_exclusive_forms guards
            names_to_register = list(cfg.names)

        for name in names_to_register:
            if not hasattr(module, name):
                cli_error(
                    f"module {cfg.module!r} has no attribute {name!r}",
                )
            func = getattr(module, name)
            if not callable(func):
                cli_error(
                    f"{cfg.module}.{name} is not callable "
                    f"(got {type(func).__name__})",
                )
            register_user_function(func)
            click.echo(f"  registered {cfg.module}.{name}")


def _reorder_queries_by_dependency(
    queries: list[Any],
    config_dir: Path,
) -> list[Any]:
    """Return *queries* sorted to respect inferred query-to-query dependencies.

    Builds a :class:`~pycypher.multi_query_analyzer.QueryDependencyAnalyzer`
    over the queries' Cypher text (loaded from ``inline:`` or ``source:``)
    and returns the topological-sort order.

    If a query has no usable Cypher text (e.g. a remote ``source:`` we
    cannot fetch here) it is appended in original position.  If dependency
    analysis raises for any reason — parse error, cycle, etc. — we fall
    back to the original YAML order so this helper never makes things
    worse than they were before the call.
    """
    if len(queries) <= 1:
        return queries

    pairs: list[tuple[str, str]] = []
    unparseable: list[Any] = []
    for q in queries:
        cypher = q.inline or ""
        if not cypher and q.source:
            try:
                cypher = _load_query_text(q.source, config_dir)
            except (
                OSError,
                ValueError,
                UnicodeDecodeError,
            ):
                cypher = ""
        if cypher:
            pairs.append((q.id, cypher))
        else:
            unparseable.append(q)

    if not pairs:
        return queries

    try:
        from pycypher.multi_query_analyzer import QueryDependencyAnalyzer

        graph = QueryDependencyAnalyzer().analyze(pairs)
        sorted_ids = [n.query_id for n in graph.topological_sort()]
    except Exception:  # noqa: BLE001 — fall back to YAML order on any failure
        return queries

    by_id = {q.id: q for q in queries}
    return [by_id[qid] for qid in sorted_ids if qid in by_id] + unparseable


# ---------------------------------------------------------------------------
# Dry-run pre-flight validation
# ---------------------------------------------------------------------------


def dry_run_validate(
    cfg: Any,
    queries: list[Any],
    config_path: Path,
    *,
    verbose: bool = False,
) -> None:
    """Comprehensive pre-flight validation without loading data or executing.

    Checks:
    1. Source file paths exist and are readable.
    2. Query source files exist and contain parseable Cypher.
    3. Output directories are writable.
    4. Output query_id references point to valid queries.
    5. Unresolved environment variable placeholders.
    """
    config_dir = config_path.parent.resolve()
    errors: list[str] = []
    warnings: list[str] = []

    click.echo("Dry run — pre-flight validation:")

    # --- 1. Source file accessibility ---
    click.echo("\n  Sources:")
    all_sources = [
        *((s, "entity", s.entity_type) for s in cfg.sources.entities),
        *(
            (s, "relationship", s.relationship_type)
            for s in cfg.sources.relationships
        ),
    ]
    for src, kind, label in all_sources:
        uri = src.uri
        masked = mask_uri_credentials(uri)
        parsed = urlparse(uri)
        scheme = parsed.scheme.lower() if parsed.scheme else ""
        if scheme in SQL_SCHEMES or scheme in (
            "http",
            "https",
            "s3",
            "gs",
            "abfss",
        ):
            click.echo(
                f"    [{src.id}] {kind} {label} ← {masked}  (remote, skipped)"
            )
            continue

        file_path = (
            Path(uri.replace("file://", "")) if scheme == "file" else Path(uri)
        )
        if not file_path.is_absolute():
            file_path = (config_dir / file_path).resolve()

        if file_path.exists():
            click.echo(f"    [{src.id}] {kind} {label} ← {masked}  OK")
        else:
            msg = f"Source [{src.id}] file not found: {masked}"
            errors.append(msg)
            click.echo(f"    [{src.id}] {kind} {label} ← {masked}  MISSING")

    # --- 2. Query parsing ---
    click.echo("\n  Queries:")
    query_ids_defined = {q.id for q in cfg.queries}
    for q in queries:
        try:
            if q.inline is not None:
                query_text = q.inline
            elif q.source is not None:
                try:
                    query_text = _load_query_text(q.source, config_dir)
                except FileNotFoundError:
                    msg = f"Query [{q.id}] source file not found: {q.source}"
                    errors.append(msg)
                    click.echo(f"    [{q.id}]  FILE MISSING: {q.source}")
                    continue
            else:
                msg = f"Query [{q.id}] has neither 'inline' nor 'source'."
                errors.append(msg)
                click.echo(f"    [{q.id}]  NO SOURCE")
                continue

            from pycypher.grammar_parser import GrammarParser

            parser = GrammarParser()
            parser.parse(query_text)
            desc = f"  {q.description}" if q.description else ""
            src_label = q.source if q.source else "inline"
            click.echo(f"    [{q.id}] ({src_label}){desc}  OK")

        except Exception as exc:  # noqa: BLE001 — CLI: display parse error to user
            from pycypher.exceptions import sanitize_error_message

            msg = f"Query [{q.id}] parse error: {sanitize_error_message(exc)}"
            errors.append(msg)
            click.echo(
                f"    [{q.id}]  PARSE ERROR: {sanitize_error_message(exc)}"
            )

    # --- 3. Output validation ---
    if cfg.output:
        click.echo("\n  Outputs:")
        for out in cfg.output:
            if out.query_id not in query_ids_defined:
                msg = f"Output references unknown query_id: {out.query_id!r}"
                errors.append(msg)
                click.echo(
                    f"    query:{out.query_id} → {out.uri}  INVALID QUERY REF"
                )
                continue

            out_uri = out.uri
            parsed_out = urlparse(out_uri)
            out_scheme = parsed_out.scheme.lower() if parsed_out.scheme else ""
            if out_scheme in ("s3", "gs", "abfss", "http", "https"):
                click.echo(
                    f"    query:{out.query_id} → {out.uri}  (remote, skipped)"
                )
                continue

            out_path = (
                Path(out_uri.replace("file://", ""))
                if out_scheme == "file"
                else Path(out_uri)
            )
            if not out_path.is_absolute():
                out_path = (config_dir / out_path).resolve()
            out_dir = out_path.parent
            if out_dir.exists() and os.access(out_dir, os.W_OK):
                click.echo(f"    query:{out.query_id} → {out.uri}  OK")
            elif not out_dir.exists():
                msg = f"Output directory does not exist: {out_dir}"
                warnings.append(msg)
                click.echo(
                    f"    query:{out.query_id} → {out.uri}  DIR MISSING (will be created)"
                )
            else:
                msg = f"Output directory not writable: {out_dir}"
                errors.append(msg)
                click.echo(
                    f"    query:{out.query_id} → {out.uri}  NOT WRITABLE"
                )

    # --- 4. Unresolved env vars ---
    _ENV_PATTERN = re.compile(r"\$\{[A-Za-z_][A-Za-z0-9_]*\}")
    raw_yaml = config_path.read_text(encoding="utf-8")
    unresolved = sorted(set(_ENV_PATTERN.findall(raw_yaml)))
    if unresolved:
        click.echo(
            f"\n  Unresolved environment variables: {', '.join(unresolved)}"
        )
        for var in unresolved:
            warnings.append(f"Unresolved env var: {var}")

    # --- Summary ---
    click.echo("")
    if errors:
        click.echo(
            f"FAILED: {len(errors)} error(s), {len(warnings)} warning(s)"
        )
        for e in errors:
            click.echo(f"  ERROR: {e}", err=True)
        for w in warnings:
            click.echo(f"  WARN:  {w}", err=True)
        sys.exit(1)

    if warnings:
        click.echo(f"PASSED with {len(warnings)} warning(s)")
        for w in warnings:
            click.echo(f"  WARN:  {w}", err=True)
    else:
        click.echo("PASSED: all pre-flight checks OK")

    click.echo("No data loaded. No queries executed.")


# ---------------------------------------------------------------------------
# run sub-command (implementation)
# ---------------------------------------------------------------------------


def _close_context(context: Any) -> None:
    """Best-effort close of a context's backend connection."""
    backend = getattr(context, "backend", None)
    close = getattr(backend, "close", None)
    if callable(close):
        close()


def _delete_scratch_database(scratch_path: str) -> None:
    """Best-effort removal of a run's scratch DuckDB file (and WAL sidecar).

    Called from a ``finally`` block so the scratch file never outlives the
    run regardless of success or failure (see docs/duckdb_full_parity_design.md,
    "Crash cleanup" — graceful-failure case; the hard-crash case is covered
    separately by :func:`~pycypher.backends.duckdb_backend.sweep_orphaned_scratch_databases`).
    """
    from shared.logger import LOGGER

    for path in (scratch_path, f"{scratch_path}.wal"):
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
        except OSError:
            LOGGER.warning(
                "Failed to remove scratch database file %s; skipping",
                path,
                exc_info=True,
            )


def _note_in_memory_path(reason: str) -> bool:
    """Say, visibly, that this run is using the in-memory engine and why.

    Only reached when out-of-core streaming was never requested (the
    relation engine is off). With the engine *on* there is no fallback:
    a query the engine cannot run is a per-query error (see
    :func:`_try_streaming_run`). Always returns ``False`` so call sites can
    write ``return _note_in_memory_path(...)``.
    """
    from shared.logger import LOGGER

    message = (
        f"Running on the in-memory engine: {reason}. This may exceed "
        "available memory on large datasets."
    )
    click.echo(message, err=True)
    LOGGER.warning(message)
    return False


def _classify_streaming_query(
    q: Any,
    context: Any,
    pipeline_config: Any,
    config_dir: Path,
) -> tuple[str | None, str | None, str | None, list[Any]]:
    """Classify one query for the out-of-core streaming pre-check.

    Returns ``(reason, text, mutation_kind, sinks)``. *reason* is ``None``
    when the query translates — either as a mutation (*mutation_kind* set,
    see :func:`~pycypher.relation_engine.is_relation_mutation_eligible`) or
    as a read (*sinks* may be empty: the read is still executed for any
    side effects it carries, and its result discarded) — otherwise
    *reason* names the unsupported construct, which
    :func:`_try_streaming_run` reports through the per-query error policy.

    Shared with the coverage-auditing test so it classifies every query in
    a config with exactly this logic — see
    the FastOpenData streaming-qualification plan (private repository), Phase 3.
    """
    from pycypher.ast_converter import ASTConverter
    from pycypher.plan.report import UNSUPPORTED, classify
    from pycypher.relation_engine import is_relation_mutation_eligible

    if q.inline is not None:
        text = q.inline
    elif q.source is not None:
        text = _load_query_text(q.source, config_dir)
    else:
        return (
            f"query '{q.id}' has neither inline text nor a source file",
            None,
            None,
            [],
        )

    ast = ASTConverter.from_cypher(text)
    status, construct = classify(ast, context)
    if status == UNSUPPORTED:
        reason = (
            f"query '{q.id}' uses a construct the out-of-core relation "
            f"engine does not support: {construct}"
        )
        return reason, text, None, []
    mutation_kind = is_relation_mutation_eligible(ast, context)
    if mutation_kind is not None:
        return None, text, mutation_kind, []
    sinks = [o for o in pipeline_config.output if o.query_id == q.id]
    return None, text, None, sinks


def _try_streaming_run(
    pipeline_config: Any,
    queries: list[Any],
    config: Path,
    on_error: str | None,
    verbose: bool,
) -> bool:
    """Run the pipeline via the out-of-core streaming path when it qualifies.

    Returns ``True`` if the run went through the streaming path (caller
    should stop), or ``False`` if streaming was never requested — the
    backend is not ``duckdb`` or the relation engine is off — in which
    case the caller runs the in-memory path.

    Once streaming is requested there is no fallback (generalisation plan,
    Phase 5): a query the relation engine cannot translate is reported as
    a per-query error naming the unsupported construct, under the same
    ``--on-error`` policy as any other query failure, and a source that
    fails to register is a hard error. Mutations run as they are
    classified (a later query may read a property an earlier ``SET``
    creates); reads stream to their sinks afterwards, and a read with no
    sink is executed for its side effects and discarded.
    """
    if pipeline_config.backend_engine != "duckdb":
        return False

    from pycypher.ast_converter import ASTConverter
    from pycypher.backends.duckdb_backend import (
        DuckDBBackend,
        create_scratch_database_path,
        sweep_orphaned_scratch_databases,
    )
    from pycypher.ingestion.context_builder import ContextBuilder
    from pycypher.ingestion.data_sources import (
        FileDataSource,
        compute_repeated_file_format_sqls,
        data_source_from_uri,
    )
    from pycypher.relation_engine import (
        bridge_user_functions,
        cycle_streaming_connection,
        execute_relation_mutation,
        execute_relation_query,
        register_streaming_relationship,
        register_streaming_source,
        relation_engine_enabled,
    )
    from pycypher.star import Star

    # Disk hygiene only (see docs/duckdb_full_parity_design.md, "Crash
    # cleanup") — removes scratch files orphaned by a hard-killed prior run
    # before this run creates its own.
    sweep_orphaned_scratch_databases()
    scratch_path = create_scratch_database_path()
    context = ContextBuilder().build(
        backend=DuckDBBackend(database_path=scratch_path),
        instrument=verbose,
    )
    # Board 86bd08byt: started just before registration, stopped in the
    # ``finally`` below, so every forced pandas copy made during the run is
    # logged with the line that made it.
    watch = _MaterialisationWatch()
    try:
        context.set_relation_engine_enabled(pipeline_config.relation_engine)
        if not relation_engine_enabled(context):
            return _note_in_memory_path(
                "backend_engine is 'duckdb' but the relation engine is not "
                "enabled (set relation_engine: true in the pipeline config, "
                "or the PYCYPHER_DUCKDB_RELATION_ENGINE environment variable)"
            )

        from shared.logger import LOGGER

        if verbose:
            LOGGER.info(
                "Backend: %s (out-of-core streaming)", context.backend_name
            )

        # Register user functions into the registry, then bridge the annotated
        # ones onto the connection so eligible queries can call them out-of-core.
        _register_user_functions(pipeline_config.functions)
        bridge_user_functions(context)

        config_dir = config.parent
        n_queries = len(queries)
        plan: list[tuple[int, Any, str, list[Any]]] = []
        tracker = ErrorPolicyTracker((on_error or "fail").lower())
        stream_errors = _QUERY_EXEC_ERRORS + _OUTPUT_ERRORS
        cycle_every = _cycle_every()
        sources_since_cycle = 0
        # Precomputed once, up front: _cached_raw_scan's permanent cache
        # table is only worth its cost for a source whose raw read is
        # genuinely declared more than once in this config (86bd3qemd) —
        # everything else gets a direct, lazy read with no table left
        # behind in the catalog.
        repeated_format_sqls = compute_repeated_file_format_sqls(
            pipeline_config,
        )
        # Board 86bd3p5ng: name every source before it registers, keep the
        # name on the error if it fails, and heartbeat while it runs, so a
        # crash log says which source died and how RSS moved beforehand.
        registering: str | None = None
        watch.start()
        try:
            with _RegistrationHeartbeat() as heartbeat:
                for entity_src in pipeline_config.sources.entities:
                    registering = (
                        f"entity {entity_src.entity_type} "
                        f"from {mask_uri_credentials(entity_src.uri)}"
                    )
                    LOGGER.info("Registering %s", registering)
                    heartbeat.begin(registering)
                    ds = data_source_from_uri(
                        entity_src.uri,
                        query=entity_src.query,
                        schema_hints=entity_src.schema_hints,
                    )
                    if isinstance(ds, FileDataSource):
                        ds.mark_repeated_format_sqls(repeated_format_sqls)
                    register_streaming_source(
                        context,
                        entity_src.entity_type,
                        ds,
                        id_col=entity_src.id_col,
                    )
                    heartbeat.end()
                    watch.report(registering or "source registration")
                    registering = None
                    sources_since_cycle += 1
                    if cycle_every and sources_since_cycle >= cycle_every:
                        cycle_streaming_connection(context)
                        sources_since_cycle = 0
                        if verbose:
                            _log_cycle_memory(context)

                for rel_src in pipeline_config.sources.relationships:
                    registering = (
                        f"relationship {rel_src.relationship_type} "
                        f"from {mask_uri_credentials(rel_src.uri)}"
                    )
                    LOGGER.info("Registering %s", registering)
                    heartbeat.begin(registering)
                    rel_ds = data_source_from_uri(
                        rel_src.uri,
                        query=rel_src.query,
                        schema_hints=rel_src.schema_hints,
                    )
                    if isinstance(rel_ds, FileDataSource):
                        rel_ds.mark_repeated_format_sqls(repeated_format_sqls)
                    register_streaming_relationship(
                        context,
                        rel_src.relationship_type,
                        rel_ds,
                        source_col=rel_src.source_col,
                        target_col=rel_src.target_col,
                        id_col=rel_src.id_col,
                        allow_multi_edges=rel_src.allow_multi_edges,
                        source_entity_type=rel_src.source_entity_type,
                        target_entity_type=rel_src.target_entity_type,
                    )
                    heartbeat.end()
                    watch.report(registering or "source registration")
                    registering = None
                    sources_since_cycle += 1
                    if cycle_every and sources_since_cycle >= cycle_every:
                        cycle_streaming_connection(context)
                        sources_since_cycle = 0
                        if verbose:
                            _log_cycle_memory(context)

        except Exception as exc:  # noqa: BLE001 — any registration failure is fatal: there is no in-memory fallback once streaming is requested
            where = f" ({registering})" if registering else ""
            raise click.ClickException(
                f"Could not register a data source for streaming{where}: "
                f"{exc} [{_process_memory_summary()}]"
            ) from exc

        click.echo(f"Streaming {n_queries} query/queries (out-of-core) …")
        # Mutations execute here, interleaved with classification
        # (Phase 3b — the FastOpenData streaming-qualification plan (private repository)),
        # rather than deferred to a second pass: a later query may read a
        # property this mutation's SET creates fresh, and needs it to
        # already exist when *its own* translation is checked below.
        # `queries` is already dependency-sorted by
        # `_reorder_queries_by_dependency` (property-level produces/
        # consumes, computed before this function is called), so by the
        # time a consumer is reached here its producer has already run.
        for qi, q in enumerate(queries, 1):
            reason, text, mutation_kind, sinks = _classify_streaming_query(
                q, context, pipeline_config, config_dir
            )
            if reason is not None:
                tracker.handle(reason)
                continue
            if mutation_kind is not None:
                try:
                    execute_relation_mutation(
                        ASTConverter.from_cypher(text),
                        context,
                        mutation_kind,
                    )
                    click.echo(
                        f"  [{qi}/{n_queries}] query [{q.id}] ({mutation_kind})"
                    )
                    watch.report(f"query [{q.id}] ({mutation_kind})")
                except stream_errors as exc:
                    label = get_pipeline_error_label(exc)
                    tracker.handle(f"query [{q.id}] {label}: {exc}")
                continue
            if not sinks:
                try:
                    execute_relation_query(
                        ASTConverter.from_cypher(text),
                        context,
                        materialize=False,
                    )
                    click.echo(
                        f"  [{qi}/{n_queries}] query [{q.id}] "
                        "(no output sink; executed, result discarded)"
                    )
                    watch.report(f"query [{q.id}] (no sink)")
                except stream_errors as exc:
                    label = get_pipeline_error_label(exc)
                    tracker.handle(f"query [{q.id}] {label}: {exc}")
                continue
            plan.append((qi, q, text, sinks))

        star = Star(context=context)
        for qi, q, text, sinks in plan:
            for si, sink in enumerate(sinks, 1):
                try:
                    star.stream_query_to_uri(text, sink.uri, sink.format)
                    click.echo(
                        f"  [{qi}/{n_queries}] query [{q.id}]"
                        f" output {si}/{len(sinks)}"
                        f" -> {mask_uri_credentials(sink.uri)}",
                    )
                    watch.report(f"query [{q.id}] output {si}/{len(sinks)}")
                except stream_errors as exc:
                    label = get_pipeline_error_label(exc)
                    tracker.handle(
                        f"query [{q.id}] {label}: {exc}",
                    )

        if tracker.failed and tracker.policy == "warn":
            click.echo(
                "Pipeline completed with warnings.  "
                "One or more queries failed (see above).",
                err=True,
            )
        watch.summary()
        click.echo("Done.")
        return True
    finally:
        watch.stop()
        # Graceful-failure crash cleanup (see docs/duckdb_full_parity_design.md,
        # "Crash cleanup"): runs on every exit path — success, an early
        # ineligibility return, or an unhandled exception — so the scratch
        # database never outlives this run.
        _close_context(context)
        _delete_scratch_database(scratch_path)


def run_impl(
    config: Path,
    dry_run: bool,
    query_ids: tuple[str, ...],
    output_dir: Path | None,
    on_error: str | None,
    verbose: bool,
) -> None:
    """Implementation of the ``run`` command.

    Separated from the Click decorator so ``nmetl_cli.py`` can re-export it
    for backward compatibility.
    """
    import logging

    from shared.logger import LOGGER

    if verbose:
        LOGGER.setLevel(logging.DEBUG)

    LOGGER.info("Loading config: %s", config)

    pipeline_config = load_config(config, verbose=verbose)

    project_name = (
        pipeline_config.project.name
        if pipeline_config.project
        else "(unnamed)"
    )
    LOGGER.info("Project: %s", project_name)
    n_entity = len(pipeline_config.sources.entities)
    n_rel = len(pipeline_config.sources.relationships)
    LOGGER.info("Sources: %d entity, %d relationship", n_entity, n_rel)
    LOGGER.info("Queries: %d", len(pipeline_config.queries))

    # Filter to requested queries (if --query-id was used)
    queries = pipeline_config.queries
    if query_ids:
        requested = set(query_ids)
        queries = [q for q in queries if q.id in requested]
        unknown = requested - {q.id for q in pipeline_config.queries}
        if unknown:
            click.echo(
                f"Warning: unknown query IDs: {', '.join(sorted(unknown))}",
                err=True,
            )

    # Reorder queries to respect inferred dependencies (entity-type and
    # property-level produces/consumes overlap).  Falls back to YAML order
    # if any query fails to parse, so a single broken query doesn't take
    # the whole pipeline down before we reach its own error handler.
    queries = _reorder_queries_by_dependency(queries, config.parent.resolve())

    if dry_run:
        dry_run_validate(pipeline_config, queries, config, verbose=verbose)
        return

    # -------------------------------------------------------------------
    # Out-of-core streaming fast path (opt-in).  When enabled and the whole
    # run requests it (duckdb backend, relation engine enabled), stream
    # each query file -> relation -> sink via DuckDB COPY without loading
    # sources into memory. Only when streaming was never requested do we
    # fall through to the in-memory path below.
    # -------------------------------------------------------------------
    if _try_streaming_run(pipeline_config, queries, config, on_error, verbose):
        return

    # -------------------------------------------------------------------
    # Build execution context from config sources
    # -------------------------------------------------------------------
    from pycypher.ingestion.context_builder import ContextBuilder
    from pycypher.ingestion.output_writer import write_dataframe_to_uri
    from pycypher.star import Star

    n_entity = len(pipeline_config.sources.entities)
    n_rel = len(pipeline_config.sources.relationships)
    n_sources = n_entity + n_rel
    click.echo(f"Loading {n_sources} data source(s) …")

    try:
        builder = ContextBuilder()
        for i, entity_src in enumerate(pipeline_config.sources.entities, 1):
            click.echo(
                f"  [{i}/{n_sources}] entity {entity_src.entity_type}"
                f" <- {mask_uri_credentials(entity_src.uri)}",
            )
            builder.add_entity(
                entity_src.entity_type,
                entity_src.uri,
                id_col=entity_src.id_col,
                query=entity_src.query,
                schema_hints=entity_src.schema_hints,
            )
        for j, rel_src in enumerate(pipeline_config.sources.relationships, 1):
            click.echo(
                f"  [{n_entity + j}/{n_sources}] relationship"
                f" {rel_src.relationship_type}"
                f" <- {mask_uri_credentials(rel_src.uri)}",
            )
            builder.add_relationship(
                rel_src.relationship_type,
                rel_src.uri,
                source_col=rel_src.source_col,
                target_col=rel_src.target_col,
                id_col=rel_src.id_col,
                query=rel_src.query,
                allow_multi_edges=rel_src.allow_multi_edges,
                schema_hints=rel_src.schema_hints,
            )
        context = builder.build(
            backend=pipeline_config.backend_engine,
            instrument=verbose,
        )
    except FileNotFoundError as exc:
        cli_error(f"data source file not found: {exc}")
    except PermissionError as exc:
        cli_error(f"permission denied accessing data source: {exc}")
    except ValueError as exc:
        cli_error(f"invalid data source format or configuration: {exc}")
    except OSError as exc:
        cli_error(f"file system error loading data sources: {exc}")

    LOGGER.info("Backend: %s", context.backend_name)

    # Register user-defined Cypher functions before any query runs.
    _register_user_functions(pipeline_config.functions)

    star = Star(context=context)
    config_dir = config.parent

    # -------------------------------------------------------------------
    # Execute each query and write results to output sinks
    # -------------------------------------------------------------------
    tracker = ErrorPolicyTracker((on_error or "fail").lower())

    n_queries = len(queries)
    click.echo(f"Executing {n_queries} query/queries …")
    pipeline_start = time.monotonic()

    for qi, q in enumerate(queries, 1):
        click.echo(f"  [{qi}/{n_queries}] query [{q.id}] …")

        # --- Phase: load query text ---
        phase_start = time.monotonic()
        try:
            if q.inline is not None:
                query_text = q.inline
            elif q.source is not None:
                query_text = _load_query_text(q.source, config_dir)
            else:
                msg = f"Query {q.id!r} has neither 'inline' nor 'source'."
                raise ValueError(msg)
        except (
            ValueError,
            FileNotFoundError,
            PermissionError,
            UnicodeDecodeError,
            OSError,
        ) as exc:
            LOGGER.info(
                "query [%s] load failed after %.1fms: %s",
                q.id,
                (time.monotonic() - phase_start) * 1000,
                exc,
            )
            if tracker.handle(f"could not load query {q.id!r}: {exc}"):
                continue

        load_ms = (time.monotonic() - phase_start) * 1000
        LOGGER.info("query [%s] loaded in %.1fms", q.id, load_ms)

        # --- Phase: execute query ---
        phase_start = time.monotonic()
        try:
            result_df = star.execute_query(query_text)
        except _QUERY_EXEC_ERRORS as exc:
            exec_ms = (time.monotonic() - phase_start) * 1000
            label = get_pipeline_error_label(exc)
            LOGGER.info(
                "query [%s] execution failed after %.1fms (%s): %s",
                q.id,
                exec_ms,
                label,
                exc,
            )
            if tracker.handle(f"query [{q.id}] {label}: {exc}"):
                continue

        exec_ms = (time.monotonic() - phase_start) * 1000
        n_result_rows = len(result_df) if result_df is not None else 0
        LOGGER.info(
            "query [%s] executed in %.1fms (%d rows)",
            q.id,
            exec_ms,
            n_result_rows,
        )

        # --- Phase: write outputs ---
        sinks = [o for o in pipeline_config.output if o.query_id == q.id]
        for si, sink in enumerate(sinks, 1):
            sink_start = time.monotonic()
            try:
                write_dataframe_to_uri(result_df, sink.uri, sink.format)
                n_rows = len(result_df) if result_df is not None else 0
                sink_ms = (time.monotonic() - sink_start) * 1000
                click.echo(
                    f"    output [{si}/{len(sinks)}]"
                    f" {n_rows} row(s)"
                    f" -> {mask_uri_credentials(sink.uri)}",
                )
                LOGGER.info(
                    "query [%s] output %d/%d written in %.1fms (%d rows -> %s)",
                    q.id,
                    si,
                    len(sinks),
                    sink_ms,
                    n_rows,
                    mask_uri_credentials(sink.uri),
                )
            except _OUTPUT_ERRORS as exc:
                sink_ms = (time.monotonic() - sink_start) * 1000
                label = _OUTPUT_ERROR_LABELS.get(type(exc), "error writing to")
                LOGGER.info(
                    "query [%s] output %d/%d failed after %.1fms: %s",
                    q.id,
                    si,
                    len(sinks),
                    sink_ms,
                    exc,
                )
                tracker.handle(
                    f"query [{q.id}] {label} {mask_uri_credentials(sink.uri)!r}: {exc}",
                )

    pipeline_ms = (time.monotonic() - pipeline_start) * 1000

    # Release backend resources (e.g. the DuckDB in-memory connection) rather
    # than relying on ``__del__`` timing at interpreter shutdown.
    backend_close = getattr(context.backend, "close", None)
    if callable(backend_close):
        backend_close()

    if tracker.failed and tracker.policy == "warn":
        click.echo(
            "Pipeline completed with warnings.  "
            "One or more queries failed (see above).",
            err=True,
        )

    LOGGER.info("Pipeline completed in %.1fms", pipeline_ms)
    click.echo("Done.")


# ---------------------------------------------------------------------------
# validate sub-command (implementation)
# ---------------------------------------------------------------------------


def validate_impl(config: Path, verbose: bool) -> None:
    """Implementation of the ``validate`` command."""
    cfg = load_config(config, verbose=verbose)

    click.echo(f"Config is valid: {config}")

    if verbose:
        project_name = cfg.project.name if cfg.project else "(unnamed)"
        click.echo(f"\nProject:  {project_name}")
        if cfg.project and cfg.project.description:
            click.echo(f"          {cfg.project.description}")

        click.echo(f"\nVersion:  {cfg.version}")

        if cfg.sources.entities:
            click.echo(f"\nEntity sources ({len(cfg.sources.entities)}):")
            for src in cfg.sources.entities:
                click.echo(
                    f"  [{src.id}]  {src.entity_type}  ← {mask_uri_credentials(src.uri)}"
                )

        if cfg.sources.relationships:
            click.echo(
                f"\nRelationship sources ({len(cfg.sources.relationships)}):",
            )
            for src in cfg.sources.relationships:
                click.echo(
                    f"  [{src.id}]  {src.relationship_type}  ← {mask_uri_credentials(src.uri)}",
                )

        if cfg.queries:
            click.echo(f"\nQueries ({len(cfg.queries)}):")
            for q in cfg.queries:
                desc = f"  {q.description}" if q.description else ""
                src_label = q.source if q.source else "inline"
                click.echo(f"  [{q.id}] ({src_label}){desc}")

        if cfg.output:
            click.echo(f"\nOutputs ({len(cfg.output)}):")
            for out in cfg.output:
                fmt = f" [{out.format}]" if out.format else ""
                click.echo(
                    f"  query:{out.query_id} → {out.uri}{fmt}",
                )

        if cfg.functions:
            click.echo(f"\nFunctions ({len(cfg.functions)}):")
            for fn in cfg.functions:
                if fn.callable:
                    click.echo(f"  callable: {fn.callable}")
                else:
                    names = fn.names if fn.names != "*" else "(all)"
                    click.echo(f"  module: {fn.module}  names: {names}")


# ---------------------------------------------------------------------------
# list-queries sub-command (implementation)
# ---------------------------------------------------------------------------


def list_queries_impl(config: Path, *, deps: bool) -> None:
    """Implementation of the ``list-queries`` command."""
    cfg = load_config(config)
    config_dir = config.parent.resolve()

    if not cfg.queries:
        click.echo("No queries defined in config.")
        return

    if not deps:
        for q in cfg.queries:
            desc = f"  — {q.description}" if q.description else ""
            src = f"(file: {q.source})" if q.source else "(inline)"
            click.echo(f"{q.id:30s} {src}{desc}")
        return

    # Dependency analysis mode
    from pycypher.multi_query_analyzer import QueryDependencyAnalyzer

    analyzer = QueryDependencyAnalyzer()
    query_pairs: list[tuple[str, str]] = []
    for q in cfg.queries:
        cypher = q.inline or ""
        if q.source and not cypher:
            try:
                cypher = _load_query_text(q.source, config_dir)
            except OSError:
                cypher = ""
        if cypher:
            query_pairs.append((q.id, cypher))

    if not query_pairs:
        click.echo("No parseable queries found.")
        return

    try:
        graph = analyzer.analyze(query_pairs)
        sorted_nodes = graph.topological_sort()
    except Exception as exc:  # noqa: BLE001 — CLI: display analysis error to user
        from shared.logger import LOGGER as _logger

        _logger.warning("Dependency analysis failed: %s", exc, exc_info=True)
        click.echo(f"Dependency analysis failed: {exc}")
        return

    click.echo("\nQuery Dependency Analysis\n")
    for node in sorted_nodes:
        desc_q = next(
            (q for q in cfg.queries if q.id == node.query_id),
            None,
        )
        desc = (
            f"  — {desc_q.description}"
            if desc_q and desc_q.description
            else ""
        )
        produces = ", ".join(sorted(node.produces)) or "(none)"
        consumes = ", ".join(sorted(node.consumes)) or "(none)"
        dep_ids = ", ".join(sorted(node.dependencies)) or "(none)"
        click.echo(f"  {node.query_id}{desc}")
        click.echo(f"    produces: {produces}")
        click.echo(f"    consumes: {consumes}")
        click.echo(f"    depends on: {dep_ids}")
        click.echo()

    click.echo(
        f"Execution order: {' → '.join(n.query_id for n in sorted_nodes)}",
    )


# ---------------------------------------------------------------------------
# Click command wrappers
# ---------------------------------------------------------------------------


@click.command()
@click.argument("config", type=click.Path(exists=True, path_type=Path))
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help=(
        "Parse and validate the config and list queries in dependency order, "
        "but do not load any data or execute any queries."
    ),
)
@click.option(
    "--query-id",
    "query_ids",
    multiple=True,
    metavar="ID",
    help=(
        "Run only the queries with these IDs.  May be repeated to select "
        "multiple queries.  Defaults to all queries in the config."
    ),
)
@click.option(
    "--output-dir",
    type=click.Path(file_okay=False, path_type=Path),
    default=None,
    help=(
        "Override the output directory for all sinks.  Relative paths in "
        "the config file are resolved from this directory instead of the "
        "directory containing the config file."
    ),
)
@click.option(
    "--on-error",
    type=click.Choice(["fail", "warn", "skip"], case_sensitive=False),
    default=None,
    help=(
        "Override the error-handling policy defined in the config.  "
        "'fail' aborts immediately, 'warn' logs and continues, "
        "'skip' silently continues."
    ),
)
@click.option(
    "--verbose",
    "-v",
    is_flag=True,
    default=False,
    help="Enable verbose logging output.",
)
def run(
    config: Path,
    dry_run: bool,
    query_ids: tuple[str, ...],
    output_dir: Path | None,
    on_error: str | None,
    verbose: bool,
) -> None:
    r"""Run the ETL pipeline defined in CONFIG.

    CONFIG is the path to a YAML pipeline configuration file.  The file
    defines data sources, Cypher queries, and output sinks.  All Cypher
    queries are executed in dependency order (inferred from the entity types
    each query reads and writes).

    \b
    Examples:
      nmetl run pipeline.yaml                — run full pipeline
      nmetl run pipeline.yaml --dry-run      — preview execution plan
      nmetl run pipeline.yaml --query-id q1  — run only query "q1"
      nmetl run pipeline.yaml --on-error warn — continue on failures

    Exit codes:

    \b
      0  All queries completed successfully.
      1  One or more queries failed (with --on-error=fail, the default).
      2  Configuration error (invalid YAML or schema violation).
    """
    run_impl(config, dry_run, query_ids, output_dir, on_error, verbose)


@click.command()
@click.argument("config", type=click.Path(path_type=Path))
@click.option(
    "--verbose",
    "-v",
    is_flag=True,
    default=False,
    help="Show a detailed breakdown of every source, query, and output.",
)
def validate(config: Path, verbose: bool) -> None:
    r"""Validate the pipeline config file at CONFIG.

    Loads and parses the YAML, then validates every field against the
    PipelineConfig schema.  Reports any errors found and exits with a
    non-zero status code if validation fails.

    This command does NOT load any data sources or execute any queries.

    \b
    Examples:
      nmetl validate pipeline.yaml             — check config is valid
      nmetl validate pipeline.yaml --verbose   — show full config summary

    Exit codes:

    \b
      0  Config is valid.
      1  Config contains schema or validation errors.
    """
    validate_impl(config, verbose)


@click.command("list-queries")
@click.argument("config", type=click.Path(exists=True, path_type=Path))
@click.option(
    "--deps",
    is_flag=True,
    default=False,
    help="Show dependency analysis and execution order.",
)
def list_queries(config: Path, *, deps: bool) -> None:
    r"""List all queries defined in the CONFIG file.

    Prints one line per query with its ID and an optional description.

    \b
    Examples:
      nmetl list-queries pipeline.yaml
      nmetl list-queries pipeline.yaml --deps

    CONFIG is the path to a YAML pipeline configuration file.
    """
    list_queries_impl(config, deps=deps)
