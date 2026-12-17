# packages

## Overview
This directory is the `uv` workspace root for the three Python packages
that make up the open-source engine: a Cypher query engine, an ETL/CLI
layer built on it, and a shared cross-cutting infrastructure library. The
dependency direction is one-way: `nmetl` depends on `pycypher` and
`shared`; `pycypher` depends on `shared`; `shared` depends on neither.

## Subdirectories & Boundaries
- [`pycypher/`](pycypher/README.md) — the Cypher query parser and
  execution engine (grammar parsing, AST, planning/optimization, the
  `BindingFrame` execution core, backend adapters, ingestion, and 131+
  scalar functions). Ships no console scripts.
- [`nmetl/`](nmetl/README.md) — the YAML-pipeline/ETL layer and the
  `nmetl` command-line tool built on `pycypher` (pipeline config,
  validation, CLI, REPL, health server, and an optional Neo4j write
  sink).
- [`shared/`](shared/README.md) — cross-cutting infrastructure consumed
  by both of the above: logging, metrics, tracing/telemetry, a
  file-intent conflict registry, an HMAC-chained audit log, and API
  compatibility tooling.
