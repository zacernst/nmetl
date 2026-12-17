# Agent instructions

## This repository runs no task loop — do not give it one

Board-driven work for this repository is handled by the **FastOpenData** loop
in the sibling repo `../fastopendata`. Its contract is
`../fastopendata/docs/board_loop_contract.md`; §3 of that page covers this
repository as a work surface — gate names, measured test timings, CI state,
release reality and conventions.

There is deliberately no loop contract here, and none should be written. An
earlier one existed and was removed on 2026-12-16 when the operator decided a
single loop should cover both repositories: two loops reading one board
converge on the same task every cycle, because the cycle ordering is a
deterministic sort over a shared list.

## This repository has no ClickUp board of its own

Tasks for nmetl live on the **FastOpenData** board — workspace
`90141480658`, list `901418713392`. **Do not create an nmetl board or list.**
Every ClickUp MCP call needs `workspace_id="90141480658"`, and because much of
nmetl's board work is filed as *subtasks*, a survey that does not request
subtasks sees none of it.

## One thing to know before editing `packages/*/src/`

`../fastopendata` consumes this repo's packages as **editable path installs**
(`pycypher = { path = "../nmetl/packages/pycypher", editable = true }`, and
likewise for `nmetl` and `shared`). **This working tree is that project's
installed dependency** — no commit, no `uv sync`, no release in between. An
edit here changes what its test suite imports, immediately, so a failure over
there may originate from uncommitted work here.

For contributing to this repository itself — gates, tests, branch and PR
process — see [`CONTRIBUTING.md`](CONTRIBUTING.md) and
[`DEVELOPMENT.md`](DEVELOPMENT.md).
