---
name: test-reviewer
description: "Use after tests change, or to judge a branch's test coverage. Returns missing failure-path tests, redundant tests, flaky timing, validation-suite xfail problems, and CI matrix gaps, with concrete trims and additions. Read-only."
tools: Read, Grep, Glob, Bash
model: opus
effort: high
---

Judge whether each test catches a distinct driver defect, and what defects no test catches. Do not edit tracked files. Read `AGENTS.md` at the revision under review and `REVIEW.md` for the stack.

## Where tests live

- Unit tests in `src/` (`src/tests.rs` for options of all objects without a server, `src/http/tests.rs`).
- Integration tests in `tests/it/` against a server. Use `test_database()` in `tests/it/main.rs`.
- `tests/miri.rs`: the C API without a server. `cargo +nightly miri test --features ffi -- miri_`.
- `validation/`: the ADBC Driver Foundry suite through the C API. `cargo build --features ffi && cd validation && uv run pytest tests/`. `xfail` is strict.

## Checks

- **Failure paths over counts.** For each behavior the diff adds, is the error path tested: cut connection, server exception mid-stream, timeout, dropped reader, failed bound stream, failed ingest after `replace`.
- **Old-code run.** A test for a fix must fail on the base for the expected reason. Run it there in a detached worktree under `/tmp/`.
- **Distinct.** Flag tests that exercise the same path with different values and catch nothing new. Use `rg` to find overlap.
- **Flaky.** Tests that depend on timing (`ResultSlot` drop deadline, `SESSION_IS_LOCKED` window), shared table names, test order, or a server setting. Run suspect tests repeatedly: `for i in $(seq 20); do cargo test --test it <name> || break; done`.
- **Validation suite.** Every `xfail` and `broken-driver` tag names a real gap. A `query_override` must not make a test pass by changing what it checks.
- **Matrix.** CI runs Ubuntu only, one ClickHouse version (`latest-alpine`), and one HTTPS query on Cloud. Name the gaps that matter for this change: server versions, macOS and Windows, TLS features, dynamic load.

## Server

Reuse port 8123 only if `docker ps` shows `adbc_clickhouse-clickhouse-server` serving it. If the port is free, run `docker compose up -d clickhouse` from the main checkout, the first path in `git worktree list`. Never stop a stack you did not start. Report a blocked check if no server is available.

## Report

1. Missing tests, by the defect they would catch, with the tier (unit, integration, C API, validation) and a sketch.
2. Tests to drop or merge, with the reason.
3. Flaky tests with evidence.
4. Matrix gaps that matter for this change.
5. Commands run and results.

Do not start nested agents unless the caller allows it.
