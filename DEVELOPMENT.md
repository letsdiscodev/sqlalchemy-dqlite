# Development Guide

## Prerequisites

- Python 3.13+
- [uv](https://github.com/astral-sh/uv) - Fast Python package manager
- Docker (for integration tests)

## Setup

Clone [dqlite-wire](https://github.com/letsdiscodev/python-dqlite-wire), [dqlite-client](https://github.com/letsdiscodev/python-dqlite-client), and [dqlite-dbapi](https://github.com/letsdiscodev/python-dqlite-dbapi) alongside this checkout; `[tool.uv.sources]` in `pyproject.toml` points the sibling packages at their `../python-dqlite-*` directories, so `uv sync` picks up in-tree changes automatically.

```bash
# Install uv (if not already installed)
curl -LsSf https://astral.sh/uv/install.sh | sh

# Create virtual environment and install dependencies
uv sync --extra dev
```

## Development Tools

| Tool | Purpose | Command |
|------|---------|---------|
| **pytest** | Testing framework | `pytest` |
| **ruff** | Linter (replaces flake8, isort, etc.) | `ruff check` |
| **ruff format** | Code formatter (replaces black) | `ruff format` |
| **mypy** | Static type checker | `mypy src` |

## Running Tests

```bash
# Run unit tests only
.venv/bin/pytest tests/ --ignore=tests/integration

# Run all tests (requires Docker cluster)
(cd ../python-dqlite-dev/cluster && docker compose up -d)
.venv/bin/pytest tests/
```

### SQLAlchemy versions

The dialect supports SQLAlchemy 2.0 (from 2.0.44) and 2.1. There is one test
suite: `uv.lock` pins the newest supported series, which is what `uv run` and
the cross-package runner use, and CI runs the same suite against the minimum
version and once per series. To run it against the older series locally:

```bash
uv run --with 'sqlalchemy[asyncio]==2.0.*' pytest tests/
uv run --with 'sqlalchemy[asyncio]==2.0.*' pytest tests/compliance/
```

Names that differ between the series are imported through
`src/sqlalchemydqlite/_compat.py`.

The default pytest run **skips** `tests/compliance/` (the SQLAlchemy
dialect compliance suite). See "SQLAlchemy compliance suite" below
for the why and how to run it.

## SQLAlchemy compliance suite

The SQLAlchemy project ships an in-tree, dialect-agnostic test suite
at `sqlalchemy.testing.suite`. Third-party dialects engage it by
providing a `Requirements` class (declares which features are
supported), a `provision.py` module (handles per-test database
lifecycle), and a `tests/test_suite.py` that imports the suite. SA's
pytest plugin then runs every suite test against the dialect, gated
by `Requirements.<feature>.enabled`.

This package wires the suite under `tests/compliance/`. Running it:

```bash
# Start the cluster (any reachable dqlite cluster works; the suite
# defaults to localhost:9001 via setup.cfg's [db] section).
.venv/bin/pytest tests/compliance/
```

### Why the default pytest run skips it

`tests/compliance/conftest.py` loads `sqlalchemy.testing.plugin.pytestplugin`,
which **replaces pytest's default test-collection model** — it filters
discovery to `sqlalchemy.testing.fixtures.TestBase` subclasses only.
If we let it load globally for `pytest tests/`, the project's existing
unit and integration tests under `tests/test_*.py` would silently
disappear from the run.

The plugin also requires CLI options (`--dburi`, etc.) the project's
runners do not pass; without them it errors at session start.

To keep the two test corpora cleanly separated, `pyproject.toml`'s
pytest config has `addopts=["--ignore=tests/compliance"]`. Run the
suite explicitly with `pytest tests/compliance/`.

### Why many suite tests are skipped (and that's correct)

Each compliance run reports a large `skipped` count. Most skips are gated by a `Requirements.<feature>` declaration
in `src/sqlalchemydqlite/requirements.py` that says "dqlite doesn't
support this." The skipped tests are testing capabilities the
underlying database genuinely lacks — running them would fail with
`syntax error` / `unknown database` / `no such function`, not with
real bugs.

A few schema-using parametrize variants are skipped at the
compliance-conftest level instead (`_SCHEMA_USING_PARAMETRIZE_SKIPS`
in `tests/compliance/conftest.py`): SQLAlchemy parametrises some
reflection tests with `use_schema=True/False` without gating the
`True` branch on `requires.schemas`, so the `True` variants try to
create tables in `test_schema` (which dqlite lacks, having no ATTACH)
and are skipped explicitly while the `False` variants run for real
coverage.

Examples of features dqlite doesn't have (each declared
`exclusions.closed()`):

- ATTACH-DATABASE schemas (`schemas`)
- Two-phase commit (`two_phase_transactions`)
- `CREATE SEQUENCE` (`sequences` — SQLite has no native sequences;
  this one is gated by the dialect-level `supports_sequences = False`
  flag inherited from the SQLite dialect rather than an explicit
  `closed()` in `requirements.py`)
- Parenthesised SELECTs in UNION (`parens_in_union_*`)
- Cross-schema FK reflection (`cross_schema_fk_reflection`)

A future dqlite version that adds the feature flips the requirement
to `exclusions.open()`, and the suite tests for that feature start
running.

### Adjusting Requirements

When the suite surfaces a real bug, fix the dialect. When the suite
runs a test for a capability dqlite genuinely doesn't have, add or
adjust a `Requirements.<name>` property in `requirements.py` with a
docstring explaining why. The matching property in SA's
`SuiteRequirements` has a docstring describing what the feature is
— mirror that in the override.

### Per-session unique database names

dqlite has no `DROP DATABASE` primitive. The cluster persists every
database name ever opened, across pytest sessions and across the
project's other integration tests. To prevent cross-run schema
bleed in reflection tests that enumerate "all tables in the schema",
`src/sqlalchemydqlite/provision.py` generates a per-session token
(`sa_<pid>_<monotonic-ns>`) and suffixes every test database name
with it. Each pytest run gets a fresh, empty database namespace on
the cluster.

## Linting & Formatting

```bash
# Lint
.venv/bin/ruff check src tests

# Auto-fix lint issues
.venv/bin/ruff check --fix src tests

# Format
.venv/bin/ruff format src tests
```

## Type Checking

```bash
.venv/bin/mypy src
```

## Comments and docstrings

Keep comments and docstrings to a minimum — the code should be clear
enough to stand on its own. Prefer renaming a function or variable over
writing a comment to explain an unclear one.

- Write a comment only when it captures something genuinely non-obvious
  that the code cannot: a subtle invariant, a security caveat, a
  workaround for an upstream bug, or a "why" a reader would otherwise
  get wrong. Delete comments that merely restate what the code does.
- Most functions need no docstring. Add a one-line docstring only when
  it tells a reader something the name and signature do not. Avoid
  multi-paragraph essays, param-by-param prose, and "Notes/Divergence"
  sections.
- Do not record rationale, history, or decision logs in comments — that
  context belongs in the commit message and git history (`git blame`,
  `git log -p`), where it stays attached to the change instead of aging
  in the source.
- Tooling directives (`# type:`, `# noqa`, `# pragma:`) are exempt —
  keep them.

When in doubt, leave it out: a missing explanation is a `git blame`
away; a redundant or stale comment is noise every future reader pays
for.

## Pre-commit Workflow

```bash
.venv/bin/ruff format src tests
.venv/bin/ruff check --fix src tests
.venv/bin/mypy src
.venv/bin/pytest tests/ --ignore=tests/integration
```

## Commit messages

Commit messages must not carry internal workflow vocabulary ("Round N",
"Phase N", issue tokens, `done/*.md` references). The shared checker lives in
the sibling `python-dqlite-dev` checkout:

```bash
../python-dqlite-dev/scripts/check-commit-msg.sh --range origin/main..HEAD
```

## SQLAlchemy URL Format

```
# Sync
dqlite://host:port/database

# Async
dqlite+aio://host:port/database
```

## Dialect Registration

The dialects are registered via entry points in `pyproject.toml`:

```toml
[project.entry-points."sqlalchemy.dialects"]
dqlite = "sqlalchemydqlite:DqliteDialect"
"dqlite.dqlitedbapi" = "sqlalchemydqlite:DqliteDialect"
"dqlite.aio" = "sqlalchemydqlite.aio:DqliteDialect_aio"
```
