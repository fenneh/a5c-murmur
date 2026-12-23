# AGENTS.md

Guide for coding agents working in the `a5c-murmur` repository.
For library usage and external API documentation, see `llms.txt`.

## Dev Commands

```bash
uv sync --extra dev
uv run pytest -q --tb=short
uv run ruff check .
uv run ruff format --check .
uv run python examples/quickstart.py
```

Tests run completely offline without Redis: `InMemoryBus` is the default test fixture and `tests/test_bus_redis.py` tests `RedisBus` against `fakeredis` via `RedisBus(client=...)`. CI (`.github/workflows/test.yml`) runs format check, lint, and pytest on Python 3.11, 3.12, and 3.13.

## Repository Layout

```text
src/a5c_murmur/
  __init__.py          # Public exports + __version__
  schema.py            # Message, MessageKind, Decision, action_hash()
  agent.py             # Persistent Agent base class, heartbeats, budgets, kill-switch
  debate.py            # Debate, DebateOutcome, quorum consensus polling
  journal.py           # Thread-safe SQLite WAL audit log
  bus/
    __init__.py        # Exports Bus, BusAdapter, InMemoryBus
    base.py            # BusAdapter protocol
    factory.py         # Bus.open() factory
    memory.py          # InMemoryBus (tests & single-process demos)
    redis_bus.py       # RedisBus (production Redis Streams adapter)
  server/
    app.py             # FastAPI app + HTTP API + uvicorn entrypoint
    __main__.py        # `python -m a5c_murmur.server`
  ui/
    routes.py          # mount_ui() Jinja/HTMX routes
    templates/         # Jinja templates
    static/            # CSS/assets
tests/                 # Pytest suite (30s per-test timeout via pytest-timeout)
examples/              # Runnable demo scripts
```

## Critical Invariants (Do Not Break)

1. **Never yield while holding locks (`bus/memory.py`)**:
   - Both `InMemoryBus.subscribe()` and `InMemoryBus.subscribe_group()` MUST collect a batch inside `with self._cv:` and `yield from batch` outside the lock. Yielding inside `self._cv` blocks every other thread on the bus for the duration of `handle_message()` and deadlocks agents waiting on peers.
2. **Adapter parity (`bus/memory.py` vs `bus/redis_bus.py`)**:
   - Keep `InMemoryBus` and `RedisBus` semantics aligned: `maxlen=0` empties a stream, `history(count=0)` returns `[]`, `subscribe` does not mutate caller's `last_ids` and defaults missing stream cursors to `"0"`, `subscribe_group` starts new groups at tail (`"$"`) and claims stale pending entries >= `min_idle_ms` at startup.
   - `raw_client()` returns the `redis-py` client on `RedisBus` and raises `NotImplementedError` on `InMemoryBus`.
3. **Thread-safe `Journal` (`journal.py`)**:
   - Uses per-thread `threading.local()` SQLite connections with `PRAGMA journal_mode=WAL` and `PRAGMA busy_timeout=5000` (not a shared `check_same_thread=False` handle).
   - `prune(before=...)` MUST use a single `BEGIN IMMEDIATE` transaction with subqueries (`WHERE task_id IN (SELECT task_id FROM tasks WHERE created_at < ?)`) so pruning >999 tasks never hits SQLite's variable limit.
4. **Agent concurrency & resilience (`agent.py`)**:
   - `max_concurrent > 1` bounds dispatch via `threading.BoundedSemaphore` so slow handlers backpressure the read loop instead of growing an unbounded executor queue.
   - Heartbeat errors, handler exceptions, status updates during error/shutdown, and ack failures must not crash the agent process.
   - When paused on kill-switch, wait with `self._stop.wait(...)` (not `time.sleep`) so `stop()` exits promptly, and restore `"running"` status once the kill-switch clears.
5. **Debate polling (`debate.py`)**:
   - `wait_for_decision()` advances a stream-ID cursor (`_id_after`) rather than re-reading full history every poll, evaluates the stream at least once even when `timeout_s=0`, and caps sleep to remaining deadline time.
6. **Test thread hygiene (`tests/`)**:
   - `pyproject.toml` sets `pytest-timeout` to 30s (`timeout_method = "thread"`). Always pass `daemon=True` on background test threads and stop/join agents cleanly so CI runners never hang at exit.
7. **Application-agnostic codebase**:
   - Keep stream names, tests, examples, and docstrings generic—no consumer-specific names.

## Style & Conventions

- Python 3.11+, `from __future__ import annotations`, PEP 561 typed (`py.typed`).
- Ruff config in `pyproject.toml`: `line-length = 100`, rules `E, F, I, W, UP, B` (ignoring `E501`).
- Releases: bump `version` in `pyproject.toml` and `__version__` in `src/a5c_murmur/__init__.py` (plus FastAPI `version=` if changed), then push tag `v*` to trigger `.github/workflows/publish.yml`.
