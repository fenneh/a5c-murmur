# a5c-murmur

A lightweight communication bus for Python agents, paired with a structured debate primitive for reaching quorum on concrete actions.

Uses Redis Streams by default for durable, multi-process deployments, with an in-memory adapter for tests and local scripts. The transport layer sits behind a small protocol (`BusAdapter`) so you can swap in NATS, Kafka, or RabbitMQ without changing agent or debate code.

## Installation

Requires Python 3.11+.

```bash
uv add a5c-murmur
```

Production deployments use `redis-py` against a Redis server configured via `REDIS_URL`. Tests and local demos run on `InMemoryBus` with no external services.

## Quickstart

### Zero-setup demo

Run the two-agent quickstart on the in-memory bus—no Redis required:

```bash
git clone https://github.com/fenneh/a5c-murmur && cd a5c-murmur
uv sync
uv run python examples/quickstart.py
```

A planner agent picks up a task, proposes a configuration change, a reviewer signs off, and the outcome is recorded to a temporary SQLite journal:

```text
status:  agreed
signers: ['planner', 'reviewer']
action:  {'file': 'service.toml', 'set': {'workers': 8}}
journal: {'task_id': 'cfg-rollout-7', 'status': 'agreed', ...}
```

### Publishing and persistent agents

```python
from a5c_murmur import Agent, Bus

bus = Bus.open()  # RedisBus on REDIS_URL by default

# Publish to a stream.
bus.publish("bus:jobs", {"task_id": "abc", "instruction": "review PR #42"})


# Subclass Agent for a long-running worker with heartbeats and graceful SIGTERM.
class Reviewer(Agent):
    role = "reviewer"
    streams = ["bus:jobs"]

    def handle_message(self, stream, msg_id, fields):
        print(f"[{stream} {msg_id}] {fields}")


Reviewer(max_concurrent=4).run()
```

`Agent.run()` installs `SIGTERM`/`SIGINT` handlers, runs a background heartbeat thread, bounds concurrent in-flight work to `max_concurrent` (applying backpressure to the read loop when saturated), and catches handler exceptions so one bad message does not take down the process. You can also override `role=` and `streams=` at instantiation time.

## Structured Debates

A `Debate` is a per-task stream (`task:{task_id}:debate`) where named agents exchange typed messages until they converge on a concrete action payload. Rather than a binary yes/no vote, agents propose actions, challenge assumptions, revise proposals, and sign off once they agree on the exact payload:

```python
from a5c_murmur import Debate

debate = Debate.open(
    task_id="pr-42",
    roster=["reviewer", "tester", "lead"],
)

debate.post(
    agent="reviewer",
    kind="propose",
    action={"verdict": "merge", "after": "rebase"},
)
debate.post(
    agent="tester",
    kind="challenge",
    text="the new integration test is flaky on macOS",
)
debate.post(
    agent="reviewer",
    kind="revise",
    action={"verdict": "merge", "after": "rebase + fix flaky test"},
)
debate.post(
    agent="tester",
    kind="agree",
    action={"verdict": "merge", "after": "rebase + fix flaky test"},
)
debate.post(
    agent="lead",
    kind="agree",
    action={"verdict": "merge", "after": "rebase + fix flaky test"},
)

outcome = debate.wait_for_decision(quorum=2, timeout_s=180)
# outcome.status  -> "agreed" | "timeout" | "aborted"
# outcome.action  -> {"verdict": "merge", "after": "rebase + fix flaky test"}
# outcome.signers -> ["lead", "tester"]
```

Murmur stays schema-agnostic about your action payloads. It canonicalises each action dict (sorted-key JSON, SHA-256 prefix) and declares consensus when `quorum` distinct agents post an `agree` message matching the same hash. Any agent can short-circuit the debate with `kind="abort"`.

Supported `MessageKind` values: `intro`, `research`, `propose`, `challenge`, `revise`, `agree`, `decide`, `abort`, `system`, `user`.

## Transports

| Adapter | Best for | Requirements |
|---|---|---|
| `RedisBus` (default) | Multi-process production, persistence across restarts | Redis on `REDIS_URL` |
| `InMemoryBus` | Unit tests, single-process demos | None |

Select an adapter explicitly via `Bus.open(kind="memory")` / `Agent(bus=...)`, or configure it at runtime with `A5C_MURMUR_BUS=memory|redis`.

To integrate another broker (NATS, Kafka, RabbitMQ), implement the `BusAdapter` protocol in [`src/a5c_murmur/bus/base.py`](src/a5c_murmur/bus/base.py). If you need a transport-specific command not modelled by the protocol, `bus.raw_client()` exposes the underlying client (`redis-py` on `RedisBus`; raises `NotImplementedError` on `InMemoryBus`).

## Durable Delivery

By default, an `Agent` subscribes from the stream tail (`$`), so messages published while no instance is running are skipped. Enable at-least-once delivery with `durable=True`:

```python
Reviewer(durable=True, claim_min_idle_ms=60_000).run()
```

Durable mode consumes through a consumer group named after `role` (with consumer ID `{role}-{pid}`) and acknowledges each message only after `handle_message()` returns cleanly:

- Messages published while all workers for that role are offline are buffered and delivered when one comes back up.
- Multiple workers sharing the same `role` load-balance messages across the group.
- If a handler raises or the process crashes before acknowledgement, the entry remains pending and is reclaimed after `claim_min_idle_ms` by a restarted or peer consumer.

Because delivery is at-least-once, durable handlers must be idempotent. Consumer groups are created at the current stream tail on first start, so messages written before a role has ever subscribed are not replayed.

## Budgets and Kill-Switch

Agents that incur API or LLM costs can enforce a shared per-day spending cap:

```python
from a5c_murmur import Agent, BudgetExceeded


class Researcher(Agent):
    role = "researcher"
    streams = ["bus:jobs"]

    def handle_message(self, stream, msg_id, fields):
        result = call_llm(fields)
        self.track_spend(result.cost)  # raises BudgetExceeded if over daily_budget


Researcher(
    daily_budget=5.0,
    kill_switch_path="/tmp/murmur.kill",
).run()
```

Spend totals are stored in the bus hash `agent:{role}:spend` keyed by `YYYY-MM-DD` and updated atomically (`HINCRBYFLOAT` on Redis), so multiple processes running the same role share a single budget that rolls over automatically at midnight local time.

When spend exceeds `daily_budget`, the agent writes the kill-switch file and raises `BudgetExceeded`. Every agent pointing at the same `kill_switch_path` transitions to `"paused"` and stops dispatching new messages until the file is removed (in durable mode, skipped messages stay unacked for later redelivery). You can also trip the switch manually with `agent.engage_kill_switch(reason="...")`.

## Journal and Retention

`Journal` provides a thread-safe SQLite audit log (WAL mode) for recording tasks, debate transcripts, final decisions, and agent tool calls:

```python
from a5c_murmur import Journal

with Journal("murmur.db") as journal:
    journal.open_task("pr-42", label="merge decision")
    for msg in outcome.messages:
        journal.record_message(msg)
    journal.record_decision(outcome.to_decision("pr-42", rationale="quorum met"))
```

Neither streams nor the journal prune automatically. Bound storage from your own code or scheduler:

- `bus.publish(stream, fields, maxlen=10_000)` — trims on write (approximate `XADD MAXLEN` on Redis).
- `Debate.open(task_id, maxlen=1_000)` — caps a debate stream on write.
- `bus.trim(stream, maxlen=1_000)` — trims an existing stream explicitly.
- `journal.prune(before=unix_ts)` — atomically deletes tasks created before `before` along with their messages, decisions, and tool calls.

## HTTP API and Inspection UI

Run the built-in FastAPI server to inspect live agent presence, recent debates, transcripts, and raw streams:

```bash
uv run a5c-murmur
# or: uv run python -m a5c_murmur.server
# API: http://127.0.0.1:8001/api/
# UI:  http://127.0.0.1:8001/ui
```

| Method & Path | Description |
|---|---|
| `GET /api/agents` | Live status, PID, active tasks, and staleness for all agents |
| `GET /api/agents/{role}` | Single agent status plus custom adapter metadata (`extra`) |
| `GET /api/debates` | Recent journaled tasks and their decisions (`?limit=50`) |
| `GET /api/debates/{task_id}` | Full journaled transcript and decision for a task |
| `GET /api/debates/{task_id}/live` | Live debate transcript read directly from the bus stream |
| `GET /api/debates/{task_id}/tools` | Tool calls recorded for a task, ordered by timestamp |
| `GET /api/bus/recent` | Latest messages from any stream (`?stream=...&limit=20`) |

## Configuration

| Environment Variable | Default | Purpose |
|---|---|---|
| `A5C_MURMUR_BUS` | `redis` | Transport adapter (`redis` or `memory`) |
| `REDIS_URL` | `redis://localhost:6379` | Redis connection URL |
| `A5C_MURMUR_DB` | `~/.a5c-murmur/murmur.db` | SQLite journal path used by the server |
| `A5C_MURMUR_HOST` | `127.0.0.1` | Server bind host |
| `A5C_MURMUR_PORT` | `8001` | Server bind port |

## Examples

Runnable scripts live in [`examples/`](examples/):

- [`quickstart.py`](examples/quickstart.py) — two agents reaching quorum and journaling the decision on `InMemoryBus`.
- [`chatbot_demo.py`](examples/chatbot_demo.py) — two agents exchanging messages in-memory.
- [`debate_demo.py`](examples/debate_demo.py) — full propose, challenge, revise, and agree cycle.
- [`redis_demo.py`](examples/redis_demo.py) — multi-process publisher and consumer backed by Redis.

## Development

```bash
uv sync --extra dev
uv run pytest
uv run ruff check .
uv run ruff format --check .
```

Part of the `a5c` toolkit alongside [a5c-engram](https://github.com/fenneh/a5c-engram) (self-hostable agent memory). Licensed under MIT.
