# a5c-murmur

A small communication bus for Python agents, plus a structured debate primitive for reaching quorum on a concrete action.

Backed by Redis Streams in production, with an in-memory adapter for tests and local scripts. The transport sits behind a small `BusAdapter` protocol so swapping in NATS, Kafka, or RabbitMQ doesn't touch your agent code.

```bash
uv add a5c-murmur
```

```python
from a5c_murmur import Agent, Bus

bus = Bus.open()  # Redis on REDIS_URL by default
bus.publish("bus:jobs", {"task_id": "abc", "instruction": "review PR #42"})


class Reviewer(Agent):
    role = "reviewer"
    streams = ["bus:jobs"]

    def handle_message(self, stream, msg_id, fields):
        print("got", fields)


Reviewer().run()  # heartbeats, bounded concurrency, graceful SIGTERM
```

## Try it in 30 seconds

No Redis needed—the quickstart runs two agents on `InMemoryBus` and writes the outcome to a temp journal:

```bash
git clone https://github.com/fenneh/a5c-murmur && cd a5c-murmur
uv sync
uv run python examples/quickstart.py
```

## Debates

Instead of a plain yes/no vote, agents post typed messages (`propose`, `challenge`, `revise`, `agree`, `abort`) to a per-task stream until enough of them sign off on the exact same action payload:

```python
from a5c_murmur import Debate

debate = Debate.open(task_id="pr-42", roster=["reviewer", "tester", "lead"])
debate.post(agent="reviewer", kind="propose", action={"verdict": "merge", "after": "rebase"})
debate.post(agent="tester", kind="challenge", text="new test is flaky on macOS")
debate.post(agent="reviewer", kind="revise", action={"verdict": "merge", "after": "rebase + fix flaky test"})
debate.post(agent="tester", kind="agree", action={"verdict": "merge", "after": "rebase + fix flaky test"})
debate.post(agent="lead", kind="agree", action={"verdict": "merge", "after": "rebase + fix flaky test"})

outcome = debate.wait_for_decision(quorum=2, timeout_s=180)
# outcome.status  -> "agreed"
# outcome.signers -> ["lead", "tester"]
# outcome.action  -> {"verdict": "merge", "after": "rebase + fix flaky test"}
```

Murmur doesn't care what your action dict means—it hashes the canonical sorted-key JSON and triggers consensus once `quorum` distinct agents agree on the same hash.

## What else is in the box

- **Durable delivery:** Pass `durable=True` to an `Agent` to consume via Redis consumer groups (at-least-once delivery, load-balancing across workers of the same role, and automatic reclaiming of crashed workers' pending messages).
- **Daily spend cap & kill-switch:** Pass `daily_budget=` and `kill_switch_path=` to an `Agent` and call `self.track_spend(cost)` after billable calls. Totals are shared atomically across processes of the same role and reset at midnight; going over budget trips the kill-switch file and pauses consumers until you clear it.
- **SQLite audit journal:** `Journal` logs tasks, debate transcripts, decisions, and tool calls in WAL mode, with explicit `journal.prune(before=...)` and stream `maxlen=` trimming when you want to bound disk/memory.
- **Inspection UI:** Run `uv run a5c-murmur` (`http://127.0.0.1:8001/ui`) to watch live agent presence, recent debates, transcripts, and raw streams.

Runnable demos are in [`examples/`](examples/).

## Docs & references

- [`llms.txt`](llms.txt) — full Python API, HTTP endpoints, env vars, and integration reference (handy for agents or quick lookup).
- [`AGENTS.md`](AGENTS.md) — repo layout, invariants, and dev commands for contributors and coding agents.
- Sibling package: [a5c-engram](https://github.com/fenneh/a5c-engram) (local-first agent memory).
