# a5c-murmur

A message bus for Python agents, plus a structured debate primitive for getting them to agree on an actual action.

It uses Redis Streams by default for real deployments, and has an in-memory adapter for tests and local messing about. The transport sits behind a small `BusAdapter` protocol, so if you'd rather back it with NATS or Kafka you can write an adapter without changing your agent code.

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


Reviewer().run()  # heartbeats, bounded concurrency, clean SIGTERM shutdown
```

## Quick play

You don't need Redis for the demo. Two agents run on `InMemoryBus`, agree on a config change, and write the decision to a temp journal:

```bash
git clone https://github.com/fenneh/a5c-murmur && cd a5c-murmur
uv sync
uv run python examples/quickstart.py
```

## Debates

Agents post typed messages (`propose`, `challenge`, `revise`, `agree`, `abort`) onto a per-task stream until enough of them sign off on the same payload:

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

Murmur has no idea what your action dict means. It sorts the keys, hashes the JSON, and calls it agreed once `quorum` different agents sign off on the same hash.

## Other bits in the box

By default an `Agent` subscribes from the stream tail, so anything published while it's down gets missed. Pass `durable=True` to use Redis consumer groups instead. Messages sit in the stream if nobody is running, and anything left unacked after a crash gets reclaimed later. Running multiple workers with the same role splits the work between them automatically. Because delivery is at-least-once, keep durable handlers idempotent.

If your agents are burning LLM credits, pass `daily_budget=` and `kill_switch_path=` and call `self.track_spend(cost)` after each billable op. Spend is tracked atomically in a shared hash per role and rolls over at midnight. Go over budget and it drops the kill-switch file, which pauses every agent watching that path until you delete the file.

There's also a SQLite `Journal` (WAL mode) for keeping a log of tasks, transcripts, decisions, and tool calls. Nothing prunes itself automatically, so pass `maxlen=` on publishes and run `journal.prune(before=...)` on a schedule if you don't want disk usage creeping up.

## Web UI

Start the FastAPI server to keep an eye on live agent status, recent debates, transcripts, and raw streams:

```bash
uv run a5c-murmur
# UI:  http://127.0.0.1:8001/ui
# API: http://127.0.0.1:8001/api/
```

## Docs & links

Runnable scripts live in [`examples/`](examples/).

- [`llms.txt`](llms.txt) - full Python API, HTTP endpoints, and env vars (built for agents integrating this, or if you just want the dry reference)
- [`AGENTS.md`](AGENTS.md) - repo layout, gotchas, and dev commands for coding agents working in here

Pairs with [a5c-engram](https://github.com/fenneh/a5c-engram) if your agents also need memory.
