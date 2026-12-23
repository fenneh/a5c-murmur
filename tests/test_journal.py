from a5c_murmur.schema import Decision, Message


def test_open_task_idempotent(journal):
    journal.open_task("t1", label="hello")
    journal.open_task("t1", label="hello")
    tasks = journal.list_tasks()
    assert sum(1 for t in tasks if t["task_id"] == "t1") == 1


def test_record_and_fetch_messages(journal):
    journal.open_task("t1")
    journal.record_message(Message.new(task_id="t1", agent="a", kind="propose", action={"x": 1}))
    journal.record_message(Message.new(task_id="t1", agent="b", kind="agree", action={"x": 1}))
    msgs = journal.messages_for("t1")
    assert len(msgs) == 2
    assert msgs[0]["action_hash"] == msgs[1]["action_hash"]


def test_record_decision_and_fetch(journal):
    journal.open_task("t1")
    journal.record_decision(
        Decision(
            task_id="t1",
            status="agreed",
            action={"x": 1},
            action_hash="abc",
            signers=["a", "b"],
            rationale="2/2 agreed",
        )
    )
    d = journal.get_decision("t1")
    assert d is not None
    assert d["status"] == "agreed"
    assert "abc" in d["action_hash"]


def test_tool_call_log(journal):
    journal.open_task("t1")
    journal.record_tool_call(
        task_id="t1",
        agent="a",
        tool="lookup",
        args={"q": "x"},
        result_preview="found",
        round=1,
    )
    calls = journal.tool_calls_for("t1")
    assert len(calls) == 1
    assert calls[0]["tool"] == "lookup"


def test_prune_removes_old_tasks_and_children(journal):
    import time

    journal.open_task("old")
    journal.record_message(Message.new(task_id="old", agent="a", kind="propose", action={"x": 1}))
    journal.record_decision(
        Decision(task_id="old", status="agreed", action=None, action_hash=None, signers=["a"])
    )
    journal.record_tool_call(task_id="old", agent="a", tool="lookup", args={"q": "x"})
    time.sleep(0.01)
    cutoff = time.time()
    time.sleep(0.01)
    journal.open_task("new")

    removed = journal.prune(before=cutoff)
    assert removed == 1
    assert journal.messages_for("old") == []
    assert journal.get_decision("old") is None
    assert journal.tool_calls_for("old") == []
    assert [t["task_id"] for t in journal.list_tasks()] == ["new"]


def test_prune_noop_when_nothing_old(journal):
    journal.open_task("t")
    assert journal.prune(before=0) == 0
    assert [t["task_id"] for t in journal.list_tasks()] == ["t"]


def test_journal_context_manager_and_concurrent_writes(tmp_path):
    import threading

    from a5c_murmur import Journal

    errors: list[Exception] = []
    with Journal(tmp_path / "concurrent.db") as j:

        def worker(idx: int) -> None:
            try:
                for n in range(15):
                    tid = f"t-{idx}-{n}"
                    j.open_task(tid)
                    j.record_message(
                        Message.new(task_id=tid, agent=f"a{idx}", kind="propose", text="hi")
                    )
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)

        assert not errors
        assert len(j.list_tasks(limit=200)) == 60
    assert j._conns == []


def test_prune_handles_over_1000_tasks(tmp_path):
    import time

    from a5c_murmur import Journal

    with Journal(tmp_path / "large.db") as j:
        conn = j._connect()
        ts = time.time() - 100
        conn.executemany(
            "INSERT INTO tasks(task_id, label, created_at, extra) VALUES (?, ?, ?, '{}')",
            [(f"old-{i}", None, ts) for i in range(1100)],
        )
        conn.commit()
        removed = j.prune(before=time.time())
        assert removed == 1100
        assert j.list_tasks() == []
