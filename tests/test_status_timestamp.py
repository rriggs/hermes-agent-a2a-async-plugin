"""Task.status.timestamp is the time the status was recorded (issue #28).

``build_task()`` used to stamp ``now_iso()`` on every render, so ``tasks/get``
and ``tasks/list`` reported a new timestamp for an unchanged row on every poll.
Every poll therefore looked like fresh activity, and a remote monitor could not
tell a three-hour task from a three-second one.

The fix persists the transition time (schema v12) and renders that value. These
tests drive the production renderer (``TaskStore.to_task``) and the adapter RPC
handlers, not hand-built task dicts.
"""

from __future__ import annotations

import sqlite3
import time

import pytest

from a2a_async_plugin import ownership
from a2a_async_plugin import protocol

CTX = "ctx-status-ts"


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / "a2a_tasks.db")


def _stamp(store: protocol.TaskStore, task_id: str) -> str:
    rec = store.get(task_id)
    assert rec is not None
    return store.to_task(rec)["status"]["timestamp"]


def test_reads_of_an_unchanged_task_return_the_same_timestamp(db_path):
    store = protocol.TaskStore(db_path)
    store.create("t1", CTX, "peer")

    first = _stamp(store, "t1")
    time.sleep(0.01)
    second = _stamp(store, "t1")

    assert first == second, "a read must not change the recorded status time"


def test_a_state_transition_moves_the_timestamp_and_reads_stay_stable(db_path):
    store = protocol.TaskStore(db_path)
    created = store.create("t1", CTX, "peer")
    created_stamp = protocol.iso_from_epoch(created["created_at"])
    assert _stamp(store, "t1") == created_stamp

    time.sleep(0.01)
    store.set_state("t1", protocol.STATE_WORKING)
    working = _stamp(store, "t1")
    assert working > created_stamp
    assert working == _stamp(store, "t1")

    time.sleep(0.01)
    store.defer("t1", protocol.STATE_WORKING, "still going")
    deferred = _stamp(store, "t1")
    assert deferred > working
    assert deferred == _stamp(store, "t1")

    time.sleep(0.01)
    store.complete("t1", protocol.STATE_COMPLETED, "done")
    completed = _stamp(store, "t1")
    assert completed > deferred
    assert completed == _stamp(store, "t1")


def test_set_state_with_the_same_state_does_not_refresh_the_timestamp(db_path):
    store = protocol.TaskStore(db_path)
    store.create("t1", CTX, "peer")
    store.set_state("t1", protocol.STATE_WORKING)
    first = _stamp(store, "t1")

    time.sleep(0.01)
    store.set_state("t1", protocol.STATE_WORKING)

    assert _stamp(store, "t1") == first


def test_list_and_get_render_the_same_timestamp(db_path):
    store = protocol.TaskStore(db_path)
    store.create("t1", CTX, "peer")
    store.set_state("t1", protocol.STATE_WORKING)

    records = store.list()[0]
    get_rec = store.get("t1")
    assert get_rec is not None
    assert store.to_task(get_rec)["status"]["timestamp"] == \
        store.to_task(records[0])["status"]["timestamp"]


def test_terminal_timestamp_survives_a_store_restart(db_path):
    store = protocol.TaskStore(db_path)
    store.create("t1", CTX, "peer")
    store.complete("t1", protocol.STATE_COMPLETED, "done")
    before = _stamp(store, "t1")

    reopened = protocol.TaskStore(db_path)
    rec = reopened.get("t1")
    assert rec is not None
    assert rec["status_updated_at"] > 0
    assert reopened.to_task(rec)["status"]["timestamp"] == before


def test_schema_11_migrates_and_backfills_recorded_times(db_path):
    """A v11 store has no transition column; the migration adds and fills it."""
    store = protocol.TaskStore(db_path)
    store.create("done", CTX, "peer")
    store.complete("done", protocol.STATE_COMPLETED, "ok")
    store.create("live", CTX, "peer")

    # Simulate the pre-v12 store: no column, older user_version.
    with sqlite3.connect(db_path) as con:
        con.execute("ALTER TABLE a2a_tasks DROP COLUMN status_updated_at")
        con.execute("PRAGMA user_version = 11")
        con.commit()

    reopened = protocol.TaskStore(db_path)
    with sqlite3.connect(db_path) as con:
        assert con.execute("PRAGMA user_version").fetchone()[0] == protocol.A2A_TASK_SCHEMA_VERSION
        columns = {row[1] for row in con.execute("PRAGMA table_info(a2a_tasks)")}
        assert "status_updated_at" in columns
        done_completed = con.execute(
            "SELECT completed_at FROM a2a_tasks WHERE task_id='done'").fetchone()[0]
        live_created = con.execute(
            "SELECT created_at FROM a2a_tasks WHERE task_id='live'").fetchone()[0]
        stamps = dict(con.execute("SELECT task_id, status_updated_at FROM a2a_tasks"))

    assert stamps["done"] == pytest.approx(done_completed)
    assert stamps["live"] == pytest.approx(live_created)

    done_rec = reopened.get("done")
    assert done_rec is not None
    assert reopened.to_task(done_rec)["status"]["timestamp"] == protocol.iso_from_epoch(done_completed)


def test_schema_11_malformed_completed_at_does_not_abort_recovery(db_path):
    """A text value in a REAL lifecycle column must not kill store startup."""
    store = protocol.TaskStore(db_path)
    store.create("healthy", CTX, "peer")
    store.complete("healthy", protocol.STATE_COMPLETED, "ok")
    store.create("broken", CTX, "peer")
    store.complete("broken", protocol.STATE_COMPLETED, "ok")

    with sqlite3.connect(db_path) as con:
        con.execute("ALTER TABLE a2a_tasks DROP COLUMN status_updated_at")
        con.execute("PRAGMA user_version = 11")
        # SQLite's REAL affinity keeps text, so the v12 backfill copies this
        # into status_updated_at. A second healthy row proves recovery keeps
        # the rest of the store instead of abandoning it.
        con.execute("UPDATE a2a_tasks SET completed_at=? WHERE task_id='broken'",
                    ("2026-11-30T20:22:11Z",))
        con.execute("UPDATE a2a_tasks SET completed_at=1234.5 WHERE task_id='healthy'")
        con.commit()

    reopened = protocol.TaskStore(db_path)
    healthy = reopened.get("healthy")
    broken = reopened.get("broken")
    assert healthy is not None and broken is not None
    assert reopened.to_task(healthy)["status"]["timestamp"] == protocol.iso_from_epoch(1234.5)
    # The unreadable completed_at falls through to created_at; rendering must
    # not raise, and it must not pretend the row just changed.
    assert reopened.to_task(broken)["status"]["timestamp"] == \
        protocol.iso_from_epoch(broken["created_at"])


def test_schema_11_unrenderable_timestamp_falls_back_and_stays_stable(db_path, monkeypatch):
    """inf or out-of-range legacy timestamps must not render as 'now' on reads."""
    store = protocol.TaskStore(db_path)
    for tid in ("inf", "huge"):
        store.create(tid, CTX, "peer")
        store.complete(tid, protocol.STATE_COMPLETED, "ok")
    store.create("no_candidate", CTX, "peer")
    store.complete("no_candidate", protocol.STATE_COMPLETED, "ok")

    with sqlite3.connect(db_path) as con:
        con.execute("ALTER TABLE a2a_tasks DROP COLUMN status_updated_at")
        con.execute("PRAGMA user_version = 11")
        con.execute("UPDATE a2a_tasks SET completed_at=? WHERE task_id='inf'",
                    (float("inf"),))
        con.execute("UPDATE a2a_tasks SET completed_at=? WHERE task_id='huge'",
                    (1e15,))
        con.execute(
            "UPDATE a2a_tasks SET completed_at=?, created_at=? WHERE task_id='no_candidate'",
            (float("inf"), float("inf")))
        con.commit()

    reopened = protocol.TaskStore(db_path)
    for tid in ("inf", "huge"):
        rec = reopened.get(tid)
        assert rec is not None
        first = reopened.to_task(rec)["status"]["timestamp"]
        # Advance the render clock between reads. If an unrenderable stored
        # value is selected, iso_from_epoch falls back to now_iso() and the
        # unchanged row appears to have a new transition time.
        monkeypatch.setattr(protocol, "now_iso", lambda: "2099-01-01T00:00:00.000Z")
        second = reopened.to_task(rec)["status"]["timestamp"]
        assert first == second
        assert first == protocol.iso_from_epoch(rec["created_at"])

    # No usable candidate: omit the timestamp instead of inventing a
    # transition time that changes on every read.
    rec = reopened.get("no_candidate")
    assert rec is not None
    assert "timestamp" not in reopened.to_task(rec)["status"]


def test_ownership_state_transition_records_the_timestamp(db_path):
    """The ownership transaction writes the row directly; it must stamp too."""
    store = protocol.TaskStore(db_path)
    store.create("t1", CTX, "peer", direction="outbound")
    own = ownership.OwnershipStore(db_path)

    assert own.record_messages(
        "t1", [("m1", "progress", "working", False)],
        state=protocol.STATE_WORKING, reply="working") is not None

    with sqlite3.connect(db_path) as con:
        stamp = con.execute(
            "SELECT status_updated_at FROM a2a_tasks WHERE task_id='t1'").fetchone()[0]
    assert stamp > 0

    # The in-memory store is not the writer here; reopen to render the row.
    reopened = protocol.TaskStore(db_path)
    rec = reopened.get("t1")
    assert rec is not None and rec["state"] == protocol.STATE_WORKING
    assert reopened.to_task(rec)["status"]["timestamp"] == protocol.iso_from_epoch(stamp)


def test_abandon_records_the_terminal_timestamp(db_path):
    store = protocol.TaskStore(db_path)
    store.create("t1", CTX, "peer", direction="outbound", ownership="remote")
    own = ownership.OwnershipStore(db_path)

    assert own.abandon("t1") is True

    with sqlite3.connect(db_path) as con:
        state, completed_at, status_updated_at = con.execute(
            "SELECT state, completed_at, status_updated_at FROM a2a_tasks WHERE task_id='t1'"
        ).fetchone()
    assert state == protocol.STATE_CANCELED
    assert status_updated_at == pytest.approx(completed_at)


def test_reconcile_observation_records_the_timestamp(db_path):
    store = protocol.TaskStore(db_path)
    store.create("t1", CTX, "peer", direction="outbound", ownership="remote")
    own = ownership.OwnershipStore(db_path)

    assert own.reconcile_observation(
        "t1", protocol.STATE_WORKING,
        remote_state=protocol.STATE_WORKING, now=1000.0) is True
    with sqlite3.connect(db_path) as con:
        assert con.execute(
            "SELECT status_updated_at FROM a2a_tasks WHERE task_id='t1'").fetchone()[0] == 1000.0

    # Re-observing the same state is a poll, not a transition: the recorded
    # status time must not move, or every reconcile pass looks like activity.
    assert own.reconcile_observation(
        "t1", protocol.STATE_WORKING,
        remote_state=protocol.STATE_WORKING, now=1500.0) is True
    with sqlite3.connect(db_path) as con:
        assert con.execute(
            "SELECT status_updated_at FROM a2a_tasks WHERE task_id='t1'").fetchone()[0] == 1000.0

    assert own.reconcile_observation(
        "t1", protocol.STATE_COMPLETED, reply="done",
        remote_state=protocol.STATE_COMPLETED, now=2000.0) is True
    with sqlite3.connect(db_path) as con:
        completed_at, status_updated_at = con.execute(
            "SELECT completed_at, status_updated_at FROM a2a_tasks WHERE task_id='t1'"
        ).fetchone()
    assert completed_at == 2000.0
    assert status_updated_at == 2000.0


def test_get_task_and_list_tasks_agree_through_the_adapter(tmp_path):
    from gateway.config import PlatformConfig  # type: ignore

    from a2a_async_plugin import adapter as adapter_mod

    store = protocol.TaskStore(str(tmp_path / "adapter.db"))
    adapter = adapter_mod.A2AAdapter(
        PlatformConfig(enabled=True, extra={"port": 0, "agent_name": "status-ts-test"}))
    adapter.tasks = store
    adapter.gateway_runner = None
    store.create("t1", CTX, "peer")
    store.complete("t1", protocol.STATE_COMPLETED, "done")

    first = adapter._rpc_tasks_get(1, {"taskId": "t1"})["result"]["status"]["timestamp"]
    time.sleep(0.01)
    second = adapter._rpc_tasks_get(2, {"taskId": "t1"})["result"]["status"]["timestamp"]
    assert first == second

    listed = adapter._rpc_tasks_list(3, {"pageSize": 10})["result"]["tasks"]
    assert listed[0]["status"]["timestamp"] == first


def test_status_update_accepts_a_recorded_timestamp():
    event = protocol.status_update(
        "t1", CTX, protocol.STATE_WORKING, "progress",
        timestamp="2026-11-30T20:22:11.904Z")
    assert event["statusUpdate"]["status"]["timestamp"] == "2026-11-30T20:22:11.904Z"
