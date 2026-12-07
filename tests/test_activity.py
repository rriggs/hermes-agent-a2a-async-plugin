"""Read-only activity layer and dashboard-route contract tests.

The fixture builds real profile homes: config.yaml, a real TaskStore database
(schema 12), a WatchStore sharing that file, a minimal state.db, and a
conversation JSONL. The activity layer is then exercised through its public
functions with ``root=tmp_path``; no test writes through the layer.
"""

from __future__ import annotations

import hashlib
import importlib.util
import inspect
import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

from a2a_async_plugin import activity, protocol, watches


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _write_config(home: Path, *, enabled: bool = True, agents: bool = True) -> None:
    home.mkdir(parents=True, exist_ok=True)
    lines = ["plugins:", "  enabled:"]
    if enabled:
        lines.append("    - a2a-async")
    lines.append("    - other-plugin")
    if agents:
        lines += ["a2a_agents:", "  amy:", "    url: http://127.0.0.1:9999"]
    else:
        lines.append("a2a_agents: {}")
    (home / "config.yaml").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _make_task(home: Path, task_id: str, context_id: str, peer: str, *, direction: str,
               state: str, created: float, completed: float | None = None,
               reply: str = "") -> None:
    store = protocol.TaskStore(str(home / "a2a_tasks.db"))
    store.create(task_id, context_id, peer, direction=direction)
    if state == protocol.STATE_COMPLETED:
        store.complete(task_id, state, reply)
    else:
        store.set_state(task_id, state)
    with sqlite3.connect(home / "a2a_tasks.db") as conn:
        conn.execute(
            "UPDATE a2a_tasks SET created_at=?, created_iso=?, completed_at=?, status_updated_at=? "
            "WHERE task_id=?",
            (created, _iso(created), completed, completed or created, task_id),
        )
        conn.commit()


def _add_note(home: Path, task_id: str, message_id: str, text: str, ts: float, kind: str = "progress") -> None:
    with sqlite3.connect(home / "a2a_tasks.db") as conn:
        conn.execute(
            "INSERT INTO a2a_task_messages "
            "(task_id, message_id, kind, text, created_at, delivered_to_session, delivered_at, "
            " suppressed_at, suppressed_for_session) VALUES (?,?,?,?,?,?,?,?,?)",
            (task_id, message_id, kind, text, ts, "", None, None, ""),
        )
        conn.commit()


def _add_session(home: Path, session_id: str, context_id: str, title: str = "A2A task") -> None:
    with sqlite3.connect(home / "state.db") as conn:
        conn.execute(
            "CREATE TABLE sessions (id TEXT PRIMARY KEY, session_key TEXT, title TEXT, "
            "started_at REAL, message_count INTEGER)"
        )
        conn.execute(
            "INSERT INTO sessions VALUES (?,?,?,?,?)",
            (session_id, f"agent:alpha:a2a:dm:{context_id}", title, time.time() - 60, 3),
        )
        conn.commit()


def _write_conversation(home: Path, context_id: str, rows: list[dict]) -> None:
    directory = home / "a2a_conversations"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{protocol.conversation_filename(context_id)}.jsonl"
    with open(path, "w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row) + "\n")


@pytest.fixture()
def fleet(tmp_path: Path) -> dict:
    now = time.time()
    _write_config(tmp_path, enabled=True, agents=True)          # default: configured, no DB
    alpha = tmp_path / "profiles" / "alpha"
    _write_config(alpha, enabled=True, agents=True)
    _write_config(tmp_path / "profiles" / "beta", enabled=True, agents=False)   # no peers
    _write_config(tmp_path / "profiles" / "gamma", enabled=False, agents=True)  # disabled
    delta = tmp_path / "profiles" / "delta"
    _write_config(delta, enabled=True, agents=True)             # configured, no DB

    _make_task(alpha, "task-in", "ctx-in", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 3600, completed=now - 3500,
               reply="the answer")
    _make_task(alpha, "task-out", "ctx-out", "dean", direction="outbound",
               state=protocol.STATE_WORKING, created=now - 7200)
    _make_task(alpha, "task-old", "ctx-old", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 3 * 86400,
               completed=now - 3 * 86400)
    _make_task(alpha, "task-stuck", "ctx-stuck", "amy", direction="inbound",
               state=protocol.STATE_WORKING, created=now - 10 * 86400)

    _add_note(alpha, "task-in", "msg-1", "loading skills", now - 3550)
    _add_note(alpha, "task-in", "msg-2", "the answer", now - 3500, kind="result")
    _add_session(alpha, "session-in", "ctx-in")
    _write_conversation(alpha, "ctx-in", [
        {"ts": now - 3600, "role": "user", "text": "please do the thing", "task_id": "task-in", "peer": "amy"},
        {"ts": now - 3500, "role": "assistant", "text": "the answer", "task_id": "task-in"},
    ])
    _write_conversation(alpha, "ctx-out", [
        {"ts": now - 7200, "role": "user", "text": "go ask dean", "task_id": "task-out", "origin": "local"},
    ])

    watch_db = str(alpha / "a2a_tasks.db")
    watch_store = watches.WatchStore(watch_db)
    watch_store.create(
        watch_id="watch-live", session_id="session-in",
        target={"targets": [{"peer": "amy", "task_id": "task-in"}, {"peer": "dean", "task_id": "task-out"}]},
        tasks=[("amy", "task-in"), ("dean", "task-out")],
    )
    with sqlite3.connect(watch_db) as conn:
        conn.execute(
            "UPDATE a2a_watch_items SET state='working', short_state='working', errors=2, "
            "next_poll_at=? WHERE watch_id='watch-live' AND task_id='task-in'",
            (now + 30,),
        )
        conn.execute(
            "UPDATE a2a_watch_items SET next_poll_at=? "
            "WHERE watch_id='watch-live' AND task_id='task-out'",
            (now + 60,),
        )
        conn.execute(
            "INSERT INTO a2a_watch_publications (event_id, watch_id, content, metadata_json, "
            "created_at, attempts, next_attempt_at, published_at) VALUES (?,?,?,?,?,?,?,NULL)",
            ("evt-1", "watch-live", "{}", "{}", now, 1, now),
        )
        conn.execute(
            "INSERT INTO a2a_watch_items (watch_id, peer, task_id, state, short_state, errors, "
            "next_poll_at, completed_at, updated_at) "
            "VALUES ('watch-live','amy','task-old','done','completed',0,?,?,?)",
            (now + 5, now - 10, now - 10),
        )
        conn.commit()
    watch_store.create(
        watch_id="watch-done", session_id="session-in", target={"targets": [{"peer": "amy"}]},
        tasks=[("amy", "task-in")],
    )
    with sqlite3.connect(watch_db) as conn:
        conn.execute("UPDATE a2a_watches SET state='complete' WHERE watch_id='watch-done'")
        conn.commit()
    watch_store.create(
        watch_id="watch-due", session_id="session-in", target={"targets": [{"peer": "amy"}]},
        tasks=[("amy", "task-due")],
    )
    watch_store.create(
        watch_id="watch-paused", session_id="session-in", target={"targets": [{"peer": "amy"}]},
        tasks=[("amy", "task-paused")],
    )
    watch_store.create(
        watch_id="watch-expired", session_id="session-in", target={"targets": [{"peer": "amy"}]},
        tasks=[("amy", "task-expired")],
    )
    with sqlite3.connect(watch_db) as conn:
        conn.execute(
            "UPDATE a2a_watch_items SET state='working', short_state='working', next_poll_at=0 "
            "WHERE watch_id='watch-due'"
        )
        conn.execute("UPDATE a2a_watches SET state='paused' WHERE watch_id='watch-paused'")
        conn.execute(
            "UPDATE a2a_watch_items SET next_poll_at=? WHERE watch_id='watch-paused'",
            (now + 30,),
        )
        conn.execute(
            "UPDATE a2a_watch_items SET state='working', short_state='working', next_poll_at=0 "
            "WHERE watch_id='watch-expired'"
        )
        conn.execute(
            "UPDATE a2a_watches SET expires_at=? WHERE watch_id='watch-expired'", (now - 60,)
        )
        conn.commit()
    return {"root": tmp_path, "alpha": alpha, "now": now}


def test_overview_lists_only_enabled_and_configured_profiles(fleet):
    data = activity.overview("24h", root=fleet["root"], now=fleet["now"])
    names = [row["profile"] for row in data["items"]]
    assert "beta" not in names          # enabled but no a2a_agents
    assert "gamma" not in names         # a2a-async not enabled
    assert set(names) == {"default", "alpha", "delta"}
    by_name = {row["profile"]: row for row in data["items"]}
    alpha = by_name["alpha"]
    assert alpha["state"] == "active"
    assert alpha["direction"] == "in+out"
    assert alpha["working"] == 2        # task-out and the old stuck task
    assert alpha["done"] == 1
    assert alpha["failed"] == 0
    assert alpha["watches"] == 4
    assert "home" not in alpha
    assert by_name["delta"]["state"] == "inactive"
    assert by_name["delta"]["db_present"] is False


def test_task_window_keeps_old_non_terminal_tasks_only(fleet):
    recent = activity.list_tasks(window="24h", root=fleet["root"], now=fleet["now"])
    ids = {item["task_id"] for item in recent["items"]}
    assert "task-in" in ids and "task-out" in ids
    assert "task-old" not in ids        # completed three days ago
    assert "task-stuck" in ids          # non-terminal, however old
    week = activity.list_tasks(window="7d", root=fleet["root"], now=fleet["now"])
    assert "task-old" in {item["task_id"] for item in week["items"]}


def test_task_filters_match_profile_and_direction(fleet):
    inbound = activity.list_tasks(profile="alpha", direction="inbound",
                                  window="24h", root=fleet["root"], now=fleet["now"])
    assert inbound["total"] == 2
    assert all(item["direction"] == "inbound" for item in inbound["items"])
    outbound = activity.list_tasks(profile="alpha", direction="outbound",
                                   window="24h", root=fleet["root"], now=fleet["now"])
    assert [item["task_id"] for item in outbound["items"]] == ["task-out"]


def test_inbound_detail_has_request_note_session_and_output(fleet):
    detail = activity.task_detail("task-in", "alpha", root=fleet["root"], now=fleet["now"])
    assert detail is not None
    assert detail["direction"] == "inbound"
    assert [row["text"] for row in detail["conversation"]] == ["please do the thing", "the answer"]
    assert [row["text"] for row in detail["notes"]] == ["loading skills", "the answer"]
    assert detail["session"]["id"] == "session-in"
    assert detail["trace"]["available"] is True
    assert detail["output"]["text"] == "the answer"
    assert activity.task_notes("task-in", "alpha", root=fleet["root"]) == detail["notes"]


def test_outbound_detail_says_peer_trace_is_not_exported(fleet):
    detail = activity.task_detail("task-out", "alpha", root=fleet["root"], now=fleet["now"])
    assert detail is not None
    assert detail["direction"] == "outbound"
    assert detail["session"] is None
    assert detail["trace"]["available"] is False
    assert "not exported" in detail["trace"]["reason"]
    assert [row["text"] for row in detail["conversation"]] == ["go ask dean"]
    assert detail["output"]["text"] == ""


def test_unreadable_or_absent_task_returns_none(fleet):
    assert activity.task_detail("nope", "alpha", root=fleet["root"]) is None
    assert activity.task_detail("task-in", "delta", root=fleet["root"]) is None
    assert activity.task_detail("task-in", "unknown", root=fleet["root"]) is None


def test_watches_are_active_only_and_carry_item_state(fleet):
    data = activity.list_watches(root=fleet["root"], now=fleet["now"])
    assert data["total"] == 4
    by_id = {watch["watch_id"]: watch for watch in data["items"]}
    assert set(by_id) == {"watch-live", "watch-due", "watch-paused", "watch-expired"}
    watch = by_id["watch-live"]
    assert watch["state"] == "active"
    assert watch["item_count"] == 3 and watch["targets"] == 2
    assert watch["errors"] == 2
    assert watch["queued_publications"] == 1
    assert watch["next_poll_at"] == fleet["now"] + 30
    assert {item["peer"] for item in watch["items"]} == {"amy", "dean"}
    done = [item for item in watch["items"] if item["state"] == "done"]
    assert done and done[0]["completed_at"] == fleet["now"] - 10
    assert by_id["watch-due"]["next_poll_at"] == 0.0
    assert by_id["watch-paused"]["next_poll_at"] is None
    assert by_id["watch-expired"]["next_poll_at"] is None


def test_every_connection_is_read_only_and_nothing_changes(fleet):
    db = fleet["alpha"] / "a2a_tasks.db"
    state = fleet["alpha"] / "state.db"
    before = _snapshot(db), _snapshot(state)
    uris: list[str] = []
    original = activity.sqlite3.connect

    def recording_connect(database, *args, **kwargs):
        uris.append(str(database))
        return original(database, *args, **kwargs)

    activity.sqlite3.connect = recording_connect
    try:
        activity.overview("all", root=fleet["root"], now=fleet["now"])
        activity.list_tasks(window="all", root=fleet["root"], now=fleet["now"])
        activity.task_detail("task-in", "alpha", root=fleet["root"], now=fleet["now"])
        activity.task_notes("task-in", "alpha", root=fleet["root"])
        activity.list_watches(root=fleet["root"], now=fleet["now"])
    finally:
        activity.sqlite3.connect = original
    assert uris and all("mode=ro" in uri for uri in uris)
    probe = activity._connect(db)
    try:
        assert probe.execute("PRAGMA query_only").fetchone()[0] == 1
    finally:
        probe.close()
    assert (_snapshot(db), _snapshot(state)) == before


def test_profile_symlink_outside_root_is_excluded(tmp_path):
    root = tmp_path / "hermes"
    _write_config(root, enabled=True, agents=True)
    outside = tmp_path / "outside-profile"
    _write_config(outside, enabled=True, agents=True)
    (root / "profiles").mkdir()
    (root / "profiles" / "rogue").symlink_to(outside, target_is_directory=True)
    refs = activity.list_local_profiles(root=root)
    assert {ref.name for ref in refs} == {"default"}


def test_conversation_uses_writer_filename_and_stays_inside(tmp_path):
    root = tmp_path / "hermes"
    _write_config(root, enabled=True, agents=True)
    alpha = root / "profiles" / "alpha"
    _write_config(alpha, enabled=True, agents=True)
    now = time.time()
    _make_task(alpha, "task-dot", "ctx.with.dot", "amy", direction="inbound",
               state=protocol.STATE_WORKING, created=now - 60)
    protocol.persist_message(
        "ctx.with.dot", "user", "dotted request", "task-dot",
        conv_dir=alpha / "a2a_conversations",
    )
    detail = activity.task_detail("task-dot", "alpha", root=root, now=now)
    assert detail is not None
    assert [row["text"] for row in detail["conversation"]] == ["dotted request"]

    _make_task(alpha, "task-evil", "../../outside", "amy", direction="inbound",
               state=protocol.STATE_WORKING, created=now - 60)
    outside = tmp_path / "outside.jsonl"
    outside.write_text(
        json.dumps({"ts": now, "role": "user", "text": "LEAK", "task_id": "task-evil"}) + "\n",
        encoding="utf-8",
    )
    detail = activity.task_detail("task-evil", "alpha", root=root, now=now)
    assert detail is not None
    assert detail["conversation"] == []

    beta = root / "profiles" / "beta"
    _write_config(beta, enabled=True, agents=True)
    _make_task(beta, "task-link", "ctx-link", "amy", direction="inbound",
               state=protocol.STATE_WORKING, created=now - 60)
    evil = tmp_path / "evil-conversations"
    evil.mkdir()
    (evil / f"{protocol.conversation_filename('ctx-link')}.jsonl").write_text(
        json.dumps({"ts": now, "role": "user", "text": "LEAK", "task_id": "task-link"}) + "\n",
        encoding="utf-8",
    )
    (beta / "a2a_conversations").symlink_to(evil, target_is_directory=True)
    detail = activity.task_detail("task-link", "beta", root=root, now=now)
    assert detail is not None
    assert detail["conversation"] == []

    _make_task(alpha, "task-file", "ctx-file", "amy", direction="inbound",
               state=protocol.STATE_WORKING, created=now - 60)
    file_leak = tmp_path / "leak-file.jsonl"
    file_leak.write_text(
        json.dumps({"ts": now, "role": "user", "text": "LEAK", "task_id": "task-file"}) + "\n",
        encoding="utf-8",
    )
    inside = alpha / "a2a_conversations"
    inside.mkdir(exist_ok=True)
    (inside / f"{protocol.conversation_filename('ctx-file')}.jsonl").symlink_to(file_leak)
    detail = activity.task_detail("task-file", "alpha", root=root, now=now)
    assert detail is not None
    assert detail["conversation"] == []


def test_store_symlinks_outside_home_are_ignored(tmp_path):
    root = tmp_path / "hermes"
    _write_config(root, enabled=True, agents=True)
    alpha = root / "profiles" / "alpha"
    _write_config(alpha, enabled=True, agents=True)
    beta = root / "profiles" / "beta"
    _write_config(beta, enabled=True, agents=True)
    now = time.time()
    _make_task(alpha, "task-alpha", "ctx-alpha", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 60, completed=now - 30)
    outside_tasks = tmp_path / "outside-tasks.db"
    (alpha / "a2a_tasks.db").rename(outside_tasks)
    (alpha / "a2a_tasks.db").symlink_to(outside_tasks)
    overview = {row["profile"]: row for row in activity.overview(root=root, now=now)["items"]}
    assert overview["alpha"]["db_present"] is False
    assert activity.list_tasks(profile="alpha", root=root, now=now)["total"] == 0
    assert activity.task_detail("task-alpha", "alpha", root=root, now=now) is None

    _make_task(beta, "task-beta", "ctx-beta", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 60, completed=now - 30)
    _add_session(beta, "session-beta", "ctx-beta")
    outside_state = tmp_path / "outside-state.db"
    (beta / "state.db").rename(outside_state)
    (beta / "state.db").symlink_to(outside_state)
    detail = activity.task_detail("task-beta", "beta", root=root, now=now)
    assert detail is not None
    assert detail["session"] is None
    assert detail["trace"]["available"] is False


def test_each_activity_timestamp_qualifies_independently(tmp_path):
    root = tmp_path / "hermes"
    _write_config(root, enabled=True, agents=True)
    alpha = root / "profiles" / "alpha"
    _write_config(alpha, enabled=True, agents=True)
    now = time.time()
    db = alpha / "a2a_tasks.db"
    _make_task(alpha, "completion-only", "ctx-c", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 3 * 86400, completed=now - 60)
    _make_task(alpha, "status-only", "ctx-s", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 3 * 86400,
               completed=now - 3 * 86400)
    _make_task(alpha, "deferred-only", "ctx-d", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 3 * 86400,
               completed=now - 3 * 86400)
    _make_task(alpha, "message-only", "ctx-m", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 3 * 86400,
               completed=now - 3 * 86400)
    _make_task(alpha, "creation-only", "ctx-n", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 60, completed=now - 60)
    _add_note(alpha, "message-only", "msg-only", "recent", now - 60)
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE a2a_tasks SET status_updated_at=? WHERE task_id='completion-only'",
                     (now - 3 * 86400,))
        conn.execute("UPDATE a2a_tasks SET status_updated_at=? WHERE task_id='status-only'",
                     (now - 60,))
        conn.execute("UPDATE a2a_tasks SET status_updated_at=?, deferred_at=? "
                     "WHERE task_id='deferred-only'",
                     (now - 3 * 86400, now - 60))
        conn.execute("UPDATE a2a_tasks SET status_updated_at=? WHERE task_id='message-only'",
                     (now - 3 * 86400,))
        conn.execute("UPDATE a2a_tasks SET completed_at=0, status_updated_at=0 "
                     "WHERE task_id='creation-only'")
        conn.commit()
    ids = {item["task_id"] for item in activity.list_tasks(root=root, now=now)["items"]}
    assert ids == {"completion-only", "status-only", "deferred-only", "message-only", "creation-only"}


def test_display_limit_uses_message_aware_order(tmp_path):
    root = tmp_path / "hermes"
    _write_config(root, enabled=True, agents=True)
    alpha = root / "profiles" / "alpha"
    _write_config(alpha, enabled=True, agents=True)
    now = time.time()
    _make_task(alpha, "old-with-message", "ctx-om", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 2 * 86400,
               completed=now - 2 * 86400)
    _add_note(alpha, "old-with-message", "msg-late", "late message", now - 60)
    _make_task(alpha, "newer", "ctx-new", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 3600, completed=now - 3600)
    data = activity.list_tasks(limit=1, root=root, now=now)
    assert data["total"] == 2
    assert [item["task_id"] for item in data["items"]] == ["old-with-message"]


def test_window_uses_recent_activity_not_only_creation(tmp_path):
    root = tmp_path / "hermes"
    _write_config(root, enabled=True, agents=True)
    alpha = root / "profiles" / "alpha"
    _write_config(alpha, enabled=True, agents=True)
    now = time.time()
    _make_task(alpha, "recent-complete", "ctx-rc", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 3 * 86400, completed=now - 60)
    _make_task(alpha, "thirty-old", "ctx-30", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 30 * 3600,
               completed=now - 30 * 3600)
    _make_task(alpha, "old-done", "ctx-od", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 3 * 86400,
               completed=now - 3 * 86400)
    _make_task(alpha, "old-message", "ctx-om", "amy", direction="inbound",
               state=protocol.STATE_COMPLETED, created=now - 4 * 86400,
               completed=now - 4 * 86400)
    _add_note(alpha, "old-message", "msg-old", "still alive", now - 30)
    _make_task(alpha, "old-open", "ctx-oo", "amy", direction="inbound",
               state=protocol.STATE_WORKING, created=now - 10 * 86400)

    default = activity.list_tasks(root=root, now=now)
    ids = {item["task_id"] for item in default["items"]}
    assert {"recent-complete", "old-message", "old-open"} <= ids
    assert "thirty-old" not in ids
    assert "old-done" not in ids
    assert activity.list_tasks(window="48h", root=root, now=now)["total"] >= 3
    assert "thirty-old" in {
        item["task_id"] for item in activity.list_tasks(window="48h", root=root, now=now)["items"]
    }
    overview = activity.overview(root=root, now=now)["items"][0]
    assert overview["done"] == 1
    assert overview["working"] == 1
    assert overview["task_count"] == 3
    assert overview["state"] == "active"
    assert overview["last_activity"] == pytest.approx(now - 30, abs=1)


def test_counts_and_totals_are_not_truncated(tmp_path):
    root = tmp_path / "hermes"
    _write_config(root, enabled=True, agents=True)
    alpha = root / "profiles" / "alpha"
    _write_config(alpha, enabled=True, agents=True)
    now = time.time()
    db = alpha / "a2a_tasks.db"
    store = protocol.TaskStore(str(db))
    store.create("task-0", "ctx-0", "amy", direction="inbound")
    with sqlite3.connect(db) as conn:
        conn.execute(
            "UPDATE a2a_tasks SET state=?, created_at=?, created_iso=?, status_updated_at=? "
            "WHERE task_id='task-0'",
            (protocol.STATE_WORKING, now - 60, _iso(now - 60), now - 60),
        )
        conn.executemany(
            "INSERT INTO a2a_tasks (task_id, context_id, peer, direction, state, "
            "created_at, created_iso, status_updated_at) VALUES (?,?,?,?,?,?,?,?)",
            [
                (f"task-{i}", f"ctx-{i}", "amy", "inbound", protocol.STATE_WORKING,
                 now - 60, _iso(now - 60), now - 60)
                for i in range(1, 1001)
            ],
        )
        conn.commit()
    overview = activity.overview("24h", root=root, now=now)["items"][0]
    assert overview["working"] == 1001
    assert overview["task_count"] == 1001
    listed = activity.list_tasks(window="24h", limit=10, root=root, now=now)
    assert listed["total"] == 1001
    assert len(listed["items"]) == 10


def test_reader_tolerates_an_older_task_schema(tmp_path):
    root = tmp_path / "hermes"
    _write_config(root, enabled=True, agents=True)
    alpha = root / "profiles" / "alpha"
    _write_config(alpha, enabled=True, agents=True)
    now = time.time()
    db = alpha / "a2a_tasks.db"
    with sqlite3.connect(db) as conn:
        conn.execute(
            "CREATE TABLE a2a_tasks (task_id TEXT PRIMARY KEY, context_id TEXT, peer TEXT, "
            "direction TEXT, state TEXT, created_at REAL, completed_at REAL, created_iso TEXT)"
        )
        conn.execute(
            "INSERT INTO a2a_tasks VALUES (?,?,?,?,?,?,?,?)",
            ("old-task", "ctx-old", "amy", "inbound", protocol.STATE_COMPLETED,
             now - 60, now - 30, _iso(now - 60)),
        )
        conn.commit()
    listed = activity.list_tasks(window="all", root=root, now=now)
    assert listed["total"] == 1
    assert listed["items"][0]["task_id"] == "old-task"
    assert listed["items"][0]["last_activity"] == now - 30
    overview = activity.overview("all", root=root, now=now)["items"][0]
    assert overview["task_count"] == 1
    assert overview["done"] == 1


def test_symlink_loop_store_does_not_break_other_profiles(tmp_path):
    root = tmp_path / "hermes"
    _write_config(root, enabled=True, agents=True)
    alpha = root / "profiles" / "alpha"
    _write_config(alpha, enabled=True, agents=True)
    (alpha / "a2a_tasks.db").symlink_to(alpha / "a2a_tasks.db")
    beta = root / "profiles" / "beta"
    _write_config(beta, enabled=True, agents=True)
    now = time.time()
    _make_task(beta, "task-beta", "ctx-beta", "amy", direction="inbound",
               state=protocol.STATE_WORKING, created=now - 60)
    overview = {row["profile"]: row for row in activity.overview(root=root, now=now)["items"]}
    assert overview["alpha"]["db_present"] is False
    assert overview["beta"]["state"] == "active"
    listed = activity.list_tasks(root=root, now=now)
    assert listed["total"] == 1
    assert listed["items"][0]["profile"] == "beta"
    assert activity.list_watches(root=root, now=now)["total"] == 0


def _snapshot(path: Path) -> str:
    with sqlite3.connect(f"file:{path}?mode=ro", uri=True) as conn:
        return hashlib.sha256("\n".join(conn.iterdump()).encode("utf-8")).hexdigest()


def test_activity_layer_has_no_network_client():
    source = (Path(__file__).resolve().parents[1] / "a2a_async_plugin" / "activity.py").read_text(encoding="utf-8")
    for forbidden in ("urllib.request", "http.client", "import requests", "import aiohttp", "import httpx"):
        assert forbidden not in source


def test_dashboard_manifest_and_routes_are_get_only():
    pytest.importorskip("fastapi")
    repo = Path(__file__).resolve().parents[1]
    manifest = json.loads((repo / "dashboard" / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["name"] == "a2a-async"
    assert manifest["tab"]["path"] == "/a2a"
    for key in ("entry", "css", "api"):
        assert (repo / "dashboard" / manifest[key]).is_file()

    spec = importlib.util.spec_from_file_location(
        "a2a_dashboard_plugin_api", repo / "dashboard" / "plugin_api.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    methods = set()
    paths = set()
    for route in module.router.routes:
        methods |= set(route.methods or ())
        paths.add(route.path)
        endpoint = getattr(route, "endpoint", None)
        if endpoint is not None:
            assert not inspect.iscoroutinefunction(endpoint), route.path
    assert methods <= {"GET"}, methods
    assert {"/overview", "/tasks", "/tasks/{task_id}", "/tasks/{task_id}/notes", "/watches"} <= paths

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    module.activity.overview = lambda window: {"items": [], "total": 0, "window": window}
    seen: dict = {}

    def _detail(task_id, profile):
        seen.update({"task_id": task_id, "profile": profile})
        return None

    module.activity.task_detail = _detail
    app = FastAPI()
    app.include_router(module.router)
    client = TestClient(app)
    assert client.get("/overview?window=24h").json()["window"] == "24h"
    assert client.post("/overview").status_code == 405
    # The dashboard reserves ``profile`` for its own plugin-host scope. The
    # cross-profile selector must be a different parameter, or a secondary
    # profile request is refused before the handler runs.
    assert client.get("/tasks/task-x?profile=sven&task_profile=alpha").status_code == 404
    assert seen == {"task_id": "task-x", "profile": "alpha"}
