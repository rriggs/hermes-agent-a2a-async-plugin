"""Session ownership of A2A tasks, and the message backlog that waits for an owner.

Requirements this module implements:

* A task is either **unowned** or **owned by exactly one session**. Ownership belongs to the
  session, not to any individual await: cancelling a watch stops polling but leaves the owner in
  place; only an explicit release, or the end of the session, gives ownership up.
* Awaiting an unowned task acquires it implicitly. Awaiting a task owned by another session is
  refused.
* While unowned, every message the task produces is queued here. Nothing polls an unowned task;
  the backlog is pulled from the peer when a session acquires or awaits it, and delivered to that
  session once, in order.
* Adoption is final. A session that released a task and finds it owned by another gets a "lost"
  outcome on resume, never the task back.
* A task left unowned is cancelled remotely after ``unowned_cancel_after_s`` (default 1 day) and
  abandoned after ``unowned_ttl_s`` (default 7 days). Both are configurable.

All ownership transitions are single UPDATE statements with the owner in the WHERE clause, so two
live sessions racing for the same task resolve to one winner at the SQLite level.
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
import time
from typing import Any, Iterable, Optional

from . import protocol

# State buckets used by the lifecycle timers.
TERMINAL_REMOTE_STATES = frozenset(protocol.TERMINAL_STATES)


def publication_task_ids(metadata_json: Any) -> set[str]:
    """Task ids a publication names: ``task_id`` or a ``tasks`` list in the peer/task form."""
    try:
        meta = json.loads(metadata_json) if metadata_json else {}
    except (TypeError, ValueError):
        return set()
    if not isinstance(meta, dict):
        return set()
    ids: set[str] = set()
    task_id = str(meta.get("task_id") or "")
    if task_id:
        ids.add(task_id)
    for listed in meta.get("tasks") or []:
        name = str(listed)
        if "/" in name:
            name = name.rsplit("/", 1)[-1]
        if name:
            ids.add(name)
    return ids


def publication_names_task(metadata_json: Any, task_id: str) -> bool:
    """True when a publication row names ``task_id``.

    A publication names its task either as "task_id" or inside a "tasks" list; the list holds the
    production "peer/task" form. Metadata is parsed in Python rather than with ``json_extract`` so
    one malformed row cannot make a release or a cancel fail (and strand the task's ownership).
    """
    return str(task_id) in publication_task_ids(metadata_json)


class OwnershipConflict(RuntimeError):
    """Another session owns the task; acquisition is atomic, so nothing is claimed."""

    def __init__(self, task_id: str, owner: str) -> None:
        super().__init__(f"task {task_id} is owned by another session")
        self.task_id = task_id
        self.owner = owner


class RevisionConflict(RuntimeError):
    """A message moved to a revision the caller did not read; nothing was acknowledged.

    Raised from ``consume_if_owned`` under the write lock, before any task-state or delivery
    write, so a caller that catches it can re-read and return the newer content instead.
    """

    def __init__(self, task_id: str, message_ids: list[str]) -> None:
        self.task_id = task_id
        self.message_ids = list(message_ids)
        super().__init__(
            f"task {task_id}: revision changed for {', '.join(self.message_ids)}")


class OwnershipStore:
    """Profile-scoped ownership + message queue for A2A task records."""

    def __init__(self, db_path: Optional[str] = None) -> None:
        self.db_path = db_path or protocol.TaskStore._resolve_db_path(None)

    # -- connection -------------------------------------------------------
    @contextlib.contextmanager
    def _session(self):
        con = self._connect()
        try:
            yield con
            con.commit()
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

    def _connect(self) -> sqlite3.Connection:
        con = sqlite3.connect(self.db_path, timeout=10)
        con.execute("PRAGMA journal_mode=WAL")
        con.row_factory = sqlite3.Row
        version = int(con.execute("PRAGMA user_version").fetchone()[0])
        if version != protocol.A2A_TASK_SCHEMA_VERSION:
            protocol.TaskStore._ensure_db(con)
        return con

    def unowned_count_readonly(self) -> int:
        """Unowned outbound tasks that the maintenance sweeps still have to act on.

        Read without migrating. Never-awaited submissions count too: they are unowned from
        creation, and excluding them here meant the poller never started and no timer ever
        saw them (issue #16; they sat in SUBMITTED/WORKING for weeks).
        """
        import os
        if not self.db_path or not os.path.exists(self.db_path):
            return 0
        terminal = tuple(TERMINAL_REMOTE_STATES)
        placeholders = ",".join("?" * len(terminal))
        try:
            con = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True, timeout=5)
            try:
                if con.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='a2a_tasks'"
                ).fetchone() is None:
                    return 0
                row = con.execute(
                    f"""SELECT COUNT(*) FROM a2a_tasks
                        WHERE owner_session_id='' AND direction='outbound'
                          AND (released_by_session_id!='' OR state NOT IN ({placeholders}))""",
                    terminal).fetchone()
            finally:
                con.close()
        except sqlite3.Error:
            return 0
        return int(row[0]) if row else 0

    # -- ownership --------------------------------------------------------
    def acquire(self, task_id: str, session_id: str, now: Optional[float] = None) -> bool:
        """Take ownership of ``task_id`` for ``session_id``; False when another session owns it."""
        if not task_id or not session_id:
            return False
        now = time.time() if now is None else now
        with self._session() as con:
            cur = con.execute(
                """UPDATE a2a_tasks
                      SET owner_session_id=?, owned_at=?, released_at=0, unowned_since=0,
                          -- Keep the releasing session on record when someone ELSE adopts, so
                          -- that session learns on resume that the task is lost (final). A
                          -- session re-acquiring its own released task clears the record.
                          released_by_session_id=CASE WHEN released_by_session_id=? THEN ''
                                                      ELSE released_by_session_id END
                    WHERE task_id=? AND (owner_session_id='' OR owner_session_id=?)""",
                (session_id, now, session_id, task_id, session_id))
            if cur.rowcount == 1:
                self._clear_foreign_suppression(con, [task_id], session_id)
            return cur.rowcount == 1

    @staticmethod
    def _clear_foreign_suppression(con: sqlite3.Connection, task_ids: Iterable[str],
                                   session_id: str) -> None:
        """Reevaluate suppression that was justified by a DIFFERENT session's delivery.

        ``suppressed_for_session`` names the session whose delivered row covered the
        suppressed one. That justification does not transfer with ownership: an adopter
        never received the body. Clearing these marks inside the adoption transaction means
        the backlog replay (which runs before any poll) sees them. Canonical duplicate
        suppression (``suppressed_for_session=''``) is representation-level and stays in
        force, so adoption cannot resurrect a progress copy beside its artifact, and a
        session re-acquiring its own task keeps its own covered rows suppressed.
        """
        ids = [task_id for task_id in task_ids if task_id]
        if not ids or not session_id:
            return
        marks = ",".join("?" for _ in ids)
        con.execute(
            f"""UPDATE a2a_task_messages
                   SET suppressed_at=NULL, suppressed_for_session=''
                 WHERE task_id IN ({marks}) AND suppressed_at IS NOT NULL
                   AND delivered_at IS NULL
                   AND suppressed_for_session NOT IN ('', ?)""",
            (*ids, session_id))

    def release(self, task_id: str, session_id: str, now: Optional[float] = None) -> bool:
        """Give up ownership; the task becomes adoptable by any session."""
        if not task_id or not session_id:
            return False
        now = time.time() if now is None else now
        with self._session() as con:
            cur = con.execute(
                """UPDATE a2a_tasks
                      SET owner_session_id='', released_by_session_id=?, released_at=?,
                          unowned_since=?
                    WHERE task_id=? AND owner_session_id=?""",
                (session_id, now, now, task_id, session_id))
            if cur.rowcount == 1:
                # Same transaction as the ownership change: a publication cannot slip through
                # between "released" and "its undelivered events were dropped".
                self._drop_publications(con, task_id)
            return cur.rowcount == 1

    def release_all(self, session_id: str, now: Optional[float] = None) -> int:
        """Release every task this session owns, including ones with a live watch."""
        if not session_id:
            return 0
        now = time.time() if now is None else now
        with self._session() as con:
            owned = [row["task_id"] for row in con.execute(
                "SELECT task_id FROM a2a_tasks WHERE owner_session_id=?", (session_id,))]
            cur = con.execute(
                """UPDATE a2a_tasks
                      SET owner_session_id='', released_by_session_id=?, released_at=?,
                          unowned_since=?
                    WHERE owner_session_id=?""",
                (session_id, now, now, session_id))
            for task_id in owned:
                self._drop_publications(con, task_id)
            return cur.rowcount

    def release_many(self, task_ids: Optional[Iterable[str]], session_id: str,
                     now: Optional[float] = None
                     ) -> tuple[list[str], list[str], int, dict[str, set[str]]]:
        """Release a set of tasks atomically.

        Returns ``(released, refused, watches_stopped, dropped_events)`` where ``dropped_events``
        maps each deleted outbox event id to the task ids it named. Counting the deletions inside
        the transaction is the only race-free source for the batch total.

        ``task_ids=None`` releases every task the session owns, selected under the same write
        lock. Every explicit task must currently be owned by ``session_id``; if any is not,
        nothing changes and every id is refused: a partial release would leave the operator
        unsure which tasks moved. Watch cleanup runs in this same transaction, so a task the
        session reacquires after the commit keeps its new watch and pending delivery.
        """
        if not session_id:
            return [], [], 0, {}
        now = time.time() if now is None else now
        with self._session() as con:
            if not con.in_transaction:
                con.execute("BEGIN IMMEDIATE")
            if task_ids is None:
                # Snapshot inside the lock: a task acquired after this point keeps its ownership
                # and must not have its watch or pending delivery removed by this release.
                ids = [str(row["task_id"]) for row in con.execute(
                    """SELECT task_id FROM a2a_tasks WHERE owner_session_id=?
                        ORDER BY created_at, task_id""", (session_id,))]
            else:
                ids = list(dict.fromkeys(str(t) for t in task_ids if t))
            if not ids:
                return [], [], 0, {}
            marks = ",".join("?" for _ in ids)
            rows = con.execute(
                f"SELECT task_id, owner_session_id FROM a2a_tasks WHERE task_id IN ({marks})",
                (*ids,)).fetchall()
            owners = {str(r["task_id"]): str(r["owner_session_id"] or "") for r in rows}
            refused = [task_id for task_id in ids if owners.get(task_id) != session_id]
            if refused:
                return [], refused, 0, {}
            con.execute(
                f"""UPDATE a2a_tasks
                      SET owner_session_id='', released_by_session_id=?, released_at=?,
                          unowned_since=?
                    WHERE task_id IN ({marks})""",
                (session_id, now, now, *ids))
            dropped: dict[str, set[str]] = {}
            for task_id in ids:
                dropped.update(self._drop_publications(con, task_id))
            from . import watches as watches_mod
            stopped = watches_mod.WatchStore.cleanup_for_released_tasks(
                con, session_id, ids, now)
            return ids, [], stopped, dropped

    def transfer_many(self, task_ids: Iterable[str], from_session: str, to_session: str,
                      now: Optional[float] = None
                      ) -> tuple[list[str], list[str], int, dict[str, set[str]]]:
        """Move ownership of a set of tasks atomically.

        Returns ``(transferred, refused, watches_stopped, dropped_events)``. The ownership change,
        the previous owner's pending-delivery removal and its watch cleanup share one transaction.

        All tasks must be owned by ``from_session`` and the two sessions must differ. The
        ownership change and the removal of the previous owner's pending publications for those
        tasks commit together; undelivered peer messages stay queued for the new owner.
        """
        ids = list(dict.fromkeys(str(t) for t in task_ids if t))
        if not ids or not from_session or not to_session or from_session == to_session:
            return [], ids, 0, {}
        now = time.time() if now is None else now
        marks = ",".join("?" for _ in ids)
        with self._session() as con:
            if not con.in_transaction:
                con.execute("BEGIN IMMEDIATE")
            rows = con.execute(
                f"SELECT task_id, owner_session_id FROM a2a_tasks WHERE task_id IN ({marks})",
                (*ids,)).fetchall()
            owners = {str(r["task_id"]): str(r["owner_session_id"] or "") for r in rows}
            refused = [task_id for task_id in ids
                       if owners.get(task_id) != from_session]
            if refused:
                return [], refused, 0, {}
            con.execute(
                f"""UPDATE a2a_tasks
                      SET owner_session_id=?, owned_at=?, released_at=0, unowned_since=0,
                          released_by_session_id=''
                    WHERE task_id IN ({marks})""",
                (to_session, now, *ids))
            # The receiving session has not seen anything the previous owner's
            # deliveries covered; reevaluate those suppressions before its replay.
            self._clear_foreign_suppression(con, ids, to_session)
            dropped: dict[str, set[str]] = {}
            for task_id in ids:
                dropped.update(self._drop_publications(con, task_id))
            from . import watches as watches_mod
            stopped = watches_mod.WatchStore.cleanup_for_released_tasks(
                con, from_session, ids, now)
            return ids, [], stopped, dropped

    def reclaim(self, session_id: str, now: Optional[float] = None) -> tuple[list[str], list[str]]:
        """Re-acquire what ``session_id`` released before it ended.

        Returns ``(reclaimed, lost)``: tasks still unowned (now ours again) and tasks another
        session adopted while we were away (final -- they are not coming back).
        """
        if not session_id:
            return [], []
        now = time.time() if now is None else now
        with self._session() as con:
            rows = con.execute(
                """SELECT task_id, owner_session_id FROM a2a_tasks
                    WHERE released_by_session_id=?""",
                (session_id,)).fetchall()
        reclaimed: list[str] = []
        lost: list[str] = []
        for row in rows:
            task_id, owner = row["task_id"], str(row["owner_session_id"] or "")
            if owner and owner != session_id:
                lost.append(task_id)
                continue
            if self.acquire(task_id, session_id, now):
                reclaimed.append(task_id)
                continue
            # Lost the race to another session between the SELECT and the UPDATE.
            lost.append(task_id)
        with self._session() as con:
            for task_id in reclaimed + lost:
                con.execute(
                    "UPDATE a2a_tasks SET released_by_session_id='' WHERE task_id=?",
                    (task_id,))
        return reclaimed, lost

    @staticmethod
    def _drop_publications(con: sqlite3.Connection, task_id: str) -> dict[str, set[str]]:
        """Delete pending deliveries naming ``task_id``; returns event id -> named tasks."""
        rows = con.execute(
            "SELECT event_id, metadata_json FROM a2a_watch_publications"
            " WHERE published_at IS NULL").fetchall()
        dropped: dict[str, set[str]] = {}
        for row in rows:
            named = publication_task_ids(row["metadata_json"])
            if task_id in named:
                con.execute("DELETE FROM a2a_watch_publications WHERE event_id=?",
                            (row["event_id"],))
                dropped[str(row["event_id"])] = named
        return dropped

    def owner(self, task_id: str) -> str:
        with self._session() as con:
            row = con.execute(
                "SELECT owner_session_id FROM a2a_tasks WHERE task_id=?", (task_id,)).fetchone()
        return str(row["owner_session_id"] or "") if row else ""

    def owners(self, task_ids: Iterable[str]) -> dict[str, str]:
        ids = [str(t) for t in task_ids if t]
        if not ids:
            return {}
        marks = ",".join("?" for _ in ids)
        with self._session() as con:
            rows = con.execute(
                f"SELECT task_id, owner_session_id FROM a2a_tasks WHERE task_id IN ({marks})",
                ids).fetchall()
        return {row["task_id"]: str(row["owner_session_id"] or "") for row in rows}

    def owned_ids(self, session_id: str) -> list[str]:
        """Task ids currently owned by ``session_id``, oldest first."""
        if not session_id:
            return []
        with self._session() as con:
            rows = con.execute(
                """SELECT task_id FROM a2a_tasks WHERE owner_session_id=?
                    ORDER BY created_at, task_id""", (session_id,)).fetchall()
        return [str(row["task_id"]) for row in rows]

    # -- message backlog --------------------------------------------------
    def add_message(self, task_id: str, message_id: str, kind: str, text: str,
                    now: Optional[float] = None, *, update_existing: bool = False) -> bool:
        """Record one peer message; True when it was new (idempotent per message id).

        ``update_existing`` is for artifacts, whose id is stable while their content changes
        between snapshots: a changed body updates the row in place and re-queues it (a delivered
        working revision must not hide the final one), an identical body is a no-op. The
        lifecycle classification is part of the revision: INPUT_REQUIRED -> COMPLETED can carry
        the same artifact id and text, and the stale kind must not survive it (Amy round 3, P2).
        """
        if not task_id or not message_id:
            return False
        now = time.time() if now is None else now
        with self._session() as con:
            if update_existing:
                cur = con.execute(
                    """INSERT INTO a2a_task_messages
                           (task_id, message_id, kind, text, created_at)
                       VALUES (?, ?, ?, ?, ?)
                       ON CONFLICT(task_id, message_id) DO UPDATE SET
                           kind=excluded.kind,
                           text=excluded.text,
                           delivered_at=NULL,
                           delivered_to_session='',
                           suppressed_at=NULL,
                           suppressed_for_session=''
                       WHERE a2a_task_messages.text <> excluded.text
                          OR a2a_task_messages.kind <> excluded.kind""",
                    (task_id, message_id, kind or "progress", text or "", now))
            else:
                cur = con.execute(
                    """INSERT OR IGNORE INTO a2a_task_messages
                           (task_id, message_id, kind, text, created_at)
                       VALUES (?, ?, ?, ?, ?)""",
                    (task_id, message_id, kind or "progress", text or "", now))
            return cur.rowcount == 1

    def record_messages(self, task_id: str,
                        messages: Iterable[tuple[str, str, str, bool]],
                        *, session_id: str = "",
                        require_owner: bool = False,
                        state: str = "", reply: str = "",
                        terminal: bool = False) -> Optional[list[dict]]:
        """Apply one observation's message upserts under the ownership write lock.

        ``messages`` is ``(message_id, kind, text, update_existing)`` per peer message. Recording
        is the first write a poller does, so an ownership check only at acknowledgement time is
        too late: a release and adoption that commit in between would let the old owner overwrite
        the adopter's queued answer before being refused. ``BEGIN IMMEDIATE`` here takes the same
        lock ``release``/``acquire`` take, and the owner is read inside it.

        ``state``/``reply`` fold the task-record transition into the same transaction: a stale
        poll must not terminalize a task another session has adopted, and a crash between the
        observation and ``TaskStore.complete`` must not lose the peer's final text.

        Returns the still-undelivered rows, or ``None`` when this caller may not record: another
        session owns the task, or ``require_owner`` is set and the task is unowned. A session-less
        caller (``session_id=""``, ``require_owner=False``) may record an unowned task's backlog;
        it never records into a session's task.
        """
        entries = [entry for entry in messages if entry and entry[0]]
        now = time.time()
        with self._session() as con:
            if not con.in_transaction:
                con.execute("BEGIN IMMEDIATE")
            row = con.execute(
                "SELECT owner_session_id FROM a2a_tasks WHERE task_id=?",
                (task_id,)).fetchone()
            owner = str(row["owner_session_id"] or "") if row else ""
            if owner != str(session_id or ""):
                if owner or require_owner:
                    return None
            if state:
                self._apply_state_transition(con, task_id, state, reply, now)
            for message_id, kind, text, update_existing in entries:
                if update_existing:
                    con.execute(
                        """INSERT INTO a2a_task_messages
                               (task_id, message_id, kind, text, created_at)
                           VALUES (?, ?, ?, ?, ?)
                           ON CONFLICT(task_id, message_id) DO UPDATE SET
                               kind=excluded.kind,
                               text=excluded.text,
                               delivered_at=NULL,
                               delivered_to_session='',
                               suppressed_at=NULL,
                               suppressed_for_session=''
                           WHERE a2a_task_messages.text <> excluded.text
                              OR a2a_task_messages.kind <> excluded.kind""",
                        (task_id, message_id, kind or "progress", text or "", now))
                else:
                    con.execute(
                        """INSERT OR IGNORE INTO a2a_task_messages
                               (task_id, message_id, kind, text, created_at)
                           VALUES (?, ?, ?, ?, ?)""",
                        (task_id, message_id, kind or "progress", text or "", now))
            # One answer, two representations: a peer that repeats its final
            # text in a Message (history or status) and in the result artifact
            # must not produce two notifications. §3.7 puts results in
            # artifacts, so the result is canonical (issue #21). Only the
            # terminal observation is a final deliverable: a working artifact is
            # mutable and unpublished, so suppressing progress against it would
            # lose a note the final revision no longer repeats.
            if terminal:
                self._coalesce_identical_result_text(con, task_id, str(session_id or ""), now)
            rows = con.execute(
                """SELECT * FROM a2a_task_messages
                    WHERE task_id=? AND delivered_at IS NULL AND suppressed_at IS NULL
                    ORDER BY created_at, message_id""",
                (task_id,)).fetchall()
            return [dict(r) for r in rows]

    @staticmethod
    def _coalesce_identical_result_text(con: sqlite3.Connection, task_id: str,
                                        session_id: str, now: float) -> None:
        """Retire the duplicate representation without claiming it was delivered.

        A2A peers may expose the same final answer as a history/status Message
        and as the result artifact. §3.7 makes the artifact canonical, so:

        * both pending: the Message is SUPPRESSED (``suppressed_at``) and the
          artifact stays queued. Suppression is not acknowledgement: if the
          host refuses the artifact, it remains deliverable, which a synthetic
          ``delivered_at`` mark would have hidden (review round 3, P1);
        * a Message was delivered to the SAME session: the artifact is
          suppressed instead, so completion does not repeat a body the session
          already has;
        * the artifact was delivered to the same session first: a later
          identical Message is suppressed.

        Only an acknowledgement from the session being recorded counts. A
        previous owner's delivered row must not suppress the new owner's
        result after adoption (review round 4, P1). Equality is exact and
        scoped to one task; distinct text, other tasks, and other sessions'
        tasks are untouched. A suppressed row is excluded from ``queued()`` and
        from both delivery paths.
        """
        def own(row) -> bool:
            return (row["delivered_at"] is not None
                    and str(row["delivered_to_session"] or "") == session_id)

        results = con.execute(
            """SELECT message_id, text, delivered_at, delivered_to_session, suppressed_at
                 FROM a2a_task_messages
                WHERE task_id=? AND kind='result'""",
            (task_id,)).fetchall()
        for result in results:
            text = str(result["text"] or "")
            if not text or result["suppressed_at"] is not None:
                continue
            peers = con.execute(
                """SELECT message_id, delivered_at, delivered_to_session, suppressed_at
                     FROM a2a_task_messages
                    WHERE task_id=? AND kind<>'result' AND text=?""",
                (task_id, text)).fetchall()
            live = [row for row in peers if row["suppressed_at"] is None]
            if not live:
                continue
            pending = [row["message_id"] for row in live if row["delivered_at"] is None]
            if result["delivered_at"] is not None:
                # This session already has the body via the artifact.
                suppress = pending if own(result) else []
                covered = bool(suppress)
            elif any(own(row) for row in live):
                # This session already has the body via the Message.
                suppress = [result["message_id"]]
                covered = True
            else:
                # Both are pending for this session: the artifact is canonical.
                # This suppression is representation-level, not tied to a session.
                suppress = pending
                covered = False
            for message_id in suppress:
                con.execute(
                    """UPDATE a2a_task_messages SET suppressed_at=?, suppressed_for_session=?
                        WHERE task_id=? AND message_id=? AND suppressed_at IS NULL""",
                    (now, session_id if covered else "", task_id, message_id))

    def queued(self, task_id: str) -> list[dict]:
        """Undelivered messages for one task, oldest first."""
        with self._session() as con:
            rows = con.execute(
                """SELECT * FROM a2a_task_messages
                    WHERE task_id=? AND delivered_at IS NULL AND suppressed_at IS NULL
                    ORDER BY created_at, message_id""",
                (task_id,)).fetchall()
        return [dict(r) for r in rows]

    def has_kind(self, task_id: str, kind: str) -> bool:
        with self._session() as con:
            row = con.execute(
                "SELECT 1 FROM a2a_task_messages WHERE task_id=? AND kind=? LIMIT 1",
                (task_id, kind)).fetchone()
        return row is not None

    @staticmethod
    def _apply_state_transition(con: sqlite3.Connection, task_id: str, state: str,
                                reply: str, now: float) -> None:
        """Fold a task state/reply transition into the caller's transaction.

        Mirrors ``TaskStore.complete``/``set_state``: a terminal row cannot be overwritten, so a
        later poll cannot rewrite (or un-terminalize) an answer already recorded. One narrow
        escape hatch: a terminal row whose reply is EMPTY may be replaced by a terminal report
        that carries text. Callers must hold the ownership write lock first.
        """
        terminal_marks = ",".join("?" for _ in TERMINAL_REMOTE_STATES)
        if state in TERMINAL_REMOTE_STATES:
            con.execute(
                f"""UPDATE a2a_tasks
                      SET state=?,
                          remote_state=CASE WHEN direction='outbound' THEN ?
                                            ELSE remote_state END,
                          reply=?, completed_at=?, status_updated_at=?
                    WHERE task_id=?
                      AND (state NOT IN ({terminal_marks})
                           OR (reply='' AND ?<>''))""",
                (state, state, reply or "", now, now, task_id,
                 *TERMINAL_REMOTE_STATES, reply or ""))
        else:
            con.execute(
                f"""UPDATE a2a_tasks
                      SET state=?,
                          remote_state=CASE WHEN direction='outbound' THEN ?
                                            ELSE remote_state END,
                          status_updated_at=?
                    WHERE task_id=? AND state NOT IN ({terminal_marks})""",
                (state, state, now, task_id, *TERMINAL_REMOTE_STATES))

    def consume_if_owned(self, task_id: str, session_id: str,
                         message_ids: list[str], *, state: Optional[str] = None,
                         reply: str = "",
                         expected_revisions: Optional[dict[str, tuple[str, str]]] = None) -> bool:
        """Mark backlog delivered in ONE transaction, fenced on live ownership.

        The blocking await records and acknowledges its results as separate statements; a release
        plus an adoption in between would otherwise let the former owner consume the new owner's
        backlog. ``False`` means ownership changed and NOTHING was marked.

        ``expected_revisions`` maps every message id about to be marked to the ``(text, kind)``
        the caller actually returned. They are verified under the same write lock, BEFORE any
        state/reply write or delivery mark; a moved revision raises ``RevisionConflict`` and
        rolls the whole transaction back, so the newer content stays queued (Amy round 3, P1).

        ``state``/``reply`` fold the task-record transition into the same transaction. Without it
        a crash between the acknowledgement and ``TaskStore.complete`` consumed the only durable
        copy of the peer's final text (local review of PR #9, D1).
        """
        now = time.time()
        with self._session() as con:
            # Take the write lock BEFORE reading ownership. Under sqlite3's default deferred
            # transactions the SELECT starts no transaction at all, so a release+adoption could
            # commit between this check and the marks below (Amy's PR #9 finding 1). Release and
            # acquire are UPDATEs, so they need the same lock and cannot interleave now.
            if not con.in_transaction:
                con.execute("BEGIN IMMEDIATE")
            row = con.execute(
                "SELECT owner_session_id FROM a2a_tasks WHERE task_id=?", (task_id,)).fetchone()
            if row is None or str(row[0] or "") != str(session_id or ""):
                return False
            if expected_revisions is not None:
                ids = [str(m) for m in message_ids]
                marks = ",".join("?" for _ in ids)
                current = {
                    str(r["message_id"]): (str(r["text"] or ""),
                                           str(r["kind"] or "progress"))
                    for r in con.execute(
                        f"""SELECT message_id, text, kind FROM a2a_task_messages
                             WHERE task_id=? AND message_id IN ({marks})""",
                        (task_id, *ids)).fetchall()
                } if ids else {}
                stale = [message_id for message_id in ids
                         if current.get(message_id) != expected_revisions.get(message_id)]
                if stale:
                    # The caller is holding content the row no longer has. Acknowledge nothing:
                    # the transaction rolls back in _session(), leaving the newest revision
                    # queued for the caller's re-read.
                    raise RevisionConflict(task_id, stale)
            if state:
                self._apply_state_transition(con, task_id, state, reply, now)
            for message_id in message_ids:
                # The ownership condition is repeated on the UPDATE itself so the mark stays
                # fenced even if a caller ever runs this inside an already-open transaction.
                con.execute(
                    """UPDATE a2a_task_messages SET delivered_at=?, delivered_to_session=?
                        WHERE task_id=? AND message_id=? AND delivered_at IS NULL
                          AND suppressed_at IS NULL
                          AND EXISTS (SELECT 1 FROM a2a_tasks
                                       WHERE task_id=? AND owner_session_id=?)""",
                    (now, session_id, task_id, message_id, task_id, session_id))
            return True

    def mark_delivered(self, task_id: str, message_ids: Iterable[str], session_id: str,
                       now: Optional[float] = None) -> int:
        ids = [str(m) for m in message_ids if m]
        if not ids:
            return 0
        now = time.time() if now is None else now
        marks = ",".join("?" for _ in ids)
        with self._session() as con:
            cur = con.execute(
                f"""UPDATE a2a_task_messages
                       SET delivered_to_session=?, delivered_at=?
                     WHERE task_id=? AND message_id IN ({marks}) AND delivered_at IS NULL
                       AND suppressed_at IS NULL""",
                (session_id, now, task_id, *ids))
            return cur.rowcount

    # -- unowned lifecycle timers ----------------------------------------
    def unowned_due(self, now: Optional[float] = None, *,
                    cancel_after_s: float, ttl_s: float) -> tuple[list[dict], list[dict]]:
        """Split overdue unowned tasks into ``(to_cancel, to_abandon)``.

        A task is cancelled once it has been unowned for ``cancel_after_s`` (the remote work stops
        costing someone else), and abandoned after ``ttl_s``. The clock starts when the last owner
        released it, or, for a task submitted and never awaited, when it was created. Those
        never-owned rows used to be invisible to both timers and leaked forever (issue #16).

        The sweep considers outbound work only. Terminal rows that were never owned are history,
        not timer work: abandoning them would rewrite completed results as CANCELED.
        """
        now = time.time() if now is None else now
        terminal = tuple(TERMINAL_REMOTE_STATES)
        placeholders = ",".join("?" * len(terminal))
        with self._session() as con:
            rows = con.execute(
                f"""SELECT task_id, peer, remote_state, state, unowned_since, released_at,
                           cancel_requested_at, created_at,
                           CASE WHEN released_by_session_id!='' THEN unowned_since
                                ELSE created_at END AS due_since
                      FROM a2a_tasks
                     WHERE owner_session_id='' AND direction='outbound'
                       AND (released_by_session_id!='' OR state NOT IN ({placeholders}))
                       AND (CASE WHEN released_by_session_id!='' THEN unowned_since
                                 ELSE created_at END)<=?
                     ORDER BY due_since""",
                (*terminal, now - min(cancel_after_s, ttl_s))).fetchall()
        cancel, abandon = [], []
        for row in rows:
            rec = dict(row)
            age = now - float(rec["due_since"] or 0.0)
            terminal_rec = (str(rec["remote_state"] or "") in TERMINAL_REMOTE_STATES
                            or str(rec["state"] or "") in TERMINAL_REMOTE_STATES)
            if terminal_rec:
                # A finished task has nothing to cancel; it just ages out.
                if age >= ttl_s:
                    abandon.append(rec)
                continue
            if age >= cancel_after_s and not rec["cancel_requested_at"]:
                cancel.append(rec)
            if age >= ttl_s:
                abandon.append(rec)
        return cancel, abandon

    def reconcile_due(self, now: Optional[float] = None, *, after_s: float, interval_s: float,
                      limit: int, exclude_peers: Optional[Iterable[str]] = None) -> list[dict]:
        """Unowned outbound rows nobody is polling, one attempt per ``interval_s`` (issue #12).

        Only unowned rows are selected: an owned task belongs to a session that may still be
        waiting, and its watch already polls the peer. Terminal rows are settled and need no
        reconciliation. ``exclude_peers`` drops peers that are currently backed off *before* the
        LIMIT, so ten rows for an unreachable peer cannot starve a healthy peer's row. Candidates
        are ordered by last attempt first, which also rotates a peer's rows when it is retried.
        """
        now = time.time() if now is None else now
        terminal = tuple(TERMINAL_REMOTE_STATES)
        placeholders = ",".join("?" * len(terminal))
        excluded = tuple(sorted({str(p) for p in (exclude_peers or ()) if p}))
        peer_clause = ""
        params: list[Any] = [*terminal, now - after_s, now - interval_s]
        if excluded:
            peer_clause = " AND peer NOT IN (" + ",".join("?" * len(excluded)) + ")"
            params.extend(excluded)
        params.append(max(1, int(limit)))
        with self._session() as con:
            rows = con.execute(
                f"""SELECT task_id, peer, state, remote_state, created_at, released_at,
                           reconciled_at
                      FROM a2a_tasks
                     WHERE owner_session_id='' AND direction='outbound'
                       AND state NOT IN ({placeholders})
                       AND created_at<=?
                       AND (reconciled_at=0 OR reconciled_at<=?)
                       {peer_clause}
                     ORDER BY COALESCE(NULLIF(reconciled_at, 0), created_at), created_at
                     LIMIT ?""",
                params).fetchall()
        return [dict(row) for row in rows]

    def reconcile_observation(self, task_id: str, state: Optional[str], *,
                              reply: Optional[str] = None, released_at: Optional[float] = None,
                              remote_state: Optional[str] = None,
                              now: Optional[float] = None,
                              messages: Iterable[tuple[str, str, str, bool]] = ()) -> bool:
        """Apply a peer observation and its backlog under the ownership fence.

        The ownership and release-generation check and the state/reply write share one
        ``BEGIN IMMEDIATE`` transaction. A sweep that selected a row, then lost it to an adopter
        while GetTask or CancelTask was in flight, must not terminalize the adopter's row. Any
        messages captured from that response are queued in the same transaction, so the durable
        reply remains deliverable after adoption even if the peer is offline. ``state=None`` is
        used when an auto-cancel request yielded no task payload; it fences and records its notice
        without changing the task state.
        """
        now = time.time() if now is None else now
        terminal = state in TERMINAL_REMOTE_STATES if state else False
        entries = [entry for entry in messages if entry and entry[0]]
        terminal_marks = ",".join("?" for _ in TERMINAL_REMOTE_STATES)
        with self._session() as con:
            if not con.in_transaction:
                con.execute("BEGIN IMMEDIATE")
            row = con.execute(
                "SELECT owner_session_id, released_at, state, direction "
                "FROM a2a_tasks WHERE task_id=?",
                (task_id,)).fetchone()
            if row is None:
                return False
            if str(row["direction"] or "") != "outbound":
                return False
            if str(row["owner_session_id"] or ""):
                return False
            if released_at is not None and float(row["released_at"] or 0.0) != float(released_at):
                return False
            if str(row["state"] or "") in TERMINAL_REMOTE_STATES:
                return False
            if state:
                cur = con.execute(
                    f"""UPDATE a2a_tasks
                          SET state=?, reply=COALESCE(?, reply), remote_state=?,
                              completed_at=COALESCE(?, completed_at), reconciled_at=?,
                              status_updated_at=CASE WHEN state<>? THEN ?
                                                     ELSE status_updated_at END
                        WHERE task_id=? AND owner_session_id='' AND direction='outbound'
                          AND state NOT IN ({terminal_marks})
                          AND (? IS NULL OR released_at=?)""",
                    (state, reply if terminal else None, remote_state or state,
                     now if terminal else None, now, state, now, task_id,
                     *TERMINAL_REMOTE_STATES, released_at, released_at))
            else:
                cur = con.execute(
                    f"""UPDATE a2a_tasks SET reconciled_at=?
                        WHERE task_id=? AND owner_session_id='' AND direction='outbound'
                          AND state NOT IN ({terminal_marks})
                          AND (? IS NULL OR released_at=?)""",
                    (now, task_id, *TERMINAL_REMOTE_STATES, released_at, released_at))
            if cur.rowcount != 1:
                return False

            # A missing-text placeholder should not appear beside a result that was already
            # recorded by an earlier observation while the SELECT above was in flight.
            placeholder_id = f"state:{state}" if terminal else ""
            if placeholder_id and any(
                    message_id == placeholder_id and kind == "result"
                    and text.endswith(" with no text reply")
                    for message_id, kind, text, _update in entries):
                prior_result = con.execute(
                    "SELECT 1 FROM a2a_task_messages WHERE task_id=? AND kind='result' LIMIT 1",
                    (task_id,)).fetchone()
                if prior_result is not None:
                    entries = [entry for entry in entries
                               if not (entry[0] == placeholder_id
                                       and entry[1] == "result"
                                       and entry[2].endswith(" with no text reply"))]

            for message_id, kind, text, update_existing in entries:
                if update_existing:
                    con.execute(
                        """INSERT INTO a2a_task_messages
                               (task_id, message_id, kind, text, created_at)
                           VALUES (?, ?, ?, ?, ?)
                           ON CONFLICT(task_id, message_id) DO UPDATE SET
                               kind=excluded.kind,
                               text=excluded.text,
                               delivered_at=NULL,
                               delivered_to_session='',
                               suppressed_at=NULL,
                               suppressed_for_session=''
                           WHERE a2a_task_messages.text <> excluded.text
                              OR a2a_task_messages.kind <> excluded.kind""",
                        (task_id, message_id, kind or "progress", text or "", now))
                else:
                    con.execute(
                        """INSERT OR IGNORE INTO a2a_task_messages
                               (task_id, message_id, kind, text, created_at)
                           VALUES (?, ?, ?, ?, ?)""",
                        (task_id, message_id, kind or "progress", text or "", now))
            # Reconciliation is the second observation path (sweep/adoption): a
            # recovered terminal task must coalesce here too, or its backlog
            # delivers the history copy and the artifact copy as two callbacks.
            # The task is unowned while this runs, so no session's acknowledgement
            # applies; the artifact stays queued for the adopter.
            if terminal:
                self._coalesce_identical_result_text(con, task_id, "", now)
            return True

    def mark_reconciled(self, task_id: str, now: Optional[float] = None,
                        released_at: Optional[float] = None,
                        remote_state: Optional[str] = None) -> bool:
        """Record one reconciliation attempt; False when the row was adopted in the meantime."""
        now = time.time() if now is None else now
        with self._session() as con:
            cur = con.execute(
                """UPDATE a2a_tasks
                      SET reconciled_at=?, remote_state=COALESCE(?, remote_state)
                    WHERE task_id=? AND owner_session_id=''
                      AND (? IS NULL OR released_at=?)""",
                (now, remote_state, task_id, released_at, released_at))
            return cur.rowcount == 1

    def mark_cancel_requested(self, task_id: str, now: Optional[float] = None,
                              released_at: Optional[float] = None) -> bool:
        """Claim the auto-cancel iff the task is still unowned AND on the release we selected.

        Adoption and re-release between selection and action make the candidate stale: without
        the release-generation fence the sweep cancels a task that was released seconds ago. A
        never-released task carries ``released_at=0``, so the same fence rejects it once it has
        been adopted (owner set) or adopted and released again (new ``released_at``).
        """
        now = time.time() if now is None else now
        with self._session() as con:
            cur = con.execute(
                """UPDATE a2a_tasks SET cancel_requested_at=?
                    WHERE task_id=? AND owner_session_id='' AND direction='outbound'
                      AND (? IS NULL OR released_at=?)""",
                (now, task_id, released_at, released_at))
            return cur.rowcount == 1

    def abandon(self, task_id: str, now: Optional[float] = None,
                released_at: Optional[float] = None,
                expected_state: Optional[str] = None) -> bool:
        """Retire an unowned task and its backlog. False when it was adopted or re-released.

        ``expected_state`` makes the TTL decision conditional on the snapshot it was made from:
        a refused cancel can reconcile the row to COMPLETED between selection and this call, and
        overwriting that recovered answer with the TTL marker would destroy it (issue #12 review
        P1).
        """
        now = time.time() if now is None else now
        sql = ("""UPDATE a2a_tasks
                      SET state=?, remote_state=?, reply=?, completed_at=?,
                          status_updated_at=?
                    WHERE task_id=? AND owner_session_id='' AND direction='outbound'
                      AND (? IS NULL OR released_at=?)""")
        params: list[Any] = [protocol.STATE_CANCELED, protocol.STATE_CANCELED,
                             "abandoned after the unowned-task TTL", now, now, task_id,
                             released_at, released_at]
        if expected_state is not None:
            sql += " AND state=?"
            params.append(expected_state)
        with self._session() as con:
            cur = con.execute(sql, params)
            if cur.rowcount != 1:
                return False
            con.execute("DELETE FROM a2a_task_messages WHERE task_id=?", (task_id,))
            return True
