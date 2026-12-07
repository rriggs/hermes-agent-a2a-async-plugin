"""Read-only cross-profile A2A activity for the dashboard and the future TUI.

Every function here answers a question about durable state that already exists on
this host: the per-profile ``a2a_tasks.db`` stores and, for inbound work, the
profile's ``state.db`` session transcript. Nothing in this module writes, folds
peer state, or issues a peer RPC.

Read-only is structural, not a convention:

- every SQLite connection is opened with ``mode=ro`` and ``PRAGMA query_only=ON``;
- only ``SELECT`` statements are issued;
- no HTTP client is imported;
- a missing database or table is an empty result, not an error.

The dashboard router in ``dashboard/plugin_api.py`` is a thin wrapper over these
functions. ``hermes a2a-tasks monitor`` is expected to reuse the same layer.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Optional
from urllib.parse import quote

from .protocol import conversation_filename

TERMINAL_STATES = frozenset({
    "TASK_STATE_COMPLETED",
    "TASK_STATE_FAILED",
    "TASK_STATE_CANCELED",
    "TASK_STATE_REJECTED",
})
WORKING_STATES = frozenset({"TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"})
QUEUED_STATES = frozenset({"TASK_STATE_INPUT_REQUIRED", "TASK_STATE_AUTH_REQUIRED"})
FAILED_STATES = frozenset({"TASK_STATE_FAILED", "TASK_STATE_CANCELED", "TASK_STATE_REJECTED"})
ACTIVE_WATCH_STATES = ("active", "expiring", "paused")
WATCH_ITEM_SKIP_STATES = frozenset({"done", "paused", "unwatched"})
DEFAULT_WINDOW = "24h"
MAX_TASKS = 1000
MAX_TEXT = 100_000


def _contained_file(home: Path, name: str) -> Optional[Path]:
    """A store file directly inside the resolved profile home.

    A profile can contain a symlink to another profile's store. ``mode=ro``
    prevents writes but not cross-profile reads, so resolve the file and reject
    anything whose parent is not the home itself.
    """
    try:
        home_resolved = home.resolve()
        path = (home / name).resolve()
    except (OSError, RuntimeError):
        return None
    if path.parent != home_resolved or not path.is_file():
        return None
    return path


@dataclass(frozen=True)
class ProfileRef:
    """One local profile that has the plugin enabled and peers configured."""

    name: str
    home: Path

    @property
    def db_path(self) -> Optional[Path]:
        return _contained_file(self.home, "a2a_tasks.db")

    @property
    def state_path(self) -> Optional[Path]:
        return _contained_file(self.home, "state.db")

    @property
    def conversations_dir(self) -> Path:
        return self.home / "a2a_conversations"


def default_root(root: str | Path | None = None) -> Path:
    if root is not None:
        return Path(root).expanduser()
    try:
        from hermes_constants import get_default_hermes_root  # type: ignore

        return Path(get_default_hermes_root())
    except Exception:
        return Path(os.environ.get("HERMES_HOME", "~/.hermes")).expanduser()


def parse_window(window: Optional[str]) -> float:
    """Hours represented by a dashboard window token. ``all`` is 100 years."""
    token = (window or DEFAULT_WINDOW).strip().lower()
    if token in ("all", "any", "forever"):
        return 24 * 365 * 100
    unit = token[-1:]
    number = token[:-1] if unit in ("h", "d", "m") else token
    try:
        value = float(number)
    except ValueError:
        value = 24.0
    if unit == "d":
        value *= 24
    elif unit == "m":
        value /= 60
    elif unit != "h":
        value = 24.0
    return max(0.0, min(value, 24 * 365 * 100))


def _load_yaml(path: Path) -> dict[str, Any]:
    try:
        text = path.read_text(encoding="utf-8-sig")
    except OSError:
        return {}
    try:
        from hermes_yaml import safe_load as _safe_load  # type: ignore
    except Exception:
        try:
            import yaml as _yaml  # type: ignore

            _safe_load = _yaml.safe_load
        except Exception:
            return {}
    try:
        data = _safe_load(text) or {}
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _profile_refs(root: Path) -> list[ProfileRef]:
    candidates: list[tuple[str, Path]] = []
    use_core = False
    try:
        use_core = root.resolve() == default_root().resolve()
    except (OSError, RuntimeError):
        use_core = False
    if use_core:
        try:
            from hermes_cli.profiles import list_profiles  # type: ignore

            for info in list_profiles(lazy_skill_count=True):
                candidates.append((str(info.name), Path(info.path)))
        except Exception:
            candidates = []
    if not candidates:
        candidates.append(("default", root))
        profiles = root / "profiles"
        if profiles.is_dir():
            for child in sorted(profiles.iterdir(), key=lambda p: p.name):
                if child.is_dir():
                    candidates.append((child.name, child))
    seen: set[Path] = set()
    refs: list[ProfileRef] = []
    try:
        root_home = root.resolve()
    except (OSError, RuntimeError):
        return []
    for name, home in candidates:
        home = Path(home).expanduser()
        try:
            resolved = home.resolve()
        except (OSError, RuntimeError):
            continue
        # A profile directory can be a symlink to another root. Only homes
        # contained by the selected Hermes root are local to this view; an
        # outside home may belong to another UID and is out of scope.
        if not resolved.is_relative_to(root_home):
            continue
        if resolved in seen or not resolved.is_dir():
            continue
        seen.add(resolved)
        cfg = _load_yaml(resolved / "config.yaml")
        plugins = cfg.get("plugins")
        if not isinstance(plugins, dict):
            plugins = {}
        enabled_list = plugins.get("enabled")
        disabled_list = plugins.get("disabled")
        enabled = isinstance(enabled_list, list) and "a2a-async" in enabled_list
        if isinstance(disabled_list, list) and "a2a-async" in disabled_list:
            enabled = False
        agents = cfg.get("a2a_agents")
        configured = isinstance(agents, (dict, list)) and bool(agents)
        if enabled and configured:
            refs.append(ProfileRef(name=name, home=resolved))
    return refs


def list_local_profiles(root: str | Path | None = None) -> list[ProfileRef]:
    """Profiles on this host with a2a-async enabled and peers configured.

    Profiles under another OS user's Hermes home are out of scope: this process
    cannot read them and they are not enumerated.
    """
    return _profile_refs(default_root(root))


def _connect(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{quote(str(path))}?mode=ro", uri=True, timeout=1.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    return row is not None


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    try:
        return {str(row["name"]) for row in conn.execute(f"PRAGMA table_info({table})")}
    except sqlite3.Error:
        return set()


def _has_messages(conn: sqlite3.Connection) -> bool:
    if not _table_exists(conn, "a2a_task_messages"):
        return False
    columns = _columns(conn, "a2a_task_messages")
    return {"task_id", "text", "created_at"} <= columns


def _watch_ts(value: Any) -> Optional[float]:
    """A watch timestamp where 0 means "due now", not "missing"."""
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number < 0 or number != number or number == float("inf"):
        return None
    return number


def _num(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if number <= 0 or number != number or number == float("inf"):
        return None
    return number


def _iso(ts: Optional[float]) -> Optional[str]:
    if not ts:
        return None
    try:
        return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    except (OverflowError, OSError, ValueError):
        return None


def _age(ts: Optional[float], now: float) -> Optional[int]:
    if not ts:
        return None
    return max(0, int(now - ts))


def _select_list(columns: set[str], wanted: Iterable[str]) -> str:
    return ", ".join(name if name in columns else f"NULL AS {name}" for name in wanted)


_TASK_COLUMNS = (
    "task_id", "context_id", "peer", "direction", "state", "remote_state",
    "owner_session_id", "created_at", "created_iso", "completed_at",
    "deferred_at", "status_updated_at",
)


def _task_row(row: sqlite3.Row, now: float) -> dict[str, Any]:
    created = _num(row["created_at"])
    completed = _num(row["completed_at"])
    status_ts = _num(row["status_updated_at"])
    deferred = _num(row["deferred_at"])
    activity = max((v for v in (created, completed, status_ts, deferred) if v), default=None)
    state = str(row["state"] or "")
    return {
        "task_id": row["task_id"],
        "context_id": row["context_id"],
        "peer": row["peer"],
        "direction": row["direction"],
        "state": state,
        "state_short": state.removeprefix("TASK_STATE_").lower(),
        "remote_state": row["remote_state"],
        "owner_session_id": row["owner_session_id"],
        "created_at": created,
        "created_iso": row["created_iso"],
        "completed_at": completed,
        "last_activity": activity,
        "last_activity_iso": _iso(activity),
        "age_seconds": _age(created, now),
        "terminal": state in TERMINAL_STATES,
    }


def _activity_expr(columns: set[str], alias: str = "t") -> str:
    parts = [
        f"COALESCE({alias}.{name}, 0)"
        for name in ("completed_at", "status_updated_at", "deferred_at")
        if name in columns
    ]
    parts.append(f"COALESCE({alias}.created_at, 0)")
    return "MAX(" + ", ".join(parts) + ")"


def _scope_clause(
    columns: set[str],
    cutoff: float,
    *,
    alias: str = "t",
    has_messages: bool = False,
) -> tuple[str, list[Any]]:
    """Tasks created, updated, completed, or messaged inside the window.

    Non-terminal work is always in scope, however old. A task created three
    days ago but completed a minute ago is recent activity, so the window is
    applied to every stored activity timestamp, not only to ``created_at``.
    """
    placeholders = ",".join("?" for _ in TERMINAL_STATES)
    terms = [
        f"COALESCE({alias}.created_at, 0) >= ?",
        f"{alias}.state NOT IN ({placeholders})",
    ]
    params: list[Any] = [cutoff, *sorted(TERMINAL_STATES)]
    for name in ("completed_at", "status_updated_at", "deferred_at"):
        if name in columns:
            terms.append(f"COALESCE({alias}.{name}, 0) >= ?")
            params.append(cutoff)
    if has_messages:
        terms.append(
            f"EXISTS (SELECT 1 FROM a2a_task_messages m "
            f"WHERE m.task_id = {alias}.task_id AND COALESCE(m.created_at, 0) >= ?)"
        )
        params.append(cutoff)
    return "(" + " OR ".join(terms) + ")", params


def _task_rows(
    conn: sqlite3.Connection,
    cutoff: float,
    *,
    profile: Optional[str] = None,
    peer: Optional[str] = None,
    direction: Optional[str] = None,
    state: Optional[str] = None,
    limit: int = MAX_TASKS,
    now: Optional[float] = None,
) -> list[dict[str, Any]]:
    if not _table_exists(conn, "a2a_tasks"):
        return []
    columns = _columns(conn, "a2a_tasks")
    has_messages = _has_messages(conn)
    clause, params = _scope_clause(columns, cutoff, has_messages=has_messages)
    where = [clause]
    if peer:
        where.append("peer = ?")
        params.append(peer)
    if direction:
        where.append("direction = ?")
        params.append(direction)
    if state:
        where.append("state = ?")
        params.append(state)
    last_note = ""
    note_sort = "0"
    if has_messages:
        last_note = (
            ", (SELECT substr(m.text, 1, 240) FROM a2a_task_messages m "
            "WHERE m.task_id = t.task_id ORDER BY m.created_at DESC LIMIT 1) AS last_note"
            ", (SELECT MAX(m.created_at) FROM a2a_task_messages m "
            "WHERE m.task_id = t.task_id) AS last_note_at"
        )
        note_sort = (
            "COALESCE((SELECT MAX(m.created_at) FROM a2a_task_messages m "
            "WHERE m.task_id = t.task_id), 0)"
        )
    order_placeholders = ",".join("?" for _ in TERMINAL_STATES)
    order_activity = f"MAX({_activity_expr(columns, 't')}, {note_sort})"
    sql = (
        f"SELECT {_select_list(columns, _TASK_COLUMNS)}{last_note} "
        f"FROM a2a_tasks t WHERE {' AND '.join(where)} "
        f"ORDER BY CASE WHEN state IN ({order_placeholders}) THEN 1 ELSE 0 END, "
        f"{order_activity} DESC LIMIT ?"
    )
    params.extend(sorted(TERMINAL_STATES))
    params.append(max(1, min(int(limit), MAX_TASKS)))
    now = time.time() if now is None else now
    out = []
    for row in conn.execute(sql, params):
        item = _task_row(row, now)
        try:
            item["last_note"] = row["last_note"]
        except (IndexError, KeyError):
            item["last_note"] = None
        try:
            note_at = _num(row["last_note_at"])
        except (IndexError, KeyError):
            note_at = None
        if note_at and (not item["last_activity"] or note_at > item["last_activity"]):
            item["last_activity"] = note_at
            item["last_activity_iso"] = _iso(note_at)
        out.append(item)
    return out


def _count_tasks(
    conn: sqlite3.Connection,
    columns: set[str],
    cutoff: float,
    *,
    peer: Optional[str] = None,
    direction: Optional[str] = None,
    state: Optional[str] = None,
) -> int:
    clause, params = _scope_clause(
        columns, cutoff, has_messages=_has_messages(conn)
    )
    where = [clause]
    if peer:
        where.append("peer = ?")
        params.append(peer)
    if direction:
        where.append("direction = ?")
        params.append(direction)
    if state:
        where.append("state = ?")
        params.append(state)
    row = conn.execute(
        f"SELECT COUNT(*) AS n FROM a2a_tasks t WHERE {' AND '.join(where)}", params
    ).fetchone()
    return int(row["n"] if row else 0)


def _overview_profile(ref: ProfileRef, cutoff: float, now: float) -> dict[str, Any]:
    base = {
        "profile": ref.name,
        "db_present": ref.db_path is not None,
        "state": "inactive",
        "direction": "-",
        "working": 0,
        "queued": 0,
        "done": 0,
        "failed": 0,
        "watches": 0,
        "oldest_age_seconds": None,
        "last_activity": None,
        "last_activity_iso": None,
        "task_count": 0,
    }
    db = ref.db_path
    if db is None:
        return base
    try:
        conn = _connect(db)
    except sqlite3.Error:
        return base
    try:
        if _table_exists(conn, "a2a_watches"):
            placeholders = ",".join("?" for _ in ACTIVE_WATCH_STATES)
            row = conn.execute(
                f"SELECT COUNT(*) AS n FROM a2a_watches WHERE state IN ({placeholders})",
                ACTIVE_WATCH_STATES,
            ).fetchone()
            base["watches"] = int(row["n"] if row else 0)
        if not _table_exists(conn, "a2a_tasks"):
            return base
        columns = _columns(conn, "a2a_tasks")
        has_messages = _has_messages(conn)
        clause, scope_params = _scope_clause(columns, cutoff, has_messages=has_messages)
        activity = _activity_expr(columns, "t")
        work_ph = ",".join("?" for _ in WORKING_STATES)
        queue_ph = ",".join("?" for _ in QUEUED_STATES)
        failed_ph = ",".join("?" for _ in FAILED_STATES)
        terminal_ph = ",".join("?" for _ in TERMINAL_STATES)
        sql = (
            "SELECT COUNT(*) AS total, "
            f"COALESCE(SUM(CASE WHEN t.state IN ({work_ph}) THEN 1 ELSE 0 END), 0) AS working, "
            f"COALESCE(SUM(CASE WHEN t.state IN ({queue_ph}) THEN 1 ELSE 0 END), 0) AS queued, "
            f"COALESCE(SUM(CASE WHEN t.state = 'TASK_STATE_COMPLETED' AND {activity} >= ? "
            "THEN 1 ELSE 0 END), 0) AS done, "
            f"COALESCE(SUM(CASE WHEN t.state IN ({failed_ph}) AND {activity} >= ? "
            "THEN 1 ELSE 0 END), 0) AS failed, "
            f"MIN(CASE WHEN t.state NOT IN ({terminal_ph}) THEN COALESCE(t.created_at, 0) END) "
            "AS oldest_open, "
            f"MAX({activity}) AS last_activity, "
            "GROUP_CONCAT(DISTINCT t.direction) AS directions "
            f"FROM a2a_tasks t WHERE {clause}"
        )
        select_params: list[Any] = [
            *sorted(WORKING_STATES),
            *sorted(QUEUED_STATES),
            cutoff,
            *sorted(FAILED_STATES),
            cutoff,
            *sorted(TERMINAL_STATES),
        ]
        row = conn.execute(sql, select_params + scope_params).fetchone()
        if row is not None:
            base["task_count"] = int(row["total"] or 0)
            base["working"] = int(row["working"] or 0)
            base["queued"] = int(row["queued"] or 0)
            base["done"] = int(row["done"] or 0)
            base["failed"] = int(row["failed"] or 0)
            directions = {part for part in str(row["directions"] or "").split(",") if part}
            base["direction"] = (
                "in+out" if {"inbound", "outbound"} <= directions
                else "in" if "inbound" in directions
                else "out" if "outbound" in directions
                else "-"
            )
            oldest = _num(row["oldest_open"])
            if oldest:
                base["oldest_age_seconds"] = _age(oldest, now)
            latest = _num(row["last_activity"]) or 0
        else:
            latest = 0
        if has_messages:
            row = conn.execute(
                "SELECT MAX(created_at) AS latest FROM a2a_task_messages WHERE created_at >= ?",
                (cutoff,),
            ).fetchone()
            message_latest = _num(row["latest"] if row else None)
            if message_latest:
                latest = max(latest, message_latest)
        if base["task_count"] or (latest and latest >= cutoff):
            base["state"] = "active"
        if latest:
            base["last_activity"] = latest
            base["last_activity_iso"] = _iso(latest)
    except sqlite3.Error:
        pass
    finally:
        conn.close()
    return base


def overview(
    window: Optional[str] = DEFAULT_WINDOW,
    *,
    root: str | Path | None = None,
    now: Optional[float] = None,
) -> dict[str, Any]:
    """One row per enabled, configured local profile."""
    root_path = default_root(root)
    current = time.time() if now is None else now
    cutoff = current - parse_window(window) * 3600
    items = [_overview_profile(ref, cutoff, current) for ref in _profile_refs(root_path)]
    items.sort(key=lambda item: (item["state"] != "active", -(item["last_activity"] or 0), item["profile"]))
    return {
        "window": window or DEFAULT_WINDOW,
        "generated_at": current,
        "generated_iso": _iso(current),
        "items": items,
        "total": len(items),
        "active": sum(1 for item in items if item["state"] == "active"),
    }


def _profile_by_name(name: str, root: Path) -> Optional[ProfileRef]:
    for ref in _profile_refs(root):
        if ref.name == name:
            return ref
    return None


def list_tasks(
    profile: Optional[str] = None,
    peer: Optional[str] = None,
    direction: Optional[str] = None,
    state: Optional[str] = None,
    window: Optional[str] = DEFAULT_WINDOW,
    limit: int = 200,
    *,
    root: str | Path | None = None,
    now: Optional[float] = None,
) -> dict[str, Any]:
    root_path = default_root(root)
    current = time.time() if now is None else now
    cutoff = current - parse_window(window) * 3600
    refs = _profile_refs(root_path)
    if profile:
        refs = [ref for ref in refs if ref.name == profile]
    items: list[dict[str, Any]] = []
    total = 0
    for ref in refs:
        db = ref.db_path
        if db is None:
            continue
        try:
            conn = _connect(db)
        except sqlite3.Error:
            continue
        try:
            if _table_exists(conn, "a2a_tasks"):
                columns = _columns(conn, "a2a_tasks")
                total += _count_tasks(
                    conn, columns, cutoff, peer=peer, direction=direction, state=state
                )
            for item in _task_rows(
                conn, cutoff, peer=peer, direction=direction, state=state,
                limit=limit, now=current,
            ):
                item["profile"] = ref.name
                items.append(item)
        except sqlite3.Error:
            continue
        finally:
            conn.close()
    items.sort(key=lambda item: (item["terminal"], -(item["last_activity"] or 0)))
    return {
        "window": window or DEFAULT_WINDOW,
        "generated_at": current,
        "generated_iso": _iso(current),
        "profile": profile,
        "items": items[: max(1, min(int(limit), MAX_TASKS))],
        "total": total,
    }


def _task_detail(ref: ProfileRef, task_id: str, now: float) -> Optional[dict[str, Any]]:
    db = ref.db_path
    if db is None:
        return None
    try:
        conn = _connect(db)
    except sqlite3.Error:
        return None
    try:
        if not _table_exists(conn, "a2a_tasks"):
            return None
        columns = _columns(conn, "a2a_tasks")
        row = conn.execute(
            f"SELECT {_select_list(columns, _TASK_COLUMNS)} FROM a2a_tasks WHERE task_id = ?",
            (task_id,),
        ).fetchone()
        if row is None:
            return None
        item = _task_row(row, now)
        item["profile"] = ref.name
        item["notes"] = _notes(conn, task_id)
        item["conversation"] = _conversation(ref, item.get("context_id"), task_id)
        item["output"] = _output(conn, task_id)
        session = _session_for(ref, item.get("context_id"), item.get("direction"))
        item["session"] = session
        item["trace"] = {
            "available": bool(session),
            "session_id": session["id"] if session else None,
            "reason": (
                None if session
                else "Inbound session transcript not found."
                if item.get("direction") == "inbound"
                else "Peer reasoning and tool calls are not exported over A2A."
            ),
        }
        return item
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def task_detail(task_id: str, profile: str, *, root: str | Path | None = None,
                now: Optional[float] = None) -> Optional[dict[str, Any]]:
    root_path = default_root(root)
    ref = _profile_by_name(profile, root_path)
    if ref is None:
        return None
    return _task_detail(ref, task_id, time.time() if now is None else now)


def _notes(conn: sqlite3.Connection, task_id: str) -> list[dict[str, Any]]:
    if not _table_exists(conn, "a2a_task_messages"):
        return []
    columns = _columns(conn, "a2a_task_messages")
    if "message_id" not in columns or "text" not in columns:
        return []
    wanted = ("message_id", "kind", "text", "created_at", "delivered_at", "suppressed_at")
    order = " ORDER BY created_at ASC" if "created_at" in columns else ""
    rows = conn.execute(
        f"SELECT {_select_list(columns, wanted)} "
        f"FROM a2a_task_messages WHERE task_id = ?{order} LIMIT 500",
        (task_id,),
    ).fetchall()
    return [
        {
            "message_id": row["message_id"],
            "kind": row["kind"],
            "text": (row["text"] or "")[:MAX_TEXT],
            "created_at": _num(row["created_at"]),
            "delivered_at": _num(row["delivered_at"]),
            "suppressed_at": _num(row["suppressed_at"]),
        }
        for row in rows
    ]


def _output(conn: sqlite3.Connection, task_id: str) -> dict[str, Any]:
    columns = _columns(conn, "a2a_tasks")
    if "reply" not in columns:
        return {"text": "", "parts": []}
    extra = ", reply_parts" if "reply_parts" in columns else ""
    row = conn.execute(
        f"SELECT reply{extra} FROM a2a_tasks WHERE task_id = ?", (task_id,)
    ).fetchone()
    if row is None:
        return {"text": "", "parts": []}
    parts: list[Any] = []
    if "reply_parts" in columns:
        try:
            parsed = json.loads(row["reply_parts"] or "[]")
            parts = parsed if isinstance(parsed, list) else []
        except (TypeError, ValueError):
            parts = []
    return {"text": (row["reply"] or "")[:MAX_TEXT], "parts": parts}


def _conversation(ref: ProfileRef, context_id: Optional[str], task_id: str) -> list[dict[str, Any]]:
    if not context_id:
        return []
    try:
        home = ref.home.resolve()
        base = ref.conversations_dir.resolve()
        path = (base / f"{conversation_filename(context_id)}.jsonl").resolve()
    except (OSError, RuntimeError):
        return []
    if not base.is_relative_to(home):
        return []
    if path.parent != base or not path.is_file():
        return []
    entries: list[dict[str, Any]] = []
    try:
        with open(path, encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(record, dict):
                    continue
                record_task = record.get("task_id")
                if record_task and record_task != task_id:
                    continue
                entries.append({
                    "ts": _record_time(record.get("ts")),
                    "role": record.get("role"),
                    "text": str(record.get("text") or "")[:MAX_TEXT],
                    "task_id": record_task,
                    "peer": record.get("peer"),
                    "origin": record.get("origin"),
                })
    except OSError:
        return []
    entries.sort(key=lambda item: item.get("ts") or 0)
    return entries[-500:]


def _record_time(value: Any) -> float:
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            pass
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return 0.0
    return 0.0


def _like_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _session_for(ref: ProfileRef, context_id: Optional[str], direction: Optional[str]) -> Optional[dict[str, Any]]:
    state = ref.state_path
    if not context_id or direction != "inbound" or state is None:
        return None
    try:
        conn = _connect(state)
    except sqlite3.Error:
        return None
    try:
        if not _table_exists(conn, "sessions"):
            return None
        columns = _columns(conn, "sessions")
        wanted = [name for name in ("id", "title", "started_at", "message_count", "session_key") if name in columns]
        if "id" not in wanted:
            return None
        order = " ORDER BY started_at DESC" if "started_at" in columns else ""
        row = conn.execute(
            f"SELECT {', '.join(wanted)} FROM sessions "
            f"WHERE session_key LIKE ? ESCAPE '\\'{order} LIMIT 1",
            (f"%:a2a:dm:{_like_escape(context_id)}",),
        ).fetchone()
        if row is None:
            return None
        return {
            "id": row["id"],
            "title": row["title"] if "title" in wanted else None,
            "started_at": _num(row["started_at"]) if "started_at" in wanted else None,
            "message_count": row["message_count"] if "message_count" in wanted else None,
        }
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def task_notes(task_id: str, profile: str, *, root: str | Path | None = None) -> Optional[list[dict[str, Any]]]:
    root_path = default_root(root)
    ref = _profile_by_name(profile, root_path)
    db = ref.db_path if ref is not None else None
    if db is None:
        return None
    try:
        conn = _connect(db)
    except sqlite3.Error:
        return None
    try:
        if not _table_exists(conn, "a2a_tasks"):
            return None
        exists = conn.execute("SELECT 1 FROM a2a_tasks WHERE task_id = ?", (task_id,)).fetchone()
        if exists is None:
            return None
        return _notes(conn, task_id)
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def list_watches(profile: Optional[str] = None, *, root: str | Path | None = None,
                 now: Optional[float] = None) -> dict[str, Any]:
    root_path = default_root(root)
    current = time.time() if now is None else now
    refs = _profile_refs(root_path)
    if profile:
        refs = [ref for ref in refs if ref.name == profile]
    items: list[dict[str, Any]] = []
    for ref in refs:
        db = ref.db_path
        if db is None:
            continue
        try:
            conn = _connect(db)
        except sqlite3.Error:
            continue
        try:
            if not _table_exists(conn, "a2a_watches"):
                continue
            placeholders = ",".join("?" for _ in ACTIVE_WATCH_STATES)
            watches = conn.execute(
                "SELECT watch_id, session_id, target_json, state, created_at, updated_at, "
                f"expires_at, last_error, lease_owner, lease_until FROM a2a_watches "
                f"WHERE state IN ({placeholders}) ORDER BY created_at DESC",
                ACTIVE_WATCH_STATES,
            ).fetchall()
            for watch in watches:
                watch_items = []
                if _table_exists(conn, "a2a_watch_items"):
                    for item in conn.execute(
                        "SELECT peer, task_id, state, short_state, errors, next_poll_at, "
                        "completed_at, context_id FROM a2a_watch_items WHERE watch_id = ? "
                        "ORDER BY peer, task_id",
                        (watch["watch_id"],),
                    ):
                        watch_items.append({
                            "peer": item["peer"],
                            "task_id": item["task_id"],
                            "state": item["state"],
                            "short_state": item["short_state"],
                            "errors": item["errors"],
                            "next_poll_at": _watch_ts(item["next_poll_at"]),
                            "completed_at": _num(item["completed_at"]),
                            "context_id": item["context_id"],
                        })
                targets = 0
                try:
                    parsed = json.loads(watch["target_json"] or "{}")
                    targets = len(parsed.get("targets") or []) if isinstance(parsed, dict) else 0
                except (TypeError, ValueError):
                    pass
                queued = 0
                if _table_exists(conn, "a2a_watch_publications"):
                    row = conn.execute(
                        "SELECT COUNT(*) AS n FROM a2a_watch_publications "
                        "WHERE watch_id = ? AND published_at IS NULL",
                        (watch["watch_id"],),
                    ).fetchone()
                    queued = int(row["n"] if row else 0)
                eligible = [
                    item for item in watch_items
                    if item["completed_at"] is None
                    and str(item["state"] or "") not in WATCH_ITEM_SKIP_STATES
                ]
                next_poll = None
                expires = _num(watch["expires_at"])
                if watch["state"] == "active" and expires is not None and expires > current:
                    next_poll = min(
                        (i["next_poll_at"] for i in eligible if i["next_poll_at"] is not None),
                        default=None,
                    )
                items.append({
                    "profile": ref.name,
                    "watch_id": watch["watch_id"],
                    "session_id": watch["session_id"],
                    "state": watch["state"],
                    "targets": targets,
                    "items": watch_items,
                    "item_count": len(watch_items),
                    "errors": sum(int(i["errors"] or 0) for i in watch_items),
                    "next_poll_at": next_poll,
                    "queued_publications": queued,
                    "lease_owner": watch["lease_owner"],
                    "lease_until": _num(watch["lease_until"]),
                    "expires_at": _num(watch["expires_at"]),
                    "created_at": _num(watch["created_at"]),
                    "updated_at": _num(watch["updated_at"]),
                    "last_error": watch["last_error"],
                })
        except sqlite3.Error:
            continue
        finally:
            conn.close()
    items.sort(key=lambda item: (-(item["updated_at"] or 0), item["profile"]))
    return {
        "generated_at": current,
        "generated_iso": _iso(current),
        "profile": profile,
        "items": items,
        "total": len(items),
    }
