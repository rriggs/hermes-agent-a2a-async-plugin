"""Read-only A2A activity routes for the Hermes dashboard.

Mounted at ``/api/plugins/a2a-async/``. Every handler is a plain ``def`` so the
SQLite scans run in FastAPI's worker thread instead of the dashboard event loop.
There is no write handler and no peer RPC: all data comes from
``a2a_async_plugin.activity``, which opens every database with ``mode=ro``.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Optional

from fastapi import APIRouter, HTTPException, Query

_PLUGIN_ROOT = Path(__file__).resolve().parent.parent
if str(_PLUGIN_ROOT) not in sys.path:
    sys.path.insert(0, str(_PLUGIN_ROOT))

from a2a_async_plugin import activity  # noqa: E402

router = APIRouter()


@router.get("/overview")
def overview(window: str = Query("24h", description="1h, 24h, 7d, 30d, or all")):
    try:
        return activity.overview(window)
    except Exception as exc:  # plugin contract: never raise out to the client
        return {"items": [], "total": 0, "window": window, "error": type(exc).__name__}


@router.get("/tasks")
def tasks(
    task_profile: Optional[str] = Query(None, description="Filter to one local profile; empty means all"),
    peer: Optional[str] = Query(None),
    direction: Optional[str] = Query(None, pattern="^(inbound|outbound)?$"),
    state: Optional[str] = Query(None),
    window: str = Query("24h"),
    limit: int = Query(200, ge=1, le=1000),
):
    try:
        return activity.list_tasks(
            profile=task_profile or None,
            peer=peer or None,
            direction=direction or None,
            state=state or None,
            window=window,
            limit=limit,
        )
    except Exception as exc:
        return {"items": [], "total": 0, "window": window, "error": type(exc).__name__}


@router.get("/tasks/{task_id}")
def task_detail(task_id: str, task_profile: str = Query(..., min_length=1)):
    try:
        item = activity.task_detail(task_id, task_profile)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=type(exc).__name__) from exc
    if item is None:
        raise HTTPException(status_code=404, detail="task not found in that profile")
    return item


@router.get("/tasks/{task_id}/notes")
def task_notes(task_id: str, task_profile: str = Query(..., min_length=1)):
    try:
        notes = activity.task_notes(task_id, task_profile)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=type(exc).__name__) from exc
    if notes is None:
        raise HTTPException(status_code=404, detail="task not found in that profile")
    return {"task_id": task_id, "profile": task_profile, "items": notes, "total": len(notes)}


@router.get("/watches")
def watches(task_profile: Optional[str] = Query(None, description="Filter to one local profile; empty means all")):
    try:
        return activity.list_watches(task_profile or None)
    except Exception as exc:
        return {"items": [], "total": 0, "error": type(exc).__name__}
