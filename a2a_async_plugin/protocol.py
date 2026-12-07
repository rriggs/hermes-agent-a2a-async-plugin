"""
A2A protocol helpers — Agent Card construction, JSON-RPC framing, task store,
and disk-backed conversation persistence.

Wire shape follows A2A Protocol v1.0 (JSON-RPC 2.0 binding over HTTP):
  - Agent Card served at GET /.well-known/agent-card.json (canonical v1.0; legacy agent.json also answers)
  - Tasks via POST {jsonrpc:"2.0", method:"message/send", params:{...}}
  - Streaming via ``message/stream`` → SSE; events are StreamResponse objects
    discriminated by member presence (``statusUpdate`` / ``artifactUpdate``),
    stream closure signals the terminal state (no ``final`` field in v1.0)
  - Task states / message roles are v1.0 SCREAMING_SNAKE_CASE enums
  - Parts are the v1.0 unified shape ({"text": ..., "mediaType": ...}),
    discriminated by member presence (no ``kind`` field)
  - Push notification configs carry ``configId`` + ``createdAt`` and can be
    passed inline in ``message/send`` via configuration.taskPushNotificationConfig

We deliberately implement the A2A subset needed by Hermes with stdlib only
(no a2a-sdk). Inbound text, data, and file Parts are rendered for the agent;
``extract_text`` stays tolerant of v0.3 peers.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import http.client
import ipaddress
import json
import copy
import logging
import math
import mimetypes
import os
import socket
import shutil
import sqlite3
import ssl
import stat
import sys
import threading
import time
import urllib.parse
import urllib.request
from urllib.error import URLError
import uuid
from collections import OrderedDict, defaultdict, deque
from concurrent.futures import Future
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger(__name__)

PROTOCOL_VERSION = "1.0"
A2A_TASK_SCHEMA_VERSION = 12
MAX_OUTBOUND_FILE_BYTES = 20 * 1024 * 1024
_DEFAULT_OUTPUT_MODES = ("text/plain", "application/json")


def _load_plugin_version() -> str:
    """Read this plugin's version from the adjacent ``plugin.yaml`` at import.

    Resolved once so the running build can be reported three ways without SSH or
    a file mtime guess: the startup log line, the Agent Card ``version`` field
    (which is the agent implementation's version per the v1.0 proto -- the wire
    protocol version lives in ``supportedInterfaces[].protocolVersion``), and the
    ``/metrics`` snapshot. Keep this dependency-free: a manifest that cannot be
    read yields ``"unknown"`` rather than failing plugin load.
    """
    try:
        from pathlib import Path
        manifest = Path(__file__).resolve().parent.parent / "plugin.yaml"
        for line in manifest.read_text(encoding="utf-8").splitlines():
            if line.strip().startswith("version:"):
                return line.split(":", 1)[1].strip().strip("'\"") or "unknown"
    except Exception:
        pass
    return "unknown"


PLUGIN_VERSION = _load_plugin_version()

# A2A v1.0 task lifecycle states.
STATE_SUBMITTED = "TASK_STATE_SUBMITTED"
STATE_WORKING = "TASK_STATE_WORKING"
STATE_INPUT_REQUIRED = "TASK_STATE_INPUT_REQUIRED"
STATE_AUTH_REQUIRED = "TASK_STATE_AUTH_REQUIRED"
STATE_COMPLETED = "TASK_STATE_COMPLETED"
STATE_FAILED = "TASK_STATE_FAILED"
STATE_CANCELED = "TASK_STATE_CANCELED"
STATE_REJECTED = "TASK_STATE_REJECTED"

TERMINAL_STATES = frozenset({STATE_COMPLETED, STATE_FAILED, STATE_CANCELED, STATE_REJECTED})

# A2A v1.0 message roles.
ROLE_USER = "ROLE_USER"
ROLE_AGENT = "ROLE_AGENT"

# The agent starts its reply with this marker when it needs clarification from
# the peer before it can complete the task; the adapter maps such replies to
# TASK_STATE_INPUT_REQUIRED (marker stripped, text in status.message).
INPUT_REQUIRED_MARKER = "[INPUT_REQUIRED]"

# The agent starts its reply with this marker when the task will outlive the
# turn because it started background work; the adapter maps such replies to
# TASK_STATE_WORKING and keeps the task open (marker stripped, text in
# status.message). The next turn-final reply in the context completes it.
WORKING_MARKER = "[WORKING]"

# JSON-RPC / A2A error codes.
# -32001..-32003 are A2A spec-defined and used only with their spec semantics.
# Custom errors live at -32050..-32059 (JSON-RPC implementation-defined server
# error space, clear of the A2A-reserved block).
ERR_PARSE = -32700
ERR_INVALID_PARAMS = -32602
ERR_METHOD_NOT_FOUND = -32601
ERR_TASK_NOT_FOUND = -32001        # A2A spec: TaskNotFoundError
ERR_TASK_NOT_CANCELABLE = -32002   # A2A spec: TaskNotCancelableError
ERR_PUSH_NOT_SUPPORTED = -32003    # A2A spec: PushNotificationNotSupportedError
ERR_UNAUTHORIZED = -32050
ERR_RATE_LIMITED = -32051
ERR_UNTRUSTED_PEER = -32052

# Maximum turns an A2A conversation can have before anti-loop kicks in.
# Default 5, configurable via A2A_MAX_PINGPONG_TURNS env (max 20).
_DEFAULT_MAX_PINGPONG = 5
_HARD_MAX_PINGPONG = 20


def max_pingpong_turns() -> int:
    try:
        v = int(os.getenv("A2A_MAX_PINGPONG_TURNS", str(_DEFAULT_MAX_PINGPONG)))
        return max(1, min(v, _HARD_MAX_PINGPONG))
    except (ValueError, TypeError):
        return _DEFAULT_MAX_PINGPONG


def now_iso() -> str:
    """ISO 8601 UTC timestamp with millisecond precision (A2A v1.0)."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def iso_from_epoch(value: Any) -> str:
    """Render a persisted epoch timestamp the way ``now_iso`` renders the clock.

    ``Task.status.timestamp`` is the time the status was recorded. Stored rows
    carry epoch seconds (SQLite REAL); the wire carries ISO 8601. A missing or
    malformed value falls back to the current time so one bad row cannot break
    a read.
    """
    try:
        ts = float(value)
    except (TypeError, ValueError):
        return now_iso()
    if ts <= 0:
        return now_iso()
    try:
        return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    except (OverflowError, OSError, ValueError):
        return now_iso()


def _coerce_epoch(value: Any) -> float:
    """Best-effort positive, renderable epoch from a durable column, or 0.0.

    SQLite's REAL affinity does not reject text, and it will happily store
    ``inf`` or a finite value outside ``datetime``'s range. Recovery must
    degrade to the next candidate column instead of abandoning the store on
    one bad value, and a value ``iso_from_epoch`` cannot render must not be
    selected: the render would fall back to the current clock and make an
    unchanged row look freshly updated on every read.
    """
    try:
        stamp = float(value or 0.0)
    except (TypeError, ValueError):
        return 0.0
    if not math.isfinite(stamp) or stamp <= 0:
        return 0.0
    try:
        datetime.fromtimestamp(stamp, timezone.utc)
    except (OverflowError, OSError, ValueError):
        return 0.0
    return stamp


# Distinct from None: ``build_task(None)`` means "this transition just
# happened" and stamps the clock; a stored row with no usable timestamp must
# omit the field instead of inventing one (issue #28 review round 2).
_OMIT_TIMESTAMP = object()


def stored_status_epoch(rec: dict) -> Optional[float]:
    """The recorded transition epoch for a stored row, or None if none is usable.

    Every candidate is validated by ``_coerce_epoch``: text, ``inf``, and
    out-of-range values fall through, and a row with no usable candidate
    returns None so callers omit the field instead of inventing a time.
    """
    return (_coerce_epoch(rec.get("status_updated_at"))
            or _coerce_epoch(rec.get("completed_at"))
            or _coerce_epoch(rec.get("created_at"))
            or None)


def normalize_output_modes(values: Any = None, *,
                           default: tuple[str, ...] = _DEFAULT_OUTPUT_MODES) -> list[str]:
    """Validate MIME modes, dedupe them, and always advertise text/plain first."""
    if values is None:
        candidates = default
    elif isinstance(values, str):
        candidates = values.split(",")
    elif isinstance(values, (list, tuple)):
        candidates = values
    else:
        candidates = ()
    modes = []
    for value in candidates:
        mode = str(value or "").strip().lower()
        if (not mode or mode.count("/") != 1 or mode.startswith("/") or mode.endswith("/")
                or any(char.isspace() or ord(char) < 33 for char in mode)):
            continue
        major, minor = mode.split("/", 1)
        if not major or not minor or ("*" in mode and mode not in {"*/*"} and not mode.endswith("/*")):
            continue
        if mode not in modes and mode != "text/plain":
            modes.append(mode)
    return ["text/plain", *modes]


def _output_mode_matches(media_type: str, modes: list[str]) -> bool:
    candidate = str(media_type or "").strip().lower()
    return any(
        mode == "*/*" or mode == candidate
        or (mode.endswith("/*") and candidate.startswith(mode[:-1]))
        for mode in modes
    )


def build_output_parts(text: str, attachments: Optional[list[dict]] = None, *,
                       output_modes: Any = None,
                       accepted_output_modes: Any = None) -> list[dict]:
    """Choose response Parts from configured and peer-accepted MIME modes.

    Missing peer preferences are treated as text-only for compatibility with
    pre-v1.0 callers. Valid JSON is structured only when both sides advertise
    ``application/json``; file/data parts likewise require both sides to accept
    their media type.
    """
    local_modes = normalize_output_modes(output_modes)
    if accepted_output_modes is None:
        # Pre-v1.0 caller: an omitted acceptedOutputModes means the legacy
        # text-carrier contract, not "text/plain MIME is acceptable". Matching
        # on MIME alone would let a text/plain FilePart through, which is a
        # different carrier than an older peer knows how to handle.
        return [text_part(text)] if text else []
    peer_modes = normalize_output_modes(accepted_output_modes, default=("text/plain",))
    parts: list[dict] = []
    if text:
        if (_output_mode_matches("application/json", local_modes)
                and _output_mode_matches("application/json", peer_modes)):
            try:
                value = json.loads(text)
            except (TypeError, ValueError):
                value = None
            else:
                parts.append(data_part(value))
        if not parts:
            parts.append(text_part(text))
    for part in attachments or []:
        if not isinstance(part, dict):
            continue
        media_type = str(part.get("mediaType") or "application/octet-stream").strip().lower()
        if (_output_mode_matches(media_type, local_modes)
                and _output_mode_matches(media_type, peer_modes)):
            parts.append(copy.deepcopy(part))
    return parts


# --------------------------------------------------------------------------
# Agent Card (v1.0)
# --------------------------------------------------------------------------

def build_agent_card(
    *,
    name: str,
    url: str,
    description: str,
    skills: Optional[list[dict]] = None,
    streaming: bool = False,
    push_notifications: bool = False,
    auth_required: bool = False,
    tenant: str = "",
    input_modes: Optional[list[str]] = None,
    output_modes: Optional[list[str]] = None,
) -> dict:
    """Construct an A2A v1.0 Agent Card document.

    ``tenant`` is the optional v1.0 multi-tenancy routing key advertised on
    AgentInterface. When present, clients MUST echo it in request params.
    """
    iface: dict[str, Any] = {
        "url": url,
        "protocolBinding": "JSONRPC",
        "protocolVersion": PROTOCOL_VERSION,
    }
    if tenant:
        iface["tenant"] = tenant

    card: dict[str, Any] = {
        "name": name,
        "description": description,
        "url": url,  # convenience for pre-1.0 clients; canonical is supportedInterfaces
        "version": PLUGIN_VERSION,
        "provider": {
            "organization": os.getenv("A2A_PROVIDER_ORG", "Hermes Agent"),
            "url": os.getenv("A2A_PROVIDER_URL", "") or url,
        },
        "supportedInterfaces": [iface],
        "capabilities": {
            "streaming": streaming,
            "pushNotifications": push_notifications,
            "stateTransitionHistory": False,
            "extendedAgentCard": False,
        },
        "defaultInputModes": input_modes or ["text/plain"],
        "defaultOutputModes": normalize_output_modes(output_modes),
        "skills": skills or [],
    }
    if auth_required:
        card["securitySchemes"] = {
            "bearer": {"type": "http", "scheme": "bearer"}
        }
        card["security"] = [{"bearer": []}]
    return card


def skills_from_toolsets(toolsets: "list[str] | dict[str, list[str]] | None",
                         *, output_modes: Optional[dict[str, Any]] = None) -> list[dict]:
    """Derive A2A skill descriptors from the agent's toolsets.

    Accepts either a plain list of toolset names, or a mapping of toolset name
    → tool names (built from the live tool registry for dynamic Agent Cards —
    tool names become tags so peers can match tasks to us).
    """
    skills = []
    mode_overrides = output_modes or {}

    def add_modes(skill: dict, toolset_name: str) -> None:
        if toolset_name in mode_overrides:
            skill["outputModes"] = normalize_output_modes(
                mode_overrides[toolset_name], default=("text/plain",))

    if isinstance(toolsets, dict):
        for ts_name in sorted(toolsets.keys()):
            tool_names = [str(t) for t in (toolsets[ts_name] or [])]
            skill = {
                "id": f"toolset.{ts_name}",
                "name": ts_name,
                "description": f"Hermes '{ts_name}' capabilities",
                "tags": [ts_name] + tool_names[:10],
            }
            add_modes(skill, ts_name)
            skills.append(skill)
    else:
        for ts in sorted(set(toolsets or [])):
            skill = {
                "id": f"toolset.{ts}",
                "name": ts,
                "description": f"Hermes '{ts}' capabilities",
                "tags": [ts],
            }
            add_modes(skill, ts)
            skills.append(skill)
    if not skills:
        skill = {
            "id": "general",
            "name": "general",
            "description": "General-purpose conversational agent",
            "tags": ["general"],
        }
        add_modes(skill, "general")
        skills.append(skill)
    return skills


# --------------------------------------------------------------------------
# JSON-RPC framing
# --------------------------------------------------------------------------

def jsonrpc_result(req_id: Any, result: Any) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def jsonrpc_error(req_id: Any, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def send_message_response(payload: dict) -> dict:
    """A2A v1.0 SendMessageResponse oneof wrapper.

    The JSON-RPC ``SendMessage`` result is not a bare Task/Message; it is a
    wrapper containing exactly one of ``task`` or ``message``. Legacy methods
    still return bare payloads for compatibility.
    """
    if isinstance(payload, dict) and payload.get("status") and payload.get("id"):
        return {"task": payload}
    return {"message": payload}


def unwrap_send_message_response(result: Any) -> Any:
    """Return the Task/Message inside a v1.0 response, or pass legacy through."""
    if isinstance(result, dict):
        if isinstance(result.get("task"), dict):
            return result["task"]
        if isinstance(result.get("message"), dict):
            return result["message"]
    return result


def stream_task(task: dict) -> dict:
    """v1.0 StreamResponse with a task member."""
    return {"task": task}


def stream_message(message: dict) -> dict:
    """v1.0 StreamResponse with a message member."""
    return {"message": message}


def new_task_id() -> str:
    return "task-" + uuid.uuid4().hex[:16]


def new_context_id() -> str:
    return "ctx-" + uuid.uuid4().hex[:16]


def text_part(text: str) -> dict:
    """Build a v1.0 text Part (member-presence discriminated, no ``kind``)."""
    return {"text": text, "mediaType": "text/plain"}


def file_part(url: str = "", raw: str = "", filename: str = "",
              media_type: str = "application/octet-stream") -> dict:
    """Build a v1.0 file Part.

    Either ``url`` (file reference) or ``raw`` (base64-encoded bytes) must be
    provided. Discrimination is by member presence — no ``kind`` field.
    """
    part: dict[str, Any] = {"mediaType": media_type}
    if filename:
        part["filename"] = filename
    if url:
        part["url"] = url
    elif raw:
        part["raw"] = raw
    return part


def outbound_file_part(path_or_url: "os.PathLike[str] | str", filename: str = "",
                       media_type: str = "", *,
                       max_bytes: int = MAX_OUTBOUND_FILE_BYTES) -> tuple[Optional[dict], str]:
    """Encode a bounded local file as raw base64, or preserve a safe public URL."""
    source = os.fspath(path_or_url)
    parsed = urllib.parse.urlsplit(source)
    windows_drive_path = len(parsed.scheme) == 1 and len(source) > 2 and source[1] == ":"
    if (parsed.scheme or parsed.netloc) and not windows_drive_path:
        if parsed.scheme.lower() not in {"http", "https"} or not _safe_inbound_url(source):
            return None, "file URL is not an allowed public HTTP(S) address"
        safe_name = _safe_inbound_filename(filename or _inbound_url_filename(source))
        effective_type = _normalise_media_type(media_type) or mimetypes.guess_type(parsed.path)[0]
        return file_part(
            url=source,
            filename=safe_name,
            media_type=effective_type or "application/octet-stream",
        ), ""

    if max_bytes < 0:
        return None, "outbound file limit must be non-negative"
    path = Path(source).expanduser()
    safe_name = _safe_inbound_filename(filename or path.name)
    fd = -1
    try:
        try:
            if stat.S_ISLNK(path.lstat().st_mode):
                return None, "file path is not a regular file"
        except OSError:
            pass
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        fd = os.open(path, flags)
        file_stat = os.fstat(fd)
        if not stat.S_ISREG(file_stat.st_mode):
            return None, "file path is not a regular file"
        if file_stat.st_size > max_bytes:
            return None, f"file exceeds the {max_bytes}-byte outbound limit"
        with os.fdopen(fd, "rb") as stream:
            fd = -1
            payload = stream.read(max_bytes + 1)
        if len(payload) > max_bytes:
            return None, f"file exceeds the {max_bytes}-byte outbound limit"
    except OSError as exc:
        logger.debug("A2A: outbound file could not be read (%s)", type(exc).__name__)
        return None, f"file could not be read ({type(exc).__name__})"
    finally:
        if fd >= 0:
            os.close(fd)
    effective_type = _normalise_media_type(media_type) or mimetypes.guess_type(safe_name)[0]
    part = {"raw": base64.b64encode(payload).decode("ascii"),
            "filename": safe_name,
            "mediaType": effective_type or "application/octet-stream"}
    return part, ""


def data_part(data: Any, media_type: str = "application/json") -> dict:
    """Build a v1.0 data Part (structured data, no ``kind`` field)."""
    return {"data": data, "mediaType": media_type}


def text_message(role: str, text: str, context_id: str = "", *,
                 parts: Optional[list[dict]] = None,
                 message_id: Optional[str] = None) -> dict:
    """Build a v1.0 Message, defaulting to a single text Part for compatibility."""
    msg: dict[str, Any] = {
        "role": role,  # ROLE_USER | ROLE_AGENT
        "parts": copy.deepcopy(parts) if parts is not None else [text_part(text)],
        "messageId": message_id or uuid.uuid4().hex,
    }
    if context_id:
        msg["contextId"] = context_id
    return msg


def _status_message_id(task_id: str, context_id: str, state: str,
                       parts: list[dict]) -> str:
    """Stable Message identity for a non-terminal status snapshot.

    A status message is rebuilt every time ``GetTask`` renders the task. A fresh
    UUID per render makes every poll look like a new message to a watcher, which
    then re-delivers the same progress note on every poll. Derive the id from the
    content instead: identical snapshots keep their id, and a changed note gets a
    new one.
    """
    canonical = json.dumps(parts, sort_keys=True, separators=(",", ":"),
                           ensure_ascii=False, default=str)
    digest = hashlib.sha256(canonical.encode("utf-8", "replace")).hexdigest()
    return uuid.uuid5(
        uuid.NAMESPACE_URL,
        f"a2a:status:{task_id}:{context_id}:{state}:{digest}",
    ).hex


def message_with_parts(role: str, parts: list[dict], context_id: str = "") -> dict:
    """Build an A2A v1.0 Message with arbitrary Parts (text, file, data)."""
    msg: dict[str, Any] = {
        "role": role,
        "parts": parts,
        "messageId": uuid.uuid4().hex,
    }
    if context_id:
        msg["contextId"] = context_id
    return msg


_DEFAULT_MAX_INBOUND_FILE_MB = 20.0
_DEFAULT_INBOUND_FILE_TTL_DAYS = 7.0
MAX_JSON_BODY_BYTES = 32 * 1024 * 1024
_DEFAULT_INBOUND_FILE_MEDIA_TYPES = (
    "image/avif", "image/bmp", "image/gif", "image/heic", "image/jpeg",
    "image/png", "image/svg+xml", "image/tiff", "image/webp",
    "audio/aac", "audio/flac", "audio/mp4", "audio/mpeg", "audio/ogg",
    "audio/wav", "audio/webm",
    "video/mp4", "video/ogg", "video/quicktime", "video/webm",
    "text/csv", "text/html", "text/markdown", "text/plain", "text/xml", "text/yaml",
    "application/json", "application/pdf", "application/rtf", "application/msword",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    "application/vnd.oasis.opendocument.text",
    "application/vnd.oasis.opendocument.spreadsheet",
    "application/vnd.oasis.opendocument.presentation",
    "application/zip",
)


@dataclass(frozen=True)
class InboundFilePolicy:
    files_dir: Path
    max_bytes: int
    media_types: tuple[str, ...]
    ttl_seconds: int


def _profiled_env(name: str) -> str:
    """Read a setting from the active multiplex profile, never its bridged default env."""
    try:
        from agent.secret_scope import current_secret_scope, get_secret, is_multiplex_active
    except ImportError:
        return os.getenv(name, "").strip()
    try:
        scoped = bool(is_multiplex_active() and current_secret_scope() is not None)
    except Exception:
        return os.getenv(name, "").strip()
    if scoped:
        try:
            return (get_secret(name) or "").strip()
        except Exception:
            logger.warning("A2A: could not read profile-scoped setting %s", name, exc_info=True)
            return ""
    return os.getenv(name, "").strip()


def _files_dir() -> Path:
    """Resolve the active profile's A2A attachment inbox."""
    override = _profiled_env("A2A_FILES_DIR")
    if override:
        return Path(override).expanduser()
    try:
        from hermes_constants import get_hermes_home
        base = Path(get_hermes_home())
    except Exception:
        base = Path(_profiled_env("HERMES_HOME") or "~/.hermes").expanduser()
    return base / "a2a_files"


def _max_inbound_file_bytes() -> int:
    try:
        megabytes = float(_profiled_env("A2A_MAX_INBOUND_FILE_MB") or _DEFAULT_MAX_INBOUND_FILE_MB)
    except (TypeError, ValueError):
        megabytes = _DEFAULT_MAX_INBOUND_FILE_MB
    if not math.isfinite(megabytes) or megabytes <= 0:
        megabytes = _DEFAULT_MAX_INBOUND_FILE_MB
    return max(1, int(megabytes * 1024 * 1024))


def _inbound_file_ttl_seconds() -> int:
    try:
        days = float(_profiled_env("A2A_INBOUND_FILE_TTL_DAYS") or _DEFAULT_INBOUND_FILE_TTL_DAYS)
    except (TypeError, ValueError):
        days = _DEFAULT_INBOUND_FILE_TTL_DAYS
    if not math.isfinite(days) or days < 0:
        days = _DEFAULT_INBOUND_FILE_TTL_DAYS
    return int(days * 24 * 60 * 60)


def _allowed_inbound_file_media_types() -> tuple[str, ...]:
    configured = _profiled_env("A2A_INBOUND_FILE_MEDIA_TYPES")
    if configured:
        return tuple(item.strip().lower() for item in configured.split(",") if item.strip())
    return _DEFAULT_INBOUND_FILE_MEDIA_TYPES


def _normalise_media_type(media_type: Any) -> str:
    return str(media_type or "").split(";", 1)[0].strip().lower()


def _inbound_media_type(media_type: Any, filename: str) -> str:
    declared = _normalise_media_type(media_type)
    if declared:
        return declared
    guessed, _encoding = mimetypes.guess_type(filename)
    return _normalise_media_type(guessed)


def _inbound_media_type_allowed(media_type: str,
                                allowed_media_types: Optional[tuple[str, ...]] = None) -> bool:
    candidate = _normalise_media_type(media_type)
    if not candidate or "/" not in candidate:
        return False
    active_allowlist = (allowed_media_types if allowed_media_types is not None
                        else _allowed_inbound_file_media_types())
    for allowed in active_allowlist:
        if allowed == "*/*" or allowed == candidate:
            return True
        if allowed.endswith("/*") and candidate.startswith(allowed[:-1]):
            return True
    return False


def capture_inbound_file_policy() -> InboundFilePolicy:
    """Capture profile-specific attachment settings before entering HTTP worker threads."""
    return InboundFilePolicy(
        files_dir=_files_dir().expanduser().resolve(),
        max_bytes=_max_inbound_file_bytes(),
        media_types=_allowed_inbound_file_media_types(),
        ttl_seconds=_inbound_file_ttl_seconds(),
    )


def inbound_file_input_modes(policy: Optional[InboundFilePolicy] = None) -> list[str]:
    media_types = policy.media_types if policy is not None else _allowed_inbound_file_media_types()
    return list(dict.fromkeys(("text/plain", *media_types)))


def _inbound_task_dir_name(task_id: str) -> str:
    safe = _safe_name(task_id)
    if safe == task_id and len(safe) <= 200:
        return safe
    suffix = hashlib.sha256(task_id.encode("utf-8", "surrogatepass")).hexdigest()[:16]
    return f"{safe[:180]}-{suffix}"


def _safe_inbound_filename(filename: Any) -> str:
    raw = str(filename or "attachment").replace("\\", "/").split("/")[-1]
    safe = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in raw)
    safe = safe.lstrip(".")[:128]
    return safe or "attachment"


def _inbound_url_filename(url: str) -> str:
    try:
        return urllib.parse.urlsplit(url).path.rsplit("/", 1)[-1]
    except ValueError:
        return ""


def _save_inbound_file(payload: bytes, filename: Any, task_id: str,
                       files_dir: Optional["os.PathLike[str]"] = None) -> tuple[Optional[Path], str]:
    safe_name = _safe_inbound_filename(filename)
    root = Path(files_dir) if files_dir is not None else _files_dir()
    root = root.expanduser().resolve()
    task_id = task_id or uuid.uuid4().hex
    task_dir = root / _inbound_task_dir_name(task_id)
    try:
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        task_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        if task_dir.is_symlink() or task_dir.resolve().parent != root:
            raise OSError("task inbox escaped the configured files directory")
        os.chmod(task_dir, 0o700)
        task_id_path = task_dir / ".a2a-task-id"
        try:
            task_id_fd = os.open(task_id_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            pass
        else:
            with os.fdopen(task_id_fd, "w", encoding="utf-8") as task_id_file:
                task_id_file.write(json.dumps({"task_id": task_id}))
        stem, suffix = os.path.splitext(safe_name)
        for index in range(10_000):
            name = safe_name if index == 0 else f"{stem or 'attachment'}-{index}{suffix}"
            path = task_dir / name
            try:
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o600)
            except FileExistsError:
                try:
                    existing_fd = os.open(
                        path,
                        os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0),
                    )
                    with os.fdopen(existing_fd, "rb") as existing:
                        existing_stat = os.fstat(existing.fileno())
                        if (stat.S_ISREG(existing_stat.st_mode)
                                and existing_stat.st_size == len(payload)
                                and existing.read() == payload):
                            os.fchmod(existing.fileno(), 0o600)
                            os.utime(task_dir, None)
                            return path, ""
                except OSError:
                    pass
                continue
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(payload)
            except Exception:
                path.unlink(missing_ok=True)
                raise
            return path, ""
        raise OSError("too many files with the same name")
    except OSError as exc:
        logger.warning("A2A: could not materialize inbound file %r: %s", safe_name, exc)
        return None, f"[file: {safe_name}] could not be saved ({type(exc).__name__})"


def cleanup_inbound_files(files_dir: Optional["os.PathLike[str]"], task_store: Any = None,
                          *, now: Optional[float] = None,
                          ttl_seconds: Optional[int] = None) -> int:
    """Remove expired task inboxes, retaining files for active tasks and within the configured TTL."""
    ttl = _inbound_file_ttl_seconds() if ttl_seconds is None else int(ttl_seconds)
    if ttl <= 0:
        return 0
    root = Path(files_dir) if files_dir is not None else _files_dir()
    root = root.expanduser().resolve()
    current_time = time.time() if now is None else now
    try:
        entries = list(root.iterdir())
    except OSError:
        return 0

    removed = 0
    for task_dir in entries:
        try:
            directory_stat = task_dir.lstat()
        except OSError:
            continue
        if not stat.S_ISDIR(directory_stat.st_mode):
            continue
        task_id = task_dir.name
        metadata_path = task_dir / ".a2a-task-id"
        try:
            metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
            if isinstance(metadata, dict) and isinstance(metadata.get("task_id"), str):
                task_id = metadata["task_id"]
        except (OSError, ValueError):
            pass

        record = None
        if task_store is not None:
            try:
                record = task_store.get(task_id)
            except Exception:
                logger.debug("A2A: could not inspect task %s during inbox cleanup", task_id, exc_info=True)
                continue
        if record and record.get("state") not in TERMINAL_STATES:
            continue
        try:
            completed_at = float((record or {}).get("completed_at") or directory_stat.st_mtime)
        except (TypeError, ValueError):
            completed_at = directory_stat.st_mtime
        last_activity = max(completed_at, directory_stat.st_mtime)
        if current_time - last_activity < ttl:
            continue
        try:
            shutil.rmtree(task_dir)
        except OSError:
            logger.debug("A2A: could not remove expired file inbox %s", task_dir, exc_info=True)
        else:
            removed += 1
    return removed


def _materialize_raw_file(raw: str, filename: Any, media_type: str, task_id: str,
                          policy: InboundFilePolicy) -> tuple[Optional[Path], str]:
    safe_name = _safe_inbound_filename(filename)
    max_bytes = policy.max_bytes
    if len(raw) > 4 * ((max_bytes + 2) // 3):
        return None, f"[file: {safe_name}] rejected: exceeds the {max_bytes}-byte inbound file limit"
    if not _inbound_media_type_allowed(media_type, policy.media_types):
        return None, f"[file: {safe_name}] rejected: media type {media_type or 'application/octet-stream'} is not allowed"
    try:
        payload = base64.b64decode(raw, validate=True)
    except (binascii.Error, ValueError):
        return None, f"[file: {safe_name}] rejected: invalid base64 payload"
    if len(payload) > max_bytes:
        return None, f"[file: {safe_name}] rejected: exceeds the {max_bytes}-byte inbound file limit"
    return _save_inbound_file(payload, safe_name, task_id, policy.files_dir)


def _resolve_public_file_address(url: str) -> Optional[str]:
    try:
        parsed = urllib.parse.urlsplit(url)
        hostname = parsed.hostname
        port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
    except ValueError:
        return None
    if (parsed.scheme.lower() not in {"http", "https"} or not hostname
            or parsed.username is not None or parsed.password is not None
            or any(ord(char) < 33 for char in url)):
        return None
    try:
        addresses = {ipaddress.ip_address(hostname)}
    except ValueError:
        try:
            resolved = socket.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
            addresses = {ipaddress.ip_address(info[4][0]) for info in resolved}
        except (OSError, ValueError, IndexError):
            return None
    if not addresses or not all(address.is_global for address in addresses):
        return None
    return sorted(addresses, key=lambda address: (address.version, int(address)))[0].compressed


def _safe_inbound_url(url: str) -> bool:
    return _resolve_public_file_address(url) is not None


class _PinnedHTTPConnection(http.client.HTTPConnection):
    def __init__(self, host, connect_address: str, **kwargs):
        self._connect_address = connect_address
        super().__init__(host, **kwargs)

    def connect(self):
        self.sock = socket.create_connection((self._connect_address, self.port), self.timeout)


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, host, connect_address: str, tls_server_name: str, **kwargs):
        self._connect_address = connect_address
        self._tls_server_name = tls_server_name
        self._tls_context = kwargs.get("context") or ssl.create_default_context()
        super().__init__(host, **kwargs)

    def connect(self):
        sock = socket.create_connection((self._connect_address, self.port), self.timeout)
        self.sock = self._tls_context.wrap_socket(sock, server_hostname=self._tls_server_name)


class _PinnedHTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req):
        address = _resolve_public_file_address(req.full_url)
        if address is None:
            raise URLError("inbound file URL resolved to a non-public address")
        return self.do_open(
            lambda host, **kwargs: _PinnedHTTPConnection(host, address, **kwargs), req)


class _PinnedHTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self):
        self._tls_context = ssl.create_default_context()
        super().__init__(context=self._tls_context)

    def https_open(self, req):
        address = _resolve_public_file_address(req.full_url)
        if address is None:
            raise URLError("inbound file URL resolved to a non-public address")
        hostname = urllib.parse.urlsplit(req.full_url).hostname or ""
        return self.do_open(
            lambda host, **kwargs: _PinnedHTTPSConnection(host, address, hostname, **kwargs),
            req, context=self._tls_context,
        )


class _SafeInboundFileRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not _safe_inbound_url(newurl):
            return None
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _materialize_url_file(url: str, filename: Any, task_id: str, media_type: str,
                          policy: InboundFilePolicy) -> tuple[Optional[Path], str]:
    safe_name = _safe_inbound_filename(filename)
    if not _safe_inbound_url(url):
        return None, "URL is not an allowed public HTTP(S) address"
    if media_type and not _inbound_media_type_allowed(media_type, policy.media_types):
        return None, f"media type {media_type} is not allowed"
    max_bytes = policy.max_bytes
    try:
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), _PinnedHTTPHandler(), _PinnedHTTPSHandler(),
            _SafeInboundFileRedirectHandler())
        request = urllib.request.Request(url, headers={"User-Agent": "Hermes-A2A/1.0"})
        with opener.open(request, timeout=15) as response:
            response_media_type = _normalise_media_type(response.headers.get("Content-Type", ""))
            effective_media_type = response_media_type or media_type
            if not _inbound_media_type_allowed(effective_media_type, policy.media_types):
                return None, f"download media type {effective_media_type or 'unknown'} is not allowed"
            try:
                declared_size = int(response.headers.get("Content-Length", ""))
            except (TypeError, ValueError):
                declared_size = 0
            if declared_size > max_bytes:
                return None, f"download exceeds the {max_bytes}-byte inbound file limit"
            payload = response.read(max_bytes + 1)
        if len(payload) > max_bytes:
            return None, f"download exceeds the {max_bytes}-byte inbound file limit"
    except Exception as exc:
        logger.debug("A2A: inbound file download failed for %r (%s)", safe_name, type(exc).__name__)
        return None, f"download failed ({type(exc).__name__})"
    return _save_inbound_file(payload, safe_name, task_id, policy.files_dir)


def extract_text(message_or_params: dict, *, task_id: str = "",
                 files_dir: Optional["os.PathLike[str]"] = None,
                 file_policy: Optional[InboundFilePolicy] = None,
                 max_chars: Optional[int] = None) -> str:
    """Pull concatenated text from an A2A Message / Task-result / params payload.

    v1.0 Parts carry a ``text`` member directly; v0.3 used ``kind: "text"``
    and some pre-0.3 peers used ``type``. All three shapes put the payload in
    ``part["text"]``, so presence of a string ``text`` member is the test.

    File and data Parts are rendered into the text stream so the agent sees
    them: raw file Parts are materialized under a task-scoped inbox and their
    absolute paths are included; safe public URL file Parts are downloaded and
    retain their original URL and filename;
    data Parts include their JSON-serialised content.

    ``max_chars`` bounds the prose (text and data Parts). File locator lines
    are never charged against it: a caller that truncates a listing must not
    drop the path of a file it just materialized, which is what happened when
    a long TextPart preceded a FilePart (PR #19 review P2).
    """
    policy = file_policy or capture_inbound_file_policy()
    if files_dir is not None:
        policy = InboundFilePolicy(
            files_dir=Path(files_dir).expanduser().resolve(),
            max_bytes=policy.max_bytes,
            media_types=policy.media_types,
            ttl_seconds=policy.ttl_seconds,
        )
    msg = message_or_params.get("message", message_or_params)
    parts = msg.get("parts", []) if isinstance(msg, dict) else []
    # (is_locator, text): locators are file lines the caller must always see,
    # prose is charged against ``max_chars``.
    entries: list[tuple[bool, str]] = []
    for part in parts:
        if not isinstance(part, dict):
            continue
        # v1.0 text part (member-presence discrimination)
        txt = part.get("text")
        if isinstance(txt, str):
            entries.append((False, txt))
            continue
        # v0.3 compatibility: kind == "text"
        if part.get("kind") == "text" and isinstance(part.get("text"), str):
            entries.append((False, part["text"]))
            continue
        # v1.0 file part with URL
        url = part.get("url")
        if isinstance(url, str) and url:
            url_name = _inbound_url_filename(url)
            fname = _safe_inbound_filename(part.get("filename") or part.get("name") or url_name)
            mtype = _inbound_media_type(part.get("mediaType") or part.get("mimeType"), fname)
            label = f"[file: {fname}]" if fname else "[file]"
            path, error = _materialize_url_file(url, fname, task_id, mtype, policy)
            detail = f"{label} {url}" + (f" ({mtype})" if mtype else "")
            if path is not None:
                detail += f" downloaded_to={path} ({path.stat().st_size} bytes)"
            else:
                detail += f" (not downloaded: {error})"
            entries.append((True, detail))
            continue
        # v0.3 file part with nested file.fileWithUri
        v03_file = part.get("file")
        if isinstance(v03_file, dict) and isinstance(v03_file.get("fileWithUri"), str):
            uri = v03_file["fileWithUri"]
            fname = _safe_inbound_filename(v03_file.get("name") or _inbound_url_filename(uri))
            mtype = _inbound_media_type(v03_file.get("mimeType"), fname)
            label = f"[file: {fname}]" if fname else "[file]"
            path, error = _materialize_url_file(uri, fname, task_id, mtype, policy)
            detail = f"{label} {uri}" + (f" ({mtype})" if mtype else "")
            if path is not None:
                detail += f" downloaded_to={path} ({path.stat().st_size} bytes)"
            else:
                detail += f" (not downloaded: {error})"
            entries.append((True, detail))
            continue
        # v1.0 file part with raw bytes (base64)
        if isinstance(part.get("raw"), str):
            fname = _safe_inbound_filename(part.get("filename"))
            mtype = _inbound_media_type(part.get("mediaType"), fname)
            label = f"[file: {fname}]" if fname else "[file]"
            path, error = _materialize_raw_file(part["raw"], fname, mtype, task_id, policy)
            if path is not None:
                entries.append((True, f"{label} {path} ({mtype + ', ' if mtype else ''}{path.stat().st_size} bytes)"))
            else:
                entries.append((True, error + (f" ({mtype})" if mtype else "")))
            continue
        # v1.0 data part — include JSON content
        if "data" in part:
            data = part["data"]
            try:
                rendered = json.dumps(data, ensure_ascii=False, default=str)
            except (TypeError, ValueError):
                rendered = str(data)
            mtype = part.get("mediaType") or "application/json"
            entries.append((False, f"[data ({mtype})]\n{rendered}"))
            continue
        # v0.3 data part: kind == "data"
        if part.get("kind") == "data" and "data" in part:
            try:
                rendered = json.dumps(part["data"], ensure_ascii=False, default=str)
            except (TypeError, ValueError):
                rendered = str(part["data"])
            entries.append((False, f"[data]\n{rendered}"))
            continue
    return _render_entries(entries, max_chars)


_MAX_LOCATOR_CHARS = 20_000  # bounds a peer that sends thousands of file Parts


def _render_entries(entries: "list[tuple[bool, str]]", max_chars: Optional[int]) -> str:
    """Join extraction entries, truncating prose but never file locators."""
    if max_chars is None:
        return "\n".join(text for _is_locator, text in entries).strip()
    budget = max(0, int(max_chars))
    rendered: list[str] = []
    locator_budget = _MAX_LOCATOR_CHARS
    omitted_locators = 0
    for is_locator, text in entries:
        if is_locator:
            if locator_budget <= 0:
                omitted_locators += 1
                continue
            locator_budget -= len(text)
            rendered.append(text)
            continue
        if budget <= 0:
            continue
        if len(text) > budget:
            rendered.append(text[:budget] + " [truncated]")
            budget = 0
        else:
            rendered.append(text)
            budget -= len(text)
    if omitted_locators:
        rendered.append(f"[{omitted_locators} further file parts omitted]")
    return "\n".join(rendered).strip()


def extract_context_id(params: dict) -> str:
    """v1.0 puts contextId inside the Message; tolerate legacy top-level."""
    msg = params.get("message") or {}
    ctx = ""
    if isinstance(msg, dict):
        ctx = str(msg.get("contextId") or "")
    return ctx or str(params.get("contextId") or "")


def build_task(
    task_id: str,
    context_id: str,
    state: str,
    agent_text: str = "",
    *,
    created_at: str = "",
    status_timestamp: Optional[Any] = None,
    parts: Optional[list[dict]] = None,
) -> dict:
    """Build an A2A v1.0 Task object for a message/send result.

    ``status_timestamp`` is the epoch seconds (or preformatted ISO string) when
    the reported state was recorded. It must be supplied whenever the caller is
    rendering a stored row; omitting it means "this transition just happened"
    and stamps the current time. A stored row with no usable timestamp passes
    ``_OMIT_TIMESTAMP``, which omits the field instead of inventing a
    transition time. Re-rendering an unchanged row with the current time is
    the #28 defect: every poll looked like fresh activity.

    ``created_at`` is accepted for call-site compatibility but not serialized —
    the A2A v1.0 ``Task`` proto (``lf.a2a.v1.Task``) has no ``createdAt`` or
    ``lastModified`` field.  Strict ProtoJSON parsers (e.g. a2a-sdk 1.1.0)
    reject unknown fields, so we must not include them.  The spec's §5.6.1
    timestamp-format example mentions them but they are not in the proto.
    """
    if status_timestamp is _OMIT_TIMESTAMP:
        stamp = None
    elif isinstance(status_timestamp, str) and status_timestamp:
        stamp = status_timestamp
    elif status_timestamp is not None:
        usable = _coerce_epoch(status_timestamp)
        stamp = iso_from_epoch(usable) if usable else None
    else:
        stamp = now_iso()
    task: dict[str, Any] = {
        "id": task_id,
        "contextId": context_id,
        "status": {"state": state},
    }
    if stamp:
        task["status"]["timestamp"] = stamp
    reply_parts = copy.deepcopy(parts) if parts is not None else ([text_part(agent_text)] if agent_text else [])
    if reply_parts:
        if state == STATE_COMPLETED:
            # Task outputs belong in artifacts, never in a status Message.
            # A2A 1.0 §3.7: "Messages SHOULD NOT be used to deliver task
            # outputs. Results SHOULD BE returned using Artifacts associated
            # with a Task." Emitting the same parts in both places made every
            # conformant client see (and deliver) the answer twice.
            task["artifacts"] = [{
                "artifactId": uuid.uuid4().hex,
                "parts": reply_parts,
            }]
        else:
            # Non-completed states have no output artifact: a working note, a
            # clarification request, or a failure reason IS communication.
            # The id is content-derived because this snapshot is re-rendered on
            # every GetTask; a fresh uuid would look like a new message to a
            # watcher and re-deliver the same progress note on every poll.
            task["status"]["message"] = text_message(
                ROLE_AGENT, agent_text, context_id, parts=reply_parts,
                message_id=_status_message_id(task_id, context_id, state, reply_parts))
    return task


def task_output_parts(task: dict) -> Optional[list[dict]]:
    """The parts carrying a task's output: first artifact, else the status message.

    A conformant peer returns results in artifacts. Older peers, and our own
    emitter before §3.7 was enforced, may have put the answer in
    ``status.message``; read both so a terminal task still renders.
    """
    if not isinstance(task, dict):
        return None
    for artifact in task.get("artifacts") or []:
        if not isinstance(artifact, dict):
            continue
        parts = artifact.get("parts")
        if parts:
            return parts
    message = (task.get("status") or {}).get("message") or {}
    parts = message.get("parts") if isinstance(message, dict) else None
    return parts or None


# --------------------------------------------------------------------------
# Streaming (v1.0 StreamResponse events)
# --------------------------------------------------------------------------

def status_update(task_id: str, context_id: str, state: str, text: str = "", *,
                  parts: Optional[list[dict]] = None,
                  timestamp: Optional[str] = None,
                  omit_timestamp: bool = False) -> dict:
    """v1.0 StreamResponse with a statusUpdate member.

    ``timestamp`` is for replaying an already-recorded transition; live events
    omit it and get the current time. ``omit_timestamp`` is for replaying a
    stored row with no usable recorded time: the field is omitted rather than
    filled with the current clock, so two replays of an unchanged row look
    identical. A status Message carries communication
    (progress, clarification, failure), never a completed task's output: §3.7
    puts results in artifacts, and a status text repeating the artifact is
    exactly the duplicate #21 describes. Text for a COMPLETED state is dropped
    here rather than left to each call site, so no emitter can reintroduce it.
    """
    status: dict[str, Any] = {"state": state}
    if not omit_timestamp:
        status["timestamp"] = timestamp or now_iso()
    if state != STATE_COMPLETED:
        reply_parts = copy.deepcopy(parts) if parts is not None else ([text_part(text)] if text else [])
        if reply_parts:
            status["message"] = text_message(
                ROLE_AGENT, text, context_id, parts=reply_parts,
                message_id=_status_message_id(task_id, context_id, state, reply_parts))
    return {"statusUpdate": {"taskId": task_id, "contextId": context_id, "status": status}}


def artifact_update(task_id: str, context_id: str, text: str = "", *,
                    parts: Optional[list[dict]] = None) -> dict:
    """v1.0 StreamResponse with an artifactUpdate member."""
    artifact_parts = copy.deepcopy(parts) if parts is not None else ([text_part(text)] if text else [])
    return {
        "artifactUpdate": {
            "taskId": task_id,
            "contextId": context_id,
            "artifact": {
                "artifactId": uuid.uuid4().hex,
                "parts": artifact_parts,
            },
        }
    }


def sse_data(payload: dict, req_id: Any = None) -> str:
    """Encode one StreamResponse as a JSON-RPC-wrapped SSE data frame.

    A2A v1.0 §9.4 requires each SSE frame to be a full JSON-RPC response:
    ``{"jsonrpc":"2.0","id":<req_id>,"result":{StreamResponse}}``.  Emitting a
    bare StreamResponse (the REST binding shape) breaks JSON-RPC clients that
    expect the envelope, including the official a2a-sdk.
    """
    if req_id is not None:
        envelope = jsonrpc_result(req_id, payload)
    else:
        envelope = payload  # legacy/fallback — no envelope
    return f"data: {json.dumps(envelope, ensure_ascii=False)}\n\n"


def sse_done() -> str:
    """SSE stream-closure marker — a comment, not a parseable data frame.

    A2A v1.0 signals terminal state by closing the stream.  Emitting
    ``data: {}`` causes JSON-RPC clients to try parsing an empty response and
    fail.  An SSE comment line (``: done``) is ignored by all SSE parsers.
    """
    return ": done\n\n"


# --------------------------------------------------------------------------
# Anti-loop ping-pong protection (per-adapter instance)
# --------------------------------------------------------------------------

class TurnTracker:
    """Counts inbound turns per context_id to stop infinite agent↔agent loops.

    A "turn" is one inbound message/send from a peer. When the count exceeds
    max_pingpong_turns(), the adapter rejects further messages for that context.
    """

    _TTL = 3600  # prune contexts idle longer than 1 hour

    def __init__(self) -> None:
        self._counts: dict[str, int] = defaultdict(int)
        self._timestamps: dict[str, float] = {}
        self._lock = threading.Lock()

    def track(self, context_id: str) -> int:
        """Increment and return the turn count; prunes stale contexts."""
        with self._lock:
            now = time.time()
            stale = [cid for cid, ts in self._timestamps.items() if now - ts > self._TTL]
            for cid in stale:
                self._counts.pop(cid, None)
                self._timestamps.pop(cid, None)
            self._counts[context_id] += 1
            self._timestamps[context_id] = now
            return self._counts[context_id]

    def reset(self, context_id: str) -> None:
        """Reset turn count for a context (e.g. after explicit cancel)."""
        with self._lock:
            self._counts.pop(context_id, None)
            self._timestamps.pop(context_id, None)


# --------------------------------------------------------------------------
# Rate limiting (sliding window per authenticated peer identity)
# --------------------------------------------------------------------------

_RATE_LIMIT_DEFAULT = 60  # requests per minute
_RATE_WINDOW = 60.0  # seconds


def _rate_limit_per_minute() -> int:
    try:
        return max(1, int(os.getenv("A2A_RATE_LIMIT", str(_RATE_LIMIT_DEFAULT))))
    except (ValueError, TypeError):
        return _RATE_LIMIT_DEFAULT


class RateLimiter:
    """Sliding-window request limiter, one bucket per authenticated identity."""

    def __init__(self) -> None:
        self._buckets: dict[str, deque[float]] = defaultdict(deque)
        self._lock = threading.Lock()

    def allow(self, identity: str) -> bool:
        with self._lock:
            limit = _rate_limit_per_minute()
            now = time.time()
            bucket = self._buckets[identity]
            while bucket and now - bucket[0] > _RATE_WINDOW:
                bucket.popleft()
            if len(bucket) >= limit:
                return False
            bucket.append(now)
            return True


# --------------------------------------------------------------------------
# Metrics collection
# --------------------------------------------------------------------------

# Module-level singleton shared by the inbound adapter and the outbound client
# tools so /metrics and a2a_list report both directions. Not persisted.
class Metrics:
    """Simple counters for A2A operations."""

    def __init__(self) -> None:
        self.inbound_total = 0
        self.outbound_total = 0
        self.streams_started = 0
        self.push_sent = 0
        self.push_failed = 0
        self.tasks_completed = 0
        self.tasks_failed = 0
        self.tasks_canceled = 0
        self.anti_loop_triggers = 0
        self.rate_limit_triggers = 0
        self._start_time = time.time()
        # Rolling latency tracking (last 100 completed inbound tasks)
        self._latencies: deque[float] = deque(maxlen=100)

    def record_latency(self, seconds: float) -> None:
        self._latencies.append(seconds)

    def avg_latency(self) -> float:
        if not self._latencies:
            return 0.0
        return sum(self._latencies) / len(self._latencies)

    def snapshot(self) -> dict[str, Any]:
        uptime = time.time() - self._start_time
        return {
            "uptime_seconds": round(uptime, 1),
            # Which build answered this request. Without these, a caller cannot
            # distinguish a freshly deployed copy from one still running old code
            # out of process memory after the files on disk were replaced.
            "plugin_version": PLUGIN_VERSION,
            "schema_version": A2A_TASK_SCHEMA_VERSION,
            "pid": os.getpid(),
            "inbound_total": self.inbound_total,
            "outbound_total": self.outbound_total,
            "streams_started": self.streams_started,
            "push_sent": self.push_sent,
            "push_failed": self.push_failed,
            "tasks_completed": self.tasks_completed,
            "tasks_failed": self.tasks_failed,
            "tasks_canceled": self.tasks_canceled,
            "anti_loop_triggers": self.anti_loop_triggers,
            "rate_limit_triggers": self.rate_limit_triggers,
            "avg_latency_ms": round(self.avg_latency() * 1000, 1),
        }


metrics = Metrics()


# --------------------------------------------------------------------------
# Task store — pending AND completed tasks (queryable via tasks/get, tasks/list)
# --------------------------------------------------------------------------

class TaskStore:
    """In-memory store of A2A tasks, kept after completion for tasks/get.

    Records carry the routed agent slug and tenant. All read/write helpers accept
    optional scope values and return not-found when the task exists but is not
    visible in that scope, satisfying the spec's authorization scoping rule.

    Durability: when ``db_path`` resolves (default ``$A2A_TASKS_DB`` or
    ``~/.hermes/a2a_tasks.db``), every write is mirrored to SQLite (WAL mode)
    so completed tasks survive gateway restarts. On startup, persisted
    terminal records are reloaded into the queryable store; non-terminal
    records are marked failed ("[gateway restarted]") — we support surviving
    caller disconnects and post-completion restarts, not mid-tool crashes.
    """

    _MAX_TERMINAL = 500

    def __init__(self, db_path: Optional[str] = None) -> None:
        self._tasks: "OrderedDict[str, dict[str, Any]]" = OrderedDict()
        self._watchers: dict[str, list[Future]] = {}
        self._lock = threading.Lock()
        self._db_path = self._resolve_db_path(db_path)
        self._recover_from_db()

    @staticmethod
    def _resolve_db_path(db_path: Optional[str]) -> str:
        if db_path:
            return db_path
        env = os.getenv("A2A_TASKS_DB", "").strip()
        if env:
            return env
        try:
            from hermes_constants import get_hermes_home
            base = get_hermes_home()
        except Exception:
            base = os.path.expanduser("~/.hermes")
        return os.path.join(base, "a2a_tasks.db")

    # ── SQLite durability ─────────────────────────────────────────────────

    def _open_db(self) -> "sqlite3.Connection":
        con = sqlite3.connect(self._db_path, timeout=10)
        con.execute("PRAGMA journal_mode=WAL")
        return con

    @staticmethod
    def _ensure_db(con: "sqlite3.Connection") -> None:
        if int(con.execute("PRAGMA user_version").fetchone()[0]) == A2A_TASK_SCHEMA_VERSION:
            # Schema is current: constructing a store (and every read path through one) must not
            # take the database-wide write lock. A listing that opened the profile DB used to
            # stall behind a publish for the full 10s busy timeout and come up empty (round 4).
            return
        con.execute("BEGIN IMMEDIATE")
        try:
            version = int(con.execute("PRAGMA user_version").fetchone()[0])
            if version > A2A_TASK_SCHEMA_VERSION:
                raise RuntimeError(
                    f"A2A task database schema {version} is newer than supported "
                    f"version {A2A_TASK_SCHEMA_VERSION}"
                )
            con.execute(
                """CREATE TABLE IF NOT EXISTS a2a_tasks (
                task_id TEXT PRIMARY KEY,
                context_id TEXT NOT NULL,
                peer TEXT NOT NULL,
                agent_slug TEXT NOT NULL DEFAULT '',
                tenant TEXT NOT NULL DEFAULT '',
                state TEXT NOT NULL,
                reply TEXT NOT NULL DEFAULT '',
                reply_parts TEXT NOT NULL DEFAULT '[]',
                created_at REAL NOT NULL,
                created_iso TEXT NOT NULL,
                completed_at REAL,
                status_updated_at REAL NOT NULL DEFAULT 0,
                direction TEXT NOT NULL DEFAULT 'inbound',
                ownership TEXT NOT NULL DEFAULT 'local',
                remote_state TEXT NOT NULL DEFAULT '',
                owner_session_id TEXT NOT NULL DEFAULT '',
                released_by_session_id TEXT NOT NULL DEFAULT '',
                owned_at REAL NOT NULL DEFAULT 0,
                released_at REAL NOT NULL DEFAULT 0,
                unowned_since REAL NOT NULL DEFAULT 0,
                cancel_requested_at REAL NOT NULL DEFAULT 0,
                reconciled_at REAL NOT NULL DEFAULT 0,
                deferred_at REAL NOT NULL DEFAULT 0,
                output_settings TEXT NOT NULL DEFAULT '{}'
            )""")
            columns = {row[1] for row in con.execute("PRAGMA table_info(a2a_tasks)")}
            for name, definition in (
                ("reply_parts", "TEXT NOT NULL DEFAULT '[]'"),
                ("direction", "TEXT NOT NULL DEFAULT 'inbound'"),
                ("ownership", "TEXT NOT NULL DEFAULT 'local'"),
                ("remote_state", "TEXT NOT NULL DEFAULT ''"),
                # Session ownership (schema v6): a task is unowned or owned by exactly one
                # session. Await acquires; session end releases; adoption is final.
                ("owner_session_id", "TEXT NOT NULL DEFAULT ''"),
                ("released_by_session_id", "TEXT NOT NULL DEFAULT ''"),
                ("owned_at", "REAL NOT NULL DEFAULT 0"),
                ("released_at", "REAL NOT NULL DEFAULT 0"),
                ("unowned_since", "REAL NOT NULL DEFAULT 0"),
                ("cancel_requested_at", "REAL NOT NULL DEFAULT 0"),
                # Reconciliation sweep (schema v7, issue #12): last time this outbound row was
                # checked against its peer. Independent of ownership so an unowned row gets
                # exactly one GetTask per interval instead of one per poller pass.
                ("reconciled_at", "REAL NOT NULL DEFAULT 0"),
                # Deferral (schema v11, issue #25): the agent reported a non-terminal
                # progress note and will send the result on a later turn. Non-zero means the
                # row is waiting for that report, not for a caller reply, so the 300s orphan
                # watchdog must not fail it.
                ("deferred_at", "REAL NOT NULL DEFAULT 0"),
                # Output negotiation at admission (schema v11, issue #25 review P2): the
                # durable deferred-completion path must render JSON/FileParts with the
                # modes the caller actually accepted, even after _pending_output_settings
                # is popped with the waiter. JSON: {"output_modes": [...],
                # "accepted_output_modes": [...] | null}.
                ("output_settings", "TEXT NOT NULL DEFAULT '{}'"),
                # Status transition time (schema v12, issue #28): the time the
                # reported state was recorded. Rendered as Task.status.timestamp
                # instead of the read time, so polling an unchanged row cannot
                # look like fresh activity.
                ("status_updated_at", "REAL NOT NULL DEFAULT 0"),
            ):
                if name not in columns:
                    con.execute(f"ALTER TABLE a2a_tasks ADD COLUMN {name} {definition}")
            # Background watches (a2a_async_plugin/watches.py, schema v4+) and their publication
            # outbox (v5). Additive tables only: an older database gains them in place, and an
            # older plugin reading a newer database still sees every column it knows.
            con.execute(
                """CREATE TABLE IF NOT EXISTS a2a_watches (
                watch_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL DEFAULT '',
                target_json TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'active',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                expires_at REAL NOT NULL,
                last_error TEXT NOT NULL DEFAULT '',
                lease_owner TEXT NOT NULL DEFAULT '',
                lease_until REAL NOT NULL DEFAULT 0
            )"""
            )
            con.execute(
                """CREATE TABLE IF NOT EXISTS a2a_watch_items (
                watch_id TEXT NOT NULL,
                peer TEXT NOT NULL,
                task_id TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT '',
                short_state TEXT NOT NULL DEFAULT '',
                published_state TEXT NOT NULL DEFAULT '',
                context_id TEXT NOT NULL DEFAULT '',
                errors INTEGER NOT NULL DEFAULT 0,
                next_poll_at REAL NOT NULL DEFAULT 0,
                completed_at REAL,
                updated_at REAL NOT NULL,
                PRIMARY KEY (watch_id, peer, task_id)
            )"""
            )
            # The outbox makes delivery durable: an event is written here before the publish
            # attempt and cleared only after the host accepted it, so a refused publish is retried
            # on the next pass and after a restart instead of vanishing with the closed watch.
            con.execute(
                """CREATE TABLE IF NOT EXISTS a2a_watch_publications (
                event_id TEXT PRIMARY KEY,
                watch_id TEXT NOT NULL,
                content TEXT NOT NULL,
                metadata_json TEXT NOT NULL DEFAULT '{}',
                created_at REAL NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_at REAL NOT NULL DEFAULT 0,
                published_at REAL
            )"""
            )
            con.execute(
                """CREATE INDEX IF NOT EXISTS idx_a2a_watch_publications_due
                       ON a2a_watch_publications (published_at, next_attempt_at)"""
            )
            # Queued peer messages (schema v6): while a task is unowned every message it produces
            # is recorded here and delivered to whoever adopts it. delivered_at IS NULL = queued.
            # suppressed_at (schema v9) marks a Message whose body is delivered by an equivalent
            # artifact: it is retired from delivery WITHOUT claiming the host accepted it, so a
            # refused artifact stays queued (#21, review round 3 P1).
            con.execute(
                """CREATE TABLE IF NOT EXISTS a2a_task_messages (
                task_id TEXT NOT NULL,
                message_id TEXT NOT NULL,
                kind TEXT NOT NULL DEFAULT 'progress',
                text TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                delivered_to_session TEXT NOT NULL DEFAULT '',
                delivered_at REAL,
                suppressed_at REAL,
                suppressed_for_session TEXT NOT NULL DEFAULT '',
                PRIMARY KEY (task_id, message_id)
            )"""
            )
            message_columns = {
                row[1] for row in con.execute("PRAGMA table_info(a2a_task_messages)")
            }
            if "suppressed_at" not in message_columns:
                con.execute("ALTER TABLE a2a_task_messages ADD COLUMN suppressed_at REAL")
            if "suppressed_for_session" not in message_columns:
                con.execute(
                    "ALTER TABLE a2a_task_messages"
                    " ADD COLUMN suppressed_for_session TEXT NOT NULL DEFAULT ''")
            con.execute(
                """CREATE INDEX IF NOT EXISTS idx_a2a_task_messages_pending
                       ON a2a_task_messages (task_id, delivered_at)"""
            )
            # Schema v12 (issue #28): Task.status.timestamp must be the time the
            # state was recorded. Existing rows have no recorded transition, so
            # backfill from the durable columns: terminal rows use completed_at,
            # everything else created_at. A row that already has a value keeps it.
            if version < 12:
                con.execute(
                    "UPDATE a2a_tasks SET status_updated_at = "
                    "CASE WHEN completed_at IS NOT NULL THEN completed_at ELSE created_at END "
                    "WHERE status_updated_at = 0")
            if version < A2A_TASK_SCHEMA_VERSION:
                con.execute(f"PRAGMA user_version = {A2A_TASK_SCHEMA_VERSION}")
            elif version > A2A_TASK_SCHEMA_VERSION:
                raise RuntimeError(
                    f"A2A task database schema {version} is newer than supported "
                    f"version {A2A_TASK_SCHEMA_VERSION}"
                )
            con.commit()
        except Exception:
            con.rollback()
            raise

    def _recover_from_db(self) -> None:
        """Load persisted terminal tasks; fail non-terminal inbound ones (restart).

        Per Phase 2 / Task 3 acceptance: a database at a newer
        ``A2A_TASK_SCHEMA_VERSION`` (or one whose schema drifted
        mid-row) must fail loudly — not silently come up empty. The
        previous blanket ``except Exception`` swallowed both
        ``RuntimeError`` from ``_ensure_db`` and ``OperationalError``
        from a mismatched ``SELECT``. We let those propagate while
        keeping transient I/O errors (locked DB, permission error)
        silent so a wedged file does not block first boot.

        Phase 4 / Task 10 (NOTES #24): ``sqlite3.OperationalError``
        raised by the recovery SELECT is re-raised alongside
        ``RuntimeError`` so a schema-drift SELECT failure (column
        rename / drop) is loud. Connection-level ``OperationalError``
        (``database is locked``, ``unable to open``) is still caught
        by the blanket branch — those are transient I/O and the
        store must come up empty rather than block first boot.
        """
        if not self._db_path:
            return
        try:
            parent = os.path.dirname(self._db_path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            if not os.path.exists(self._db_path):
                return  # first boot — nothing to recover
            con = self._open_db()
            try:
                self._ensure_db(con)
                # The SELECT is the loud-failure boundary: a schema
                # drift surfaces here as ``no such column: state``.
                # Other OperationalErrors (locked DB, etc.) are
                # raised at the connection level above and caught
                # by the blanket branch.
                rows = con.execute(
                    "SELECT task_id, context_id, peer, agent_slug, tenant, state,"
                    " reply, created_at, created_iso, completed_at, direction,"
                    " ownership, remote_state, reply_parts, deferred_at, output_settings,"
                    " status_updated_at"
                    " FROM a2a_tasks"
                ).fetchall()
            finally:
                con.close()
        except (RuntimeError, sqlite3.OperationalError):
            # ``_ensure_db`` raises ``RuntimeError`` for a too-new
            # schema; the SELECT raises ``OperationalError`` for a
            # column-rename that broke the recovery query. Both are
            # silent-data-loss bugs; let the operator see them.
            # See contract §7 P3 + P4.
            #
            # Note: connection-level OperationalErrors (database
            # locked, unable to open database file) are not raised
            # here — they're raised by ``_open_db`` and caught by
            # the blanket branch below as transient I/O.
            err = sys.exc_info()[1]
            msg = str(err) if err else ""
            # Re-raise ONLY if the error message looks like a schema
            # issue (column / table / no such). Connection-level
            # errors (database is locked, unable to open, etc.)
            # carry different messages and stay transient.
            if (
                "no such column" in msg.lower()
                or "no such table" in msg.lower()
                or "schema" in msg.lower()
            ):
                raise
            logger.debug("A2A: task-store recovery failed", exc_info=True)
            return
        except Exception:
            # Transient I/O (locked DB, permission); we choose to come up
            # empty rather than block startup. The SQLite file is unchanged.
            logger.debug("A2A: task-store recovery failed", exc_info=True)
            return

        recovered = 0
        restarted = 0
        for row in rows:
            try:
                rec = {
                    "task_id": row[0], "context_id": row[1], "peer": row[2],
                    "agent_slug": row[3], "tenant": row[4], "state": row[5],
                    "reply": row[6], "created_at": row[7], "created_iso": row[8],
                    "push_url": "", "push_config_id": "",
                    "direction": row[10], "ownership": row[11], "remote_state": row[12],
                    "deferred_at": _coerce_epoch(row[14]),
                }
                try:
                    reply_parts = json.loads(row[13] or "[]")
                except (TypeError, ValueError):
                    reply_parts = []
                rec["reply_parts"] = reply_parts if isinstance(reply_parts, list) else []
                try:
                    output_settings = json.loads(row[15] or "{}")
                except (TypeError, ValueError):
                    output_settings = {}
                rec["output_settings"] = output_settings if isinstance(output_settings, dict) else {}
                try:
                    rec["status_updated_at"] = _coerce_epoch(row[16])
                except IndexError:
                    rec["status_updated_at"] = 0.0
            except (IndexError, TypeError, ValueError) as exc:
                # One malformed row must not discard the rest of the
                # recovered set — bounded error, log and continue.
                logger.debug("A2A: skipped malformed task row (%s)", exc)
                continue
            if row[9] is not None:
                rec["completed_at"] = row[9]
            if not rec.get("status_updated_at"):
                # Pre-v12 rows and any row whose transition time was never
                # recorded: fall back to the durable lifecycle columns rather
                # than letting the read render the current time. A legacy or
                # hand-edited REAL column can hold text, so every candidate is
                # coerced under the same bound; one bad value degrades to the
                # next column instead of aborting the whole recovery pass.
                rec["status_updated_at"] = (
                    _coerce_epoch(rec.get("completed_at"))
                    or _coerce_epoch(rec.get("created_at"))
                    or 0.0)
            if rec["state"] not in TERMINAL_STATES and rec["direction"] == "inbound":
                # Gateway died mid-task; nobody is coming to finish it.
                # Conversion is IN-MEMORY ONLY (contract §C5 / NOTES #15):
                # the on-disk row keeps its persisted state/reply. Issue #2
                # was retracted (NOT_PLANNED) — this is the contracted
                # behavior; see the issue's retraction comment.
                rec["state"] = STATE_FAILED
                rec["reply"] = "[gateway restarted before task completed]"
                rec["completed_at"] = time.time()
                rec["status_updated_at"] = rec["completed_at"]
                rec["deferred_at"] = 0.0
                restarted += 1
            with self._lock:
                if rec["task_id"] not in self._tasks:
                    self._tasks[rec["task_id"]] = rec
                    recovered += 1
        # Enforce the terminal cap against the reloaded set.
        with self._lock:
            self._trim_locked()
        if recovered or restarted:
            logger.info("A2A: recovered %d task(s) from %s (%d failed by restart)",
                        recovered, self._db_path, restarted)

    def _persist(self, rec: dict) -> None:
        """Best-effort mirror of one record to SQLite. Never raises."""
        if not self._db_path:
            return
        try:
            con = self._open_db()
            try:
                self._ensure_db(con)
                con.execute(
                    "INSERT INTO a2a_tasks (task_id, context_id, peer, agent_slug,"
                    " tenant, state, reply, reply_parts, created_at, created_iso, completed_at,"
                    " status_updated_at, direction, ownership, remote_state, deferred_at,"
                    " output_settings)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                    " ON CONFLICT(task_id) DO UPDATE SET state=excluded.state,"
                    " reply=excluded.reply, reply_parts=excluded.reply_parts,"
                    " completed_at=excluded.completed_at,"
                    " status_updated_at=excluded.status_updated_at,"
                    " direction=excluded.direction, ownership=excluded.ownership,"
                    " remote_state=excluded.remote_state, deferred_at=excluded.deferred_at,"
                    " output_settings=excluded.output_settings",
                    (
                        rec["task_id"], rec["context_id"], rec.get("peer", ""),
                        rec.get("agent_slug", ""), rec.get("tenant", ""),
                        rec["state"], rec.get("reply", ""),
                        json.dumps(rec.get("reply_parts", []), ensure_ascii=False, separators=(",", ":")),
                        rec.get("created_at", 0.0), rec.get("created_iso", ""),
                        rec.get("completed_at"), rec.get("status_updated_at", 0.0),
                        rec.get("direction", "inbound"),
                        rec.get("ownership", "local"), rec.get("remote_state", ""),
                        rec.get("deferred_at", 0.0),
                        json.dumps(rec.get("output_settings") or {}, ensure_ascii=False,
                                   separators=(",", ":")),
                    ),
                )
                con.commit()
            finally:
                con.close()
        except Exception:
            logger.debug("A2A: task persist failed", exc_info=True)

    def _delete_persisted(self, task_id: str) -> None:
        if not self._db_path:
            return
        try:
            con = self._open_db()
            try:
                con.execute("DELETE FROM a2a_tasks WHERE task_id = ?", (task_id,))
                con.commit()
            finally:
                con.close()
        except Exception:
            logger.debug("A2A: task delete failed", exc_info=True)


    @staticmethod
    def _in_scope(rec: dict, agent_slug: str = "", tenant: str = "") -> bool:
        if agent_slug and rec.get("agent_slug", "") != agent_slug:
            return False
        if tenant and rec.get("tenant", "") != tenant:
            return False
        return True

    def create(self, task_id: str, context_id: str, peer: str,
               agent_slug: str = "", tenant: str = "", direction: str = "inbound",
               ownership: str = "local", remote_state: str = "") -> dict:
        created = time.time()
        rec = {
            "task_id": task_id,
            "context_id": context_id,
            "peer": peer,
            "agent_slug": agent_slug or "",
            "tenant": tenant or "",
            "state": STATE_SUBMITTED,
            "reply": "",
            "reply_parts": [],
            "created_at": created,
            "created_iso": now_iso(),
            "status_updated_at": created,
            "push_url": "",
            "push_config_id": "",
            "direction": direction or "inbound",
            "ownership": ownership or "local",
            "remote_state": remote_state or "",
            "deferred_at": 0.0,
            "output_settings": {},
        }
        with self._lock:
            self._tasks[task_id] = rec
        self._persist(rec)
        return dict(rec)

    def set_state(self, task_id: str, state: str) -> None:
        snapshot = None
        with self._lock:
            rec = self._tasks.get(task_id)
            if rec and rec["state"] not in TERMINAL_STATES:
                if rec["state"] != state:
                    rec["state"] = state
                    rec["status_updated_at"] = time.time()
                if rec.get("direction") == "outbound":
                    rec["remote_state"] = state
                snapshot = dict(rec)
        if snapshot:
            self._persist(snapshot)

    def set_push_config(self, task_id: str, url: str,
                        agent_slug: str = "", tenant: str = "") -> Optional[dict]:
        """Attach a push notification config; returns the stored config or None."""
        with self._lock:
            rec = self._tasks.get(task_id)
            if not rec or not self._in_scope(rec, agent_slug, tenant):
                return None
            rec["push_url"] = url
            rec["push_config_id"] = "cfg-" + uuid.uuid4().hex[:12]
            return self._push_config_view(rec)

    @staticmethod
    def _push_config_view(rec: dict) -> dict:
        """Build the JSON-RPC result for a push notification config."""
        return {
            "configId": rec.get("push_config_id") or "",
            "taskId": rec["task_id"],
            "createdAt": rec.get("created_iso", ""),
            "pushNotificationConfig": {"url": rec.get("push_url") or ""},
        }

    def get_push_config(self, task_id: str, config_id: str = "",
                        agent_slug: str = "", tenant: str = "") -> Optional[dict]:
        with self._lock:
            rec = self._tasks.get(task_id)
            if not rec or not self._in_scope(rec, agent_slug, tenant) or not rec.get("push_url"):
                return None
            if config_id and rec.get("push_config_id") != config_id:
                return None
            return self._push_config_view(rec)

    def list_push_configs(self, task_id: str, agent_slug: str = "", tenant: str = "") -> list[dict]:
        with self._lock:
            rec = self._tasks.get(task_id)
            if not rec or not self._in_scope(rec, agent_slug, tenant) or not rec.get("push_url"):
                return []
            return [self._push_config_view(rec)]

    def delete_push_config(self, task_id: str, config_id: str = "",
                           agent_slug: str = "", tenant: str = "") -> bool:
        with self._lock:
            rec = self._tasks.get(task_id)
            if not rec or not self._in_scope(rec, agent_slug, tenant) or not rec.get("push_url"):
                return False
            if config_id and rec.get("push_config_id") != config_id:
                return False
            rec["push_url"] = ""
            rec["push_config_id"] = ""
            return True

    def pop_push_url(self, task_id: str) -> str:
        with self._lock:
            rec = self._tasks.get(task_id)
            if not rec:
                return ""
            url, rec["push_url"] = rec["push_url"], ""
            return url

    def get(self, task_id: str, agent_slug: str = "", tenant: str = "") -> Optional[dict]:
        with self._lock:
            rec = self._tasks.get(task_id)
            if not rec or not self._in_scope(rec, agent_slug, tenant):
                return None
            return dict(rec)

    def context_peer(self, context_id: str) -> str:
        """Inbound peer that already owns ``context_id``, or ``""`` when unused.

        An A2A context identifies ONE peer's conversation with us, and Hermes keys
        the agent session, the on-disk transcript, and the anti-loop counter by it.
        ``gateway.session.build_session_key`` drops the participant for a DM that
        carries a chat_id, so two peers sharing a ``contextId`` would share all
        three stores. Contexts are caller-generated opaque ids, so a collision is
        either a caller bug or deliberate; either way it must not merge two peers.

        The caller binds the context by being the first inbound peer to use it.
        Reads memory first (fast path, and the only store when no DB is configured)
        then the durable rows, so a trimmed in-memory store cannot forget a binding
        that older terminal rows still establish.
        """
        with self._lock:
            for rec in self._tasks.values():
                if (rec.get("context_id") == context_id
                        and rec.get("direction", "inbound") == "inbound"
                        and rec.get("peer")):
                    return str(rec["peer"])
            db_path = getattr(self, "_db_path", "")
        if not db_path:
            return ""
        try:
            con = self._open_db()
            try:
                row = con.execute(
                    "SELECT peer FROM a2a_tasks WHERE context_id = ? "
                    "AND direction = 'inbound' AND peer != '' "
                    "ORDER BY created_at ASC LIMIT 1",
                    (context_id,),
                ).fetchone()
            finally:
                con.close()
            return str(row[0]) if row else ""
        except Exception:
            # Fail OPEN: refusing a legitimate first contact would take the whole
            # A2A surface down over a transient read error. A real collision still
            # hits the in-memory arm above.
            logger.debug("A2A: context_peer lookup failed for %s", context_id, exc_info=True)
            return ""

    def complete(self, task_id: str, state: str, reply: str = "",
                 reply_parts: Optional[list[dict]] = None) -> Optional[dict]:
        """Transition a task to a terminal state. Idempotent."""
        watchers: list[Future] = []
        out = None
        with self._lock:
            rec = self._tasks.get(task_id)
            if not rec or rec["state"] in TERMINAL_STATES:
                return None
            rec["state"] = state
            rec["reply"] = reply
            rec["reply_parts"] = copy.deepcopy(reply_parts) if reply_parts is not None else []
            rec["completed_at"] = time.time()
            rec["status_updated_at"] = rec["completed_at"]
            # Any terminal transition ends the deferral window. INPUT_REQUIRED is
            # non-terminal but still ends the "agent is working" state.
            rec["deferred_at"] = 0.0
            if rec.get("direction") == "outbound":
                rec["remote_state"] = state
            watchers = self._watchers.pop(task_id, [])
            self._trim_locked()
            out = dict(rec)
        self._persist(out)
        for fut in watchers:
            if not fut.done():
                fut.set_result((state, reply))
        return out

    def defer(self, task_id: str, state: str, reply: str = "",
              reply_parts: Optional[list[dict]] = None,
              output_settings: Optional[dict] = None) -> Optional[dict]:
        """Record a non-terminal progress observation and keep the task open.

        The agent reported that the work continues past this turn. The row stays
        non-terminal, the text is exposed as a status Message (``build_task``
        puts non-completed output there), and ``deferred_at`` marks it as waiting
        for the agent's own later report rather than for a caller reply. The
        orphan watchdog must not treat that as an orphan.

        ``output_settings`` carries the caller's negotiated output modes onto the
        row so the durable completion path can still emit DataPart/FilePart after
        the in-memory waiter (and its settings) is gone.
        """
        with self._lock:
            rec = self._tasks.get(task_id)
            if not rec or rec["state"] in TERMINAL_STATES:
                return None
            if state in TERMINAL_STATES:
                return None
            now = time.time()
            rec["state"] = state or STATE_WORKING
            rec["reply"] = reply
            rec["reply_parts"] = copy.deepcopy(reply_parts) if reply_parts is not None else []
            rec["deferred_at"] = now
            rec["status_updated_at"] = now
            if output_settings is not None:
                rec["output_settings"] = copy.deepcopy(output_settings)
            out = dict(rec)
        self._persist(out)
        return out

    def oldest_deferred(self, context_id: str, agent_slug: str = "",
                        tenant: str = "") -> Optional[dict]:
        """The oldest non-terminal deferred inbound task in this context.

        Used when a later turn's report arrives after the in-memory waiter is
        gone (a blocking caller disconnected, or the finalizer thread ended). The
        row, not the queue, is the durable record of the deferral.
        """
        with self._lock:
            for rec in self._tasks.values():
                if (rec.get("context_id") != context_id
                        or rec.get("direction", "inbound") != "inbound"
                        or rec.get("state") in TERMINAL_STATES
                        or not rec.get("deferred_at")
                        or not self._in_scope(rec, agent_slug, tenant)):
                    continue
                return dict(rec)
        return None

    def watch(self, task_id: str, agent_slug: str = "", tenant: str = "") -> Optional[Future]:
        with self._lock:
            rec = self._tasks.get(task_id)
            if not rec or not self._in_scope(rec, agent_slug, tenant):
                return None
            fut: Future = Future()
            if rec["state"] in TERMINAL_STATES:
                fut.set_result((rec["state"], rec.get("reply", "")))
            else:
                self._watchers.setdefault(task_id, []).append(fut)
            return fut

    def list(
        self,
        context_id: str = "",
        state: str = "",
        page_size: int = 50,
        offset: int = 0,
        agent_slug: str = "",
        tenant: str = "",
        with_total: bool = False,
    ):
        """Filtered task page (newest first).

        Historical API returns ``(records, next_offset)``. v1.0 ListTasks needs
        ``totalSize``, so callers can opt into ``(records, next_offset, total)``.
        """
        page_size = max(1, min(int(page_size or 50), 100))
        with self._lock:
            recs = [dict(r) for r in reversed(self._tasks.values())]
        if agent_slug or tenant:
            recs = [r for r in recs if self._in_scope(r, agent_slug, tenant)]
        if context_id:
            recs = [r for r in recs if r["context_id"] == context_id]
        if state:
            recs = [r for r in recs if r["state"] == state]
        total = len(recs)
        page = recs[offset:offset + page_size]
        next_offset = offset + page_size if offset + page_size < total else 0
        if with_total:
            return page, next_offset, total
        return page, next_offset

    def fail_orphans(self, timeout_seconds: int = 300,
                     protected: Optional["set[str]"] = None,
                     *, deferred_timeout_seconds: float = 28800.0) -> list[str]:
        """Fail non-terminal LOCAL-INBOUND tasks that nobody is coming to finish.

        Only inbound/local rows are eligible: on the callee side a pending
        task with no waiter and no progress is genuinely orphaned — nobody
        is coming to finish it. Outbound/remote rows are EXEMPT (review
        finding 3, issue #4 follow-through): a recovered outbound row is the
        caller's window on a REMOTE task that may still be running peer-side
        with a slow or long-running job; terminalizing it locally asserts a
        failure that did not happen and breaks reconciliation — the same
        poisoning class as issue #4. Callers poll outbound rows with
        a2a_get_task/a2a_await; the peer's actual state, not a local timer,
        settles them.

        ``protected`` is a set of task ids with a live waiter (blocking HTTP
        thread or async background finalizer). Those are exempt: the caller
        is still connected and waiting — an orphaned task by definition has
        nobody waiting. Async-accepted long tasks are additionally bounded by
        their own A2A_ASYNC_TIMEOUT deadline in the finalizer thread.

        Two states are waiting on somebody who is not the watchdog:

        - ``INPUT_REQUIRED`` is waiting on the CALLER. The caller may answer
          minutes or hours later; failing it after 300 seconds changes a
          truthful "needs input" into a false "failed" (issue #25). It stays
          until the caller answers or cancels it.
        - A deferred task (``deferred_at`` set) is waiting on the AGENT's own
          later report. It gets ``deferred_timeout_seconds`` (the async task
          lifetime), not the 300-second orphan window (issue #25).
        """
        protected = protected or set()
        with self._lock:
            now = time.time()
            stale: list[tuple[str, str]] = []
            for tid, rec in self._tasks.items():
                if (rec["state"] in TERMINAL_STATES
                        or tid in protected
                        or rec.get("direction", "inbound") != "inbound"
                        or rec.get("ownership", "local") != "local"):
                    continue
                if rec["state"] == STATE_INPUT_REQUIRED:
                    continue
                deferred_at = float(rec.get("deferred_at") or 0.0)
                if deferred_at > 0:
                    if now - deferred_at > deferred_timeout_seconds:
                        stale.append((tid, "[deferred task expired — no result reported]"))
                    continue
                if now - rec["created_at"] > timeout_seconds:
                    stale.append((tid, "[task orphaned — no reply produced]"))
        failed = []
        for tid, reason in stale:
            if self.complete(tid, STATE_FAILED, reason):
                failed.append(tid)
        return failed

    def _trim_locked(self) -> None:
        terminal = [tid for tid, rec in self._tasks.items() if rec["state"] in TERMINAL_STATES]
        excess = len(terminal) - self._MAX_TERMINAL
        for tid in terminal[:max(0, excess)]:
            self._tasks.pop(tid, None)
            self._delete_persisted(tid)

    @staticmethod
    def to_task(rec: dict, history_length: Optional[int] = None, include_artifacts: bool = True) -> dict:
        """Render a stored record as an A2A v1.0 Task object."""
        task = build_task(
            rec["task_id"],
            rec["context_id"],
            rec["state"],
            rec.get("reply", ""),
            created_at=rec.get("created_iso", ""),
            status_timestamp=(stored_status_epoch(rec) or _OMIT_TIMESTAMP),
            parts=rec.get("reply_parts") or None,
        )
        if not include_artifacts:
            task.pop("artifacts", None)
        if history_length == 0:
            task.pop("history", None)
        return copy.deepcopy(task)

# --------------------------------------------------------------------------
# Conversation persistence (outside the context-compaction pipeline)
# --------------------------------------------------------------------------

def _conv_dir() -> Path:
    # Issue #3: a deployment can pin the dir explicitly; otherwise the
    # caller-supplied dir (adapter) or the context-aware Hermes home
    # resolution applies. Worker threads must not rely on the bare
    # fallback: the adapter passes its captured dir explicitly.
    override = os.getenv("A2A_CONVERSATIONS_DIR", "").strip()
    if override:
        return Path(override)
    try:
        from hermes_constants import get_hermes_home
        base = Path(get_hermes_home())
    except Exception:
        # hermes_constants unavailable: mirror get_process_hermes_home()'s
        # fallback chain (HERMES_HOME env, then platform default) instead
        # of silently pinning to ~/.hermes — a failed import would
        # otherwise ignore HERMES_HOME entirely (issue #3's fallback).
        base = Path(os.getenv("HERMES_HOME", "").strip() or "~/.hermes").expanduser()
    return base / "a2a_conversations"


def _safe_name(context_id: str) -> str:
    raw = context_id or "default"
    safe = "".join(c if c.isalnum() or c in "-_" else "_" for c in raw)
    return safe[:120] or "default"


def conversation_filename(context_id: str) -> str:
    """Stable on-disk filename stem for a context.

    The writer and every reader must use this one function. Context ids are
    generated with dots and other punctuation, so constructing a filename from
    the raw id drops legitimate conversations; it also leaves a path-traversal
    hole for a hostile stored id.
    """
    return _safe_name(context_id)


def persist_message(context_id: str, role: str, text: str, task_id: str = "", peer: str = "",
                    conv_dir: Optional["os.PathLike[str]"] = None) -> None:
    """Append one message to the context's on-disk conversation log.

    ``peer`` is recorded for REMOTE (peer-generated) turns so a2a_history
    can frame the replay as untrusted remote content (GitHub issue #5):
    inbound turns on the callee side AND peer replies on the caller side
    both pass peer=<name>. Locally-generated turns (our outbound sends on
    the caller side, our replies on the callee side) leave peer empty.
    ``conv_dir`` (issue #3): the caller's resolved conversation dir — the
    inbound adapter and the caller tools pass the profile-scoped dir,
    because HTTP worker threads / other profiles cannot resolve
    get_hermes_home() correctly themselves.
    """
    try:
        d = Path(conv_dir) if conv_dir is not None else _conv_dir()
        d.mkdir(parents=True, exist_ok=True)
        rec = {"ts": time.time(), "role": role, "text": text, "task_id": task_id}
        if peer:
            rec["peer"] = peer
        else:
            # Explicit origin marker for locally-generated turns: lets the
            # replay path distinguish them from legacy records written
            # before the peer field existed (review finding 1).
            rec["origin"] = "local"
        with (d / f"{conversation_filename(context_id)}.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:
        pass


def load_conversation(context_id: str, limit: int = 50, conv_dir: Optional["os.PathLike[str]"] = None) -> list[dict]:
    """Load the last *limit* messages for a context (empty list if none).

    ``conv_dir`` (issue #3): caller's resolved conversation dir override.
    """
    base = Path(conv_dir) if conv_dir is not None else _conv_dir()
    path = base / f"{conversation_filename(context_id)}.jsonl"
    if not path.exists():
        return []
    out: list[dict] = []
    try:
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
    except Exception:
        return []
    return out[-limit:]


def list_conversations(conv_dir: Optional["os.PathLike[str]"] = None) -> list[str]:
    """Return known context-ids that have persisted conversations.

    ``conv_dir`` (issue #3): caller's resolved conversation dir override.
    """
    d = Path(conv_dir) if conv_dir is not None else _conv_dir()
    if not d.exists():
        return []
    return sorted(p.stem for p in d.glob("*.jsonl"))
