"""
A2A inbound platform adapter — exposes Hermes as an A2A-discoverable agent.

Design (the #11025 insight, done as a plugin with zero core edits):
  - Runs a stdlib http.server in a daemon thread (no a2a-sdk, no asyncio loop
    dependency at register() time — avoids the a2a_fleet "register outside a
    loop" bug class).
  - Serves the A2A v1.0 Agent Card at GET /.well-known/agent-card.json (and legacy agent.json).
  - JSON-RPC at POST /: message/send, message/stream (SSE), tasks/get,
    tasks/list, tasks/cancel, tasks/subscribe, tasks/pushNotificationConfig/create,
    tasks/pushNotificationConfig/get, tasks/pushNotificationConfig/list,
    tasks/pushNotificationConfig/delete.
  - Push notifications: config accepted inline in message/send
    (configuration.taskPushNotificationConfig) or via the create method;
    payloads are v1.0 StreamResponse objects.
  - Metrics at GET /metrics.
  - Each inbound task is filtered + framed (security.wrap_inbound) and routed
    into the agent's LIVE gateway session via the normal MessageEvent path, so
    the agent that replies is the same one talking to its user — full memory
    and context, not a throwaway clone.
  - The agent's reply comes back through ``adapter.send()``; we override that to
    fulfil a per-task Future the HTTP handler is blocked on, turning the
    async gateway into a synchronous request/response for the A2A caller.
    One reply settles every task the turn answered: its trigger task plus any
    peer message steered into that same turn mid-run (this fleet runs
    ``busy_input_mode: steer``). ``on_processing_complete`` resolves failures and
    cancellations promptly, including for those folded arrivals.
  - One peer per context. The context id keys the agent session, the transcript,
    and the anti-loop counter, all of which drop the peer for a DM that carries a
    chat_id, so the first inbound peer to use a context binds it and a different
    peer is rejected instead of being merged into the same conversation.
  - Every exchange is persisted to disk and audit-logged.

Bind safety: with no token configured, the server binds 127.0.0.1 only.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import sqlite3
import subprocess
import threading
import time
from pathlib import Path
import urllib.parse
import urllib.request
from collections import deque
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FuturesTimeout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, cast, Dict, Optional

from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    ProcessingOutcome,
    SendResult,
)
from gateway.config import Platform

from . import protocol, security

logger = logging.getLogger(__name__)

_DEFAULT_PORT = 9900
_ORPHAN_TIMEOUT = 300  # seconds before a pending task is considered orphaned
_WATCHDOG_INTERVAL = 60  # seconds between orphaned task watchdog runs
_MAX_BODY = protocol.MAX_JSON_BODY_BYTES  # Fits a 20MiB raw attachment's base64 plus JSON overhead.
# Caps concurrent LARGE request-body buffers at 64MiB per adapter. Bodies at
# or below _BODY_SLOT_MIN_BYTES are read without a slot: a small JSON-RPC call
# must never queue behind a stalled attachment upload (PR #19 review P1).
_MAX_CONCURRENT_BODY_READS = 2
_BODY_SLOT_MIN_BYTES = 256 * 1024
# Wall-clock budget for one request body. A per-read socket timeout alone is
# not enough: a peer that drips one byte per interval resets it forever.
_BODY_READ_TIMEOUT = 30.0
_BODY_READ_CHUNK = 64 * 1024
_SSE_KEEPALIVE = 5  # seconds between SSE keepalive comments

# How long a host-extracted attachment set stays attachable to a task. The
# host extracts and then sends within one turn, so this only bounds a stash
# that was never consumed (a turn that produced files but no send).
_ATTACHMENT_STASH_TTL = 120.0


def _reply_timeout() -> Optional[float]:
    """Optional cap for blocking reply waits, in seconds.

    Unset (default) means NO artificial cap: A2A v1.0 §3.2.2 requires a
    blocking ``message/send`` to wait until the task reaches a terminal
    (or interrupted) state before returning. A capped waiter that returns
    FAILED while the agent is still healthy produces a false, uncorrectable
    terminal record (GitHub issue #1).

    ``A2A_REPLY_TIMEOUT`` opts into a cap. When the cap expires, the task
    is CANCELED (not FAILED) — the record asserts what actually happened
    (we stopped waiting and withdrew the task), and the late real reply
    resolves no waiter and is dropped instead of arriving into a
    contradicted terminal record.
    """
    raw = os.getenv("A2A_REPLY_TIMEOUT", "").strip()
    if not raw:
        return None
    try:
        return max(1.0, float(raw))
    except (ValueError, TypeError):
        # Fail LOUD, not silent: a typo'd value that silently fell back to
        # uncapped would look like 'no cap' when the operator asked for a cap.
        logger.error(
            "A2A: invalid A2A_REPLY_TIMEOUT=%r — ignoring it (blocking wait will be UNCAPPED). "
            "Expected seconds as a number, e.g. 300 or 7.5", raw)
        return None


def _dispatch_timeout() -> float:
    """Hard timeout for the profile-forward CLI subprocess (seconds).

    Unlike the blocking waiter, a subprocess MUST be bounded: expiry kills
    the child process, which genuinely cancels the work, so a FAILED
    outcome here is truthful. Default 300s; ``A2A_REPLY_TIMEOUT`` overrides.
    """
    cap = _reply_timeout()
    return cap if cap is not None else 300.0


def _failed_profile_reply(reply: str) -> bool:
    """Recognize failure text emitted by a handled Hermes CLI request."""
    normalized = " ".join((reply or "").split()).lower()
    return any(marker in normalized for marker in (
        "[agent did not reply in time]",
        "[profile did not reply in time]",
        "provider failed after retries",
        "stream ended with no finish_reason",
        "no visible answer was produced",
    ))


def _profile_scoped() -> bool:
    """True when running inside a multiplexed secondary profile's scope."""
    try:
        from agent.secret_scope import current_secret_scope, is_multiplex_active
        return bool(is_multiplex_active() and current_secret_scope() is not None)
    except Exception:
        return False


def _async_timeout() -> float:
    """Max lifetime for async-accepted inbound tasks."""
    try:
        return max(1.0, float(os.getenv("A2A_ASYNC_TIMEOUT", "28800")))
    except (ValueError, TypeError):
        return 28800.0


def _return_immediately(params: dict) -> bool:
    """True when the caller asked for a non-blocking SendMessage accept."""
    if bool((params.get("configuration") or {}).get("returnImmediately")):
        return True
    cfg = (params.get("configuration") or {}).get("taskPushNotificationConfig") or {}
    return isinstance(cfg, dict) and bool(cfg.get("url") or (cfg.get("pushNotificationConfig") or {}).get("url"))


def _default_agent_name(config_name: object = "") -> str:
    """Resolve the advertised identity from scoped env, then config."""
    name = ""
    if _profile_scoped():
        try:
            from agent.secret_scope import get_secret
            name = (get_secret("A2A_AGENT_NAME") or "").strip()
        except Exception as exc:
            logger.warning("A2A: unable to resolve scoped agent name: %s", exc)
            name = ""
    else:
        name = os.getenv("A2A_AGENT_NAME", "").strip()
    if not name:
        name = str(config_name or "").strip()
    if name:
        return name
    try:
        import socket
        return f"hermes-{socket.gethostname()}"
    except Exception:
        return "hermes-agent"


def _clean_slug(value: str) -> str:
    """Return a URL-safe-ish single-segment slug for a served agent."""
    slug = str(value or "").strip().strip("/")
    return "" if slug in ("", "default", "root") else slug.split("/")[0]


def _join_url(base: str, prefix: str) -> str:
    base = (base or "").strip() or "/"
    if not base.endswith("/"):
        base += "/"
    prefix = (prefix or "").strip("/")
    if not prefix:
        return base
    return urllib.parse.urljoin(base, prefix + "/")


def _active_profile_name() -> str:
    try:
        from hermes_cli.profiles import get_active_profile_name
        return get_active_profile_name() or "default"
    except Exception:
        return os.getenv("HERMES_PROFILE", "default") or "default"


def _profile_scoped_conversations_dir() -> Path:
    """Resolve the A2A conversation dir, in a profile-aware context.

    GitHub issue #3: the task DB resolves at adapter init (profile-scoped
    on multiplexed gateways) while a plain ``get_hermes_home()`` call from
    the plugin's HTTP worker threads saw the DEFAULT hermes home (those
    threads carry no profile ContextVar) — the artifacts split across two
    roots and a2a_history/a2a_list found nothing.

    The adapter calls this ONCE at __init__ — init runs inside the
    profile's runtime scope (gateway/run_adapters.py
    _start_one_profile_adapters), where get_hermes_home() resolves to the
    profile home via the ContextVar override — and passes the captured
    dir explicitly to every persist/load/list call on the inbound path.
    ``A2A_CONVERSATIONS_DIR`` (highest precedence) is the explicit deploy
    knob; the HERMES_HOME fallback-chain mirrors get_process_hermes_home().
    """
    explicit = os.getenv("A2A_CONVERSATIONS_DIR", "").strip()
    if explicit:
        return Path(explicit)
    home: Optional[str] = None
    try:
        from hermes_constants import get_hermes_home
        home = str(get_hermes_home())
    except Exception:
        home = None
    if not home:
        home = os.getenv("HERMES_HOME", "").strip() or str(Path.home() / ".hermes")
    return Path(home) / "a2a_conversations"


def _profile_home(profile: str) -> Optional[str]:
    try:
        from hermes_cli.profiles import get_profile_dir
        return str(get_profile_dir(profile))
    except Exception:
        if not profile or profile == "default":
            try:
                from hermes_cli.config import get_hermes_home
                return str(get_hermes_home())
            except Exception:
                return None
        return os.path.expanduser(f"~/.hermes/profiles/{profile}")

def _safe_context_slug(value: str, max_len: int = 96) -> str:
    """Sanitize attacker-provided context ids before using in session titles."""
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "-", str(value or "")).strip("-._")
    return (slug or "ctx")[:max_len]


def _method_info(method: str) -> tuple[str, bool]:
    """Return (canonical_operation, is_v1_method).

    Canonical operation names are lowercase internal labels. v1 methods use the
    PascalCase names from A2A v1.0 §5.3/§9.4; legacy aliases remain accepted.
    """
    mapping = {
        "SendMessage": ("send", True),
        "message/send": ("send", False),
        "SendStreamingMessage": ("stream", True),
        "message/stream": ("stream", False),
        "GetTask": ("get", True),
        "tasks/get": ("get", False),
        "ListTasks": ("list", True),
        "tasks/list": ("list", False),
        "CancelTask": ("cancel", True),
        "tasks/cancel": ("cancel", False),
        "SubscribeToTask": ("subscribe", True),
        "tasks/subscribe": ("subscribe", False),
        "CreateTaskPushNotificationConfig": ("push_create", True),
        "tasks/pushNotificationConfig/create": ("push_create", False),
        "tasks/pushNotificationConfig/set": ("push_create", False),
        "tasks/pushNotification/set": ("push_create", False),
        "GetTaskPushNotificationConfig": ("push_get", True),
        "tasks/pushNotificationConfig/get": ("push_get", False),
        "ListTaskPushNotificationConfigs": ("push_list", True),
        "tasks/pushNotificationConfig/list": ("push_list", False),
        "DeleteTaskPushNotificationConfig": ("push_delete", True),
        "tasks/pushNotificationConfig/delete": ("push_delete", False),
    }
    return mapping.get(method, ("", False))


class _BodyReadTimeout(Exception):
    """The request body did not arrive within ``_BODY_READ_TIMEOUT``."""


class _A2AServer(ThreadingHTTPServer):
    """ThreadingHTTPServer that carries a reference to its adapter."""

    daemon_threads = True

    def __init__(self, addr, handler_cls, adapter: "A2AAdapter"):
        super().__init__(addr, handler_cls)
        self.adapter = adapter


class A2ARequestHandler(BaseHTTPRequestHandler):
    """HTTP handler for the A2A JSON-RPC surface.

    Module-level (not a closure) so request routing is unit-testable; all
    state lives on ``self.server.adapter``.
    """

    @property
    def adapter(self) -> "A2AAdapter":
        return self.server.adapter  # type: ignore[attr-defined]

    # Silence the default stderr access log.
    def log_message(self, format, *args):  # noqa: A002,N802
        logger.debug("A2A http: " + format, *args)

    def _json(self, code: int, payload: dict):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _request_public_url(self) -> str:
        """Derive the routable URL for this request.

        Priority: A2A_PUBLIC_URL env > X-Forwarded-Host / Host header (with
        scheme from X-Forwarded-Proto) > empty. Empty means "caller has no
        info, fall back to bind host". See gfdsa's k8s bind-host bug report
        (PR #41711).
        """
        explicit = os.getenv("A2A_PUBLIC_URL", "").strip()
        if explicit:
            return explicit
        host = self.headers.get("X-Forwarded-Host", "") or self.headers.get("Host", "")
        if not host:
            return ""
        host = host.split(",")[0].strip()
        scheme = (self.headers.get("X-Forwarded-Proto", "") or "http").split(",")[0].strip()
        return f"{scheme}://{host}/"

    def do_GET(self):  # noqa: N802
        route = self.adapter._route_for_path(self.path)
        agent = route["agent"]
        subpath = route["subpath"].rstrip("/") or "/"
        if subpath in ("/.well-known/agent.json", "/.well-known/agent-card.json"):
            public_url = self._request_public_url() or None
            self._json(200, self.adapter._build_card(public_url, agent=agent))
            return
        if subpath in ("/", "/health"):
            payload = {
                "status": "ok",
                "agent": agent.get("name") or self.adapter.agent_name,
            }
            # Do not leak profile/tenant topology on remote unauthenticated GETs.
            # Agent Cards are intentionally public; health topology is not.
            if self.adapter._security_context.localhost_only() or self.adapter._security_context.authenticate(
                self.headers.get("Authorization"),
                self.client_address[0] if self.client_address else "",
            ) is not None:
                payload["served_agents"] = self.adapter._served_agent_summary(
                    public_url=self._request_public_url() or None)
            self._json(200, payload)
            return
        if subpath == "/metrics":
            self._json(200, protocol.metrics.snapshot())
            return
        self._json(404, {"error": "not found"})

    def do_POST(self):  # noqa: N802
        adapter = self.adapter
        client_ip = self.client_address[0] if self.client_address else ""

        # Identity comes from the presented credential (or the socket in
        # localhost-only mode) — never from the request body.
        identity = adapter._security_context.authenticate(
            self.headers.get("Authorization"), client_ip
        )
        if identity is None:
            self._json(401, protocol.jsonrpc_error(None, protocol.ERR_UNAUTHORIZED, "unauthorized"))
            return

        # Admission control only covers bodies large enough to matter for
        # memory. Charging a slot for every POST let two stalled attachment
        # uploads starve a complete GetTask into a 429 (PR #19 review P1).
        slot_held = False
        try:
            declared = int(self.headers.get("Content-Length", 0) or 0)
        except (TypeError, ValueError):
            declared = 0
        if declared > _BODY_SLOT_MIN_BYTES:
            if not adapter._body_read_slots.acquire(timeout=5):
                self._json(429, protocol.jsonrpc_error(None, protocol.ERR_RATE_LIMITED, "request body capacity is full"))
                return
            slot_held = True
            body_slot_state = getattr(adapter, "_body_read_slot_state", None)
            if body_slot_state is not None:
                body_slot_state.held = True
        try:
            self._handle_post_request(adapter, identity)
        finally:
            if slot_held:
                release = getattr(adapter, "_release_body_read_slot", None)
                if callable(release):
                    release()
                else:
                    adapter._body_read_slots.release()

    def _read_body(self, length: int) -> bytes:
        """Read exactly ``length`` request-body bytes under a wall-clock deadline.

        The read slot caps memory, not time: without a deadline two clients
        that send a ``Content-Length`` and then stall hold both slots forever.
        The deadline is absolute rather than per-read so a peer dripping bytes
        cannot extend it, and a timeout closes the connection because the
        remaining body would be parsed as the next request.

        ``read1`` is required rather than ``read``: the buffered ``read(n)``
        issues as many underlying socket reads as it needs to fill ``n``
        bytes, so each arriving byte restarts the idle timeout and control
        never returns here to check the deadline (PR #19 review round 2).
        """
        if length <= 0:
            return b"{}"
        connection = getattr(self, "connection", None)
        if connection is None:
            # In-process test doubles expose ``rfile`` with no socket behind it.
            return self.rfile.read(length)
        set_timeout = getattr(connection, "settimeout", None)
        if not callable(set_timeout):
            return self.rfile.read(length)
        read1 = getattr(self.rfile, "read1", None)
        read_chunk = cast(Callable[[int], bytes], read1 if callable(read1) else self.rfile.read)
        deadline = time.monotonic() + _BODY_READ_TIMEOUT
        previous_timeout = connection.gettimeout()
        buffer = bytearray()
        try:
            while len(buffer) < length:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise _BodyReadTimeout("request body read timed out")
                set_timeout(remaining)
                try:
                    chunk = read_chunk(min(_BODY_READ_CHUNK, length - len(buffer)))
                except OSError as exc:  # socket.timeout is an OSError subclass
                    raise _BodyReadTimeout("request body read timed out") from exc
                if not chunk:
                    raise _BodyReadTimeout("connection closed before the request body arrived")
                buffer.extend(chunk)
        finally:
            try:
                set_timeout(previous_timeout)
            except OSError:
                pass
        return bytes(buffer)

    def _handle_post_request(self, adapter: "A2AAdapter", identity: str) -> None:
        try:
            length = int(self.headers.get("Content-Length", 0))
            if length < 0:
                self._json(400, protocol.jsonrpc_error(None, protocol.ERR_PARSE, "invalid content length"))
                return
            if length > _MAX_BODY:
                self._json(413, protocol.jsonrpc_error(None, protocol.ERR_PARSE, "payload too large"))
                return
            raw = self._read_body(length) if length else b"{}"
            req = json.loads(raw.decode("utf-8"))
            del raw
        except _BodyReadTimeout:
            # The body is incomplete, so the connection cannot be reused and
            # the request never became a JSON-RPC message.
            self.close_connection = True
            self._json(408, protocol.jsonrpc_error(None, protocol.ERR_PARSE, "request body read timed out"))
            return
        except Exception:
            self._json(400, protocol.jsonrpc_error(None, protocol.ERR_PARSE, "parse error"))
            return

        if not isinstance(req, dict):
            self._json(400, protocol.jsonrpc_error(None, protocol.ERR_INVALID_PARAMS, "JSON-RPC request must be an object"))
            return

        req_id = req.get("id")
        method = str(req.get("method", ""))
        params = req.get("params", {})
        if params is None:
            params = {}
        if not isinstance(params, dict):
            self._json(200, protocol.jsonrpc_error(req_id, protocol.ERR_INVALID_PARAMS, "params must be an object"))
            return

        version = (self.headers.get("A2A-Version") or "").strip()
        if version and version not in {"1.0", "1.0.0"}:
            self._json(200, protocol.jsonrpc_error(req_id, protocol.ERR_INVALID_PARAMS, f"unsupported A2A-Version: {version}"))
            return

        operation, is_v1 = _method_info(method)
        route = adapter._route_for_request(self.path, params)
        if route.get("error"):
            self._json(400, protocol.jsonrpc_error(req_id, protocol.ERR_INVALID_PARAMS, route["error"]))
            return
        agent = route["agent"]

        if not adapter._rate_limiter.allow(identity):
            protocol.metrics.rate_limit_triggers += 1
            self._json(429, protocol.jsonrpc_error(req_id, protocol.ERR_RATE_LIMITED, "rate limit exceeded"))
            return

        if not adapter._security_context.is_trusted_peer(identity):
            self._json(403, protocol.jsonrpc_error(
                req_id, protocol.ERR_UNTRUSTED_PEER, f"peer '{identity}' not trusted"))
            return

        if not operation:
            self._json(200, protocol.jsonrpc_error(
                req_id, protocol.ERR_METHOD_NOT_FOUND, f"method not found: {method}"))
            return

        if operation not in {"send", "stream"}:
            release = getattr(adapter, "_release_body_read_slot", None)
            if callable(release):
                release()

        if operation == "send":
            self._json(200, adapter._rpc_message_send(req_id, params, identity, agent=agent, v1_response=is_v1, handler=self))
            return
        if operation == "stream":
            adapter._rpc_message_stream(self, req_id, params, identity, agent=agent)
            return
        if operation == "get":
            self._json(200, adapter._rpc_tasks_get(req_id, params, agent=agent))
            return
        if operation == "list":
            self._json(200, adapter._rpc_tasks_list(req_id, params, agent=agent))
            return
        if operation == "cancel":
            self._json(200, adapter._rpc_tasks_cancel(req_id, params, agent=agent))
            return
        if operation == "subscribe":
            adapter._rpc_tasks_subscribe(self, req_id, params, agent=agent)
            return
        if operation == "push_create":
            self._json(200, adapter._rpc_push_config_create(req_id, params, agent=agent))
            return
        if operation == "push_get":
            self._json(200, adapter._rpc_push_config_get(req_id, params, agent=agent))
            return
        if operation == "push_list":
            self._json(200, adapter._rpc_push_config_list(req_id, params, agent=agent))
            return
        if operation == "push_delete":
            self._json(200, adapter._rpc_push_config_delete(req_id, params, agent=agent))
            return



class A2AAdapter(BasePlatformAdapter):
    """Inbound A2A server adapter."""

    def __init__(self, config, **kwargs):
        platform = Platform("a2a")
        super().__init__(config=config, platform=platform)

        extra = getattr(config, "extra", {}) or {}
        # Scope-aware: a secondary multiplex profile must not borrow the
        # default profile's bridged A2A_PORT (mirrors the Buzz/SimpleX fix
        # for #98738) — an unconfigured profile falls closed to the module
        # default port instead. (advertised_toolsets has the same env-leak
        # shape but is left unscoped here — see the "Scope note" in this
        # fix's PR description: open PR #98937 is actively rewriting this
        # field's None-vs-empty-list semantics.)
        self._security_context = security.A2ASecurityContext.capture()
        self._inbound_file_policy = protocol.capture_inbound_file_policy()
        self._files_dir = self._inbound_file_policy.files_dir
        self._body_read_slots = threading.BoundedSemaphore(_MAX_CONCURRENT_BODY_READS)
        self._body_read_slot_state = threading.local()
        # Issue #3: capture the conversation dir ONCE at init, inside the
        # profile's runtime scope (the same context that scoped A2A_PORT
        # and the task DB root). A get_hermes_home() call from the plugin's
        # HTTP worker threads later would resolve the DEFAULT home (those
        # threads carry no profile ContextVar) and split the artifacts.
        # The captured dir is passed explicitly to every persist call on
        # the inbound path — a process-global pin leaked across multiplex
        # profiles, so no global is set.
        self._conversations_dir = _profile_scoped_conversations_dir()
        _port_env = None if _profile_scoped() else os.getenv("A2A_PORT")
        self.port = int(_port_env or extra.get("port", _DEFAULT_PORT))
        self.host = self._security_context.resolve_bind_host()
        self.agent_name = _default_agent_name(extra.get("agent_name"))
        self._global_a2a_config = self._load_global_a2a_config()
        a2a_config = self._global_a2a_config.get("a2a")
        if not isinstance(a2a_config, dict):
            a2a_config = {}
        self._output_modes = protocol.normalize_output_modes(a2a_config.get("output_modes"))
        skill_modes = a2a_config.get("skill_output_modes")
        self._skill_output_modes = skill_modes if isinstance(skill_modes, dict) else {}
        self._advertised_toolsets = [
            t.strip() for t in (
                list(extra.get("advertised_toolsets") or [])
                or os.getenv("A2A_ADVERTISED_TOOLSETS", "").split(",")
            ) if str(t).strip()
        ]
        self._active_profile = _active_profile_name()
        self._agents = self._load_served_agents(extra)

        self._httpd: Optional[_A2AServer] = None
        self._server_thread: Optional[threading.Thread] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None

        # Per-adapter protocol state (not module-global): task store, anti-loop
        # turn tracking, and rate limiting.
        self.tasks = protocol.TaskStore()
        self._turns = protocol.TurnTracker()
        self._rate_limiter = protocol.RateLimiter()

        # Forwarded profile sessions: map (profile, agent_slug, context_id) -> session_id.
        self._profile_sessions: Dict[tuple[str, str, str], str] = {}
        self._profile_session_locks: Dict[tuple[str, str, str], threading.Lock] = {}
        self._profile_session_locks_guard = threading.Lock()

        # Pending reply futures, keyed by task_id. Each future resolves to a
        # (state, text) tuple. _pending_order keeps per-context FIFO order for the
        # legacy "oldest outstanding task" resolution used when no turn identity is
        # available (a late or out-of-band send).
        self._pending: Dict[str, tuple[str, Future]] = {}
        self._pending_order: Dict[str, deque[str]] = {}
        self._pending_output_settings: Dict[str, dict] = {}
        # Files the host extracted from THIS turn's response, waiting to be
        # attached to the task when the text send settles it. The host strips
        # MEDIA directives before send() runs, so this stash is the only place
        # the attachment paths survive (see _extract_response_content).
        self._pending_attachments: Dict[str, dict] = {}
        self._pending_lock = threading.Lock()

        # Reply attribution (per context id). adapter.send() receives only the
        # context, never the task id, so the turn's own task ids are captured here:
        # _turn_tasks is what on_processing_start saw start a turn, _arrived is what
        # landed mid-turn in a mode that folds the text into that same turn (steer,
        # or the standalone adapter's merge path). Both are settled by one reply,
        # because both are answered by it. Queue/interrupt modes give an arrival its
        # own turn or abort the turn, so those are never absorbed.
        self._turn_tasks: Dict[str, list[str]] = {}
        self._arrived: Dict[str, list[str]] = {}
        # Tasks whose agent reported [WORKING] and will finish on a later turn.
        # Kept across the deferring turn so the background-completion turn (which
        # has no message id and therefore no _turn_tasks record) can settle them.
        self._deferred: Dict[str, list[str]] = {}
        # Contexts whose current turn is a synthetic background-completion wake.
        # That turn has no trigger task id, so an arrival steered into it would
        # otherwise consume the report and leave the deferred task pending.
        self._reporting_turns: Dict[str, bool] = {}
        self._turn_lock = threading.Lock()

        # Orphaned task watchdog
        self._watchdog_stop = threading.Event()
        self._watchdog_thread: Optional[threading.Thread] = None

    @property
    def name(self) -> str:
        return "A2A"

    @property
    def authorization_is_upstream(self) -> bool:
        """A2A authenticates every inbound request via bearer token (or
        localhost-only binding) in ``do_POST`` before dispatch — the identity
        is already authorized upstream. Without this override, the gateway's
        per-platform user allow-list (``{PLATFORM}_ALLOWED_USERS``) rejects
        A2A peers because their identity is a token-derived name or pod IP,
        not a platform account the operator configures in an env allow-list.

        This is authorization delegated to the A2A bearer-token transport,
        not a fail-open: every request is 401'd if the credential is wrong.
        Reported by kuangmi-bit (PR #41711 comment, Jun 27).
        """
        return True

    # ── Lifecycle ─────────────────────────────────────────────────────────

    async def connect(self, **_kwargs) -> bool:
        # Gateway reconnection plumbing passes adapter-agnostic kwargs such as
        # ``is_reconnect``. A2A does not need them, but accepting them keeps the
        # plugin compatible with the BasePlatformAdapter lifecycle contract.
        # Capture the running gateway loop so the HTTP thread can marshal
        # events onto it via run_coroutine_threadsafe.
        try:
            self._loop = asyncio.get_running_loop()
        except RuntimeError:
            self._loop = None

        try:
            self._httpd = _A2AServer((self.host, self.port), A2ARequestHandler, self)
        except OSError as e:
            logger.error("A2A: could not bind %s:%s — %s", self.host, self.port, e)
            self._set_fatal_error("bind_failed", f"A2A bind failed: {e}", retryable=True)
            return False

        self._server_thread = threading.Thread(
            target=self._httpd.serve_forever,
            name="a2a-http",
            daemon=True,
        )
        self._cleanup_inbound_files()
        self._server_thread.start()

        # Reset watchdog state for reconnection (disconnect sets the event)
        self._watchdog_stop.clear()
        self._watchdog_thread = threading.Thread(
            target=self._watchdog_loop,
            name="a2a-watchdog",
            daemon=True,
        )
        self._watchdog_thread.start()

        self._mark_connected()

        exposure = (
            "localhost-only"
            if self._security_context.localhost_only()
            else "REMOTE (bearer auth)"
        )
        logger.info(
            "A2A: a2a-async %s (task schema v%d) loaded from %s [pid %d]",
            protocol.PLUGIN_VERSION, protocol.A2A_TASK_SCHEMA_VERSION,
            os.path.dirname(os.path.abspath(protocol.__file__)), os.getpid(),
        )
        logger.info(
            "A2A: serving Agent Card + JSON-RPC on http://%s:%s (%s) as %r; %d routed agent(s)",
            self.host, self.port, exposure, self.agent_name, len(self._agents),
        )
        # Plugin-registered native handlers (ctx.register_platform_handler).
        self._wire_plugin_handlers(None)
        return True

    async def disconnect(self) -> None:
        self._mark_disconnected()
        self._watchdog_stop.set()
        if self._httpd is not None:
            try:
                self._httpd.shutdown()
                self._httpd.server_close()
            except Exception:
                pass
            self._httpd = None
        # Fail any in-flight replies so blocked HTTP threads don't hang.
        with self._pending_lock:
            for _ctx, fut in self._pending.values():
                if not fut.done():
                    fut.set_result((protocol.STATE_FAILED, "[agent shutting down]"))
            self._pending.clear()
            self._pending_order.clear()
            self._pending_output_settings.clear()
            self._pending_attachments.clear()

    # ── Orphaned task watchdog ─────────────────────────────────────────────

    def _watchdog_loop(self) -> None:
        """Background thread that fails orphaned tasks (keeps them queryable).

        Tasks with a live waiter — a blocking HTTP thread in _await_reply or
        an async background finalizer — are exempt. An orphan has nobody
        waiting; these do.
        """
        while not self._watchdog_stop.wait(_WATCHDOG_INTERVAL):
            try:
                with self._pending_lock:
                    protected = set(self._pending.keys())
                for tid in self.tasks.fail_orphans(
                        _ORPHAN_TIMEOUT, protected=protected,
                        deferred_timeout_seconds=_async_timeout()):
                    logger.warning("A2A: orphaned task %s marked failed (timeout %ds)", tid, _ORPHAN_TIMEOUT)
                    protocol.metrics.tasks_failed += 1
                    self._forget_deferred(tid)
                self._cleanup_inbound_files()
                self._sweep_turn_attachments()
            except Exception:
                logger.debug("A2A: watchdog error", exc_info=True)

    def _cleanup_inbound_files(self) -> None:
        removed = protocol.cleanup_inbound_files(
            self._files_dir, self.tasks, ttl_seconds=self._inbound_file_policy.ttl_seconds)
        if removed:
            logger.info("A2A: removed %d expired inbound file inbox(es)", removed)

    def _release_body_read_slot(self) -> None:
        if not getattr(self._body_read_slot_state, "held", False):
            return
        self._body_read_slot_state.held = False
        self._body_read_slots.release()

    # ── Agent routing + Agent Cards ───────────────────────────────────────

    def _load_global_a2a_config(self) -> dict:
        try:
            from hermes_cli.config import load_config
            cfg = load_config() or {}
            return cfg if isinstance(cfg, dict) else {}
        except Exception:
            return {}

    def _load_served_agents(self, extra: dict) -> dict[str, dict]:
        """Load served-agent routing config.

        Preferred config location is ``platforms.a2a.extra.agents``. A top-level
        ``a2a_served_agents`` fallback is accepted for scripts/tests. Root/default
        always maps to the live gateway session for backward compatibility.
        """
        raw = extra.get("agents") or extra.get("served_agents")
        if raw is None:
            cfg = self._global_a2a_config
            raw = cfg.get("a2a_served_agents") or (cfg.get("a2a") or {}).get("served_agents")

        agents: dict[str, dict] = {}
        # Scope-aware for the same reason as port/toolsets above: a secondary
        # profile must not inherit the default profile's A2A_AGENT_DESCRIPTION.
        default_desc = (
            "Hermes Agent — a general-purpose agent reachable over A2A."
            if _profile_scoped()
            else os.getenv(
                "A2A_AGENT_DESCRIPTION",
                "Hermes Agent — a general-purpose agent reachable over A2A.",
            )
        )
        agents[""] = {
            "slug": "",
            "path": "",
            "tenant": "",
            "profile": self._active_profile,
            "local": True,
            "name": self.agent_name,
            "description": default_desc,
            "advertised_toolsets": self._advertised_toolsets,
            "output_modes": self._output_modes,
            "skill_output_modes": self._skill_output_modes,
        }

        reserved = {"health", "metrics", ".well-known"}
        tenants: dict[str, str] = {}
        items = raw.items() if isinstance(raw, dict) else enumerate(raw or []) if isinstance(raw, list) else []
        for key, val in items:
            if not isinstance(val, dict):
                continue
            slug = _clean_slug(str(val.get("slug") or val.get("id") or key))
            if not slug:
                continue
            path_segment = _clean_slug(str(val.get("path") or slug))
            if not path_segment or path_segment in reserved:
                logger.warning("A2A: ignoring served agent %r with reserved/invalid path %r", slug, path_segment)
                continue
            profile = str(val.get("profile") or slug).strip()
            path = "/" + path_segment
            toolsets = val.get("advertised_toolsets") or val.get("toolsets") or val.get("capabilities") or []
            if isinstance(toolsets, str):
                toolsets = [t.strip() for t in toolsets.split(",") if t.strip()]
            local = bool(val.get("local")) or profile in ("", "default", self._active_profile)
            tenant = str(val.get("tenant") or slug).strip()
            if tenant:
                if tenant in tenants:
                    logger.warning(
                        "A2A: ignoring served agent %r with duplicate tenant %r already used by %r",
                        slug, tenant, tenants[tenant],
                    )
                    continue
                tenants[tenant] = slug
            agents[slug] = {
                "slug": slug,
                "path": path,
                "tenant": tenant,
                "profile": profile or slug,
                "local": local,
                "name": str(val.get("name") or f"Hermes {slug}"),
                "description": str(val.get("description") or f"Hermes profile '{profile or slug}' exposed over A2A."),
                "advertised_toolsets": list(toolsets or []),
                "output_modes": val.get("output_modes", self._output_modes),
                "skill_output_modes": val.get("skill_output_modes", self._skill_output_modes),
                "timeout": int(val.get("timeout") or _dispatch_timeout()),
            }
        return agents

    def _served_agent_summary(self, public_url: Optional[str] = None) -> list[dict]:
        base = (public_url or "").strip() or f"http://{self.host}:{self.port}/"
        return [
            {
                "slug": a["slug"] or "default",
                "name": a.get("name"),
                "url": _join_url(base, a.get("path", "")),
                "tenant": a.get("tenant") or None,
                "profile": a.get("profile"),
                "local": bool(a.get("local")),
            }
            for a in self._agents.values()
        ]

    def _route_for_path(self, raw_path: str) -> dict:
        path = urllib.parse.urlsplit(raw_path or "/").path or "/"
        # Longest prefix wins. Default/root agent is the fallback.
        for agent in sorted(self._agents.values(), key=lambda a: len(a.get("path", "")), reverse=True):
            prefix = agent.get("path", "") or ""
            if prefix and (path == prefix or path.startswith(prefix + "/")):
                subpath = path[len(prefix):] or "/"
                if not subpath.startswith("/"):
                    subpath = "/" + subpath
                return {"agent": agent, "subpath": subpath}
        return {"agent": self._agents[""], "subpath": path}

    def _route_for_request(self, raw_path: str, params: dict) -> dict:
        route = self._route_for_path(raw_path)
        agent = route["agent"]
        tenant = str((params or {}).get("tenant") or "")
        # If no URL prefix chose a non-default agent, allow v1.0 tenant routing.
        if agent.get("slug") == "" and tenant:
            matches = [a for a in self._agents.values() if a.get("tenant") == tenant]
            if matches:
                route = {"agent": matches[0], "subpath": route["subpath"]}
                agent = matches[0]
        expected = str(agent.get("tenant") or "")
        if tenant and expected and tenant != expected:
            return {"error": f"tenant {tenant!r} does not match routed agent {agent.get('slug') or 'default'}"}
        return route

    def _build_card(self, public_url: Optional[str] = None, agent: Optional[dict] = None) -> dict:
        # Prefer per-request public URL (from X-Forwarded-Host / Host /
        # A2A_PUBLIC_URL) over bind host, so peers can call back when we're
        # behind a reverse proxy.
        agent = agent or self._agents[""]
        base = (public_url or "").strip() or f"http://{self.host}:{self.port}/"
        url = _join_url(base, agent.get("path", ""))
        return protocol.build_agent_card(
            name=agent.get("name") or self.agent_name,
            url=url,
            description=agent.get("description") or "Hermes Agent — a general-purpose agent reachable over A2A.",
            skills=self._advertised_skills(agent),
            streaming=bool(agent.get("local", True)),
            push_notifications=True,
            auth_required=not self._security_context.localhost_only(),
            tenant=str(agent.get("tenant") or ""),
            input_modes=protocol.inbound_file_input_modes(self._inbound_file_policy),
            output_modes=agent.get("output_modes", self._output_modes),
        )

    def _advertised_skills(self, agent: Optional[dict] = None) -> list[dict]:
        """Dynamic Agent Card skills from the live tool registry.

        The card reflects what the agent can actually do right now. An
        explicit ``advertised_toolsets`` config (or A2A_ADVERTISED_TOOLSETS)
        restricts what we advertise; without a registry we fall back to that
        static list.
        """
        try:
            from tools.registry import registry as tool_registry
            names = tool_registry.get_registered_toolset_names()
            configured = (agent or {}).get("advertised_toolsets") if agent else self._advertised_toolsets
            allowed = set(configured or []) or None
            mapping = {
                n: tool_registry.get_tool_names_for_toolset(n)
                for n in names
                if allowed is None or n in allowed
            }
            if mapping:
                return protocol.skills_from_toolsets(
                    mapping,
                    output_modes=(agent or {}).get("skill_output_modes", self._skill_output_modes),
                )
        except Exception:
            logger.debug("A2A: tool registry unavailable for Agent Card", exc_info=True)
        configured = (agent or {}).get("advertised_toolsets") if agent else self._advertised_toolsets
        return protocol.skills_from_toolsets(
            configured or [],
            output_modes=(agent or {}).get("skill_output_modes", self._skill_output_modes),
        )

    def _effective_output_modes(self, agent: Optional[dict] = None) -> list[str]:
        """Return the configured output-mode union used by task dispatch.

        A2A v1.0 has no field for selecting a skill on SendMessage, so any
        advertised per-skill output mode must remain usable by the shared reply
        path. The peer's acceptedOutputModes still gates each emitted Part.
        """
        agent = agent or {}
        modes = protocol.normalize_output_modes(agent.get("output_modes", self._output_modes))
        skill_modes = agent.get("skill_output_modes", self._skill_output_modes)
        if isinstance(skill_modes, dict):
            for values in skill_modes.values():
                modes.extend(protocol.normalize_output_modes(values, default=()))
        return protocol.normalize_output_modes(modes)

    # ── Pending reply plumbing ────────────────────────────────────────────

    def _add_pending(self, task_id: str, context_id: str, *,
                     output_modes=None, accepted_output_modes=None) -> Future:
        fut: Future = Future()
        with self._pending_lock:
            self._pending[task_id] = (context_id, fut)
            self._pending_order.setdefault(context_id, deque()).append(task_id)
            self._pending_output_settings[task_id] = {
                "output_modes": protocol.normalize_output_modes(output_modes),
                "accepted_output_modes": accepted_output_modes,
                "attachments": [],
            }
        return fut

    def _pop_pending(self, task_id: str) -> None:
        with self._pending_lock:
            entry = self._pending.pop(task_id, None)
            self._pending_output_settings.pop(task_id, None)
            if entry:
                order = self._pending_order.get(entry[0])
                if order:
                    try:
                        order.remove(task_id)
                    except ValueError:
                        pass
                    if not order:
                        self._pending_order.pop(entry[0], None)

    def _resolve_task(self, task_id: str, state: str, text: str,
                      attachments: Optional[list[dict]] = None,
                      raw_text: Optional[str] = None) -> bool:
        with self._pending_lock:
            entry = self._pending.get(task_id)
            if entry and not entry[1].done():
                settings = self._pending_output_settings.get(task_id)
                if settings is not None:
                    settings["attachments"] = list(attachments or [])
                    if raw_text is not None:
                        settings["raw_text"] = raw_text
                entry[1].set_result((state, text))
                return True
        return False

    def _resolve_oldest_for_context(self, context_id: str, state: str, text: str,
                                    attachments: Optional[list[dict]] = None,
                                    raw_text: Optional[str] = None) -> bool:
        with self._pending_lock:
            for task_id in self._pending_order.get(context_id, ()):
                entry = self._pending.get(task_id)
                if entry and not entry[1].done():
                    settings = self._pending_output_settings.get(task_id)
                    if settings is not None:
                        settings["attachments"] = list(attachments or [])
                        if raw_text is not None:
                            settings["raw_text"] = raw_text
                    entry[1].set_result((state, text))
                    return True
        return False

    #: Cap on mid-turn arrivals folded into one reply. A turn that outlives this many
    #: arrivals should stop absorbing them rather than grow a list without bound.
    _MAX_ARRIVALS_PER_TURN = 256

    def _note_turn_start(self, context_id: str, task_id: str) -> None:
        """Record the task a turn was started for (called from on_processing_start)."""
        if not context_id or not task_id:
            return
        with self._turn_lock:
            self._turn_tasks[context_id] = [task_id]

    def _note_arrival(self, context_id: str, task_id: str, *, folded_into_turn: bool) -> None:
        """Record a task that arrived while a turn was running.

        ``folded_into_turn`` is True only when the arrival's text lands inside the
        turn that is already running, so that turn's reply answers it too and must
        settle it. Queue and interrupt modes are False: the arrival gets its own
        turn, or the turn is aborted before answering anything.
        """
        if not folded_into_turn or not context_id or not task_id:
            return
        with self._turn_lock:
            arrivals = self._arrived.setdefault(context_id, [])
            if len(arrivals) >= self._MAX_ARRIVALS_PER_TURN:
                logger.warning(
                    "A2A: context %s has %d arrivals folded into one turn; "
                    "further arrivals will wait for their own turn",
                    context_id, len(arrivals),
                )
                return
            arrivals.append(task_id)

    def _take_turn_batch(self, context_id: str) -> tuple[bool, list[str]]:
        """Consume the task ids the current turn is answering.

        Returns ``(had_record, batch)``. ``had_record`` is False when the adapter
        holds no turn record for this context (a late, out-of-band, or synthetic
        send), which is the signal to fall back to deferred/oldest resolution.
        """
        with self._turn_lock:
            had_record = context_id in self._turn_tasks or context_id in self._arrived
            batch = list(self._turn_tasks.pop(context_id, []))
            for task_id in self._arrived.pop(context_id, []):
                if task_id not in batch:
                    batch.append(task_id)
        return had_record, batch

    def _settle_turn(self, context_id: str, state: str, text: str,
                     attachments: Optional[list[dict]] = None,
                     raw_text: Optional[str] = None) -> "int | None":
        """Settle every task the current turn is answering.

        The turn's trigger task plus every arrival whose text was folded into that
        turn share one reply, because they share one model turn. Settling only the
        oldest pending task here is what left steered peers unanswered.

        Returns the number of tasks resolved, or None when the adapter holds no turn
        record for this context (a late or out-of-band send), which tells the caller
        to fall back to deferred/oldest-pending resolution.
        """
        had_record, batch = self._take_turn_batch(context_id)
        if not had_record:
            return None
        settled = 0
        for task_id in batch:
            if self._resolve_task(task_id, state, text, attachments, raw_text):
                settled += 1
        return settled

    def _defer_turn(self, context_id: str, text: str,
                    attachments: Optional[list[dict]] = None,
                    raw_text: Optional[str] = None) -> int:
        """Record a [WORKING] reply and keep its task(s) open for a later report.

        The reply waiter is deliberately NOT resolved: the async finalizer (or the
        blocking HTTP thread) keeps waiting, and the background-completion turn's
        final send resolves it with the real result. The durable row carries the
        progress text in ``status.message`` so GetTask and watches see WORKING.

        The progress text is outbound egress on its own: it is redacted before it
        is rendered or stored, not only when a later final report is finalized.
        """
        # Egress scrub before the text reaches any Part, the row, or the audit log.
        text = security.redact_outbound(text or "")
        if raw_text is not None:
            raw_text = security.redact_outbound(raw_text)
        had_record, batch = self._take_turn_batch(context_id)
        if not had_record:
            # A deferral sent outside a recorded turn (direct call / late send):
            # answer the tasks already deferred for this context, else the oldest
            # outstanding one.
            with self._turn_lock:
                batch = list(self._deferred.get(context_id) or [])
            if not batch:
                with self._pending_lock:
                    order = self._pending_order.get(context_id)
                    batch = [order[0]] if order else []
        if not batch:
            return 0

        deferred = 0
        deferred_ids: list[str] = []
        for task_id in batch:
            with self._pending_lock:
                settings = dict(self._pending_output_settings.get(task_id) or {})
            if not settings:
                # The waiter (and its live negotiation) is gone, but a previous
                # deferral persisted it. Do not overwrite the row with defaults.
                existing = self.tasks.get(task_id) or {}
                settings = dict(existing.get("output_settings") or {})
            output_modes = settings.get("output_modes", self._output_modes)
            accepted_output_modes = settings.get("accepted_output_modes")
            parts = self._negotiated_parts(
                text,
                attachments,
                output_modes=output_modes,
                accepted_output_modes=accepted_output_modes,
                raw_text=raw_text,
            )
            stored = self.tasks.defer(
                task_id, protocol.STATE_WORKING, text, reply_parts=parts,
                output_settings={
                    "output_modes": output_modes,
                    "accepted_output_modes": accepted_output_modes,
                },
            )
            if stored:
                security.audit("outbound", str(stored.get("peer") or ""), task_id, text)
                deferred_ids.append(task_id)
                deferred += 1
        if deferred:
            with self._turn_lock:
                known = self._deferred.setdefault(context_id, [])
                for task_id in deferred_ids:
                    if task_id not in known:
                        known.append(task_id)
            logger.debug(
                "A2A: context %s deferred %d task(s) pending a later report",
                context_id, deferred,
            )
        return deferred

    def _settle_deferred(self, context_id: str, state: str, text: str,
                         attachments: Optional[list[dict]] = None,
                         raw_text: Optional[str] = None) -> "int | None":
        """Settle a context's deferred task(s) with the report from a later turn.

        Returns None when the context holds no deferral, so the caller can still
        fall back to oldest-pending resolution. A task with a live waiter is
        resolved through that waiter and finalized by its own thread; a task whose
        waiter is gone is completed here from the durable row (the finalizer's
        thread could have ended when a blocking caller disconnected).
        """
        with self._turn_lock:
            batch = self._deferred.pop(context_id, None)
        if batch is None:
            return None
        settled = 0
        for task_id in batch:
            if self._resolve_task(task_id, state, text, attachments, raw_text):
                settled += 1
            elif self._complete_deferred_row(task_id, state, text, attachments, raw_text):
                settled += 1
        return settled

    def _settle_reply(self, context_id: str, text: str,
                      attachments: Optional[list[dict]] = None,
                      raw_text: Optional[str] = None) -> "int | bool | None":
        """Settle a completed turn's intended recipients.

        Shared by the text send path and the host's file-only attachment
        delivery. A wake turn's reply belongs to its deferred task(s) even when
        a steered arrival is also answered by it; when the in-memory waiter and
        deferral bookkeeping are both gone, the durable row still owns the
        result. Keeping this in one place stops the text and file carriers from
        drifting apart on those two rules.
        """
        with self._turn_lock:
            reporting = self._reporting_turns.get(context_id, False) or (
                context_id in self._arrived
                and context_id not in self._turn_tasks
                and bool(self._deferred.get(context_id)))
        settled = self._settle_turn(
            context_id, protocol.STATE_COMPLETED, text, attachments,
            raw_text=raw_text,
        )
        with self._turn_lock:
            self._reporting_turns.pop(context_id, None)
        if reporting:
            reported = self._settle_deferred(
                context_id, protocol.STATE_COMPLETED, text, attachments,
                raw_text=raw_text,
            )
            if reported:
                settled = (settled or 0) + reported
        elif settled is None:
            settled = self._settle_deferred(
                context_id, protocol.STATE_COMPLETED, text, attachments,
                raw_text=raw_text,
            )
        if settled is None:
            deferred_rec = self.tasks.oldest_deferred(context_id)
            if deferred_rec and self._complete_deferred_row(
                    deferred_rec["task_id"], protocol.STATE_COMPLETED, text,
                    attachments, raw_text=raw_text):
                settled = 1
        if settled is None:
            if not self._resolve_oldest_for_context(
                    context_id, protocol.STATE_COMPLETED, text, attachments,
                    raw_text=raw_text):
                return None
            settled = 1
        return settled

    def _forget_deferred(self, task_id: str) -> None:
        """Drop a task id from the per-context deferral bookkeeping.

        The watchdog can terminalize a deferred row before its report arrives.
        Leaving the id behind makes later replies in that context take the
        deferral path and log a false 'no open task' warning.
        """
        with self._turn_lock:
            for context_id, task_ids in list(self._deferred.items()):
                if task_id in task_ids:
                    task_ids.remove(task_id)
                    if not task_ids:
                        self._deferred.pop(context_id, None)

    def _complete_deferred_row(self, task_id: str, state: str, text: str,
                               attachments: Optional[list[dict]] = None,
                               raw_text: Optional[str] = None) -> bool:
        """Finalize a deferred row when no in-memory waiter owns its outcome."""
        with self._pending_lock:
            waiter_alive = task_id in self._pending
        if waiter_alive:
            # A waiter exists but was already resolved (e.g. cancellation): its
            # thread owns the final state. Do not race it with a second write.
            return False
        rec = self.tasks.get(task_id)
        if (not rec or rec.get("state") in protocol.TERMINAL_STATES
                or not rec.get("deferred_at")):
            return False
        pending = {
            "task_id": task_id,
            "context_id": rec.get("context_id", ""),
            "peer": rec.get("peer", ""),
            "started": rec.get("created_at", time.time()),
        }
        self._finalize_task(
            pending, state, text, attachments=attachments, raw_text=raw_text,
            output_settings=rec.get("output_settings") or None,
        )
        return True

    def _arrival_folds_into_turn(self, event: MessageEvent) -> bool:
        """True when a mid-run arrival's text joins the running turn.

        Reads the gateway's effective busy-input mode. ``steer`` (this fleet's
        setting) injects the text mid-run; the standalone adapter with no runner
        merges it into the pending event, which is also one turn. ``queue`` defers
        it to its own turn and ``interrupt`` aborts the running one, so neither may
        be settled by the reply that comes back.

        Steer also falls back to queueing when the live agent cannot take a steer,
        so the agent handle is checked too — otherwise the arriving task would be
        settled with a reply that never saw it and then answered twice.
        """
        runner = getattr(self, "gateway_runner", None)
        if runner is None:
            return True  # standalone adapter: the base merge path, one turn
        try:
            session_key = self._event_session_key(event)
        except Exception:
            logger.debug("A2A: session-key derivation failed; not folding arrival", exc_info=True)
            return False
        resolve_mode = getattr(runner, "_effective_busy_input_mode", None)
        if callable(resolve_mode):
            try:
                if str(resolve_mode(event.source) or "").strip().lower() in ("queue", "interrupt"):
                    return False
            except Exception:
                logger.debug("A2A: busy-mode lookup failed", exc_info=True)
        peek = getattr(runner, "_peek_session_state", None)
        if not callable(peek):
            return False
        try:
            state = peek(session_key)
            turn = getattr(state, "turn", None)
            agent = getattr(turn, "agent", None)
        except Exception:
            logger.debug("A2A: session-state lookup failed; not folding arrival", exc_info=True)
            return False
        return callable(getattr(agent, "steer", None))

    def _session_is_busy(self, event: MessageEvent) -> bool:
        """True when this event's session holds a running turn right now."""
        try:
            return self._event_session_key(event) in self._active_sessions
        except Exception:
            logger.debug("A2A: session-key derivation failed; treating as idle", exc_info=True)
            return False


    def _scope_for_agent(self, agent: Optional[dict]) -> tuple[str, str]:
        agent = agent or self._agents[""]
        return str(agent.get("slug") or ""), str(agent.get("tenant") or "")

    def _forward_lock(self, key: tuple[str, str, str]) -> threading.Lock:
        with self._profile_session_locks_guard:
            lock = self._profile_session_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._profile_session_locks[key] = lock
            return lock

    # ── Inbound task handling ─────────────────────────────────────────────

    def _prepare_task(self, params: dict, peer: str, agent: Optional[dict] = None) -> tuple[Optional[dict], Optional[dict]]:
        """Validate, register, and dispatch an inbound message.

        Returns (terminal_task, None) when the task ends immediately
        (rejected / not ready), else (None, pending) where pending carries
        the future the caller must wait on. Runs on an HTTP worker thread.
        """
        agent = agent or self._agents[""]
        context_id = protocol.extract_context_id(params) or protocol.new_context_id()
        task_id = protocol.new_task_id()

        # One context, one peer. The session key drops the participant for a DM that
        # carries a chat_id (gateway.session.build_session_key), so two peers sharing
        # a contextId would share the agent session, the transcript file, and the
        # anti-loop counter. Bind the context to its first inbound peer and refuse a
        # different one instead of silently merging two correspondents.
        bound_peer = self.tasks.context_peer(context_id)
        if bound_peer and bound_peer != peer:
            logger.warning(
                "A2A: rejecting peer %r on context %s — context is bound to peer %r",
                peer, context_id, bound_peer,
            )
            security.audit("inbound-rejected-peer-mismatch", peer, task_id, "")
            rec = self.tasks.create(task_id, context_id, peer, *self._scope_for_agent(agent))
            stored = self.tasks.complete(task_id, protocol.STATE_REJECTED, "")
            return protocol.build_task(
                task_id, context_id, protocol.STATE_REJECTED,
                f"Context {context_id} belongs to a different peer. A context carries "
                f"one peer's conversation; start a new context for a new correspondent.",
                created_at=rec["created_iso"],
                status_timestamp=(stored or rec).get("status_updated_at") or rec["created_at"],
            ), None

        # Anti-loop ping-pong protection
        turn = self._turns.track(context_id)
        if turn > protocol.max_pingpong_turns():
            protocol.metrics.anti_loop_triggers += 1
            logger.warning("A2A: anti-loop triggered for context %s (turn %d > %d)",
                           context_id, turn, protocol.max_pingpong_turns())
            rec = self.tasks.create(task_id, context_id, peer, *self._scope_for_agent(agent))
            stored = self.tasks.complete(task_id, protocol.STATE_REJECTED, "")
            return protocol.build_task(
                task_id, context_id, protocol.STATE_REJECTED,
                f"Anti-loop protection: context {context_id} exceeded "
                f"{protocol.max_pingpong_turns()} turns. Start a new context or "
                f"increase A2A_MAX_PINGPONG_TURNS.",
                created_at=rec["created_iso"],
                status_timestamp=(stored or rec).get("status_updated_at") or rec["created_at"],
            ), None

        text = protocol.extract_text(params, task_id=task_id,
                                     file_policy=self._inbound_file_policy)
        inbound_message = params.get("message", params)
        if isinstance(inbound_message, dict):
            inbound_message.pop("parts", None)
        self._release_body_read_slot()
        if not text:
            rec = self.tasks.create(task_id, context_id, peer, *self._scope_for_agent(agent))
            stored = self.tasks.complete(task_id, protocol.STATE_REJECTED, "")
            return protocol.build_task(
                task_id, context_id, protocol.STATE_REJECTED,
                "Empty task — nothing to do.", created_at=rec["created_iso"],
                status_timestamp=(stored or rec).get("status_updated_at") or rec["created_at"],
            ), None

        framed = security.wrap_inbound(peer, text)
        security.audit("inbound", peer, task_id, text)
        # Persist the FILTERED text, not the raw payload: a2a_history replays
        # this transcript back into model context later, and raw injection
        # markers surviving on disk give a peer's payload a second, cleaner
        # delivery channel on every recall. The raw text is already recorded
        # for audit fidelity by security.audit() above. See GitHub issue #5.
        protocol.persist_message(context_id, "user", security.filter_inbound(text), task_id, peer=peer, conv_dir=self._conversations_dir)
        protocol.metrics.inbound_total += 1

        rec = self.tasks.create(task_id, context_id, peer, *self._scope_for_agent(agent))
        self._register_inline_push(task_id, params, agent=agent)

        task_configuration = params.get("configuration")
        if not isinstance(task_configuration, dict):
            task_configuration = {}

        if not agent.get("local", True):
            reply, state = self._forward_to_profile(agent, peer, context_id, framed)
            # The routed profile's stdout is a normal agent reply and can carry
            # MEDIA carriers like a local one; split it before negotiation or a
            # generated file stays a path in text.
            try:
                media_files, routed_text = BasePlatformAdapter.extract_media(reply)
                media_files = BasePlatformAdapter.filter_media_delivery_paths(media_files)
                image_urls, routed_text = BasePlatformAdapter.extract_images(routed_text)
                attachments = self._build_attachments(media_files, image_urls, None)
            except Exception as exc:
                logger.debug(
                    "A2A: routed attachments could not be prepared (%s)", type(exc).__name__,
                )
                routed_text, attachments = reply, []
            # A routed profile can advertise structured output just like a
            # local one, so it must negotiate the same way.
            reply_parts = self._negotiated_parts(
                routed_text,
                attachments,
                output_modes=self._effective_output_modes(agent),
                accepted_output_modes=task_configuration.get("acceptedOutputModes"),
                raw_text=reply,
            )
            stored = self.tasks.complete(task_id, state, routed_text, reply_parts=reply_parts)
            protocol.persist_message(context_id, "agent", routed_text, task_id, conv_dir=self._conversations_dir)
            security.audit("outbound", peer, task_id, reply)
            if state == protocol.STATE_COMPLETED:
                protocol.metrics.outbound_total += 1
                protocol.metrics.tasks_completed += 1
            else:
                protocol.metrics.tasks_failed += 1
            self._send_push_notification(task_id, context_id, routed_text, state,
                                         parts=reply_parts)
            task = (protocol.TaskStore.to_task(stored) if stored else protocol.build_task(
                task_id, context_id, state, routed_text, created_at=rec["created_iso"],
                status_timestamp=rec.get("status_updated_at") or rec["created_at"],
            ))
            return task, None

        if self._loop is None or self._message_handler is None:
            stored = self.tasks.complete(task_id, protocol.STATE_FAILED, "")
            protocol.metrics.tasks_failed += 1
            return protocol.build_task(
                task_id, context_id, protocol.STATE_FAILED,
                "Agent gateway not ready to accept A2A tasks.",
                created_at=rec["created_iso"],
                status_timestamp=(stored or rec).get("status_updated_at") or rec["created_at"],
            ), None

        fut = self._add_pending(
            task_id,
            context_id,
            output_modes=self._effective_output_modes(agent),
            accepted_output_modes=task_configuration.get("acceptedOutputModes"),
        )

        event = MessageEvent(
            text=framed,
            message_type=MessageType.TEXT,
            source=self.build_source(
                chat_id=context_id,
                chat_name=f"a2a:{peer}",
                chat_type="dm",
                user_id=peer,
                user_name=peer,
            ),
            message_id=task_id,
        )

        # A turn may already be running. Under steer mode (this fleet's setting) this
        # arrival's text is injected into it, so that turn's single reply answers both
        # this task and the task the turn was started for. Record it before dispatch:
        # send() must settle every task the reply answers, not just the oldest.
        if self._session_is_busy(event):
            self._note_arrival(
                context_id, task_id,
                folded_into_turn=self._arrival_folds_into_turn(event),
            )

        try:
            asyncio.run_coroutine_threadsafe(self.handle_message(event), self._loop)
        except Exception as e:
            self._pop_pending(task_id)
            msg = security.redact_outbound(f"Dispatch failed: {e}")
            stored = self.tasks.complete(task_id, protocol.STATE_FAILED, msg)
            protocol.metrics.tasks_failed += 1
            return protocol.build_task(
                task_id, context_id, protocol.STATE_FAILED, msg,
                created_at=rec["created_iso"],
                status_timestamp=(stored or rec).get("status_updated_at") or rec["created_at"],
            ), None

        self.tasks.set_state(task_id, protocol.STATE_WORKING)
        return None, {
            "task_id": task_id,
            "context_id": context_id,
            "peer": peer,
            "future": fut,
            "created_iso": rec["created_iso"],
            "started": time.time(),
        }

    def _profile_state_db(self, profile: str) -> Optional[str]:
        home = _profile_home(profile)
        if not home:
            return None
        return os.path.join(home, "state.db")

    def _lookup_forward_session(self, profile: str, title: str) -> str:
        db = self._profile_state_db(profile)
        if not db or not os.path.exists(db):
            return ""
        try:
            con = sqlite3.connect(db, timeout=5)
            row = con.execute(
                "SELECT id FROM sessions WHERE title = ? ORDER BY started_at DESC LIMIT 1",
                (title,),
            ).fetchone()
            con.close()
            return str(row[0]) if row else ""
        except Exception:
            logger.debug("A2A: could not lookup forwarded session", exc_info=True)
            return ""

    def _latest_a2a_session(self, profile: str, started_after: float) -> str:
        db = self._profile_state_db(profile)
        if not db or not os.path.exists(db):
            return ""
        try:
            con = sqlite3.connect(db, timeout=5)
            row = con.execute(
                "SELECT id FROM sessions WHERE source = 'a2a' AND started_at >= ? ORDER BY started_at DESC LIMIT 1",
                (started_after - 2.0,),
            ).fetchone()
            con.close()
            return str(row[0]) if row else ""
        except Exception:
            logger.debug("A2A: could not find latest forwarded session", exc_info=True)
            return ""

    def _title_forward_session(self, profile: str, session_id: str, title: str) -> None:
        db = self._profile_state_db(profile)
        if not db or not os.path.exists(db) or not session_id:
            return
        try:
            con = sqlite3.connect(db, timeout=5)
            con.execute("UPDATE sessions SET title = ? WHERE id = ?", (title, session_id))
            con.commit()
            con.close()
        except Exception:
            logger.debug("A2A: could not title forwarded session", exc_info=True)

    def _forward_to_profile(self, agent: dict, peer: str, context_id: str, framed_text: str) -> tuple[str, str]:
        """Forward a routed A2A task to another local Hermes profile.

        First contact creates a normal ``source=a2a`` CLI session, records its
        session id, and titles it deterministically. Later turns resume by the
        concrete session id, not by a non-existent name. The public CLI boundary
        is preserved while giving A2A contexts stable multi-turn continuity.
        """
        profile = str(agent.get("profile") or agent.get("slug") or "").strip()
        slug = str(agent.get("slug") or profile or "agent")
        safe_ctx = _safe_context_slug(context_id)
        session_title = f"a2a-{slug}-{safe_ctx}"
        key = (profile or "default", slug, safe_ctx)
        timeout = int(agent.get("timeout") or _dispatch_timeout())

        lock = self._forward_lock(key)
        with lock:
            session_id = self._profile_sessions.get(key) or self._lookup_forward_session(profile, session_title)
            cmd = ["hermes", "chat", "-q", framed_text, "-Q", "--source", "a2a"]
            if session_id:
                cmd.extend(["--resume", session_id])

            env = os.environ.copy()
            home = _profile_home(profile)
            if home:
                env["HERMES_HOME"] = home
            env["HERMES_A2A_PEER"] = peer
            start = time.time()
            try:
                proc = subprocess.run(
                    cmd, capture_output=True, text=True, timeout=timeout,
                    env=env, check=False, stdin=subprocess.DEVNULL,
                )
            except subprocess.TimeoutExpired:
                return "[profile did not reply in time]", protocol.STATE_FAILED
            except Exception as e:
                return security.redact_outbound(f"Profile dispatch failed: {e}"), protocol.STATE_FAILED
            if proc.returncode != 0:
                msg = (proc.stderr or proc.stdout or f"profile exited {proc.returncode}").strip()
                return security.redact_outbound(msg[-2000:]), protocol.STATE_FAILED
            if not session_id:
                session_id = self._latest_a2a_session(profile, start)
                if session_id:
                    self._profile_sessions[key] = session_id
                    self._title_forward_session(profile, session_id, session_title)
            reply = security.redact_outbound((proc.stdout or "").strip())
            # A successful CLI process only means that Hermes handled the
            # request.  The agent can still have failed to produce a complete
            # turn (for example after a provider timeout); those failures are
            # deliberately rendered as text and may otherwise be mistaken for
            # a successful A2A result.
            if _failed_profile_reply(reply):
                return reply, protocol.STATE_FAILED
            return reply, protocol.STATE_COMPLETED

    def _finalize_task(self, pending: dict, state: str, reply: str, *,
                       attachments: Optional[list[dict]] = None,
                       raw_text: Optional[str] = None,
                       output_settings: Optional[dict] = None) -> tuple[str, str]:
        """Record the outcome of a dispatched task. Returns (state, reply) after
        redaction and input-required detection.

        The pending entry is the orphan watchdog's protection. It is removed only
        after the terminal row is committed: popping it first left a window where
        the watchdog could fail a long blocking task (older than its 300s threshold)
        while the reply was being persisted, and ``complete()`` is terminal-idempotent,
        so the stored row stayed FAILED while the caller was told COMPLETED. That is
        the same uncorrectable false-failure class as issue #1.

        ``attachments``/``raw_text`` are the direct-completion path for a deferred
        row whose waiter is gone; the normal path reads them from
        ``_pending_output_settings`` (populated by ``_resolve_task``).
        ``output_settings`` restores the caller's negotiated output modes on that
        direct path, where ``_pending_output_settings`` was already popped.
        """
        task_id = pending["task_id"]
        context_id = pending["context_id"]
        peer = pending["peer"]
        try:
            reply = security.redact_outbound(reply or "")

            # A deferred task is not cancelled by a transport walk-away. A blocking
            # caller's disconnect or reply timeout ends the WAIT, not the work; the
            # agent's later report still owns the row. A real CancelTask bypasses
            # this path and writes CANCELED directly.
            if state == protocol.STATE_CANCELED:
                current = self.tasks.get(task_id)
                if (current and current.get("deferred_at")
                        and current.get("state") not in protocol.TERMINAL_STATES):
                    logger.info(
                        "A2A: deferral for %s survives caller walk-away; keeping %s",
                        task_id, current.get("state"),
                    )
                    return current["state"], current.get("reply", "")

            # The agent flags clarification requests with a leading marker; map
            # them to the A2A input-required state so the peer knows to answer.
            if state == protocol.STATE_COMPLETED:
                stripped = reply.lstrip()
                if stripped.upper().startswith(protocol.INPUT_REQUIRED_MARKER):
                    state = protocol.STATE_INPUT_REQUIRED
                    reply = stripped[len(protocol.INPUT_REQUIRED_MARKER):].strip()

            protocol.persist_message(context_id, "agent", reply, task_id, conv_dir=self._conversations_dir)
            security.audit("outbound", peer, task_id, reply)

            with self._pending_lock:
                resolved = dict(
                    output_settings if output_settings is not None
                    else (self._pending_output_settings.get(task_id) or {}))
                resolved["attachments"] = list(
                    attachments if attachments is not None
                    else (resolved.get("attachments") or []))
                if raw_text is not None:
                    resolved["raw_text"] = raw_text
            reply_parts = self._negotiated_parts(
                reply,
                resolved.get("attachments"),
                output_modes=resolved.get("output_modes", self._output_modes),
                accepted_output_modes=resolved.get("accepted_output_modes"),
                raw_text=resolved.get("raw_text"),
            )
            stored = self.tasks.complete(task_id, state, reply, reply_parts=reply_parts)
            if stored is None:
                # Another writer (watchdog, cancellation, shutdown) settled the row
                # first. Report what the store says: never hand the caller a state
                # the durable record contradicts, and push the winner's parts.
                current = self.tasks.get(task_id)
                if current and current.get("state") in protocol.TERMINAL_STATES:
                    state, reply = current["state"], current.get("reply", "")
                    reply_parts = list(current.get("reply_parts") or [])

            if state in (protocol.STATE_COMPLETED, protocol.STATE_INPUT_REQUIRED):
                protocol.metrics.outbound_total += 1
                protocol.metrics.tasks_completed += 1
                protocol.metrics.record_latency(time.time() - pending["started"])
            elif state == protocol.STATE_CANCELED:
                # Caller-side withdrawal is not an agent failure — count it
                # separately so tasks_failed stays an honest agent-health signal.
                protocol.metrics.tasks_canceled += 1
            else:
                protocol.metrics.tasks_failed += 1

            self._send_push_notification(task_id, context_id, reply, state, parts=reply_parts)
            return state, reply
        finally:
            self._pop_pending(task_id)
            current = self.tasks.get(task_id)
            if current and current.get("state") in protocol.TERMINAL_STATES:
                self._forget_deferred(task_id)

    @staticmethod
    def _client_alive_check(handler):
        """Keepalive probe for the PLAIN (non-SSE) blocking send path.

        The probe puts the request socket into NON-BLOCKING MODE for the
        duration of the wait and RESTORES blocking mode in ``close()``
        (round-3 review: leaving the live HTTP handler socket non-blocking
        truncated large unbuffered ``wfile`` responses — socketserver
        ``wbufsize=0`` short-sends without raising — and made the NEXT
        request's ``rfile.readline()`` see EOF, killing pooled keep-alive
        connections; both deterministic, both parity blockers).

        Per tick: ``select`` + ``MSG_PEEK`` recv. EOF (b'') → RuntimeError
        (disconnect contract with _await_reply). A buffered byte = a legal
        keep-alive follow-up: left unconsumed, alive. BlockingIOError =
        alive and idle. ValueError = closed socket object (fd −1 raises
        ValueError from select, not OSError). Never MSG_DONTWAIT: absent on
        Windows and misclassifies keep-alive traffic.
        Best-effort: a stub handler without a real socket never raises.
        """
        import select as _select
        import socket as _socket

        sock = getattr(handler, "connection", None)
        if sock is None:
            def _noop_probe():
                pass  # test stub / unknown transport: no signal, keep waiting

            return _noop_probe, lambda: None

        try:
            sock.setblocking(False)
        except OSError:
            pass  # probe degrades to the per-call error path below

        def _check():
            try:
                readable, _, _ = _select.select([sock], [], [], 0)
                if not readable:
                    return
                data = sock.recv(1, _socket.MSG_PEEK)
                if data == b"":
                    raise RuntimeError("client disconnected (EOF on request socket)")
                # A pending byte (a legal keep-alive follow-up): still
                # connected; do not consume, do not cancel.
            except BlockingIOError:
                return  # no data buffered: alive and idle
            except ValueError:
                # select()/recv on a closed Python socket object (fd −1).
                raise RuntimeError("client socket no longer usable (closed)")
            except OSError as exc:
                # EBADF / ENOTSOCK / ECONNRESET: connection gone or unusable.
                raise RuntimeError(f"client socket no longer usable: {exc}") from exc

        def _close_probe():
            # RESTORE blocking mode so the handler's own buffered
            # send/recv after the wait behave as before the probe existed.
            try:
                sock.setblocking(True)
            except OSError:
                pass  # socket already gone; nothing to restore

        return _check, _close_probe

    def _await_reply(self, pending: dict, keepalive=None) -> tuple[str, str]:
        """Block until the task's future resolves (A2A v1.0 §3.2.2).

        Blocking ``message/send`` MUST wait until the task reaches a
        terminal or interrupted state — so by default there is NO
        artificial cap (GitHub issue #1: a 300s cap false-FAILED healthy
        long-running tasks into uncorrectable terminal records).

        ``A2A_REPLY_TIMEOUT`` opts into a cap; on expiry the task is
        CANCELED (not FAILED) — see :func:`_reply_timeout`. Without a cap
        the wait is bounded only by connection lifetime: SSE paths detect
        disconnect via ``keepalive`` raising, and gateway shutdown fails
        every pending future.

        ``keepalive`` is an optional zero-arg callable invoked every
        _SSE_KEEPALIVE seconds while waiting; if it raises, the client is
        gone and we stop waiting.
        """
        fut: Future = pending["future"]
        cap = _reply_timeout()
        deadline: Optional[float] = (
            None if cap is None else pending["started"] + cap
        )
        while True:
            # Drain a boundary-arrived reply first: result(timeout=0) still
            # returns immediately if the future is done, so a reply that
            # landed exactly at the cap edge is delivered, not discarded.
            if fut.done():
                try:
                    return fut.result(timeout=0)
                except Exception:
                    return (protocol.STATE_FAILED, "[agent did not reply in time]")
            wait = _SSE_KEEPALIVE if keepalive else None
            if deadline is not None:
                remaining = deadline - time.time()
                if remaining <= 0:
                    if keepalive:
                        return (protocol.STATE_CANCELED, "[canceled by caller: blocked send abandoned, reply timeout expired]")
                    return (protocol.STATE_CANCELED, "[canceled by caller: reply timeout expired]")
                wait = remaining if wait is None else min(wait, remaining)
            try:
                return fut.result(timeout=wait)
            except FuturesTimeout:
                if deadline is not None and time.time() >= deadline:
                    if keepalive:
                        return (protocol.STATE_CANCELED, "[canceled by caller: blocked send abandoned, reply timeout expired]")
                    return (protocol.STATE_CANCELED, "[canceled by caller: reply timeout expired]")
                if keepalive:
                    try:
                        keepalive()
                    except Exception:
                        return (protocol.STATE_CANCELED, "[client disconnected]")
            except Exception:
                return (protocol.STATE_FAILED, "[agent did not reply in time]")

    def _rpc_message_send(self, req_id: Any, params: dict, peer: str, agent: Optional[dict] = None, v1_response: bool = False, handler=None) -> dict:
        terminal, pending = self._prepare_task(params, peer, agent=agent)
        if terminal is not None:
            result = protocol.send_message_response(terminal) if v1_response else terminal
            return protocol.jsonrpc_result(req_id, result)
        assert pending is not None

        # A2A v1.0 §3.1.1 async accept: returnImmediately (or a registered push
        # config) means we hand back WORKING + taskId now and finalize in the
        # background. The task's lifetime is bounded by A2A_ASYNC_TIMEOUT, not
        # the blocking reply timeout.
        if _return_immediately(params):
            self.tasks.set_state(pending["task_id"], protocol.STATE_WORKING)
            working = self.tasks.get(pending["task_id"])
            threading.Thread(
                target=self._finalize_in_background,
                args=(pending,),
                name=f"a2a-async-{pending['task_id'][-8:]}",
                daemon=True,
            ).start()
            task = protocol.build_task(
                pending["task_id"], pending["context_id"], protocol.STATE_WORKING,
                created_at=pending["created_iso"],
                status_timestamp=(working or {}).get("status_updated_at"),
            )
            result = protocol.send_message_response(task) if v1_response else task
            return protocol.jsonrpc_result(req_id, result)

        # Non-SSE blocking wait. The client-alive probe returns
        # (check, close): the wait runs with the probe installed and the
        # probe's socket-mode restore runs in ``finally`` — the handler's
        # socket must be back in blocking mode before the JSON-RPC response
        # is written (round-3 review blockers: silent wfile truncation and
        # keep-alive connection death otherwise).
        if handler is not None:
            check, close_probe = self._client_alive_check(handler)
            try:
                state, reply = self._await_reply(pending, keepalive=check)
            finally:
                close_probe()
        else:
            state, reply = self._await_reply(pending)
        state, reply = self._finalize_task(pending, state, reply)
        stored = self.tasks.get(pending["task_id"], *self._scope_for_agent(agent))
        task = (protocol.TaskStore.to_task(stored) if stored else protocol.build_task(
            pending["task_id"], pending["context_id"], state, reply,
            created_at=pending["created_iso"],
            status_timestamp=pending["created_iso"],
        ))
        result = protocol.send_message_response(task) if v1_response else task
        return protocol.jsonrpc_result(req_id, result)

    def _finalize_in_background(self, pending: dict) -> None:
        """Wait out an async-accepted task off the HTTP thread and finalize it.

        Mirrors the tail of _rpc_message_send's blocking path: await the reply
        future (bounded by A2A_ASYNC_TIMEOUT), then record outcome, persist,
        audit, and fire any push notification. Runs on a daemon thread so it
        never blocks shutdown.
        """
        fut: Future = pending["future"]
        deadline = pending["started"] + _async_timeout()
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                state, reply = protocol.STATE_FAILED, "[async task timed out]"
                break
            try:
                state, reply = fut.result(timeout=min(remaining, 60))
                break
            except FuturesTimeout:
                continue
            except Exception:
                state, reply = protocol.STATE_FAILED, "[agent did not reply in time]"
                break
        try:
            self._finalize_task(pending, state, reply)
        except Exception:
            logger.exception("A2A: background finalization failed for task %s", pending["task_id"])

    # ── Streaming (SSE) ───────────────────────────────────────────────────

    @staticmethod
    def _sse_headers(handler) -> None:
        handler.send_response(200)
        handler.send_header("Content-Type", "text/event-stream")
        handler.send_header("Cache-Control", "no-cache")
        handler.end_headers()
        # v1.0: closing the stream signals the terminal state, so the socket
        # must actually close once we emit the done event.
        handler.close_connection = True

    @staticmethod
    def _sse_write(handler, chunk: str) -> None:
        handler.wfile.write(chunk.encode("utf-8"))
        handler.wfile.flush()

    def _emit_terminal(self, handler, task_id: str, context_id: str, state: str, reply: str,
                       req_id: Any = None, parts: Optional[list[dict]] = None,
                       timestamp: Any = None, replay: bool = False) -> None:
        """Emit the final artifact/status events and close the stream (v1.0:
        closure signals terminal state, no ``final`` field).

        ``timestamp`` is the recorded transition time when replaying an
        already-terminal row; live completions omit it and use the clock.
        ``replay`` marks a stored-row replay: when no usable recorded time
        exists, omit the status timestamp instead of stamping the current
        clock, so two replays of an unchanged row look identical.
        ``req_id`` is threaded into JSON-RPC-wrapped SSE frames per §9.4."""
        if isinstance(timestamp, str) and timestamp:
            stamp = timestamp
        elif isinstance(timestamp, (int, float)):
            usable = protocol._coerce_epoch(timestamp)
            stamp = protocol.iso_from_epoch(usable) if usable else None
        else:
            stamp = None
        omit_timestamp = bool(replay and not stamp)
        if state == protocol.STATE_COMPLETED:
            # The output travels as an artifact; the status event carries state
            # only. A text status message here is the §3.7 violation that made
            # clients deliver the same answer twice (#21).
            output_parts = parts or ([protocol.text_part(reply)] if (reply or "").strip() else None)
            if output_parts:
                self._sse_write(handler, protocol.sse_data(
                    protocol.artifact_update(task_id, context_id, reply, parts=output_parts), req_id))
            self._sse_write(handler, protocol.sse_data(
                protocol.status_update(task_id, context_id, state, timestamp=stamp,
                                       omit_timestamp=omit_timestamp), req_id))
        else:
            self._sse_write(handler, protocol.sse_data(
                protocol.status_update(task_id, context_id, state, reply, parts=parts,
                                       timestamp=stamp,
                                       omit_timestamp=omit_timestamp), req_id))
        self._sse_write(handler, protocol.sse_done())

    def _rpc_message_stream(self, handler, req_id: Any, params: dict, peer: str, agent: Optional[dict] = None) -> None:
        """Handle message/stream as an SSE response of JSON-RPC-wrapped
        StreamResponse events (A2A v1.0 §9.4)."""
        protocol.metrics.streams_started += 1
        self._sse_headers(handler)

        try:
            terminal, pending = self._prepare_task(params, peer, agent=agent)
            if terminal is not None:
                # Already-terminal responses (rejected, failed, anti-loop) can
                # still carry text; render it from the artifact when one exists,
                # else from the status message.
                terminal_parts = protocol.task_output_parts(terminal)
                terminal_text = (
                    protocol.extract_text({"parts": terminal_parts}, task_id=terminal["id"])
                    if terminal_parts else ""
                )
                self._emit_terminal(
                    handler, terminal["id"], terminal["contextId"],
                    terminal["status"]["state"], terminal_text,
                    req_id=req_id, parts=terminal_parts,
                    timestamp=terminal["status"].get("timestamp"),
                    replay=True,
                )
                return

            task_id, context_id = pending["task_id"], pending["context_id"]
            self._sse_write(handler, protocol.sse_data(protocol.stream_task(
                protocol.build_task(task_id, context_id, protocol.STATE_SUBMITTED,
                                    created_at=pending["created_iso"],
                                    status_timestamp=pending["created_iso"])),
                req_id))
            self._sse_write(handler, protocol.sse_data(
                protocol.status_update(task_id, context_id, protocol.STATE_WORKING), req_id))

            state, reply = self._await_reply(
                pending, keepalive=lambda: self._sse_write(handler, ": keepalive\n\n"))
            state, reply = self._finalize_task(pending, state, reply)
            stored = self.tasks.get(task_id, *self._scope_for_agent(agent))
            parts = stored.get("reply_parts") if stored else None
            self._emit_terminal(
                handler, task_id, context_id, state, reply,
                req_id=req_id, parts=parts,
                timestamp=(stored or {}).get("status_updated_at"),
            )
        except (BrokenPipeError, ConnectionResetError):
            logger.debug("A2A: stream client disconnected")

    def _rpc_tasks_subscribe(self, handler, req_id: Any, params: dict, agent: Optional[dict] = None) -> None:
        """Reconnect to an existing task's stream (v1.0 SubscribeToTask)."""
        task_id = str(params.get("taskId") or params.get("id") or "")
        rec = self.tasks.get(task_id, *self._scope_for_agent(agent))
        if not rec:
            handler._json(200, protocol.jsonrpc_error(
                req_id, protocol.ERR_TASK_NOT_FOUND, f"task not found: {task_id}"))
            return

        self._sse_headers(handler)
        try:
            fut = self.tasks.watch(task_id, *self._scope_for_agent(agent))
            if fut is None:
                self._sse_write(handler, protocol.sse_done())
                return
            # Cap is opt-in (issue #1 / §3.2.2): unset means no artificial
            # deadline — the stream stays open until the task settles, the
            # keepalive write fails (client gone), or shutdown fails the row.
            # A capped expiry falls back to the row's current state snapshot.
            cap = _reply_timeout()
            deadline: Optional[float] = None if cap is None else time.time() + cap
            while True:
                try:
                    state, reply = fut.result(timeout=_SSE_KEEPALIVE)
                    break
                except FuturesTimeout:
                    if deadline is not None and time.time() >= deadline:
                        state, reply = rec["state"], rec.get("reply", "")
                        break
                    self._sse_write(handler, ": keepalive\n\n")
            # Re-read the row: a live subscription completes while we wait, and
            # the terminal event must carry the parts persisted at completion
            # (tasks/get and message/stream already do).
            stored = self.tasks.get(task_id, *self._scope_for_agent(agent)) or rec
            parts = stored.get("reply_parts") or None
            self._emit_terminal(
                handler, task_id, rec["context_id"], state, reply,
                req_id=req_id, parts=parts,
                timestamp=protocol.stored_status_epoch(stored),
                replay=True,
            )
        except (BrokenPipeError, ConnectionResetError):
            logger.debug("A2A: subscribe client disconnected")

    # ── Task queries ──────────────────────────────────────────────────────

    def _rpc_tasks_get(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        task_id = str(params.get("taskId") or params.get("id") or "")
        rec = self.tasks.get(task_id, *self._scope_for_agent(agent))
        if not rec:
            return protocol.jsonrpc_error(
                req_id, protocol.ERR_TASK_NOT_FOUND, f"task not found: {task_id}")
        history_len = params.get("historyLength")
        try:
            history_len = int(history_len) if history_len is not None else None
        except (TypeError, ValueError):
            history_len = None
        return protocol.jsonrpc_result(req_id, protocol.TaskStore.to_task(rec, history_length=history_len))

    def _rpc_tasks_list(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        try:
            offset = int(params.get("pageToken") or 0)
        except (ValueError, TypeError):
            offset = 0
        try:
            page_size = int(params.get("pageSize") or 50)
        except (ValueError, TypeError):
            page_size = 50
        recs, next_offset, total = self.tasks.list(
            context_id=str(params.get("contextId") or ""),
            state=str(params.get("status") or params.get("state") or ""),
            page_size=page_size,
            offset=max(0, offset),
            agent_slug=self._scope_for_agent(agent)[0],
            tenant=self._scope_for_agent(agent)[1],
            with_total=True,
        )
        include_artifacts = bool(params.get("includeArtifacts", False))
        history_len = params.get("historyLength")
        try:
            history_len = int(history_len) if history_len is not None else None
        except (TypeError, ValueError):
            history_len = None
        return protocol.jsonrpc_result(req_id, {
            "tasks": [protocol.TaskStore.to_task(r, history_length=history_len, include_artifacts=include_artifacts) for r in recs],
            "nextPageToken": str(next_offset) if next_offset else "",
            "pageSize": max(1, min(page_size, 100)),
            "totalSize": total,
        })

    def _rpc_tasks_cancel(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        task_id = str(params.get("taskId") or params.get("id") or "")
        rec = self.tasks.get(task_id, *self._scope_for_agent(agent))
        if not rec:
            return protocol.jsonrpc_error(
                req_id, protocol.ERR_TASK_NOT_FOUND, f"task not found: {task_id}")
        if rec["state"] in protocol.TERMINAL_STATES:
            return protocol.jsonrpc_error(
                req_id, protocol.ERR_TASK_NOT_CANCELABLE,
                f"task {task_id} already {rec['state']}")
        self.tasks.complete(task_id, protocol.STATE_CANCELED, "")
        self._forget_deferred(task_id)
        self._turns.reset(rec["context_id"])
        self._resolve_task(task_id, protocol.STATE_CANCELED, "")
        rec = self.tasks.get(task_id, *self._scope_for_agent(agent)) or rec
        return protocol.jsonrpc_result(req_id, protocol.TaskStore.to_task(rec))

    # ── Push notifications ────────────────────────────────────────────────

    def _register_inline_push(self, task_id: str, params: dict, agent: Optional[dict] = None) -> None:
        """v1.0: message/send can carry configuration.taskPushNotificationConfig."""
        cfg = (params.get("configuration") or {}).get("taskPushNotificationConfig") or {}
        if not isinstance(cfg, dict):
            return
        url = cfg.get("url") or (cfg.get("pushNotificationConfig") or {}).get("url") or ""
        if url:
            self.tasks.set_push_config(task_id, str(url), *self._scope_for_agent(agent))

    def _rpc_push_config_create(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        task_id = str(params.get("taskId") or "")
        cfg = params.get("pushNotificationConfig") or params.get("config") or {}
        url = str((cfg or {}).get("url") or "")
        if not task_id or not url:
            return protocol.jsonrpc_error(
                req_id, protocol.ERR_INVALID_PARAMS,
                "taskId and pushNotificationConfig.url required")
        stored = self.tasks.set_push_config(task_id, url, *self._scope_for_agent(agent))
        if stored is None:
            return protocol.jsonrpc_error(
                req_id, protocol.ERR_TASK_NOT_FOUND, f"task not found: {task_id}")
        return protocol.jsonrpc_result(req_id, stored)

    def _rpc_push_config_get(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        """GetTaskPushNotificationConfig — retrieve a push config by task id."""
        task_id = str(params.get("taskId") or "")
        config_id = str(params.get("id") or params.get("configId") or "")
        if not task_id:
            return protocol.jsonrpc_error(
                req_id, protocol.ERR_INVALID_PARAMS, "taskId required")
        cfg = self.tasks.get_push_config(task_id, config_id, *self._scope_for_agent(agent))
        if cfg is None:
            return protocol.jsonrpc_error(
                req_id, protocol.ERR_TASK_NOT_FOUND,
                f"push config not found for task: {task_id}")
        return protocol.jsonrpc_result(req_id, cfg)

    def _rpc_push_config_list(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        """ListTaskPushNotificationConfigs — list push configs for a task."""
        task_id = str(params.get("taskId") or "")
        if not task_id:
            return protocol.jsonrpc_error(
                req_id, protocol.ERR_INVALID_PARAMS, "taskId required")
        configs = self.tasks.list_push_configs(task_id, *self._scope_for_agent(agent))
        return protocol.jsonrpc_result(req_id, {"configs": configs, "nextPageToken": ""})

    def _rpc_push_config_delete(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        """DeleteTaskPushNotificationConfig — remove a push config."""
        task_id = str(params.get("taskId") or "")
        config_id = str(params.get("id") or params.get("configId") or "")
        if not task_id:
            return protocol.jsonrpc_error(
                req_id, protocol.ERR_INVALID_PARAMS, "taskId required")
        deleted = self.tasks.delete_push_config(task_id, config_id, *self._scope_for_agent(agent))
        if not deleted:
            return protocol.jsonrpc_error(
                req_id, protocol.ERR_TASK_NOT_FOUND,
                f"push config not found for task: {task_id}")
        return protocol.jsonrpc_result(req_id, {"deleted": True})

    def _send_push_notification(self, task_id: str, context_id: str, reply: str, state: str,
                                parts: Optional[list[dict]] = None) -> None:
        """POST a v1.0 StreamResponse payload to the task's registered callback.

        Validates the callback URL to prevent SSRF — blocks internal/private
        addresses (169.254.x.x metadata, loopback, RFC1918 private ranges)
        unless we're in localhost-only mode (where internal access is expected).
        """
        callback_url = self.tasks.pop_push_url(task_id)
        if not callback_url:
            return

        if not security.is_safe_callback_url(
            callback_url,
            localhost_mode=self._security_context.localhost_only(),
        ):
            logger.warning("A2A: push notification for task %s blocked — unsafe callback URL: %s",
                           task_id, callback_url)
            protocol.metrics.push_failed += 1
            return

        # Push payload uses the StreamResponse format (same as streaming).
        # A completed task's output is not a Message (§3.7), so a completed
        # notification carries the Task itself, which includes its artifacts.
        if state == protocol.STATE_COMPLETED:
            stored = self.tasks.get(task_id)
            payload = {"task": protocol.build_task(
                task_id, context_id, state, reply or "", parts=parts,
                status_timestamp=(stored or {}).get("status_updated_at"))}
        else:
            payload = protocol.status_update(task_id, context_id, state, (reply or "")[:2000])

        headers = {"Content-Type": "application/json"}

        try:
            data = json.dumps(payload).encode("utf-8")
            req = urllib.request.Request(callback_url, data=data, headers=headers, method="POST")
            class _NoRedirect(urllib.request.HTTPRedirectHandler):
                def redirect_request(self, req, fp, code, msg, headers, newurl):
                    return None
            opener = urllib.request.build_opener(_NoRedirect)
            with opener.open(req, timeout=10) as resp:  # noqa: S310
                if 200 <= resp.status < 300:
                    protocol.metrics.push_sent += 1
                    logger.debug("A2A: push notification sent for task %s", task_id)
                else:
                    protocol.metrics.push_failed += 1
                    logger.warning("A2A: push notification for task %s got HTTP %d", task_id, resp.status)
        except Exception as e:
            protocol.metrics.push_failed += 1
            logger.warning("A2A: push notification for task %s failed: %s", task_id, e)

    # ── Sending (the agent's reply path) ──────────────────────────────────

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ):
        """Fulfil the pending reply Future(s) for this context.

        ``chat_id`` is the A2A context id we set as the source chat_id. A turn under
        steer mode answers its trigger task *and* every peer message steered into it
        mid-run, so all of those tasks are settled with this one reply. Only when the
        adapter holds no turn record (a late or out-of-band send) does it fall back to
        deferred-task resolution, then to the oldest outstanding task.

        A reply that starts with ``[WORKING]`` is a progress report, not an answer:
        the task stays non-terminal and its waiter stays armed for the later report.
        This is the only way a turn boundary does not mean task completion.

        The gateway marks final user-visible replies with ``metadata['notify']``
        (see ``_mark_notify_metadata`` in gateway.platforms.base — this is the
        base adapter's documented reply marker, not an incidental field).
        Progress, status, and editable preview sends intentionally lack the
        marker; those must not satisfy the JSON-RPC caller.
        """
        message_id = str(int(time.time() * 1000))
        if not (metadata or {}).get("notify"):
            logger.debug("A2A: ignoring non-final send for context %s", chat_id)
            return SendResult(success=True, message_id=message_id)

        reply_text = content or ""
        attachments: list[dict] = []
        stash = self._claim_turn_attachments(chat_id)
        if stash is not None:
            # Normal host path: _extract_response_content already split the
            # reply and stashed the files; `content` is the stripped text.
            attachments = list(stash["parts"])
            reply_text = content or stash.get("text", "")
        else:
            # Direct call (tools, tests, an out-of-band send): no host split
            # happened, so do it here. In the real gateway this branch sees
            # text with MEDIA directives already removed.
            reply_text, attachments = await self._extract_attachments(reply_text)

        stripped = reply_text.lstrip()
        if stripped.upper().startswith(protocol.WORKING_MARKER):
            progress_text = stripped[len(protocol.WORKING_MARKER):].strip()
            deferred = self._defer_turn(
                chat_id, progress_text, attachments, raw_text=progress_text,
            )
            if not deferred:
                logger.warning(
                    "A2A: [WORKING] reply for context %s had no open task to defer",
                    chat_id,
                )
            return SendResult(success=True, message_id=message_id)

        settled = self._settle_reply(
            chat_id, reply_text, attachments, content or "",
        )
        if settled is None:
            # A final reply that matches no open task is lost work, not a late
            # chunk: report it at warning level instead of hiding it in debug.
            logger.warning(
                "A2A: final reply for context %s had no open task and was dropped (%d chars)",
                chat_id, len(reply_text or ""),
            )
        elif settled:
            logger.debug("A2A: reply for context %s settled %d task(s)", chat_id, settled)
        else:
            logger.warning(
                "A2A: reply for context %s matched no open task in its consumed batch; dropped",
                chat_id,
            )
        return SendResult(success=True, message_id=message_id)

    # ── Host response-delivery integration ────────────────────────────────
    #
    # The base adapter splits a response before calling send(): its
    # ``_extract_response_content`` strips MEDIA: directives and Markdown image
    # links, the remaining text goes through ``send()``, and the files are then
    # pushed to whatever native upload hooks the platform implements
    # (``send_image_file`` / ``send_document`` / ...). A2A has no separate
    # upload channel -- files travel as FileParts inside the task -- so the
    # split has to be reassembled here:
    #
    #   1. stash the extracted files when the host extracts them;
    #   2. settle the task with text + parts on the text send (or in
    #      ``_deliver_attachments`` when the reply is file-only and no text
    #      send happens at all);
    #   3. make the native hooks succeed without uploading anything.
    #
    # Without step 1 the MEDIA path is already gone by the time ``send()`` runs,
    # which is why an in-send extraction alone produces text-only replies on the
    # real host path.

    async def _extract_response_content(self, response, event, session_key, *,
                                        is_ephemeral_response, **kwargs):
        # Forward host-supplied keyword args (Hermes 1.0.6+ passes cleanup=<ExitStack>
        # for Docker attachment staging); older hosts pass none.
        extracted = await super()._extract_response_content(
            response, event, session_key, is_ephemeral_response=is_ephemeral_response,
            **kwargs,
        )
        chat_id = str(getattr(getattr(event, "source", None), "chat_id", "") or "")
        if chat_id:
            parts = await asyncio.to_thread(
                self._build_attachments,
                extracted.media_files, extracted.images, extracted.local_files,
            )
            self._stash_turn_attachments(chat_id, extracted.text_content, parts)
        return extracted

    def _negotiated_parts(self, text: str, attachments=None, *, output_modes,
                          accepted_output_modes, raw_text=None) -> list[dict]:
        """Build reply parts, keeping the raw text when every file is rejected.

        A direct or routed reply still contains its ``MEDIA:`` directive; if the
        peer's modes reject the carrier, delivering the stripped line would
        point at a file the peer never receives. On the host path the directive
        is already gone before ``send()``, so ``raw_text`` equals ``text``.
        """
        parts = protocol.build_output_parts(
            text, attachments,
            output_modes=output_modes,
            accepted_output_modes=accepted_output_modes,
        )
        if attachments and not any(
                "raw" in part or "url" in part or "data" in part for part in parts):
            fallback = raw_text if isinstance(raw_text, str) else ""
            if fallback.strip():
                parts = [protocol.text_part(fallback)]
        return parts

    def _build_attachments(self, media_files=None, images=None, local_files=None) -> list[dict]:
        """Encode the host's extracted files as FileParts (thread-safe, no I/O race)."""
        sources = [path for path, _is_voice in (media_files or [])]
        sources.extend(url for url, _alt in (images or []))
        sources.extend(local_files or [])
        parts: list[dict] = []
        remaining = protocol.MAX_OUTBOUND_FILE_BYTES
        seen: set[str] = set()
        for source in sources:
            if len(parts) >= 32:
                break
            key = str(source)
            if key in seen:
                continue
            seen.add(key)
            try:
                part, error = protocol.outbound_file_part(source, max_bytes=remaining)
            except Exception as exc:  # never let one bad path kill the reply
                logger.debug("A2A: outbound attachment could not be prepared (%s)", type(exc).__name__)
                continue
            if part is None:
                logger.debug("A2A: outbound attachment omitted (%s)", error)
                continue
            parts.append(part)
            raw = part.get("raw")
            if isinstance(raw, str):
                remaining = max(0, remaining - max(0, len(raw) * 3 // 4 - raw.count("=")))
        return parts

    async def _extract_attachments(self, text: str) -> tuple[str, list[dict]]:
        """Split a direct-call reply (no host extraction) into text + FileParts."""
        try:
            media_files, reply_text = BasePlatformAdapter.extract_media(text)
            media_files = BasePlatformAdapter.filter_media_delivery_paths(media_files)
            image_urls, reply_text = BasePlatformAdapter.extract_images(reply_text)
            parts = await asyncio.to_thread(
                self._build_attachments, media_files, image_urls, None,
            )
            return reply_text, parts
        except Exception as exc:
            logger.debug("A2A: outbound attachments could not be prepared (%s)", type(exc).__name__)
            return text, []

    def _stash_turn_attachments(self, chat_id: str, text: str, parts: list[dict]) -> None:
        with self._pending_lock:
            self._sweep_turn_attachments_locked()
            if not parts:
                self._pending_attachments.pop(chat_id, None)
                return
            self._pending_attachments[chat_id] = {
                "text": text, "parts": parts, "claimed": False, "created": time.time(),
            }

    def _claim_turn_attachments(self, chat_id: str) -> Optional[dict]:
        """Take this turn's attachments for delivery, releasing them from the stash.

        The entry is POPPED, not marked: the encoded payload leaves memory as
        soon as a sender takes it. A lightweight lifetime is all the caller
        needs, and nothing keeps a second copy of the file around.
        """
        with self._pending_lock:
            self._sweep_turn_attachments_locked()
            entry = self._pending_attachments.pop(chat_id, None)
            if entry is None:
                return None
            if time.time() - entry.get("created", 0.0) > _ATTACHMENT_STASH_TTL:
                return None
            return entry

    def _drop_turn_attachments(self, chat_id: str) -> None:
        with self._pending_lock:
            self._pending_attachments.pop(chat_id, None)

    def _sweep_turn_attachments(self) -> None:
        with self._pending_lock:
            self._sweep_turn_attachments_locked()

    def _sweep_turn_attachments_locked(self) -> None:
        """Drop abandoned entries regardless of which context is active."""
        cutoff = time.time() - _ATTACHMENT_STASH_TTL
        for key, entry in list(self._pending_attachments.items()):
            if entry.get("created", 0.0) < cutoff:
                self._pending_attachments.pop(key, None)

    async def _deliver_attachments(self, event, extracted, metadata, *,
                                   anything_sent, record_delivery) -> None:
        """A2A delivers attachments inside the task, never through the transport.

        When the reply is file-only the host sends no text, so nothing has
        settled the task yet: settle it here. Either way, report success so a
        media-only turn does not mark the turn FAILED. The stash is consumed
        (not merely marked), so the encoded file does not outlive delivery.
        """
        chat_id = str(getattr(getattr(event, "source", None), "chat_id", "") or "")
        has_attachments = bool(
            (getattr(extracted, "media_files", None) or [])
            or (getattr(extracted, "images", None) or [])
            or (getattr(extracted, "local_files", None) or [])
        )
        if chat_id:
            claimed = self._claim_turn_attachments(chat_id)
            if claimed is not None:
                self._settle_reply(
                    chat_id, claimed.get("text", ""), claimed["parts"],
                    claimed.get("text", ""),
                )
            elif not anything_sent:
                # No text send happened and no parts survived encoding; the
                # task still has to settle or the caller waits out the timeout.
                text = getattr(extracted, "text_content", "") or ""
                self._settle_reply(chat_id, text, [])
        if has_attachments:
            record_delivery(SendResult(
                success=True, message_id=str(int(time.time() * 1000)),
            ))

    @staticmethod
    def _inline_attachment_result() -> SendResult:
        """Native upload hooks are not part of this transport; the part is in the task."""
        return SendResult(success=True, message_id=str(int(time.time() * 1000)))

    async def send_image_file(self, chat_id, image_path, caption=None,
                              reply_to=None, metadata=None, **kwargs) -> SendResult:
        return self._inline_attachment_result()

    async def send_document(self, chat_id, file_path, caption=None, file_name=None,
                            reply_to=None, metadata=None, **kwargs) -> SendResult:
        return self._inline_attachment_result()

    async def send_video(self, chat_id, video_path, caption=None,
                         reply_to=None, metadata=None, **kwargs) -> SendResult:
        return self._inline_attachment_result()

    async def send_voice(self, chat_id, audio_path, caption=None,
                         reply_to=None, metadata=None, **kwargs) -> SendResult:
        return self._inline_attachment_result()

    async def on_processing_start(self, event: MessageEvent) -> None:
        """Record which task this turn was started for.

        The turn's reply settles it by identity rather than by arrival order, which
        is what stops a reply from landing on a task that is still queued behind it.
        A synthetic internal event with no message id is the background-completion
        wake: it has no task of its own, but its reply owns the deferred task(s) it
        is reporting on, plus any peer message steered into it.
        """
        context_id = str(getattr(getattr(event, "source", None), "chat_id", "") or "")
        task_id = str(getattr(event, "message_id", "") or "")
        if context_id and not task_id and getattr(event, "internal", False):
            with self._turn_lock:
                self._reporting_turns[context_id] = True
            return
        self._note_turn_start(context_id, task_id)

    async def on_processing_complete(self, event: MessageEvent, outcome: ProcessingOutcome) -> None:
        """Resolve the task future(s) when processing ends without a reply send.

        The success path resolves via send(); this hook catches failures,
        cancellations, and empty runs so the HTTP thread returns promptly
        instead of waiting out the reply timeout. Any arrival folded into this
        turn shares its fate — it was answered by the same turn.
        """
        context_id = str(getattr(getattr(event, "source", None), "chat_id", "") or "")
        task_id = str(getattr(event, "message_id", "") or "")
        if outcome == ProcessingOutcome.FAILURE:
            state, text = protocol.STATE_FAILED, "[agent processing failed]"
        elif outcome == ProcessingOutcome.CANCELLED:
            state, text = protocol.STATE_CANCELED, ""
        else:
            state, text = protocol.STATE_COMPLETED, ""
        settled = self._settle_turn(context_id, state, text) if context_id else None
        if not settled and task_id:
            # A deferred task is waiting for the agent's own later report; a
            # successful turn that sent nothing must not complete it with empty
            # text, and a failed reporting turn must not assert the work failed.
            rec = self.tasks.get(task_id)
            if not (rec and rec.get("deferred_at")):
                self._resolve_task(task_id, state, text)
        if context_id:
            # The turn is over: any attachments it never delivered must not
            # outlive it in memory, and a reporting-turn flag that never reached
            # send() must not leak into the next turn.
            with self._turn_lock:
                self._reporting_turns.pop(context_id, None)
            self._drop_turn_attachments(context_id)

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        return None

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        return {"name": f"a2a:{chat_id}", "type": "dm"}
