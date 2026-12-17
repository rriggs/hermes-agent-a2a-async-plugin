# A2A Async Standalone Plugin Handoff

Date: 2026-11-10
Owner: Sven
Repository: https://github.com/rriggs/hermes-agent-a2a-async-plugin.git
Workspace: /home/hermes/.hermes/profiles/sven/workspace/hermes-agent-a2a-async-plugin

## v0.7.1 host cleanup-kwarg compatibility (current, 2026-12-17)

- Branch: `fix/extract-response-cleanup-kwarg`, cut from `main` at `e69fc37` (`v0.7.0`).
  Plugin version is `0.7.1`. Also merges `fix/33-dashboard-semantic-text` (`f2847f2`, issue #33)
  so the release tree matches the dashboard dist Diamond already had deployed under 0.7.0.
- Problem: Hermes v1.0.6 (`8777a6515a6`, "fix(gateway): stage Docker attachments before sandbox
  reclaim can revoke access") added `cleanup=None` to
  `BasePlatformAdapter._extract_response_content()` and now calls it with `cleanup=<ExitStack>`
  (`gateway/platforms/base.py:4168`, call site `base.py:4289`). The plugin's override at
  `a2a_async_plugin/adapter.py:2381` accepted only `is_ephemeral_response`, so every inbound A2A
  reply on a v1.0.6 host raised
  `TypeError: A2AAdapter._extract_response_content() got an unexpected keyword argument 'cleanup'`
  after the turn completed, and the task was recorded `TASK_STATE_FAILED` / `[agent processing
  failed]`. Confirmed on hai (4 inbound tasks FAILED, 10 log errors), emerald (16 errors), and
  by a live `a2a_call` to hai.
- Fix: the override accepts `**kwargs` and forwards them to
  `super()._extract_response_content(...)`, so a host that passes `cleanup` gets it (and older
  hosts that pass nothing keep working).
- Regression test: `tests/test_outbound_parts.py::test_extract_response_content_accepts_the_host_cleanup_kwarg`
  drives the hook with `cleanup=contextlib.ExitStack()`. Pre-fix control at `e69fc37` fails the
  new test plus the two host-delivery tests with the exact TypeError; the fixed tree passes.
- Verification (worktree at `e69fc37` + this change): host suite 524 passed, 7 skipped; clean-export
  container suite 528 passed, 3 skipped (one skip is the new test gated on the host core exposing
  the `cleanup` kwarg — the container image's core predates v1.0.6); TUI delivery E2E PASS; classic
  CLI refusal E2E PASS (`refused=true`, 0 peer polls, 0 watch rows). Pre-fix control at `e69fc37`
  fails the new test plus the two host-delivery tests with the exact TypeError.
- Next: commit, tag `v0.7.1`, push, deploy to diamond (17 copies), emerald (5), hai (1), alex (1),
  and reload the a2a platform adapters (control-socket `reload-plugins`) instead of a gateway
  restart. Emerald's gateway stays untouched per operator instruction and picks 0.7.1 up on its
  next restart.

## Issue #29 dashboard (historical, shipped in v0.7.0, 2026-12-05)

- Issue: [#29](https://github.com/rriggs/hermes-agent-a2a-async-plugin/issues/29) — a read-only,
  web-first A2A activity view over local profile stores.
- Branch: `feat/29-a2a-activity-dashboard`, cut from `main` at `81fd60d` (the `v0.6.2` tag points
  at `e548d0a`). Plugin version is `0.7.0` on this branch.
- Change: `a2a_async_plugin/activity.py` is the shared read-only layer (profile discovery, overview
  counts, task list/detail, notes, conversation, inbound session lookup, active watches). Every
  connection uses `mode=ro` and `PRAGMA query_only=ON`; no HTTP client, no peer RPC. `dashboard/`
  adds the manifest, a GET-only FastAPI router under `/api/plugins/a2a-async/`, and a plain IIFE
  tab at `/a2a` with overview, tasks, a merged task timeline, and watches. Inbound traces come
  from the dashboard's existing `/api/sessions/{id}/messages` projection; an outbound task says
  the peer's reasoning and tool calls are not exported.
- Verification (tree at `90c2522`): host suite 526 passed, 4 skipped; clean-export container suite
  528 passed, 2 skipped with all three `a2a-sdk` interoperability tests, and `plugins
  validate`/`doctor` on the export. TUI delivery E2E PASS; classic CLI refusal E2E PASS
  (`refused=true`, 0 peer polls, 0 watch rows). `node --check` on the bundle.
- Browser smoke on a scratch dashboard at 1280px: the overview rendered 17 profiles, clicking a
  profile filtered to its two 24 h tasks, an outbound detail showed the REQUEST and the OUTPUT at
  the stored completion time, and an inbound detail (window `all`) rendered REQUEST, THINK, TOOL,
  and RESULT rows from the 166-message session plus a structured output part. The first click
  exposed a null-loading crash in the task summary; it is fixed and the rerun had no page errors.
- Review round 1 (Amy, `af2047f`): two high findings (profile-home containment and the
  conversation filename/containment mismatch) and six medium findings (absolute home disclosure,
  activity-only window, capped counts, watch poll eligibility, detail projections, and missing
  read-only/window test pins). Fixed in `4d0c850`; the activity suite is now 18 tests.
- Review round 2 (Amy, `9f8e0ec`): one high (the store files themselves were not containment
  checked) and two medium (the `next_poll_at=0` due-now sentinel was dropped, and the per-profile
  `LIMIT` preceded the message-aware sort). Fixed in `d99b1a9`: stores must resolve directly under
  the profile home; zero is preserved as due-now while paused/expiring watches show no poll time;
  the message key is in the SQL order before the limit. Tests now give each window timestamp its
  own fixture, cover store-file and conversation-file symlinks, the due-now and paused watch
  cases, and a limit=1 message-aware case.
- Review round 3 (Amy, `53066c1`): one medium (a symlink loop makes `Path.resolve()` raise
  `RuntimeError`, which escaped `_contained_file` and aborted every reader) and one medium (an
  expired watch could still display `due` when its stored state was active). Fixed in `90c2522`:
  resolution failures are treated as an unavailable store across store, home, and conversation
  paths, and a poll time requires an unexpired watch. Tests cover a self-referential store with a
  healthy sibling and an expired active watch; the activity suite is now 19 tests.
- Review round 4 (Amy, `b408823`): **ACCEPT**. Both round-3 findings are closed; separate probes
  confirmed a looping `a2a_tasks.db`, `state.db`, conversation file, and profile/root path are all
  isolated, and the expired-watch check agrees with `WatchStore.due()` before, at, and after
  expiry. She ran 139 targeted tests on Python 3.12 (all 19 activity tests), the read-only snapshot
  check, and the GET-only/auth probes: unauthenticated GET 401, authenticated GET 200, POST
  rejected. No new blocking findings.
- Performance after the change: overview 399 ms over 17 profiles; all-window task list 185 ms over
  2,079 rows.
- Note: the repo `.gitignore` excludes `dist/`; `dashboard/dist/*` is force-added and verified in
  the clean export.
- Next: merge PR #32 after operator approval, release 0.7.0, and deploy it. The 0.6.2 activation is
  still pending the hai/emerald/diamond gateway restarts from the earlier release.

## Issue #28 work (released in v0.6.2, 2026-12-04)

- Issue: [#28](https://github.com/rriggs/hermes-agent-a2a-async-plugin/issues/28) —
  `Task.status.timestamp` was render time, so every `tasks/get` / `tasks/list` read reported
  fresh activity for an unchanged row.
- Branch: `fix/28-status-timestamp`, cut from `ca43c8c` (`main`, `v0.6.1`). PR #30 merged at
  `4413683` and closed issue #28. The remaining rounds landed via
  [PR #31](https://github.com/rriggs/hermes-agent-a2a-async-plugin/pull/31), merged at
  `e548d0a` on 2026-12-04T03:52:53Z; `main` is `e548d0a`.
- Change: schema 12 adds `a2a_tasks.status_updated_at`. `TaskStore.create`, `set_state`,
  `complete`, and `defer` record it; `to_task()` renders it; the ownership transaction and
  `abandon()` stamp their direct SQL writes; the v11 to v12 migration backfills terminal rows
  from `completed_at` and the rest from `created_at`. Recovery coerces every lifecycle
  timestamp candidate with one bounded helper, so a text value in a REAL column falls through
  to `created_at` instead of aborting store startup. Snapshot, terminal-stream, and subscribe
  replays share `stored_status_epoch()`; when no candidate is usable the status timestamp is
  omitted rather than filled with the clock, while live transitions still stamp now. SSE replay
  of an already-terminal row carries the recorded time; live events keep the clock. Plugin
  version 0.6.2.
- Review: Amy reviewed `f8c370c` (round 1), `4413683` (round 2), `13b99e9` (round 3), and
  `6e4a3de` (round 4, ACCEPT-WITH-NOTES). Round 1 P1: a malformed legacy `completed_at`
  aborted `TaskStore` construction; fixed at `66dc5e6`. Round 2 P2: `inf` and out-of-range
  legacy timestamps were selected ahead of a valid `created_at`, so the render fell back to the
  clock on every read; fixed at `d2be900`. Round 3 P2: `SubscribeToTask` and an already-terminal
  `message/stream` still stamped the clock when no stored time was usable; fixed at `2674026`
  with a regression covering the snapshot and subscribe replay. Round 4 confirmed the replay
  surfaces agree and closed the P2; its only note was descriptive: the completed push is a live
  completion path (it passes `status_updated_at` to `build_task`, which coerces or omits an
  unusable value but does not fall back to `created_at`), so it is not a replay surface.
- Verification (tree at `e548d0a`): post-merge host suite 508 passed, 3 skipped. Pre-merge at
  `2674026`: host suite 508 passed, 3 skipped; clean-export container suite 509 passed, 2
  skipped with all three `a2a-sdk` interoperability tests; TUI delivery E2E PASS; classic CLI
  refusal E2E PASS (`refused=true`, 0 peer polls, 0 watch rows). Migration probe on a copy of
  the live `sven` store (153 rows): user_version 11 to 12, `status_updated_at` added, completed
  rows backfilled from `completed_at`, and the rendered timestamp identical across reads one
  second apart.
- Next: released. `v0.6.2` is tagged on `e548d0a`; `main` is `81fd60d` with the post-merge docs.
  All 23 copies (17 diamond, 5 emerald, 1 hai) are staged at 0.6.2 and validate; the gateways still
  report 0.6.1 until their restarts land. Alex was offline and is not part of the 23.

## Released state: v0.6.1 (2026-11-12)

The standalone plugin provides the inbound asynchronous A2A gateway adapter, durable protocol/task
state, security helpers, and outbound synchronous/asynchronous client tools.

Current state:

- `main` is `ca43c8c`, one test-only commit after the merge commit of PR
  [#27](https://github.com/rriggs/hermes-agent-a2a-async-plugin/pull/27) (`9386c87`) on top of PR
  #26. The annotated tag `v0.6.1` names that tip.
- `v0.6.1` is 0.6.0 plus a stable non-terminal status-message id (schema stays 11). It fixes Nic's
  duplicate-progress finding: a non-terminal status message was rebuilt on every `GetTask` with a
  fresh UUID, so a watch re-delivered the same progress note on every poll. `build_task()` and
  `status_update()` now derive a stable, content-based `messageId`. PR #27 is merged; the reviewed
  head was `7faf2b1` (ACCEPT).
- 0.6.0 was deployed to 23 copies across four hosts: 16 on diamond (default + 15 profiles), one on
  hai, five on emerald (nic plus dave/kevin/phil/stuart), one on alex. Hai and Nic are live at
  0.6.0/schema 11. Diamond and Alex are staged and still run 0.5.1 until their gateways restart.
  0.6.1 replaces the same 23 copies; no schema change.
- Follow-up drafts, not filed:
  `docs/issue-drafts/2026-11-12-a2a-input-required-no-terminal-path.md` and
  `docs/issue-drafts/2026-11-12-a2a-duplicate-deferred-progress.md`. Issues #25, #21, #20, #14 and
  earlier are closed.
- Verification for the 0.6.1 tree including the promoted review probes: host suite 494 passed,
  3 skipped; clean-export container suite 495 passed, 2 skipped with all three `a2a-sdk`
  interoperability tests; TUI delivery and classic CLI refusal E2Es PASS (2026-11-12).

The plugin manifest declares:

- name: `a2a-async`
- version: `0.6.1` (0.6.0 plus the stable non-terminal status-message id; schema stays 11)
- kind: `platform`
- requires Hermes: `>=0.22.2`
- thirteen tools in the shared `a2a` toolset

## PR #19 review round 2 (2026-11-10)

Amy's request-changes review at `53df155` carried two reproduced findings. Both are fixed here:

- **P1 body-slot starvation.** Every POST charged one of two global body-read admission slots
  before reading. Two clients that sent `Content-Length` and stalled held both slots forever, and
  a complete `GetTask` waited five seconds for a slot and then got HTTP 429. Fix: a slot is charged
  only for declared bodies over `256` KiB, and `_read_body()` enforces a 30-second wall-clock
  deadline (not a per-read timeout, so a drip feed cannot extend it). A timeout answers `408` and
  closes the connection. See `a2a_async_plugin/adapter.py` (`_BODY_SLOT_MIN_BYTES`,
  `_BODY_READ_TIMEOUT`, `_read_body`).
- **P2 attachment path truncated out of `a2a_get_task`.** The tool sliced the concatenated
  extraction at 2,000/4,000 characters, so a long TextPart ahead of a FilePart dropped the path of
  a file that had already been written to disk. Fix: `protocol.extract_text(..., max_chars=)`
  budgets prose separately from file locator lines, which are always rendered (bounded at 20,000
  characters with an explicit omission marker). The tool passes its existing 2,000/4,000 budgets
  through instead of slicing the result.

Also fixed in this round: `tests/recovery/test_caller_restart.py` hardcoded the operator workspace
path for the worker's `sys.path`, so in any linked worktree the recovery worker imported a
different tree (and wrote a schema-8 DB that this branch then refused to open). It now uses
`PLUGIN_REPO` / `HERMES_TREE` from `tests/recovery/conftest.py`.

### Round 3 (same day): the deadline did not survive a drip feed

Amy's re-review at `66bf09b` retired both original findings and found one new P2: the absolute body
deadline was enforced only between buffered reads. `rfile.read(64 KiB)` issues as many underlying
socket reads as it needs, each restarting the idle timeout, so a peer sending one byte every 50 ms
kept a large-body permit past the budget (reproduced here: no response after 0.9 s on a 0.25 s
budget, one permit still held). `_read_body()` now uses `read1`, which performs at most one raw
read, and recomputes the remaining absolute deadline before every read. Regression:
`test_drip_fed_body_still_hits_the_deadline_while_the_drip_continues` asserts the 408 and the
returned permit while the drip is still running; it fails at `66bf09b` with
`no 408 after 0.800s with a 0.25s body deadline; drips=15, free_slots=1`.

Verification of this round (worktree `fix/issue-13-inbound-file-parts`; round 2 ran uncommitted at
`66bf09b`, round 3 at `cc6a408`):

- Host suite: 389 passed, 3 skipped with the `tests/interoperability/.venv-sdk` venv present; a
  clean checkout without that venv is 386 passed, 6 skipped. The three remaining skips are the
  live-peer gates (`A2A_LIVE_PEER_PROFILE` unset by design) and the runtime-registration test,
  whose `HERMES_TREE/.venv/bin/hermes` path does not exist in this core checkout.
- Clean-export container suite at `cc6a408` (Podman, disposable home, loopback peer): 387 passed,
  5 skipped; `plugins validate` passed, `plugins doctor` reported 13 tools / 3 hooks with only the
  expected warnings.
- Amy's nine independent controls, run unchanged against the clean export at `/review/plugin`:
  9 passed (her drip control was the one failure she reported at `66bf09b`).
- TUI delivery E2E: PASS (`delivered: true`, watch `complete`, publication published, two status
  notifications).
- Classic CLI refusal E2E: PASS (`refused: true`, `peer_polls: 0`, `watch_rows: 0`).
- New regression tests fail on the tree they were written against and pass on this head:
  `test_stalled_attachment_bodies_do_not_starve_a_small_jsonrpc_request` reproduces the 429 on
  `53df155`, `test_incomplete_request_body_times_out_and_frees_the_slot`,
  `test_long_text_part_does_not_truncate_the_file_locator`, and
  `test_extract_text_budget_keeps_every_file_locator` fail on `53df155`;
  `test_drip_fed_body_still_hits_the_deadline_while_the_drip_continues` fails on `66bf09b`.

- Issue #14: `fix/issue-14-outbound-parts` is rebased onto `1f715d3` and is being gated now. The
  branch is local only, not pushed. It adds outbound `DataPart`/`FilePart` emission, the
  `reply_parts` store column (schema 8), and the configurable output modes documented below.
- Issue #21: open bug for duplicate completion text in history and artifact.

## Recent Agent Card identity fix

In a multiplexed gateway, `os.environ` can contain the default profile's bridged values. The adapter now resolves Agent Card identity in this order:

1. Scoped `A2A_AGENT_NAME` when running in a multiplexed profile scope
2. Unscoped `A2A_AGENT_NAME` for older/single-profile deployments
3. `platforms.a2a.extra.agent_name` from profile configuration
4. `hermes-<hostname>` fallback

The scoped lookup logs a warning if profile-scope resolution fails instead of failing silently.

Recommended per-profile configuration:

```yaml
platforms:
  a2a:
    extra:
      agent_name: kevin
      port: 9902
```

The code and tests cover scoped precedence, unscoped environment fallback, config fallback, and hostname fallback. The README documents the configuration surface.

## Inbound attachments (Issue #13)

Inbound A2A `FilePart` payloads are materialized beneath the active profile's `a2a_files` inbox and
rendered to the agent as task-scoped paths. Files are mode `0600`, task directories are mode `0700`,
raw payloads default to a 20 MiB per-file limit, and terminal inboxes default to a seven-day TTL.
URL parts are fetched only from globally routable HTTP(S) addresses with DNS-pinned connections,
redirect validation, no environment proxy, and the same byte limit. The Agent Card advertises
`text/plain` plus the active inbound media allowlist. JSON-RPC requests and peer responses have a
32 MiB body cap; at most two large (> `256` KiB) bodies are ingested concurrently, and every body
must complete within 30 seconds or the adapter answers `408` (see review round 2 above).

Configuration: `A2A_FILES_DIR`, `A2A_MAX_INBOUND_FILE_MB`,
`A2A_INBOUND_FILE_MEDIA_TYPES`, and `A2A_INBOUND_FILE_TTL_DAYS`. This shipped on `main` in PR #19
(merged 2026-11-10 as `7663468`) after Amy approved `d171435`; the two round-2 findings (stalled
bodies starving small requests, attachment paths truncated from listings) are fixed there and
covered by regressions.

## Outbound content parts (Issue #14)

The outbound path can return structured JSON as a `DataPart` and generated files as `FilePart`s.
Agent Cards default to `text/plain` and `application/json`, with text first; `a2a.output_modes`
configures global output modes and `a2a.skill_output_modes` configures per-toolset modes. Because
SendMessage does not name a selected skill, the dispatch path uses the union of the global and
per-toolset modes. A peer's `acceptedOutputModes` still gates each non-text part; if omitted, the
reply remains text-only for compatibility.

Local file parts are restricted to regular non-symlink files and a 20 MiB aggregate raw-byte cap per
reply. Safe public HTTP(S) URLs are carried as URL file parts. Terminal reply parts are stored in
`TaskStore.reply_parts` (schema version 8), returned only as the completed task's artifact, and
preserved across restarts. A completed task's result is never a status Message (A2A 1.0 §3.7);
status messages carry progress, clarification, and failure reasons only.

Attachments are assembled at the host delivery boundary, not inside `send()`. The base adapter's
`_extract_response_content()` strips `MEDIA:` directives and image links before the text send, so
the adapter overrides it to stash the extracted files, settles the task with text plus parts on the
send (or in `_deliver_attachments` for a file-only reply, where no text send happens at all), and
makes the native upload hooks return success because A2A carries files inside the task. A send
removes the entry from the stash as it takes it, so the encoded payload does not outlive delivery;
a turn that ends without delivering drops its entry, and the watchdog sweeps anything older than
120 seconds independently of the originating context.

Configuration example:

```yaml
a2a:
  output_modes: [text/plain, application/json, image/png]
  skill_output_modes:
    image: [text/plain, image/png]
```

Issues #14 and #20 shipped together in PR [#23](https://github.com/rriggs/hermes-agent-a2a-async-plugin/pull/23),
merged 2026-11-10 as `45e6b64` and tagged `v0.5.0`. Amy approved `7e412d0` after two repair rounds
(one P1 and four P2s, all reproduced and fixed on the branch). The tag is the release marker for
the schema-7 to 8 migration: an older plugin cannot open a v8 database, so deployments must move
forward, not back.

### PR #23 review round (2026-11-10)

- **P1 file emission was disconnected from host delivery.** Attachments were extracted only inside
  `send()`, but the host strips `MEDIA:` first and then calls the native upload hooks, so a real
  turn produced a text-only task and logged `send_image_file fallback`. Fixed at the boundary:
  `_extract_response_content` override (+ stash), settlement on the text send, `_deliver_attachments`
  for file-only replies, native hooks as success no-ops.
- **P2 omitted `acceptedOutputModes` still allowed a raw FilePart.** A `text/plain` attachment
  matched the legacy MIME list. Missing preferences now mean the text-carrier contract: no file
  parts at all.
- **P2 routed profiles bypassed negotiation.** `_prepare_task` returned the forwarded reply before
  capturing modes or building parts. The non-local path now negotiates, persists `reply_parts`, and
  returns the stored task.

All four of Amy's probes (three findings plus her non-blocking MEDIA-retention diagnostic) pass on
the fixed tree. The new regressions fail on `434f178` with the exact defects, verified in a detached
worktree.

### PR #23 review round 2 (`88120f9`)

Two P2s, no P1:

- **Routed profiles never emitted a FilePart.** The forwarded reply went straight into
  `build_output_parts()` without splitting its `MEDIA` carriers, so an advertised image mode still
  produced text with a path. The non-local path now extracts and encodes attachments with the same
  limits and validation as local replies, and the legacy fallback keeps the raw directive when the
  peer does not accept the carrier. Regressions cover accepted and rejected file modes on that
  route.
- **The attachment stash retained encoded payloads after delivery.** A claim marked the entry
  instead of removing it, the early return skipped the TTL, and only another extraction for the
  same context could clear it, so each completed turn kept a full base64 copy. A claim now pops the
  entry, turn completion drops it, and the watchdog sweeps expired entries regardless of context.
  Regressions cover delivered, file-only, failed, and abandoned-expired turns.

## SubscribeToTask output parts (Issue #20)

Issue [#20](https://github.com/rriggs/hermes-agent-a2a-async-plugin/issues/20) tracks a gap exposed
by #14: `_rpc_tasks_subscribe()` waited for the task state and reply, then called
`_emit_terminal()` without the persisted `reply_parts`, so a completed task subscribed through SSE
emitted a text-only status message instead of its stored `DataPart` or `FilePart` artifact.
`tasks/get` already rendered those parts.

Fixed in PR #23, since it is the same surface: the subscribe path re-reads the row after the
watcher resolves and passes its parts to `_emit_terminal`, and the already-terminal branch of
`message/stream` now renders the parts carried by the terminal task instead of re-extracting text.
Four regressions cover already-terminal and live subscriptions with both a `DataPart` and a
`FilePart`; all four fail on `87b9ae8`.

## Duplicate completion text (Issue #21)

Issue [#21](https://github.com/rriggs/hermes-agent-a2a-async-plugin/issues/21) reported the final
answer arriving twice: once as a progress note and once as a result. Two distinct mechanisms
produced it, and both are fixed.

**Emitter (our side).** `protocol.build_task()` put the reply parts in `status.message` AND cloned
them into `artifacts[0]`, so every completed task exposed its output twice on the wire. A2A 1.0
§3.7 says messages are not the output channel: "Messages SHOULD NOT be used to deliver task
outputs. Results SHOULD BE returned using Artifacts associated with a Task." A completed task now
carries its parts only in the artifact; `status_update()` refuses text for `COMPLETED`;
`_emit_terminal()` always emits the output as an artifact (falling back to a text part) with a
state-only status event; and a completed push notification carries `{"task": ...}` instead of a
status message with the answer. Non-completed states keep their status message: a clarification
request or a failure reason is communication, not output.

**Receiver (peer side).** A peer may still repeat its final text in history or `status.message`
and in the result artifact, which is a SHOULD violation a client must tolerate.
`OwnershipStore.record_messages()` and `reconcile_observation()` coalesce exact-text duplicates
within one task in the same transaction that records them. The duplicate half is marked
`suppressed_at` (schema 9), which is deliberately NOT `delivered_at`: suppression retires a row
from delivery without claiming the host accepted it. When both are pending the Message is
suppressed and the artifact stays queued, so a refused artifact survives re-observation and is
delivered when the host recovers (review round 3, P1). Suppression is scoped to the delivery
session: only an acknowledgement from the session being recorded counts, so a previous owner's
delivered history cannot swallow the adopter's never-delivered result (round 4, P1). Coalescing
runs only at the terminal observation, because a working artifact is mutable and unpublished;
suppressing progress against it loses text the final revision no longer repeats (round 4, P2).
The sweep/adoption path shares the coalescer, so a reconciled backlog delivers one copy rather
than two (round 4, P2). Suppression records the session whose delivery justified it
(`suppressed_for_session`, schema 10) and distinguishes it from representation-level
suppression, which has no session. On `acquire` and `transfer_many`, suppression justified by
another session is cleared inside the ownership transaction, so adoption and backlog replay
before any poll receive a body that was never delivered (round 5, P1); canonical duplicate
suppression stays in force so adoption cannot resurrect a progress copy beside its artifact.
Suppressed rows are excluded from `queued()`, from `publish_if_owned`, and from the outbox
flush, which retires any pre-enqueued copy. Distinct text, other tasks, and other sessions'
tasks are untouched.

The receiver half also covers our own older emitters and any peer that violates §3.7. Tests assert
the host-accepted injection count through the real watch path, the blocking `a2a_await` return
value, and the store's undelivered rows; the pre-fix tree fails twelve of them, including the
blocking duplicate rendered as `[queued progress] ...` followed by the same text as the result.
Review round 3 added the refusal case: the host refuses the artifact, the payload is observed
again, and the result must still be queued and delivered on recovery. That regression fails on
`d47afe4`, where suppression had consumed the undelivered answer. Review round 4 added three
boundaries: ownership transfer must not let the old owner's acknowledgement suppress the adopter's
result, a working artifact must not permanently suppress progress, and reconciliation must coalesce
so adoption delivers one copy. All six fail on `d844152`. Review round 5 added the remaining
timing boundary: suppression created by A's delivered history must be reevaluated when B adopts
after the terminal observation. The adoption/transfer regressions fail on `ff26fa5` with the
adopter receiving zero messages.

Gates on the fixed tree: host **454 passed, 3 skipped**; container **455 passed, 2 skipped** with
all three `a2a-sdk` interoperability tests; TUI delivery and classic CLI refusal E2Es PASS;
validate/doctor PASS (13 tools, 3 hooks). Plugin version is `0.5.1`, task schema is 10.

## Verification at merge (2026-11-10)

Tested on the branch head `7e412d0`, merged as `45e6b64`:

- Host `pytest tests -q -p no:cacheprovider`: **426 passed, 3 skipped** (the three live-peer gates;
  the SDK venv exists in this checkout, so the interoperability module ran).
- Clean-export container suite (`e2e/container/run-suite.sh`): **427 passed, 2 skipped**; the three
  `a2a-sdk` interoperability tests ran and passed.
- TUI delivery E2E: PASS; watch complete, result published.
- Classic CLI refusal E2E: PASS; `refused=true`, `peer_polls=0`, `watch_rows=0`.
- `plugins validate` / `plugins doctor`: passed inside the container gate (13 tools, 3 hooks).
- `git diff --check`: clean.

Amy's independent review of `7e412d0` reproduced the same numbers (427 passed, 2 live-peer skips;
3 interoperability tests; 39 probe and outbound-parts tests) and confirmed the pre-fix control at
`88120f9` fails exactly the five intended cases.

Regressions added in this round, each proven to fail on the pre-fix tree:
`test_host_response_delivery_attaches_the_media_file` and
`test_host_response_delivery_of_a_file_only_reply_settles_the_task` drive the inherited
`_process_message_background` pipeline (not a direct `send()`), `test_missing_output_preferences_keep_the_legacy_text_carrier`
uses a `text/plain` file part, and `test_forwarded_agent_honors_advertised_json` goes through
`_rpc_message_send` with a non-local agent. The stream regression still fails when
`_rpc_message_stream` drops `parts=parts`. For #20,
`test_subscribe_already_terminal_emits_the_persisted_parts` and
`test_subscribe_live_completion_emits_the_persisted_parts` are parametrized over `DataPart` and
`FilePart` and all four cases fail on `87b9ae8`. For the second delta,
`test_routed_profile_file_reply_returns_a_file_part` and the four stash-lifetime regressions
(delivered, file-only, failed turn, abandoned-expired) fail on `88120f9`.

Push payloads remain text-only; that is out of scope for #14/#20.

## Architecture

The root `__init__.py` is the directory-plugin entry point. It registers:

- all thirteen outbound/client tools under `toolset="a2a"`
- the inbound platform named `a2a`
- the `A2AAdapter` HTTP server through `ctx.register_platform`

Implementation package:

- `a2a_async_plugin/adapter.py` -- inbound HTTP server, Agent Card, inbound/outbound part handling, JSON-RPC dispatch, SSE, task lifecycle, push notification handling, watchdog/recovery behavior
- `a2a_async_plugin/protocol.py` -- A2A protocol and MIME negotiation helpers, SQLite `TaskStore`, task state, persistence, listing, recovery, metrics
- `a2a_async_plugin/security.py` -- authentication, bind safety, redaction, injection filtering, audit, push signing
- `a2a_async_plugin/tools.py` -- all thirteen client tool schemas and handlers

The plugin must be the sole inbound A2A platform owner. Do not run a duplicate bundled inbound A2A adapter alongside it. Synchronous and asynchronous tools remain in the single shared `a2a` toolset.

## Historical verification (2026-09)

Local verification using the Hermes source tree and virtualenv:

```text
PYTHONPATH=/home/hermes/.hermes/hermes-agent \
/home/hermes/.hermes/hermes-agent/.venv/bin/python -m pytest -q

7 passed
```

Also verified:

- Python compilation of plugin modules
- `git diff --check`
- direct external-loader registration
- ten tools register under `a2a`
- inbound platform registers as `a2a`
- Amy review of commits `7a354d8` and `61a95e3`: ship with changes, no blockers

Amy's findings were addressed in separate commits:

- `e5b58ad` -- avoid replacing process environment in tests
- `4c336cf` -- preserve scoped Agent Card name precedence and test resolution branches
- `b9ba581` -- cover hostname fallback
- `9be1215` -- document configured Agent Card names
- `a4d68e8` -- log scoped Agent Card name resolution errors

## Emerald deployment

The updated plugin was deployed to Emerald (`openclaw@10.100.0.3`) in all five profile plugin directories:

- `~/.hermes/plugins/a2a-async`
- `~/.hermes/profiles/kevin/plugins/a2a-async`
- `~/.hermes/profiles/stuart/plugins/a2a-async`
- `~/.hermes/profiles/dave/plugins/a2a-async`
- `~/.hermes/profiles/phil/plugins/a2a-async`

Emerald plugin validation passed. The multiplexed user gateway was restarted and verified active. Profile Agent Card names were configured as:

- default: `hermes-emerald`
- Kevin: `kevin`
- Stuart: `stuart`
- Dave: `dave`
- Phil: `phil`

Configured ports remain 9901 through 9905 respectively.

## Previously verified Alex results

Doctor against the deployed standalone plugin passed:

```text
Plugin Doctor: /Users/rob/.hermes/plugins/a2a-async
  manifest: a2a-async 0.1.6 (platform)
  OK: runtime discovery, manifest parsing, import, and registration passed
  registrations: 10 tool(s), 0 hook(s)
```

The default Alex gateway verified through the native A2A path:

- asynchronous submission
- immediate working task acceptance
- background completion
- `a2a_get_task`
- durable `a2a_list`
- cancellation
- context continuity and steering with distinct task IDs
- invalid bearer authentication rejection with HTTP 401
- Agent Card and shared ten-tool capability advertisement

An isolated temporary Alex profile also verified direct authenticated SSE streaming, including submitted, working, artifact, completed, and terminal events.

## Acceptance priorities

Rob's acceptance priorities, in approximate order, are:

1. Reliability, especially restart resilience, durable recovery, and reconciliation.
2. Compatibility with Hermes' existing A2A implementation.
3. Interoperability with at least one external implementation, preferably the official Python SDK/reference implementation.
4. Conformance with the A2A specification, with pragmatic flexibility where the protocol version or SDK transition requires it.

HMAC push signing is intentionally out of scope. The deployment does not cross trust boundaries, and A2A does not require HMAC for push callbacks.

## Open items

These are still open and should be addressed against the acceptance priorities above before calling the plugin production-complete:

1. Run restart/recovery and remote-state reconciliation in a temporary secondary profile. Preserve a durable nonterminal task, restart only the temporary gateway, then verify `tasks/get`, `tasks/list`, orphan handling, and reconciliation.
2. Verify compatibility with Hermes' existing synchronous A2A implementation and shared `a2a` toolset, including mixed synchronous/asynchronous operation in one gateway.
3. Run an interoperability test against the official Python A2A SDK/reference implementation, covering Agent Card discovery, message send, task polling, streaming where supported, and push notification delivery where practical.
4. Perform a focused A2A specification conformance review for the supported v1.0-shaped and legacy-compatible methods and payloads.
5. Expand the repository test suite beyond the current seven tests. Add focused adapter, security, TaskStore, SSE, push, restart/recovery, and loader-boundary coverage.
6. Investigate or document the `hermes plugins validate` / `hermes_state_ids` discrepancy observed on Alex. Doctor passed, but validation previously failed in an environment whose capability subprocess could not import `hermes_state_ids`.
7. Re-run validation against a clean tagged checkout and create a release tag only after the acceptance tests pass.
8. Re-run the full Hermes-side plugin Doctor and deployment checks after any release/tag operation.

The plugin is usable and deployed, but it is not yet production-complete because restart/recovery, Hermes compatibility, external interoperability, expanded acceptance coverage, and clean tagged-checkout verification remain incomplete.

## Phase 5: Hermes compatibility and external interoperability

Status: complete (Tasks 11 and 12 from
`docs/restart-session-resilience-plan.md`).

Pytest: `103 passed, 2 skipped` from a clean checkout run
(`PYTHONPATH=/home/hermes/.hermes/hermes-agent
/home/hermes/.hermes/hermes-agent/.venv/bin/python -m pytest -q`).
The 2 skips are the live-peer (c) tests — those tests are **opt-in**
through an explicit gate: set `A2A_LIVE_PEER_PROFILE` to a usable
profile home and the conftest forwards that profile's identity (and,
optionally, a token from `tests/integration/.a2a_live_token` or the
operator's own `A2A_BEARER_TOKEN`). On hosts without the gate the
tests skip cleanly with the plan's "skip if the peer probe is
unreachable or not authed" guard. The gate exists so the suite can
never silently adopt an ambient profile's peer configuration
(review finding, Amy, 2026-10-03, area B).

### Task 11 — Mixed Hermes A2A compatibility (`tests/integration/test_hermes_compatibility.py`)

* **(a) Registration / mix test, in-process, hermetic env (NOTES #12).**
  Three tests:
  - `test_registration_records_exactly_ten_a2a_tools_and_one_platform`:
    loads the repo-root plugin the way `tests/test_plugin.py` does
    (importlib against `__init__.py`), calls `register(ctx)` against
    a hermetic `HERMES_HOME`, and asserts the ten tools
    `a2a_discover / a2a_call / a2a_list / a2a_history / a2a_orchestrate
    / a2a_submit / a2a_get_task / a2a_await / a2a_cancel / a2a_steer`
    are all registered under `toolset='a2a'` with zero duplicate
    names, and the inbound platform named `'a2a'` is registered
    exactly once via `ctx.register_platform`.
  - `test_both_send_message_shapes_through_single_owner`: builds the
    adapter in-process (the same `_gateway_launcher.py` construction
    the Phase 1 harness uses), binds it on a loopback port, and
    asserts BOTH `SendMessage` shapes — synchronous (no
    `returnImmediately`, blocking) and asynchronous
    (`configuration.returnImmediately=true`, immediate
    `TASK_STATE_WORKING`) — produce valid JSON-RPC responses through
    the SAME adapter. This is the "both call shapes through one
    owner" mixed-mode proof.
* **(b) Real installation check, `hermes plugins list --json`.**
  `test_real_runtime_registration_via_hermes_plugins_list` runs
  `/home/hermes/.hermes/hermes-agent/.venv/bin/hermes plugins list
  --json` and asserts the a2a-async row has `status="enabled"` and
  `source="user"`, and that the description references the shared
  `a2a` toolset. Recorded row (current pinned HEAD):
  - name: `a2a-async`
  - status: `enabled`
  - version: `0.1.6`
  - source: `user`
  - description: `"Complete asynchronous A2A client and inbound
    gateway contributed to the shared a2a toolset."`
  The full ten-tool list assertion lives in (a); (b) only confirms
  the runtime is wired up. The skip-if-runtime-unavailable guard
  honours the plan's "never fail because the runtime is absent, but
  DO fail on a present runtime missing the registration" rule.
* **(c) Real peer loop, live evidence, plugin client → dev-a.**
  `test_real_peer_sync_via_a2a_call` and
  `test_real_peer_async_via_a2a_submit_then_get_task` drive the
  plugin's own outbound client (`a2a_call`, `a2a_submit`,
  `a2a_get_task`) at dev-a (a real Hermes agent on this host that
  runs the SAME async plugin as its inbound adapter). Skip guard
  (profile gate + TCP probe + auth check) prevents 401s and
  connect-refused from failing the run, and prevents silent
  adoption of an ambient profile (see the Phase 5 section above
  for the `A2A_LIVE_PEER_PROFILE` gate). When the gate is open and
  a token is present (drop it into `tests/integration/.a2a_live_token`
  — excluded from version control — or export `A2A_BEARER_TOKEN`
  yourself), the tests pass and record the exact task id, state, and
  timing in the test log.

#### Scope correction rationale

Task 11's plan wording ("standalone async plugin alongside Hermes'
existing synchronous A2A implementation in one gateway") predates
the fleet cutover — the standalone plugin is now the SOLE inbound
A2A platform owner (HANDOFF.md constraint: never two inbound
adapters). Therefore "mixed operation" means: ONE adapter owning
inbound, with BOTH synchronous-style calls AND async task-based
calls working through it, and the shared `a2a` toolset registering
all tools without duplicates. The test in (a) exercises exactly
this shape — the adapter handles both `SendMessage` call shapes
through one owner; the toolset registration is a single, deduped
list of ten tools. The plan's "Do not attempt to install or run a
second bundled inbound adapter" instruction was honoured — there
is no second adapter under test, just the one inbound owner with
both call shapes.

### Task 12 — Official Python A2A SDK interoperability (`tests/interoperability/`)

* **SDK version pinned: `a2a-sdk==1.1.2`** (the latest 1.1.x at
  acceptance time; install command in `setup_sdk_env.sh` is
  `a2a-sdk[http-server]==1.1.2`). Pinned in two places —
  `setup_sdk_env.sh::SDK_VERSION` and
  `test_a2a_python_sdk.py::SDK_VERSION` — and asserted at runtime
  via the `sdk_version` fixture. The venv is gitignored at
  `tests/interoperability/.venv-sdk/`; the setup script refuses to
  install outside that directory unless `SDK_VENV_DIR` names an
  absolute target, which is how a read-only checkout (the container
  suite) builds it; the test follows `A2A_SDK_VENV`. We never install
  the SDK into the Hermes runtime `.venv` per the HANDOFF.md constraint.
* **Setup script** (`setup_sdk_env.sh`): builds
  `tests/interoperability/.venv-sdk/` with `a2a-sdk[http-server]==1.1.2`
  + `uvicorn` + `httpx`. Strips the leaky
  `/home/hermes/.hermes/installs/` Python from `PYTHONPATH` before
  each `pip` invocation (a quirk of subagent execution: the
  subagent's `PYTHONPATH` can carry a Python 3.14 venv that breaks
  the SDK's `pydantic_core` ABI on a Python 3.13 venv). Idempotent
  on re-run; a venv whose pin matches the README is a no-op.
* **SDK server helper** (`sdk_echo_server.py`): a minimal
  a2a-sdk v1.0-compliant echo server (Starlette + uvicorn, stdlib
  + a2a-sdk only) that serves the v1.0 Agent Card at
  `/.well-known/agent-card.json` and `SendMessage` /
  `message/stream` over JSON-RPC. Spawned as a real subprocess by
  the test fixture.
* **Tests** (`test_a2a_python_sdk.py`):
  - `test_sdk_client_to_plugin_v1_method`: SDK client →
    plugin server using the v1.0 `SendMessage` method
    (PascalCase, A2A v1.0 §5.3/§9.4). The SDK's
    `JsonRpcTransport` emits the v1.0 method; the plugin's
    `A2ARequestHandler.do_POST` recognises it (v1_response=True)
    and returns the v1.0 envelope (`{ task | message }` oneof).
    Both sides parse without falling back to legacy shapes.
  - `test_sdk_client_to_plugin_legacy_method`: SDK client →
    plugin server using the legacy `message/send` method
    (snake_case, pre-1.0). Driven at the wire level with raw
    `httpx` because the SDK's high-level client always emits
    v1.0 `SendMessage` when the card advertises a v1.0
    supportedInterfaces entry; the legacy alias is reachable
    only at the JSON-RPC envelope level. Asserts the response is
    a bare Task payload (NOT a v1.0 envelope) per
    `adapter._method_info`'s v1.0/legacy discrimination.
  - `test_plugin_client_to_sdk_send_then_get`: plugin client →
    SDK server. Drives the plugin's outbound client engine
    (`a2a_async_plugin.tools._send_task` for sync,
    `a2a_async_plugin.tools._rpc_request` for the raw JSON-RPC
    paths used by `a2a_submit` / `a2a_get_task` / `a2a_cancel`)
    at the SDK echo server. Asserts: synchronous `_send_task`
    round-trip with on-disk conversation persistence intact;
    `SendMessage` returns a Task with non-empty id and
    contextId; `GetTask` returns the task in
    `TASK_STATE_COMPLETED` with the echo artifact in
    `artifacts[].parts[].text` (proves the plugin client parses
    the SDK's response shape correctly); `ListTasks` includes
    the task we just submitted; `CancelTask` on an
    already-terminal task surfaces as a valid protocol response
    (either a `result` or a JSON-RPC error with code `-32002`
    `TaskNotCancelable` — the test asserts either form; it does
    NOT hang).
* **Skip path:** when `tests/interoperability/.venv-sdk/` is
  absent, the whole module SKIPs with a clear message pointing at
  `setup_sdk_env.sh` (or `A2A_SDK_VENV`). Enforced in two places: `pytest_collection_modifyitems`
  (per-item marker) and module-scope fixtures
  (`sdk_version`, `plugin_gateway`, `sdk_echo_server`) call
  `pytest.skip(...)` themselves as a belt-and-braces.
* **Container gate:** `e2e/container/run-suite.sh` builds the venv at
  `/data/sdk-venv`, exports `A2A_SDK_VENV`, and fails the run unless
  `pytest tests/interoperability` reports `3 passed`, so the three
  compatibility tests cannot silently skip in CI-style runs. Writable
  scratch for the gateway profile and generated SDK sub-scripts is
  controlled by `A2A_INTEROP_WORK_DIR` (default: the repository, which
  is what the host runs use).
* **Per-test venv python invocation:** the SDK sub-scripts
  (test 1 and test 2) run under
  `/home/hermes/.hermes/profiles/sven/workspace/hermes-agent-a2a-async-plugin/tests/interoperability/.venv-sdk/bin/python`
  — the path printed by `setup_sdk_env.sh`.
* **What was intentionally not done (recorded in
  `tests/interoperability/README.md`):** streaming (SSE) is
  exercised implicitly through the v1.0 `SendMessage` and
  `message/stream` JSON-RPC routes but the SDK's async SSE
  consumer is not run as a separate test; `SubscribeToTask` and
  the four push-notification config operations are not exercised
  in this round (long-lived SSE consumer + extended-card path);
  gRPC is out of scope (the plugin's adapter is JSON-RPC over
  HTTP only). All three are tracked for Phase 6 (Task 13
  conformance).

### Traceability (per `docs/restart-recovery-contract.md` §9)

| Method name | v1.0 / Legacy | Response envelope | Plugin source | SDK transport |
|-------------|---------------|-------------------|---------------|---------------|
| `SendMessage` | v1.0 | `{ task \| message }` (oneof) | `adapter._rpc_message_send(..., v1_response=True)` | `JsonRpcTransport.send_message` (test 1) |
| `message/send` | legacy | bare Task | `adapter._rpc_message_send(..., v1_response=False)` | raw `httpx` (test 2) |
| `GetTask` | v1.0 | bare Task | `adapter._rpc_tasks_get` | plugin client (test 3) |
| `ListTasks` | v1.0 | `{ tasks, nextPageToken, pageSize, totalSize }` | `adapter._rpc_tasks_list` | plugin client (test 3) |
| `CancelTask` | v1.0 | bare Task or `-32002` | `adapter._rpc_tasks_cancel` | plugin client (test 3) |
| `message/stream` | legacy | SSE | `adapter._rpc_message_stream` | not exercised in this round |
| `SubscribeToTask` | v1.0 | SSE | `adapter._rpc_tasks_subscribe` | not exercised in this round |
| `tasks/pushNotificationConfig/*` | mixed | per v1.0 §5.3 | `adapter._rpc_push_config_*` | not exercised in this round |

## Known gap: cancellation does not stop execution

Cancellation is spec-compliant but best-effort in the weakest sense. Per A2A
v1.0 §3.1.5, the server "will attempt to cancel the task, but success is not
guaranteed"; the task lifecycle (`TASK_STATE_*`) is the entire contract and the
protocol never binds what the server does behind it (opaque execution, §1.1).
Here, `tasks/cancel` (adapter.py `_rpc_tasks_cancel`) transitions the task
record to `CANCELED` synchronously and resolves the pending reply future, so
the caller sees terminal state immediately. However, the inbound task was
routed into the agent's live gateway session, and cancel does not abort that
in-flight turn: the session keeps processing to completion, its eventual reply
is discarded silently, and tokens/compute burn until then.

Quality-of-implementation gap, not a compliance gap. A stronger
implementation would abort the gateway turn (gateway-side interrupt by
message/task id). Not required for conformance; flagged here so nobody
mistakes `CANCELED` for "the work stopped."

Cancellation also carries no message. `CancelTaskRequest` is id-only in the
normative proto (`a2a_cancel` sends `{"id": task_id}`); a terminal task cannot
receive further messages (`UnsupportedOperationError`), so the protocol offers
no "last words" channel inside a cancel. The caller-side alternative is
steer-before-cancel (`a2a_steer` then `a2a_cancel`): it works but is a blunt
instrument -- the steer queues a NEW turn rather than interrupting the
in-flight one, so the peer briefly runs two tasks, and the steer's own task id
is typically orphaned.

Investigation direction (chosen): synthetic steer on cancel. Since the
in-flight session is not aborted anyway, `_rpc_tasks_cancel` could inject a
synthetic steering message into the live gateway session (context_id of the
canceled task) BEFORE completing the record, giving the agent a chance to
checkpoint/wrap up. Open questions before implementing:
- Gateway behavior when a turn is enqueued for a context whose A2A task
  record is already `CANCELED` (queue injection path, turn accounting).
- Race between the synthetic steer and the original in-flight turn --
  ordering guarantees in the gateway queue.
- Whether the steer task should be recorded (ownership/direction metadata)
  and who polls its response.
- Cost tradeoff: this deliberately spends tokens to elicit a clean
  checkpoint; make it conditional (config flag) if a caller wants hard-stop
  semantics.
- Rejection semantics: if injection fails, cancel proceeds anyway (best
  effort per spec); log the failure to the audit trail.

## Known gap: historyLength > 0 does not truncate history

A2A v1.0 §3.2.4: `historyLength: 0` MUST omit the history field
(honored), and `historyLength > 0` MUST return at most N most recent
messages. The plugin honors only `0`; `> 0` is parsed but the history
field is left absent (`protocol.py` `TaskStore.to_task`). The plugin's
conversation persistence is file-based (JSONL per context), not a
`Task.history` array; `load_conversation(context_id)` exposes it to the
outbound `a2a_history` client tool, but `GetTask`/`ListTasks` JSON-RPC
responses carry no `history`. Conformance checklist row: G6 (Medium) in
`docs/a2a-conformance.md` §11. A v1.0 client depending on
`task.history` will not get one; callers in our fleet use
`a2a_history`/`a2a_get_task` instead, so this is latent for our trust
model but visible to strict external peers.

## Phase 6: Conformance checklist and clean-checkout acceptance run (Task 13, Task 14)

### Task 13 -- conformance checklist

`docs/a2a-conformance.md`: 87 evidence-backed rows mapping every
implemented operation and Agent Card field to A2A v1.0 normative
sections, with implementation locations, test evidence, and status
(conformant / conformant-with-deviation / legacy-labeled / unsupported).
Asserted against the real adapter by `tests/conformance/
test_a2a_conformance.py` (21 tests).

MUST-level gaps, honestly listed (full detail in §11 of the checklist):

- G1 [Low]: `SubscribeToTask` on a terminal task must return
  UnsupportedOperationError (-32004); plugin instead emits the SSE
  `: done` termination (unreachable from the SDK client).
- G2 [Low]: non-1.0 `A2A-Version` header must return
  VersionNotSupportedError (-32009); plugin returns ERR_INVALID_PARAMS
  with a descriptive message.
- G4 [Low]: ListTasks pagination uses a numeric offset pageToken
  instead of a spec-style cursor.
- G5 [Low]: ListTasks sorts by `created_at` instead of
  `status.timestamp` desc.
- G6 [Medium]: `historyLength > 0` does not truncate/present
  `task.history` (only `0` is honored). Recorded as its own known-gap
  section above.
- G9 [Low]: error responses lack `data` (google.rpc ErrorInfo shape).
- G3 [Dormant]: ERR_PUSH_NOT_SUPPORTED declared but never emitted
  (push is advertised and supported).

All are explained against the single-trust-domain, bearer-auth
deployment model; none block fleet-scale use.

### Task 14 -- acceptance battery (exact outputs, 2026-10-03)

Development tree, full suite:

```text
PYTHONPATH=/home/hermes/.hermes/hermes-agent \
/home/hermes/.hermes/hermes-agent/.venv/bin/python -m pytest -q
126 passed in 62.80s
```

Acceptance directories only (recovery, integration, interoperability,
conformance):

```text
119 passed in 62.19s
python -m compileall -q a2a_async_plugin  # OK
git diff --check                          # clean
```

Clean checkout of `main` (fresh clone at HEAD `5e20030`):

```text
123 passed, 3 skipped in 62.35s
```

The 3 skips are the designed environment guards: the two live-peer
tests (no auth-token file in the clean clone) and the SDK interoperability
module (`.venv-sdk/` not set up there). Both skip paths are documented
above.

Plugin Doctor on the clean checkout:

```text
Plugin Doctor: <clean-checkout-path>
  manifest: a2a-async 0.1.6 (platform)
  OK: runtime discovery, manifest parsing, import, and registration passed
  registrations: 10 tool(s), 0 hook(s)
exit=0 (--ci)
```

## Operational constraints

- All normal code work stays under `/home/hermes/.hermes/profiles/sven/workspace`.
- Never use `/tmp` for code repositories, edits, builds, tests, or artifacts.
- Do not overwrite Alex's default profile.
- Do not print or transfer credentials.
- Do not run a duplicate inbound A2A gateway alongside the standalone plugin.
- Keep plugin version, release tag, and clean-checkout Doctor output consistent before catalog/review handoff.
