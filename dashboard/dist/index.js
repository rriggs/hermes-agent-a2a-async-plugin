/**
 * A2A activity — Hermes dashboard plugin (plain IIFE, no build step).
 *
 * Read-only views over the local profiles' a2a_tasks.db stores. The backend
 * never writes, never calls a peer, and opens every database with mode=ro.
 * Session reasoning and tool calls come from the dashboard's existing
 * /api/sessions/{id}/messages projection; the peer's own trace is not exported.
 */
(function () {
  "use strict";

  const SDK = window.__HERMES_PLUGIN_SDK__;
  if (!SDK) return;
  const React = SDK.React;
  const h = React.createElement;
  const { useState, useEffect, useCallback } = SDK.hooks;
  const { Button, Select, SelectOption, Input, TabsList, TabsTrigger } = SDK.components;
  const API = "/api/plugins/a2a-async";

  function pad(n) { return n < 10 ? "0" + n : "" + n; }
  function fmt(ts) {
    if (!ts) return "-";
    const d = new Date(ts * 1000);
    if (isNaN(d.getTime())) return "-";
    return pad(d.getHours()) + ":" + pad(d.getMinutes()) + ":" + pad(d.getSeconds());
  }
  function dur(s) {
    s = Math.max(0, s);
    if (s < 60) return Math.floor(s) + "s";
    if (s < 3600) return Math.floor(s / 60) + "m";
    if (s < 86400) return Math.floor(s / 3600) + "h";
    return Math.floor(s / 86400) + "d";
  }
  function ago(ts) {
    if (!ts) return "-";
    return dur(Date.now() / 1000 - ts);
  }
  function rel(ts) {
    if (!ts) return "-";
    const s = ts - Date.now() / 1000;
    return s > 0 ? "in " + dur(s) : dur(-s) + " ago";
  }
  function clip(text, n) {
    const s = String(text == null ? "" : text);
    return s.length > n ? s.slice(0, n) + "..." : s;
  }
  function pretty(value) {
    if (value == null) return "";
    if (typeof value === "string") {
      try { return JSON.stringify(JSON.parse(value), null, 2); } catch (e) { return value; }
    }
    try { return JSON.stringify(value, null, 2); } catch (e) { return String(value); }
  }
  function stateClass(state) {
    if (state === "TASK_STATE_COMPLETED") return "a2a-state a2a-state--done";
    if (state === "TASK_STATE_FAILED" || state === "TASK_STATE_CANCELED" || state === "TASK_STATE_REJECTED") {
      return "a2a-state a2a-state--bad";
    }
    if (state === "TASK_STATE_INPUT_REQUIRED" || state === "TASK_STATE_AUTH_REQUIRED") {
      return "a2a-state a2a-state--wait";
    }
    return "a2a-state a2a-state--work";
  }

  function Banner(props) {
    if (!props.text) return null;
    return h("div", { className: "a2a-banner" }, props.text);
  }

  function ActivityTabs(props) {
    const items = [["overview", "Overview"], ["tasks", "Tasks"], ["watches", "Watches"]];
    return h(TabsList, { className: "a2a-tabs", role: "group", "aria-label": "A2A activity views" },
      items.map(function (item) {
        const active = props.tab === item[0];
        return h(TabsTrigger, { key: item[0], value: item[0], active: active,
          "aria-pressed": active, onClick: function () { props.onChange(item[0]); } }, item[1]);
      }));
  }

  function FilterSelect(props) {
    return h("div", { role: "group", "aria-label": props.label },
      h(Select, { value: props.value, onValueChange: props.onChange },
        props.options.map(function (o) { return h(SelectOption, { key: o[0], value: o[0] }, o[1]); })));
  }

  function WindowSelect(props) {
    return h(FilterSelect, {
      label: "Activity window",
      value: props.value,
      onChange: props.onChange,
      options: [["1h", "1 hour"], ["24h", "24 hours"], ["7d", "7 days"], ["30d", "30 days"], ["all", "All"]],
    });
  }

  function Overview(props) {
    const data = props.data;
    if (!data) return h("div", { className: "a2a-empty" }, "Loading...");
    if (!data.items || data.items.length === 0) {
      return h("div", { className: "a2a-empty" }, "No local profile has a2a-async enabled and peers configured.");
    }
    return h("div", null,
      h("div", { className: "a2a-summary" },
        data.active + " active of " + data.total + " configured profiles, window " + data.window),
      h("table", { className: "a2a-table" },
        h("thead", null, h("tr", null,
          ["PROFILE", "STATE", "DIRECTION", "WORKING", "QUEUED", "DONE", "FAILED", "WATCHES", "OLDEST", "LAST ACTIVITY"]
            .map(function (label) { return h("th", { key: label }, label); }))),
        h("tbody", null, data.items.map(function (row) {
          return h("tr", {
            key: row.profile,
            className: "a2a-row",
            onClick: function () { props.onPick(row.profile); },
          },
            h("td", { className: "a2a-strong" }, row.profile),
            h("td", null, h("span", { className: row.state === "active" ? "a2a-live" : "a2a-idle" }, row.state)),
            h("td", null, row.direction),
            h("td", null, row.working),
            h("td", null, row.queued),
            h("td", null, row.done),
            h("td", null, row.failed),
            h("td", null, row.watches),
            h("td", null, row.oldest_age_seconds == null ? "-" : ago(Date.now() / 1000 - row.oldest_age_seconds)),
            h("td", null, row.last_activity ? ago(row.last_activity) : "-"));
        }))));
  }

  function Tasks(props) {
    const data = props.data;
    const f = props.filters;
    return h("div", null,
      h("div", { className: "a2a-filters" },
        h(FilterSelect, { label: "Local profile", value: f.profile,
          onChange: function (value) { props.onFilter("profile", value); },
          options: [["", "All profiles"]].concat((props.profiles || []).map(function (p) { return [p, p]; })) }),
        h(FilterSelect, { label: "Direction", value: f.direction,
          onChange: function (value) { props.onFilter("direction", value); },
          options: [["", "Any direction"], ["inbound", "Inbound"], ["outbound", "Outbound"]] }),
        h(FilterSelect, { label: "Task state", value: f.state,
          onChange: function (value) { props.onFilter("state", value); },
          options: [["", "Any state"]].concat(["TASK_STATE_SUBMITTED", "TASK_STATE_WORKING", "TASK_STATE_INPUT_REQUIRED",
            "TASK_STATE_AUTH_REQUIRED", "TASK_STATE_COMPLETED", "TASK_STATE_FAILED",
            "TASK_STATE_CANCELED", "TASK_STATE_REJECTED"].map(function (s) {
              return [s, s.replace("TASK_STATE_", "").toLowerCase()];
            })) }),
        h(Input, {
          className: "a2a-peer-filter", "aria-label": "Peer", placeholder: "Peer", value: f.peer,
          onChange: function (e) { props.onFilter("peer", e.target.value); },
        })),
      !data ? h("div", { className: "a2a-empty" }, "Loading...") :
        !data.items.length ? h("div", { className: "a2a-empty" }, "No tasks in the selected window.") :
        h("table", { className: "a2a-table" },
          h("thead", null, h("tr", null,
            ["", "TASK", "PEER", "PROFILE", "CONTEXT", "STATE", "AGE", "LAST NOTE"]
              .map(function (label) { return h("th", { key: label }, label); }))),
          h("tbody", null, data.items.map(function (t) {
            return h("tr", { key: t.profile + "/" + t.task_id, className: "a2a-row", onClick: function () { props.onPick(t); } },
              h("td", { className: "a2a-dir" }, t.direction === "inbound" ? "<-" : "->"),
              h("td", { className: "a2a-mono" }, t.task_id),
              h("td", null, t.peer),
              h("td", null, t.profile),
              h("td", { className: "a2a-mono a2a-dim" }, clip(t.context_id, 18)),
              h("td", null, h("span", { className: stateClass(t.state) }, t.state_short)),
              h("td", null, t.age_seconds == null ? "-" : ago(Date.now() / 1000 - t.age_seconds)),
              h("td", { className: "a2a-dim" }, t.last_note ? clip(t.last_note, 70) : "-"));
          }))),
      h("div", { className: "a2a-summary" }, (data ? data.total || 0 : 0) + " task(s) matched"));
  }

  function PartList(props) {
    const parts = props.parts || [];
    if (!parts.length) return null;
    return h("div", { className: "a2a-parts" }, parts.map(function (p, i) {
      let body;
      let kind = "part";
      if (typeof p === "string") { body = p; kind = "text"; }
      else if (p && typeof p.text === "string") { body = p.text; kind = "text"; }
      else if (p && p.data !== undefined) { body = pretty(p.data); kind = "data"; }
      else if (p && p.file) { body = pretty(p.file); kind = "file"; }
      else { body = pretty(p); }
      return h("div", { key: i, className: "a2a-part" },
        h("div", { className: "a2a-part-kind" }, kind),
        h("pre", { className: "a2a-part-body" }, body || ""));
    }));
  }

  function Timeline(props) {
    const d = props.detail;
    const rows = [];
    (d.conversation || []).forEach(function (c, i) {
      const isRequest = c.role === "user";
      const source = "conversation" + (c.peer ? " · " + c.peer : "") + (c.origin === "local" ? " · local" : "");
      rows.push({
        key: "c" + i, ts: c.ts || 0, kind: isRequest ? "REQUEST" : "REPLY",
        body: c.text, src: source,
      });
    });
    (d.notes || []).forEach(function (n, i) {
      rows.push({ key: "n" + i, ts: n.created_at || 0, kind: n.kind === "result" ? "NOTE" : "NOTE", body: n.text, src: "task_messages" });
    });
    (props.session || []).forEach(function (m, i) {
      const ts = m.timestamp || 0;
      if (m.reasoning) rows.push({ key: "r" + i, ts: ts, kind: "THINK", body: m.reasoning, src: "session" });
      if (m.tool_calls && m.tool_calls.length) {
        m.tool_calls.forEach(function (tc, j) {
          const fn = tc.function || {};
          rows.push({ key: "t" + i + "-" + j, ts: ts, kind: "TOOL", body: fn.name + " " + pretty(fn.arguments), src: "session" });
        });
      }
      if (m.role === "tool") {
        rows.push({ key: "x" + i, ts: ts, kind: "RESULT", body: m.content || "", src: "session · " + (m.tool_name || "tool") });
      } else if (m.role === "assistant" && m.content) {
        rows.push({ key: "a" + i, ts: ts, kind: "OUTPUT", body: m.content, src: "session" });
      }
    });
    const outTs = d.completed_at || d.last_activity || d.created_at || 0;
    if (d.output && (d.output.text || (d.output.parts || []).length)) {
      rows.push({
        key: "out", ts: outTs, kind: "OUTPUT", body: d.output.text || "",
        src: "artifact", parts: d.output.parts || [],
      });
    }
    const outputText = d.output && d.output.text ? String(d.output.text).trim() : "";
    const deduped = outputText
      ? rows.filter(function (r) {
          if (r.key === "out") return true;
          if (r.kind !== "REPLY" && r.kind !== "OUTPUT" && r.kind !== "NOTE") return true;
          return String(r.body || "").trim() !== outputText;
        })
      : rows;
    deduped.sort(function (a, b) { return (a.ts || 0) - (b.ts || 0); });
    if (!deduped.length) return h("div", { className: "a2a-empty" }, "No trace rows available.");
    return h("div", { className: "a2a-timeline" }, deduped.map(function (r) {
      return h("div", { key: r.key, className: "a2a-tl a2a-tl--" + r.kind.toLowerCase() },
        h("div", { className: "a2a-tl-time" }, r.ts ? fmt(r.ts) : "--:--:--"),
        h("div", { className: "a2a-tl-kind" }, r.kind),
        h("pre", { className: "a2a-tl-body" }, r.body || ""),
        r.parts ? h(PartList, { parts: r.parts }) : null,
        h("div", { className: "a2a-tl-src" }, r.src));
    }));
  }

  function Detail(props) {
    const d = props.detail;
    if (!d) return h("div", { className: "a2a-empty" }, "Loading task...");
    return h("div", null,
      h(Button, { className: "a2a-back", variant: "outline", type: "button", onClick: props.onBack }, "All tasks"),
      h("div", { className: "a2a-detail-head" },
        h("div", null,
          h("div", { className: "a2a-mono a2a-strong" }, d.task_id),
          h("div", { className: "a2a-dim" }, (d.direction === "inbound" ? "<- inbound from " : "-> outbound to ") + d.peer +
            " · " + d.profile + " · " + d.context_id)),
        h("div", null, h("span", { className: stateClass(d.state) }, d.state_short),
          h("span", { className: "a2a-dim" }, " age " + (d.age_seconds == null ? "-" : ago(Date.now() / 1000 - d.age_seconds))))),
      d.trace && !d.trace.available ? h("div", { className: "a2a-note-inline" }, d.trace.reason) : null,
      props.loadingSession ? h("div", { className: "a2a-summary" }, "Loading session trace...") : null,
      h(Timeline, { detail: d, session: props.session }));
  }

  function WatchItems(props) {
    const items = props.items || [];
    if (!items.length) return null;
    return h("div", { className: "a2a-watch-items" }, items.map(function (item, i) {
      const state = item.short_state || item.state || "?";
      const label = item.peer + "/" + item.task_id + " " + state + (item.errors ? " !" + item.errors : "");
      return h("span", { key: i, className: "a2a-chip a2a-chip--" + String(state).toLowerCase() }, label);
    }));
  }

  function nextPoll(watch) {
    if (watch.state !== "active") return "-";
    if (watch.next_poll_at === 0) return "due";
    return rel(watch.next_poll_at);
  }

  function Watches(props) {
    const data = props.data;
    if (!data) return h("div", { className: "a2a-empty" }, "Loading...");
    if (!data.items.length) return h("div", { className: "a2a-empty" }, "No active watches.");
    return h("table", { className: "a2a-table" },
      h("thead", null, h("tr", null,
        ["PROFILE", "WATCH", "STATE", "ITEMS", "ERRORS", "NEXT POLL", "QUEUED", "LEASE", "EXPIRES"]
          .map(function (label) { return h("th", { key: label }, label); }))),
      h("tbody", null, data.items.map(function (w) {
        return h("tr", { key: w.profile + "/" + w.watch_id, className: "a2a-row" },
          h("td", { className: "a2a-strong" }, w.profile),
          h("td", { className: "a2a-mono" }, w.watch_id),
          h("td", null, w.state),
          h("td", null, w.item_count + "/" + w.targets, h(WatchItems, { items: w.items })),
          h("td", null, w.errors),
          h("td", null, nextPoll(w)),
          h("td", null, w.queued_publications),
          h("td", { className: "a2a-mono a2a-dim" }, w.lease_owner || "-"),
          h("td", null, rel(w.expires_at)));
      })));
  }

  function A2APage() {
    const [tab, setTab] = useState("overview");
    const [window, setWindow] = useState("24h");
    const [overview, setOverview] = useState(null);
    const [tasks, setTasks] = useState(null);
    const [watches, setWatches] = useState(null);
    const [detail, setDetail] = useState(null);
    const [session, setSession] = useState([]);
    const [loadingSession, setLoadingSession] = useState(false);
    const [error, setError] = useState("");
    const [filters, setFilters] = useState({ profile: "", peer: "", direction: "", state: "" });

    const loadOverview = useCallback(function () {
      return SDK.fetchJSON(API + "/overview?window=" + encodeURIComponent(window) + "&profile=")
        .then(function (data) { setOverview(data); })
        .catch(function (e) { setError(String(e && e.message ? e.message : e)); });
    }, [window]);

    const loadTasks = useCallback(function () {
      const q = new URLSearchParams();
      q.set("window", window);
      q.set("limit", "300");
      q.set("task_profile", filters.profile || "");
      ["peer", "direction", "state"].forEach(function (k) { if (filters[k]) q.set(k, filters[k]); });
      return SDK.fetchJSON(API + "/tasks?" + q.toString())
        .then(function (data) { setTasks(data); })
        .catch(function (e) { setError(String(e && e.message ? e.message : e)); });
    }, [window, filters]);

    const loadWatches = useCallback(function () {
      return SDK.fetchJSON(API + "/watches?task_profile=")
        .then(function (data) { setWatches(data); })
        .catch(function (e) { setError(String(e && e.message ? e.message : e)); });
    }, []);

    useEffect(function () {
      setError("");
      if (tab === "overview") loadOverview();
      else if (tab === "tasks") loadTasks();
      else loadWatches();
      const timer = setInterval(function () {
        if (tab === "overview") loadOverview();
        else if (tab === "tasks" && !detail) loadTasks();
        else if (tab === "watches") loadWatches();
      }, 10000);
      return function () { clearInterval(timer); };
    }, [tab, window, filters, detail, loadOverview, loadTasks, loadWatches]);

    const openDetail = function (task) {
      setDetail(null);
      setSession([]);
      setLoadingSession(true);
      SDK.fetchJSON(API + "/tasks/" + encodeURIComponent(task.task_id) + "?task_profile=" + encodeURIComponent(task.profile))
        .then(function (data) {
          setDetail(data);
          if (data.session && data.session.id) {
            return SDK.fetchJSON("/api/sessions/" + encodeURIComponent(data.session.id) +
              "/messages?limit=500&order=oldest&profile=" + encodeURIComponent(data.profile))
              .then(function (res) { setSession(res.messages || []); })
              .catch(function () { setSession([]); });
          }
        })
        .catch(function (e) { setError(String(e && e.message ? e.message : e)); })
        .finally(function () { setLoadingSession(false); });
    };

    const pickProfile = function (profile) {
      setFilters({ profile: profile, peer: "", direction: "", state: "" });
      setDetail(null);
      setTab("tasks");
    };

    return h("div", { className: "a2a-page text-text-primary text-sm" },
      h("div", { className: "a2a-head" },
        h("div", null,
          h("h1", { className: "a2a-title" }, "A2A Activity"),
          h("div", { className: "a2a-sub" }, "Local gateway only · read-only · every configured profile")),
        h("div", { className: "a2a-head-right" },
          h(WindowSelect, { value: window, onChange: setWindow }),
          h(Button, { variant: "outline", type: "button", onClick: function () { setDetail(null); setTab("overview"); } }, "Refresh"))),
      h(ActivityTabs, { tab: tab, onChange: function (t) { setDetail(null); setTab(t); } }),
      h(Banner, { text: error }),
      tab === "overview" ? h(Overview, { data: overview, onPick: pickProfile }) : null,
      tab === "tasks" ? (detail
        ? h(Detail, { detail: detail, session: session, loadingSession: loadingSession, onBack: function () { setDetail(null); } })
        : h(Tasks, {
            data: tasks, filters: filters, profiles: overview ? overview.items.map(function (r) { return r.profile; }) : [],
            onFilter: function (k, v) { setFilters(Object.assign({}, filters, { [k]: v })); },
            onPick: openDetail,
          })) : null,
      tab === "watches" ? h(Watches, { data: watches }) : null);
  }

  if (window.__HERMES_PLUGINS__ && typeof window.__HERMES_PLUGINS__.register === "function") {
    window.__HERMES_PLUGINS__.register("a2a-async", A2APage);
  }
})();
