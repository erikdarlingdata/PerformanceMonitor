/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * #12805: the PerfCast projection page, the web form of the Viewer's tab. Route #/perfcast/{server}?lookback=&ahead=&x=&step=.
 * Read only. get_headroom_projection does every calculation; this page words and draws its answer.
 */

import { storeHash, el, mount, readTool, onPageLeave, loadingStrip, errorStrip, emptyStrip, plainEmptyStrip } from "../util.js";
import { gridTable } from "../panels.js";
import { renderLineChart } from "../charts.js";
import { distinctLabels, orderServers } from "../server-order.js";
import { isPostgresRow } from "./finops/gate.js";

const LOOKBACKS = [7, 14, 21, 28];
const LOOKAHEADS = [7, 14, 21, 28];
const MULTIPLIERS = [1, 1.25, 1.5, 2, 3];
const STEPS = [["since_step", "Since the step"], ["exclude", "Exclude it"], ["keep_both", "Keep both"]];
const MAX_CALLS = 5;

/* The words of the Viewer's StateWords and PlanRiskWords. A label with no words reads as itself with spaces. */
const PERFCAST_WORDS = {
  no_data: "no data",
  reached_at_today: "reached today, a current problem",
  reached_with_growth: "reached with growth",
  not_reached: "not reached",
  quiet: "quiet",
  no_date: "no date",
  untested: "untested",
  plan_risk: "plan risk",
  nothing_flagged: "nothing flagged",
  spills_not_read: "spills not read",
  not_collected: "not collected",
  crosses_with_growth: "crosses with growth",
  capped_today: "capped today",
  spills_today: "spills today",
  per_query_grant_cap: "per-query grant cap",
  its_own_grant: "its own grant",
  resource_semaphore_target_memory: "resource semaphore target memory",
  plan_estimated_available_memory_grant: "the plan's estimated available memory grant",
};

const perfcastWords = (label) => (label ? PERFCAST_WORDS[label] || String(label).replace(/_/g, " ") : "");
const multiplierText = (m) => (Number.isInteger(m * 10) ? m.toFixed(1) : String(Number(m.toFixed(2)))) + "x";
const isNone = (v) => v === null || v === undefined;
/* The Viewer's Amounts: one decimal, or as many more, up to four, as keep a use short of its limit from printing as the limit. */
function amounts(use, limit, unit) {
  for (let decimals = 1; ; decimals++) {
    const text = (v) => (isNone(v) ? null : v.toLocaleString("en-US", { maximumFractionDigits: decimals }) + " " + (unit || ""));
    const [useText, limitText] = [text(use), text(limit)];
    if (useText === null || useText !== limitText || use === limit || decimals === 4) return [useText, limitText];
  }
}
/* The use column of cores needed that cannot be set against their limit (the answer's use_note). */
const USE_NOTES = { not_in_limit_unit: "not in the limit's unit", socket_size_unknown: "socket size not known" };
const wholeText = (n) => Number(n).toLocaleString("en-US", { maximumFractionDigits: 0 });

let perfcastGeneration = 0;
let perfcastAbort = null;
onPageLeave(() => {
  if (perfcastAbort) perfcastAbort.abort();
  perfcastAbort = null;
});

/** The server and picks a hash carries, each pick falling back to the Viewer's default. */
export function perfcastPicks(rest) {
  const at = rest.indexOf("?");
  const query = new URLSearchParams(at < 0 ? "" : rest.slice(at + 1));
  let server = at < 0 ? rest : rest.slice(0, at);
  try {
    server = decodeURIComponent(server);
  } catch {
    /* a hand-typed name stays as typed */
  }
  const pick = (name, choices, fallback) => (choices.includes(Number(query.get(name))) ? Number(query.get(name)) : fallback);
  const step = query.get("step");
  return {
    server,
    lookback: pick("lookback", LOOKBACKS, 28),
    ahead: pick("ahead", LOOKAHEADS, 28),
    multiplier: pick("x", MULTIPLIERS, 1),
    step: STEPS.some(([id]) => id === step) ? step : null,
  };
}

export function perfcastHash(picks) {
  const query = `lookback=${picks.lookback}&ahead=${picks.ahead}&x=${picks.multiplier}` + (picks.step ? "&step=" + picks.step : "");
  return storeHash("#/perfcast/" + encodeURIComponent(picks.server) + "?" + query);
}

function perfcastSelect(label, value, options, onPick) {
  const select = el("select", { class: "range-select-inline", "aria-label": label }, options.map(([v, text]) => el("option", { value: String(v), text })));
  select.value = String(value);
  select.addEventListener("change", () => onPick(select.value));
  return el("label", { class: "range-control" }, [el("span", { text: label }), select]);
}

/**
 * Every hour of the answer: a cut reply gives next_offset, so ask on with the first reply's as_of, at most MAX_CALLS calls in all.
 */
export async function readProjection(picks, signal) {
  const params = {
    server: picks.server,
    lookback_days: picks.lookback,
    lookahead_days: picks.ahead,
    queries_multiplier: picks.multiplier,
    level_shift: picks.step,
    include_hours: true,
  };
  const first = await readTool("get_headroom_projection", params, signal);
  if (first.kind !== "data" || !first.data || !first.data.cpu) return { res: first, hours: [], cut: false };
  const hours = [...(first.data.cpu.hours || [])];
  let next = first.data.next_offset;
  for (let call = 1; next !== null && next !== undefined && call < MAX_CALLS; call++) {
    const res = await readTool("get_headroom_projection", { ...params, as_of: first.data.as_of, offset: next }, signal);
    if (res.kind !== "data" || !res.data || !res.data.cpu) return { res: first, hours, cut: true };
    hours.push(...(res.data.cpu.hours || []));
    next = res.data.next_offset;
  }
  return { res: first, hours, cut: next !== null && next !== undefined };
}

/** The state sentence over the chart, worded as the Viewer's StateText. */
export function perfcastStateText(cpu) {
  const tripped = !!(cpu.guardrail && cpu.guardrail.tripped);
  const shown = !tripped && cpu.state === "quiet" && cpu.quiet_sentence ? cpu.quiet_sentence : cpu.sentence;
  return (cpu.state === "reached_at_today" ? "Projection: the limit is reached at today's workload, a current problem. " : "Projection: ") + shown;
}

/** The limits rows: the CPU limit, then the SQL Server and edition findings, or one row saying why there are none. */
export function perfcastLimitRows(data) {
  const cpu = data.cpu;
  const [cpuUse, cpuLimit] = amounts(cpu.today_use_percent, cpu.limit.value, cpu.limit.unit);
  const rows = [{
    subject: cpu.limit.resource,
    use: cpuUse || "not measured",
    limit: cpuLimit,
    basis: cpu.limit.basis,
    state: cpu.state,
    state_text: perfcastWords(cpu.state),
    headroom: cpu.headroom ? cpu.headroom.sentence : cpu.sentence,
  }];
  const limits = data.limits;
  const none = (state, sentence) => ({ subject: "SQL Server and edition limits", use: "", limit: "", basis: "", state: "", state_text: state, headroom: sentence });
  if (!limits) {
    if (data.limits_status) rows.push(none(perfcastWords(data.limits_status), data.limits_note || ""));
    return rows;
  }
  const findings = limits.findings || [];
  if (!findings.length) {
    rows.push(none("no findings", limits.findings_note || "No SQL Server or edition limit was found near: the store's facts for this server gave no limit to check against."));
  }
  const applied = cpu.queries_multiplier_applied;
  for (const f of findings) {
    const [useText, limitText] = amounts(f.used, f.limit.value, f.limit.unit);
    let use = useText || USE_NOTES[f.use_note] || "not measured";
    /* The queries multiplier scales worker threads and cores needed only. */
    const scaled = f.kind === "worker_threads" || (f.kind === "edition_cores" && f.subject === "cores needed");
    if (useText && scaled && applied > 1 && f.state !== "reached_at_today") use += ` at ${Number(applied.toFixed(2))}x queries`;
    rows.push({
      subject: f.subject ? f.limit.resource + ": " + f.subject : f.limit.resource,
      use,
      limit: limitText || "not known",
      basis: f.limit.basis,
      state: f.state,
      state_text: (f.use_note === "not_checked" ? "not checked" : perfcastWords(f.state)) + (f.untested ? ", untested" : ""),
      headroom: f.sentence,
    });
  }
  return rows;
}

/** #13751: the note that counts the limit findings the answer left off, or null. With no findings, the limits rows already say it. */
export function perfcastLimitsNote(data) {
  const limits = data.limits;
  return limits && (limits.findings || []).length && limits.findings_note ? limits.findings_note : null;
}

const utcMinute = (iso) => String(iso).slice(0, 16).replace("T", " ") + " UTC";

/** One row per listed plan risk query, in the engine's order. */
export function perfcastPlanRows(planRisk) {
  return ((planRisk && planRisk.queries) || []).map((q) => {
    const line = q.line || {};
    const lineText = line.kb === null || line.kb === undefined
      ? perfcastWords(line.kind)
      : `${perfcastWords(line.kind)} ${wholeText(line.kb)} KB (${perfcastWords(line.source)})`;
    let spills = "";
    if (q.executions_in_spill_intervals > 0) {
      const count = (n, one) => `${wholeText(n)} ${n === 1 ? one : one + "s"}`;
      const runs = "in intervals with " + count(q.executions_in_spill_intervals, "execution");
      spills = q.spills > 0 ? `${count(q.spills, "page")} spilled, ${runs}` : "spilled " + runs;
      if (q.last_spill_utc) spills += ", last seen " + utcMinute(q.last_spill_utc);
    }
    return {
      query_hash: q.query_hash,
      crosses_at: q.state === "crosses_with_growth" ? multiplierText(q.crossing_multiplier) : "today",
      state_text: perfcastWords(q.state),
      grant: q.today_kb === null || q.today_kb === undefined ? "not known" : wholeText(q.today_kb) + " KB",
      line_text: lineText,
      spills,
      risk: q.sentence,
    };
  });
}

function perfcastChart(cpu, hours) {
  const points = hours.map((h) => ({ ...h, limit: cpu.limit.value }));
  const has = (key) => points.some((p) => p[key] !== null && p[key] !== undefined);
  const series = [{ key: "projected_p95", label: "Projected hourly 95th percentile", color: "#4f9cf9" }];
  if (has("lower_95")) series.push({ key: "lower_95", label: "95% band, low", color: "#8a94a6" }, { key: "upper_95", label: "95% band, high", color: "#8a94a6" });
  if (has("lower_80")) series.push({ key: "lower_80", label: "80% band, low", color: "#4fb3a0" }, { key: "upper_80", label: "80% band, high", color: "#4fb3a0" });
  series.push({ key: "limit", label: "Limit: " + cpu.limit.basis, color: "#e0603e" });
  return renderLineChart({
    points,
    xKey: "hour_utc",
    series,
    unit: "%",
    formatValue: (v) => Number(v).toFixed(1),
    title: "CPU projection, percent of today's CPUs",
  });
}

function perfcastLevelStep(step, picks, go) {
  const radios = STEPS.map(([id, text]) => {
    const input = el("input", { type: "radio", name: "perfcast-step", value: id });
    input.checked = step.treatment === id;
    input.addEventListener("change", () => go({ ...picks, step: id }));
    return el("label", {}, [input, el("span", { text: " " + text + " " })]);
  });
  return el("div", { class: "strip" }, [el("div", { text: step.sentence }), el("div", {}, radios)]);
}

/** The answer as page nodes. */
export function perfcastView(out, picks, go) {
  const data = out.res.data;
  const cpu = data.cpu;
  const tripped = !!(cpu.guardrail && cpu.guardrail.tripped);
  const nodes = [el("p", { class: "perfcast-state" }, [el("strong", { text: perfcastStateText(cpu) })])];
  if (cpu.low_confidence) {
    const why = tripped ? cpu.guardrail.sentence : "the read marks this projection low confidence. The assumptions say why.";
    nodes.push(el("div", { class: "strip warn", text: "Low confidence: " + why }));
  }
  if (out.hours.length && picks.multiplier - cpu.queries_multiplier_applied > 1e-9) {
    nodes.push(el("div", { class: "strip warn", text: "Growth in queries: applied " + multiplierText(cpu.queries_multiplier_applied) }));
  }
  if (cpu.level_step) nodes.push(perfcastLevelStep(cpu.level_step, picks, go));

  if (out.hours.length && !["no_data", "untested", "quiet"].includes(cpu.state)) {
    nodes.push(el("h3", { text: "CPU projection, percent of today's CPUs" }), perfcastChart(cpu, out.hours));
    if (out.cut) nodes.push(el("div", { class: "strip warn", text: `Only the first ${out.hours.length} projected hours are drawn.` }));
  }

  const assumptions = [...(cpu.assumptions || []), ...((data.limits && data.limits.assumptions) || [])];
  if (assumptions.length) {
    nodes.push(el("h3", { text: "Assumptions" }), el("ul", {}, assumptions.map((a) => el("li", { text: a.sentence }))));
  }

  nodes.push(el("h3", { text: "Limits (projection)" }), gridTable(perfcastLimitRows(data), {
    title: "PerfCast limits",
    columns: [
      { key: "subject", label: "Subject" },
      { key: "use", label: "Use (CPU: highest hourly p95, last 24 h)" },
      { key: "limit", label: "Limit" },
      { key: "basis", label: "Basis" },
      { key: "state_text", label: "State" },
      { key: "headroom", label: "Headroom", wrap: true },
    ],
    rowClass: (r) => (r.state === "reached_at_today" ? "sev-warning" : null),
  }));

  const limitsNote = perfcastLimitsNote(data);
  if (limitsNote) nodes.push(el("p", { text: limitsNote }));

  const planRisk = data.plan_risk;
  if (planRisk) {
    nodes.push(el("h3", { text: "Plan risk (a risk, not a forecast of the plan chosen)" }));
    const lists = planRisk.state === "plan_risk";
    if (!lists || planRisk.spills_read === false) {
      nodes.push(el("p", { text: (lists ? "Plan risk: " : `Plan risk (${perfcastWords(planRisk.state)}): `) + planRisk.sentence }));
    }
    if (planRisk.spills_known_from_utc) {
      nodes.push(el("p", { text: `Spills are known from ${utcMinute(planRisk.spills_known_from_utc)} only, not for the whole lookback.` }));
    }
    const rows = perfcastPlanRows(planRisk);
    if (rows.length) {
      nodes.push(gridTable(rows, {
        title: "PerfCast plan risk",
        columns: [
          { key: "query_hash", label: "Query hash" },
          { key: "crosses_at", label: "Crosses at" },
          { key: "state_text", label: "State" },
          { key: "grant", label: "Grant today" },
          { key: "line_text", label: "Line" },
          { key: "spills", label: "Spills" },
          { key: "risk", label: "Risk" },
        ],
      }));
    }
    if (planRisk.queries_left_off > 0) {
      const n = planRisk.queries_left_off;
      nodes.push(el("p", { text: n === 1 ? "1 more flagged query is left off the list." : `${n} more flagged queries are left off the list.` }));
    }
  }
  return nodes;
}

/**
 * @param {HTMLElement} main
 * @param {string} [rest] the server and picks from the hash
 */
export function renderPerfcast(main, rest) {
  const generation = ++perfcastGeneration;
  if (perfcastAbort) perfcastAbort.abort();
  const controller = (perfcastAbort = new AbortController());
  const head = el("div", { class: "page-head" }, [el("h2", { text: "PerfCast projection" })]);
  const body = el("div", {}, [loadingStrip("Loading servers")]);
  mount(main, [head, body]);

  (async () => {
    const list = await readTool("list_servers", {}, controller.signal);
    if (generation !== perfcastGeneration || list.kind === "aborted" || list.kind === "auth") return;
    if (list.kind === "error") return mount(body, errorStrip(list.message));
    const all = list.kind === "data" ? (Array.isArray(list.data) ? list.data : (list.data && list.data.servers) || []) : [];
    const rows = orderServers(all).filter((r) => !isPostgresRow(r));
    if (!rows.length) return mount(body, emptyStrip("No SQL Server is in this list."));

    const picks = perfcastPicks(rest || "");
    const row = rows.find((r) => r.server_name === picks.server || r.display_name === picks.server) || rows[0];
    picks.server = row.server_name;
    const go = (next) => {
      location.hash = perfcastHash(next);
    };
    const refresh = el("button", { type: "button", class: "btn", text: "Refresh" });
    refresh.addEventListener("click", () => renderPerfcast(main, rest));
    mount(head, [
      el("h2", { text: "PerfCast projection" }),
      el("div", { class: "spacer" }),
      perfcastSelect("Server", picks.server, distinctLabels(rows.map((r) => ({ value: r.server_name, label: r.display_name || r.server_name }))).map((o) => [o.value, o.label]), (v) => go({ ...picks, server: v, step: null })),
      perfcastSelect("Lookback", picks.lookback, LOOKBACKS.map((d) => [d, d + " days"]), (v) => go({ ...picks, lookback: Number(v) })),
      perfcastSelect("Lookahead", picks.ahead, LOOKAHEADS.map((d) => [d, d + " days"]), (v) => go({ ...picks, ahead: Number(v) })),
      perfcastSelect("Growth in queries", picks.multiplier, MULTIPLIERS.map((m) => [m, multiplierText(m)]), (v) => go({ ...picks, multiplier: Number(v) })),
      refresh,
    ]);

    mount(body, loadingStrip("Reading the projection"));
    const out = await readProjection(picks, controller.signal);
    if (generation !== perfcastGeneration || out.res.kind === "aborted" || out.res.kind === "auth") return;
    if (out.res.kind === "error") return mount(body, errorStrip(out.res.message));
    if (out.res.kind !== "data" || !out.res.data || !out.res.data.cpu) {
      return mount(body, out.res.message ? plainEmptyStrip(out.res) : emptyStrip("No projection for this server yet."));
    }
    mount(body, perfcastView(out, picks, go));
  })();
}
