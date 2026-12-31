/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* Plain words for text the web page shows that the service wrote for an MCP client.

   The service's messages are one text for every reader. An MCP client can pass `hours_back`, read `hints.captures` and call
   `get_collection_health`; a person on the web page cannot, so the same sentence reads as internal names there. The service
   text stays as it is (the client needs those names and many tests pin it); the page runs what it shows through plainText()
   and shows the result.

   Only a short list of known names is rewritten, never "every snake_case word": a PostgreSQL object such as
   pg_stat_statements is a real name the reader may need. */

/** Every MCP tool the service registers. The service writes the list from its tool registry and serves it as mcp-tool-names.js, so
    this file keeps no tool names. A copy of the page's scripts with no such file (a test harness that runs this module from the js
    folder) has no tool names, and the tool-name rules below then rewrite nothing. */
const REGISTERED_TOOL_NAMES = await import("./mcp-tool-names.js").then((m) => m.MCP_REGISTERED_TOOL_NAMES, (e) => {
  /* A file that is not there under Node (ERR_MODULE_NOT_FOUND) is that harness, and stays quiet. Every other failure warns,
     a browser's failed load among them: it is a TypeError with no such code. */
  if (!(e && e.code === "ERR_MODULE_NOT_FOUND") && typeof console !== "undefined" && console && typeof console.warn === "function") {
    console.warn("plain-text.js could not load /js/mcp-tool-names.js, so MCP tool names are not rewritten: " + (e && e.message ? e.message : String(e)));
  }
  return [];
});

/** Every MCP tool whose name starts with get_, the only names the tool-name rule rewrites. A user's own text can hold a
    get_ word that is no tool (a procedure dbo.get_orders, a server get_prod), and it must reach the page as written. */
export const MCP_TOOL_NAMES = REGISTERED_TOOL_NAMES.filter((name) => /^get_/.test(name));
const TOOL_NAME_SET = new Set(MCP_TOOL_NAMES);

/** Every other MCP tool the service registers (the ones whose name does not start with get_): reads that act, and the write
    tools. A message that names one tells a client what to call next, and a web reader cannot call it. */
export const MCP_ACTION_TOOL_NAMES = REGISTERED_TOOL_NAMES.filter((name) => !/^get_/.test(name));
const ACTION_TOOL_SET = new Set(MCP_ACTION_TOOL_NAMES);

/** The page's own word for the place a read shows, keyed by tool. A message that tells a client to call one of these reads
    "the Replication tab" on the page. Only reads a tab really shows are here (server-tab-reach.js lists them); every other
    tool name is not something the page has, so a sentence that still names one is dropped (withoutToolNames). */
const PAGE_FOR_TOOLS = [
  ["Collection Health", ["get_collection_health", "get_collection_log"]],
  ["the Blocking tab", ["get_blocking", "get_blocking_stats", "get_blocking_trend", "get_blocked_process_xml", "get_deadlocks", "get_deadlock_detail", "get_deadlock_trend", "get_lock_wait_trend"]],
  ["the Queries tab", ["get_active_queries", "get_query_store_top", "get_query_store_regressions", "get_top_queries_by_cpu", "get_top_procedures_by_cpu", "get_query_trend", "get_query_heatmap"]],
  ["the Wait Stats tab", ["get_wait_stats", "get_wait_trend", "get_waiting_tasks", "get_latch_stats", "get_spinlock_stats"]],
  ["the File I/O tab", ["get_file_io_trend", "get_tempdb_trend"]],
  ["the CPU tab", ["get_cpu_utilization"]],
  ["the Query Store Health panel", ["get_query_store_health"]],
  ["the Config Changes tab", ["get_instance_events"]],
  ["the Memory tab", ["get_memory_grants", "get_memory_trend", "get_resource_semaphore"]],
  ["the System Events tab", ["get_default_trace_events"]],
  /* #7402: the slots read is the Slots section, so a message on the Replication tab's own Connected Replicas panel points at that section, not at the page the reader is already on. */
  ["the Slots section of the Replication tab", ["get_pg_replication_slots"]],
  ["the Replication tab", ["get_pg_replication_stats"]],
  /* These two are named from other panels on the Vacuum tab, so each points at its section. */
  ["the Horizon Holders section of the Vacuum tab", ["get_pg_xmin_horizon"]],
  ["the Freeze Floor Tables section of the Vacuum tab", ["get_pg_wraparound_tables"]],
  ["the Vacuum tab", ["get_pg_autovacuum_health", "get_pg_progress", "get_pg_session_states", "get_pg_wraparound_risk"]],
  ["the Waits tab", ["get_pg_wait_sampling", "get_pg_wait_stats", "get_pg_wait_trend", "get_pg_wait_load_trend", "get_pg_kernel_stats"]],
  ["the I/O tab", ["get_pg_io_stats", "get_pg_io_trend", "get_pg_buffer_usage", "get_pg_write_stats"]],
  ["the Activity tab", ["get_pg_blocking", "get_pg_capacity_forecast", "get_pg_log_summary", "get_pg_connections", "get_pg_connection_trend", "get_pg_deadlocks", "get_pg_database_stats", "get_pg_database_trend", "get_pg_top_queries", "get_pg_top_functions", "get_pg_plans", "get_pg_plan_capture_readiness", "get_pg_log_events", "get_pg_instance_events", "get_pg_lock_stats",
    /* #7557: the Configuration Audit's advice points at these reads, and the Activity tab shows each (server-tab-reach.js). */
    "get_pg_column_stats", "get_pg_predicate_stats", "get_pg_query_duration_trend",
    /* The Logging Settings Audit and Deadlock Graphs panels are on the Activity tab too; a Vacuum tab message names the audit read. */
    "get_pg_logging_audit", "get_pg_deadlock_detail"]],
  ["the Overview tab", ["get_pg_cpu_utilization", "get_pg_extensions", "get_pg_host_stats"]],
  ["the Storage tab", ["get_pg_table_bloat", "get_pg_index_bloat", "get_pg_index_usage"]],
  ["the Configuration tab", ["get_pg_server_config", "get_pg_server_config_changes"]],
  ["the Timeline tab", ["get_pg_server_trend", "get_pg_checkpoint_trend"]],
];
const PAGE_FOR_TOOL = new Map(PAGE_FOR_TOOLS.flatMap(([page, tools]) => tools.map((t) => [t, page])));

/** The label=value measurement labels the collectors write (the CollectorMeasurement labels). A lone label=value pair is
    rewritten only when its label is one of these; WebPlainTextTests checks the list against the collectors' source. */
export const MEASUREMENT_LABELS = [
  "blocked_process_threshold_off", "cap_buffers", "csv_records_discarded", "default_trace_off", "event_file_attempt", "event_file_buffer_cut", "event_file_error", "event_file_events", "event_file_fallback",
  "event_file_lookup_ms", "event_file_read_ms", "event_file_shred_ms", "event_file_wildcard",
  "events_read", "events_stored", "foreign_zone_lines_skipped", "forged_captures_skipped",
  "identity_epoch_changes", "job_history_identity_regressions", "job_history_identity_store_watermark",
  "job_history_identity_target_row", "json_records_discarded", "live_plans_over_cap", "log_bytes_skipped", "log_files_skipped_by_rotation",
  "log_matches_limited", "log_resume_file_missing", "log_resume_file_recycled", "memory_dumps_new", "newest_visible_event_age_s",
  "plans_over_cap", "plans_reused", "plans_shared", "pool_buffers", "postmaster_epoch_changes", "raise_shaped_deadlocks_skipped", "relation_scan_skipped", "report_xml_empty", "report_xml_unparsed",
  "ring_buffer_events_hidden", "ring_buffer_events_limit", "ring_buffer_evicted", "ring_buffer_limit_below_setting",
  "ring_buffer_loss_at_least", "ring_buffer_loss_unknown", "ring_buffer_loss_window_s", "ring_buffer_memory_capped",
  "ring_buffer_truncated", "shred_gated", "slow_statements_dropped", "sql_server_restarted", "statement_scrub_ms",
  "statement_scrub_named", "statement_scrub_timeouts", "statement_scrub_unjudged", "statements_dealloc",
  "statements_epoch_changes", "summary_missing", "tempdb_autogrows_dropped", "xe_session_dropped", "xe_session_restarted",
];
const LABEL_SET = new Set(MEASUREMENT_LABELS);

/** A tool name, in the words its page uses: get_collection_health -> Collection Health. */
function toolWords(name) {
  return name
    .split("_")
    .map((w) => (w ? w[0].toUpperCase() + w.slice(1) : w))
    .join(" ");
}

/* A collector's name in words, as the desktop's CollectorWords says it (#12805): no "pg", and CPU, I/O, AG and OS as they are written. */
const COLLECTOR_WORDS = { cpu: "CPU", io: "I/O", ag: "AG", os: "OS", tempdb: "tempdb" };
function collectorWords(name) {
  return name
    .replace(/^pg_/, "")
    .split("_")
    .map((w) => COLLECTOR_WORDS[w] || toolWords(w))
    .join(" ");
}

/* #7670: what a count means, for the few a reader cannot work out from the label. The gate skips the XML read when the extended-events counter has not moved since the last run. */
const COUNT_MEANINGS = {
  shred_gated: { 1: "no new events since the last run, so the XML was not read", 0: "the XML was read" },
  /* #9518: SQL Server raises no blocked process report while the threshold is 0, so the run reads the setting and not the session. A setting somebody may have left at 0 on purpose, so this states it and asks for nothing. */
  blocked_process_threshold_off: { 1: "blocked process reports are off because 'blocked process threshold (s)' is 0, so the session was not read" },
  relation_scan_skipped: { 1: "the pool is over the cap, so the per-relation scan was not run" },
};

/** One count in words: "events read: 0", and for a count in COUNT_MEANINGS its meaning after it ("shred gated: 1 (no new events ...)"). */
function countText(label, value) {
  const meaning = COUNT_MEANINGS[label] && COUNT_MEANINGS[label][value];
  return label.replace(/_/g, " ") + ": " + value + (meaning ? " (" + meaning + ")" : "");
}

/** The shown form of `label=value` counts: a run of pairs becomes "label words: value, label words: value". */
function pairsToText(run) {
  return run
    .split(" ")
    .map((pair) => {
      const eq = pair.indexOf("=");
      return countText(pair.slice(0, eq), pair.slice(eq + 1));
    })
    .join(", ");
}

/* The same counts with the "=" lost: shred_gated_1 events_read_0 report_xml_empty_0. Each token's last part is the value. */
function underscoreCountsToText(run) {
  return run
    .split(" ")
    .map((tok) => {
      const at = tok.lastIndexOf("_");
      return countText(tok.slice(0, at), tok.slice(at + 1));
    })
    .join(", ");
}

/* Fields of the Collection Health row that its own sentences point at, named by the column that shows them. */
const FIELD_WORDS = [
  [/\blast_error\b/g, "Last Error"],
  [/\blast_note\b/g, "Note"],
  [/\bnote_count\b/g, "the note count"],
  [/\btotal_runs\b/g, "Runs"],
  [/\bsession_missing\b/g, "session missing"],
  /* #7402: the Index Bloat note is written for an MCP client and names the read's fields. The page names the columns it shows. */
  [/\bexact_measurement_command\b/g, "the Measure It Exactly column"],
  [/\bestimated_reclaimable_bytes\b/g, "the Reclaimable column"],
  [/\bskipped_reason\b/g, "Not Measured reason"],
  [/\bavg_leaf_density\b/g, "Leaf Density %"],
];

/* The rewrites that name one known internal token each (a hints pointer, a window parameter, a denial flag). They are the
   parameter names the service's own sentences write, never a field or table name: those can be real object names in a
   store error (pg_wraparound_stats, last_error), so they stay out of this list and are rewritten only by plainText. */
/* #6831: what each system_health event type the health parser reads is called on the page. */
const SYSTEM_HEALTH_EVENT_WORDS = {
  sp_server_diagnostics_component_result: "server diagnostics",
  scheduler_monitor_system_health_ring_buffer_recorded: "scheduler monitor",
  scheduler_monitor_deadlock_ring_buffer_recorded: "deadlocked schedulers",
  scheduler_monitor_non_yielding_ring_buffer_recorded: "non-yielding scheduler",
  scheduler_monitor_non_yielding_iocp_ring_buffer_recorded: "non-yielding IOCP listener",
  scheduler_monitor_non_yielding_rm_ring_buffer_recorded: "non-yielding resource monitor",
  scheduler_monitor_stalled_dispatcher_ring_buffer_recorded: "stalled dispatcher",
  memory_broker_ring_buffer_recorded: "memory broker",
  memory_node_oom_ring_buffer_recorded: "memory node out-of-memory",
  error_reported: "error",
  wait_info: "wait",
};
/* The two rules in namedTokenText match exactly the names the table above holds, so a name is added in one place. */
const SYSTEM_HEALTH_EVENT_NAMES = Object.keys(SYSTEM_HEALTH_EVENT_WORDS).join("|");
const SYSTEM_HEALTH_EVENT_COUNTED = new RegExp("(?<![\\w.])(\\d[\\d,]*) (" + SYSTEM_HEALTH_EVENT_NAMES + ") event\\(s\\)( were)?", "g");
const SYSTEM_HEALTH_EVENT_BARE = new RegExp("\\b(" + SYSTEM_HEALTH_EVENT_NAMES + ")\\b", "g");

function namedTokenText(text) {
  let t = text;

  /* A pointer into the MCP answer's own `hints`, which the page never shows. */
  t = t.replace(/\s*[:—–-]+\s*see hints\.captures for which collectors ran and when/g, "");

  /* The health sentence's denial flag, said in words. The "true" form carries its own explanation after the dash. */
  t = t.replace(/, and denied_since_last_success is true - the newest denial postdates the newest success,/g, ", and the newest denial is newer than the newest success,");
  t = t.replace(/ \(denied_since_last_success is false\)/g, "");
  t = t.replace(/\bdenied_since_last_success is true\b/g, "a denial is newer than the last success");
  t = t.replace(/\bdenied_since_last_success is false\b/g, "no denial is newer than the last success");

  /* The window parameter an MCP client passes; the page calls it the time range. */
  t = t.replace(/\bwiden days_back\b/g, "widen the date range");
  t = t.replace(/\bmove as_of\b/g, "move the end date");
  t = t.replace(/\bdays_back\b/g, "the date range");
  t = t.replace(/\bwiden hours_back\b/g, "widen the time range");
  t = t.replace(/\bhours_back\b/g, "the time range");

  t = t.replace(/\bCheck list_servers\b/g, "Check the server list");
  return t;
}

/**
 * `text` with only the named internal tokens put into words, nothing else. For text that may echo user data or a real
 * error message (a Last Error), where the count and tool-name rules could change what the reader needs to see.
 */
export function plainTextNamed(text) {
  if (typeof text !== "string" || text === "") return text;
  return namedTokenText(text);
}

/**
 * A collector's measurement counts put into words (shred_gated=1 events_read=0 -> "shred gated: 1, events read: 0"), and the
 * underscore form of the same counts. Only these two rules apply to text that may echo a real error message (a collection
 * log's Error cell holds a failed run's error and a successful run's note in the same column).
 */
function measurementCountsText(text) {
  let t = text;

  /* A collector's measurement counts: shred_gated=1 events_read=0 report_xml_empty=0. A run of two or more pairs, or a
     lone pair whose label a collector really writes; any other lone pair, such as timeout=30 in a driver message, stays. */
  t = t.replace(/(?<![\w.-])[a-z][a-z0-9]*(?:_[a-z0-9]+)*=-?\d+(?:\.\d+)?(?: [a-z][a-z0-9]*(?:_[a-z0-9]+)*=-?\d+(?:\.\d+)?)*(?![\w=])/g, (run) =>
    run.includes(" ") || LABEL_SET.has(run.slice(0, run.indexOf("="))) ? pairsToText(run) : run,
  );

  /* The same counts written with an underscore for the "=": a run of two or more name_digits words. A lone word such as
     pg_stat_statements_1 is left alone, so a real object name followed by a number is not rewritten. */
  t = t.replace(/(?<![\w.])[a-z][a-z0-9]*(?:_[a-z][a-z0-9]*)*_\d+(?: [a-z][a-z0-9]*(?:_[a-z][a-z0-9]*)*_\d+)+(?![\w])/g, underscoreCountsToText);
  return t;
}

/**
 * `text` with the named internal tokens and the measurement counts put into words, nothing else (#6649). For a collection
 * log's message cell: a successful run leaves its counts there, and a failed run leaves a real error message.
 */
/** The plural the "(s)" rewrite below gives a word: "hours", "alerts", "queries". */
function wordsOf(word) {
  return /[^aeiou]y$/.test(word) ? word.slice(0, -1) + "ies" : word + "s";
}

/** A count and its word agreeing ("1 alert", "3 alerts", "2 queries"), for text a page builds from a number it knows. */
export function countWord(n, word) {
  return n + " " + (String(n) === "1" ? word : wordsOf(word));
}

export function plainTextCounts(text) {
  if (typeof text !== "string" || text === "") return text;
  return measurementCountsText(namedTokenText(text));
}

/** Whether a word is a tool the service registers, get_ or otherwise. */
function isToolName(word) {
  return TOOL_NAME_SET.has(word) || ACTION_TOOL_SET.has(word);
}
const TOOL_WORD = /(?<![\w.])[a-z][a-z0-9]*(?:_[a-z0-9]+)+(?![\w])/g;

/** Splits at ". ", "! " and "? " when a capital letter, a quote or a bracket follows. */
function sentencesOf(text) {
  return text.split(/(?<=[.!?])\s+(?=[A-Z"'(\[])/);
}

/** Where the first registered tool name sits in `s`, or -1. */
function firstToolAt(s) {
  for (const m of s.matchAll(TOOL_WORD)) if (isToolName(m[0])) return m.index;
  return -1;
}

/**
 * Tool names, said the way the page says them (#6156). A person on the page has no tools to call, so a name never reaches
 * them: a read a tab shows becomes that tab ("the Replication tab"), a collector becomes its display name ("the Trace Flags
 * collector"), and a sentence that still points at any other tool (analyze_server, a get_ read no tab shows) is dropped,
 * or only its trailing clause when the sentence says something before it ("...; audit_config reports those.").
 * If that would leave nothing, the names are said as words instead, so the strip is never blank.
 */
function withoutToolNames(text) {
  let t = text;

  /* A collector name followed by the word "collector": its display name is its words, title-cased, as the tab titles are. */
  t = t.replace(/(?<![\w.])((?:[Tt]he )?)([a-z][a-z0-9]*(?:_[a-z0-9]+)+) collector(?![\w])/g, (m, the, name) => the + collectorWords(name) + " collector");
  t = t.replace(/\bcollector '([a-z][a-z0-9]*(?:_[a-z0-9]+)+)'/g, (m, name) => "collector '" + collectorWords(name) + "'");

  /* A read a tab shows. Any other tool name stays here and is dropped below. #7557: a name that opens the text or a sentence ("get_pg_top_queries has the
     statement's text.") becomes "The Activity tab ...", not "the Activity tab ...". */
  t = t.replace(/(?<![\w.])get_[a-z0-9]+(?:_[a-z0-9]+)*(?![\w])/g, (m, at, whole) => {
    const page = PAGE_FOR_TOOL.get(m);
    if (page === undefined) return m;
    return /^[a-z]/.test(page) && (at === 0 || /[.!?]\s+$/.test(whole.slice(0, at))) ? page[0].toUpperCase() + page.slice(1) : page;
  });

  /* Two reads on one tab, named one after the other, are that tab once: "try the Queries tab or the Queries tab". */
  t = t.replace(/\b([Tt]he) ((?:[A-Z][\w/]*\s)+\btab)(?:, then | then |, | or | and )the \2/g, "$1 $2");

  if (firstToolAt(t) < 0) return t;

  const kept = [];
  for (const sentence of sentencesOf(t)) {
    const at = firstToolAt(sentence);
    if (at < 0) {
      kept.push(sentence);
      continue;
    }
    /* The clause the name sits in starts at the last "; " or dash before it. What stands before that clause is still worth
       showing when it does not name a tool itself and is long enough to be a statement. */
    const before = sentence.slice(0, at);
    const cut = Math.max(before.lastIndexOf("; "), before.lastIndexOf(" — "), before.lastIndexOf(" – "), before.lastIndexOf(" - "));
    const head = cut > 0 ? before.slice(0, cut).trimEnd() : "";
    if (head.split(/\s+/).length >= 4 && firstToolAt(head) < 0) kept.push(head.replace(/[,;:]$/, "") + (/[.!?]$/.test(head) ? "" : "."));
  }
  const out = kept.join(" ").trim();
  if (out !== "") return out;
  return t.replace(TOOL_WORD, (m) => (isToolName(m) ? toolWords(m.replace(/^get_/, "")) : m));
}

/** Ordinary English words a message may write in capitals for emphasis ("DID execute", "NOT an all-clear"). Only these are
    lower-cased. An acronym (SQL, CPU, WAL, XID, TLS), a state or setting (READ_ONLY, FATAL), a wait type, a SQL keyword and
    a name the reader typed (a server, a database) are not here, so they are never touched; a word with an underscore or a
    digit in it is not even looked at. */
const EMPHASIS_WORDS = new Set((
  "NOT AND OR BUT NO ANY ALL ONLY ALWAYS EVER NEVER EVERY NOTHING ONE TWO THREE FOUR FIRST LATEST NEWEST OLDEST OLDER LAST NEXT SAME " +
  "OWN THIS THAT THESE THOSE WHOLE WITHOUT WITHIN BEFORE AFTER BOTH EITHER NEITHER OTHER ANOTHER STILL YET ALREADY ONCE THEN WHEN " +
  "WHICH WHAT WHY WHO HAS HAVE HAD WAS WERE ARE BE DID DOES CAN CANNOT COULD WOULD MAY MUST SHOULD WILL ALSO TOO MORE MOST LESS " +
  "FEWER WIDER NARROWER HIGHER LOWER WORSE WORST VERY ACTUALLY EXACTLY ITSELF ITS YOU YOUR OUR INSTEAD ABOVE BELOW BETWEEN INTO " +
  "UNDER PAST EACH MEASURED ESTIMATED SAMPLED SAMPLE SAMPLES SUPPOSED DAILY HOURLY CAUSAL DIFFERENCE DIFFERENCES DIFFERENT " +
  "SEPARATE RANK RANKED LINES REAL WRONG CORRECT NORMAL PARTIAL EXPECTED HERE ZERO SHORT BAD"
).split(" "));

/** Whether a token (a run without spaces) is all capitals, digits and underscores: ALTER, READ_ONLY, SQL. */
function isCapsToken(token) {
  return /^[A-Z][A-Z0-9_]+$/.test(token.replace(/^[^A-Za-z0-9_]+|[^A-Za-z0-9_]+$/g, ""));
}

/** A whole word of capitals that is an ordinary English word, said in lower case: "runs DID execute" -> "runs did execute".
    A word that opens a sentence keeps its first capital. A word that stands next to another all-capitals word is part of a
    statement or a permission name (ALTER ANY EVENT SESSION, IS NOT NULL) and is left as written. */
function lowerEmphasisWords(text) {
  return text.replace(/(?<![\w$.\/\\-])[A-Z]{2,}(?![\w$\/\\-])/g, (word, at) => {
    if (!EMPHASIS_WORDS.has(word)) return word;
    const prev = /(\S+) $/.exec(text.slice(0, at));
    const next = /^ (\S+)/.exec(text.slice(at + word.length));
    if ((prev && isCapsToken(prev[1])) || (next && isCapsToken(next[1]))) return word;
    const lower = word.toLowerCase();
    return at === 0 || /[.!?]\s+$/.test(text.slice(0, at)) ? lower[0].toUpperCase() + lower.slice(1) : lower;
  });
}

/**
 * `text` with the internal names a web reader cannot use put into words. Text with none of them comes back unchanged.
 * Not a string (null, a number) comes back as it is.
 */
export function plainText(text) {
  if (typeof text !== "string" || text === "") return text;
  if (text.includes(ENGINE_GATE_MARK)) {
    if (AZURE_SQL_DATABASE_MARK.test(text)) return AZURE_SQL_DATABASE_NOT_COLLECTED_LINE;
    if (AWS_RDS_MARK.test(text)) return awsRdsNotCollectedLine(text);
    return NOT_COLLECTED_LINE;
  }
  let t = text;
  if (text.includes(RUNTIME_PRECONDITION_MARK)) t = runtimePreconditionText(text);
  t = namedTokenText(t);

  /* The health sentence's collector and field names, said as the page's own words (#5492). Not in the named path: a Last
     Error can quote a real relation or column called the same thing. */
  t = t.replace(/(?:\b([Tt])he )?\bpg_wraparound_stats\b(?: collector\b)?/g, (_m, article) => (article || "t") + "he freeze-headroom collector");
  /* #8929: a field name with a prefix has no word boundary before `hours_back` (the underscore is a word character), so namedTokenText's two hours_back rules
     miss it. These are field and table names, which a Last Error can quote as real objects, so they live in plainText and not in namedTokenText. The Query Store clutter strip draws the span from the reply's own value (util.js, windowFloorStrip); these are the fallbacks for
     a text with no value beside it. `raw query_store_stats` is the store table the raw statistics sit in, which the page calls the raw query statistics. */
  t = t.replace(/\braw query_store_stats\b/g, "raw query statistics");
  t = t.replace(/\bquery_store_stats\b/g, "the raw query statistics");
  /* #9116: the heat map's cut-window sentence names the raw stats table the same way (`raw query_stats`). Only the prefixed form: a bare `query_stats` is also the tail of a real object name. */
  t = t.replace(/\braw query_stats\b/g, "raw query statistics");
  t = t.replace(/\beffective_hours_back\b/g, "only the part of the time range it holds");
  t = t.replace(/\bbaseline_hours_back\b/g, "the baseline range");
  t = t.replace(/\btrend_hours_back\b/g, "the trend range");
  for (const [re, words] of FIELD_WORDS) t = t.replace(re, words);

  t = measurementCountsText(t);

  /* #7548: a service sentence that ends a clause with the issue that explained it, "(#3061)" or "(#4046, #6866)", is written for a reader of
     the code. The page has no use for the number, so the parenthesis goes with it, and so does a closing ", #4735" inside a longer one. */
  t = t.replace(/\s*\(#\d+(?:\s*[,;/]\s*#\d+)*\)/g, "");
  t = t.replace(/,\s*#\d+(?:\s*[,;/]\s*#\d+)*\)/g, ")");

  /* The index-bloat "answered only" read says it in the read's own parameter name. The page shows the sentence under the
     answered-ranking panel, so it says why that ranking is empty, in words, and points at the table above that lists each
     index with its reason (release walk, PG18 Storage). */
  t = t.replace(/answered_only excluded every row: /g, "Nothing to rank: ");
  t = t.replace(
    /the suppression breakdown below says why each index has no answer and which reasons are remediable\. Re-run without answered_only to see the rows and their reasons\./g,
    "the Index Bloat table above says why each index has no answer."
  );
  t = t.replace(/\banswered_only: true\b/g, "the answered-only ranking");
  t = t.replace(/\banswered_only\b/g, "the answered-only ranking");

  /* #5644 W8: clauses that tell an MCP client which parameter to pass. The page has no such control, so a clause that points
     at one is dropped (the sentence before it still stands) and a filter name is said as the page names it. hours_back and
     days_back are already put into words by namedTokenText, which runs first. */
  /* A trend's width note: "...near 1500 points; pass bucket_minutes (1-1440) for another width, or narrow hours_back for finer
     points." The page picks the width, so only the narrower range is left to say. */
  t = t.replace(/pass bucket_minutes \(1-\d+\) for another width, or /g, "");
  /* #7684 item 2: the Monitor statements switch sits right above this sentence on the Queries, Waits and Active Queries panels, so it names the switch, not the argument the MCP reply names. */
  t = t.replace(/Pass include_monitor=true to include them\./g, "Turn on Monitor statements to include them.");
  /* #5644 W8: a trend note's closing advice, and the field names it explains. The CPU and Memory pages have no bucket control (the
     page picks the width), so "narrow the bucket" is said as the control that exists, the time range; the Waits, Latch/Spinlock
     and Activity notes name their fields by the column or tile the page shows. */
  t = t.replace(/\bnarrow the bucket to see it\b/g, "narrow the time range to see it");
  t = t.replace(/\bwait_time_ms_per_second is recomputed\b/g, "Wait ms/sec is recomputed");
  t = t.replace(/\bcollisions_per_second is recomputed\b/g, "Coll/s is recomputed");
  t = t.replace(
    /\btop_application_name, top_application_connections, top_host_name and top_host_connections are\b/g,
    "the top application, its connection count, the top host and its connection count are",
  );
  /* #7682: get_cpu_utilization's host_cpu_note names its fields for an MCP client. The CPU tab says what is not reported and what is drawn;
     the engine and version words in the parenthesis stay as the reply wrote them. */
  t = t.replace(
    /other_process_cpu, total_cpu, idle_cpu and peak_total_cpu are null for buckets where the server cannot report host CPU( \([^)]*\))?\. Only sql_server_cpu is measured there; null is not 0\./g,
    (_m, why) => "This server cannot report host CPU" + (why || "") + ", so only SQL Server's own CPU is drawn.",
  );
  /* #6831: the system_health event names ("1431 scheduler_monitor_system_health_ring_buffer_recorded event(s) were captured") in words, with
     the count's own plural. The same words say the name inside "No ... events were captured". */
  t = t.replace(
    SYSTEM_HEALTH_EVENT_COUNTED,
    (m, n, type, were) => n + " " + SYSTEM_HEALTH_EVENT_WORDS[type] + (n === "1" ? " event" + (were ? " was" : "") : " events" + (were || "")),
  );
  t = t.replace(SYSTEM_HEALTH_EVENT_BARE, (m, type) => SYSTEM_HEALTH_EVENT_WORDS[type]);
  /* #6831: the empty cut-window sentence's pointer at hints.effective_start, when the page has no instant to put there (util.js names it when it has one). */
  t = t.replace(/\bstarts at effective_start \(see hints\)/g, "starts partway into the window");
  /* "24 hour(s)", "288 collector run(s)": the count is known, so the word agrees with it ("1 hour", "24 hours", "2 queries"). */
  t = t.replace(/(?<![\w.])(\d[\d,]*) ((?:[a-z]+ )?[a-z]+)\(s\)/g, (m, n, word) => n + " " + (n === "1" ? word : wordsOf(word)));

  /* "raise limit": the pages have no row-limit control. "...filter - raise limit to see more." and "...returned; raise limit
     (now 50) for more." lose the clause; ", or raise limit," and ", and raise limit if none ... shows one" lose theirs. */
  t = t.replace(/\s*[;:—–-]+\s*raise (?:the )?limit(?: \(now [\d,]+\))?(?: (?:to see|for) (?:more|the rest(?: of the rows)?))?(?=\.)/g, "");
  t = t.replace(/Scope by server_name(?:, or raise limit,)? (to see the rest|to see them)\./g, "Select a single server $1.");
  t = t.replace(/, or raise (?:the )?limit(?=[.,])/g, "");
  t = t.replace(/, and raise limit if none of the databases returned shows one/g, "");
  t = t.replace(/\bpass database_name to ask about one\b/g, "filter by database to ask about one");
  t = t.replace(/\bpass database_name to chart one database per file\b/g, "choose a database to chart its files");
  t = t.replace(/\bomit database_name for every database\b/g, "clear the database filter for every database");
  /* The filters a "matched ..." sentence names: "matched database_name 'x' with blocking_only with wait_type 'y'". */
  t = t.replace(/\bdatabase_name '/g, "database '");
  t = t.replace(/\bwait_type '/g, "wait type '");
  t = t.replace(/\bcollector_name '/g, "collector '");
  t = t.replace(/\bmin_duration_ms (?=\d)/g, "minimum duration (ms) ");
  t = t.replace(/\bblocking_only\b/g, "blocking queries only");
  /* #6649: field names inside the service's own sentences. The left-out databases' names live in the MCP answer's
     `databases_left_out` list; the panels draw them in their own strip (util.js leftOutNoteText, #7538), so in the sentence the pointer goes and the
     count before it stays. */
  t = t.replace(/ \(see databases_left_out\)/g, "");
  t = t.replace(
    /Here the window starts at baseline_start, so the baseline holds only the part from effective_start to baseline_end\./g,
    "Here the window starts before the baseline period, so the baseline holds only the part the store has.",
  );
  /* #13186: the Pending Maintenance notes that say why its list is empty. */
  t = t.replace(/^pending_maintenance is NOT read\b/, "The maintenance list was not read");
  t = t.replace(/\bwhether pending_maintenance was read\b/g, "whether the maintenance list was read");
  /* #6750: the empty-baseline sentence and the cut-recent-window sentences that follow it. */
  t = t.replace(
    /Here effective_start is at or after baseline_end, so the baseline holds no hours: timeouts and errors are flagged on recent runs alone, and a cost flag can come only from an interval that ran before baseline_end and was collected after it\./g,
    "Here the store starts at or after the end of the baseline period, so the baseline holds no hours: timeouts and errors are flagged on recent runs alone, and a cost flag can come only from a run before the baseline period ended that was collected later.",
  );
  t = t.replace(
    /effective_start is also after baseline_end, so the recent window holds only the part from effective_start\./g,
    "The store also starts after the recent window began, so the recent window holds only the part the store has.",
  );
  /* The memory clerk note has four arms (memory_clerk.note): two name latest_memory_mb, the Queries tab's "Latest MB" column,
     and two name the collector's own relation, memory_clerks. */
  t = t.replace(/\blatest_memory_mb\b/g, "Latest MB");
  t = t.replace(/\bmemory_clerks capture\b/g, "memory clerk capture");
  t = t.replace(/\bmemory_clerks stores\b/g, "The memory clerks collector stores");
  /* #7410: the Query Store Overhead note names the collector's constant for the sleep waits it drops. */
  t = t.replace(/dropped at collection by IgnoredWaitDefaults on both SKUs, and dropped again here by name if a row ever carried one/g, "dropped when they are collected, and dropped again here if one ever slipped through");
  /* #7690: the Extensions note and the Wait Trend empty text name a field and a tier of the read. The page names the panel and the sampler. */
  t = t.replace(/Per DATABASE, not per cluster: installed_version describes the database the row names\./g, "Each row describes one database, not the whole server: the installed version is the one in that database.");
  t = t.replace(/(?:\s[—–-]\s+|:\s+)read install_census for what is installed where, because it is aggregated per extension and no limit touches it/g, ". The Extension Install Census shows what is installed where, because it counts every extension and no limit touches it");
  t = t.replace(/\binstall_census\b/g, "the Extension Install Census");
  t = t.replace(/\bthe service_sampled tier\b/g, "the service sampler");
  t = t.replace(/\bservice_sampled\b/g, "service sampler");
  /* #7690: the Index Bloat note sets its pointer to the exact-measurement command off with a dash; the page says it as its own sentence. */
  t = t.replace(/(?:\s[—–-]\s+|:\s+)use (?:exact_measurement_command|the Measure It Exactly column) for that/g, ". Use the Measure It Exactly column for that");
  /* #7410: the Query Heatmap's empty text. */
  t = t.replace(/\bdatabase_name filter\b/g, "database filter");
  t = t.replace(/\ba SECOND cycle\b/g, "a second collection");
  /* The system-health "events were captured, none qualified" closing. */
  t = t.replace(/so this is the healthy answer for this read rather than missing data/g, "so this is a normal result, not missing data");

  /* A tool name is not something the page has (#6156): a read a tab shows becomes that tab, any other sentence that points at
     a tool is dropped. Only a registered tool name counts; any other get_ word is the reader's own text (an object, a server)
     and stays as written. Capitals used for emphasis come last, once the tool sentences are gone. */
  t = withoutToolNames(t);
  t = lowerEmphasisWords(t);

  return t;
}

/** The words every runtime-precondition answer opens its closing sentence with (CollectorRuntimePrecondition.cs: the
    PreconditionEpilogue and ConnectScopedEpilogue constants). */
const RUNTIME_PRECONDITION_MARK = "This is a runtime PRECONDITION";

/** How CollectorRuntimePrecondition.GatedOffMessage opens its "never ran" answer. */
const NEVER_RAN_OPENING = /^The ([a-z][a-z0-9]*(?:_[a-z0-9]+)*) collector has never run against .+?, while the server itself is collecting normally/s;

/** How CollectorRuntimePrecondition.GatedOffMessage opens its "no longer invoked" answer, with the number of hours it names. */
const GONE_DARK_OPENING = /^The ([a-z][a-z0-9]*(?:_[a-z0-9]+)*) collector is no longer being invoked against .+? by more than (\d+) hours/s;

/** What GatedOffMessage puts between its fixed sentences and the closing sentence: the text its caller passes for what could switch the collector off. */
const SWITCHED_OFF_CAUSES = /(?:never|no longer) permitted to look\.\s*(.*?)\s*This is a runtime PRECONDITION/s;

/** What the two "the collector is not being invoked" answers say in their closing sentence that a reader can act on: the fact
    that gates them is read once when the service connects (ConnectScopedEpilogue), so fixing a cause is not enough by itself. */
const RECONNECT_STEP = " After you fix the cause, the service must reconnect to this server before collection starts again. Restart the service, or change this server's settings.";

/** The sentence the DEGRADED answer (a collector that cannot read its source) closes on for an MCP client (#6869): it says what to do with the
    stored sentence, which a reader of the page cannot use. CollectorRuntimePrecondition.DegradedClientSentence, with the space before it. */
const DEGRADED_CLIENT_SENTENCE = " Act on that sentence: it is what the monitored server itself answered, and it distinguishes the states this one status carries: a grant the login was refused, a source object that does not exist on this target, and a feature the platform does not implement or has switched off.";

/**
 * A runtime-precondition answer (CollectorRuntimePrecondition.cs) the way the page shows it. The server's text is written for
 * an MCP client: it labels itself a runtime PRECONDITION and says to retry, which a reader of the page cannot use. Without
 * that closing sentence the rest is kept as written, because it names the statement, grant or step that satisfies it.
 * The two "the collector is not being invoked" answers (never ran, gone dark) are longer than the page needs: each becomes a
 * line saying which data is missing, followed by the possible causes the server names, as written, and the reconnect step the server's closing sentence carries.
 */
function runtimePreconditionText(text) {
  const causes = SWITCHED_OFF_CAUSES.exec(text);
  const tail = (causes && causes[1] ? " " + causes[1] : "") + RECONNECT_STEP;
  const never = NEVER_RAN_OPENING.exec(text);
  if (never) return "The " + collectorWords(never[1]) + " collector has never run for this server, so there is nothing to show." + tail;
  const dark = GONE_DARK_OPENING.exec(text);
  if (dark) return "The " + collectorWords(dark[1]) + " collector has not run for this server for over " + dark[2] + " hours, so there is nothing current to show." + tail;
  return text.slice(0, text.indexOf(RUNTIME_PRECONDITION_MARK)).replace(DEGRADED_CLIENT_SENTENCE, "").trimEnd();
}

/** The one short line the page shows where the server says a collector can never run on this kind of server. The
    server's own sentence names the collector, the engine gate and the way it is decided, none of which helps a reader. */
export const NOT_COLLECTED_LINE = "This server does not collect this data (it does not apply to this kind of server).";

/** The line for the same answer when the server's engine is Azure SQL Database (#6178): it names the engine, as the Memory tab does. */
export const AZURE_SQL_DATABASE_NOT_COLLECTED_LINE = "Azure SQL Database does not have this data.";

/** How the server's engine-gate sentence names an Azure SQL Database ("<server> runs on Azure SQL Database (EngineEdition 5)."). */
const AZURE_SQL_DATABASE_MARK = /runs on Azure SQL Database \(EngineEdition 5\)/;

/** #8095: how the engine-gate sentence names an Amazon RDS for SQL Server instance whose gap is the platform's (CollectorEngineCapability.AwsRdsDescription),
    and the clause of that sentence that names what is not collected ("so this server does not collect the SQL Agent running-job snapshot, and never will"). */
const AWS_RDS_MARK = /runs on Amazon RDS for SQL Server \(an AWS RDS instance\)/;
const NOT_COLLECTED_CLAUSE = /does not collect (.+?), and never will/;

/** #8095: the line for an Amazon RDS for SQL Server engine gate. It names the engine and the data it does not expose, the way the Azure line
    names its engine, because the generic line sits above panels RDS does fill: "does not apply to this kind of server" over a Job History grid
    full of Agent runs reads as a contradiction, while "does not expose the SQL Agent running-job snapshot" does not. */
export function awsRdsNotCollectedLine(text) {
  const clause = NOT_COLLECTED_CLAUSE.exec(text);
  return "Amazon RDS for SQL Server does not expose " + (clause ? clause[1] : "this data") + ".";
}

/** The words every engine-gate sentence ends on (CollectorEngineCapability's permanent-gap epilogue). A "not collected"
    answer that is something else, such as a plan that was never stored, does not carry them and keeps its own sentence.
    The mark opens with "This is a" because a runtime-precondition sentence (an extension that is not installed, a skipped
    source) says "not a permanent engine capability gap": matching the bare phrase turned that fixable state into "does not
    apply to this kind of server" (release walk, PG18 OS CPU by Query). */
export const ENGINE_GATE_MARK = "This is a permanent engine capability gap";

/** #7548: the grant that lets the monitoring login read pg_stats, said once for the panels that need it. */
const PG_STATS_GRANT = "Run GRANT pg_read_all_data TO <login> on PostgreSQL 14 and above, or GRANT SELECT on the tables on 13.";

/** The longest message an empty strip shows whole (#12805). A longer one is cut to one sentence, with the full text behind "More detail". */
const LONG_EMPTY = 110;
/** What an empty answer says when a panel's own "nothing here" sentence would claim more than the read does. */
const OWN_SENTENCE = ["not an all-clear", "nothing collected", "a collector that stopped", "has not stored a cycle", "nothing to collect", "samples were unreadable"];

/** The first sentence: up to the first stop that a new sentence follows, so a dot inside a server name or a version is not an end. */
export function firstSentence(text) {
  const match = /^[\s\S]*?[.!?](?=\s+[A-Z0-9("]|\s*$)/.exec(text);
  return match ? match[0] : text;
}

/** #12948: true when a reply (its body, or its `hints`) says its range was not watched to its end. */
export const rangeCut = (s) => !!s && typeof s === "object" && ((typeof s.window_state === "string" && !!s.window_state.trim() && s.window_state !== "all_clear") || s.window_truncated === true);

/** #12805: what an empty answer says it cannot vouch for: events the ring buffer lost or may miss (`ring_buffer_loss`, whose counts are null when none could be counted), or a window the
    collected data does not cover (`rangeCut`, or `notHeld` from the reply reader, #12933). Null when it says neither.
    `noteShown` is true when the panel already draws the reply's own note about a partly covered window above its empty text. */
export function emptyCaveat(res, noteShown) {
  const h = (res && res.hints) || {};
  const loss = h.ring_buffer_loss || (res && res.data && res.data.ring_buffer_loss);
  if (loss) return loss.evicted_events > 0 || loss.dropped_events > 0 ? "Events were lost before collection, so this is incomplete." : "Some events may be missing, so this is incomplete.";
  return (rangeCut(h) && !noteShown) || (res && res.notHeld) ? "The collected data does not cover the whole range." : null;
}

/** #13245: a collector that did not run in a range that ends now is one the reader can look into, so the line points at the collectors. */
const withCollectorsPointer = (line, hints) =>
  hints.range_ends_now === true && / collector did not run in this range, /.test(line) ? line + " Check the Collectors panel." : line;

/** The service's own sentence on a range, short enough for a panel: its first sentence, or that up to ", so" and without the last run in brackets.
    "" when neither fits. */
function shortNote(note) {
  const first = typeof note === "string" ? plainText(firstSentence(note)) : "";
  if (first.length <= LONG_EMPTY) return first;
  const cut = first.indexOf(", so ");
  const short = (cut > 0 ? first.slice(0, cut) + "." : first).replace(/ \(last: [^)]*\)/, "");
  return short.length <= LONG_EMPTY ? short : "";
}

/** #13750: the words of a reply that says itself that nothing was collected. */
const NOTHING_COLLECTED = /\bever been (recorded|captured)\b|\bnothing (was|has been) (collected|captured|stored)\b|\b(has|have|did) not (yet )?run\b|\bcollector may not have run\b/i;
const NOTHING_COLLECTED_LINE = "No data was collected for this range. Check the Collectors panel.";

/**
 * #13750: the line of a long `unavailable` answer, one for each `window_state` (WatchVerdict.State). A trend carries the state beside
 * `status` instead of under `hints`. A state this does not know shows the reply's own sentence, and so does no
 * state at all, with the pointer to the collectors.
 */
function unavailableLine(res, message, first) {
  const hints = res.hints || {};
  const range = typeof hints.window_state === "string" ? hints : res.data && typeof res.data.window_state === "string" ? res.data : hints;
  const note = shortNote(range.truncation_note);
  switch (range.window_state) {
    case "not_held":
      /* #13185: rows that are gone were collected. An answer without a note is a ranking or filter the hourly rollup cannot give. */
      if (typeof range.truncation_note === "string" && range.truncation_note) {
        const whole = plainText(firstSentence(range.truncation_note));
        return whole.length > LONG_EMPTY ? "The store holds no data for this window." : whole;
      }
      return first.length > LONG_EMPTY ? "The detailed rows this panel needs are not stored for this range." : first;
    case "not_watched":
      return note ? withCollectorsPointer(note, hints) : NOTHING_COLLECTED_LINE;
    case "every_run_failed":
      /* A blocked process threshold of 0 is this state too, and the collectors have no part in it. */
      return !note ? "Every collector run in this range failed. Check the Collectors panel."
        : / collector ran /.test(note) ? note + " Check the Collectors panel." : note;
    case "partly_read":
      return note || "A part of the events in this range was not read, so some can be missing.";
    case "partly_watched":
      return first.length > LONG_EMPTY && note ? note : first.replace(/\.$/, "") + ", and the collected data does not cover the whole range.";
    case "unknown":
      return note || "It is not known whether this range was watched.";
    case undefined:
    case null:
      if (NOTHING_COLLECTED.test(message)) return NOTHING_COLLECTED_LINE;
      /* A counter that was read once, or a day that was purged, is no fault of a collector. */
      return (shortNote(first) || first) + (/ran successfully|have been purged/.test(message) ? "" : " Check the Collectors panel.");
    default:
      return first;
  }
}

/**
 * #12805: the one short sentence for an empty reply whose message is too long for a panel, or null when the message is shown as it is
 * (a short one, a setup step, the sentence an offline server collected through, or a reply with no status). `emptyText` is the panel's
 * own sentence for a true negative; it is not used over an answer that lost events, was cut, or says it is not an all-clear.
 */
export function longEmptyLine(res, emptyText, noteShown) {
  const message = res && typeof res.message === "string" ? res.message : "";
  /* #13185: the service says in one sentence that the range lies before the server was added, or before this panel's data. */
  const line = res && res.hints ? res.hints.range_line : null;
  if (typeof line === "string" && line) return withCollectorsPointer(plainText(line), res.hints);
  if (message.length <= LONG_EMPTY || (res.data && typeof res.data.collected_through === "string")) return null;
  const first = firstSentence(message);
  if (res.status === "unavailable") return unavailableLine(res, message, first);
  if (res.status === "empty") {
    /* #12933: nothing was read for this window, so the panel's own sentence would be a false all-clear. */
    if (res.notHeld) return first.length > LONG_EMPTY ? "The store holds no data for this window." : first;
    const caveat = emptyCaveat(res, noteShown);
    if (caveat) {
      /* #12805: one sentence. A first sentence too long for a panel gives way to the panel's own, unless it says it is not an all-clear. */
      const lead = first.length > LONG_EMPTY && emptyText && !OWN_SENTENCE.some((words) => message.toLowerCase().includes(words)) ? emptyText : first;
      return lead.replace(/\.$/, "") + ", and " + caveat.charAt(0).toLowerCase() + caveat.slice(1);
    }
    /* A read that says it is not an all-clear, or that nothing was collected, keeps its own sentence: the panel's would claim more. */
    return OWN_SENTENCE.some((words) => message.toLowerCase().includes(words)) ? first : emptyText || first;
  }
  /* #13254: an engine gap's first sentence can name a collector, which the page says in words. */
  return res.status === "not_collected" ? plainText(first) : null;
}

/**
 * #7410: the one plain sentence a panel shows for an empty reply that names a setup step, built from the reply's structured
 * `hints` (`reason`, and for a missing extension its `extensions` and `restart_required`) and never from the message text, which
 * is written for an MCP client and stays one click away. `extensionLine` is a panel's own sentence for a missing extension,
 * for the panel that can say what is not collected. Null when the reply carries no reason this knows, so the caller keeps the
 * message it was given.
 */
export function shortEmptyLine(res, extensionLine) {
  const h = res && res.hints && typeof res.hints === "object" ? res.hints : null;
  if (!h) return null;
  /* #7410: Top Queries on a window that stored snapshots but no measured delta. The hints carry the counts and the hours that would answer, so the sentence is built
     from them and the tool's paragraph (which names as_of and hours_back for an MCP client) sits behind "More detail". */
  if (typeof h.reason !== "string" && h.snapshots_with_measured_delta === 0 && Number(h.snapshots_in_window) > 0) {
    const hours = Number(h.suggested_hours_back);
    return "No query in this range changed enough between snapshots to attribute CPU to it." +
      (hours > 0 ? " A range of the last " + hours + (hours === 1 ? " hour" : " hours") + " or more reaches one that did." : " A longer range may.");
  }
  /* #7548: the answered-only Index Bloat ranking when no index has an answer. The list is sorted by bytes and then count, so its first entry
     is not the commonest cause. The grant is named as THE cause only when it is the one reason there is. When it is one of several, it is one
     fix among others and the table above says why for the rest. */
  if (res.status === "no_answers" && Array.isArray(h.suppressed_by_reason)) {
    const buckets = h.suppressed_by_reason;
    /* #8926: the rows in this range carry no answer, but some index has one over the longer span the census measures. "No index has a bloat estimate" would
       be wrong, and the table above may not be drawn at this range, so the sentence says what is true and what reaches the answered ones. */
    const trusted = Number(h.trusted_index_count);
    if (trusted > 0) {
      return "No index in this range has a bloat estimate, but " + trusted + (trusted === 1 ? " index has" : " indexes have") +
        " one over a longer range. Choose a longer range to see " + (trusted === 1 ? "it." : "them.");
    }
    const grantBucket = buckets.some((b) => b && b.reason === "ColumnWidthsNotVisible");
    if (grantBucket && buckets.length === 1) {
      return "No index has a bloat estimate because the monitoring login cannot read pg_stats. " + PG_STATS_GRANT;
    }
    if (grantBucket) {
      return "Some indexes have no bloat estimate because the monitoring login cannot read pg_stats. " + PG_STATS_GRANT +
        " The Not Measured column of the Index Bloat (estimated) table above says why for the rest.";
    }
    return "No index has a bloat estimate. The Not Measured column of the Index Bloat (estimated) table above says why.";
  }
  if (typeof h.reason !== "string") return null;
  if (h.reason === "pg_stats_unreadable") {
    return "No column statistics are collected because the monitoring login cannot read pg_stats. " + PG_STATS_GRANT;
  }
  /* #13447: the range is over, so its cause is told in the past and without a step to take. */
  if (h.past_range === true) {
    const cause = {
      source_unreadable: "The monitoring login could not read the source for this panel in this range",
      capture_session_missing: "The Extended Events session this panel reads was not running in this range",
      extension_missing: "The extension this panel reads was not installed on this server in this range",
      extension_not_loaded: "The library of the extension this panel reads was not loaded on this server in this range",
      performance_insights_off: "Performance Insights, which this panel reads, was off on this server in this range",
      auto_explain_not_loaded: "The auto_explain library was not loaded on this server in this range",
      pg_cron_jobs_hidden: "Jobs of other logins may have been hidden in this range",
      plan_capture_not_ready: "Plan capture was not ready on this server at the end of this range",
      plan_capture_not_known: "It is not known whether plan capture worked on this server in this range",
      plan_attribution_engine_limit: "Plans could not be attributed to a statement on this server at the end of this range",
    }[h.reason];
    return cause ? cause + "." : null;
  }
  if (h.reason === "extension_not_loaded") {
    const names = Array.isArray(h.extensions) ? h.extensions.filter((n) => typeof n === "string" && n) : [];
    return names.length ? "The library of " + names.join(" and ") + " is not loaded on this server. It loads at server start, after a change of the server's settings." : null;
  }
  if (h.reason === "performance_insights_off") return "Performance Insights is off on this server. Turn it on for the instance to fill this panel.";
  if (h.reason === "auto_explain_not_loaded") {
    return "The auto_explain library is not loaded on this server. To fill this panel, add it to shared_preload_libraries, restart the server, and set " +
      "auto_explain.log_min_duration to a threshold in milliseconds, not to 0, which logs every statement.";
  }
  if (h.reason === "extension_missing") {
    if (extensionLine) return extensionLine;
    const names = Array.isArray(h.extensions) ? h.extensions.filter((n) => typeof n === "string" && n) : [];
    if (!names.length) return null;
    const many = names.length > 1;
    return names.join(" and ") + (many ? " are" : " is") + " not installed on this server, so this panel has nothing to show. Install " +
      (many ? "them" : "the extension") + (h.restart_required === true ? " (it needs shared_preload_libraries and a restart)" : "") + " to fill this panel.";
  }
  if (h.reason === "pg_cron_jobs_hidden") return "Jobs of other logins may be hidden.";
  if (h.reason === "source_unreadable") {
    return "The monitoring login could not read the source for this panel on this server. It needs a grant, or this server does not have that feature.";
  }
  if (h.reason === "capture_session_missing") {
    return "The Extended Events session this panel reads is not running on this server. It is created again within the hour, and the monitoring login needs ALTER ANY EVENT SESSION for that.";
  }
  if (h.reason === "plan_capture_not_ready") {
    const n = typeof h.unsatisfied_count === "number" && h.unsatisfied_count > 0 ? h.unsatisfied_count : 0;
    return (n === 1 ? "One setting that plan capture needs is" : n > 1 ? n + " settings that plan capture needs are" : "Plan capture is") +
      " not ready on this server, so no plans are captured. The Plan Capture Readiness panel lists each one with its fix." +
      (h.engine_limited === true ? " Plans also cannot be attributed to a statement on this engine version, which no setting changes." : "");
  }
  /* #8912: Aurora's parameter group cannot put %Q in log_line_prefix, and before PostgreSQL 14 its csvlog has no query id, so no plan is stored and none can join to a statement. */
  if (h.reason === "plan_attribution_engine_limit") {
    return "Plans are not captured on this server, and no setting changes that. Aurora PostgreSQL does not let log_line_prefix carry the query id the plan capture needs, and before version 14 its csvlog has none either. Version 14 or later can use csvlog.";
  }
  return null;
}
