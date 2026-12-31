/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/*
 * The server page's TAB REGISTRIES — the web port of the desktop viewer's per-server TabControl
 * (Darling/PerformanceMonitor.Darling.Viewer/ViewerServerTab.xaml, ~65 TabItems across 38 partials).
 *
 * There are TWO, and serverTabsFor(card) picks between them from the fleet card's server-derived `is_postgres`
 * (#2530). SERVER_TABS is the SQL Server registry and also the default for a card that makes no engine claim —
 * the name is kept for that second job, because "no claim" has always rendered these tabs and still should.
 * POSTGRES_TABS is the eight-tab PostgreSQL registry; its own header says why that is the answer and not twelve.
 *
 * Every entry is `{ id, label, note?, build(server, ctx) }` and `build` returns an array of nodes, almost all of
 * them PANEL DESCRIPTORS run through the unmodified renderPanel (the #1563 seam): a `read` naming an MCP tool
 * served at GET /api/read/{read}, `params`, and a `viz` from the four-kind registry in panels.js. No fifth viz
 * kind was added — see the PR for why the property-grid shape that tempted one is served honestly by `stat`
 * (the reads that return a flat object) and `table` (the reads that already return rows).
 *
 * `ctx.hours` is the page's time range, the web twin of ViewerServerTab.TimeRange.cs's preset picker. Panels
 * whose read takes no time window ignore it and say so in their subtitle, because a panel labelled "last 6
 * hours" that is really a latest-snapshot read is a lie the reader cannot see.
 *
 * TWO HONESTY RULES run through this file:
 *   1. Every panel carries an `emptyText` saying WHY it could be empty in the reader's own terms. A read that
 *      returns the {status,message} envelope supplies its own (better) sentence and renderPanel shows that
 *      instead; emptyText only covers the data-arrived-but-zero-rows case, which would otherwise read as a
 *      blank rectangle.
 *   2. A tab whose desktop twin does something the browser genuinely cannot do carries a `note` naming it and
 *      pointing at the desktop viewer. A reader told "open the desktop viewer for that plan" is better
 *      served than one given a web page that looks like it can fetch it and cannot.
 *
 * R4 (XSS): every value reaches the DOM through renderPanel/util.el's text path. The custom cell renderers here
 * (query text, XML) build a <pre> through el(), the sentinel renderers build a text node, and none of them
 * touches innerHTML.
 */

import { el, makeActivatable, captionStrip, daysText, activeRangeEnd, parseUtc, fmtInt } from "../util.js";
import { worstFirst, emptyShare, VIZ } from "../panels.js";
import { PG_INDEX_CANDIDATE_COLUMNS, candidateRows, sourceNotesText, noCandidateText, indexCandidatesRender } from "./pg-index-candidates.js";
import { lazyPanel, lazyPanels } from "../lazy-panels.js";
import { memoryGrantChartPanels } from "./memory-grant-charts.js";
import { statsHistoryColumn } from "./stats-history.js";
import { pgPlanColumn } from "./pg-plan-viewer.js";
import { pgXminClearedText, pgXminLetGoNote, pgXminNoRowsText } from "./pg-xmin-text.js";
import { analysisFindingsTab } from "./analysis-findings.js";
import { collectorRunBar, runNowColumns } from "./collector-run.js";
import { windowParams } from "../time-slicer.js";
import { blockChainColumn } from "./block-chain.js";
import { blockingPlanColumns, deadlockPlanColumn, planColumn, procedurePlanColumn, queryStorePlanColumn } from "./plan-viewer.js";
import { queryStoreHistoryColumn } from "./query-store-history.js";
import { queryHeatmapCard } from "./query-heatmap.js";
import { systemEventsChartSpecs, COUNTERS_INTRO, counterChartsDrawn } from "./system-events-charts.js";
import { SQL_TAB_REACH, POSTGRES_TAB_REACH, withTabReach } from "./server-tab-reach.js";
import { pgTopQueryPanels, PG_TOP_FUNCTION_COLUMNS, PG_BLOCKING_STATS, PG_DATABASE_STATS, pgConnectionTrendSpecs, pgConnectionBreakdownPanel, PG_SESSION_ENDING_COLUMNS, pgSessionEndingNote, pgQueryDurationTrendSpecs, pgDatabaseTrendSpecs, PG_DEADLOCK_GRAPH_COLUMNS, PG_DEADLOCK_COLUMNS, PG_LOG_EVENT_COLUMNS, PG_INSTANCE_EVENT_COLUMNS, eventsEmptyText, PG_INSTANCE_SIGNAL_COLUMNS, PG_INSTANCE_MEMBER_COLUMNS, PG_INSTANCE_MAINTENANCE_COLUMNS, pgInstanceSignalsNoteShort, pgClusterMembersNoteShort, pgPendingMaintenanceNoteShort, cloudEventsNote, pgEventsNoteShort, cloudEventsNoteShort, cloudMetricsNoteShort, cloudInstancesNoteShort, cloudMaintenanceNoteShort, cloudMetricsNoteQuiet, cloudInstancesNoteQuiet, cloudMaintenanceNoteQuiet, pgAutovacuumOffText, pgAutovacuumRanEarlierText, pgSequencesNotReadableText, PG_COLUMN_STATS_COLUMNS, PG_CAPACITY_COLUMNS, PG_DATABASE_GROWTH_COLUMNS, pgCapacityRows, pgDatabaseGrowthRows, PG_SEQUENCE_CAPACITY_COLUMNS, PG_DISK_USAGE_COLUMNS, PG_CRON_JOB_COLUMNS, PG_PREDICATE_COLUMNS, PG_LOCK_STATS_COLUMNS, PG_PLAN_COLUMNS, PG_PLAN_CAPTURE_READINESS_COLUMNS, PG_LOGGING_AUDIT_COLUMNS, pgBlockingChainColumns, pgBlockingCycleColumns, PG_DATABASE_COLUMNS, pgClusterNote } from "./server-tabs/pg-activity.js";
import { PG_AUTOVACUUM_WORKER_COLUMNS, PG_PROGRESS_COLUMNS } from "./server-tabs/pg-activity.js";
import { pgOnlyCyclesText } from "../pg-grid-text.js";
import { pgTimelinePanel } from "./server-tabs/pg-timeline.js";
import { pgSecurityNotReadShort, PG_SERVER_CONFIG_COLUMNS, PG_CONFIG_CHANGE_COLUMNS, PG_SCHEMA_CHANGE_COLUMNS, PG_AUDIT_COLUMNS, PG_SECURITY_COLUMNS } from "./server-tabs/pg-config.js";
import { PG_IO_SUMMARY_STATS, pgIoTrendSpecs, PG_WRITE_STATS, pgWriteStatsBlankNote, PG_SLRU_PANEL, pgBufferScanSkippedText, pgIoTimingNote, PG_BUFFER_USAGE_COLUMNS, PG_IO_COLUMNS } from "./server-tabs/pg-io.js";
import { momentStat, PG_CPU_SERIES, PG_EXTENSION_CENSUS_COLUMNS, PG_EXTENSION_COLUMNS, PG_HOST_SERIES, PG_HOST_STATS } from "./server-tabs/pg-overview.js";
import { PG_REPLICATION_STATS_COLUMNS, PG_SLOT_COLUMNS, PG_PATRONI_PANELS, PG_SUBSCRIPTION_COLUMNS } from "./server-tabs/pg-replication.js";
import { pgBouncerSpecs, pgBouncerIntro } from "./server-tabs/pg-bouncer.js";
import { PG_BLOAT_STATS, PG_INDEX_USAGE_STATS, PG_INDEX_BLOAT_COLUMNS, PG_BLOAT_COLUMNS, PG_BLOAT_ROWS, PG_INDEX_USAGE_COLUMNS, PG_INDEX_USAGE_ROWS, PG_INDEX_GAPS_COLUMNS } from "./server-tabs/pg-storage.js";
import { PG_WRAPAROUND_THRESHOLD_STATS, PG_SESSION_STATE_STATS, PG_AUTOVACUUM_COLUMNS, PG_VACUUM_ADVICE_COLUMNS, pgVacuumAdviceBelow, pgVacuumAdviceBasis, PG_WRAPAROUND_COLUMNS, PG_WRAPAROUND_TABLE_COLUMNS, PG_XMIN_COLUMNS, PG_SESSION_STATE_COLUMNS } from "./server-tabs/pg-vacuum.js";
import { pgWaitTrendSpecs, pgWaitLoadTrendSpecs, pgWaitSamplingBackendsNote, pgWaitSamplingColumnsFor, PG_WAIT_SAMPLING_COLUMNS, PG_KERNEL_COLUMNS, PG_WAIT_COLUMNS } from "./server-tabs/pg-waits.js";
import { narrowedLabel, withPgQueryLinks, fanout, pickerControl, topRankingLabel, rankedParams, withTagPick, rankedCard, tablePanel, tablePanelPlain, stat, linePanel, SNAPSHOT, PROPERTY_STATS, ALERT_READ_PANEL, COLLECTION_CAVEATS_PANEL, SWEEP_STATS, SKIPPED_CYCLES_PANEL, SERVER_CONNECTION_PANEL, withWaitLink, TOP_QUERY_COLUMNS, TOP_QUERY_GROUPS, TOP_PROC_COLUMNS, TOP_PROC_GROUPS, serverTrendPanel, seriesTrendPanel, findingsPanel, COLLECTION_LOG_COLUMNS, selectionInside, COLLECTOR_COLUMNS, collectorsUnreadNote, HEAVIEST_COLUMNS, PG_WRAPAROUND_STATS, PG_XMIN_STATS, PG_SLOT_STATS, PG_STANDBY_STATS, PG_AUTOVACUUM_STATS } from "./server-tabs/shared.js";
import { perfmonPanel, SESSION_STATS, sessionStatsTrendPanel, APPLICATION_COLUMNS, JOB_COLUMNS, JOB_HISTORY_COLUMNS, INDEX_COLUMNS } from "./server-tabs/sql-activity.js";
import { slicedPanel, DEADLOCKS_EMPTY_TEXT, COUNT_SERIES, BLOCKING_REPORT_SERIES, BLOCKING_BY_SOURCE, LOCK_WAIT_SERIES, WAITING_TASK_SERIES, BLOCKED_SESSION_SERIES, BLOCKING_SEVERITY_SERIES, DEADLOCK_SEVERITY_SERIES, BLOCKING_GROUPS, BLOCKING_COLUMNS, DEADLOCK_COLUMNS, deadlockGraphsPanel, BPR_COLUMNS, OBJECT_LOCK_COLUMNS } from "./server-tabs/sql-blocking.js";
import { withPgLogsLink } from "./pg-logs-link.js";
import { SERVER_CHANGE_COLUMNS, DB_CHANGE_COLUMNS, TRACE_FLAG_CHANGE_COLUMNS } from "./server-tabs/sql-changes.js";
import { SERVER_CONFIG_COLUMNS, settingsCopySubtitle, DB_CONFIG_COLUMNS, scopedConfigPanel, QS_HEALTH_COLUMNS, TRACE_FLAG_COLUMNS, AUDIT_COLUMNS, identityCapacityPanels, AGENT_ALERT_SPECS, DATABASE_PROTECTION_SPECS } from "./server-tabs/sql-config.js";
import { SCHEDULER_STATS, CPU_SERIES } from "./server-tabs/sql-cpu.js";
import { HEALTH_CPU_SERIES, HEALTH_ENTRY_COLUMNS, SEVERE_ERROR_COLUMNS, SCHEDULER_ISSUE_COLUMNS, IO_ISSUE_COLUMNS, CPU_TASK_COLUMNS, MEMORY_CONDITION_COLUMNS, MEMORY_CONDITION_GROUPS, MEMORY_BROKER_COLUMNS, SIGNIFICANT_WAIT_COLUMNS, MEMORY_OOM_COLUMNS, MEMORY_OOM_GROUPS, DEFAULT_TRACE_COLUMNS, defaultTraceByEventNote } from "./server-tabs/sql-events.js";
import { pickCollector, collectionLogPanel } from "./server-tabs/sql-health.js";
import { fileIoPanel, TEMPDB_SERIES, FILE_IO_COLUMNS, DB_SIZE_COLUMNS, TABLE_SIZE_COLUMNS, PVS_COLUMNS } from "./server-tabs/sql-io.js";
import { MEMORY_STATS, PLAN_CACHE_STATS, MEMORY_SERIES, CLERK_COLUMNS, GRANT_WINDOW_COLUMNS, SEMAPHORE_WINDOW_COLUMNS, GRANT_COLUMNS, SEMAPHORE_COLUMNS, memoryClerksTrendPanel, memoryPressurePanels, CACHE_TYPE_COLUMNS } from "./server-tabs/sql-memory.js";
import { overviewStripsPanel, dailySummaryPanels, OVERVIEW_STATS } from "./server-tabs/sql-overview.js";
import { topQueriesPanel, tagFilteredCard, slicedTagCard, DURATION_SERIES, EXECUTION_RATE_SERIES, activeQueriesPanel, QUERY_STORE_REGRESSION_GROUPS, orderRegressionRows, qsWaitsWithDelta, QUERY_STORE_REGRESSION_COLUMNS, QUERY_HEATMAP_COLUMNS, QUERY_STORE_COLUMNS, QS_CLUTTER_COLUMNS, QS_OVERHEAD_WAIT_COLUMNS, QS_CLERK_STATS, LONG_QUERY_GROUPS, LONG_QUERY_COLUMNS, PLAN_CORRECTION_GROUPS, PLAN_CORRECTION_COLUMNS, AUTO_TUNING_COLUMNS } from "./server-tabs/sql-queries.js";
import { waitsPanel, waitingTasksPanel, LATCH_COLUMNS, SPINLOCK_COLUMNS, namedTrendPanel } from "./server-tabs/sql-waits.js";
export { serverTrendPanel, seriesTrendPanel } from "./server-tabs/shared.js";
export { perfmonPanel, drawPerfmonTrends, sessionStatsTrendPanel } from "./server-tabs/sql-activity.js";
export { fileIoGrain, fileIoPanel } from "./server-tabs/sql-io.js";
export { pressureEventBuckets, memoryClerksTrendPanel, drawClerkTrends, memoryPressurePanels } from "./server-tabs/sql-memory.js";
export { dailySummaryPanels } from "./server-tabs/sql-overview.js";
export { topQueriesPanel } from "./server-tabs/sql-queries.js";
export { waitsPanel, drawWaitTrends, namedTrendPanel, drawNamedTrends } from "./server-tabs/sql-waits.js";

/* ─────────────────────────── the tabs ─────────────────────────── */

/* #7416 item 11: whether the Long Query Completions grid includes the monitor's own statements (module scope so the rebuild keeps the pick). */
let longQueriesIncludeMonitor = false;

/**
 * The tab registry, in the order the desktop viewer presents them. `build(server, ctx)` returns the tab's nodes;
 * `ctx` is `{ hours, label }` — the page's time range and its human label.
 */
/* #11930: the "what a point covers" note under the Queries tab's trend charts. The lazy placeholder of each trend and the panel it becomes
   both take it from here, so the box that holds the place is as tall as the one that replaces it. */
const QUERIES_TREND_NOTE = "summed";
/* The short system_cpu_note of the system_health CPU chart and its grid. */
const SYSTEM_CPU_NOT_SHOWN_TEXT = "System CPU is not shown for this server: SQL Server on Linux does not report it reliably. SQL CPU is unaffected.";
/* #11930: "grid" is a loading height kind (panels.js LOADING_CLASS, the ranked grid's scroll area), not a viz a descriptor or a stored view can name,
   so it is not in the shipped vocabulary. Top Queries' placeholder and the card it becomes (sql-queries.js topQueriesCard) both hold it.
   #11981: so do the Query Store clutter, Long Query Completions and Plan Corrections tables, which fill the same scroll area on a busy server,
   and the Query Heatmap holds "heatmap" (app.css `.loading-heatmap`). A table that ends empty or failed drops the height. */
const GRID_LOADING_VIZ = "grid";
const HEATMAP_LOADING_VIZ = "heatmap";
/* #7410: the two Index Bloat panels read one tool whose note is a long paragraph (population counts, accuracy figures, the exact-measurement
   command). The page says one sentence and keeps the tool's own text one click away. Its empty reply is not shortened: it warns that the
   daily collector may not have run in a short window, and the page does not drop that. */
const INDEX_BLOAT_PLAIN = {
  noteShort: "These are estimates from catalog statistics, not page reads. An index with a reason in Not Measured has no estimate, which is not the same as healthy.",
};

export const SERVER_TABS = [
  {
    id: "overview",
    label: "Overview",
    build: (server, ctx) => {
      /* #8554: get_daily_summary_range is the slowest read on a server's first visit (2 to 10 s), and the heavy-read gate lets two reads go at
         a time in the order they are asked for, so the longest read is asked for FIRST: built here, before the strips', and placed after the
         findings panel below as before. The strips' trends then take the next slots and the baseline the last. */
      const dailySummary = dailySummaryPanels(server);
      return [
      stat("Overview", "get_server_summary", { server }, OVERVIEW_STATS, SNAPSHOT, 2),
      stat("Server Properties", "get_server_properties", { server }, PROPERTY_STATS, SNAPSHOT, 2, undefined, { placeholderData: ctx.placeholderData || {} }), // no known edition: the loading tiles are the SQL Server set (#12569)
      /* #6291: the desktop Overview's five stacked strips on one time axis and one crosshair. The CPU, Memory, Blocked process
         report and Deadlocks charts that sat here live on the CPU, Memory, Blocking and Deadlocks tabs (and the File I/O tab
         keeps both latency charts), so nothing is unreachable; the strips replace the four separate Overview charts and the File I/O panel. */
      overviewStripsPanel(server, ctx),
      findingsPanel(
        server,
        ctx,
        "No findings in this window. Findings are written by the analysis pass, which needs at least 24 hours of collected history.",
        "grid"
      ),
      /* #2484: today's tile and the month range behind the desktop viewer's Performance Calendar. #3905: both
         from ONE fetch of get_daily_summary_range, today's tile being the range's anchor-day row, where they
         used to be two reads (get_daily_summary beside the range) that cost the store the day's aggregate
         twice per load. See dailySummaryPanels. */
      ...dailySummary,
      ];
    },
  },

  {
    id: "waits",
    label: "Wait Stats",
    build: (server, ctx) => [
      waitsPanel(server, ctx),
      waitingTasksPanel(server, ctx),
      tablePanelPlain(
        "Latch Stats",
        "get_latch_stats",
        { server, hours: ctx.hours, top: 10 },
        "latches",
        LATCH_COLUMNS,
        "",
        "No latch classes accumulated waits in this window."
      ),
      namedTrendPanel(server, ctx, "latch"),
      tablePanelPlain(
        "Spinlock Stats",
        "get_spinlock_stats",
        { server, hours: ctx.hours, top: 10 },
        "spinlocks",
        SPINLOCK_COLUMNS,
        "",
        "No spinlocks recorded collisions in this window."
      ),
      namedTrendPanel(server, ctx, "spinlock"),
    ],
  },

  {
    id: "cpu",
    label: "CPU",
    build: (server, ctx) => [
      linePanel("CPU Utilization", "get_cpu_utilization", { server, hours: ctx.hours }, "samples", "sample_time", CPU_SERIES, {
        format: "pct",
        unit: "%",
        span: 2,
        emptyText: "No CPU samples in this window.",
        hideEmptySeries: true,
        footNoteKey: "host_cpu_note",
      }),
      stat("Scheduler Pressure", "get_cpu_scheduler_pressure", { server }, SCHEDULER_STATS, SNAPSHOT, 2),
      serverTrendPanel(server, ctx, "cpu_scheduler"),
      /* #4231: `noteKey` (#3278) carries `truncation_note` — raw query_stats/procedure_stats are dropped at
         4 days once the rollups are armed, and a window asking further back than that silently served less
         than it asked for. Null when the floor did not bite, the same as every other noteKey panel. */
      rankedCard("queries", (ranking, picker, w, onRow) =>
        tablePanel(
          "Top Queries by " + topRankingLabel(ranking),
          "get_top_queries_by_cpu",
          rankedParams(windowParams({ server, hours: w.hours, top: 20, detail: "full" }, w), ranking, "queries"),
          "queries",
          [...TOP_QUERY_COLUMNS, planColumn(server), statsHistoryColumn("queries", server, w)],
          narrowedLabel(w),
          "No query stats in this window. Delta-based collection needs at least two cycles (~30 minutes) before it reports non-zero values.",
          2,
          "truncation_note",
          ["databases_left_out_note"],
          TOP_QUERY_GROUPS,
          picker,
          null,
          null,
          false,
          onRow
        ),
        { server, ctx }
      ),
      rankedCard("procedures", (ranking, picker, w, onRow) =>
        tablePanel(
          "Top Procedures by " + topRankingLabel(ranking),
          "get_top_procedures_by_cpu",
          rankedParams(windowParams({ server, hours: w.hours, top: 20, detail: "full" }, w), ranking, "procedures"),
          "procedures",
          [...TOP_PROC_COLUMNS, procedurePlanColumn(server), statsHistoryColumn("procedures", server, w)],
          narrowedLabel(w),
          "No procedure stats in this window. Delta-based collection needs at least two cycles (~30 minutes).",
          2,
          "truncation_note",
          ["databases_left_out_note"],
          TOP_PROC_GROUPS,
          picker,
          null,
          null,
          false,
          onRow
        ),
        { server, ctx }
      ),
    ],
  },

  {
    id: "memory",
    label: "Memory",
    build: (server, ctx) => [
      stat("Memory", "get_memory_stats", { server }, MEMORY_STATS, SNAPSHOT, 2),
      linePanel("Memory Trend", "get_memory_trend", { server, hours: ctx.hours }, "trend", "time", MEMORY_SERIES, {
        format: "mb",
        span: 2,
        emptyText: "No memory samples in this window.",
      }),
      memoryClerksTrendPanel(server, ctx),
      serverTrendPanel(server, ctx, "plan_cache"),
      tablePanel(
        "Memory Clerks",
        "get_memory_clerks",
        { server },
        "clerks",
        CLERK_COLUMNS,
        SNAPSHOT,
        "No memory clerks in the latest snapshot — the clerk collector may not have run yet.",
        /* #7416: full width like every other panel on this tab. Half width, alone between full-width panels, left a blank half beside it. */
        2
      ),
      ...memoryPressurePanels(server, ctx),
      /* #3653: TWO READS UNDER ONE WINDOW (#3637), rendered as the two things they are. The memory-grant
         pair answers with `grants[]` - the NEWEST snapshot in the window, one row per pool (per semaphore and
         pool on the semaphore lens), every row stamped with the same instant - and `window[]` - one row per
         pool aggregating EVERY snapshot in the window: the most sessions ever seen waiting and when, the peak
         granted, the floor of available, timeouts and forced grants summed across the window's intervals.

         Until #3653 the Memory Grants panel drew `grants[]` as a LINE chart under the page's range label.
         Every row carried the same collection_time, so the "series" was one x-position with a dot per pool,
         captioned as if it spanned the window - one instant drawn as a trend. The Resource Semaphore table
         beside it told the same lie more quietly: `grants[]` rows under a window subtitle. `window[]` is not a
         series either - it is the window's aggregates per pool, which is what the read chose to store the
         deltas for - so the honest rendering is two TABLES per read, window first: "was there pressure",
         then "is there pressure now", the reading order the read's own description gives.

         #6299 added the per-collection trend that comment said this service did not serve: get_memory_grants
         with `chart: true` answers one point per bucket per pool across the WHOLE window, and the two charts
         below draw that (memory-grant-charts.js). That does not repeat #3653's mistake: the removed chart
         drew `grants[]`, one snapshot's rows all stamped with the same instant, as a window trend; these
         points each carry their own collection time, and a window with no snapshot draws the empty text,
         never a line of zeros. The two tables below are unchanged. */
      ...memoryGrantChartPanels(server, ctx),
      ...fanout("get_memory_grants", { server, hours: ctx.hours }, [
        {
          title: "Memory Grant Pressure",
          subtitle: "per resource pool",
          viz: "table",
          rowsKey: "window",
          columns: GRANT_WINDOW_COLUMNS,
          emptyText: "No memory grant snapshots in this window.",
        },
        {
          title: "Memory Grants",
          subtitle: "latest snapshot, per resource pool",
          viz: "table",
          windowNote: false,
          rowsKey: "grants",
          columns: GRANT_COLUMNS,
          emptyText: "No memory grant snapshot in this window.",
        },
      ]),
      ...fanout("get_resource_semaphore", { server, hours: ctx.hours }, [
        {
          title: "Resource Semaphore Pressure",
          subtitle: "per semaphore and pool",
          viz: "table",
          rowsKey: "window",
          columns: SEMAPHORE_WINDOW_COLUMNS,
          emptyText: "No resource-semaphore snapshots in this window.",
        },
        {
          title: "Resource Semaphore",
          subtitle: "latest snapshot, per semaphore and pool",
          viz: "table",
          windowNote: false,
          rowsKey: "grants",
          columns: SEMAPHORE_COLUMNS,
          emptyText: "No resource-semaphore snapshot in this window.",
        },
      ]),
      ...fanout("get_plan_cache_bloat", { server, hours: ctx.hours }, [
        {
          title: "Plan Cache",
          subtitle: "latest snapshot",
          viz: "stat",
          stats: PLAN_CACHE_STATS,
        },
        {
          title: "Plan Cache by Type",
          subtitle: "latest snapshot",
          windowNote: false,
          viz: "table",
          rowsKey: "cache_types",
          columns: CACHE_TYPE_COLUMNS,
          emptyText: "No plan-cache breakdown in this window.",
        },
      ]),
    ],
  },

  {
    id: "blocking",
    label: "Blocking",
    /* get_blocking_stats, which draws Blocking Severity and Deadlock Severity, takes any window, and its tables keep
       more than this page's widest Range. The note names that Range from the presets (tabNote), so narrowing them
       cannot leave it wrong. */
    note: (widestHours) => "This page shows at most " + daysText(widestHours) + ". A Custom View can show more blocking and deadlock history.",
    noteInfo:
      "Blocked-process reports are shown as their captured XML. A Blocking row's Block chain button shows its lead-blocker tree, " +
      "as the desktop viewer does. A deadlock graph can be drawn from its row.",
    build: (server, ctx) => [
      linePanel("Blocked Process Report Trend", "get_blocking_trend", { server, hours: ctx.hours }, "trend", "time", BLOCKING_REPORT_SERIES, {
        format: "int",
        unit: "reports",
        atTimeItem: "blocking",
        sourceKey: "source",
        bySource: BLOCKING_BY_SOURCE,
        noteKey: "separately_monitored_note",
        emptyText: "No blocked process reports in this window: an empty trend here means none were captured, not that nothing was collected.",
        /* #13750: with the blocked process threshold at 0 only the snapshots looked. The report panel below says why. */
        emptyTextFrom: (data) => (data && data.hints && data.hints.blocked_process_threshold_note ? "No blocking in the DMV snapshots of this window." : null),
      }),
      linePanel("Deadlock Trend", "get_deadlock_trend", { server, hours: ctx.hours }, "trend", "time", COUNT_SERIES, {
        format: "int",
        atTimeItem: "deadlocks",
        noteKey: "separately_monitored_note",
        emptyText: DEADLOCKS_EMPTY_TEXT,
        emptyWins: true,
      }),
      /* #6301 slice 2b: the Blocking and Deadlocks grids sit under a time slicer each (the strips are the two trends' own counts, read once over the
         page range), and a drag on either narrows both grids, the graphs and the report XML for this server together. */
      slicedPanel("blocking", { server, ctx }, (w) =>
        tablePanel(
          "Blocking",
          "get_blocking",
          windowParams({ server, hours: w.hours, limit: 30 }, w, true),
          "events",
          [...BLOCKING_COLUMNS, ...blockingPlanColumns(server), blockChainColumn(server)],
          narrowedLabel(w),
          "No blocking events in this window.",
          2,
          "separately_monitored_note",
          null,
          BLOCKING_GROUPS
        )
      ),
      slicedPanel("deadlocks", { server, ctx }, (w) =>
        tablePanel(
          "Deadlocks",
          "get_deadlocks",
          windowParams({ server, hours: w.hours, limit: 20 }, w, true),
          "deadlocks",
          [...DEADLOCK_COLUMNS, deadlockPlanColumn(server)],
          narrowedLabel(w),
          DEADLOCKS_EMPTY_TEXT,
          2,
          "separately_monitored_note",
          null,
          null,
          null,
          null,
          null,
          true
        )
      ),
      /* #2484: the Current Waits tab the viewer has and the browser did not. ONE read, two panels --
         via fanout, not two linePanel() calls, because the tab must not fetch the same read twice (there is
         a pin for it, and the reason is real: this read returns both series in one payload precisely so
         they cannot be looked at separately). A wait spike with no blocked sessions is a resource wait;
         the same spike with them is contention. */
      ...fanout("get_current_waits_trend", { server, hours: ctx.hours }, [
        {
          title: "Waiting Tasks",
          dbScope: "server",
          viz: "line",
          /* #7571: one row per (time, wait type), so one bar per time with a segment per wait type, not a line through every row. */
          mode: "stacked-bar",
          groupKey: "wait_type",
          subtitle: "Average per collection. A gap means that no task was waiting, or that nothing was collected.",
          rowsKey: "waiting_tasks",
          xKey: "collection_time",
          series: WAITING_TASK_SERIES,
          bucketKey: "bucket_minutes",
          /* #7655: the series is milliseconds of wait, and the legend lists wait types, so the axis is the one place the unit can be. The
             ticks print it in the unit of the largest tick (46,800 ms reads 47 s), as the other duration axes do. */
          format: "ms",
          emptyText:
            "Nothing was waiting in this window.",
        },
        {
          title: "Blocked Sessions",
          subtitle: "Average per collection.",
          viz: "line",
          /* #7571: one row per (time, database): a bar per time, a segment per database. */
          mode: "stacked-bar",
          groupKey: "database_name",
          rowsKey: "blocked_sessions",
          xKey: "collection_time",
          series: BLOCKED_SESSION_SERIES,
          bucketKey: "bucket_minutes",
          /* #7877: each point is the MEAN of the collections in its bucket (0.4 sessions is real), so a fractional format, and not "int", which
             would print 0.4 as 0 and also declare a count axis (whole-number ticks) for a series that is no longer whole. #7974: the mean is over
             every collection that ran, so a database blocked in 1 of 60 is 0.017 and "num1" printed that as 0.0 though blocking happened. "rate"
             keeps up to two decimals from 1 up (2, 1.5, 3.33) and two significant digits below 1 (0.4, 0.017), so only a true 0 reads 0. */
          format: "rate",
          emptyText: "No blocked sessions in this window.",
        },
      ]),
      /* #2484: the aggregate lock-wait lane, the third chart on the viewer's Blocking Trends tab. Charts ONE
         numeric key: since #3897 the read returns the whole LCK family as one bucketed series (its wait_types[]
         legend names the types that waited), where it used to return a row per (collection, wait type) that
         this chart drew as one jagged line. get_wait_trend can chart one LCK type; this is the whole family. */
      linePanel("Lock Waits", "get_lock_wait_trend", { server, hours: ctx.hours }, "trend", "collection_time", LOCK_WAIT_SERIES, {
        /* #7655: milliseconds of lock wait per second of wall time. The caption names the unit; the ticks are the chart's own whole-number
           axis, grouped in thousands (3,000) and carrying the decimals a small step needs (#6158), as the Memory Clerks axis does. */
        unit: "ms/sec",
        atTimeItem: "blocking",
        emptyText:
          "No lock waits in this window.",
      }),
      /* #2484: severity, the companion to the two count trends at the top of this tab. One read, two
         charts, via fanout for the same reason as above. */
      ...fanout("get_blocking_stats", { server, hours: ctx.hours }, [
        {
          title: "Blocking Severity",
          viz: "line",
          atTimeItem: "blocking",
          sourceKey: "source",
          rowsKey: "blocking_duration",
          windowKey: "windows.blocking",
          xKey: "time",
          series: BLOCKING_SEVERITY_SERIES,
          /* DMV snapshots hold no event of a separately monitored database, and a picked database shows its own events alone. */
          noteFrom: (data) => (data.source === "DMV snapshot" || data.database_name ? null : data.separately_monitored_note),
          emptyText:
            "No blocking in this window.",
        },
        {
          title: "Deadlock Severity",
          dbScope: "unfiltered",
          viz: "line",
          atTimeItem: "deadlocks",
          rowsKey: "deadlock_severity",
          windowKey: "windows.deadlocks",
          xKey: "time",
          series: DEADLOCK_SEVERITY_SERIES,
          noteKey: "separately_monitored_note",
          /* A deadlock stored with no graph has no wait time, so this panel can be empty while the Deadlocks grid has rows. */
          emptyText: "No deadlock wait times in this window.",
          emptyWins: true,
        },
      ]),
      slicedPanel("deadlocks", { server, ctx }, (w) => deadlockGraphsPanel(server, w), false),
      slicedPanel(
        "blocking",
        { server, ctx },
        (w) =>
          tablePanel(
            "Blocked Process Reports",
            "get_blocked_process_xml",
            windowParams({ server, hours: w.hours, limit: 5 }, w, true),
            "reports",
            BPR_COLUMNS,
            narrowedLabel(w),
            "No blocked-process report XML in this window. The report is only written when the blocked process threshold is configured on the target.",
            2,
            null,
            /* #7545: why some rows have no XML, from the reply that folded the left-out reports into the grid. */
            ["left_out_note"],
            null,
            null,
            null,
            null,
            false,
            null,
            false,
            /* #13750: the one place on this tab that says why there are no reports. */
            { emptyNoteKey: "blocked_process_threshold_note" }
          ),
        false
      ),
      tablePanel(
        "Object Contention",
        "get_object_locking",
        { server },
        "objects",
        OBJECT_LOCK_COLUMNS,
        "daily collection",
        "No lock-wait rows recorded. Index and object stats are collected daily.",
        2,
        "optimized_locking_note",
        /* #4925: a master target keeps its separately monitored databases' rows here; this line says why. */
        ["separately_monitored_note"]
      ),
    ],
  },

  {
    id: "io",
    label: "File I/O",
    build: (server, ctx) => [
      fileIoPanel(server, ctx),
      tablePanelPlain(
        "File I/O Stats",
        "get_file_io_stats",
        { server },
        "files",
        FILE_IO_COLUMNS,
        SNAPSHOT,
        "No file I/O rows in the latest snapshot."
      ),
      linePanel("tempdb", "get_tempdb_trend", { server, hours: ctx.hours }, "trend", "time", TEMPDB_SERIES, {
        format: "mb",
        span: 2,
        emptyText: "No tempdb samples in this window.",
        /* #8881: no "Log used" line while no point has a log reading, and one plain line on the oldest open tempdb log transaction when the newest collection has a holder. */
        hideEmptySeries: true,
        captionKey: "log_holder_note",
      }),
      /* `noteKey` carries the read's own note when a Hyperscale log file is in the snapshot: its size is n/a
         (log service) and it is left out of these totals, so the page says so instead of looking short. */
      tablePanel(
        "Database Sizes",
        "get_database_sizes",
        { server },
        "databases",
        DB_SIZE_COLUMNS,
        SNAPSHOT,
        "No database sizes in the latest snapshot.",
        1,
        "note"
      ),
      tablePanelPlain(
        "Table & Index Sizes",
        "get_table_index_sizes",
        { server },
        "tables",
        TABLE_SIZE_COLUMNS,
        "daily collection",
        "No object size rows recorded. Index and object stats are collected daily."
      ),
      tablePanel(
        "Persistent Version Store",
        "get_pvs_stats",
        { server },
        "databases",
        PVS_COLUMNS,
        SNAPSHOT,
        "No PVS rows. The collector reads a SQL Server 2019+ DMV, and a server with Accelerated Database Recovery off has nothing to report.",
        2,
        /* A database held only as an availability group secondary copy has no row here; the read says so, with rows and without (#13781). */
        "secondary_replica_note",
        null,
        null,
        null,
        null,
        null,
        false,
        null,
        false,
        { noteOnEmpty: true }
      ),
    ],
  },

  /* #6296, #6297: the desktop's File I/O Throughput sub-tab and tempdb charts. Their own tab, not panels on File I/O: get_server_trend
     reaches 7 days where the File I/O tab's reads reach 30, and a tab's reach is the smallest of its reads. */
  {
    id: "iotrends",
    label: "I/O Trends",
    build: (server, ctx) => [
      seriesTrendPanel(server, ctx, "file_io_throughput"),
      serverTrendPanel(server, ctx, "tempdb_size"),
      seriesTrendPanel(server, ctx, "tempdb_file_io"),
    ],
  },

  {
    id: "queries",
    label: "Queries",
    note: "Fetching a plan from the server's cache now and running a query again for its actual plan are in the desktop viewer.",
    noteInfo: "They need a plan renderer and a connection back to the monitored server. Apart from the Active Queries live read (Run live now, for accounts that can edit; otherwise use the viewer's Current Active Queries), this page only shows collected data.",
    build: (server, ctx) => [
      lazyPanel({ title: "Active Queries", viz: "table", pickerReserve: true }, () => activeQueriesPanel(server, ctx)),
      /* #2484: the viewer's Performance Trends tab is four charts over three reads. Duration and the
         execution rate come from ONE payload -- via fanout, not two linePanel() calls, because the tab must not
         fetch the same read twice. They get separate charts rather than separate series because ms/sec and
         executions/sec are two units, and one y-domain cannot hold both honestly. */
      ...lazyPanels([{ title: "Query Duration Trend", viz: "line", noteKind: QUERIES_TREND_NOTE }, { title: "Executions per Second", viz: "line", noteKind: QUERIES_TREND_NOTE }], () => fanout("get_query_duration_trend", { server, hours: ctx.hours }, [
        {
          title: "Query Duration Trend",
          viz: "line",
          rowsKey: "trend",
          xKey: "time",
          series: DURATION_SERIES,
          format: "mspersec",
          unit: "ms/sec",
          span: 2,
          /* #7692: rows exist only where queries ran, so the gap rule needs the reply's bucket. */
          bucketKey: "bucket_minutes",
          noteKind: QUERIES_TREND_NOTE,
          emptyText: "No query duration samples in this window.",
          /* #11930: an empty trend keeps the chart's reserved height, so the panels below do not move up when one of these ends empty. */
          holdHeight: true,
        },
        {
          title: "Executions per Second",
          viz: "line",
          rowsKey: "trend",
          xKey: "time",
          series: EXECUTION_RATE_SERIES,
          span: 2,
          bucketKey: "bucket_minutes",
          noteKind: QUERIES_TREND_NOTE,
          emptyText: "No query executions recorded in this window.",
          holdHeight: true,
        },
      ])),
      lazyPanel({ title: "Procedure Duration Trend", viz: "line", noteKind: QUERIES_TREND_NOTE }, () => linePanel(
        "Procedure Duration Trend",
        "get_procedure_duration_trend",
        { server, hours: ctx.hours },
        "trend",
        "time",
        DURATION_SERIES,
        {
          format: "mspersec",
          unit: "ms/sec",
          span: 2,
          bucketKey: "bucket_minutes",
          noteKind: QUERIES_TREND_NOTE,
          emptyText:
            "No stored-procedure activity in this window. A server that runs no stored procedures shows nothing here.",
          holdHeight: true,
        }
      )),
      lazyPanel({ title: "Query Store Duration Trend", viz: "line" }, () => linePanel(
        "Query Store Duration Trend",
        "get_query_store_duration_trend",
        { server, hours: ctx.hours },
        "trend",
        "time",
        DURATION_SERIES,
        {
          format: "mspersec",
          unit: "ms/sec",
          span: 2,
          seamKey: "routing.raw_from",
          seamCaption: queryStoreSeamCaption,
          replyCaption: queryStorePartialCaption,
          markPoint: queryStorePartialPoint,
          markText: "Read only in part",
          emptyText:
            "No Query Store activity in this window.",
          holdHeight: true,
        }
      )),
      /* #2520: the same table this tab always had, now with the drill-down attached. The CPU tab keeps the
         plain table — the drill-down belongs where the second question gets asked, and two of these would
         mean two fetches of get_top_queries_by_cpu for one page's worth of the same twenty rows. */
      lazyPanel({ title: "Top Queries", viz: GRID_LOADING_VIZ, pickerReserve: true }, () => topQueriesPanel(server, ctx)),
      /* #4231: same `truncation_note` disclosure as the CPU tab's plain tables. */
      lazyPanel({ title: "Top Procedures", viz: GRID_LOADING_VIZ, pickerReserve: true }, () => rankedCard("procedures", (ranking, picker, w, onRow) =>
        tablePanel(
          "Top Procedures by " + topRankingLabel(ranking),
          "get_top_procedures_by_cpu",
          rankedParams(windowParams({ server, hours: w.hours, top: 20, detail: "full" }, w), ranking, "procedures"),
          "procedures",
          [...TOP_PROC_COLUMNS, procedurePlanColumn(server), statsHistoryColumn("procedures", server, w)],
          narrowedLabel(w),
          "No procedure stats in this window. Delta-based collection needs at least two cycles (~30 minutes).",
          2,
          "truncation_note",
          ["databases_left_out_note"],
          TOP_PROC_GROUPS,
          picker,
          null,
          null,
          false,
          onRow,
          false,
          { loadingViz: GRID_LOADING_VIZ }
        ),
        { server, ctx }
      )),
      /* #6301: under the time slicer. The grid reads the slicer's window (`w`), the History button on a row reads that same window, and a row pick
         overlays that query's history on the strip. */
      lazyPanel({ title: "Query Store", viz: GRID_LOADING_VIZ, pickerReserve: true }, () => slicedTagCard(
        "querystore",
        { server, ctx },
        (picker, w, onRow) =>
          tablePanel(
            "Query Store",
            "get_query_store_top",
            withTagPick(windowParams({ server, hours: w.hours, top: 20 }, w), "querystore"),
            "queries",
            [...QUERY_STORE_COLUMNS, queryStorePlanColumn(server), queryStoreHistoryColumn(server, w)],
            narrowedLabel(w),
            "No interval in this list began in this window.",
            2,
            "truncation_note",
            /* #5094: when whole days came from the daily summary the answer says so (`approximate`), and its note is
               drawn above the grid as text, so the totals are not read as exact. Null (no line) on an exact answer. */
            ["approximation_note", "query_store_error_note"],
            null,
            picker,
            null,
            null,
            false,
            onRow,
            false,
            { loadingViz: GRID_LOADING_VIZ }
          ),
        true
      )),
      /* #2484: the Query Store Regressions tab -- the only tab in the per-server page that was entirely
         unreachable from a browser rather than merely reduced. Built with tablePanel(), not an object literal:
         mount() stringifies anything it cannot consume, so a literal renders as [object Object] and never
         fetches the read at all. */
      lazyPanel({ title: "Query Store Regressions", viz: GRID_LOADING_VIZ }, () => tablePanel(
        "Query Store Regressions",
        "get_query_store_regressions",
        { server, hours: ctx.hours, limit: 50 },
        "regressions",
        QUERY_STORE_REGRESSION_COLUMNS,
        "",
        "No query regressed against its baseline in this window. A server with no earlier history has nothing to compare against.",
        2,
        /* #6654, #7538, #7651: the read leaves out databases the server dropped; the strip says so and lists their names from the reply's
           `databases_left_out` (drawn on an empty answer too, panels.js, util.js leftOutNoteText). */
        "databases_left_out_note",
        null,
        QUERY_STORE_REGRESSION_GROUPS,
        null, null, null, false, null, false,
        /* #7729: severity first, then the duration added. */
        { orderRows: orderRegressionRows, loadingViz: GRID_LOADING_VIZ }
      )),
      /* #3797: the clutter view. ONE fetch, three panels — the per-database rows, the per-server QDS wait
         block and the per-server memory clerks — because the read composes four arms over two raw hypertables
         and three separate fetches of it would pay for that three times on one tab (the fanout() reason).

         include_fleet_median is deliberately NOT sent. It walks query_store_stats and wait_stats fleet-wide
         over the window, which on a large store is the read deadline's whole budget, and a server tab is a
         per-server question; fleet_median therefore reads null here with the payload's own note saying it was
         not computed, which an agent calling the tool can ask for and this page does not.

         The last two panels are SERVER blocks beside DATABASE rows, and their titles say so: the QDS_* waits
         and the Query Store memory clerks are instance-wide, and nothing on this page attributes them to a
         database. Each shows the payload's own note as its notice — the wait block because the proxy is the
         NON-sleep QDS types only and a reader who takes it for the whole of Query Store's cost is reading it
         wrong, the clerks because their absence is a RANK (outside the collector's top 25) and not a zero. */
      ...lazyPanels([{ title: "Query Store Clutter", viz: GRID_LOADING_VIZ }, { title: "Query Store Overhead (per server)", viz: "table" }, { title: "Query Store Memory Clerks", viz: "stat", span: 1 }], () => fanout("get_query_store_clutter", { server, hours: ctx.hours, limit: 50 }, [
        {
          title: "Query Store Clutter",
          subtitle: "per database, worst first",
          viz: "table",
          loadingViz: GRID_LOADING_VIZ,
          rowsKey: "databases",
          floorKey: "window",
          /* #9382: the window block carries a span per arm. This panel's plan churn is the arm that can be cut here, so a cut wait arm draws nothing. */
          armSpan: { key: "plan_churn_effective_hours_back", subject: "Plan churn" },
          columns: QS_CLUTTER_COLUMNS,
          noteKey: "server_note",
          /* #7538, #7651: the read leaves out databases the server dropped; the strip names them. */
          moreNoteKeys: ["databases_left_out_note"],
          noteShort: "Every database here that has Query Store is a readable secondary, so its Query Store is a copy of the primary's and no verdict is given for it. Read the primary for the clutter. The overhead panels below are still measured on this server.",
          emptyText:
            "No Query Store rows, no Query Store collection run and no Query Store health capture for this " +
            "server in this window. The read says which of those it found rather than showing an empty grid.",
        },
        {
          title: "Query Store Overhead (per server)",
          dbScope: "server",
          viz: "table",
          rowsKey: "qs_overhead.wait_stats.included",
          windowKey: "qs_overhead.wait_stats.window",
          floorKey: "window",
          armSpan: { key: "wait_effective_hours_back", subject: "The QDS wait table" },
          columns: QS_OVERHEAD_WAIT_COLUMNS,
          /* #7729: a wait with no delta in the window is left out, so the empty sentence prints when none has one. */
          orderRows: qsWaitsWithDelta,
          noteKey: "qs_overhead.wait_stats.excluded_note",
          noteQuiet: true,
          noteShort: "Query Store's idle sleep waits are left out of this table on purpose. It lists only the waits that cost something, and it is not the whole of Query Store's cost.",
          emptyText:
            "No non-sleep QDS_* wait deltas in this window. Query Store's four sleep waits are dropped at " +
            "collection on purpose, so their absence here is the filter working, not a quiet server.",
        },
        {
          title: "Query Store Memory Clerks",
          subtitle: SNAPSHOT,
          span: 1,
          dbScope: "server",
          viz: "stat",
          stats: QS_CLERK_STATS,
          noteKey: "qs_overhead.memory_clerk.note",
          noteQuiet: true,
          /* #7410: no emptyText. When every tile is blank the note already says why (no capture, or outside the top 25), and an empty sentence under it said the same thing twice. */
        },
      ])),
      /* #2484, #6293: the Query Heatmap, drawn as the Viewer draws it: a colour grid of query counts by time and
         magnitude bucket, with a metric picker and a "Show as table" switch to the table of the same cells (the
         earlier #2484 design kept the plot desktop-only; that is overruled). The card is in pages/query-heatmap.js. */
      lazyPanel({ title: "Query Heatmap", viz: HEATMAP_LOADING_VIZ, pickerReserve: true }, () => queryHeatmapCard({
        server,
        hours: ctx.hours,
        label: "",
        columns: QUERY_HEATMAP_COLUMNS,
        /* #7410: a true negative says this sentence, and the tool's text (it names the database_name filter and the second cycle) is behind "More detail". */
        emptyLine: true,
        emptyText:
          "No query ran in this window. A quiet server looks like this, and so does a database filter that matches nothing.",
      })),
      lazyPanel({ title: "Long Query Completions", viz: GRID_LOADING_VIZ, pickerReserve: true }, () => tagFilteredCard("longqueries", (picker, redraw) => {
        /* #7416 item 11: the monitor's own statements are left out by default (on an idle server every long completion is
           the monitor's). This switch sends include_monitor so a slow collector run can still be looked at. The pick lives
           at module scope so the 60 s rebuild keeps it. */
        picker.appendChild(
          pickerControl(
            "Monitor statements",
            [{ value: "hide", label: "Left out" }, { value: "show", label: "Included" }],
            (value) => {
              longQueriesIncludeMonitor = value === "show";
              redraw();
            },
            longQueriesIncludeMonitor ? "show" : "hide"
          )
        );
        return tablePanel(
          "Long Query Completions",
          "get_long_query_completions",
          withTagPick({ server, hours: ctx.hours, limit: 30, ...(longQueriesIncludeMonitor ? { include_monitor: true } : {}) }, "longqueries"),
          "completions",
          LONG_QUERY_COLUMNS,
          "",
          "No long-running completions in this window. This collector is opt-in and off by default.",
          2,
          null,
          null,
          LONG_QUERY_GROUPS,
          picker,
          null,
          null,
          false,
          null,
          false,
          { loadingViz: GRID_LOADING_VIZ, offLine: "Off: it adds load on busy servers. Turn it on in Admin, Collector Schedules." }
        );
      })),
      /* One read, two panels. get_plan_corrections returns both arrays, and automatic_tuning comes from an
         unconditional latest-snapshot query that ignores hours/limit entirely — so the second fetch was paying
         for the recommendations work twice to render a slice that never varied with the window. */
      ...lazyPanels([{ title: "Plan Corrections", viz: GRID_LOADING_VIZ }, { title: "Automatic Tuning", viz: "table", span: 1 }], () => fanout("get_plan_corrections", { server, hours: ctx.hours, limit: 50 }, [
        {
          title: "Plan Corrections",
          viz: "table",
          loadingViz: GRID_LOADING_VIZ,
          rowsKey: "recommendations",
          columns: PLAN_CORRECTION_COLUMNS,
          groups: PLAN_CORRECTION_GROUPS.groups,
          defaultGroups: PLAN_CORRECTION_GROUPS.defaultGroups,
          emptyText: "No tuning recommendations in this window.",
        },
        {
          title: "Automatic Tuning",
          subtitle: SNAPSHOT,
          span: 1,
          viz: "table",
          windowNote: false,
          rowsKey: "automatic_tuning",
          columns: AUTO_TUNING_COLUMNS,
          emptyText: "No per-database FORCE_LAST_GOOD_PLAN state recorded.",
        },
      ])),
    ],
  },

  {
    id: "config",
    label: "Configuration",
    build: (server) => [
      stat("Server Properties", "get_server_properties", { server }, PROPERTY_STATS, SNAPSHOT, 2),
      tablePanel(
        "Configuration Audit",
        "audit_config",
        { server },
        "recommendations",
        AUDIT_COLUMNS,
        SNAPSHOT,
        "The audit found nothing to flag."
      ),
      tablePanel("Server Configuration", "get_server_config", { server }, "settings", SERVER_CONFIG_COLUMNS, SNAPSHOT, "No sp_configure snapshot yet.",
        2, null, null, null, null, null, null, false, null, false, { emptyLine: true, subtitleFrom: settingsCopySubtitle }),
      tablePanelPlain(
        "Database Configuration",
        "get_database_config",
        { server },
        "databases",
        DB_CONFIG_COLUMNS,
        SNAPSHOT,
        "No database configuration snapshot yet."
      ),
      scopedConfigPanel(server),
      tablePanel(
        "Query Store Health",
        "get_query_store_health",
        { server },
        "databases",
        QS_HEALTH_COLUMNS,
        "hourly collection",
        "No Query Store health rows yet."
      ),
      tablePanel(
        "Trace Flags",
        "get_trace_flags",
        { server },
        "trace_flags",
        TRACE_FLAG_COLUMNS,
        SNAPSHOT,
        "No trace flags are enabled on this server.",
        1
      ),
      /* #6873: the last full backup, log backup and CHECKDB per database, one read feeding two panels. The state words, the age text and
         the platform label are the service's (DatabaseProtectionBands), the same ones the Viewer shows. A server with no capture, a
         refused collector or an engine that is not collected answers with its own sentence in each panel. */
      ...fanout("get_database_protection", { server }, DATABASE_PROTECTION_SPECS),
      /* #6874: the SQL Server Agent alerts and the gaps in them, one read feeding three panels. A server with no Agent alerts at all
         (Azure SQL Database, Managed Instance) or whose collector is refused answers with its own sentence in every panel. */
      ...fanout("get_agent_alerts", { server }, AGENT_ALERT_SPECS),
      /* #6875: identity column capacity, one read feeding two panels (the columns, then each database's scan state). */
      ...identityCapacityPanels(server),
    ],
  },

  {
    id: "changes",
    label: "Config Changes",
    build: (server, ctx) => [
      tablePanel(
        "Server Configuration Changes",
        "get_server_config_changes",
        { server, hours: ctx.hours },
        "changes",
        SERVER_CHANGE_COLUMNS,
        "",
        "No server configuration changed in this window."
      ),
      tablePanel(
        "Database Configuration Changes",
        "get_database_config_changes",
        { server, hours: ctx.hours },
        "changes",
        DB_CHANGE_COLUMNS,
        "",
        "No database configuration changed in this window.",
        2, null, null, null, null, null, null, false, null, false,
        { rowsApart: true }
      ),
      tablePanel(
        "Trace Flag Changes",
        "get_trace_flag_changes",
        { server, hours: ctx.hours },
        "changes",
        TRACE_FLAG_CHANGE_COLUMNS,
        "",
        "No trace flags changed in this window."
      ),
      /* #13241, #13242, #13243: what the cloud provider reports for a server on Cloud SQL, Amazon RDS or Azure SQL, one read for four panels. None is drawn on any other SQL Server. */
      ...fanout("get_instance_events", { server, hours: ctx.hours, limit: 50 }, [
        {
          title: "Cloud Instance Events",
          subtitle: "newest 50, from the cloud provider",
          viz: "table",
          rowsKey: "events",
          columns: PG_INSTANCE_EVENT_COLUMNS,
          emptyText: "No cloud event to show in this window.",
          emptyTextFrom: eventsEmptyText("No cloud event to show in this window."),
          emptyLine: true,
          statusKey: "events_status",
          noteKey: "events_note",
          noteFrom: cloudEventsNote,
          noteShort: cloudEventsNoteShort,
          hideWhenNotCollected: true,
        },
        {
          title: "Cloud Instance Metrics",
          subtitle: "newest reading of each metric, from the cloud provider",
          viz: "table",
          rowsKey: "instance_signals",
          floorKey: "panel_starts.instance_signals",
          columns: PG_INSTANCE_SIGNAL_COLUMNS,
          emptyText: "No cloud metric to show in this window.",
          ownCollector: true,
          noteKey: "signals_note",
          noteShort: cloudMetricsNoteShort,
          noteQuiet: cloudMetricsNoteQuiet,
          hideWhenNotCollected: true,
        },
        {
          title: "Cloud Instances",
          subtitle: "latest snapshot, from the cloud provider",
          viz: "table",
          rowsKey: "cluster_members",
          floorKey: "panel_starts.cluster_members",
          columns: PG_INSTANCE_MEMBER_COLUMNS,
          emptyText: "No instance snapshot to show in this window.",
          ownCollector: true,
          noteQuiet: cloudInstancesNoteQuiet,
          statusKey: "cluster_status",
          noteKey: "cluster_note",
          noteFrom: (d) => pgClusterNote(d, cloudInstancesNoteShort),
          noteShort: cloudInstancesNoteShort,
          hideWhenNotCollected: true,
        },
        {
          title: "Cloud Maintenance",
          subtitle: "latest snapshot, from the cloud provider",
          viz: "table",
          rowsKey: "pending_maintenance",
          floorKey: "panel_starts.pending_maintenance",
          columns: PG_INSTANCE_MAINTENANCE_COLUMNS,
          emptyText: "No cloud maintenance to show in this window.",
          ownCollector: true,
          noteQuiet: cloudMaintenanceNoteQuiet,
          noteForEmpty: true,
          statusKey: "cluster_status",
          noteKey: "pending_note",
          noteShort: cloudMaintenanceNoteShort,
          hideWhenNotCollected: true,
        },
      ]),
    ],
  },

  {
    id: "activity",
    label: "Activity",
    /* #9220: Running Jobs words its empty state by the fleet card's is_online (ctx.offline), so a card that flips it repaints this tab's
       panels. No other tab reads ctx.offline, and a first visit on one of them keeps the reads it started before the card arrived. */
    readsOffline: true,
    build: (server, ctx) => [
      perfmonPanel(server, ctx),
      sessionStatsTrendPanel(server, ctx),
      ...fanout("get_session_stats", { server }, [
        { title: "Sessions", subtitle: SNAPSHOT + ", monitor sessions left out", viz: "stat", stats: SESSION_STATS },
        {
          title: "Sessions by Application",
          subtitle: SNAPSHOT + ", monitor sessions left out",
          viz: "table",
          rowsKey: "applications",
          columns: APPLICATION_COLUMNS,
          emptyText: "No application rows in the latest session snapshot.",
        },
      ]),
      tablePanel(
        "Running Jobs",
        "get_running_jobs",
        { server },
        "jobs",
        JOB_COLUMNS,
        SNAPSHOT,
        runningJobsEmptyText(ctx),
        2,
        null,
        null,
        null,
        null,
        null,
        null,
        ctx.offline === true
      ),
      tablePanel(
        "Job History",
        "get_job_history",
        { server, hours: ctx.hours, limit: 100 },
        "runs",
        JOB_HISTORY_COLUMNS,
        "newest 100 runs, steps and job outcomes",
        "No SQL Agent job runs were retained in this window."
      ),
      tablePanel(
        "Index Usage",
        "get_index_usage",
        { server },
        "indexes",
        INDEX_COLUMNS,
        "daily collection",
        "No index usage rows recorded. Index and object stats are collected daily.",
        2,
        "readable_secondary_note",
        null,
        null,
        null,
        null,
        null,
        false,
        null,
        false,
        { emptyLine: true }
      ),
    ],
  },

  {
    id: "events",
    label: "System Events",
    note:
      "From the system_health session and default trace.",
    build: (server, ctx) => [
      /* The CPU chart reads the whole window as time buckets (chart: true, #6158); a limit of 50 drew only the newest
         few hours of a day. The entries table below keeps the newest-rows read. */
      ...fanout("get_health_parser_system_health", { server, hours: ctx.hours, chart: true }, [
        {
          title: "system_health CPU",
          viz: "line",
          rowsKey: "entries",
          xKey: "event_time",
          series: HEALTH_CPU_SERIES,
          format: "pct",
          unit: "%",
          /* #7416 item 1: on SQL Server on Linux the read leaves System CPU out and says why here. */
          noteKey: "system_cpu_note",
          noteShort: SYSTEM_CPU_NOT_SHOWN_TEXT,
          /* #7593: the note says System CPU is not shown, so the legend does not list it either. */
          dropWhenNote: ["system_cpu_utilization"],
          emptyText: "No system_health entries in this window.",
        },
        /* The Corruption and Contention Events charts (#6295), off the same fetch. */
        ...systemEventsChartSpecs(""),
      ], { text: COUNTERS_INTRO, when: counterChartsDrawn }),
      ...fanout("get_health_parser_system_health", { server, hours: ctx.hours, limit: 50 }, [
        {
          title: "system_health Entries",
          viz: "table",
          rowsKey: "entries",
          columns: HEALTH_ENTRY_COLUMNS,
          noteKey: "system_cpu_note",
          noteShort: SYSTEM_CPU_NOT_SHOWN_TEXT,
          dropWhenNote: ["system_cpu_utilization"],
          emptyText: "No system_health entries in this window.",
        },
      ]),
      tablePanel(
        "Severe Errors",
        "get_health_parser_severe_errors",
        { server, hours: ctx.hours, limit: 50 },
        "errors",
        SEVERE_ERROR_COLUMNS,
        "Severity 19 and higher",
        "No severe errors in this window, which is the healthy state."
      ),
      tablePanel(
        "Scheduler Issues",
        "get_health_parser_scheduler_issues",
        { server, hours: ctx.hours, limit: 50 },
        "issues",
        SCHEDULER_ISSUE_COLUMNS,
        "",
        "No scheduler issues in this window, which is the healthy state.",
        2,
        /* #7688: on SQL Server on Linux the read leaves Other-Process CPU and Idle out (idle reads 0 there) and says why here. */
        "system_cpu_note"
      ),
      tablePanel(
        "I/O Issues",
        "get_health_parser_io_issues",
        { server, hours: ctx.hours, limit: 50 },
        "issues",
        IO_ISSUE_COLUMNS,
        "Warnings with pending I/O",
        "No I/O issues in this window, which is the healthy state."
      ),
      tablePanel(
        "CPU Tasks",
        "get_health_parser_cpu_tasks",
        { server, hours: ctx.hours, limit: 50 },
        "events",
        CPU_TASK_COLUMNS,
        "",
        "No CPU task events in this window."
      ),
      tablePanel(
        "Memory Conditions",
        "get_health_parser_memory_conditions",
        { server, hours: ctx.hours, limit: 50 },
        "events",
        MEMORY_CONDITION_COLUMNS,
        "Low physical memory",
        "No memory condition events in this window.",
        2, null, null, MEMORY_CONDITION_GROUPS
      ),
      tablePanel(
        "Memory Broker",
        "get_health_parser_memory_broker",
        { server, hours: ctx.hours, limit: 50 },
        "events",
        MEMORY_BROKER_COLUMNS,
        "Target shrinks",
        "No memory broker events in this window."
      ),
      tablePanel(
        "Memory Node OOM",
        "get_health_parser_memory_node_oom",
        { server, hours: ctx.hours, limit: 50 },
        "events",
        MEMORY_OOM_COLUMNS,
        "",
        "No memory node OOM events in this window, which is the healthy state.",
        2, null, null, MEMORY_OOM_GROUPS
      ),
      /* #2484: the ninth member of the get_health_parser_* family. Built with tablePanel(), not a bare object
         literal -- mount() stringifies anything it cannot consume, so a literal renders as [object Object]
         and never fetches the read at all. */
      tablePanel(
        "Significant Waits",
        "get_health_parser_significant_waits",
        { server, hours: ctx.hours, limit: 50 },
        "waits",
        withWaitLink(SIGNIFICANT_WAIT_COLUMNS, server, "event_time"),
        "Waits of 500 ms or longer",
        "No significant waits (500 ms or longer on a non-idle wait type) in this window."
      ),
      tablePanel(
        "Default Trace",
        "get_default_trace_events",
        /* #7729: 100 rows cut a 105-event window and one event filled all 100 of a 143-event one. 1000 is the read's ceiling, and the note
           under the heading counts every event in the window, so the page still says what a capped window left out. */
        { server, hours: ctx.hours, limit: 1000 },
        "events",
        DEFAULT_TRACE_COLUMNS,
        "",
        "No significant default trace events in this window.",
        2, null, null, null, null, null, null, false, null, false,
        { noteFrom: defaultTraceByEventNote, noteQuiet: true }
      ),
    ],
  },

  {
    id: "health",
    label: "Collection Health",
    build: (server, ctx) => [
      /* #5941: "Run all collectors now" (an edit seat only) and the status and results of any run started here. */
      collectorRunBar(server, ctx.serverId),
      /* One read, three panels. get_collection_health rolls up seven days of collector logs AND computes sweep
         pressure; these are three slices of that single payload, so three descriptors meant running the tab's
         heaviest query three times to open it. */
      ...fanout("get_collection_health", { server }, [
        SERVER_CONNECTION_PANEL,
        { title: "Sweep Pressure", subtitle: "trailing 7 days", viz: "stat", stats: SWEEP_STATS },
        /* #5735: the collection loop's skipped slots, from the same get_collection_health read (its `skipped_cycles`
           block, always present: count 0 is a real answer). Its own panel because its window is 24 hours, not the 7 days
           beside it. */
        SKIPPED_CYCLES_PANEL,
        /* #3013: the alerting layer's own store reads, which appear on no other health surface. Its own
           panel rather than a tile on Sweep Pressure specifically because of the SUBTITLE: these figures are
           in-memory counts since the service started, and inheriting "trailing 7 days" would have made the
           panel assert a window it did not measure. Shared const so the SQL Server and PostgreSQL tabs cannot
           drift apart on it. */
        ALERT_READ_PANEL,
        COLLECTION_CAVEATS_PANEL,
        {
          title: "Collectors",
          subtitle: "trailing 7 days",
          viz: "table",
          rowsKey: "collectors",
          rowsWhenUnavailable: true,
          columns: [...COLLECTOR_COLUMNS, ...runNowColumns(server, ctx.serverId)],
          noteFrom: collectorsUnreadNote,
          /* Click-through 10: worst first, not A to Z. */
          orderRows: worstFirst,
          emptyText: "No collection log rows for this server yet.",
          /* #5227: a row is the way into that collector's run history (the Collection Log below). */
          onRow: (row, tr) => {
            if (!row || !row.collector) return;
            tr.style.cursor = "pointer";
            tr.setAttribute("title", "Show the runs of " + row.collector + " in the Collection Log below");
            /* Enter/Space as well as a click; a click that ends a text selection inside the row is the user copying, not picking. */
            makeActivatable(tr, (e) => {
              if (e && e.type === "click" && selectionInside(tr)) return;
              pickCollector(server, row.collector);
            });
          },
        },
        {
          title: "Heaviest Collectors",
          subtitle: "trailing 7 days",
          viz: "table",
          rowsKey: "sweep_pressure.heaviest_collectors",
          columns: HEAVIEST_COLUMNS,
          emptyText: "No per-collector timings recorded yet.",
        },
      ]),
      /* #2484: the RAW per-run log under the rollup above. Its own read, not a slice of the fanout --
         the rollup aggregates seven days into one row per collector, and no projection of it can give
         back the individual runs. This is the tab people reach for when the rollup says HEALTHY and
         collection still looks wrong, and until now the WPF viewer was the only way to it. */
      collectionLogPanel(server, ctx),
      /* #6298: the desktop's Duration Trends chart, the longest run of each collector over the range. */
      seriesTrendPanel(server, ctx, "collector_duration"),
    ],
  },

  /* #4843: the desktop viewer's analysis Recommendations view (pages/analysis-findings.js). */
  analysisFindingsTab,
];

/* ─────────────────────────── the PostgreSQL tabs ─────────────────────────── */

/**
 * The PostgreSQL registry (#2530). EIGHT tabs against the SQL Server registry's twelve, and the difference is the
 * design rather than a shortfall: parity was explicitly not the constraint. Bloat, wraparound, the xmin horizon
 * and autovacuum have no SQL Server analogue and are what actually pages a PostgreSQL DBA; tempdb, Query Store,
 * trace flags, plan cache and the system_health ring buffer have no PostgreSQL analogue, and rendering them at a
 * PostgreSQL target is the defect this registry removes rather than a shape to reproduce.
 *
 * Every get_pg_* read the service serves lands on exactly one of these tabs, and a pin asserts it in both
 * directions — derived from the dispatch, so a NEW PostgreSQL read cannot ship reachable only through MCP,
 * which is how the first eight spent three releases. It has already caught one: #2539's
 * get_pg_database_stats landed on dev while this was in review, and the pin refused the merge until the
 * Activity tab showed it.
 *
 * THE ENGINE-NEUTRAL BORROWING, and why it is only three reads. get_collection_health, get_collection_log and
 * get_analysis_findings read the collection log and the findings store — neither is a SQL Server collector's
 * output — so they answer a PostgreSQL target honestly and are the same panels the SQL Server Overview and
 * Collection Health tabs build. Nothing else is shared. get_server_summary and get_daily_summary LOOK
 * engine-neutral and are not: they roll up SQL Server wait types, memory pressure and deadlocks, and at a
 * PostgreSQL target they answer `not_collected` (#7159) with a sentence naming the engine, since there are no SQL Server signals to roll up.
 */
export const POSTGRES_TABS = [
  {
    id: "overview",
    label: "Overview",
    build: (server, ctx) => [
      /* The vitals are the three Tier 0 outage predictors plus the backlog that feeds two of them, as tiles
         rather than the tables the owning tabs carry: the question on a triage screen is "is anything wrong",
         not "which table". Each read is fetched again by the tab that owns it — the same deliberate duplication
         the SQL Server Overview makes with file I/O and findings. The cost is one read per tab actually opened;
         the alternative is an Overview that cannot answer its own question. */
      momentStat(
        "Freeze Headroom",
        "get_pg_wraparound_risk",
        { server, hours: ctx.hours },
        PG_WRAPAROUND_STATS,
        "",
        1,
        "No freeze-headroom samples in this window."
      ),
      /* #2719, #12289, #12299: Aurora and plain Amazon RDS from AWS Performance Insights, an Azure flexible server from Azure Monitor, and a Google
         server from Google Cloud Monitoring (#13213). */
      linePanel(
        "Instance CPU",
        "get_pg_cpu_utilization",
        { server, hours: ctx.hours },
        "samples",
        "sample_time",
        PG_CPU_SERIES,
        {
          subtitle: "from the cloud provider's own metrics",
          format: "pct",
          unit: "%",
          emptyText: "No CPU samples in this window. An Amazon Aurora or RDS server needs Performance Insights on. An Azure server needs its Azure resource id and the Monitoring Reader role. A Google server needs its Google resource name and the Monitoring Viewer role.",
          /* Click-through 3: on a server that is not Aurora or RDS the read answers "not collected", and the panel is not drawn. */
          hideWhenNotCollected: true,
          hideEmptySeries: true,
          atTime: false,
        }
      ),
      /* #12100: the host's own CPU, memory, load and data-directory free space for a self-hosted server, through the optional system_stats
         extension. Where the extension is not installed the read answers precondition and its message names CREATE EXTENSION system_stats, which the
         panel shows. An Aurora target answers not collected (the platform does not allow the extension) and the two panels are not drawn. */
      ...fanout("get_pg_host_stats", { server, hours: ctx.hours }, [
        {
          title: "Host",
          subtitle: "self-hosted, from the system_stats extension",
          viz: "stat",
          stats: PG_HOST_STATS,
          span: 2,
          emptyText:
            "No host snapshot in this window. The pg_host_stats collector reads the system_stats extension: run CREATE EXTENSION system_stats in the database the collector connects to, then GRANT monitor_system_stats TO the monitoring login. An Aurora cluster does not allow the extension.",
          hideWhenNotCollected: true,
        },
        {
          title: "Host CPU and Memory",
          subtitle: "CPU is a short sample at each collection",
          viz: "line",
          rowsKey: "series",
          xKey: "at",
          series: PG_HOST_SERIES,
          format: "pct",
          unit: "%",
          span: 2,
          emptyText: "No host snapshot in this window. This needs the system_stats extension: run CREATE EXTENSION system_stats.",
          hideWhenNotCollected: true,
          atTime: false,
        },
      ]),
      momentStat(
        "xmin Horizon",
        "get_pg_xmin_horizon",
        { server, hours: ctx.hours },
        PG_XMIN_STATS,
        "",
        1,
        "Nothing held the xmin horizon back in this window.",
        pgXminClearedText
      ),
      /* The counts are over the rows RETURNED, not over the database: the read ranks worst-first and caps at
         `limit`, and table_count / past_threshold_count / growing_count are all computed after that cap. So the
         subtitle says "worst 20" and the labels say "of those" — a tile reading "20 tables" on a server with
         4,000 tables behind on vacuum would be the most reassuring wrong number on the page. */
      stat(
        "Autovacuum Backlog",
        "get_pg_autovacuum_health",
        { server, hours: ctx.hours, limit: 20 },
        PG_AUTOVACUUM_STATS,
        "worst 20 tables",
        1,
        "No table has pending vacuum or analyze work."
      ),
      stat(
        "Replication Slots",
        "get_pg_replication_slots",
        { server, hours: ctx.hours },
        PG_SLOT_STATS,
        "",
        1,
        "This server has no replication slots. A slot is the thing that retains WAL indefinitely, so none is one fewer way to fill a disk."
      ),
      findingsPanel(
        server,
        ctx,
        "No findings in this window. On a PostgreSQL target the analysis pass writes the three Tier 0 outage predictors — wraparound, the xmin horizon and replication-slot retention — and nothing else yet, so an empty grid here is narrower than it looks."
      ),
      /* The SQL Server registry gives collection health a tab of its own. Six tabs is not enough to spend one
         on it, and on a PostgreSQL target it is the FIRST question anyone asks — eight collectors, several of
         them gated off by major version or by Aurora-ness — so it lands on the Overview instead. One read,
         three panels, for the reason fanout exists. */
      collectorRunBar(server, ctx.serverId),
      ...fanout("get_collection_health", { server }, [
        SERVER_CONNECTION_PANEL,
        { title: "Sweep Pressure", subtitle: "trailing 7 days", viz: "stat", stats: SWEEP_STATS },
        /* #5735: the collection loop's skipped slots, from the same get_collection_health read (its `skipped_cycles`
           block, always present: count 0 is a real answer). Its own panel because its window is 24 hours, not the 7 days
           beside it. */
        SKIPPED_CYCLES_PANEL,
        /* #3013: the alerting layer's own store reads, which appear on no other health surface. Its own
           panel rather than a tile on Sweep Pressure specifically because of the SUBTITLE: these figures are
           in-memory counts since the service started, and inheriting "trailing 7 days" would have made the
           panel assert a window it did not measure. Shared const so the SQL Server and PostgreSQL tabs cannot
           drift apart on it. */
        ALERT_READ_PANEL,
        COLLECTION_CAVEATS_PANEL,
        {
          title: "Collectors",
          subtitle: "trailing 7 days",
          viz: "table",
          rowsKey: "collectors",
          rowsWhenUnavailable: true,
          columns: [...COLLECTOR_COLUMNS, ...runNowColumns(server, ctx.serverId)],
          noteFrom: collectorsUnreadNote,
          /* Click-through 10: worst first, not A to Z. */
          orderRows: worstFirst,
          emptyText: "No collection log rows for this server yet.",
        },
        {
          title: "Heaviest Collectors",
          subtitle: "trailing 7 days",
          viz: "table",
          rowsKey: "sweep_pressure.heaviest_collectors",
          columns: HEAVIEST_COLUMNS,
          emptyText: "No per-collector timings recorded yet.",
        },
      ]),
      tablePanel(
        "Collection Log",
        "get_collection_log",
        { server, hours: ctx.hours, limit: 200 },
        "runs",
        COLLECTION_LOG_COLUMNS,
        "individual runs, newest first, over the selected window",
        "No collector runs in the selected window. A collector gated off for this engine writes no log row at all rather than a zero-row success, so an absence here is the gate working."
      ),
      /* #2629: the extension inventory. On Overview because this is the "what IS this server" tab, and
         because it is the answer to most of the empty panels elsewhere on the page — a state of
         'available' means the files are there and one CREATE EXTENSION fills a grid that currently reads
         as a permanent absence. */
      /* `noteKey` for the same reason the index bloat panel has one (#3434). Rows here are the PRODUCT of
         databases and extension names - 102 names per database on the measured fleet - so 50 rows is one
         database's slice of a multi-database host, and the ordering puts the non-relevant INSTALLED rows
         behind every non-relevant AVAILABLE one, so what the cap removes first is precisely what an
         install census needs. The read computes all of that (#3425): its note carries the truncation
         caveat, the reach verdict saying whether a larger limit would help, and the pointer to
         install_census and database_name. Without the note this page rendered a capped census with no
         caveat at all, which is a weaker version of the same defect - a page that looks complete. */
      ...fanout("get_pg_extensions", { server, hours: ctx.hours, limit: 50 }, [
        {
          title: "Extensions",
          subtitle: "per database, 'available' means CREATE EXTENSION would work",
          viz: "table",
          rowsKey: "extensions",
          columns: PG_EXTENSION_COLUMNS,
          emptyText:
            "No extension inventory in this window. It is collected once a day, so a short window can be empty.",
          noteFrom: (d) => (d && d.truncated === true ? d.note : null),
          noteShort: (d) => "Shows " + fmtInt(d.extension_count) + (d.census && d.census.rows_available != null ? " of " + fmtInt(d.census.rows_available) : "") + " rows. The census below counts every created extension.",
        },
        {
          title: "Extension Install Census",
          subtitle: "One row per created extension on this server",
          viz: "table",
          rowsKey: "install_census",
          columns: PG_EXTENSION_CENSUS_COLUMNS,
          emptyText:
            "Nothing is created on this server beyond what PostgreSQL installs itself, or the inventory has not been collected yet. This census counts only extensions somebody created: the available-but-absent ones are the actionable rows and they sort first in the grid above.",
        },
      ]),
    ],
  },

  {
    id: "activity",
    label: "Activity",

    /* #12278: nothing on this tab is Aurora-only. get_pg_blocking runs everywhere — including on
       standbys, where a recovery conflict is blocking that happens nowhere else — and get_pg_top_queries
       is fed by pg_statement_stats, which since #2625 reads aurora_stat_statements() on Aurora and the core
       pg_stat_statements function elsewhere (AppliesTo is true for every target). */
    build: (server, ctx) => [
      /* One read, three panels, and the FIRST of them is the denominator. get_pg_blocking is a periodic SAMPLE,
         not an event log: PostgreSQL records nothing unless asked, so "no chains" is ambiguous between a quiet
         server and a collector that never ran, and only the capture counts separate them. Showing the chains
         without the counts is the shape of answer this read was built to refuse. */
      ...fanout("get_pg_blocking", { server, hours: ctx.hours, limit: 50 }, [
        {
          title: "Blocking Sampling",
          subtitle: "",
          viz: "stat",
          stats: PG_BLOCKING_STATS,
          span: 2,
        },
        {
          title: "Blocking Chains",
          subtitle: "by root blocker",
          viz: "table",
          rowsKey: "chains",
          columns: pgBlockingChainColumns(server, "get_pg_blocking_tree"),
          noRowsFrom: (data) => pgOnlyCyclesText(data, "(see Lock Cycles)"),
          emptyText: "No blocking chain was sampled in this window.",
        },
        {
          title: "Lock Cycles",
          subtitle: "mutual waits, no root blocker",
          viz: "table",
          rowsKey: "cycles",
          columns: pgBlockingCycleColumns(server),
          emptyText:
            "No lock cycle was sampled in this window.",
        },
      ]),
      /* One fetch, two panels: the eviction pass count and the statement cap in a tile (the figures the desktop
         viewer's note names), then the grid. #4677: the caveat the read builds (null when the counter was read and
         no pass happened, the unknown sentence when it was never observed) renders above the rows. */
      ...pgTopQueryPanels("get_pg_top_queries", server, ctx),
      /* #12757: a track_functions = none server answers precondition, and the panel shows the read's own message naming the setting. */
      tablePanel(
        "Top Functions",
        "get_pg_top_functions",
        { server, hours: ctx.hours, limit: 20 },
        "functions",
        PG_TOP_FUNCTION_COLUMNS,
        "by self time, without called functions",
        "No function activity in this window.",
        2,
        "truncation_note"
      ),
      /* Directly under the query shapes, joined on queryid: a plan only means something beside the
         statement it belongs to. The plan JSON is REDACTED at collection - query text dropped, literals
         replaced - so nothing customer-specific reaches this grid, and the empty text names the usual
         cause rather than implying the server is quiet. The Plan cell shows the row's own redacted JSON;
         no second read. */
      tablePanel(
        "Captured Plans",
        "get_pg_plans",
        { server, hours: ctx.hours, limit: 10 },
        "plans",
        [...withPgQueryLinks(PG_PLAN_COLUMNS, server), pgPlanColumn(server)],
        "grouped by plan shape, plans are redacted",
        "No captured plans in this window."
      ),
      /* #3070: directly under the plans, because it is the answer to the grid above being empty and to the
         deadlock grid further down being empty. The Windows Viewer puts this panel on its Vacuum tab, which
         is a different registry with a different shape; here it belongs beside the two reads whose absence
         it explains, and its own empty text is what stops that explanation being circular. Every facet is
         shown, satisfied ones included — a list of only the failures cannot show that capture is working. */
      tablePanel(
        "Plan Capture Readiness",
        "get_pg_plan_capture_readiness",
        { server, hours: ctx.hours, limit: 25 },
        "facets",
        PG_PLAN_CAPTURE_READINESS_COLUMNS,
        "newest reading, in the order to fix",
        "No readiness check has run for this server in this range."
      ),
      /* #3607: the rest of the logging surface, directly under plan-capture readiness because it is the
         other half of the same onboarding question - is this target telling us everything it could. Judged
         from the newest stored pg_server_config snapshot rather than collected, so it takes no window; the
         read reports the snapshot time as captured_at. Every setting is shown whatever its
         verdict, for the reason the readiness grid shows satisfied facets: a list of only the failures
         cannot show that a target IS instrumented. */
      tablePanel(
        "Logging Settings Audit",
        "get_pg_logging_audit",
        { server },
        "facets",
        PG_LOGGING_AUDIT_COLUMNS,
        "newest configuration snapshot, one row per setting",
        "No configuration snapshot to audit yet. The configuration collector runs hourly, so a server added in the last hour has none, and that says nothing about its logging."
      ),
      /* #12769: who holds the connections, and how the count moves. */
      ...fanout("get_pg_connection_trend", { server, hours: ctx.hours }, pgConnectionTrendSpecs(ctx)),
      pgConnectionBreakdownPanel("get_pg_connections", server, ctx),
      /* Directly UNDER the query shapes, because that is the question it answers (#2539). A statement whose
         time makes no sense from its row count usually spilled, and pg_stat_database's temp counters are the
         only evidence of that we collect — the statement stats themselves cannot see it. The deadlock and
         rollback counters ride along because they come from the same free read; the raw blks_hit / blks_read
         columns do not, because `cache_hit_pct` and the read's own `cache_finding` say what they are for
         without a third and fourth column of block counts to be misread as a workload measure. */
      ...fanout("get_pg_database_stats", { server, hours: ctx.hours, limit: 20 }, [
        {
          title: "Database Activity",
          emptyLine: true,
          subtitle: "totals over active databases",
          viz: "stat",
          stats: PG_DATABASE_STATS,
          span: 2,
          emptyText: "No database recorded transactions, block accesses, temp files or deadlocks in this window.",
        },
        {
          title: "By Database",
          subtitle: "most temp files first, then blocks read",
          viz: "table",
          rowsKey: "databases",
          columns: PG_DATABASE_COLUMNS,
          emptyText:
            "No databases to list.",
        },
        {
          title: "Session Endings by Database",
          subtitle: "PostgreSQL 14 and later",
          viz: "table",
          rowsKey: "databases",
          columns: PG_SESSION_ENDING_COLUMNS,
          noteFrom: pgSessionEndingNote,
          emptyText: "No databases to list.",
        },
      ]),
      /* #2663 the same counters over TIME, directly under the window they summarise. This is where the
         cache hit ratio becomes usable at all: pg_stat_database's counters are cumulative since the last
         reset, so the ratio above is a lifetime average that barely moves - a database that fell off a
         cliff an hour ago still reads 99% because of the weeks behind it. Differenced per interval, the
         cliff is on screen. Same for spills: a weekly total cannot tell one bad afternoon from a leak. */
      ...fanout("get_pg_database_trend", { server, hours: ctx.hours }, pgDatabaseTrendSpecs(ctx)),
      /* #2629: sampled lock activity. On Activity rather than a Blocking tab because PostgreSQL has no
         Blocking tab — get_pg_blocking's chains live here too — and because this answers a different
         question from that one: which modes and relations are contended OVER TIME, rather than who is
         blocking whom right now. */
      tablePanelPlain(
        "Lock Activity (sampled)",
        "get_pg_lock_stats",
        { server, hours: ctx.hours, limit: 25 },
        "locks",
        PG_LOCK_STATS_COLUMNS,
        "sampled from pg_locks, ungranted rows are contended",
        "No lock activity sampled in this window. Locks are sampled, so one taken and released between two captures does not appear."
      ),
      /* #2629: what the queries above actually FILTER on. Placed on Activity rather than Storage because
         it is evidence about the workload, not about the disk — and it belongs beside top queries, since
         a predicate row and a query row are two views of the same execution. */
      tablePanel(
        "Predicate Selectivity",
        "get_pg_predicate_stats",
        { server, hours: ctx.hours, limit: 25 },
        "predicates",
        withPgQueryLinks(PG_PREDICATE_COLUMNS, server),
        "sampled counts, multiply by 1/sample rate to estimate",
        "No predicate statistics in this window."
      ),
      tablePanel(
        "Column Statistics",
        "get_pg_column_stats",
        { server, hours: ctx.hours, limit: 25 },
        "columns",
        PG_COLUMN_STATS_COLUMNS,
        "planner statistics, a negative n_distinct is a ratio",
        "No column statistics in this window."
      ),
      tablePanel(
        "Disk Usage and WAL Archiving",
        "get_pg_disk_usage",
        { server, hours: ctx.hours },
        "snapshots",
        PG_DISK_USAGE_COLUMNS,
        "oldest and two newest snapshots of the range",
        "No disk usage snapshot in this window. The collector runs every 5 minutes and does not run on Aurora."
      ),
      ...fanout("get_pg_capacity_forecast", { server, as_of: activeRangeEnd(server) }, [
        {
          title: "Capacity Forecast",
          subtitle: "when each resource runs out, from the stored history",
          viz: "table",
          rowsKey: "capacity",
          rowsFrom: pgCapacityRows,
          columns: PG_CAPACITY_COLUMNS,
          span: 2,
          emptyText: "No capacity forecast.",
        },
        {
          title: "Database Growth",
          subtitle: "size and growth per database, fastest growing first",
          viz: "table",
          rowsKey: "growth",
          rowsFrom: pgDatabaseGrowthRows,
          columns: PG_DATABASE_GROWTH_COLUMNS,
          span: 2,
          emptyText: "No database size samples.",
        },
      ]),
      tablePanel(
        "Sequence Capacity",
        "get_pg_sequence_capacity",
        { server, hours: ctx.hours, limit: 50 },
        "sequences",
        PG_SEQUENCE_CAPACITY_COLUMNS,
        "fullest first, collected daily",
        "No sequence is at or above 10 percent used in this window. Captures are daily, so a window under a day can be empty.",
        2, null, null, null, null, null, null, false, null, false,
        { noRowsFrom: pgSequencesNotReadableText }
      ),
      tablePanel(
        "pg_cron Jobs",
        "get_pg_cron_jobs",
        { server, hours: ctx.hours, limit: 50 },
        "jobs",
        PG_CRON_JOB_COLUMNS,
        "failing jobs first, collected every 5 minutes",
        "No pg_cron job or finished run in this window.",
        2, "jobs_hidden_note", null, null, null, null, null, false, null, false,
        { noteShort: "Jobs of other logins may be hidden." }
      ),
      /* #2661 deadlocks, on Activity beside blocking because they are the same subject at its limit: a
         blocking chain that resolved, and one the server had to break by cancelling somebody. Below
         blocking rather than above it because blocking is the far more common finding. */
      /* #7548: the tool's empty text is written for an MCP client (issue numbers, key names, how the check works). The page says one sentence that
         names the panel holding the answer, and the tool's text is behind "More detail". Deadlock Graphs below does the same. */
      tablePanelPlain(
        "Deadlocks",
        "get_pg_deadlocks",
        { server, hours: ctx.hours },
        "deadlocks",
        PG_DEADLOCK_COLUMNS,
        "newest first, Sightings counts re-reads of one report",
        "No deadlock in this window. If you expected one, Plan Capture Readiness above shows whether the server log can be read."
      ),
      /* #3601 the log, classified. Under the deadlocks because the two are the same log read two ways:
         the deadlock grid is one ERROR line's DETAIL graph parsed out whole, this is every classified line
         around it - the errors before it, the lock waits that preceded it, the connection churn beside it.
         The "check the error log" panel. Newest 50 across every family; the MCP read carries the family and
         severity filters, and total_events on its payload is the window's count, so the panel note says
         which of the two this grid is. */
      /* #7726: the tool's empty text is written for an MCP client (setting names, locale, facet names). The page says one sentence that names the panel holding the answer, as Deadlocks above does (#7548). */
      /* #12817: the panel links to the log page for the same server and range. */
      withPgLogsLink(tablePanelPlain(
        "Log Events",
        "get_pg_log_events",
        { server, hours: ctx.hours, limit: 50 },
        "events",
        PG_LOG_EVENT_COLUMNS,
        "newest 50, statements are not stored",
        "No log event in this window. If you expected one, Plan Capture Readiness above shows whether the server log can be read."
      ), server, ctx),
      /* #12056: what the AWS control plane recorded about the instance (a failover, a restart, a parameter group change,
         maintenance, low storage), or the Azure Activity Log, the events no database connection can see. A stock PostgreSQL target
         has no control plane and the read says so in its own words, as Instance CPU does on the Overview tab. */
      /* #13135: an empty panel's note says why it is empty (not watched, purged, refused, or AWS reported none), so its own line claims none of these. */
      /* One read, two panels: the events, then the CloudWatch signals the same read carries (the newest datapoint of each metric,
         with its own time and age). The signals are what shows low local storage on an instance that has had no event, so a quiet
         event list still answers with them. Only the events panel says why a stock PostgreSQL target has no control plane: the
         signals panel is not drawn there, as Instance CPU is not on the Overview tab. */
      ...fanout("get_pg_instance_events", { server, hours: ctx.hours, limit: 50 }, [
        {
          title: "Instance Events",
          emptyLine: true,
          subtitle: "newest 50, from AWS, Azure or Google Cloud",
          viz: "table",
          rowsKey: "events",
          columns: PG_INSTANCE_EVENT_COLUMNS,
          emptyText: "No control-plane event to show in this window.",
          emptyTextFrom: eventsEmptyText("No control-plane event to show in this window."),
          noteKey: "events_note",
          noteFrom: cloudEventsNote,
          noteShort: pgEventsNoteShort,
          statusKey: "events_status",
        },
        {
          title: "Instance Signals",
          subtitle: "newest reading of each metric",
          viz: "table",
          rowsKey: "instance_signals",
          floorKey: "panel_starts.instance_signals",
          columns: PG_INSTANCE_SIGNAL_COLUMNS,
          emptyText: "No instance signal to show in this window.",
          ownCollector: true,
          noteKey: "signals_note",
          noteShort: pgInstanceSignalsNoteShort,
          noteQuiet: "short",
          hideWhenNotCollected: true,
        },
        /* The cluster shape and the queued maintenance (their own collector, so a refusal of rds:DescribePendingMaintenanceActions reads in
           pending_note while the members still show). Not drawn on a target with no control plane, as the signals panel is not. */
        {
          title: "Cluster Members",
          subtitle: "latest snapshot",
          viz: "table",
          rowsKey: "cluster_members",
          floorKey: "panel_starts.cluster_members",
          columns: PG_INSTANCE_MEMBER_COLUMNS,
          emptyText: "No cluster snapshot to show in this window.",
          ownCollector: true,
          noteKey: "cluster_note",
          noteFrom: (d) => pgClusterNote(d, pgClusterMembersNoteShort),
          noteShort: pgClusterMembersNoteShort,
          noteQuiet: "short",
          statusKey: "cluster_status",
          hideWhenNotCollected: true,
        },
        {
          title: "Pending Maintenance",
          subtitle: "from AWS or Google Cloud, latest snapshot",
          viz: "table",
          rowsKey: "pending_maintenance",
          floorKey: "panel_starts.pending_maintenance",
          columns: PG_INSTANCE_MAINTENANCE_COLUMNS,
          emptyText: "No pending maintenance to show in this window.",
          ownCollector: true,
          noteKey: "pending_note",
          noteShort: pgPendingMaintenanceNoteShort,
          noteForEmpty: true,
          noteQuiet: "short",
          statusKey: "cluster_status",
          hideWhenNotCollected: true,
        },
      ]),
      /* #2663 the regression read: what ONE execution of the busiest statement cost, interval by interval.
         The statement grid above ranks by total time across the window, which hides a step change - a query
         that doubled halfway through still ranks where its average puts it. */
      ...fanout("get_pg_query_duration_trend", { server, hours: ctx.hours }, pgQueryDurationTrendSpecs(ctx)),
      /* The graphs themselves, under the summary - the same pairing the SQL Server Deadlocks tab makes.
         The read takes an optional hash, so this panel needs no drill-down plumbing: without one it
         answers with the newest graphs of the picked range. */
      tablePanelPlain(
        "Deadlock Graphs",
        "get_pg_deadlock_detail",
        { server, hours: ctx.hours, limit: 5 },
        "deadlocks",
        PG_DEADLOCK_GRAPH_COLUMNS,
        "each wait graph as the server wrote it, SQL normalized",
        "No deadlock graph in this window. If you expected one, Plan Capture Readiness above shows whether the server log can be read."
      ),
      ...fanout("get_pg_bouncer", { server, hours: ctx.hours, limit: 25 }, pgBouncerSpecs(ctx), pgBouncerIntro),
    ],
  },

  {
    id: "vacuum",
    label: "Vacuum",
    note: "Each panel can cause the one after it.",
    noteInfo:
      "A session holds a transaction open, which holds the xmin horizon back, which stops vacuum reclaiming rows, which lets freezing fall " +
      "behind and ends in wraparound. Each panel looks survivable alone. The first panel names the session, which is where the fix is made, " +
      "and says whether it pins anything: an open transaction with no snapshot and no transaction id costs vacuum nothing.",
    build: (server, ctx) => [
      /* Ordered by CAUSE, not by severity: session, then horizon, then backlog, then headroom.

         Session states leads because it is the link UPSTREAM of the horizon panel that used to open this
         tab. get_pg_xmin_horizon names the CLASS of holder (a session, a slot, standby feedback, a prepared
         transaction); this names WHICH session, and the remedy is always in whatever opened the
         transaction. It is also the only panel that can withhold the causal claim: a long
         idle-in-transaction session that pins nothing is the shape everybody misreads, and meeting it here
         is what stops the backlog two panels down being blamed on it. */
      ...fanout("get_pg_session_states", { server, hours: ctx.hours, limit: 25 }, [
        {
          title: "Sessions Holding a Transaction Open",
          subtitle: "sampled at each collection",
          viz: "stat",
          stats: PG_SESSION_STATE_STATS,
          span: 2,
          /* #7410: the read's empty message explains its sampling for an MCP client; the page says the one sentence. */
          emptyWins: true,
          emptyText:
            "No session held a transaction open in this window, as far as the samples show.",
        },
        {
          title: "By Session",
          subtitle: "horizon holders first, then longest transaction",
          viz: "table",
          rowsKey: "sessions",
          columns: PG_SESSION_STATE_COLUMNS,
          emptyWins: true,
          emptyText:
            "No sessions to list.",
        },
      ]),
      ...fanout("get_pg_xmin_horizon", { server, hours: ctx.hours }, [
        {
          title: "What Holds the Horizon",
          emptyLine: true,
          viz: "stat",
          windowNote: false,
          stats: PG_XMIN_STATS,
          span: 2,
          noRowsFrom: pgXminClearedText,
          emptyText:
            "Nothing held the xmin horizon back in this window. That is the healthy state. Vacuum can reclaim everything it finds.",
        },
        {
          title: "Horizon Holders",
          subtitle: "every cause seen",
          viz: "table",
          rowsKey: "holders",
          columns: PG_XMIN_COLUMNS,
          noteFrom: pgXminLetGoNote,
          noRowsFrom: pgXminNoRowsText,
          emptyText:
            "No holder to list: nothing held the horizon back in this window.",
        },
      ]),
      ...fanout("get_pg_autovacuum_health", { server, hours: ctx.hours, limit: 20 }, [
        {
          title: "Autovacuum Backlog",
          emptyLine: true,
          subtitle: "worst 20 tables",
          viz: "stat",
          stats: PG_AUTOVACUUM_STATS,
          span: 2,
          emptyText:
            "No table is behind on vacuum or analyze.",
        },
        {
          title: "Tables Behind",
          subtitle: "furthest past its threshold first",
          viz: "table",
          rowsKey: "tables",
          columns: PG_AUTOVACUUM_COLUMNS,
          emptyText:
            "No tables to list.",
        },
        {
          /* #12362 part C: the advice half of the same read. Advice only, so the heading says it. The help line says what the advice is built from. */
          title: "Recommendations",
          subtitle: "advice only, nothing is run",
          viz: "table",
          /* The advice is built from the newest snapshot, not a window aggregate, so the data-start note draws only over an empty answer (#12374). */
          windowNote: false,
          rowsKey: "recommendations.items",
          /* #13021: no advice over a range that was not watched shows the read's sentence. */
          windowKey: "recommendations.window",
          columns: PG_VACUUM_ADVICE_COLUMNS,
          noteFrom: pgVacuumAdviceBasis,
          noteQuiet: true,
          noteBelowFrom: pgVacuumAdviceBelow,
          emptyText:
            "No vacuum recommendations for this window.",
        },
      ]),
      ...fanout("get_pg_wraparound_risk", { server, hours: ctx.hours }, [
        {
          title: "Freeze Headroom",
          viz: "stat",
          windowNote: false,
          stats: PG_WRAPAROUND_STATS,
          span: 1,
          emptyText: "No freeze-headroom samples in this window.",
        },
        {
          /* The percentages above mean nothing without these four, and they are constants the READ ships, so
             that the browser is not the third place in this repo that decides where the failsafe engages. */
          title: "Where the Thresholds Are",
          subtitle: "PostgreSQL's own, not ours",
          viz: "stat",
          windowNote: false,
          stats: PG_WRAPAROUND_THRESHOLD_STATS,
          span: 1,
        },
        {
          title: "Per-Database Headroom",
          subtitle: "XID and MultiXact freeze headroom",
          viz: "table",
          rowsKey: "databases",
          columns: PG_WRAPAROUND_COLUMNS,
          emptyText:
            "No per-database freeze headroom in this window.",
        },
      ]),
      /* #12133: which relation holds each database's floor. The headroom above says how close a database is, this says what to vacuum. */
      tablePanel(
        "Freeze Floor Tables",
        "get_pg_wraparound_tables",
        { server, hours: ctx.hours, limit: 20 },
        "relations",
        PG_WRAPAROUND_TABLE_COLUMNS,
        "20 oldest tables, newest hourly sample",
        "No table list in this window. The collector runs once an hour, so a window shorter than that can be empty."
      ),
      /* #12219: the workers sit with the Freeze Floor tables and the Viewer's Vacuum tab, not on the Overview. */
      tablePanel(
        "Autovacuum Workers",
        "get_pg_autovacuum_workers",
        { server, hours: ctx.hours },
        "active",
        PG_AUTOVACUUM_WORKER_COLUMNS,
        "newest one-minute sample. A second index pass means autovacuum_work_mem is too small",
        "No autovacuum worker ran in this window.",
        2, null, null, null, null, null, null, false, null, false,
        /* #13186: an answer with data and no active worker is one whose window held a run, so the sentence above is not true of it. */
        { noRowsFrom: pgAutovacuumRanEarlierText, emptyTextFrom: pgAutovacuumOffText }
      ),
      /* #12756 */
      tablePanel(
        "Operation Progress",
        "get_pg_progress",
        { server, hours: ctx.hours },
        "operations",
        PG_PROGRESS_COLUMNS,
        "at most 50, running first. Percent is of the current phase. Finished may mean failed or cancelled",
        "No index build, ANALYZE, CLUSTER, base backup or COPY was seen in this window."
      ),
    ],
  },

  {
    id: "waits",
    label: "Waits",
    /* THE DECISION, argued in the PR: this tab is SHOWN at every PostgreSQL target, including the stock ones
       where its read can never have content. get_pg_wait_stats reads aurora_stat_system_waits(), which core
       PostgreSQL has in no version, so on `postgres` the panel is permanently empty — and it is permanently
       empty WITH A SENTENCE, because #2532 taught the read to answer that state with `not_collected` naming
       the server, the engine, the collector and the exact Aurora surface, and saying "and never will". A panel
       that explains itself is not the defect #2530 was filed about; twelve unexplained blank SQL Server tabs
       were. Hiding it would buy a tidier stock-PostgreSQL page at the price of a tab set that changes shape
       between two PostgreSQL servers in one fleet, and of making the one Aurora-specific capability we have
       invisible to the operator best placed to want it. */
    note: (_hours, aurora) => (aurora === true ? null : "Wait Events needs Amazon Aurora."),
    noteInfo: "Wait Events needs Amazon Aurora and is left off other targets. Sampled Waits fills on every PostgreSQL target, from the pg_wait_sampling extension when it is installed and loaded, and from the service's own once-a-second sampler (a floor that undercounts short waits) when it is not. On Amazon Aurora it is the only panel that names a statement, and it comes from AWS Performance Insights when that collector has rows in the window and from the sampler otherwise. Wait Trend fills everywhere: from the engine's cumulative counters on Amazon Aurora, and from the sampler elsewhere. Wait Events comes from aurora_stat_system_waits(), which core PostgreSQL does not have. Sampled Waits says which instrument fed it (instrument). On Amazon Aurora Wait Events is server-level only and Sampled Waits adds the by-statement view, from AWS Performance Insights when that collector has rows in the window (its own columns, source performance_insights) and from the service sampler otherwise, a separate source whose counts are not added to Wait Events. Wait Trend is drawn there from the engine's cumulative counters.",
    build: (server, ctx) => [
      tablePanel(
        "Wait Events",
        "get_pg_wait_stats",
        { server, hours: ctx.hours, limit: 20 },
        "waits",
        PG_WAIT_COLUMNS,
        "background and client-idle waits left out",
        "No wait events in this window.",
        2, null, null, null, null, null, null, false, null,
        /* #7409: Aurora only. Not drawn on a target that answers "not collected" instead of leading the tab with a panel that cannot fill. */
        true
      ),
      /* #2629: the same tab carries the stock-PostgreSQL answer, so the two are read TOGETHER rather than
         one being a consolation for the other's blank. The grid above is server-level and Aurora only; this one answers by
         statement on every target, Aurora included since #12055 (Performance Insights when it has rows, else its sampler arm), and each explains its
         own emptiness in its own words, which is what makes a permanently-empty panel informative rather
         than a defect. */
      tablePanel(
        "Sampled Waits",
        "get_pg_wait_sampling",
        { server, hours: ctx.hours, limit: 20 },
        "waits",
        withPgQueryLinks(PG_WAIT_SAMPLING_COLUMNS, server),
        "profiler sample counts, event type CPU means running",
        "No sampled waits in this window.",
        2, null, null, null, null, null, null, false, null,
        /* #7409: not drawn on a target that answers "not collected" (none today: since #12055 Aurora answers from Performance Insights when that collector has rows and from the sampler otherwise). */
        true,
        /* #7428: what Backends Seen counts differs by instrument, and the answer says which instrument fed it. */
        { noteFrom: pgWaitSamplingBackendsNote, noteQuiet: true,
          /* #12179 review: Aurora answers from Performance Insights when that collector has rows (source "performance_insights"), which has its own columns. */
          columnsFrom: (data) => { const columns = pgWaitSamplingColumnsFor(data); return columns ? withPgQueryLinks(columns, server) : null; },
          /* #7684 item 4: a true negative says one plain sentence; the tool's long text (instrument names, the sampler's floor) is behind "More detail". */
          emptyLine: true }
      ),
      tablePanel(
        "OS CPU by Query (pg_stat_kcache)",
        "get_pg_kernel_stats",
        { server, hours: ctx.hours, limit: 20 },
        "queries",
        withPgQueryLinks(PG_KERNEL_COLUMNS, server),
        "CPU and device bytes measured by the OS",
        "No per-query OS resource usage in this window.",
        2,
        null,
        null,
        null,
        null,
        null,
        "pg_stat_kcache is not installed on this server, so per-query OS CPU is not collected. Install the extension (it needs shared_preload_libraries and a restart) to fill this panel.",
        false,
        null,
        false,
        /* #14334: why a row has no figures, or why the total leaves a statement out. */
        { noteFrom: (data) => (data && data.series_without_figures_note) || null, noteQuiet: true }
      ),
      /* #2663 the first PostgreSQL time series. The single-window panels above rank what this server waits
         on; this follows ONE of them over time, which is the question they cannot answer. Parameterised by
         event, so it needs one chosen - the toolbar default is the event that dominates the window. */
      ...fanout("get_pg_wait_trend", { server, hours: ctx.hours }, pgWaitTrendSpecs(ctx)),
      /* #12276: the server's wait load by class, drawn as the classes' total. */
      ...fanout("get_pg_wait_load_trend", { server, hours: ctx.hours }, pgWaitLoadTrendSpecs(ctx)),
    ],
  },

  {
    id: "io",
    label: "I/O",
    note: "I/O by backend type, object and context.",
    noteInfo: "PostgreSQL does not report it by file. On Aurora the write columns are blank rather than zero: backends there do not write data files, storage does.",
    build: (server, ctx) => [
      ...fanout("get_pg_io_stats", { server, hours: ctx.hours, limit: 20 }, [
        {
          title: "I/O Summary",
          subtitle: "",
          viz: "stat",
          stats: PG_IO_SUMMARY_STATS,
          span: 2,
          emptyText: "No I/O activity recorded in this window.",
        },
        {
          title: "By Backend, Object and Context",
          subtitle: "most read time first",
          viz: "table",
          rowsKey: "combinations",
          columns: PG_IO_COLUMNS,
          subtitleFrom: (data) => (data && data.order === "reads_desc" ? "most reads first" : null),
          noteFrom: pgIoTimingNote,
          noteQuiet: true,
          emptyText:
            "No I/O in this window. pg_stat_io needs PostgreSQL 16 or newer; on an older major the collector does not run at all, and the Collection Health panels on the Overview tab are where that shows.",
        },
      ]),
      /* #2629: what the I/O above is reading INTO, and what is writing it back out. Residency and
         checkpoint pressure are the two halves of a page's life either side of the I/O counters this tab
         already shows, so all three belong together. */
      tablePanel(
        "Buffer Pool Residency",
        "get_pg_buffer_usage",
        { server, hours: ctx.hours, limit: 25 },
        "relations",
        PG_BUFFER_USAGE_COLUMNS,
        "what is cached now, read counts are not shown",
        "No buffer pool contents recorded in this window.",
        2, null, null, null, null, null, null, false, null, false, { noRowsFrom: pgBufferScanSkippedText }
      ),
      /* stat, not table: this read answers with ONE object describing the whole window, not a row set. */
      ...fanout("get_pg_write_stats", { server, hours: ctx.hours }, [
        {
          title: "Checkpoints and WAL",
          subtitle: "",
          viz: "stat",
          stats: PG_WRITE_STATS,
          span: 2,
          emptyText:
            "No checkpoint or WAL activity differenced yet. These are differenced across snapshots, so a single collection has nothing to difference against and the window fills on the second.",
          /* #7428: says why a tile is blank, from the reply's own fields. */
          noteFrom: pgWriteStatsBlankNote,
          noteQuiet: true,
        },
        PG_SLRU_PANEL,
      ]),
      /* #2663 the I/O time series. Everything above this line describes one window; this follows one
         (backend_type, context) pair through it. The pair is the subject rather than the backend type alone
         because a hit ratio summed across contexts is meaningless - bulkread deliberately bypasses the
         buffer pool with a ring buffer, so folding its misses in with the normal context's understates both
         and the two have opposite remedies. No drill-down plumbing: the read chooses the busiest pair when
         the toolbar names none, and says which it chose. */
      ...fanout("get_pg_io_trend", { server, hours: ctx.hours }, pgIoTrendSpecs(ctx)),
    ],
  },

  {
    id: "replication",
    label: "Replication",
    build: (server, ctx) => [
      ...fanout("get_pg_patroni", { server, as_of: activeRangeEnd(server) }, PG_PATRONI_PANELS),
      ...fanout("get_pg_replication_slots", { server, hours: ctx.hours }, [
        {
          title: "Slot Summary",
          emptyLine: "This server has no replication slots. Slots live on the writer, so on a replica look at the writer.",
          viz: "stat",
          stats: PG_SLOT_STATS,
          span: 2,
          emptyText:
            "This server has no replication slots.",
        },
        {
          title: "Slots",
          subtitle: "most WAL retained first",
          viz: "table",
          rowsKey: "slots",
          columns: PG_SLOT_COLUMNS,
          /* #12755: says so when no slot is logical, so the dashes read as nothing to decode. */
          noteKey: "decoding_note",
          emptyText:
            "No slots to list.",
        },
      ]),
      /* #2629: the connected replicas, beside the slots. Two different questions and the DANGEROUS case is
         the disagreement — a slot that persists after its replica stops connecting retains WAL forever,
         and neither panel alone shows that. Slots first because that is the one that fills a disk. */
      /* #12101: the other end of logical replication. A subscription with no apply worker is the one that makes its publisher's slot retain WAL. */
      tablePanel(
        "Logical Subscriptions",
        "get_pg_subscriptions",
        { server, hours: ctx.hours, limit: 25 },
        "subscriptions",
        PG_SUBSCRIPTION_COLUMNS,
        "stalled first, no worker means changes are not being applied",
        "No logical replication subscription on this server. That is expected unless this server subscribes to a publisher."
      ),
      tablePanel(
        "Connected Replicas",
        "get_pg_replication_stats",
        { server, hours: ctx.hours, limit: 25 },
        "replicas",
        PG_REPLICATION_STATS_COLUMNS,
        "worst and latest",
        ctx.aurora === true
          ? AURORA_NO_REPLICA_TEXT
          : "No replica was connected in this window. Expected on a server with no replicas - but if one is supposed to be attached, check the slots panel above: a slot with nothing connected to it retains WAL indefinitely.",
        2, null, null, null, null, null, null, false, null, false,
        /* #7410: on this tab the message would send a reader to "the Slots section of the Replication tab", so the page says the one sentence and the message is behind "More detail".
           #9117: on an Aurora writer there is no such sentence: the panel's Aurora text is the visible line (#12805), because the Slots advice does not apply there. */
        ctx.aurora === true ? {} : { emptyLine: "No replica was connected in this window. That is expected on a server with no replicas. If one should be attached, look at the Slots panel above, because a slot with nothing connected to it keeps WAL." }
      ),
      /* #12099: this server's own receiver and replay state, which the primary-side panels above cannot show. One object, so a stat panel, not a table. */
      stat(
        "Standby Replay",
        "get_pg_standby_stats",
        { server, hours: ctx.hours },
        PG_STANDBY_STATS,
        "from this standby, a paused replay still looks healthy on the primary",
        2,
        "No standby sample in this window. This panel fills only on a standby (a server in recovery): the collector runs every minute there and does not run on a primary or on Aurora."
      ),
    ],
  },

  /* Storage (#2541, #2542). Two reads, one question: where the space went and whether it is earning its
     keep. Bloat is deliberately NOT on the Vacuum tab despite being what vacuum lag costs - that tab is the
     cause chain read in causal order, and dropping the damage into the middle of it breaks the sequence
     that makes those three panels one story.

     Bloat is placed first because its number is an ESTIMATE and is the more dangerous of the two to act on:
     the summary tile carries the suppression count so a reader meets the caveat before any percentage. */
  {
    id: "storage",
    label: "Storage",
    build: (server, ctx) => {
      /* #8840: the two Index Bloat panels are two reads, so the shared-empty pointer the fanout panels use cannot see across them. This is
         what lets the second say "Empty for the same reason as Index Bloat (estimated)." when both reads come back with one message. */
      const bloatEmpty = emptyShare();
      return [
      ...fanout("get_pg_table_bloat", { server, hours: ctx.hours, limit: 25 }, [
        {
          title: "Bloat Estimates",
          emptyLine: true,
          subtitle: "estimates, tables are not read",
          viz: "stat",
          stats: PG_BLOAT_STATS,
          span: 2,
          emptyText:
            "No table of at least 1 MB was measured on this server, and below that floor bloat is not worth acting on.",
        },
        {
          title: "By Table",
          subtitle: "biggest estimated waste first",
          viz: "table",
          rowsKey: "tables",
          columns: PG_BLOAT_COLUMNS,
          orderRows: PG_BLOAT_ROWS,
          emptyText:
            "No tables to list.",
        },
      ]),
      ...fanout("get_pg_index_usage", { server, hours: ctx.hours, limit: 25 }, [
        {
          title: "Index Usage",
          emptyLine: true,
          subtitle: "candidates to check",
          viz: "stat",
          stats: PG_INDEX_USAGE_STATS,
          span: 2,
          emptyText:
            "No index of at least 64 KB was recorded on this server. Smaller indexes cost almost nothing to keep, so an empty panel here is the healthy answer.",
        },
        {
          title: "By Index",
          subtitle: "invalid first, then biggest unscanned",
          viz: "table",
          rowsKey: "indexes",
          columns: PG_INDEX_USAGE_COLUMNS,
          orderRows: PG_INDEX_USAGE_ROWS,
          emptyText:
            "No indexes to list.",
        },
      ]),
      /* #2629: index bloat, beside the table bloat above and the usage counts. The three answer one
         question in sequence — how much space, is it earning its keep, and is the index itself wasting it.

         #3234 made this an ESTIMATE from catalog statistics; it no longer walks a page, and there is no
         per-cycle measurement budget to be skipped by. The title, subtitle and empty text all described the
         old census until #3278 came through here.

         `noteKey` carries the server's coverage census (#3278). It has to come from the read rather than
         from the subtitle below, because the whole content of it is FIGURES about this server's population
         — and because this panel's rows are the one set on the page that cannot be read as a coverage
         claim: answerless rows sort FIRST by design, so a page capped at 25 is 100% of them whenever they
         outnumber 25, structurally rather than by chance. */
      tablePanel(
        "Index Bloat (estimated)",
        "get_pg_index_bloat",
        { server, hours: ctx.hours, limit: 25 },
        "indexes",
        PG_INDEX_BLOAT_COLUMNS,
        "estimated from catalog statistics",
        "Nothing recorded in this window. It is collected once a day, so a short window can be empty.",
        2,
        "note", null, null, null, null, null, false, null,
        false, { ...INDEX_BLOAT_PLAIN, emptyShare: { holder: bloatEmpty, leads: true } }
      ),
      /* THE ANSWERS, REACHED (#3434). The panel above keeps #3278's answerless-first order, and on a census
         whose answerless population outnumbers 25 that page is 100% of them - structurally rather than by
         chance - so every answered index sits behind a block no row cap on this page pages past. Measured
         on the fleet: 1,779 answerless rows ahead of 726 answers covering 213.8 GB on the largest census,
         and 268 ahead of 79 covering 191.0 GB on the next. answered_only (#3431) asks the read for that
         population directly, ranked by reclaimable bytes with nothing ahead of it.

         A SECOND PANEL rather than a filter on the first: the order above is deliberate and stays. And not
         a client-side merge of the two reads either - the caveat over each grid is composed by the SERVER
         from population figures the browser does not have, so merging two reads into one grid would mean
         merging two censuses into one sentence, and a note describing a population its grid is not showing
         is the very defect this closes.

         Not fanout(): that is several panels over ONE fetch, and these two differ in a PARAMETER, so there
         is no shared response to slice. */
      tablePanel(
        "Index Bloat (only indexes with a figure)",
        "get_pg_index_bloat",
        { server, hours: ctx.hours, limit: 25, answered_only: true },
        "indexes",
        PG_INDEX_BLOAT_COLUMNS,
        "biggest reclaimable first",
        "Nothing recorded for this server in this window. It is collected once a day.",
        2,
        "note", null, null, null, null, null, false, null,
        false, { ...INDEX_BLOAT_PLAIN, emptyShare: { holder: bloatEmpty, leads: false } }
      ),
      /* #12137: duplicate and overlapping indexes, and foreign keys with no supporting index. They change only with DDL, so the read is the newest daily capture. */
      tablePanel(
        "Index Gaps",
        "get_pg_index_gaps",
        { server, hours: ctx.hours, limit: 50 },
        "findings",
        PG_INDEX_GAPS_COLUMNS,
        "duplicates, overlaps, then unindexed foreign keys, collected daily",
        "No duplicate index, overlapping index or foreign key without an index in the newest capture. The collector runs daily, so a new server answers the same way until its first run.",
        2,
        "replica_note"
      ),
      /* #12277: ranked index suggestions from stored data (sampled predicates and foreign keys with no index). Read-only: the planner check runs SQL on the monitored server, so it stays in the Viewer, and the note under the grid says so. */
      tablePanel(
        "Index Candidates",
        "get_pg_index_candidates",
        { server, hours: ctx.hours, limit: 50 },
        "candidates",
        PG_INDEX_CANDIDATE_COLUMNS,
        "best first, from samples, not checked against the planner",
        "No index candidate in this window. The sources are the pg_qualstats predicate samples and the daily foreign key capture.",
        2,
        null, null, null, null, null, null, false, null,
        false, { orderRows: candidateRows, noteFrom: sourceNotesText, emptyFrom: noCandidateText, render: indexCandidatesRender(VIZ.table), loadingViz: "table" }
      ),
      ];
    },
  },

  /* #2658. The eighth tab, and the header's argument for seven admits it: what that argument rejects is
     reproducing SQL-Server-only CONCEPTS at a PostgreSQL target, not adding a question PostgreSQL genuinely
     has. "What is this server set to, and what changed" is one every engine has, and it was the only
     remaining get_pg_* pair with nowhere to land.

     Changes ABOVE current settings, deliberately. Somebody opening this tab during an incident is asking
     what moved, not what the server is; the full configuration is reference material and reads better as
     the thing underneath it. */
  {
    id: "config",
    label: "Configuration",
    build: (server, ctx) => [
      tablePanelPlain(
        "Configuration Changes",
        "get_pg_server_config_changes",
        { server, hours: ctx.hours },
        "changes",
        PG_CONFIG_CHANGE_COLUMNS,
        "newest first",
        "No configuration parameter changed value in this window."
      ),
      tablePanel(
        "Schema Changes",
        "get_schema_changes",
        { server, hours: ctx.hours, limit: 100 },
        "changes",
        PG_SCHEMA_CHANGE_COLUMNS,
        "newest first",
        "No schema change in this window.",
        2, "not_read_note", null, null, null, null, null, false, null, false,
        { emptyLine: true, noteShort: "Part of this server was not fully read in this window." }
      ),
      /* #12816: current state, not windowed. No rows answers "unavailable", so those lines are the page's own. */
      tablePanel(
        "Security",
        "get_pg_security_checks",
        { server },
        "checks",
        PG_SECURITY_COLUMNS,
        SNAPSHOT,
        "The first check runs a few minutes after monitoring starts.",
        2, "not_read_note", null, null, null, null, null, false, null, false,
        {
          notYetLine: "The first check runs a few minutes after monitoring starts.",
          lastRunFailedLine: "The last security check did not finish.",
          noteShort: pgSecurityNotReadShort,
        }
      ),
      tablePanel(
        "Configuration Audit",
        "audit_config",
        { server },
        "recommendations",
        PG_AUDIT_COLUMNS,
        SNAPSHOT,
        "No configuration facts have been collected yet. The settings collector runs hourly unless its schedule was changed, so a server registered within the last collection interval has not reached its first collection."
      ),
      tablePanel(
        "Settings",
        "get_pg_server_config",
        { server },
        "settings",
        PG_SERVER_CONFIG_COLUMNS,
        "changed settings first, then those that a file sets to the default",
        "No configuration snapshot has been collected yet. This collector runs hourly unless its schedule was changed, so a server registered within the last collection interval has not reached its first collection."
      ),
    ],
  },

  /* #12276 part 4: the server's story on one time axis, with the events that explain it under the strips. The reads are named here, in
     the registry, and drawn by pg-timeline.js. A brush over the strips asks get_pg_top_queries for exactly that range. The alerts row is
     get_alert_history for this server (#12339). */
  {
    id: "timeline",
    label: "Timeline",
    build: (server, ctx) => [
      pgTimelinePanel(server, ctx, {
        waits: "get_pg_wait_load_trend",
        cpu: "get_pg_cpu_utilization",
        server: "get_pg_server_trend",
        checkpoints: "get_pg_checkpoint_trend",
        blocking: "get_pg_blocking",
        deadlocks: "get_pg_deadlocks",
        config: "get_pg_server_config_changes",
        schema: "get_schema_changes",
        logs: "get_pg_log_events",
        vacuum: "get_pg_log_events",
        events: "get_pg_instance_events",
        alerts: "get_alert_history",
        top: "get_pg_top_queries",
      }),
    ],
  },
];

/* Each tab's `reachReads` and `collector`, from server-tab-reach.js (#5562 r3): kept apart so a pin that counts a tab's fetches or
   reads its neighbouring fields as text never sees a reach list. The tab objects carry both at run time. */
withTabReach(SERVER_TABS, SQL_TAB_REACH);
withTabReach(POSTGRES_TABS, POSTGRES_TAB_REACH);

/**
 * The tab registry for a fleet card — the ONE place the engine branch lives.
 *
 * Only a POSITIVE PostgreSQL claim moves a server off the SQL Server registry. `is_postgres` is derived
 * server-side from `collect.servers.engine_kind` (#2530) and is false for a NULL kind, for a token this build
 * does not recognise, and for a card that never arrived — every one of which means "no claim", not "SQL
 * Server". Defaulting an unclaimed server to the SQL Server tabs is the pre-#2530 behaviour, unchanged, and it
 * is the right default while the claim is absent: a PostgreSQL target stamps its kind on its first connect, so
 * the unclaimed population is servers that have not connected since the rung landed, and guessing PostgreSQL
 * from an absence would break every one of them. The browser does not re-derive the boolean (R1) — the card
 * carries it, decoded on the server through MonitoredEngineKind.
 */
export function serverTabsFor(card) {
  return card && card.is_postgres === true ? POSTGRES_TABS : SERVER_TABS;
}

/** #11930: whether every tab with this id, in the SQL Server and the PostgreSQL registries, carries a note. The server page reserves the note's line under
 *  the tab bar from this, before the card says which registry applies. An id no registry has, or one that is noteless in either, reserves nothing.
 *  #12568: `postgres` is true for a server this browser has seen as PostgreSQL, whose card will choose that registry, so it alone decides.
 *  A known `aurora` also asks a note that depends on it. */
export function tabAlwaysHasNote(id, postgres = false, aurora = null) {
  const registries = postgres ? [POSTGRES_TABS] : [SERVER_TABS, POSTGRES_TABS];
  const found = registries.map((registry) => registry.find((t) => t.id === id)).filter(Boolean);
  return found.length > 0 && found.every((t) => (aurora !== null && typeof t.note === "function" ? !!t.note(1, aurora) : !!t.note));
}

/** True only for a POSITIVE PostgreSQL claim on the card, the same test serverTabsFor makes (#5245: the server page's database
 *  filter reads the claim through this, so server.js never re-derives the boolean from the card itself). */
export function isPostgresTarget(card) {
  return !!card && card.is_postgres === true;
}

/** The tab for an id within a registry, falling back to the first (Overview) — an unknown/absent id is a deep
 *  link, not an error. `overview`, `activity`, `waits` and `io` exist in BOTH registries, so those deep links
 *  survive a server turning out to be the other engine; the rest fall back rather than break. */
export function findServerTab(id, tabs) {
  const registry = tabs || SERVER_TABS;
  return registry.find((t) => t.id === id) || registry[0];
}

/** #9117: the Connected Replicas panel's own text on an Aurora writer, shown when the table has no rows. Aurora readers use the shared
 *  storage volume and never appear in pg_stat_replication, so the Slots advice (a slot with nothing connected keeps WAL) does not apply. It is the visible line of an empty answer there
 *  when the read's own message is long, which is behind "More detail". */
const AURORA_NO_REPLICA_TEXT = "No replica was connected in this window. Aurora readers use the shared storage volume instead of streaming replication, so they never appear here. That is not a replication fault.";

/** What Running Jobs says when nothing is listed. "The normal state for most servers" is a claim about a server that is
 *  collecting; a server whose collection is stale (the fleet card's is_online false, the same signal the page header's
 *  Collectors chip reads) has no current reading, so it says so instead and the panel's sentence replaces the read's own
 *  empty message (tablePanel()'s emptyWins). */
export function runningJobsEmptyText(ctx) {
  return ctx && ctx.offline === true
    ? "No running jobs can be shown: collection for this server is stale, so the last snapshot is not a current reading. See Collection Health."
    : "No SQL Agent jobs were running at the last collection — the normal state for most servers.";
}

/** #7699: the sentence under the Query Store Duration Trend. The line is hourly until routing.raw_from, then one point per Query Store interval (#7508),
 *  or per collection where a later point states no interval_end (#13189), and an hourly point can count an interval twice (#13117). The instant is in the browser's zone like the chart's axis, with its day when that is not today. */
export function queryStoreSeamCaption(seam, data) {
  if (!(seam instanceof Date) || isNaN(seam.getTime())) return null;
  const time = seam.toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
  const today = new Date();
  const sameDay = seam.getFullYear() === today.getFullYear() && seam.getMonth() === today.getMonth() && seam.getDate() === today.getDate();
  const at = sameDay ? time : seam.toLocaleDateString([], { month: "short", day: "numeric" }) + ", " + time;
  const points = (data && Array.isArray(data.trend) ? data.trend : []).filter((p) => p);
  /* A range that starts at or after the seam has no hourly point to describe. */
  if (!points.some((p) => parseUtc(p.time) < seam)) return null;
  const later = points.filter((p) => parseUtc(p.time) >= seam);
  const grain = later.every((p) => p.interval_end) ? "Query Store interval" : "collection";
  return "Hourly averages until " + at + ", then one point per " + grain + ". A Query Store interval that was collected in more than one hour counts in each of them, so the hourly points can be too high.";
}

/** #13975: the test for a point of the Query Store Duration Trend that was read only in part, or null for an answer without `partial_note`. An interval
 *  that ended after the note's `ended_by` can still be read whole, so it does not pass (QueryStorePartialPoints.Count). */
export function queryStorePartialPoint(data) {
  const words = data && data.partial_note;
  if (!words) return null;
  const endedBy = parseUtc(words.ended_by);
  return (p) => !!p && p.partial === true && parseUtc(p.interval_end || p.time) <= endedBy;
}

/** #13950: the sentence that counts the points queryStorePartialPoint finds, or null. The words are the answer's `partial_note`. It explains the
 *  rings only when a counted point has a value to draw. */
export function queryStorePartialCaption(data) {
  const isPartial = queryStorePartialPoint(data);
  if (!isPartial) return null;
  const found = (Array.isArray(data.trend) ? data.trend : []).filter(isPartial);
  if (!found.length) return null;
  const words = data.partial_note;
  const sentence = found.length === 1 ? words.one : words.many.replace("{count}", String(found.length));
  return found.some((p) => DURATION_SERIES.some((s) => p[s.key] != null)) ? sentence + " Rings mark the ones on the line." : sentence;
}

/** The tab's note as a rendered strip, or null. Kept here so the shell has no opinion about its wording. A note can be
 *  a function of `widestHours`, the widest window the page's Range offers, so a sentence that names it stays true
 *  when the presets change. */
export function tabNote(tab, widestHours, aurora) {
  const note = typeof tab.note === "function" ? tab.note(widestHours, aurora) : tab.note;
  if (!note) return null;
  /* #7416: every tab note describes the page (what it reads, what it leaves to the desktop viewer), and warns about nothing. */
  const strip = captionStrip(note);
  /* A longer background behind an info mark, not in the banner itself. */
  if (tab.noteInfo) strip.appendChild(el("span", { class: "info-tip", tabindex: "0", role: "img", title: tab.noteInfo, "aria-label": tab.noteInfo, text: " \u24d8" }));
  return strip;
}

