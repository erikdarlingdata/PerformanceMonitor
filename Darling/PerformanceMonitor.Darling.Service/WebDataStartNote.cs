/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Where the data starts, for the server page's grids (#4966). Asks <see cref="DataWindowFloor"/> where the read's table
/// starts covering the server and, if after the window start, adds <c>window_truncated</c>, <c>effective_start</c> and
/// <c>truncation_note</c> to the response. It wraps the web mirror <c>/api/read/{tool}</c> only, so no MCP payload
/// changes, and leaves alone a read that already answers <c>window_truncated</c>.
/// <para>Listed reads are in <see cref="TableByRead"/>. Newest-snapshot reads and event
/// surfaces are not listed: an event's own time can reach before the first collection.</para>
/// <para>Lists under a row cap (<see cref="CappedByRead"/>): at the cap the note names the oldest row returned and needs
/// no store read, shown only when that row is later than the window start. Ranked pages keep the coverage rule.</para>
/// <para>The answer also carries the instants (<see cref="DataStartField"/> or <see cref="OldestShownField"/>,
/// <see cref="WindowStartField"/>, <see cref="WindowEndField"/>) so the page can compose the note in browser time.</para>
/// <para>Says nothing when the window is covered, nothing in scope holds a row or logged a run, the answer is an error or
/// a status other than the read's nothing-found word (<see cref="NothingFoundStatusByRead"/>, #6130), the window is at
/// most the 90-minute slack, or the probe fails. A failed probe costs the notice, never the rows. The
/// <see cref="NotStartedReads"/> and the sparse reads over a past window are the exception when it ends before their data starts.</para>
/// </summary>
internal static class WebDataStartNote
{
    /// <summary>
    /// The grid reads that carry the notice, each over the one collector table it reads. A closed list: each name is a read
    /// <c>BuildReadDispatch</c> serves and each table one <see cref="DataWindowFloor.Source.TryForCollectorTable"/> can probe,
    /// and a test holds both.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> TableByRead = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        ["get_waiting_tasks"] = "waiting_tasks",
        ["get_latch_stats"] = "latch_stats",
        ["get_spinlock_stats"] = "spinlock_stats",
        ["get_wait_stats"] = "wait_stats",
        ["get_pg_wait_stats"] = "pg_wait_stats",
        ["get_pg_wait_sampling"] = "pg_wait_sampling",
        ["get_pg_kernel_stats"] = "pg_kernel_stats",
        ["get_pg_lock_stats"] = "pg_lock_stats",
        ["get_pg_connections"] = "pg_connection_stats",
        ["get_pg_connection_trend"] = "pg_connection_stats",
        ["get_pg_predicate_stats"] = "pg_predicate_stats",

        /* The change histories (#4966): each diffs the snapshots a config collector writes, so the rows' own times
           can never come before the table's coverage, and the notice says how far back the snapshots go. The
           trace-flag history is the third grid on the SQL Server Config Changes tab, and the PostgreSQL one is the
           Configuration tab's Changes grid. */
        ["get_server_config_changes"] = "server_config",
        ["get_database_config_changes"] = "database_config",
        ["get_trace_flag_changes"] = "trace_flags",
        ["get_pg_server_config_changes"] = "pg_server_config",

        /* The raw run log under Collection Health on a SQL Server page and on Overview for PostgreSQL (#4966): not a
           collector table, so its source is the collection log's own (TryGetSource). */
        ["get_collection_log"] = CollectionLogTable,

        /* The SQL Server snapshot reads (#4966). Memory grants and the resource semaphore read the one memory_grant_stats
           table; their page opts the newest-snapshot halves out (windowNote:false) and keeps the note on the window
           aggregates. Plan corrections list recommendations by capture time, newest first. */
        ["get_memory_grants"] = "memory_grant_stats",
        ["get_resource_semaphore"] = "memory_grant_stats",
        ["get_plan_corrections"] = "plan_correction",

        /* The PostgreSQL window aggregates (#4966): each answers totals or per-key aggregates over the whole window from the one
           raw relation named, so a short history reads as a quiet one. Every panel of their fanouts shows the window's own
           figures (the stat tiles are window totals), so none opts out of the note. The row caps keep rows by rank, which hides
           no time range: the coverage rule applies. */
        ["get_pg_top_queries"] = "pg_statement_stats",
        ["get_pg_query_detail"] = "pg_statement_stats",
        ["get_pg_blocking"] = "pg_blocking_edges",
        ["get_pg_database_stats"] = "pg_database_stats",
        ["get_pg_session_states"] = "pg_session_states",
        ["get_pg_io_stats"] = "pg_io_stats",
        ["get_pg_replication_stats"] = "pg_replication_stats",

        /* The PostgreSQL trend grids and Captured Plans (#4966). The trend reads difference the same raw relations over [start, end]
           (no rollup, no second tier), and the page draws each as a grid of points. Captured Plans windows on the capture's
           collection_time and groups by plan shape under a cap ranked by total duration. */
        ["get_pg_database_trend"] = "pg_database_stats",
        ["get_pg_server_trend"] = "pg_database_stats",
        ["get_pg_checkpoint_trend"] = "pg_write_stats",
        ["get_pg_query_duration_trend"] = "pg_statement_stats",
        ["get_pg_wait_trend"] = "pg_wait_sampling",
        ["get_pg_wait_load_trend"] = "pg_wait_sampling",
        ["get_pg_io_trend"] = "pg_io_stats",
        ["get_pg_cpu_utilization"] = "pg_cpu_utilization",
        ["get_pg_plans"] = "pg_plan_capture",

        /* The nine system_health reads (#4966): each parses events out of the one system_health_events table, so each follows the
           event-time rule (EventTimeByRead) and the capped rule (CappedByRead). Their empty answers carry the window-floor keys
           under hints, which the page does not read, so the web's own note is what an empty System Events panel shows. */
        ["get_health_parser_system_health"] = "system_health_events",
        ["get_health_parser_severe_errors"] = "system_health_events",
        ["get_health_parser_io_issues"] = "system_health_events",
        ["get_health_parser_scheduler_issues"] = "system_health_events",
        ["get_health_parser_memory_conditions"] = "system_health_events",
        ["get_health_parser_cpu_tasks"] = "system_health_events",
        ["get_health_parser_memory_broker"] = "system_health_events",
        ["get_health_parser_memory_node_oom"] = "system_health_events",
        ["get_health_parser_significant_waits"] = "system_health_events",

        /* The SQL Server event reads (#4966). Each lists EVENTS by the event's own time, so a row can predate the collection
           that stored it and the notice follows the event-time rule (EventTimeByRead). Blocked process reports and the Default
           Trace are newest first under a row cap (CappedByRead); the long query page is the slowest runs, ranked by duration,
           so its cap names no reach; memory pressure has no cap. */
        ["get_blocked_process_xml"] = "blocked_process_reports",
        ["get_long_query_completions"] = "long_query_completions",
        ["get_memory_pressure_events"] = MemoryPressureEventsTable,
        ["get_default_trace_events"] = "default_trace_events",

        /* The PostgreSQL event logs, SQL Server Blocking and Deadlocks (#4966). All are event lists on the event's own time, so
           the event-time rule applies (EventTimeByRead) and a capped page names its oldest row (CappedByRead). get_blocking is fed
           by two tables (CompositeSourcesByRead); this entry names the first. */
        ["get_pg_deadlocks"] = "pg_deadlocks",
        ["get_pg_log_events"] = "pg_log_events",
        ["get_pg_log_summary"] = "pg_log_events",
        ["get_pg_instance_events"] = "pg_instance_events",
        ["get_instance_events"] = "instance_cloud_events",
        ["get_blocking"] = "blocked_process_reports",
        ["get_deadlocks"] = "deadlocks",
        ["get_deadlock_detail"] = "deadlocks",

        /* The PostgreSQL vacuum, horizon, slot and write tiles (#4966). Each answers figures that need the window to mean
           anything: the autovacuum backlog's growing count compares a table's newest dead tuples with its earliest in the window,
           a slot's severity rests on its retained WAL growing across it, the horizon holders' peaks and win shares and the
           per-database freeze peaks are window figures, and the checkpoint and WAL totals are first-to-last differences. A short
           history would read as a calm one. The page opts out the panels that show only the newest values (the freeze headroom
           and horizon-holder tiles and the thresholds): see server-tabs.js. The horizon, autovacuum and slot tables are sparse and are
           probed on their collectors' runs (CollectorRunsByRead). */
        ["get_pg_wraparound_risk"] = "pg_wraparound_stats",
        ["get_pg_xmin_horizon"] = "pg_xmin_horizon",
        ["get_pg_autovacuum_health"] = "pg_autovacuum_stats",
        ["get_pg_replication_slots"] = "pg_replication_slot_stats",
        ["get_pg_write_stats"] = "pg_write_stats",

        /* The PostgreSQL index usage read (#4966). scans_in_window is the difference between an index's first and last sample in the
           window, off a collector that runs DAILY, so a short history gives a small difference and an index can look unused only
           because it has been watched briefly. Both panels of its fanout (the totals and the per-index grid) show window figures, so
           the page draws the web's own note and the tool's UTC keys are stripped. */
        ["get_pg_index_usage"] = "pg_index_usage_stats",

        /* The other PostgreSQL reads whose answers count or compare over the window (#11400). The tool's own note names answer
           fields and tables, so the page draws this one. Cron, progress and subscriptions are sparse (CollectorRunsByRead). */
        ["get_pg_autovacuum_workers"] = "pg_autovacuum_workers",
        ["get_pg_bouncer"] = "pg_pgbouncer_pools",
        ["get_pg_cron_jobs"] = "pg_cron_job_runs",
        ["get_pg_disk_usage"] = "pg_disk_usage",
        ["get_pg_host_stats"] = "pg_host_stats",
        ["get_pg_progress"] = "pg_progress",
        ["get_pg_sequence_capacity"] = "pg_sequence_capacity",
        ["get_pg_standby_stats"] = "pg_standby_stats",
        ["get_pg_subscriptions"] = "pg_subscription_stats",
        ["get_pg_table_bloat"] = "pg_table_bloat_stats",
        ["get_pg_top_functions"] = "pg_function_stats",
    };

    /// <summary>
    /// The name <see cref="TableByRead"/> gives the collection log. <see cref="DataWindowFloor.Source.TryForCollectorTable"/>
    /// refuses it, so <see cref="TryGetSource"/> answers with <see cref="DataWindowFloor.Source.ForCollectionLog"/>.
    /// </summary>
    internal const string CollectionLogTable = "collection_log";

    /// <summary>
    /// The name <see cref="TableByRead"/> gives the memory pressure events. <see cref="DataWindowFloor.Source.TryForCollectorTable"/>
    /// refuses it (its index leads with <c>sample_time</c>), so <see cref="TryGetSource"/> answers with
    /// <see cref="DataWindowFloor.Source.ForMemoryPressureEvents"/>.
    /// </summary>
    internal const string MemoryPressureEventsTable = "memory_pressure_events";

    /// <summary>
    /// Listed reads whose rows are sparse (a row only while the thing exists), probed on the collector's logged runs, not
    /// the table (#4966), with the table's own purge edge (#12880). Each name must be one
    /// <see cref="DataWindowFloor.Source.ForSparseCollectorRuns"/> accepts. The read stays in <see cref="TableByRead"/> too, and this
    /// map is consulted first.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> CollectorRunsByRead = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        ["get_pg_blocking"] = "pg_blocking",
        ["get_pg_session_states"] = "pg_session_states",
        ["get_pg_replication_stats"] = "pg_replication_stats",

        /* The horizon holders, the tables with pending vacuum work and the replication slots (#4966): each collector stores a row only
           while one exists (PgXminHorizonCollector's holders query ends in WHERE xmin_age IS NOT NULL and the reader says an unheld
           capture stores nothing; PgAutovacuumStatsCollector's WHERE keeps only tables with dead tuples, modifications, insert activity
           or autovacuum off; PgReplicationSlotsCollector reads pg_replication_slots, which is empty on a server with no slot). The
           slot collector is named pg_replication_slots and writes pg_replication_slot_stats. The freeze headroom table
           (pg_database always lists every database) and the checkpoint and WAL table (single-row views) get a row every collection, so
           they keep the table's own start. */
        ["get_pg_xmin_horizon"] = "pg_xmin_horizon",
        ["get_pg_autovacuum_health"] = "pg_autovacuum_stats",
        ["get_pg_replication_slots"] = "pg_replication_slots",

        /* A row only while there is a finished run, an operation or a subscription. */
        ["get_pg_cron_jobs"] = "pg_cron_job_runs",
        ["get_pg_progress"] = "pg_progress",
        ["get_pg_subscriptions"] = "pg_subscription_stats",
    };

    /// <summary>
    /// The reads fed by MORE than one table (#4966), each with the tables its tool probes, in the tool's order. get_blocking
    /// lists the XE blocked process reports and the DMV blocking snapshots that stand in for them (<c>BlockingPageSources</c>
    /// in DarlingMcpBlockingTools). The probe passes both to <see cref="DataWindowFloor.GetAsync"/>, which answers the EARLIER
    /// start. <see cref="TableByRead"/> names the first table.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string[]> CompositeSourcesByRead = new Dictionary<string, string[]>(StringComparer.Ordinal)
    {
        ["get_blocking"] = ["blocked_process_reports", "dmv_blocking_snapshots"],
        ["get_pg_bouncer"] = ["pg_pgbouncer_pools", "pg_pgbouncer_stats", "pg_pgbouncer_clients"],
    };

    /// <summary>
    /// #13022: the reads whose tool serves an Aurora target from another table than <see cref="TableByRead"/> names: the engine's cumulative
    /// wait counters in place of the sampler (<c>DarlingPgTrendReader.GetWaitTrendArmAsync</c>).
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> EngineCounterTableByRead = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        ["get_pg_wait_trend"] = "pg_wait_stats",
        ["get_pg_wait_load_trend"] = "pg_wait_stats",
    };

    /// <summary>
    /// Every probe source for a listed read: the composite's sources when <see cref="CompositeSourcesByRead"/> names the read, else the
    /// one <see cref="TryGetReadSource"/> gives. False when any source cannot be resolved.
    /// </summary>
    internal static bool TryGetReadSources(string read, out IReadOnlyList<DataWindowFloor.Source> sources)
    {
        if (CompositeSourcesByRead.TryGetValue(read, out var tables))
        {
            var list = new List<DataWindowFloor.Source>(tables.Length);
            foreach (var table in tables)
            {
                if (!TryGetSource(table, out var one))
                {
                    sources = [];
                    return false;
                }

                list.Add(one);
            }

            sources = list;
            return true;
        }

        if (TryGetReadSource(read, out var single))
        {
            sources = [single];
            return true;
        }

        sources = [];
        return false;
    }

    /// <summary>
    /// The probe source for a listed read: its collector's runs when <see cref="CollectorRunsByRead"/> names one, else the source
    /// of the table <see cref="TableByRead"/> gives it. False for a read in neither, or a table the probe cannot read by index.
    /// </summary>
    internal static bool TryGetReadSource(string read, out DataWindowFloor.Source source)
    {
        if (CollectorRunsByRead.TryGetValue(read, out var collector))
        {
            source = DataWindowFloor.Source.ForSparseCollectorRuns(collector, DarlingRetention.EffectivePurgeRetentionDays(collector, 1));
            return true;
        }

        if (TableByRead.TryGetValue(read, out var table))
        {
            return TryGetSource(table, out source);
        }

        source = null!;
        return false;
    }

    /// <summary>
    /// The probe source for a table <see cref="TableByRead"/> names: the collection log's own source for
    /// <see cref="CollectionLogTable"/>, the collector table's for any other name, false for a table the probe cannot read by index.
    /// </summary>
    internal static bool TryGetSource(string table, out DataWindowFloor.Source source)
    {
        if (string.Equals(table, CollectionLogTable, StringComparison.Ordinal))
        {
            source = DataWindowFloor.Source.ForCollectionLog();
            return true;
        }

        if (string.Equals(table, MemoryPressureEventsTable, StringComparison.Ordinal))
        {
            source = DataWindowFloor.Source.ForMemoryPressureEvents();
            return true;
        }

        return DataWindowFloor.Source.TryForCollectorTable(table, out source);
    }

    /// <summary>
    /// The <c>status</c> word each PostgreSQL read answers its ROWS with (null: its rows carry no <c>status</c>). Any other
    /// word is an envelope and is left alone. Per read, because one read's row word (<c>ok</c>) can be another's envelope.
    /// Every listed <c>get_pg_*</c> read has an entry, and the live test builds its row answers from it (#12897).
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string?> RowStatusByRead = new Dictionary<string, string?>(StringComparer.Ordinal)
    {
        ["get_pg_autovacuum_health"] = "tables_with_pending_maintenance",
        ["get_pg_autovacuum_workers"] = null,
        ["get_pg_blocking"] = "blocking_sampled",
        ["get_pg_bouncer"] = null,
        ["get_pg_checkpoint_trend"] = "ok",
        ["get_pg_connection_trend"] = "ok",
        ["get_pg_connections"] = "ok",
        ["get_pg_cpu_utilization"] = null,
        ["get_pg_cron_jobs"] = null,
        ["get_pg_database_stats"] = "database_activity",
        ["get_pg_database_trend"] = "database_trend",
        ["get_pg_deadlocks"] = "deadlocks",
        ["get_pg_disk_usage"] = null,
        ["get_pg_host_stats"] = null,
        ["get_pg_index_usage"] = "index_usage",
        ["get_pg_instance_events"] = null,
        ["get_instance_events"] = null,
        ["get_pg_io_stats"] = "io_activity",
        ["get_pg_io_trend"] = "io_trend",
        ["get_pg_kernel_stats"] = null,
        ["get_pg_lock_stats"] = null,
        ["get_pg_log_events"] = "events",
        ["get_pg_log_summary"] = "summary",
        ["get_pg_plans"] = null,
        ["get_pg_predicate_stats"] = null,
        ["get_pg_progress"] = null,
        ["get_pg_query_detail"] = "ok",
        ["get_pg_query_duration_trend"] = "query_duration_trend",
        ["get_pg_replication_slots"] = "slots_present",
        ["get_pg_replication_stats"] = null,
        ["get_pg_sequence_capacity"] = null,
        ["get_pg_server_config_changes"] = "config_changes",
        ["get_pg_server_trend"] = "ok",
        ["get_pg_session_states"] = "session_states",
        ["get_pg_standby_stats"] = null,
        ["get_pg_subscriptions"] = null,
        ["get_pg_table_bloat"] = "table_bloat",
        ["get_pg_top_functions"] = null,
        ["get_pg_top_queries"] = null,
        ["get_pg_wait_load_trend"] = "ok",
        ["get_pg_wait_sampling"] = null,
        ["get_pg_wait_stats"] = null,
        ["get_pg_wait_trend"] = "wait_trend",
        ["get_pg_wraparound_risk"] = null,
        ["get_pg_write_stats"] = null,
        ["get_pg_xmin_horizon"] = "holder_present",
    };

    /// <summary>
    /// The one <c>status</c> word each listed read answers when it looked and found nothing (#4966): a short history reads
    /// as quiet, so it goes through the coverage probe. Other words (<c>unavailable</c>, <c>not_collected</c>,
    /// <c>precondition</c>, <c>invalid</c>) keep their own message.
    /// <para>Latch, spinlock, wait, PostgreSQL wait event and top query reads are left out: their no-rows answer is
    /// <c>unavailable</c>. A test reads each tool's source.</para>
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> NothingFoundStatusByRead = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        ["get_waiting_tasks"] = "empty",
        ["get_pg_wait_sampling"] = "empty",
        ["get_pg_kernel_stats"] = "empty",
        ["get_pg_lock_stats"] = "empty",
        ["get_pg_connections"] = "unavailable",
        ["get_pg_connection_trend"] = "unavailable",
        ["get_pg_predicate_stats"] = "empty",
        ["get_server_config_changes"] = "empty",
        ["get_database_config_changes"] = "empty",
        ["get_trace_flag_changes"] = "empty",
        ["get_pg_server_config_changes"] = "empty",
        ["get_collection_log"] = "empty",
        ["get_plan_corrections"] = "empty",

        /* The PostgreSQL window reads (#4966). Blocking and the I/O summary name their own nothing-found word; the rest say empty.
           Top queries has none: its empty answer is unavailable (no extension or no snapshot), which says nothing was captured.
           Not admitted anywhere: unavailable, not_collected, unavailable (blocking's "the collector never ran") and precondition
           (Captured Plans' "capture is not configured"). */
        ["get_pg_blocking"] = "empty",
        ["get_pg_database_stats"] = "empty",
        ["get_pg_session_states"] = "empty",
        ["get_pg_io_stats"] = "empty",
        ["get_pg_replication_stats"] = "empty",
        ["get_pg_database_trend"] = "empty",
        ["get_pg_server_trend"] = "empty",
        ["get_pg_checkpoint_trend"] = "empty",
        ["get_pg_query_duration_trend"] = "empty",
        ["get_pg_query_detail"] = "empty",
        ["get_pg_wait_trend"] = "empty",
        ["get_pg_wait_load_trend"] = "empty",
        ["get_pg_io_trend"] = "empty",
        ["get_pg_cpu_utilization"] = "empty",
        ["get_pg_plans"] = "empty",

        /* The SQL Server event reads (#4966) answer empty when the window held no event; unavailable-style words do not exist
           on them, and not_collected (no such trace on this engine) stays out. */
        ["get_blocked_process_xml"] = "empty",
        ["get_long_query_completions"] = "empty",
        ["get_memory_pressure_events"] = "empty",
        ["get_default_trace_events"] = "empty",

        /* The nine system_health reads (#4966) answer empty when the window held no qualifying event (a gated read also counts what it
           filtered out under events_in_window). unavailable with source_observed:false says nothing was captured, and is not admitted. */
        ["get_health_parser_system_health"] = "empty",
        ["get_health_parser_severe_errors"] = "empty",
        ["get_health_parser_io_issues"] = "empty",
        ["get_health_parser_scheduler_issues"] = "empty",
        ["get_health_parser_memory_conditions"] = "empty",
        ["get_health_parser_cpu_tasks"] = "empty",
        ["get_health_parser_memory_broker"] = "empty",
        ["get_health_parser_memory_node_oom"] = "empty",
        ["get_health_parser_significant_waits"] = "empty",

        /* The PostgreSQL event logs, Blocking and Deadlocks (#4966): the window held no event. */
        ["get_pg_deadlocks"] = "empty",
        ["get_pg_log_events"] = "empty",
        ["get_pg_log_summary"] = "empty",
        ["get_pg_instance_events"] = "empty",
        ["get_instance_events"] = "empty",
        ["get_blocking"] = "empty",
        ["get_deadlocks"] = "empty",
        ["get_deadlock_detail"] = "empty",

        /* The horizon read answers empty only when the collector captured in the window and recorded none, so it says "looked and
           found nothing". Wraparound, autovacuum, slots and write stats are not admitted: a partly covered window gets no note on
           their empty or unavailable answer (autovacuum and slots probe only a past window that ends before their data starts). */
        ["get_pg_xmin_horizon"] = "empty",

        /* Index usage (#4966): empty means collection ran and every index is under the size floor, a looked-and-found-nothing answer.
           Its unavailable (one snapshot, or none in the window) says nothing was read, and is not admitted. */
        ["get_pg_index_usage"] = "empty",

        ["get_pg_autovacuum_workers"] = "empty",
        ["get_pg_cron_jobs"] = "empty",
        ["get_pg_progress"] = "empty",
        ["get_pg_sequence_capacity"] = "empty",
        ["get_pg_subscriptions"] = "empty",
        ["get_pg_table_bloat"] = "empty",
        ["get_pg_top_functions"] = "empty",
    };

    /// <summary>
    /// #13455: the reads whose figures come only from the samples inside the window, so what ran before the first of them is not in
    /// the figures. A run stores a row, so a late first sample is a gap in collection. Only <c>get_pg_wait_sampling</c> has no row before the
    /// first wait it ever counted: there the date is that wait's, although the collector ran before it. An autovacuum run without a worker stores a row too.
    /// </summary>
    internal static readonly IReadOnlySet<string> FirstSampleReads = new HashSet<string>(StringComparer.Ordinal)
    {
        "get_pg_autovacuum_workers",
        "get_pg_database_stats",
        "get_pg_io_stats",
        "get_pg_wait_sampling",
        "get_pg_write_stats",
    };

    /// <summary>#13455: the reads of sparse rows, where no row means that nothing was seen, so the collector's good runs show a gap. The statement and
    /// wait reads add up stored differences. A plan capture reads the log written since the run before it, so its first run covers a short gap too.</summary>
    internal static readonly IReadOnlySet<string> FirstRunReads = new HashSet<string>(StringComparer.Ordinal) { "get_pg_plans", "get_pg_top_queries", "get_pg_wait_stats" };

    /// <summary>#13455: the reads that take a window by its two ends (<c>window_start</c>, <c>window_end</c>) in place of <c>hours</c>.</summary>
    internal static readonly IReadOnlySet<string> RangeReads = new HashSet<string>(StringComparer.Ordinal) { "get_pg_top_queries" };

    /// <summary>
    /// A window end as an <c>as_of</c> anchor the tools parse back to the same instant (to the millisecond): the web route
    /// takes the end of a newest-first capped read once and hands it to the read and to <see cref="AddAsync"/>.
    /// </summary>
    internal static string FormatWindowEnd(DateTime endUtc) =>
        endUtc.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);

    /* The read's own validator has refused a window past its reach (168, 720 or no limit) and noted the window for the slow-read row, so this
       only resolves the end (#13455). */
    private static string? ResolveWindowEnd(double hours, string? asOf, out DateTime endUtc) =>
        McpHelpers.ValidateUncappedWindow((int)Math.Ceiling(hours), asOf, out endUtc);

    /// <summary>
    /// Listed reads that list newest first under a row cap, reading <c>collection_time</c> (cap read as <c>truncated</c>,
    /// end as <c>oldest_returned_collection_time</c>). A subset of <see cref="CappedByRead"/>. A <c>truncated</c> flag on any
    /// other read names no time.
    /// </summary>
    internal static readonly IReadOnlySet<string> NewestFirstCappedReads = new HashSet<string>(StringComparer.Ordinal)
    {
        "get_waiting_tasks",
        "get_collection_log",
        "get_pg_server_config_changes",
        "get_plan_corrections",
    };

    /// <summary>
    /// Reads whose tool writes the window-floor keys and whose page panel shows only the newest capture in the window (#11400): the
    /// page strips the keys and draws no note. They are not in <see cref="TableByRead"/>, so nothing
    /// else would remove the tool's UTC sentence.
    /// </summary>
    internal static readonly IReadOnlySet<string> StripOnlyReads = new HashSet<string>(StringComparer.Ordinal)
    {
        "get_pg_extensions",
        "get_pg_index_candidates",
        "get_pg_index_gaps",
        "get_pg_wraparound_tables",
    };

    /// <summary>
    /// Where a listed event read shows its earliest event (#4966): top-level <paramref name="Field"/>, or the minimum of
    /// <paramref name="TimeField"/> under <paramref name="RowsKey"/>. As in <see cref="ViewerEventDataStart.Of"/>, an event
    /// keeps its own time and can precede the first collection, so the notice names the earlier of the two.
    /// </summary>
    /// <remarks><paramref name="PageIsRanked"/>: a page ranked by other than time, when cut, is a sample, so only the
    /// coverage start is used.</remarks>
    internal sealed record EventTimeSpec(string? Field, string? RowsKey, string? TimeField, bool PageIsRanked = false);

    /// <summary>The event reads and where each answers its earliest event shown. Memory pressure rows are stamped
    /// <c>sample_time</c>; the others <c>event_time</c>.</summary>
    internal static readonly IReadOnlyDictionary<string, EventTimeSpec> EventTimeByRead = new Dictionary<string, EventTimeSpec>(StringComparer.Ordinal)
    {
        ["get_blocked_process_xml"] = new("oldest_returned_event_time", null, null),
        ["get_long_query_completions"] = new("oldest_returned_event_time", null, null, PageIsRanked: true),
        ["get_memory_pressure_events"] = new(null, "events", "sample_time"),
        ["get_default_trace_events"] = new(null, "events", "event_time"),

        /* The nine system_health reads (#4966): rows under their own key, each stamped event_time. */
        ["get_health_parser_system_health"] = new(null, "entries", "event_time"),
        ["get_health_parser_severe_errors"] = new(null, "errors", "event_time"),
        ["get_health_parser_io_issues"] = new(null, "issues", "event_time"),
        ["get_health_parser_scheduler_issues"] = new(null, "issues", "event_time"),
        ["get_health_parser_memory_conditions"] = new(null, "events", "event_time"),
        ["get_health_parser_cpu_tasks"] = new(null, "events", "event_time"),
        ["get_health_parser_memory_broker"] = new(null, "events", "event_time"),
        ["get_health_parser_memory_node_oom"] = new(null, "events", "event_time"),
        ["get_health_parser_significant_waits"] = new(null, "waits", "event_time"),

        /* PostgreSQL event logs, Blocking and Deadlocks (#4966). The PG deadlock rows carry occurred_at; the log page names its
           oldest row; get_blocking and the two deadlock tools name theirs in oldest_returned_event_time / _deadlock_time. */
        ["get_pg_deadlocks"] = new(null, "deadlocks", "occurred_at"),
        ["get_pg_log_events"] = new("oldest_returned_at", null, null),
        [CloudDataStart.PostgresRead] = new("oldest_returned_at", null, null),
        [CloudDataStart.Read] = new("oldest_returned_at", null, null),
        ["get_blocking"] = new("oldest_returned_event_time", null, null),
        ["get_deadlocks"] = new("oldest_returned_deadlock_time", null, null),
        ["get_deadlock_detail"] = new("oldest_returned_deadlock_time", null, null),
    };

    /// <summary>
    /// How a capped list says it was cut and where its rows end (#4966): <c>truncated: true</c> (<paramref name="TotalKey"/>
    /// null), or <paramref name="TotalKey"/> greater than <paramref name="ShownKey"/>. The oldest row is
    /// <paramref name="OldestField"/> or the minimum of <paramref name="TimeField"/> under <paramref name="RowsKey"/>. An
    /// <c>order</c> other than <paramref name="NewestFirstOrderWord"/> (when set) means ranked, so the coverage rule applies.
    /// </summary>
    internal sealed record CappedReadSpec(
        string? TotalKey, string? ShownKey, string? OldestField, string? RowsKey, string? TimeField, string? NewestFirstOrderWord);

    /// <summary>The listed reads that list rows newest first under a row cap, each with its spec. The four
    /// <see cref="NewestFirstCappedReads"/> read <c>collection_time</c>; blocked process reports and the Default Trace
    /// list events by their own time.</summary>
    internal static readonly IReadOnlyDictionary<string, CappedReadSpec> CappedByRead = new Dictionary<string, CappedReadSpec>(StringComparer.Ordinal)
    {
        ["get_waiting_tasks"] = new(null, null, "oldest_returned_collection_time", null, null, McpHelpers.CollectionLogOrderNewestFirst),
        ["get_collection_log"] = new(null, null, "oldest_returned_collection_time", null, null, McpHelpers.CollectionLogOrderNewestFirst),
        ["get_plan_corrections"] = new(null, null, "oldest_returned_collection_time", null, null, McpHelpers.CollectionLogOrderNewestFirst),

        /* The changes page names no oldest-returned field: its rows are the changes, newest first, each stamped changed_at. */
        [PgConfigChangesRead] = new(null, null, null, "changes", "changed_at", McpHelpers.CollectionLogOrderNewestFirst),

        /* Event reads (#4966). Blocked process reports: truncated + oldest_returned_event_time, order word event_time_desc. The
           Default Trace has no flag and no oldest field: it is cut when total_events exceeds shown, and its oldest row is the
           minimum event_time. */
        ["get_blocked_process_xml"] = new(null, null, "oldest_returned_event_time", null, null, null),
        ["get_default_trace_events"] = new("total_events", "shown", null, "events", "event_time", null),

        /* The nine system_health reads (#4966): newest first, cut by the limit. Each answers its count of qualifying events beside
           shown and no oldest field, so the oldest row shown is the minimum event_time. */
        ["get_health_parser_system_health"] = new("total_entries", "shown", null, "entries", "event_time", null),
        ["get_health_parser_severe_errors"] = new("error_count", "shown", null, "errors", "event_time", null),
        ["get_health_parser_io_issues"] = new("issue_count", "shown", null, "issues", "event_time", null),
        ["get_health_parser_scheduler_issues"] = new("issue_count", "shown", null, "issues", "event_time", null),
        ["get_health_parser_memory_conditions"] = new("event_count", "shown", null, "events", "event_time", null),
        ["get_health_parser_cpu_tasks"] = new("event_count", "shown", null, "events", "event_time", null),
        ["get_health_parser_memory_broker"] = new("event_count", "shown", null, "events", "event_time", null),
        ["get_health_parser_memory_node_oom"] = new("event_count", "shown", null, "events", "event_time", null),
        ["get_health_parser_significant_waits"] = new("wait_count", "shown", null, "waits", "event_time", null),

        /* PostgreSQL event logs, Blocking and Deadlocks (#4966). The PG deadlock page has truncated and the rows' occurred_at but
           no oldest field and no order word; the log page says "newest first"; the three SQL Server tools carry their oldest
           field and an order word. */
        ["get_pg_deadlocks"] = new(null, null, null, "deadlocks", "occurred_at", null),
        ["get_pg_log_events"] = new(null, null, "oldest_returned_at", null, null, "newest first"),
        ["get_blocking"] = new(null, null, "oldest_returned_event_time", null, null, "event_time_desc"),
        ["get_deadlocks"] = new(null, null, "oldest_returned_deadlock_time", null, null, "deadlock_time_desc"),
        ["get_deadlock_detail"] = new(null, null, "oldest_returned_deadlock_time", null, null, "deadlock_time_desc"),
    };

    /// <summary>
    /// The three window-floor keys a listed read's tool writes itself at the top level of a data answer (#4966).
    /// </summary>
    private static readonly string[] ToolWindowFloorKeys = ["effective_start", "window_truncated", "truncation_note"];

    /// <summary>
    /// #13021: whether a data answer says that its range was not watched to the end. Its keys name the part that was, which the page
    /// shows in place of its own all-clear, so they stay.
    /// </summary>
    private static bool SaysRangeWasNotWatched(JsonObject payload) =>
        payload["window_state"] is JsonValue word && word.TryGetValue<string>(out var state) && state != "all_clear";

    /// <summary>
    /// Removes the tool's own window-floor keys from a data answer (an <c>empty</c> status keeps its copy under <c>hints</c>,
    /// which the page does not read), so a tool's <c>window_truncated: false</c> can neither hide the web's capped note nor
    /// stand in for it.
    /// </summary>
    private static void StripToolWindowFloor(JsonObject? payload)
    {
        if (payload is null)
        {
            return;
        }

        foreach (var key in ToolWindowFloorKeys)
        {
            payload.Remove(key);
        }
    }

    /// <summary>
    /// <paramref name="result"/> with the notice fields added when <paramref name="tool"/> is a listed grid read whose
    /// window starts before coverage, or a capped list (<see cref="CappedByRead"/>) that hit its cap. Else
    /// <paramref name="result"/> itself. <paramref name="hoursBack"/> is the page's window (null or 0: none) and
    /// <paramref name="asOf"/> its anchor.
    /// <para>A tool may write the same three keys itself (#4966). This method's note replaces them. Without one, a tool that says its range was
    /// cut keeps that, with the page's fields added, unless the store or the rows show the whole range (#13455).</para>
    /// </summary>
    internal static async Task<string> AddAsync(
        NpgsqlDataSource postgres, string tool, string? server, double? hoursBack, string? asOf, string result,
        ILogger? logger, CancellationToken cancellationToken, DateTime? serverAddedUtc = null) =>
        MarkEndsNow(asOf, await AddReasonAsync(postgres, tool, server, hoursBack, asOf, result, logger, serverAddedUtc, cancellationToken));

    /// <summary>#13455: <see cref="AddAsync"/> for a window named by its two ends. A read outside <see cref="RangeReads"/>, or an end that is
    /// missing or unreadable, gets no window.</summary>
    internal static Task<string> AddForRangeAsync(
        NpgsqlDataSource postgres, string tool, string? server, string? windowStart, string? windowEnd, string result,
        ILogger? logger, CancellationToken cancellationToken, DateTime? serverAddedUtc = null)
    {
        var named = RangeReads.Contains(tool)
            & TryParseUtc(windowStart ?? "", out var start) & TryParseUtc(windowEnd ?? "", out var end) && end > start;
        return AddAsync(
            postgres, tool, server, named ? (end - start).TotalHours : null, named ? Instant(end) : null, result, logger, cancellationToken, serverAddedUtc);
    }

    /// <summary>The hint of a range nobody watched that ends now (#13245): the collector may be stopped, or its next run is not due yet.</summary>
    internal const string EndsNowHint = "range_ends_now";

    private static string MarkEndsNow(string? asOf, string answer)
    {
        if (!answer.Contains("\"not_watched\"", StringComparison.Ordinal)
            || (asOf is not null && !(TryParseUtc(asOf, out var end) && end >= DateTime.UtcNow.AddMinutes(-5)))
            || ParseNothingFound(answer) is not { } payload
            || payload["hints"] is not JsonObject hints || TextOf(hints, "window_state") != "not_watched")
        {
            return answer;
        }

        hints[EndsNowHint] = true;
        return payload.ToJsonString(McpHelpers.JsonOptions);
    }

    private static async Task<string> AddReasonAsync(
        NpgsqlDataSource postgres, string tool, string? server, double? hoursBack, string? asOf, string result,
        ILogger? logger, DateTime? serverAddedUtc, CancellationToken cancellationToken)
    {
        if (AddServerAddedLater(asOf, serverAddedUtc, result) is { } early)
        {
            return early;
        }

        if (await AddRunsAsync(postgres, tool, server, hoursBack, asOf, result, logger, cancellationToken) is { } judged)
        {
            return judged;
        }

        var answered = await AddNoteAsync(postgres, tool, server, hoursBack, asOf, result, logger, cancellationToken);
        if (!ReferenceEquals(answered, result) || !(TableByRead.ContainsKey(tool) || StripOnlyReads.Contains(tool)))
        {
            return answered;
        }

        /* No note was added. A tool that says its range was cut keeps that, in the page's fields when its start can be read (#13455).
           The keys of a covered range, or of a panel that shows only the newest capture, are removed. */
        try
        {
            if (JsonNode.Parse(result) is JsonObject own && ToolWindowFloorKeys.Any(own.ContainsKey))
            {
                if (SaysRangeWasNotWatched(own))
                {
                    return result;
                }

                if (!StripOnlyReads.Contains(tool) && SaysCut(own))
                {
                    if (hoursBack is not double hours || hours <= 0
                        || TextOf(own, "effective_start") is not { } from || !TryParseUtc(from, out var start)
                        || ResolveWindowEnd(hours, asOf, out var end) is not null)
                    {
                        return result;
                    }

                    AddDataStart(own, start, end.AddHours(-hours), end);
                    return own.ToJsonString(McpHelpers.JsonOptions);
                }

                StripToolWindowFloor(own);
                return own.ToJsonString(McpHelpers.JsonOptions);
            }
        }
        catch (System.Text.Json.JsonException)
        {
        }

        return result;
    }

    private static bool SaysCut(JsonObject payload) =>
        payload["window_truncated"] is JsonValue own && own.TryGetValue<bool>(out var cut) && cut;

    /// <summary>The hint that holds the one sentence a panel shows for a range outside its data (#13185). The whole reason stays in the message.</summary>
    internal const string RangeLineHint = "range_line";

    /// <summary>
    /// #13185: the answer for a past range that ends before the server was added, or null when the rule does not apply: an answer with rows,
    /// one that names a setup step, or one with a sign that something was collected in or before the range. Reads nothing from the store.
    /// </summary>
    private static string? AddServerAddedLater(string? asOf, DateTime? serverAddedUtc, string result)
    {
        if (serverAddedUtc is not { } added || asOf is null || !TryParseUtc(asOf, out var end) || end > added
            || ParseNothingFound(result) is not { } payload
            || payload.ContainsKey("collected_through"))
        {
            return null;
        }

        var hints = payload["hints"] as JsonObject;
        if (NamesAnotherReason(hints)
            || TextOf(hints, "window_state") is "not_held"
            || (TextOf(hints, "effective_start") is { } from && TryParseUtc(from, out var held) && held <= added))
        {
            return null;
        }

        /* The same shape and sentence as an answer the watched-range rule judged. */
        var line = WatchedRange.AddedAfterRange(added.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + " UTC");
        if (hints is null)
        {
            payload["hints"] = hints = new JsonObject();
        }

        hints["effective_start"] = null;
        hints["effective_end"] = null;
        hints["window_truncated"] = true;
        hints["window_state"] = "not_watched";
        hints["truncation_note"] = line;
        hints[RangeLineHint] = line;
        payload["status"] = "unavailable";
        payload["message"] = LineFirst(line, payload);
        return payload.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// Reads whose answer does not say why its range is empty, each with its collector, whose runs give the reason (#13245). The first row of
    /// three of them can come long after the first run, and two run hourly or daily. The write counters answer <c>empty</c> when nobody watched. From the other three that word means that rows were
    /// read, or that a clean run fell in the range, so it stays.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> CollectorOfUnexplainedRead = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        ["get_pg_sequence_capacity"] = "pg_sequence_capacity",
        ["get_pg_top_functions"] = "pg_function_stats",
        ["get_pg_wraparound_tables"] = "pg_wraparound_tables",
        ["get_pg_write_stats"] = "pg_write_stats",
    };

    /// <summary>
    /// #13245: the answer with one sentence on why its range is empty, or null when it stays as it is: rows, a setup step, an offline server, or
    /// a range that was watched. A run that failed in the range gives no sentence, because the page then points at the collectors. Reads the
    /// store only for an empty answer.
    /// </summary>
    private static async Task<string?> AddRunsAsync(
        NpgsqlDataSource postgres, string tool, string? server, double? hoursBack, string? asOf, string result, ILogger? logger, CancellationToken cancellationToken)
    {
        if (!CollectorOfUnexplainedRead.TryGetValue(tool, out var collector)
            || string.IsNullOrWhiteSpace(server) || hoursBack is not double hours || hours <= 0
            || ParseNothingFound(result) is not { } payload
            || (TextOf(payload, "status") == "empty" && tool != "get_pg_write_stats")
            || payload.ContainsKey("collected_through")
            || payload["hints"] is JsonObject own && (NamesAnotherReason(own) || own.ContainsKey("server_offline"))
            || ResolveWindowEnd(hours, asOf, out var end) is not null)
        {
            return null;
        }

        try
        {
            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server, cancellationToken);
            var start = end.AddHours(-hours);
            if (error is not null
                || await CollectorWatchReader.ReadAsync(postgres, resolved.ServerId, null, collector, start, end, cancellationToken) is not { } range)
            {
                return null;
            }

            var verdict = range.Judge();
            if (range.OtherRuns > 0)
            {
                return verdict.Kind == WatchKind.EveryRunFailed ? Explained(payload, verdict.Sentence!, verdict.State, pageLine: false) : null;
            }

            if (range.OkRuns == 0 && range.LastOkUtc is null && end < DateTime.UtcNow.AddMinutes(-5)
                && await FirstRowAfterAsync(postgres, collector, resolved.ServerId, end, cancellationToken) is { } first)
            {
                return Explained(payload, DataStartsAt(first), "not_held", dataStart: first);
            }

            if (range.LiesBetweenRuns && await CollectorWatchReader.IsSwitchedOnAsync(postgres, resolved.ServerId, collector, cancellationToken))
            {
                return Explained(payload, $"Collected {HowOften(range.IntervalMinutes)}, and no run falls in this range.", "not_watched");
            }

            if (verdict.Kind is WatchKind.NotWatched or WatchKind.NotHeld)
            {
                return Explained(payload, verdict.Sentence!, verdict.State);
            }

            if (range.OkRuns == 0)
            {
                return Explained(payload, WatchedRange.DidNotRun(collector), "not_watched");
            }

            return range is { RowsStored: 0, RefusedRowsStored: 0 }
                ? Explained(payload, $"The {collector} collector ran in this range and stored no rows.", null)
                : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ProbeFailed(result, ex, tool, logger, cancellationToken);
            return null;
        }
    }

    /// <summary>The panel's oldest row when it comes after the range and no good run or row does before, else null.</summary>
    private static async Task<DateTime?> FirstRowAfterAsync(
        NpgsqlDataSource postgres, string collector, int serverId, DateTime end, CancellationToken cancellationToken)
    {
        var source = DataWindowFloor.Source.ForSparseCollectorRuns(collector, DarlingRetention.EffectivePurgeRetentionDays(collector, 1));
        return await DataWindowFloor.HoldsRowAtOrBeforeAsync(postgres, source, serverId, end, StorageCommandDeadlines.McpReadSeconds, cancellationToken)
            ? null
            : await DataWindowFloor.OldestRowAsync(postgres, source, serverId, StorageCommandDeadlines.McpReadSeconds, cancellationToken);
    }

    /// <summary>The answer with <paramref name="line"/> as its reason. A null <paramref name="state"/> is a range that was watched. Without
    /// <paramref name="pageLine"/> the page words the state itself.</summary>
    private static string Explained(JsonObject payload, string line, string? state, DateTime? dataStart = null, bool pageLine = true)
    {
        var hints = new JsonObject();
        if (pageLine)
        {
            hints[RangeLineHint] = line;
        }

        if (state is not null)
        {
            payload["status"] = "unavailable";
            hints["effective_start"] = dataStart is { } at ? Instant(at) : null;
            hints["window_truncated"] = true;
            hints["window_state"] = state;
            hints["truncation_note"] = line;
        }

        payload["message"] = LineFirst(line, payload);
        payload["hints"] = hints;
        return payload.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>A collector's interval in words: "once a day", "every 5 minutes".</summary>
    internal static string HowOften(int minutes) => minutes switch
    {
        1 => "once a minute",
        60 => "once an hour",
        1440 => "once a day",
        _ when minutes % 1440 == 0 => $"every {minutes / 1440} days",
        _ when minutes % 60 == 0 => $"every {minutes / 60} hours",
        _ => $"every {minutes} minutes",
    };

    /// <summary>True for a window before collection started and for one whose rows are purged. The page writes the time in the browser's zone.</summary>
    private static string DataStartsAt(DateTime start) =>
        $"This panel's data starts at {start.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)} UTC, after this range.";

    /// <summary>The parsed answer when its status says there is nothing to show, else null.</summary>
    private static JsonObject? ParseNothingFound(string result)
    {
        try
        {
            return JsonNode.Parse(result) is JsonObject payload && TextOf(payload, "status") is "empty" or "unavailable" ? payload : null;
        }
        catch (System.Text.Json.JsonException)
        {
            return null;
        }
    }

    /// <summary>Whether an empty answer's hints give a reason that is not the range's place in time: a setup step, runs in the range, or samples in it.</summary>
    private static bool NamesAnotherReason(JsonObject? hints) =>
        TextOf(hints, "reason") is not null
        || TextOf(hints, "window_state") is "all_clear" or "partly_watched" or "partly_read" or "every_run_failed"
        || SampleCounts.Any(key => hints?[key] is JsonValue count && count.ToString() != "0");

    private static readonly string[] SampleCounts = ["samples_in_window", "snapshots_in_window"];

    private static string? TextOf(JsonObject? node, string key) =>
        node?[key] is JsonValue value && value.TryGetValue<string>(out var text) ? text : null;

    /// <summary>The answer's message with <paramref name="line"/> in front, once, so a page that shows one sentence shows that one.</summary>
    private static string LineFirst(string line, JsonObject payload)
    {
        var rest = (TextOf(payload, "message") ?? "").Replace(line, "", StringComparison.Ordinal).Replace("  ", " ", StringComparison.Ordinal).Trim();
        return rest.Length == 0 ? line : line + " " + rest;
    }

    private static async Task<string> AddNoteAsync(
        NpgsqlDataSource postgres, string tool, string? server, double? hoursBack, string? asOf, string result,
        ILogger? logger, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(server)
            || hoursBack is not double hours
            || hours <= 0
            || !(TryGetReadSources(tool, out var sources) || TryGetNotStartedSource(tool, out sources)))
        {
            return result;
        }

        JsonObject? payload;
        try
        {
            payload = JsonNode.Parse(result) as JsonObject;
        }
        catch (System.Text.Json.JsonException)
        {
            return result;
        }

        /* #12836, #12880: a window ending before the data starts says so ("empty" only with its own end), else the note below
           applies. The other sparse reads probe only a past window: one ending now cannot lie before their table edge. */
        Probe? probe = null;
        var runsCount = NotStartedReads.Contains(tool) || (asOf is not null && CollectorRunsByRead.ContainsKey(tool));
        if (payload is not null
            && (runsCount || IsUnexplainedPastRange(tool, asOf, sources, payload))
            && payload["status"] is JsonValue word && word.TryGetValue<string>(out var said)
            && (said == "unavailable" || (said == "empty" && asOf is not null)))
        {
            (var answered, probe) = await AddNotStartedAsync(postgres, tool, server, hours, asOf, sources, runsCount, payload, result, logger, cancellationToken);
            if (probe is null)
            {
                return answered;
            }
        }

        if (NotStartedTableByRead.ContainsKey(tool))
        {
            return result;
        }

        /* A list at its row cap still gets the capped note below, which names the oldest row on the page. */
        if (payload is not null && !CappedByRead.ContainsKey(tool) && SaysRangeWasNotWatched(payload))
        {
            return result;
        }

        /* Strips the parsed copy: a note goes out on it. The early returns below that send `result` itself have no answer about the range,
           and AddReasonAsync then decides on the tool's keys. */
        var toolSaysCut = payload is not null && SaysCut(payload);
        StripToolWindowFloor(payload);

        /* Rows, or the answer that says the read looked and found nothing (#4966, NothingFoundStatusByRead): an empty span
           over a short history reads as "nothing happened" when it is only short, so that answer gets the note too. The
           probe counts a server only when it holds a row or logged a run in the window, so a server that did neither is
           left without one, as before. Any other envelope (unavailable, not_collected, invalid; NotStartedReads are handled
           above), an error, or a tool that already reports its own window floor is left as it is. */
        if (payload is null
            || (payload.ContainsKey("status") && !IsRowStatus(tool, payload) && !IsNothingFoundStatus(tool, payload))
            || payload.ContainsKey("error")
            || payload.ContainsKey("window_truncated"))
        {
            return result;
        }

        /* A newest-first list that hit its row cap (#4966): the grid ends at the oldest row the read returned, which
           the store's coverage cannot move, so the note names that row. The answer carries it, so no probe: a store
           that covers the whole range still gets the note, and a store that does not names the same row, never an
           earlier one the grid does not show. */
        if (CappedByRead.TryGetValue(tool, out var cappedSpec) && TryReadCappedStart(cappedSpec, payload, out var oldestShown, out var oldestText))
        {
            if (ResolveWindowEnd(hours, asOf, out var cappedEnd) is not null)
            {
                return result;
            }

            /* Only a page that stops short of the window's start is cut by its row cap. One whose oldest row is at the
               start, or before it, shows the whole range, so it says nothing: strictly later, with no slack (the
               90-minute slack belongs to the coverage rule below), as Lite's capped grids judge it
               (ServerTab.ApplyCappedWindowFloorToBanner). */
            var cappedStart = cappedEnd.AddHours(-hours);
            if (oldestShown <= cappedStart)
            {
                return toolSaysCut ? payload.ToJsonString(McpHelpers.JsonOptions) : result;
            }

            payload["window_truncated"] = true;
            payload["effective_start"] = oldestText;
            payload["truncation_note"] = ComposeStoreAvailability.BuildCappedListNotice(oldestShown, cappedStart, cappedEnd);
            AddInstants(payload, OldestShownField, oldestShown, cappedStart, cappedEnd);
            return payload.ToJsonString();
        }

        /* A window no longer than the slack can never be called cut by the store: the coverage rule needs a start more
           than RawWindowFloor's 90 minutes after the window's own, and the probe reports none at or after the window's
           end, so a window of an hour or less always comes back covered. Skip the registry read and the floor read that
           would say so (the capped list above does not use the probe and keeps its note at any length). Only the first sample
           or run of a DatesLateStart answer is looked up then. */
        var withinSlack = TimeSpan.FromHours(hours) <= DurationTrendRouting.TruncationSlack;
        var datesLateStart = DatesLateStart(tool, payload);
        if (withinSlack && !datesLateStart)
        {
            return result;
        }

        try
        {
            probe ??= await ResolveProbeAsync(postgres, tool, server, hours, asOf, sources, cancellationToken);
            if (probe is null)
            {
                return result;
            }

            var windowEnd = probe.WindowEnd;
            var windowStart = windowEnd.AddHours(-hours);
            var lateSample = datesLateStart ? await LateStartAsync(postgres, tool, probe, windowStart, cancellationToken) : null;
            var earlyEnd = datesLateStart ? await EarlyEndAsync(postgres, tool, probe, windowStart, logger, cancellationToken) : null;
            DateTime? dataStart;
            var unnoted = result;
            if (CloudDataStart.Serves(tool))
            {
                var starts = await CloudDataStart.ReadAsync(postgres, tool, probe.ServerId, windowStart, windowEnd, cancellationToken);
                dataStart = starts.TryGetValue(CloudDataStart.Events, out var events) ? events : null;
                if (AddPanelStarts(payload, starts, windowStart, windowEnd))
                {
                    unnoted = payload.ToJsonString(McpHelpers.JsonOptions);
                }
            }
            else if (withinSlack)
            {
                dataStart = null;
            }
            else
            {
                dataStart = await DataWindowFloor.GetAsync(
                    postgres, probe.Sources, [probe.ServerName], windowStart, windowEnd, StorageCommandDeadlines.McpReadSeconds, cancellationToken);
            }

            /* An event read follows the event-time rule (ViewerEventDataStart.Of): the earlier of the coverage start and the
               earliest event the page shows, or that event alone when the probe found no coverage but rows exist. Any other
               read keeps the coverage start, and a probe with no start says nothing. */
            var start = dataStart;
            if (EventTimeByRead.TryGetValue(tool, out var eventTime))
            {
                /* A cut page ranked by duration is a sample of the window: its earliest event is not the window's earliest, so
                   only the coverage start applies. */
                var sampled = eventTime.PageIsRanked && payload["truncated"] is JsonValue cut && cut.TryGetValue<bool>(out var wasCut) && wasCut;
                start = sampled
                    ? dataStart
                    : ViewerEventDataStart.Of(dataStart, ReadEarliestEvent(payload, eventTime.Field, eventTime.RowsKey, eventTime.TimeField));
            }

            /* The table can start long before a gap at the window's start (#13455). */
            if (lateSample is { } late && (start is null || late > start))
            {
                start = late;
            }

            if (!RawWindowFloor.IsTruncated(start, windowStart))
            {
                if (lateSample is { } sample)
                {
                    AddInstants(payload, FirstSampleField, sample, windowStart, windowEnd);
                    return WithLastSample(payload.ToJsonString(McpHelpers.JsonOptions), earlyEnd, windowEnd);
                }

                /* An event on the page from before the coverage start shows that the range is not cut, whatever the tool says. */
                if (toolSaysCut && EventTimeByRead.ContainsKey(tool))
                {
                    return payload.ToJsonString(McpHelpers.JsonOptions);
                }

                /* #13244: a null start is no proof, and an event's own time can reach before the collection, so only the store's start counts,
                   without the 90-minute slack, which keeps the note quiet and proves nothing. A tool that
                   dates its own first sample sees a gap over the start, which the store's start does not. */
                if (toolSaysCut || dataStart is null || dataStart > windowStart || IsNothingFoundStatus(tool, payload))
                {
                    return WithLastSample(unnoted, earlyEnd, windowEnd);
                }

                /* #13625: estimated plans are stored by failed log reads too, so rows alone do not say that plans were captured. */
                if (tool == "get_pg_plans"
                    && !await DataWindowFloor.HoldsGoodRunAsync(postgres, probe.Sources[0], probe.ServerId, windowStart, windowEnd, StorageCommandDeadlines.McpReadSeconds, cancellationToken))
                {
                    return WithLastSample(unnoted, earlyEnd, windowEnd);
                }

                payload[RangeStartHeldField] = true;
                return WithLastSample(payload.ToJsonString(McpHelpers.JsonOptions), earlyEnd, windowEnd);
            }

            AddDataStart(payload, start!.Value, windowStart, windowEnd);
            return WithLastSample(payload.ToJsonString(), earlyEnd, windowEnd);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return ProbeFailed(result, ex, tool, logger, cancellationToken);
        }
    }

    /* #13455: whether a late first sample or run would change what the answer's figures cover. Performance Insights rows come from another table. */
    private static bool DatesLateStart(string tool, JsonObject payload) =>
        !IsNothingFoundStatus(tool, payload)
        && (FirstRunReads.Contains(tool) || (FirstSampleReads.Contains(tool) && TextOf(payload, "source") != "performance_insights"));

    /// <summary>#13455: the first sample in the window (<see cref="FirstSampleReads"/>) or the first run (<see cref="FirstRunReads"/>) when it comes
    /// late, else null. Up to a twentieth of the window, a gap is too small to move an hourly rate.</summary>
    private static async Task<DateTime?> LateStartAsync(NpgsqlDataSource postgres, string tool, Probe probe, DateTime windowStart, CancellationToken cancellationToken)
    {
        var minimumGap = MinimumGap(windowStart, probe.WindowEnd);
        return FirstRunReads.Contains(tool)
            ? await DataWindowFloor.FirstRunAfterGapAsync(
                postgres, probe.Sources[0], probe.ServerId, windowStart, probe.WindowEnd, minimumGap, StorageCommandDeadlines.McpReadSeconds, cancellationToken)
            : await DataWindowFloor.FirstSampleAfterGapAsync(
                postgres, probe.Sources[0], probe.ServerId, windowStart, probe.WindowEnd, minimumGap, StorageCommandDeadlines.McpReadSeconds, cancellationToken);
    }

    private static TimeSpan MinimumGap(DateTime windowStart, DateTime windowEnd)
    {
        var twentieth = (windowEnd - windowStart) / 20;
        return twentieth < DurationTrendRouting.TruncationSlack ? twentieth : DurationTrendRouting.TruncationSlack;
    }

    /// <summary>#13575: the last sample or run in the window when it comes long before the end, else null. The limits are those of <see cref="LateStartAsync"/>.</summary>
    /// <remarks>A failure here leaves the end unnamed and keeps what the start of the window says.</remarks>
    private static async Task<DateTime?> EarlyEndAsync(
        NpgsqlDataSource postgres, string tool, Probe probe, DateTime windowStart, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            return await DataWindowFloor.LastSampleBeforeGapAsync(
                postgres, probe.Sources[0], probe.ServerId, windowStart, probe.WindowEnd, MinimumGap(windowStart, probe.WindowEnd),
                FirstRunReads.Contains(tool), StorageCommandDeadlines.McpReadSeconds, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            cancellationToken.ThrowIfCancellationRequested();
            logger?.LogDebug(ex, "The data-end probe for {Tool} failed; the answer does not say where its data ends.", tool);
            return null;
        }
    }

    private static string WithLastSample(string answer, DateTime? lastSample, DateTime windowEnd)
    {
        if (lastSample is not { } last || JsonNode.Parse(answer) is not JsonObject payload)
        {
            return answer;
        }

        payload[LastSampleField] = Instant(last);
        payload[WindowEndField] = Instant(windowEnd);
        return payload.ToJsonString(McpHelpers.JsonOptions);
    }

    private static void AddDataStart(JsonObject into, DateTime start, DateTime windowStart, DateTime windowEnd)
    {
        into["window_truncated"] = true;
        into["effective_start"] = start.ToString("o", CultureInfo.InvariantCulture);
        into["truncation_note"] = ComposeStoreAvailability.BuildDataStartNotice(start, windowStart, windowEnd);
        AddInstants(into, DataStartField, start, windowStart, windowEnd);
    }

    /// <summary>#13303: the start of each panel that does not show the reply's own list, when it lies inside the window. False when none does.</summary>
    private static bool AddPanelStarts(JsonObject payload, IReadOnlyDictionary<string, DateTime> starts, DateTime windowStart, DateTime windowEnd)
    {
        var panels = new JsonObject();
        foreach (var (panel, start) in starts)
        {
            if (panel != CloudDataStart.Events && RawWindowFloor.IsTruncated(start, windowStart))
            {
                var own = new JsonObject();
                AddDataStart(own, start, windowStart, windowEnd);
                panels[panel] = own;
            }
        }

        if (panels.Count == 0)
        {
            return false;
        }

        payload[CloudDataStart.PanelStartsField] = panels;
        return true;
    }

    /// <summary>The reads whose answer for a window with nothing in it says where the store's data starts, if that is after the window (#12836).</summary>
    internal static readonly string[] NotStartedReads =
        ["get_pg_autovacuum_workers", "get_pg_connection_trend", "get_pg_connections", "get_pg_disk_usage", "get_pg_progress"];

    /// <summary>
    /// Reads that get no partial-window note here and still say where their data starts when a past range ends before it (#13185). For each,
    /// one raw table that holds a row from the first normal run on decides whether the range is empty. A read that a rollup or an event table can answer stays out.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, string> NotStartedTableByRead = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        ["get_file_io_trend"] = "file_io_stats",
        ["get_lock_wait_trend"] = "wait_stats",
        ["get_memory_trend"] = "memory_stats",
        ["get_perfmon_trend"] = "perfmon_stats",
        ["get_pg_plan_capture_readiness"] = "pg_plan_capture_readiness",
        ["get_tempdb_trend"] = "tempdb_stats",
        ["get_wait_trend"] = "wait_stats",
    };

    /// <summary>
    /// The <see cref="TableByRead"/> tables that hold a row from the first normal run on, so their oldest row is where the data starts (#13185).
    /// In any other table the oldest row can be the first deadlock or the first long query, long after collection began.
    /// </summary>
    internal static readonly IReadOnlySet<string> TablesFilledFromTheFirstRun = new HashSet<string>(StringComparer.Ordinal)
    {
        "database_config", "latch_stats", "memory_grant_stats", "pg_cpu_utilization", "pg_database_stats", "pg_host_stats", "pg_io_stats",
        "pg_kernel_stats", "pg_server_config", "pg_statement_stats", "pg_wait_stats", "pg_wraparound_stats", "pg_write_stats",
        "server_config", "spinlock_stats", "wait_stats",
    };

    private static bool TryGetNotStartedSource(string tool, out IReadOnlyList<DataWindowFloor.Source> sources)
    {
        sources = NotStartedTableByRead.TryGetValue(tool, out var table) && TryGetSource(table, out var source) ? [source] : [];
        return sources.Count > 0;
    }

    /// <summary>
    /// #13185: an answer for a past range that holds nothing and names no other reason, so where the data starts is worth a probe. A read over
    /// several tables is left out, because one table's start is not the panel's. A range that ends now cannot end before the data starts.
    /// </summary>
    private static bool IsUnexplainedPastRange(string tool, string? asOf, IReadOnlyList<DataWindowFloor.Source> sources, JsonObject payload) =>
        sources.Count == 1
        && asOf is not null && TryParseUtc(asOf, out var end) && end < DateTime.UtcNow.AddMinutes(-5)
        && (NotStartedTableByRead.ContainsKey(tool)
            || (TextOf(payload, "status") == "unavailable"
                && (EngineCounterTableByRead.TryGetValue(tool, out var table) || TableByRead.TryGetValue(tool, out table))
                && TablesFilledFromTheFirstRun.Contains(table)))
        && !NamesAnotherReason(payload["hints"] as JsonObject);

    /// <summary>What a data-start read needs: the registered server, the window's end and the tables that serve this server.</summary>
    private sealed record Probe(int ServerId, string ServerName, DateTime WindowEnd, IReadOnlyList<DataWindowFloor.Source> Sources);

    /// <summary>The probe for a read, or null for a server or a window it cannot use. An Aurora wait trend is served by the engine's counters (#13022).</summary>
    private static async Task<Probe?> ResolveProbeAsync(
        NpgsqlDataSource postgres, string tool, string server, double hours, string? asOf, IReadOnlyList<DataWindowFloor.Source> sources, CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server, cancellationToken);
        if (error is not null || ResolveWindowEnd(hours, asOf, out var windowEnd) is not null)
        {
            return null;
        }

        if (EngineCounterTableByRead.TryGetValue(tool, out var counterTable)
            && await DarlingPgTrendReader.GetWaitTrendArmAsync(postgres, resolved.ServerId, cancellationToken) == DarlingPgTrendReader.PgWaitTrendArm.EngineCumulative
            && TryGetSource(counterTable, out var counters))
        {
            sources = [counters];
        }

        return new Probe(resolved.ServerId, resolved.ServerName, windowEnd, sources);
    }

    /* The answer, and the probe when the data reaches into the window, so a partial-window note can still apply. No probe: the answer is
       final. runsCount: a good run without rows starts the data too (NotStartedReads and the sparse reads), any other read needs a stored row. */
    private static async Task<(string Answer, Probe? Next)> AddNotStartedAsync(
        NpgsqlDataSource postgres, string tool, string server, double hours, string? asOf, IReadOnlyList<DataWindowFloor.Source> sources, bool runsCount,
        JsonObject payload, string result, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            if (await ResolveProbeAsync(postgres, tool, server, hours, asOf, sources, cancellationToken) is not { } probe)
            {
                return (result, null);
            }

            var source = probe.Sources[0];
            /* The wait sampler stores nothing until something waits, so only the engine's counters give a wait trend its start. */
            if (!runsCount && EngineCounterTableByRead.TryGetValue(tool, out var counters) && source.Relation != counters)
            {
                return (result, null);
            }

            var windowStart = probe.WindowEnd.AddHours(-hours);
            var first = runsCount
                ? await DataWindowFloor.GetAsync(
                    postgres, [source], [probe.ServerName], windowStart, DateTime.UtcNow,
                    StorageCommandDeadlines.McpReadSeconds, goodRunsOnly: true, cancellationToken)
                : await DataWindowFloor.OldestRowAsync(postgres, source, probe.ServerId, StorageCommandDeadlines.McpReadSeconds, cancellationToken);
            if (first is not { } start)
            {
                return (result, null);
            }

            if (start <= probe.WindowEnd)
            {
                /* An oldest row before the window, in a read that found nothing, is a gap, and no start lies inside the window. */
                return (result, runsCount || start > windowStart ? probe : null);
            }

            /* Data on both sides of the window is a gap in the collector's history, so the read's own sentence stands. */
            if (runsCount
                && await DataWindowFloor.HoldsRowAtOrBeforeAsync(postgres, source, probe.ServerId, windowStart, StorageCommandDeadlines.McpReadSeconds, cancellationToken))
            {
                return (result, null);
            }

            var line = DataStartsAt(start);
            payload["message"] = LineFirst(line, payload);
            var hints = new JsonObject { ["effective_start"] = Instant(start), [RangeLineHint] = line };
            if (TextOf(payload, "status") == "unavailable")
            {
                hints["window_state"] = "not_held";
            }

            payload["hints"] = hints;
            return (payload.ToJsonString(McpHelpers.JsonOptions), null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (ProbeFailed(result, ex, tool, logger, cancellationToken), null);
        }
    }

    /// <summary>What a failed data-start probe becomes. #5678: a cancelled caller is not a failed probe. A connect timeout that
    /// beats Npgsql's look at the token arrives as a different exception type, and answering the grid would hide that the request
    /// was abandoned, so the cancellation wins whatever the exception's type. Anything else is a Debug line and the unannotated
    /// grid. Its own method so the rule is tested on a hand-built exception and token, with no connection attempt to time.</summary>
    internal static string ProbeFailed(string result, Exception exception, string tool, ILogger? logger, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        /* Debug, like the Custom Views runner's probe: the grid is still answered, and this runs once per grid
           refresh, so a standing fault at Warning would put a line in the log on every one. */
        logger?.LogDebug(exception, "The data-start probe for {Tool} failed; the grid is answered without a partial-window notice.", tool);
        return result;
    }

    /// <summary>
    /// #13244: true on an answer with rows when the coverage check ran and the data starts at or before the window's start. Absent when the
    /// check was skipped (90 minutes or less), failed, or found no start or a later one, and when the tool said that its range was cut. It says nothing of the window's end.
    /// </summary>
    internal const string RangeStartHeldField = "range_start_held";

    /// <summary>#13455: the first sample or run in the window, as a UTC instant, when it comes late enough to matter
    /// (<see cref="LateStartAsync"/>) and too early for a note. The compare page takes its hourly rates from it.</summary>
    internal const string FirstSampleField = "first_sample_utc";

    /// <summary>#13575: the last sample or run in the window, as a UTC instant, when it comes long before the window's end
    /// (<see cref="EarlyEndAsync"/>). The compare page ends the held time there.</summary>
    internal const string LastSampleField = "last_sample_utc";

    /// <summary>Where the data starts, as a UTC instant: the coverage note's first field (<see cref="AddAsync"/>).</summary>
    internal const string DataStartField = "data_start_utc";

    /// <summary>The oldest row a capped list shows, as a UTC instant: the capped note's first field.</summary>
    internal const string OldestShownField = "oldest_shown_utc";

    /// <summary>The window's start, as a UTC instant: on both notes.</summary>
    internal const string WindowStartField = "window_start_utc";

    /// <summary>The window's end, as a UTC instant: on both notes.</summary>
    internal const string WindowEndField = "window_end_utc";

    /// <summary>
    /// The data-start sentence a Custom Views panel's answer carries (#4966), the one <c>notice</c> holds, so the page
    /// can write that sentence again in the browser's zone and leave any row-cap sentence beside it as it is.
    /// </summary>
    internal const string DataStartNoteField = "data_start_note";

    /// <summary>
    /// The three instants a grid's coverage note carries (<see cref="DataStartField"/>, <see cref="WindowStartField"/>,
    /// <see cref="WindowEndField"/>), added to a Custom Views panel's answer beside <c>notice</c> (#4966). The page composes
    /// the note again from them in its own clock. <paramref name="sentence"/> is the data-start sentence inside <c>notice</c>.
    /// </summary>
    internal static void AddComposedPanelInstants(
        JsonObject payload, string sentence, DateTime dataStartUtc, DateTime windowStartUtc, DateTime windowEndUtc)
    {
        payload[DataStartNoteField] = sentence;
        AddInstants(payload, DataStartField, dataStartUtc, windowStartUtc, windowEndUtc);
    }

    /// <summary>
    /// The note's instants as fields beside its sentence (#4966). The sentence names them in UTC for an MCP client, while the
    /// page prints times in the browser's zone (<c>localTime</c>) and composes the note again from these (<c>util.js</c>), so
    /// a note above a grid reads in the grid's own clock. Each is an ISO instant with an explicit <c>Z</c>. A page that finds
    /// one missing draws the sentence as sent.
    /// </summary>
    private static void AddInstants(JsonObject payload, string startField, DateTime start, DateTime windowStart, DateTime windowEnd)
    {
        payload[startField] = Instant(start);
        payload[WindowStartField] = Instant(windowStart);
        payload[WindowEndField] = Instant(windowEnd);
    }

    /* Every instant here is UTC: the store's times carry no zone, and the window comes from DateTime.UtcNow or the
       request's as_of. Stamped Utc, so the "o" form ends in Z. */
    private static string Instant(DateTime utc) =>
        DateTime.SpecifyKind(utc, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);

    /// <summary>
    /// Whether a newest-first list's answer says its row cap cut it (<see cref="CappedReadSpec"/>: <c>truncated: true</c>, or a
    /// total greater than the count shown), and the time of its oldest returned row, read as UTC (the store's times carry no
    /// zone). False for an answer that did not hit its cap, was ranked by something other than time, or names no readable
    /// time: those take the coverage rule.
    /// </summary>
    private static bool TryReadCappedStart(CappedReadSpec spec, JsonObject payload, out DateTime oldestShownUtc, out string oldestText)
    {
        oldestShownUtc = default;
        oldestText = string.Empty;

        if (!HitCap(spec, payload))
        {
            return false;
        }

        /* A read that can rank its page by something other than time says which order it answered in: a page ranked
           slowest first (get_collection_log with a duration floor) is a sample of the whole window, so its oldest row
           names no reach and the coverage rule applies. A page with no order field is the time-ordered one. */
        if (spec.NewestFirstOrderWord is not null
            && payload["order"] is JsonValue order
            && order.TryGetValue<string>(out var orderText)
            && !string.Equals(orderText, spec.NewestFirstOrderWord, StringComparison.Ordinal))
        {
            return false;
        }

        var text = EarliestTimeText(payload, spec.OldestField, spec.RowsKey, spec.TimeField);
        if (text is null
            || !TryParseUtc(text, out oldestShownUtc))
        {
            return false;
        }

        oldestText = text;
        return true;
    }

    private static bool HitCap(CappedReadSpec spec, JsonObject payload)
    {
        if (spec.TotalKey is null)
        {
            return payload["truncated"] is JsonValue cap && cap.TryGetValue<bool>(out var hit) && hit;
        }

        return payload[spec.TotalKey] is JsonValue total && total.TryGetValue<long>(out var all)
            && payload[spec.ShownKey!] is JsonValue shown && shown.TryGetValue<long>(out var count)
            && all > count;
    }

    private static bool TryParseUtc(string text, out DateTime utc) =>
        DateTime.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out utc);

    /* The earliest event time an answer shows, as the text the tool wrote: the top-level field when one is named and readable,
       else the earliest time field over the rows. Null when nothing readable is there. */
    private static string? EarliestTimeText(JsonObject payload, string? field, string? rowsKey, string? timeField)
    {
        if (field is not null)
        {
            return payload[field] is JsonValue v && v.TryGetValue<string>(out var read) ? read : null;
        }

        if (rowsKey is null || timeField is null || payload[rowsKey] is not JsonArray rows)
        {
            return null;
        }

        string? oldestText = null;
        DateTime oldest = default;
        foreach (var row in rows)
        {
            if (row?[timeField] is JsonValue value
                && value.TryGetValue<string>(out var text)
                && TryParseUtc(text, out var at)
                && (oldestText is null || at < oldest))
            {
                oldestText = text;
                oldest = at;
            }
        }

        return oldestText;
    }

    private static DateTime? ReadEarliestEvent(JsonObject payload, string? field, string? rowsKey, string? timeField) =>
        EarliestTimeText(payload, field, rowsKey, timeField) is string text && TryParseUtc(text, out var at) ? at : null;

    /// <summary>The PostgreSQL configuration changes read: a newest-first list of changes under <c>limit</c>, whose answer
    /// says it was cut (<c>truncated</c>) but carries its rows' times only on the rows (<c>changes[].changed_at</c>).</summary>
    internal const string PgConfigChangesRead = "get_pg_server_config_changes";

    /* Whether the answer's status word is one this read puts on its ROWS (RowStatusByRead) rather than an envelope.
       get_pg_blocking has a second row word, for a window whose only chains are cycles. */
    private static bool IsRowStatus(string tool, JsonObject payload) =>
        payload["status"] is JsonValue word && word.TryGetValue<string>(out var status)
        && ((RowStatusByRead.TryGetValue(tool, out var own) && string.Equals(own, status, StringComparison.Ordinal))
            || (tool == "get_pg_blocking" && status == "cycles_only"));

    /* Whether the answer's status word is this read's own "looked and found nothing" one (NothingFoundStatusByRead). */
    private static bool IsNothingFoundStatus(string tool, JsonObject payload) =>
        NothingFoundStatusByRead.TryGetValue(tool, out var expected)
        && payload["status"] is JsonValue word
        && word.TryGetValue<string>(out var status)
        && (string.Equals(status, expected, StringComparison.Ordinal)
            /* #12948: an empty range nobody watched says "unavailable", and where the data starts is still worth a note. */
            || (expected == "empty" && McpHelpers.IsEmptyEnvelope(payload.ToJsonString())));
}
