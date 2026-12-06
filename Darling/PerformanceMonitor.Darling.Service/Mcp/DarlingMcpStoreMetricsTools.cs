/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.FrontDoor;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The store self-metrics MCP surface (#2068) — "how fast is the monitoring store growing and what's
/// driving it" as a query instead of an expedition. Reads the series the hourly <c>StoreSelfMetrics</c>
/// sweep persists: the latest size/compression snapshot per object (each hypertable, each continuous
/// aggregate, each payload dimension table, each named plain table, the two catch-all rows, the whole
/// store) plus the daily series for the window, with the whole-store daily growth and the derived
/// per-server ingest rate — the number onboarding N servers multiplies. Since #3582 it also states its own
/// coverage: how much of <c>pg_database_size</c> the named rows account for, how much sits in relations
/// nobody named, and whether the whole reconciles — because on the largest production store the previous
/// inventory answered "here is the store" for 38% of it and a growth investigation trusted it. Store-level
/// by nature, so unlike almost every other read tool it takes no <c>server_name</c>: the store is the
/// server.
///
/// <para><b>Summary first (#3903).</b> It used to return every object's latest row AND its daily series on
/// every call. The object count is fixed by the schema (about 250: 72 hypertables, 25 aggregates, 146 jobs),
/// not by the fleet, so that was 1.9 MB on every production store, 91% of it the per-object series, and more
/// than any MCP client's context holds. The default is now the store-level blocks plus four ranked lists bounded
/// by <c>limit</c>, each row carrying its change over the window in place of its series; <c>object_kind</c>
/// lists one kind and an exact <c>object_name</c> returns one object's series.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpStoreMetricsTools
{
    /// <summary>The window ceiling — the sweep's own retention (<see cref="StoreSelfMetrics.RetentionDays"/>),
    /// past which there is nothing to read.</summary>
    public const int MaxDaysBack = StoreSelfMetrics.RetentionDays;

    /// <summary>
    /// The default size of every object list (#3903): the issue's "top N ≈ 10". Small on purpose, because the
    /// lists are the summary's pointers into the store and not its inventory: bytes_by_kind already accounts
    /// for every byte, and a caller who wants a kind whole asks for it by <c>object_kind</c>.
    /// </summary>
    public const int DefaultLimit = 10;

    /// <summary>The order the byte-bearing lists publish (#3903), largest first.</summary>
    internal const string SizeOrder = "total_bytes_desc";

    /// <summary>The order <c>fastest_growing</c> publishes (#3903).</summary>
    internal const string GrowthOrder = "growth_bytes_desc";

    /// <summary>The order the job lists publish (#3903): see <see cref="DarlingStoreMetricsReader.OrderForList"/>.</summary>
    internal const string JobOrder = "failures_in_window_desc_then_duration_vs_cadence_percent_desc";

    /// <summary>
    /// How many of the inventory's dropped objects the response names (#4619), newest last row first;
    /// <c>dropped_object_rows</c> carries the exact count. Each retirement leaves a row that stays newest
    /// for <see cref="StoreSelfMetrics.RetentionDays"/> days, so the list only grows with product upgrades
    /// (14 to 20 on the stores the issue measured) — bounded anyway, like every list here.
    /// </summary>
    internal const int DroppedObjectsListLimit = 25;

    /* The size answers read the service clock for their own latest snapshot and refuse as_of (only the table activity answer takes it), so they name
       the clock through this one seam and not as an anchored window's "now". */
    private static DateTime ClockNowUtc() => TimeProvider.System.GetUtcNow().UtcDateTime;

    [FrontDoorClass(FrontDoorToolClass.FanOut)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_store_metrics"), Description(
        "Gets the monitoring STORE's size/growth/health, not a monitored server's; no server_name. Default is a "
        + "SUMMARY: store blocks + 4 ranked lists bounded by limit; object_kind/object_name narrow it. Daily "
        + "points are each day's LAST snapshot, never a max/mean; a longest-run-that-day question can't be "
        + "answered. job_history is ownership-filtered: empty may mean no visibility, not no jobs; check "
        + "execution_logging/owner_evidence. retention.held policies are PAUSED by the rollup gate; arming by "
        + "hand drops history a short consumer lacks. inventory.reconciled=false flags bytes no row explains. <<GUIDE>> "
        + "Gets the monitoring store's OWN size and growth metrics, not a monitored SQL Server's. The service records an hourly self-metrics snapshot per store object: each hypertable, and each continuous aggregate (object_kind continuous_aggregate, sized through its materialization, because timescaledb_information.hypertables never lists a materialization), with total and pre/post-compression bytes and chunk count (size_estimated: true when the hourly sweep sized the row from the compression catalog, which leaves out the small relations of compressed chunks and so reads a little low; false for the exact size the sweep writes once a day; the two catch-all rows (object_kind other and system) follow the same split, their hourly figure coming from page counts that lag the files and read a little low, with no flag on the exact daily row; null on the remaining kinds and on rows written before the column existed; a growth never subtracts an estimate from an exact size: it runs from the newest row of the window's first day in the same form as the newest row overall, and growth_mixed_forms is true when that day had no row of that form); the query-text and query-plan payload dimensions (object_kind dimension) with estimated row counts (the planner reltuples estimate, null before the first vacuum or analyze); the named plain tables (object_kind table: collect.query_store_text, collect.query_store_plan_map, config.config_alert_log, collect.oversized_plan_backlog and the four collect.query_store_interval_* tables); two catch-alls with byte total and relation count, object_kind other (user-schema relations no named row accounts for) and object_kind system (catalogs and TimescaleDB bookkeeping); the whole store with the enabled-server count (store.size_estimated: true when the hourly sweep sized it from catalog page counts, which lag the files and read a little low, false for the exact pg_database_size the sweep takes once a day; each daily_growth point carries size_estimated, true when either end of its pair is an estimate); and each TimescaleDB background job (object_kind background_job) with its last run duration, schedule interval, duration_vs_cadence_percent and run/failure totals. SUMMARY FIRST: by default it returns the store-level blocks (inventory, retention, job_history, checkpointer; below), the whole-store daily growth with the per-server ingest rate (daily growth / enabled servers, the number onboarding N servers multiplies; each daily_growth point carries metric_time = that day's last snapshot, span_days = 1 (a pair is left out unless its days are consecutive and its two snapshots are between 12 and 36 hours apart, except that today's partial point skips the 12-hour floor but not the 36-hour ceiling, so a hole in the list is missing snapshots, not zero growth) and partial = true for today, whose day is not over), and four ranked lists, each bounded by limit with its match count and truncated: objects (the largest byte-bearing objects), fastest_growing (by growth_bytes over the window), background_jobs (jobs whose failures grew in the window first, then by duration_vs_cadence_percent) and query_store_compose.hours (the Query Store compose rollup hours whose build failed, newest first). The first three leave out the objects inventory.dropped_objects names as retired, as of inventory.sized_at (one retired after that sweep stays until the next), and an object_kind or object_name read still finds a retired object. Every date and time in the response is UTC: day and delta_since are UTC dates, and each timestamp (metric_time, as_of, sweep_at and the others) is a UTC time, so a day is a UTC day, not the caller's or the server's local one. Each row carries its change over the window from delta_since instead of a per-object series. object_kind lists every object of one kind; object_name drills in: an exact name returns that object's daily series over days_back, a partial name lists the objects whose names contain it. The inventory block RECONCILES the newest sweep against its own pg_database_size, taking the newest exactly-sized sweep (inventory.sized_at) and never the hourly estimate rows, whose shortfall would land in the residual: enumerated_percent is the share under named objects, attributed_percent the share any row accounts for, residual_bytes what no row explains, and reconciled is false, a finding, when that residual exceeds the larger of 1% and 64 MiB. bytes_by_kind answers 'what is driving growth' in one glance, and largest_unenumerated names, live, the biggest relations inside other; asking for one of those names answers view unenumerated_relation with its size read from the catalog at size_read_at and no series, because the sweep keeps no row for it. Each continuous_aggregate row carries, live from the catalog, compression_enabled and its refresh, compression and retention policy job ids. The retention block lists, live, every retention policy the rollup-coverage gate holds PAUSED, with the tier's actual span and how many times its drop_after horizon it is holding: a held policy looks healthy in the stored job telemetry and is a common cause of unexplained growth. Each daily point is that day's LAST snapshot, never its maximum or its mean, so a MAXIMUM question (a job's longest run that day) cannot be answered from it: the day's peak is DROPPED rather than smoothed, and the hourly sample misses a run longer than its offset altogether. The per-run route is timescaledb_information.job_history, which records a SUCCESSFUL run only while timescaledb.enable_job_execution_logging is on, and that setting defaults OFF (a FAILED run's row is written regardless of it), so on a store that never turned it on a maximum over it covers zero rows of successful runs. The job_history block in every response reports that setting's EFFECTIVE value and source: read it before treating an empty job_history as an answer. Whether YOU see rows is a second question, because job_history is ownership-filtered: its rows are visible only to members of the job's owner role or of the database owner, while the jobs and job_stats views show every role every job. So the block reports which role it read as (reader_role), that role's standing under the view's own predicate (visibility: All, Partial or None), the rows it observed over a fixed 24-hour window (rows_observed, newest_row_at) beside the jobs job_stats says started a run in it (jobs_run_in_window), and contradiction, true only when recording is on, a reader admitted to every job's history saw no rows, and jobs ran. In managed mode this tool reads as the least-privilege mcp role, which the view filters out. The role that can see is the service's owner, and the service's hourly self-metrics sweep runs as it and persists the owner's own count over the same 24-hour window, reported as owner_evidence (Observed, Stale, Filtered or Absent), owner_role, owner_observed_at, owner_rows_observed, owner_newest_row_at and owner_jobs_run_in_window: a measurement taken by the service's sweep rather than by this connection. TOAST UTILISATION: each dimension row also carries toast_bytes, toast_live_bytes, toast_utilisation_pct and toast_utilisation_note, because plan XML and statement text do not live in the dimension's heap, they live in its TOAST file, and pg_total_relation_size says how big that file is and nothing about how FULL it is. Row churn leaves free space in that file that ordinary VACUUM returns to the table and never to the operating system. toast_utilisation_pct is toast_live_bytes / toast_bytes (one decimal), null when either is null or the file is empty; toast_live_bytes needs the pg_freespacemap extension, which the bundled store image ships and does not install, and without it the note says 'not measured' and NOTHING is computed from total_bytes or a tuple share. Under 50 % on a file over 10 GiB the note carries the reclaim path: --recompress-plan-dim --vacuum-full, at the MAINTAINER's word in a maintenance window, because VACUUM FULL takes an ACCESS EXCLUSIVE lock on the dimension and needs free disk for a full copy of the live data; the informational Store TOAST Slack self-alert fires daily on the same condition. This tool never reclaims anything by itself. Hypertable, aggregate, table and catch-all objects carry the four TOAST fields as null. CHECKPOINTER: the checkpointer block is the store's OWN checkpointer over the last self-metrics interval: write_ms and sync_ms (milliseconds in its write and sync/fsync phases), requested (checkpoints started by WAL volume reaching max_wal_size, a base backup, or a CHECKPOINT statement rather than by checkpoint_timeout; the counter does not say which), interval_seconds (MEASURED between the two sweeps that bound it, not the assumed cadence), and the cumulative counters beside them. status says whether there IS an interval: Observed, NoPrevious (one row so far), Reset (a counter went backwards, a stats reset or restart between sweeps, so no delta is stated rather than a negative one), Restarted (the store's postmaster restarted between the two sweeps, postmaster_restarted true: PostgreSQL counts the shutdown checkpoint as requested and keeps the count across the restart, and that checkpoint's own write and sync phases land in the same counters, so no delta is stated and the self-alert judges neither arm; the next sweep's interval is judged normally), or Absent; postmaster_start_time is when the store's postmaster that produced the newest row started (null on an older row). longest_sync_ms and longest_sync_at are the interval's longest single sync, found by a once-a-minute sample of the counter and stored on the newer row, and the UTC time of the sample that saw it; both are null on an older row, in an hour with no sample, and whenever status is not Observed. timed (the checkpoints started by checkpoint_timeout inside the interval; cumulative_timed is the counter behind it) and checkpoint_count (timed plus requested, the checkpoints the interval held) are null unless status is Observed and both rows carry the checkpoint counts, average_sync_ms_per_checkpoint is sync_ms divided by checkpoint_count (null when checkpoint_count is null or zero), and sync_bar_ms is the read deadline in milliseconds that the average and longest_sync_ms are set beside: a sync past it can outlast a read, and neither figure is judged against it. sync_bar_ms is also the shortest sync that can carry harm, because a sync shorter than the read deadline cannot cut a read off by itself. harm_inside_sync is how many store operations suffered while a checkpoint sync of at least sync_bar_ms in the interval ran (alert-pass reads that failed or were retried, served reads cut off at their deadline, collector store writes that stalled), counted from the running service's memory: null when the service holds no judgment for the interval, as after a restart. The informational Store Checkpointer Pressure self-alert fires when harm_inside_sync or requested exceeds 0, and pressure is that condition. How long a sync took is attribution: it says why an operation suffered and fires nothing alone. The checkpointer row is never an object row: it carries no bytes. The wal block is the store's OWN write-ahead log as an hourly series, one point per sweep over wal_hours_back hours (default 24, max 168): wal_bytes, wal_records, full_page_images, wal_buffers_full, and write_count, sync_count, write_ms and sync_ms where the server has them (PostgreSQL 18 moved them out of pg_stat_wal, so they are null there, and the two times stay zero unless track_wal_io_timing is on), each the difference between that sweep and the one before it (interval_seconds is measured between the two), plus pg_wal_bytes and pg_wal_files, the size and file count of pg_wal at that sweep (a level, not a difference). A point is observed, reset (pg_stat_wal's stats_reset moved or a counter fell, so no difference is stated, never a negative) or no_previous (the first row the store holds). pg_wal_status is precondition, with the grant in pg_wal_message, when the store's role cannot read pg_ls_waldir(): the pg_wal figures are then null, never zero. status is empty before the first WAL row exists (or on PostgreSQL below 14) and unavailable on a store below schema V305. The wal row is never an object row. build_changes lists the points in the window where the service build changed (service_host, at, from_build, to_build, oldest first; get_service_starts has each start in full), so a step in a series can be read against an upgrade. It is null, with build_changes_note saying why, when the store has no start history yet. table_activity=true returns a different answer: what each store table DID per hour, as differences between hourly captures, with chunks, compressed chunks and partitions rolled up to the hypertable or table (a continuous aggregate is named by its view). It ranks the tables over the hours_back hours (default 24, max 168) ending at as_of (default now; set as_of to the end of a past hour and hours_back to 1 for that hour) by rank_by (rows_written: inserted plus updated plus deleted, the default; blocks_read; blocks_hit) and returns the top limit, each with tuples inserted, updated, HOT-updated and deleted, heap and index blocks read and hit, sequential and index scans, vacuums, analyzes, the most relations scanned in an hour, and hours_active. An exact object_name (the table name, or schema.name) returns that table's hourly series, newest hour first. A table has a row only in an hour it was active, so a missing hour is zero activity, and last_capture_at says captures are running. The first capture on a store writes none (it has nothing to compare with). A counter that fell between captures is a statistics reset and is counted from the reset. RESPONSE BUDGET: the summary is held to the 32,768-byte response budget. When it is over, whole rows are left off its row sections from the end of this order: query_store_compose, background_jobs, fastest_growing, objects, build_changes, daily_growth, wal. A series keeps its newest points and a ranked list keeps its leading rows, and the store blocks are never cut. budget_truncated = true says rows were left off for the budget, and budget_note names each section cut, how many rows it lost and the narrower call for it. view returns one of those sections alone with the header fields: view daily_growth is the store block, view objects the largest objects with their counts, and the others are the blocks of the same name. One section over the budget is cut the same way, and budget_note names the smaller window, limit or filter. view is refused with object_kind, object_name and table_activity. An object_kind or object_name answer is held to the same budget and always carries budget_truncated. Whole rows leave from the end of its sections in the order wal, daily_growth, build_changes, then the exact name's series loses its oldest points or a list loses its last rows, and budget_note says how many were read and how many fit, with the oldest day kept for a series. A name taken from inventory.largest_unenumerated is held to it too: its relations keep their leading rows and carry budget_truncated and budget_note. A smaller days_back or limit returns it whole.")]
    public static Task<string> GetStoreMetrics(
        NpgsqlDataSource postgres,
        [Description("Days of history the window deltas and series cover. Default 30; max 400 (the series' own retention).")] int days_back = 30,
        [Description("List every object of this kind instead of the summary: hypertable, continuous_aggregate, dimension, table, other, system or background_job. Refused with table_activity.")] string? object_kind = null,
        [Description("An exact object name returns that object's daily series; otherwise the objects whose names contain it are listed. A name from inventory.largest_unenumerated answers with its size now and no series.")] string? object_name = null,
        [Description("Rows per list. Default 10, max 1000.")] int limit = DefaultLimit,
        [Description("Hours of the wal block's hourly series: one point per sweep, newest last. Default 24; max 168.")] int wal_hours_back = DarlingStoreWalReader.DefaultHoursBack,
        [Description("true returns the per-table activity of the store (hourly differences of each store table's counters) instead of sizes. Uses hours_back, as_of, rank_by, object_name and limit. Default false.")] bool table_activity = false,
        [Description("With table_activity: hours of activity to cover, ending at as_of (default now). Default 24; max 168.")] int hours_back = DarlingStoreTableActivityRead.DefaultHours,
        [Description("With table_activity: rank the tables by rows_written (default), blocks_read or blocks_hit.")] string? rank_by = null,
        [Description("With table_activity: the END of the hours_back window, ISO-8601 UTC (2026-08-18T14:30:00Z), default now. For a past hour set it to that hour's end and hours_back to 1. Refused without table_activity.")] string? as_of = null,
        [Description("One summary section alone: query_store_compose, background_jobs, fastest_growing, objects, build_changes, daily_growth or wal. Default summary. Refused with object_kind, object_name, table_activity.")] string? view = null,
        CancellationToken cancellationToken = default) =>
        GetStoreMetrics(
            postgres, days_back, object_kind, object_name, limit, wal_hours_back, table_activity, hours_back, rank_by, as_of, view,
            McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>
    /// The read with its response budget (#10086). The MCP tool passes <see cref="McpResponseBudget.DefaultBytes"/>, which holds the
    /// summary and a one-section <paramref name="summary_section"/> to it through <see cref="FitToBudget"/>. The web route passes null and no view:
    /// its pages draw every row they asked for, so that reply carries every section whole and no budget fields.
    /// </summary>
    internal static async Task<string> GetStoreMetrics(
        NpgsqlDataSource postgres, int days_back, string? object_kind, string? object_name, int limit, int wal_hours_back, bool table_activity,
        int hours_back, string? rank_by, string? as_of, string? summary_section, int? responseByteBudget, CancellationToken cancellationToken)
    {
        if (!table_activity && !string.IsNullOrWhiteSpace(as_of))
        {
            return McpHelpers.Refusal("as_of", "as_of anchors the table_activity answer only. The size answers have no window end to move: leave as_of out, or set table_activity to true.");
        }

        if (table_activity)
        {
            /* The activity rows are the store's tables, not its self-metrics objects: object_kind has no column to filter them by, so it is refused and not accepted and ignored. */
            if (!string.IsNullOrWhiteSpace(object_kind))
            {
                return McpHelpers.Refusal("object_kind", "object_kind lists the size answers' object kinds and does not filter table_activity, which ranks the store's tables: leave object_kind out, or set table_activity to false.");
            }

            /* view names a section of the size summary, which the activity answer does not have. */
            if (!string.IsNullOrWhiteSpace(summary_section))
            {
                return McpHelpers.Refusal("view", "view returns one section of the size summary and does not apply to table_activity: leave view out, or set table_activity to false.");
            }

            var activityLimitError = McpHelpers.ValidateTop(limit);
            if (activityLimitError != null)
            {
                return activityLimitError;
            }

            return await DarlingStoreTableActivityRead.GetAsync(postgres, hours_back, as_of, rank_by, object_name, limit, McpResponseBudget.DefaultBytes, cancellationToken);
        }

        /* #3653: the shared day-grained refusal, in ValidateHoursBack's sentence; the ceiling stays this
           tool's (the daily series' own retention). */
        var daysError = DarlingReadWindow.ValidateDaysBack(days_back, MaxDaysBack);
        if (daysError != null)
        {
            return daysError;
        }

        var walHoursError = DarlingReadWindow.ValidateHoursBack(wal_hours_back, DarlingStoreWalReader.MaxHoursBack);
        if (walHoursError != null)
        {
            return walHoursError;
        }

        var limitError = McpHelpers.ValidateTop(limit);
        if (limitError != null)
        {
            return limitError;
        }

        /* #3903: refused rather than filtered to nothing — an unknown kind can never match, and an empty
           answer under it would read as "this store has none". The store, job_history and checkpointer
           kinds are refused with the rest: each is a block on every response, never a list row. */
        var kindError = McpHelpers.ValidateChoice(object_kind, DarlingStoreMetricsReader.ListedKinds, "object_kind");
        if (kindError != null)
        {
            return kindError;
        }

        var kind = string.IsNullOrWhiteSpace(object_kind)
            ? null
            : DarlingStoreMetricsReader.ListedKinds.First(k => string.Equals(k, object_kind.Trim(), StringComparison.OrdinalIgnoreCase));
        var name = string.IsNullOrWhiteSpace(object_name) ? null : object_name.Trim();

        /* #10086: one section of the summary alone. Refused like an unknown kind is, and refused beside a filter, which asks for a different answer. */
        var viewError = McpHelpers.ValidateChoice(summary_section, ViewChoices, "view");
        if (viewError != null)
        {
            return viewError;
        }

        var section = string.IsNullOrWhiteSpace(summary_section)
            ? null
            : SummarySections.FirstOrDefault(s => string.Equals(s.Name, summary_section.Trim(), StringComparison.OrdinalIgnoreCase));
        if (section is not null && (kind is not null || name is not null))
        {
            return McpHelpers.Refusal("view", "view returns one section of the summary, and object_kind and object_name ask for a different answer: leave view out, or leave object_kind and object_name out.");
        }

        try
        {
            var latest = await DarlingStoreMetricsReader.GetLatestAsync(postgres, cancellationToken);
            if (latest.Count == 0)
            {
                /* #7674: the trigram index state does not depend on the self-metrics (it is read from the catalog and this process's tracker), so the
                   no-snapshot reply carries it too: a store that has just been set up, which is when an operator turns the option on, is the one that
                   would otherwise have no way to see the build. */
                return JsonSerializer.Serialize(new
                {
                    status = "empty",
                    message = "No store self-metrics recorded yet. The service records a snapshot hourly (the first lands " +
                        "within an hour of starting on a store at schema V53 or later).",
                    query_text_index = BuildQueryTextIndexBlock(await ReadTrigramHealthAsync(postgres, cancellationToken)),
                    query_store_text_index = BuildQueryStoreTextIndexBlock(await ReadQueryStoreTextTrigramHealthAsync(postgres, cancellationToken)),
                }, McpHelpers.JsonOptions);
            }

            /* #3903: resolved BEFORE the remaining reads, so a filter that matches nothing answers without
               them. A miss is `empty` with the filters named, never an empty list beside a full set of
               store blocks, which would read as a store with no such objects rather than as a name that
               matched nothing. */
            var selection = DarlingStoreMetricsReader.SelectObjects(latest, kind, name);
            if (selection.View != DarlingStoreMetricsReader.StoreMetricsView.Summary && selection.Matched.Count == 0)
            {
                /* #8817: the inventory names the largest un-enumerated relations, and the series has no row for any of them, so a name taken
                   from that list matches nothing above. Ask the live census for it before saying it does not exist. An object_kind other
                   than 'other' asked for a different kind, which a relation outside every row is not. */
                var unenumeratedLookup = UnenumeratedLookupState.NotAsked;
                if (name is not null && (kind is null || kind == StoreSelfMetrics.OtherObjectKind))
                {
                    var lookupLogging = await DarlingStoreMetricsReader.GetJobExecutionLoggingAsync(postgres, cancellationToken);
                    var found = await DarlingStoreMetricsReader.GetUnenumeratedByNameAsync(postgres, lookupLogging, name, limit, cancellationToken);
                    var sizeReadAt = ClockNowUtc();
                    if (found is { Relations.Count: > 0 })
                    {
                        var relationAnswer = UnenumeratedRelationAnswer(latest.Max(r => r.MetricTime), sizeReadAt, days_back, kind, name, found, limit);

                        /* #10086: up to 1,000 relations match a short name, so under a budget the answer is cut like every other one: it keeps the
                           leading (largest) relations, and budget_truncated and budget_note are on it either way. The web passes no budget and gets every row. */
                        return responseByteBudget is null
                            ? relationAnswer
                            : FitToBudget(System.Text.Json.Nodes.JsonNode.Parse(relationAnswer)!.AsObject(), UnenumeratedAnswerSections, wholeSummary: false, responseByteBudget);
                    }

                    unenumeratedLookup = found is null ? UnenumeratedLookupState.Failed : UnenumeratedLookupState.NoMatch;
                }

                return McpHelpers.Status("empty", NoMatchMessage(kind, name, unenumeratedLookup));
            }

            var nowUtc = ClockNowUtc();
            var windowStart = nowUtc.AddDays(-days_back);

            /* #10086: the answer shows one series, the store's own, and each listed object's change between its first and last day of
               the window. So the reads are the store kind's daily points and every object's two edge days, each a walk of the
               (kind, name, time) index, and not the whole window's rows sorted to one a day per object, whose cost grows with
               days_back. An exact object_name reads that one object's series the same way, further down. */
            var storeDaily = (await DarlingStoreMetricsReader.GetDailyForKindAsync(
                    postgres, windowStart, StoreSelfMetrics.StoreObjectKind, cancellationToken))
                .OrderBy(p => p.Day)
                .ToList();
            var edgeDays = await DarlingStoreMetricsReader.GetDailyEdgesAsync(postgres, windowStart, cancellationToken);

            /* #9415: where the service's build changed inside the window, from the start history, so a step in a series can be read against an upgrade. */
            var buildChanges = await DarlingMcpServiceStartTools.ReadBuildChangesAsync(postgres, windowStart, logger: null, cancellationToken);

            /* #4734: the same instant that starts the window decides which day is still in progress. */
            var growth = DarlingStoreMetricsReader.ComputeDailyGrowth(storeDaily, nowUtc);

            var storeLatest = latest.FirstOrDefault(r => r.ObjectKind == StoreSelfMetrics.StoreObjectKind);

            /* #2813: retention holds are read LIVE from the catalog, not from the series, because the
               series does not carry them. StoreSelfMetrics records total_runs and total_failures but not
               j.scheduled, so a policy the coverage gate has PAUSED reports zero failures and a plausible
               last run — indistinguishable from a healthy job in every stored column. On the production
               store that shape hid five held policies for 16 days while the tier grew to 4.5x its horizon.
               One catalog round trip answers it for the current moment; persisting it into the series is a
               migration rung's worth of work and the better long-term answer, tracked separately.

               This checks out its OWN connection (review catch — an earlier comment here claimed it reused
               one, which was not true of any code path in this method: the two readers above go through
               postgres.CreateCommand and leave nothing open). That is a third pooled checkout per call, and the Query Store compose read below is a fourth,
               which is cheap but is not free, and saying so is the point — a comment that overstates what
               the code does is worse than none. */
            List<RetentionHoldReading> holds;
            await using (var connection = await postgres.OpenConnectionAsync(cancellationToken))
            {
                holds = (await TimescaleSupport.ReadRetentionHoldReadingsAsync(connection, logger: null, cancellationToken))
                    .ToList();
            }

            /* #5867: the Query Store compose hours whose build failed, and which of them wait a day between attempts. Its own
               checkout and failure-isolated to null ("Unreadable"), never to an empty list, which would read as "no hour failing". */
            IReadOnlyList<QueryStoreComposeStamp.HourFailure>? composeFailures;
            try
            {
                await using var composeConnection = await postgres.OpenConnectionAsync(cancellationToken);
                composeFailures = await QueryStoreComposeStamp.ReadFailuresAsync(composeConnection, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                composeFailures = null;
            }

            var (composePage, composeTruncated) = McpHelpers.BoundPage(composeFailures ?? Array.Empty<QueryStoreComposeStamp.HourFailure>(), limit);

            /* #7674: the opt-in trigram index on the plan-cache text. Its own checkout, failure-isolated to null ("Unreadable"), so a catalog
               read that fails never reads as "the index is off". */
            var trigramHealth = await ReadTrigramHealthAsync(postgres, cancellationToken);

            /* #8570: the opt-in trigram index on the Query Store text, read the same way. */
            var queryStoreTextTrigramHealth = await ReadQueryStoreTextTrigramHealthAsync(postgres, cancellationToken);

            var heldPolicies = holds
                .Where(h => !h.Armed)
                .OrderByDescending(h => h.OverHorizonRatio ?? 0)
                .ToList();

            /* #3175: the state of the instrument this tool's own description redirects a MAXIMUM question
               to. Read here rather than left to the caller because an empty job_history and a quiet fleet
               are the same result set, so a reader who follows the redirect cannot tell whether the answer
               they get back is a census or an artefact. Failure-isolated inside the reader, so this cannot
               fail the response it qualifies.

               #3574: and then the EVIDENCE behind that state — what this connection actually sees in the
               view, and whether the view's ownership predicate would show it anything. The GUC answers "is
               it on"; the reader's question is "will I see rows", and job_history filters by role membership
               where the jobs view a reader checks first does not. On a managed store this very connection is
               the least-privilege mcp role, which that predicate filters OUT, so the second read has to
               evaluate the predicate for itself rather than count and assume. A second statement rather than
               a column on the first: the two fail independently, and a count that timed out must not make
               the GUC read unknown. */
            var jobLogging = await DarlingStoreMetricsReader.GetJobExecutionLoggingAsync(postgres, cancellationToken);
            var jobEvidence = await DarlingStoreMetricsReader.GetJobHistoryEvidenceAsync(postgres, jobLogging, cancellationToken);

            /* #3574, the managed-mode half: the OWNER's reading, decoded from the row the hourly sweep
               persisted. Pure over rows already in hand — no fourth read — and dated, so the note can say
               how old the owner's count is rather than presenting an hour-old measurement as this instant's. */
            var ownerEvidence = DarlingStoreMetricsReader.OwnerJobHistoryEvidence.FromLatest(latest, ClockNowUtc());

            /* #3582: the coverage statement. Pure over the same rows; null only when no store row exists to
               reconcile against, in which case the block says coverage is unknown instead of computing a
               percentage of nothing. #4619: a row from another sweep is only a sweep gap when its object
               still EXISTS, which the series cannot say (it is append-only, so a retired object's last row
               stays newest for the life of the store) — hence the one live catalog read, taken only when
               such rows exist, and failure-isolated to null (every such row then gets no verdict). */
            /* #5857: attributed from the newest EXACTLY sized sweep, never from the hourly estimate rows, whose shortfall
               would land in the residual. When the store has no exact sweep the block is empty, with a status word. */
            var exactSweep = await DarlingStoreMetricsReader.GetExactSweepAsync(postgres, cancellationToken);
            var inventoryRows = DarlingStoreMetricsReader.InventoryRows(latest, exactSweep);
            var outsideTheSweep = DarlingStoreMetricsReader.RowsOutsideTheSweep(inventoryRows);
            var existence = await DarlingStoreMetricsReader.GetObjectExistenceAsync(postgres, jobLogging, outsideTheSweep, cancellationToken);
            var inventory = DarlingStoreMetricsReader.ComputeInventory(inventoryRows, existence);

            /* #3783: the store's own checkpointer, differenced from the two newest checkpointer rows. A third
               read (the latest read takes one row per object and a difference needs two), not failure-isolated
               inside the reader: this is a primary block, and a throw here is a tool error the outer catch
               envelopes rather than a plausible 'Absent' dressed as a reading. */
            /* #9549: the hour's harm verdict is the running service's own, kept by the tick that judged it; WithHarm
               applies it only when it describes this interval, so the block and the self-alert judge one number. */
            var checkpointer = (await DarlingStoreMetricsReader.GetCheckpointerAsync(postgres, cancellationToken))
                .WithHarm(StoreHarmLog.Shared.LatestVerdict);

            /* #9419: the store's own WAL as an hourly series, differenced from the stored cumulative counters. A store below V305 answers unavailable
               inside the reader, so this read never turns a missing column into a tool error. */
            var wal = await DarlingStoreWalReader.GetAsync(postgres, wal_hours_back, ClockNowUtc(), cancellationToken);

            /* #3582: two more LIVE catalog reads, both failure-isolated to null (never to an empty list,
               which would read as "no aggregates" / "nothing un-enumerated" and drop a section without a
               word). The aggregate flags are STATE the series deliberately does not carry — the same
               reasoning as the #2813 retention holds one screen up — and the top-N is what makes the
               other row's byte count actionable: a growth investigation reads the table's name here
               instead of running the pg_class census by hand. Both skip the TimescaleDB catalogs where the
               GUC probe established they do not exist for this database. */
            var aggregateStates = await DarlingStoreMetricsReader.GetContinuousAggregateStatesAsync(postgres, jobLogging, cancellationToken);
            var largestUnenumerated = await DarlingStoreMetricsReader.GetLargestUnenumeratedAsync(postgres, jobLogging, cancellationToken);
            var aggregateStateByView = (aggregateStates ?? Array.Empty<DarlingStoreMetricsReader.ContinuousAggregateState>())
                .GroupBy(s => s.ViewName, StringComparer.Ordinal)
                .ToDictionary(g => g.Key, g => g.First(), StringComparer.Ordinal);

            /* #3903: the lists. Every row carries its change over the window (first daily point to last) in
               place of the per-object daily series the response used to carry for every object: that series
               was 91% of a 1.9 MB production payload, about 500k tokens on every call. The summary ranks three
               ways, a filter lists its matches one way, and an exact name adds that object's own points. Every
               list is bounded by limit and says so. */
            var deltas = DarlingStoreMetricsReader.ComputeWindowDeltas(edgeDays);
            var view = selection.View;
            var summary = view == DarlingStoreMetricsReader.StoreMetricsView.Summary;

            /* #9588: the summary ranks live objects. The inventory above already names the retired ones (dropped_objects), whose last row is
               frozen history: a job's run telemetry stops and its crash counters read null, and a retired object's bytes are its size at
               the drop. All three lists leave out what dropped_objects names, as of the exact sweep the inventory reconciles: an object retired
               after that sweep stays in the lists until the next one, as it stays out of dropped_objects. A filter or an exact name reads
               selection.Matched whole and still finds a retired object. */
            var summaryRows = summary
                ? DarlingStoreMetricsReader.WithoutDropped(selection.Matched, inventory).ToList()
                : selection.Matched;
            var ranked = DarlingStoreMetricsReader.OrderForList(
                summary ? summaryRows.Where(r => DarlingStoreMetricsReader.IsByteBearing(r.ObjectKind)) : selection.Matched,
                deltas);
            var (page, truncated) = McpHelpers.BoundPage(ranked, limit);

            /* #8787 part D2: TimescaleDB counts crashes apart from failures, and a crashed job backs off by its retry period times the
               crashes, so the job rows carry the live crash counters. Read once, only when job rows are in the answer; a version or role
               without the counters says "not available" and the tool carries on. Not kept in the store metrics table. */
            var jobRowsServed = (kind is null || kind == StoreSelfMetrics.BackgroundJobObjectKind) && view != DarlingStoreMetricsReader.StoreMetricsView.Object
                || (view == DarlingStoreMetricsReader.StoreMetricsView.Object && selection.Matched[0].ObjectKind == StoreSelfMetrics.BackgroundJobObjectKind);
            var crashRead = jobRowsServed ? await DarlingStoreJobCrashReader.ReadAsync(postgres, cancellationToken) : null;
            var crashesByJob = crashRead?.Jobs.ToDictionary(j => j.JobId) ?? new Dictionary<int, DarlingStoreJobCrashReader.StoreJobCrash>();

            object? fastestGrowing = null;
            object? backgroundJobs = null;
            if (summary)
            {
                var growing = DarlingStoreMetricsReader.OrderByGrowth(summaryRows, deltas);
                var (growingPage, growingTruncated) = McpHelpers.BoundPage(growing, limit);
                fastestGrowing = new
                {
                    order = GrowthOrder,
                    objects_matched = growing.Count,
                    objects_returned = growingPage.Count,
                    truncated = growingTruncated,
                    objects = growingPage.Select(r => GrowthRow(r, deltas)),
                };

                var jobs = DarlingStoreMetricsReader.OrderForList(
                    summaryRows.Where(r => r.ObjectKind == StoreSelfMetrics.BackgroundJobObjectKind), deltas);
                var (jobPage, jobsTruncated) = McpHelpers.BoundPage(jobs, limit);
                backgroundJobs = new
                {
                    order = JobOrder,
                    jobs_matched = jobs.Count,
                    jobs_returned = jobPage.Count,
                    truncated = jobsTruncated,
                    jobs = jobPage.Select(r => ObjectRow(r, deltas, aggregateStateByView, crashesByJob, crashRead)),
                };
            }

            /* #10086: an exact name reads that one object's days alone, and the other answers read no per-object series. */
            var daily = view == DarlingStoreMetricsReader.StoreMetricsView.Object
                ? await DarlingStoreMetricsReader.GetDailyForObjectAsync(
                    postgres, windowStart, selection.Matched[0].ObjectKind, selection.Matched[0].ObjectName, cancellationToken)
                : new List<DarlingStoreMetricsReader.StoreMetricDailyPoint>();
            var series = view == DarlingStoreMetricsReader.StoreMetricsView.Object
                ? DarlingStoreMetricsReader.SeriesFor(daily, selection.Matched[0]).Select(SeriesPoint).ToList()
                : null;

            var reply = new
            {
                as_of = latest.Max(r => r.MetricTime).ToString("o"),
                days_back,
                view = ViewName(view),
                object_kind = kind,
                object_name = name,
                build_changes = buildChanges.List,
                build_changes_note = buildChanges.Note,
                store = storeLatest is null ? null : new
                {
                    name = storeLatest.ObjectName,
                    total_bytes = storeLatest.TotalBytes,
                    /* #6245: true when the hourly sweep sized the store from catalog page counts (lags the files, reads a
                       little low), false for the exact pg_database_size the sweep takes once a day. */
                    size_estimated = storeLatest.SizeEstimated,
                    enabled_server_count = storeLatest.EnabledServerCount,
                    daily_growth = growth.Select(DailyGrowthEntry),
                },
                /* #3582. Present on EVERY response: the coverage statement is the qualifier on everything
                   in objects[] below, and a response without it is the response that answered for 38% of
                   a store and let a growth investigation trust it. Null fields where the newest sweep did
                   not produce the row they come from, never a zero standing in for a missing reading. */
                inventory = inventory is null ? (object)new { status = "empty" } : new
                {
                    status = "observed",
                    sized_at = inventory.SweepAt.ToString("o"),
                    sweep_at = inventory.SweepAt.ToString("o"),
                    database_bytes = inventory.DatabaseBytes,
                    enumerated_bytes = inventory.EnumeratedBytes,
                    enumerated_percent = inventory.EnumeratedPercent,
                    attributed_bytes = inventory.AttributedBytes,
                    attributed_percent = inventory.AttributedPercent,
                    residual_bytes = inventory.ResidualBytes,
                    tolerance_bytes = inventory.ToleranceBytes,
                    reconciled = inventory.Reconciled,
                    /* #4619: the rows from another sweep, three ways — objects that still exist (a sweep
                       gap), objects that no longer do (history, never a failure: newest first, bounded,
                       the count exact) and rows the live check gave no verdict on. */
                    stale_object_rows = inventory.StaleRowCount,
                    dropped_object_rows = inventory.DroppedObjects.Count,
                    dropped_objects = inventory.DroppedObjects.Take(DroppedObjectsListLimit).Select(d => new
                    {
                        object_kind = d.ObjectKind,
                        object_name = d.ObjectName,
                        last_row_at = d.LastRowAt.ToString("o"),
                    }),
                    unchecked_object_rows = inventory.UncheckedRowCount,
                    object_existence = existence is null ? "Unreadable" : "Observed",
                    bytes_by_kind = inventory.BytesByKind
                        .OrderByDescending(kv => kv.Value)
                        .ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal),
                    unenumerated = inventory.UnenumeratedBytes is null ? null : new
                    {
                        total_bytes = inventory.UnenumeratedBytes,
                        relation_count = inventory.UnenumeratedRelationCount,
                    },
                    system = inventory.SystemBytes is null ? null : new
                    {
                        total_bytes = inventory.SystemBytes,
                        relation_count = inventory.SystemRelationCount,
                    },
                    /* Live, not from the sweep: what the other row is MADE of, largest first. Null when
                       the read did not complete; an empty list means the census found nothing. */
                    largest_unenumerated = largestUnenumerated?.Select(r => new
                    {
                        relation = r.Relation,
                        relkind = r.RelKind,
                        total_bytes = r.TotalBytes,
                    }),
                    aggregate_state = aggregateStates is null ? "Unreadable" : "Observed",
                    note = InventoryNote(inventory, latest, aggregateStates, largestUnenumerated, existenceRead: existence is not null),
                },
                /* #2813. Present on EVERY response, including when nothing is held — an absent block and
                   "nothing is held" must not look alike, which is the entire failure this reports on. */
                retention = new
                {
                    policy_count = holds.Count,
                    held_count = heldPolicies.Count,
                    note = holds.Count == 0
                        ? "No retention policies found (a plain-PostgreSQL store, or TimescaleDB is unavailable)."
                        : heldPolicies.Count == 0
                            ? "Every retention policy is armed."
                            : "HELD policies are PAUSED by the rollup-coverage gate so retention cannot drop history a "
                              + "rollup has never materialized. They arm themselves once the consumer catches up; the "
                              + "missing step is a backfill (--backfill-rollups). Arming one by hand drops history "
                              + "the short consumer has not materialized. over_horizon_ratio is how many times its configured depth the tier is "
                              + "actually holding: the cost of the hold.",
                    held = heldPolicies.Select(h => new
                    {
                        hypertable = h.HypertableName,
                        job_id = h.JobId,
                        drop_after = h.DropAfter,
                        chunk_count = h.ChunkCount,
                        actual_span_days = h.SpanSeconds is { } sec ? Math.Round(sec / 86400.0, 1) : (double?)null,
                        over_horizon_ratio = h.OverHorizonRatio is { } r ? Math.Round(r, 2) : (double?)null,
                    }),
                },
                /* #5867. Present on EVERY response, for the #2813 reason above: "no compose hour is failing" and an absent block
                   must not look alike. */
                query_store_compose = new
                {
                    state = composeFailures is null ? "Unreadable" : "Observed",
                    failing_hours = composeFailures?.Count,
                    hours_in_backoff = composeFailures?.Count(f => f.InBackoff),
                    hours_returned = composePage.Count,
                    truncated = composeTruncated,
                    note = composeFailures is null
                        ? "The failure record of the Query Store compose rollup could not be read."
                        : composeFailures.Count == 0
                            ? "No Query Store compose hour is failing to build."
                            : "These hours of the Query Store compose rollup failed to build. An hour is retried next tick (after a statement timeout, under a "
                              + QueryStoreComposeStamp.ExtendedBuildStatementTimeoutSeconds.ToString(CultureInfo.InvariantCulture)
                              + " s timeout) until it has failed "
                              + QueryStoreComposeStamp.ComposeFailuresBeforeBackoff.ToString(CultureInfo.InvariantCulture)
                              + " times in a row or timed out under the longer timeout; then in_backoff is true and it is tried once a "
                              + "day, at retry_at. A successful build removes the hour from this list. Times are UTC.",
                    hours = composePage.Select(f => new
                    {
                        hour = f.Hour.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture),
                        failures = f.Failures,
                        in_backoff = f.InBackoff,
                        last_sqlstate = f.LastSqlState,
                        last_reason = f.LastReason,
                        last_timeout_seconds = f.LastTimeoutSeconds,
                        first_failed_at = f.FirstFailedAt.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture),
                        last_failed_at = f.LastFailedAt.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture),
                        retry_at = f.NextAttemptAt.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture),
                    }),
                },
                /* #7674. Present on every reply that carries the store's blocks, and on the empty reply of a store with no self-metrics yet (above):
                   an absent block must not read as "no index". It is not on the `empty` reply of an object filter that matched nothing, which names
                   its filters and carries no block at all. status is one of Off, DropPending, Dropping, Pending, Building, Ready, Failed or
                   WaitingOnExtension; Unreadable when the catalog read failed. */
                query_text_index = BuildQueryTextIndexBlock(trigramHealth),
                /* #8570. The Query Store text's index, beside the plan-cache one, on the same replies and with the same status words. */
                query_store_text_index = BuildQueryStoreTextIndexBlock(queryStoreTextTrigramHealth),
                /* #3175. Present on EVERY response, for the #2813 reason one line up and one step further:
                   here the absence being guarded is the absence of ROWS in the instrument this description
                   sends a maximum question to, so an absent block would leave the redirect unqualified
                   exactly when it is wrong. Reported as four states, never a bool — "the probe did not
                   run", "this server has no such setting" and "it is switched off" call for three
                   different readings of an empty job_history. */
                job_history = new
                {
                    execution_logging = jobLogging.Status.ToString(),
                    recording = jobLogging.Recording,
                    setting = jobLogging.Setting,
                    source = jobLogging.Source,
                    source_file = jobLogging.SourceFile,
                    /* #3574. The evidence fields, all null unless evidence = Observed. reader_role first,
                       because every count that follows is a count through THAT role's eyes and the view
                       decides per role what it shows; visibility is the predicate's verdict on that role,
                       derived from the two membership facts beside it rather than asserted. rows_observed
                       travels with its window so the number never leaves without its denominator, and
                       jobs_run_in_window is the population half from the UNFILTERED job_stats view — the
                       proof that there was something to see. contradiction is the new finding class as one
                       bool, true only when all four of its conditions hold; the note spells them out. */
                    evidence = jobEvidence.Status.ToString(),
                    reader_role = jobEvidence.ReaderRole,
                    reader_is_database_owner_member = jobEvidence.ReaderIsDatabaseOwnerMember,
                    visibility = jobEvidence.Status == DarlingStoreMetricsReader.JobHistoryEvidenceStatus.Observed
                        ? jobEvidence.Visibility.ToString()
                        : null,
                    job_count = jobEvidence.JobCount,
                    history_visible_job_count = jobEvidence.HistoryVisibleJobCount,
                    observed_window_hours = DarlingStoreMetricsReader.JobHistoryEvidenceWindowHours,
                    rows_observed = jobEvidence.RowsObserved,
                    newest_row_at = jobEvidence.NewestRowAt?.ToString("o", CultureInfo.InvariantCulture),
                    jobs_run_in_window = jobEvidence.JobsRunInWindow,
                    newest_run_started_at = jobEvidence.NewestRunStartedAt?.ToString("o", CultureInfo.InvariantCulture),
                    /* #3574, managed-mode self-proof. The OWNER's reading from the hourly sweep, beside this
                       connection's. owner_evidence says whether there is one to lean on (Observed / Stale /
                       Filtered / Absent); the rest are null unless a row exists. owner_observed_at is the
                       instant the count is true of — an hour-old measurement is reported as one. */
                    owner_evidence = ownerEvidence.Status.ToString(),
                    owner_role = ownerEvidence.ReaderRole,
                    owner_observed_at = ownerEvidence.ObservedAt?.ToString("o", CultureInfo.InvariantCulture),
                    owner_observed_age_hours = ownerEvidence.AgeHours,
                    owner_observed_window_hours = ownerEvidence.WindowHours,
                    owner_rows_observed = ownerEvidence.RowsObserved,
                    owner_newest_row_at = ownerEvidence.NewestRowAt?.ToString("o", CultureInfo.InvariantCulture),
                    owner_jobs_run_in_window = ownerEvidence.JobsRunInWindow,
                    /* True from EITHER admitted reader's numbers: this connection's where it has owner
                       standing, the sweep's where it does not. Each conjunction is its own record's, and
                       the note says which one fired. */
                    contradiction = jobEvidence.ContradictsRecording(jobLogging.Recording)
                        || ownerEvidence.ContradictsRecording(jobLogging.Recording),
                    note = JobHistoryNote(jobLogging, jobEvidence, ownerEvidence),
                },
                /* #3783. Present on EVERY response, four states never a bool, for the reason every block
                   above is: 'no row yet', 'one row', 'the counters reset' and 'here is the hour' are four
                   different facts about an absent-or-present number, and the read kills this exists to
                   explain were unattributed precisely because nothing said which. Deltas null unless
                   Observed; the cumulative counters ride beside them for a reader who wants the lifetime
                   figure and so nobody differences the stored columns by hand. */
                checkpointer = new
                {
                    status = checkpointer.Status.ToString(),
                    observed_at = checkpointer.ObservedAt?.ToString("o", CultureInfo.InvariantCulture),
                    previous_at = checkpointer.PreviousAt?.ToString("o", CultureInfo.InvariantCulture),
                    interval_seconds = checkpointer.IntervalSeconds,
                    write_ms = checkpointer.WriteMs,
                    sync_ms = checkpointer.SyncMs,
                    requested = checkpointer.Requested,
                    /* #3955: whether the interval spans a postmaster restart (status Restarted, no delta: the shutdown
                       checkpoint is in all three counters; also true on a Reset an unclean stop caused), and when the
                       postmaster that wrote the newest row started, null on a row older than V139. */
                    postmaster_restarted = checkpointer.PostmasterRestarted,
                    postmaster_start_time = checkpointer.PostmasterStartTime?.ToString("o", CultureInfo.InvariantCulture),
                    cumulative_write_ms = checkpointer.CumulativeWriteMs,
                    cumulative_sync_ms = checkpointer.CumulativeSyncMs,
                    cumulative_requested = checkpointer.CumulativeRequested,
                    /* (V140, #4037) timed is null on a row from before the rung, which leaves checkpoint_count and
                       average_sync_ms_per_checkpoint null too — the average's denominator has no evidence, never
                       a guess from requested alone. The average is attribution (#9549): it is set beside sync_bar_ms,
                       the read deadline, and pressure does not judge it. */
                    timed = checkpointer.Timed,
                    cumulative_timed = checkpointer.CumulativeTimed,
                    checkpoint_count = checkpointer.CheckpointCount,
                    average_sync_ms_per_checkpoint = checkpointer.AverageSyncMsPerCheckpoint,
                    /* (V156, #4834) the longest single sync in the interval and the minute (UTC) it was seen in, stored
                       on the newer row from the worker's once-a-minute sample. Null unless Observed, on a row from
                       before the rung, and in an hour the sampler took no difference in. Attribution like the
                       average: an average spreads one long sync over the interval's short ones, so both are stated. */
                    longest_sync_ms = checkpointer.LongestSyncMs,
                    longest_sync_at = checkpointer.LongestSyncAtUtc?.ToString("o", CultureInfo.InvariantCulture),
                    /* #9549: how many store operations suffered while a sync of the interval ran, from the running
                       service's memory. Null when the service holds no judgment for the interval (it started after the
                       interval began), zero when it watched and nothing suffered. pressure is this above zero, or any
                       requested checkpoint. */
                    harm_inside_sync = checkpointer.HarmInsideSync,
                    pressure = checkpointer.IsPressure,
                    sync_bar_ms = DarlingSelfAlertEvaluator.CheckpointSyncBarMs,
                    note = CheckpointerNote(checkpointer),
                },
                /* #9419: the WAL series. Present on every response like the checkpointer block, because "no row yet" and "no grant" are answers too. */
                wal = DarlingStoreWalReader.ToBlock(wal, wal_hours_back),
                /* #3903: the list. objects is the summary's largest byte-bearing objects, or every match of a
                   filter, or the one object an exact name resolved to; bounded by limit, with the match count
                   beside the page (never a total_* over a page) and the order it was ranked in. Only the
                   listed kinds reach it (DarlingStoreMetricsReader.ListedKinds): the store, job_history and
                   checkpointer rows are the blocks above, never rows. The job_history row's columns are the
                   overloaded ones that block decodes, so rendered raw last_run_duration_ms would read as a
                   run's duration; the checkpointer row's are cumulative counters that block differences, so
                   rendered raw they would read as an hour's figure (#3783). */
                order = view == DarlingStoreMetricsReader.StoreMetricsView.Object ? null : ListOrder(ranked),
                objects_matched = ranked.Count,
                objects_returned = page.Count,
                truncated,
                objects = page.Select(r => ObjectRow(r, deltas, aggregateStateByView, crashesByJob, crashRead)),
                /* #3903: the drill-down's daily series, one point per day, oldest first. Null on the other two
                   views: the per-object series is the payload #3903 took out of the default. */
                series,
                /* #3903, summary only (null on a filtered call): the same byte-bearing objects ranked by growth
                   over the window, and the background jobs ranked failing-first then by cadence. */
                fastest_growing = fastestGrowing,
                background_jobs = backgroundJobs,
                job_crash_read = crashRead is null ? null : crashRead.Available ? "live" : crashRead.UnavailableReason,
                note = ViewNote(view, kind, name, ranked.Count, page.Count, truncated, limit, series?.Count),
            };

            /* #10086: every answer goes out as it is for a caller with no budget (the web). Under a budget the summary, a one-section view,
               an exact object's series and an object_kind or name list are each cut to it by whole rows. */
            if (section is null && responseByteBudget is null)
            {
                return JsonSerializer.Serialize(reply, McpHelpers.JsonOptions);
            }

            var payload = JsonSerializer.SerializeToNode(reply, McpHelpers.JsonOptions)!.AsObject();
            if (section is not null)
            {
                KeepSection(payload, section);
            }

            var cutSections = section is not null
                ? new[] { section }
                : summary
                    ? SummarySections
                    : view == DarlingStoreMetricsReader.StoreMetricsView.Object ? ObjectAnswerSections : ListAnswerSections;
            return FitToBudget(payload, cutSections, wholeSummary: summary && section is null, responseByteBudget);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_store_metrics", ex);
        }
    }

    /// <summary>The view word of the default answer, and the word a caller passes to ask for it by name.</summary>
    internal const string SummaryViewName = "summary";

    /// <summary>
    /// One row section of the summary (#10086): the part <see cref="FitToBudget"/> can leave rows off, and what <c>view</c> returns alone.
    /// <c>ArrayPath</c> leads from the reply to the section's rows. <c>ReturnedKey</c> is the count beside those rows, in the same
    /// object, which is rewritten with its <c>truncated</c> when rows are left off (null for a series, which carries no count).
    /// <c>KeepNewest</c> is true for a series, whose rows are oldest first, so the rows kept are the last ones. <c>ReplyKeys</c> are
    /// the top-level keys a one-section view keeps. <c>NarrowerCall</c> finishes the summary's sentence about the section, after the
    /// view that returns it, and <c>OwnNarrowerCall</c> is the whole advice when the section was asked for alone. <c>CutSentence</c>,
    /// when set, writes the section's whole sentence in <c>budget_note</c> from the rows read, the rows kept and the oldest row kept
    /// (null when none are kept).
    /// </summary>
    internal sealed record SummarySection(
        string Name, string[] ArrayPath, string? ReturnedKey, bool KeepNewest, string Noun, string[] ReplyKeys, string NarrowerCall, string OwnNarrowerCall,
        Func<int, int, System.Text.Json.Nodes.JsonNode?, string>? CutSentence = null);

    /// <summary>
    /// The summary's row sections in priority order (#10086), the most important first: the budget cut works from the END of this list.
    /// The cut takes the hourly and daily series first because a smaller window returns them, then the build markers that annotate
    /// them, then the ranked lists, and the failing compose hours last because they are findings. The store blocks (inventory, retention, job_history,
    /// checkpointer, the index states) are verdicts and are not on the list, so they are never cut.
    /// </summary>
    internal static readonly IReadOnlyList<SummarySection> SummarySections = new SummarySection[]
    {
        new("query_store_compose", new[] { "query_store_compose", "hours" }, "hours_returned", false, "hours", new[] { "query_store_compose" },
            "", "the hours are newest first, so the ones left out are the oldest failures"),
        new("background_jobs", new[] { "background_jobs", "jobs" }, "jobs_returned", false, "jobs", new[] { "background_jobs", "job_crash_read" },
            ", or object_kind \"background_job\" to list the jobs", "ask for fewer with limit, or for one job by an exact object_name"),
        new("fastest_growing", new[] { "fastest_growing", "objects" }, "objects_returned", false, "objects", new[] { "fastest_growing" },
            "", "ask for fewer with limit, or for one object by an exact object_name"),
        new("objects", new[] { "objects" }, "objects_returned", false, "objects", new[] { "order", "objects_matched", "objects_returned", "truncated", "objects" },
            ", or object_kind for one kind, or an exact object_name for one object",
            "ask for fewer with limit, for one kind with object_kind, or for one object by an exact object_name"),
        new("build_changes", new[] { "build_changes" }, null, true, "changes", new[] { "build_changes", "build_changes_note" },
            ", or a smaller days_back", "ask for a smaller days_back"),
        new("daily_growth", new[] { "store", "daily_growth" }, null, true, "points", new[] { "store" },
            ", or a smaller days_back", "ask for a smaller days_back"),
        new("wal", new[] { "wal", "points" }, null, true, "points", new[] { "wal" },
            ", or a smaller wal_hours_back", "ask for a smaller wal_hours_back"),
    };

    /// <summary>An exact object's daily series (#10086), oldest first, so the points kept are the newest. Its sentence says how many days were read and how many fit.</summary>
    internal static readonly SummarySection ObjectSeriesSection = new(
        "series", new[] { "series" }, null, true, "points", Array.Empty<string>(), "", "ask for a smaller days_back", ObjectSeriesCutSentence);

    /// <summary>The rows of an <c>object_kind</c> list or a partial name list (#10086), cut from the last row.</summary>
    internal static readonly SummarySection ListObjectsSection = new(
        "objects", new[] { "objects" }, "objects_returned", false, "objects", Array.Empty<string>(), "",
        "ask for fewer with limit, narrow the match with object_name, or ask for one object by an exact object_name");

    private static SummarySection NamedSection(string name) => SummarySections.First(s => s.Name == name);

    /// <summary>
    /// The sections an exact object's answer is cut by (#10086), the first cut last: the failing compose hours, the object's series,
    /// then the store's build markers, daily growth and WAL, which that answer carries beside it and the series outranks.
    /// </summary>
    internal static readonly IReadOnlyList<SummarySection> ObjectAnswerSections = new[]
    {
        NamedSection("query_store_compose"), ObjectSeriesSection, NamedSection("build_changes"), NamedSection("daily_growth"), NamedSection("wal"),
    };

    /// <summary>The sections an <c>object_kind</c> or partial name list is cut by (#10086), in the same order logic as <see cref="ObjectAnswerSections"/>.</summary>
    internal static readonly IReadOnlyList<SummarySection> ListAnswerSections = new[]
    {
        NamedSection("query_store_compose"), ListObjectsSection, NamedSection("build_changes"), NamedSection("daily_growth"), NamedSection("wal"),
    };

    /// <summary>
    /// The rows of an un-enumerated relation answer (#10086), largest first as the lookup returns them, so the rows kept are the leading ones.
    /// The answer has no store blocks beside it, so this is the only section it is cut by.
    /// </summary>
    internal static readonly SummarySection UnenumeratedRelationsSection = new(
        "relations", new[] { "relations" }, "relations_returned", false, "relations", Array.Empty<string>(), "",
        "ask for fewer with limit, or give a longer name to narrow the match");

    /// <summary>The sections an un-enumerated relation answer is cut by (#10086).</summary>
    internal static readonly IReadOnlyList<SummarySection> UnenumeratedAnswerSections = new[] { UnenumeratedRelationsSection };

    /// <summary>The <c>series</c> sentence of <c>budget_note</c> (#10086): the days read, the days that fit, and the oldest day kept.</summary>
    internal static string ObjectSeriesCutSentence(int read, int kept, System.Text.Json.Nodes.JsonNode? oldestKept) =>
        string.Create(CultureInfo.InvariantCulture,
            $"series: {read:#,0} daily points were read and {kept:#,0} fit")
        + (kept > 0 && oldestKept?["day"]?.GetValue<string>() is { } day ? $", the oldest day kept is {day}" : "")
        + " (a smaller days_back returns a shorter series whole).";

    /// <summary>What <c>view</c> accepts: the summary by name, and each of its row sections.</summary>
    internal static readonly IReadOnlyList<string> ViewChoices =
        new[] { SummaryViewName }.Concat(SummarySections.Select(s => s.Name)).ToArray();

    /// <summary>The fields every size answer opens with, which a one-section view keeps beside its section.</summary>
    private static readonly string[] HeaderKeys = { "as_of", "days_back", "view", "object_kind", "object_name" };

    /// <summary>Cuts the summary down to its header and one section (#10086), and names the section as the view.</summary>
    internal static void KeepSection(System.Text.Json.Nodes.JsonObject payload, SummarySection section)
    {
        var keep = new HashSet<string>(HeaderKeys.Concat(section.ReplyKeys), StringComparer.Ordinal);
        foreach (var key in payload.Select(p => p.Key).ToList())
        {
            if (!keep.Contains(key))
            {
                payload.Remove(key);
            }
        }

        payload["view"] = section.Name;
    }

    /// <summary>
    /// Holds a size answer to <paramref name="budgetBytes"/> by leaving whole rows off its row sections (#10086), and writes
    /// <c>budget_truncated</c> and <c>budget_note</c> either way. The sections are cut from the END of <paramref name="sections"/>:
    /// the last one loses rows until the answer fits, and only when it is empty and the answer is still over does the one before it
    /// lose any. So at most one section is partly cut, every section after it is empty and every section before it is whole. A
    /// ranked list keeps its leading rows and a series its newest points, and a list's own count and <c>truncated</c> are rewritten
    /// for the rows kept. The answer is measured as it is written, note included, so the size is exact. When every section is empty
    /// and the blocks alone are over the budget, that answer is returned: the blocks are never cut. A null budget cuts nothing.
    /// </summary>
    internal static string FitToBudget(
        System.Text.Json.Nodes.JsonObject payload, IReadOnlyList<SummarySection> sections, bool wholeSummary, int? budgetBytes)
    {
        var parts = new List<(SummarySection Section, System.Text.Json.Nodes.JsonObject Holder, List<System.Text.Json.Nodes.JsonNode?> Rows, bool ListTruncated)>();
        foreach (var candidate in sections)
        {
            System.Text.Json.Nodes.JsonNode? holder = payload;
            for (var i = 0; i < candidate.ArrayPath.Length - 1 && holder is not null; i++)
            {
                holder = holder[candidate.ArrayPath[i]];
            }

            if (holder is System.Text.Json.Nodes.JsonObject holderObject
                && holderObject[candidate.ArrayPath[^1]] is System.Text.Json.Nodes.JsonArray rows
                && rows.Count > 0)
            {
                parts.Add((candidate, holderObject, rows.ToList(), candidate.ReturnedKey is not null && holderObject["truncated"]?.GetValue<bool>() == true));
            }
        }

        var kept = parts.Select(p => p.Rows.Count).ToArray();

        string Render()
        {
            var cuts = new List<string>();
            for (var i = 0; i < parts.Count; i++)
            {
                var (part, holder, rows, listTruncated) = parts[i];
                var count = kept[i];
                var keptRows = (part.KeepNewest ? rows.Skip(rows.Count - count) : rows.Take(count)).ToList();
                holder[part.ArrayPath[^1]] = new System.Text.Json.Nodes.JsonArray(keptRows.Select(r => r?.DeepClone()).ToArray());
                if (part.ReturnedKey is not null)
                {
                    holder[part.ReturnedKey] = count;
                    holder["truncated"] = listTruncated || count < rows.Count;
                }

                if (count < rows.Count)
                {
                    cuts.Add(part.CutSentence is { } sentence
                        ? sentence(rows.Count, count, keptRows.FirstOrDefault())
                        : SectionCutSentence(part, rows.Count - count, rows.Count, wholeSummary));
                }
            }

            payload["budget_truncated"] = cuts.Count > 0;
            payload["budget_note"] = cuts.Count == 0 ? null : BudgetNote(cuts, wholeSummary, budgetBytes ?? McpResponseBudget.DefaultBytes, sections);
            return payload.ToJsonString(McpHelpers.JsonOptions);
        }

        var json = Render();
        if (budgetBytes is not int budget || System.Text.Encoding.UTF8.GetByteCount(json) <= budget)
        {
            return json;
        }

        for (var i = parts.Count - 1; i >= 0; i--)
        {
            kept[i] = 0;
            json = Render();
            if (System.Text.Encoding.UTF8.GetByteCount(json) > budget)
            {
                continue;
            }

            /* The section fits empty and did not fit whole: the largest count of its rows that fits. */
            var low = 1;
            var high = parts[i].Rows.Count - 1;
            while (low <= high)
            {
                var middle = low + ((high - low) / 2);
                kept[i] = middle;
                if (System.Text.Encoding.UTF8.GetByteCount(Render()) <= budget)
                {
                    low = middle + 1;
                }
                else
                {
                    high = middle - 1;
                }
            }

            kept[i] = low - 1;
            return Render();
        }

        return json;
    }

    /// <summary>One section's sentence in <c>budget_note</c> (#10086): how many of its rows were left out, and the call that returns them.</summary>
    internal static string SectionCutSentence(SummarySection section, int leftOut, int total, bool wholeSummary) =>
        string.Create(CultureInfo.InvariantCulture,
            $"{section.Name}: {leftOut:#,0} of {total:#,0} {section.Noun} left out{(section.KeepNewest && leftOut < total ? ", the oldest" : "")} (")
        + (wholeSummary ? $"view \"{section.Name}\" returns the section alone{section.NarrowerCall}" : section.OwnNarrowerCall)
        + ").";

    /// <summary>The <c>budget_note</c> of a cut answer (#10086), in the wording <see cref="McpResponseBudget.PageCutNote(int, int, string, string)"/> uses.</summary>
    internal static string BudgetNote(
        IReadOnlyList<string> cuts, bool wholeSummary, int budgetBytes = McpResponseBudget.DefaultBytes, IReadOnlyList<SummarySection>? order = null) =>
        string.Create(CultureInfo.InvariantCulture,
            $"TRUNCATED: the answer is over the {budgetBytes:#,0}-byte response budget, so whole rows were left off ")
        + (wholeSummary
            ? "the end of the summary's section order (" + string.Join(", ", SummarySections.Select(s => s.Name)) + "). "
            : order is { Count: > 1 }
                ? "the end of the answer's section order (" + string.Join(", ", order.Select(s => s.Name)) + "). "
                : "the end of the section. ")
        + string.Join(" ", cuts);

    /// <summary>The live crash counters for a background_job row, found by the <c>[job_id]</c> suffix <see cref="StoreSelfMetrics.BackgroundJobObjectNameSql"/> ends the name with.</summary>
    private static DarlingStoreJobCrashReader.StoreJobCrash? CrashFor(
        DarlingStoreMetricsReader.StoreMetricRow row, IReadOnlyDictionary<int, DarlingStoreJobCrashReader.StoreJobCrash> crashesByJob)
    {
        var name = row.ObjectName;
        var close = name.Length - 1;
        var open = name.LastIndexOf('[');
        return name.Length > 2 && name[close] == ']' && open >= 0
            && int.TryParse(name.AsSpan(open + 1, close - open - 1), NumberStyles.None, CultureInfo.InvariantCulture, out var jobId)
            && crashesByJob.TryGetValue(jobId, out var crash)
            ? crash
            : null;
    }

    private static DarlingStoreMetricsReader.ContinuousAggregateState? AggregateState(
        DarlingStoreMetricsReader.StoreMetricRow row,
        Dictionary<string, DarlingStoreMetricsReader.ContinuousAggregateState> byView)
        => row.ObjectKind == StoreSelfMetrics.ContinuousAggregateObjectKind
           && byView.TryGetValue(row.ObjectName, out var state)
            ? state
            : null;

    /// <summary>
    /// One listed object as a row (#3903), in one of two shapes by kind, because the two kinds carry disjoint
    /// facts: a byte-bearing row carries sizes, aggregate state and TOAST facts, and a background_job row carries
    /// run telemetry. One shape for both was twenty null fields on every job row, and the jobs are more than half
    /// the rows. Each shape ends with its change over the window: growth_bytes, or runs_in_window and
    /// failures_in_window, measured from delta_since (null with fewer than two daily points in the window).
    /// </summary>
    private static object ObjectRow(
        DarlingStoreMetricsReader.StoreMetricRow r,
        IReadOnlyDictionary<(string Kind, string Name), DarlingStoreMetricsReader.WindowDelta> deltas,
        Dictionary<string, DarlingStoreMetricsReader.ContinuousAggregateState> aggregateStateByView,
        IReadOnlyDictionary<int, DarlingStoreJobCrashReader.StoreJobCrash> crashesByJob,
        DarlingStoreJobCrashReader.StoreJobCrashRead? crashRead)
    {
        var delta = DarlingStoreMetricsReader.Delta(deltas, r);

        if (r.ObjectKind == StoreSelfMetrics.BackgroundJobObjectKind)
        {
            return new
            {
                object_kind = r.ObjectKind,
                object_name = r.ObjectName,
                metric_time = r.MetricTime.ToString("o"),
                /* #2136: last run duration, the job's own cadence, and how much of that cadence the run
                   consumed — the ceiling-proximity number an onboarding wave moves first. */
                last_run_duration_ms = r.LastRunDurationMs,
                schedule_interval_ms = r.ScheduleIntervalMs,
                duration_vs_cadence_percent = DarlingStoreMetricsReader.CadencePercent(r.LastRunDurationMs, r.ScheduleIntervalMs) is { } percent
                    ? Math.Round(percent, 1)
                    : (double?)null,
                total_runs = r.TotalRuns,
                total_failures = r.TotalFailures,
                delta_since = delta?.Since.ToString("yyyy-MM-dd"),
                runs_in_window = delta?.RunsInWindow,
                failures_in_window = delta?.FailuresInWindow,
                /* #8787 part D2: live from TimescaleDB, joined on the [job_id] suffix of object_name. Null when the counters are not
                   available (job_crash_read says why) or the job is gone. consecutive_crashes above zero means the job is backing off.
                   next_start is null while a crashed job is in backoff (crash_backoff true): the scheduler sets the next start itself. */
                consecutive_crashes = CrashFor(r, crashesByJob)?.ConsecutiveCrashes,
                total_crashes = CrashFor(r, crashesByJob)?.TotalCrashes,
                next_start = CrashFor(r, crashesByJob)?.NextStart?.ToString("o", CultureInfo.InvariantCulture),
                crash_backoff = CrashFor(r, crashesByJob)?.CrashBackoff,
                /* #9391: true while the job has a live backend. Its crash counts then leave out the provisional crash its start added. */
                running = CrashFor(r, crashesByJob)?.Running,
            };
        }

        return new
        {
            object_kind = r.ObjectKind,
            object_name = r.ObjectName,
            metric_time = r.MetricTime.ToString("o"),
            total_bytes = r.TotalBytes,
            /* #5857: true when the hourly sweep sized this hypertable or aggregate from the compression catalog
               (a little low), false when it is the daily exact size, null on every other kind. */
            size_estimated = r.SizeEstimated,
            delta_since = delta?.Since.ToString("yyyy-MM-dd"),
            growth_bytes = delta?.GrowthBytes,
            growth_mixed_forms = delta?.GrowthMixedForms,
            compressed_before_bytes = r.CompressedBeforeBytes,
            compressed_after_bytes = r.CompressedAfterBytes,
            /* How many times smaller compression made what it compressed — before/after, the way the
               operator already talks about it (6-36x measured on the motivating store). */
            compression_ratio = r.CompressedBeforeBytes is > 0 && r.CompressedAfterBytes is > 0
                ? Math.Round(r.CompressedBeforeBytes.Value / (double)r.CompressedAfterBytes.Value, 1)
                : (double?)null,
            chunk_count = r.ChunkCount,
            /* #3582: on the two catch-all rows chunk_count is the RELATION count the sum spans (the
               column-mapping paragraph on StoreSelfMetrics); surfaced under its own name so a reader is not
               left inferring it. Null on every other kind. */
            relation_count = r.ObjectKind == StoreSelfMetrics.OtherObjectKind || r.ObjectKind == StoreSelfMetrics.SystemObjectKind
                ? r.ChunkCount
                : null,
            row_count = r.RowCount,
            /* #3582: the live catalog state of a continuous aggregate, joined by view name — null on every
               other kind, and null on an aggregate when the live read did not complete
               (inventory.aggregate_state says so) or the view has since been dropped. Policy fields are job
               ids, null where no such policy exists: the three facts a growth investigation into the
               aggregates otherwise assembles by hand. */
            compression_enabled = AggregateState(r, aggregateStateByView)?.CompressionEnabled,
            materialized_only = AggregateState(r, aggregateStateByView)?.MaterializedOnly,
            source = AggregateState(r, aggregateStateByView)?.SourceName,
            refresh_policy_job_id = AggregateState(r, aggregateStateByView)?.RefreshJobId,
            compression_policy_job_id = AggregateState(r, aggregateStateByView)?.CompressionJobId,
            retention_policy_job_id = AggregateState(r, aggregateStateByView)?.RetentionJobId,
            /* #3783 dimension rows only (null on every other kind, which has no TOAST column to measure):
               the TOAST file's size, the live bytes inside it where pg_freespacemap is installed, their
               quotient, and the sentence that says what the numbers mean or why one of them is null. */
            toast_bytes = ToastFacts(r)?.ToastBytes,
            toast_live_bytes = ToastFacts(r)?.ToastLiveBytes,
            toast_utilisation_pct = ToastFacts(r)?.UtilisationPercent,
            toast_utilisation_note = ToastFacts(r)?.Note,
        };
    }

    /// <summary>One fastest_growing row (#3903): enough to rank and to drill into, and no more — the object's
    /// full row is one exact object_name away, and the summary already carries the largest objects in full.</summary>
    private static object GrowthRow(
        DarlingStoreMetricsReader.StoreMetricRow r,
        IReadOnlyDictionary<(string Kind, string Name), DarlingStoreMetricsReader.WindowDelta> deltas)
    {
        var delta = DarlingStoreMetricsReader.Delta(deltas, r);
        return new
        {
            object_kind = r.ObjectKind,
            object_name = r.ObjectName,
            total_bytes = r.TotalBytes,
            size_estimated = r.SizeEstimated,
            delta_since = delta?.Since.ToString("yyyy-MM-dd"),
            growth_bytes = delta?.GrowthBytes,
            growth_mixed_forms = delta?.GrowthMixedForms,
        };
    }

    /// <summary>
    /// One point of the whole-store daily growth (#4734). <c>day</c> is the UTC date the delta is credited to and
    /// <c>metric_time</c> the snapshot it was read at (null when none was recorded); <c>span_days</c> is the whole
    /// days the delta covers, which is 1 on every point because a pair is left out of the list unless its days are
    /// consecutive and, when both snapshot times are known, those times are between 12 and 36 hours apart (today's
    /// <c>partial</c> point skips the 12-hour floor, being short by nature, but not the 36-hour ceiling), so a
    /// hole in <c>day</c> is missing snapshots and not a day of zero growth; <c>partial</c> is true for the day
    /// still in progress, whose delta covers part of a day.
    /// </summary>
    internal static object DailyGrowthEntry(DarlingStoreMetricsReader.DailyGrowthPoint g) => new
    {
        day = g.Day.ToString("yyyy-MM-dd"),
        metric_time = g.MetricTime?.ToString("o"),
        span_days = g.SpanDays,
        partial = g.Partial,
        delta_bytes = g.DeltaBytes,
        /* #6245: true when either end of the pair is an hourly catalog estimate of the store size. */
        size_estimated = g.SizeEstimated,
        per_server_bytes = g.PerServerBytes is { } rate ? Math.Round(rate) : (double?)null,
    };

    /// <summary>One point of the drill-down's daily series (#3903), in the shape of its kind, as
    /// <see cref="ObjectRow"/> is.</summary>
    private static object SeriesPoint(DarlingStoreMetricsReader.StoreMetricDailyPoint p)
    {
        if (p.ObjectKind == StoreSelfMetrics.BackgroundJobObjectKind)
        {
            return new
            {
                day = p.Day.ToString("yyyy-MM-dd"),
                last_run_duration_ms = p.LastRunDurationMs,
                schedule_interval_ms = p.ScheduleIntervalMs,
                total_runs = p.TotalRuns,
                total_failures = p.TotalFailures,
            };
        }

        return new
        {
            day = p.Day.ToString("yyyy-MM-dd"),
            total_bytes = p.TotalBytes,
            size_estimated = p.SizeEstimated,
            compressed_before_bytes = p.CompressedBeforeBytes,
            compressed_after_bytes = p.CompressedAfterBytes,
            chunk_count = p.ChunkCount,
            row_count = p.RowCount,
            /* #3783: the utilisation as a SERIES, dimension rows only — a file that is 64 % today and was
               80 % a month ago is the trend the reclaim decision reads. */
            toast_bytes = DarlingStoreMetricsReader.ToastFacts.For(p)?.ToastBytes,
            toast_live_bytes = DarlingStoreMetricsReader.ToastFacts.For(p)?.ToastLiveBytes,
            toast_utilisation_pct = DarlingStoreMetricsReader.ToastFacts.For(p)?.UtilisationPercent,
        };
    }

    /// <summary>The order a list was ranked in, from what is on it (#3903): the byte-bearing order, the job
    /// order, or the one after the other when a partial name matched both.</summary>
    internal static string ListOrder(IReadOnlyList<DarlingStoreMetricsReader.StoreMetricRow> page)
    {
        var jobs = page.Count(r => r.ObjectKind == StoreSelfMetrics.BackgroundJobObjectKind);
        return jobs == 0 ? SizeOrder
            : jobs == page.Count ? JobOrder
            : SizeOrder + "_then_" + JobOrder;
    }

    /// <summary>The wire word for each view (#3903).</summary>
    internal static string ViewName(DarlingStoreMetricsReader.StoreMetricsView view)
    {
        switch (view)
        {
            case DarlingStoreMetricsReader.StoreMetricsView.List:
                return "list";
            case DarlingStoreMetricsReader.StoreMetricsView.Object:
                return "object";
            default:
                return "summary";
        }
    }

    /// <summary>
    /// What the lists on this response are and how to get the rest (#3903). The summary's arm says in so many
    /// words that the per-object series is NOT here and which parameter brings it back, because a caller who
    /// knew this tool before #3903 learned to find it in <c>daily</c> and must not read its absence as a store
    /// with no history.
    /// </summary>
    internal static string ViewNote(
        DarlingStoreMetricsReader.StoreMetricsView view, string? kind, string? name, int matched, int returned, bool truncated, int limit,
        int? seriesPoints = null)
    {
        var cut = truncated
            ? $" truncated: {Invariant(returned)} of {Invariant(matched)} returned; raise limit (now {Invariant(limit)}) for more."
            : "";

        switch (view)
        {
            case DarlingStoreMetricsReader.StoreMetricsView.Object:
                return "One object and its daily series over the window, oldest first. Each point is that day's LAST "
                    + "snapshot, not its maximum: the day's peak is dropped rather than smoothed."
                    + (seriesPoints == 0
                        ? " No point falls inside the window: the object's newest row (metric_time) is older than days_back, "
                          + "so it was dropped or the sweep stopped reaching it."
                        : "");

            case DarlingStoreMetricsReader.StoreMetricsView.List:
                return $"{CountText.Plural(matched, "object")} matched "
                    + (kind is null ? "" : $"object_kind '{kind}'")
                    + (kind is not null && name is not null ? " and " : "")
                    + (name is null ? "" : $"object_name containing '{name}'")
                    + ". Each row's growth_bytes, or runs_in_window and failures_in_window, is its change from "
                    + "delta_since to the latest point; an exact object_name returns one object's daily series."
                    + cut;

            default:
                return "SUMMARY: objects lists the largest byte-bearing objects, fastest_growing ranks them by growth_bytes "
                    + "over the window, and background_jobs ranks the jobs, failures in the window first; each list is "
                    + "bounded by limit with its match count beside it, and leaves out the retired objects "
                    + "inventory.dropped_objects names (object_kind or object_name still finds one). The per-object daily series is NOT in the "
                    + "summary: each row carries its change from delta_since instead. Pass object_name (an exact name "
                    + "from any list) for one object's series, or object_kind to list every object of a kind."
                    + cut;
        }
    }

    /// <summary>#7674: the opt-in trigram index's health on its own checkout, failure-isolated to null ("Unreadable"), so a catalog read that fails never reads
    /// as "the index is off".</summary>
    private static async Task<TrigramIndexHealth?> ReadTrigramHealthAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        try
        {
            await using var trigramConnection = await postgres.OpenConnectionAsync(cancellationToken);
            return await QueryTextTrigramIndex.ReadHealthAsync(trigramConnection, QueryTextTrigramIndexTracker.Shared, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>#7674: the <c>query_text_index</c> block of the reply, from one health read (null is the failed read).</summary>
    private static object BuildQueryTextIndexBlock(TrigramIndexHealth? trigramHealth) =>
        trigramHealth is null
            ? (object)new { status = "Unreadable", note = "The trigram index state on the plan-cache text could not be read." }
            : new
            {
                status = trigramHealth.Status.ToString(),
                enabled = trigramHealth.Status == TrigramIndexStatus.Unconfigured ? (bool?)null : trigramHealth.Enabled,
                /* #8978: where enabled came from: "store" (config.config_service holds a value, set by update_service_flags) or "file" (darling.json). */
                option_source = trigramHealth.Status == TrigramIndexStatus.Unconfigured ? null : trigramHealth.OptionSource,
                table = QueryTextTrigramIndex.TableName,
                index_name = QueryTextTrigramIndex.IndexName,
                exists = trigramHealth.Exists,
                valid = trigramHealth.Valid,
                size_bytes = trigramHealth.SizeBytes,
                build_running = trigramHealth.BuildRunning,
                build_started_at = trigramHealth.BuildStartedUtc?.ToString("o", CultureInfo.InvariantCulture),
                extension_installed = trigramHealth.ExtensionInstalled,
                extension_available = trigramHealth.ExtensionAvailable,
                failed_attempts = trigramHealth.FailedAttempts,
                last_error = trigramHealth.LastError,
                last_sqlstate = trigramHealth.LastSqlState,
                last_failed_at = trigramHealth.LastFailedUtc?.ToString("o", CultureInfo.InvariantCulture),
                next_attempt_at = trigramHealth.NextAttemptUtc?.ToString("o", CultureInfo.InvariantCulture),
                operator_statement = trigramHealth.OperatorStatement,
                /* #7849: the sample index on query_stats that the same option builds. Ready does not wait for it: the all-servers search is served without it and reaches the samples through it once it is valid. */
                sample_table = QueryTextTrigramIndex.SampleTableName,
                sample_index_name = QueryTextTrigramIndex.SampleIndexName,
                sample_index_exists = trigramHealth.SampleIndexExists,
                sample_index_valid = trigramHealth.SampleIndexValid,
                sample_index_size_bytes = trigramHealth.SampleIndexSizeBytes,
                note = QueryTextTrigramIndex.Note(trigramHealth),
            };

    /// <summary>#8570: the Query Store text index's health on its own checkout, failure-isolated to null ("Unreadable") the same way.</summary>
    private static async Task<TrigramIndexHealth?> ReadQueryStoreTextTrigramHealthAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        try
        {
            await using var trigramConnection = await postgres.OpenConnectionAsync(cancellationToken);
            return await QueryStoreTextTrigramIndex.ReadHealthAsync(trigramConnection, QueryStoreTextTrigramIndex.SharedTracker, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>#8570: the <c>query_store_text_index</c> block of the reply, from one health read (null is the failed read). The fields of
    /// <see cref="BuildQueryTextIndexBlock"/> without the sample index, which only the plan-cache option builds.</summary>
    private static object BuildQueryStoreTextIndexBlock(TrigramIndexHealth? health) =>
        health is null
            ? (object)new { status = "Unreadable", note = "The trigram index state on the Query Store text could not be read." }
            : new
            {
                status = health.Status.ToString(),
                enabled = health.Status == TrigramIndexStatus.Unconfigured ? (bool?)null : health.Enabled,
                /* #8978: where enabled came from, as in query_text_index. */
                option_source = health.Status == TrigramIndexStatus.Unconfigured ? null : health.OptionSource,
                table = QueryStoreTextTrigramIndex.TableName,
                index_name = QueryStoreTextTrigramIndex.IndexName,
                exists = health.Exists,
                valid = health.Valid,
                size_bytes = health.SizeBytes,
                build_running = health.BuildRunning,
                build_started_at = health.BuildStartedUtc?.ToString("o", CultureInfo.InvariantCulture),
                extension_installed = health.ExtensionInstalled,
                extension_available = health.ExtensionAvailable,
                failed_attempts = health.FailedAttempts,
                last_error = health.LastError,
                last_sqlstate = health.LastSqlState,
                last_failed_at = health.LastFailedUtc?.ToString("o", CultureInfo.InvariantCulture),
                next_attempt_at = health.NextAttemptUtc?.ToString("o", CultureInfo.InvariantCulture),
                operator_statement = health.OperatorStatement,
                /* The index on the text alone, which this one replaces: it serves the search until this one is valid, then the pass drops it. */
                replaced_index_name = QueryStoreTextTrigramIndex.ReplacedIndexName,
                replaced_index_exists = health.ReplacedIndexExists,
                note = QueryStoreTextTrigramIndex.Note(health),
            };

    /// <summary>Whether a name that matched no self-metrics row was also looked up among the un-enumerated relations (#8817), and what that found.</summary>
    internal enum UnenumeratedLookupState
    {
        /// <summary>Not looked up: no name, or an object_kind other than 'other'.</summary>
        NotAsked,

        /// <summary>Looked up, and no un-enumerated relation matches.</summary>
        NoMatch,

        /// <summary>The live census did not complete, so a match cannot be ruled out.</summary>
        Failed,
    }

    /// <summary>
    /// The answer for an object_name that is an un-enumerated relation (#8817): what the tool knows about it, which is its size now, and
    /// the plain statement that the series keeps no history for it. Named in the form <c>largest_unenumerated</c> gives, so a name taken from
    /// the inventory block can be put straight into the next call.
    /// </summary>
    internal static string UnenumeratedRelationAnswer(
        DateTime asOf, DateTime sizeReadAt, int daysBack, string? kind, string name, DarlingStoreMetricsReader.UnenumeratedMatches found, int limit) =>
        JsonSerializer.Serialize(new
        {
            as_of = asOf.ToString("o"),
            size_read_at = sizeReadAt.ToString("o"),
            days_back = daysBack,
            view = "unenumerated_relation",
            object_kind = kind,
            object_name = name,
            relations_matched = found.Matched,
            relations_returned = found.Relations.Count,
            truncated = found.Matched > found.Relations.Count,
            history = "none",
            relations = found.Relations.Select(r => new
            {
                relation = r.Relation,
                relkind = r.RelKind,
                total_bytes = r.TotalBytes,
            }),
            note = UnenumeratedRelationNote(found, limit),
        }, McpHelpers.JsonOptions);

    internal static string UnenumeratedRelationNote(DarlingStoreMetricsReader.UnenumeratedMatches found, int limit) =>
        (found.Matched == 1
            ? "This is an un-enumerated user-schema relation: the sweep sums it into the one 'other' row and keeps no row or daily series of its own, "
            : $"{CountText.Plural(found.Matched, "un-enumerated user-schema relation")} match this name: the sweep sums them into the one 'other' row and keeps no row or daily series of their own, ")
        + "so there is no growth history to return, only the size read from the catalog at size_read_at (total_bytes, with its indexes and TOAST). as_of is the time of the last sweep, as in the other views, and not the time of this size. "
        + "Its bytes are inside inventory.unenumerated, and the same name is listed in inventory.largest_unenumerated while it is among the largest."
        + (found.Matched > found.Relations.Count ? $" truncated: {Invariant(found.Relations.Count)} of {Invariant(found.Matched)} returned; raise limit (now {Invariant(limit)}) for more." : "");

    /// <summary>The <c>empty</c> answer for a filter that matched nothing (#3903): the filters, and where the
    /// names come from, because a name that matched nothing is a caller's question to fix and not a store
    /// with no such objects.</summary>
    internal static string NoMatchMessage(string? kind, string? name, UnenumeratedLookupState unenumerated = UnenumeratedLookupState.NotAsked)
    {
        var what = name is null
            ? $"No object of kind '{kind}' is in the store's self-metrics series"
                + " (a plain-PostgreSQL store records no hypertable, continuous_aggregate or background_job rows)."
            : $"No store object's name matches '{name}'"
                + (kind is null ? "" : $" among object_kind '{kind}'")
                + " (exact or partial, case-insensitive)"
                + unenumerated switch
                {
                    UnenumeratedLookupState.NoMatch => ", and no un-enumerated relation's name matches it either.",
                    UnenumeratedLookupState.Failed => ". The live check of the un-enumerated relations did not complete, so a relation under that name may exist.",
                    _ => ".",
                };
        return what + " The summary names the largest and fastest-growing objects and the busiest jobs, and "
            + "object_kind lists a kind whole; any name from those lists, or from inventory.largest_unenumerated, is a valid object_name.";
    }

    /// <summary>The #3783 TOAST facts for one latest row — null for every kind but <c>dimension</c>, so the
    /// four trailing fields read null there. A thin alias so the projection reads as four fields of one fact.</summary>
    private static DarlingStoreMetricsReader.ToastFacts? ToastFacts(DarlingStoreMetricsReader.StoreMetricRow row)
        => DarlingStoreMetricsReader.ToastFacts.For(row);

    /// <summary>
    /// What the checkpointer block's numbers mean, or why there are none (#3783) — one sentence per status, and
    /// the statuses deliberately do not share one: an absent row, a first row, a reset pair, a pair across a
    /// postmaster restart (#3955) and a measured hour call for five different readings of a null <c>sync_ms</c>.
    /// On an Observed interval the sentence states the two figures, the bar each is judged against, and — when
    /// either is over its line — the two levers by issue number, in the same words the self-alert uses, so a
    /// reader who saw the alert and a reader who saw this block were told one thing.
    /// </summary>
    internal static string CheckpointerNote(DarlingStoreMetricsReader.CheckpointerReading reading)
    {
        const string source =
            "The store's hourly self-metrics sweep records its own checkpointer's CUMULATIVE counters (pg_stat_checkpointer "
            + "on PostgreSQL 17+, pg_stat_bgwriter before) as the object_kind = 'checkpointer' row; this block is the difference "
            + "between the two newest rows, over the span their stamps measure.";

        switch (reading.Status)
        {
            case DarlingStoreMetricsReader.CheckpointerDeltaStatus.Absent:
                return source + " The series holds no checkpointer row yet (it lands within an hour of a service start), so there is no interval to state.";

            case DarlingStoreMetricsReader.CheckpointerDeltaStatus.NoPrevious:
                return source + $" One row so far, at {Stamp(reading.ObservedAt)}: the counters are real but there is nothing "
                    + "earlier to subtract, so the first interval arrives with the next hourly sweep.";

            case DarlingStoreMetricsReader.CheckpointerDeltaStatus.Reset:
                return source + $" Between {Stamp(reading.PreviousAt)} and {Stamp(reading.ObservedAt)} at least one counter read "
                    + "LOWER than before: pg_stat_reset_shared('checkpointer') or a server restart without statistics persistence "
                    + "ran between the sweeps, so no delta is stated for this interval rather than a negative or a clamped zero; "
                    + "the next sweep differences cleanly against the post-reset row."
                    + (reading.PostmasterRestarted
                        ? " The store's postmaster did restart inside this interval, which is the second of those causes: an "
                          + "unclean stop discards the statistics."
                        : string.Empty);

            /* #3955: a clean restart keeps the counters running and puts the shutdown checkpoint into all three of them. */
            case DarlingStoreMetricsReader.CheckpointerDeltaStatus.Restarted:
                return source + $" Between {Stamp(reading.PreviousAt)} and {Stamp(reading.ObservedAt)} the store's postmaster "
                    + "RESTARTED"
                    + (reading.PostmasterStartTime is { } started ? $" (it started at {Stamp(started)})" : string.Empty)
                    + ". PostgreSQL counts the shutdown checkpoint as REQUESTED and keeps the count across the restart, and that "
                    + "checkpoint's own write and sync phases land in the same counters, where nothing can separate them from the "
                    + "live checkpoints' work. So no delta is stated for this interval (write_ms, sync_ms and requested are null) "
                    + "and the Store Checkpointer Pressure self-alert judges neither arm: a standing alert neither fires nor "
                    + "recovers on it. That costs one skipped hourly interval; the next sweep differences cleanly against the "
                    + "post-restart row and is judged normally.";
        }

        var syncMs = reading.SyncMs ?? 0;
        var requested = reading.Requested ?? 0;
        var checkpointCount = reading.CheckpointCount;
        var averageSyncMs = reading.AverageSyncMsPerCheckpoint;
        var barSeconds = (DarlingSelfAlertEvaluator.CheckpointSyncBarMs / 1000.0).ToString("0", CultureInfo.InvariantCulture);
        var minutes = ((reading.IntervalSeconds ?? 0) / 60.0).ToString("0.0", CultureInfo.InvariantCulture);

        /* (V156, #4834) The hour's longest single sync, stored on the row: a fact of the interval and the attribution for
           whatever suffered inside it (#9549). Past the read deadline it is said to be, since that is when a sync can
           outlast a read. */
        CheckpointSyncMax? longestSync = reading.LongestSyncMs is long longestMs && reading.LongestSyncAtUtc is DateTime longestAt
            ? new CheckpointSyncMax(longestAt, longestMs)
            : null;
        var longestDetail = longestSync is CheckpointSyncMax seen
            ? $" The longest single checkpoint sync a once-a-minute sample of the counter saw in the interval was "
              + $"{DarlingSelfAlertEvaluator.FormatSyncSeconds(seen.SyncMs)}s, in the minute ending {DarlingSelfAlertEvaluator.FormatSyncMinute(seen.SampledUtc)}."
              + (seen.SyncMs > DarlingSelfAlertEvaluator.CheckpointSyncBarMs
                  ? $" That is past the {barSeconds}s read deadline, so a read that started inside it can have been cut off."
                  : string.Empty)
            : string.Empty;

        /* #9549: what the running service saw suffer inside a sync, the half of the condition the stored row cannot carry. */
        var harmDetail = reading.HarmInsideSync switch
        {
            null => " Whether a store read or a collector store write suffered inside a sync is judged from the running "
                + "service's own record, which does not cover this interval.",
            0 => $" No store read or collector store write suffered while a checkpoint sync of {barSeconds}s or longer ran.",
            int harm => $" {StoreHarmLog.CountText(harm)} suffered while a checkpoint sync ran (alert-pass reads that failed or "
                + "were retried, served reads cut off at their deadline, collector store writes that stalled).",
        };
        var measured = $" Over the {minutes} minutes ending {Stamp(reading.ObservedAt)} the checkpointer ran "
            + (checkpointCount is long count ? $"{count} {(count == 1 ? "checkpoint" : "checkpoints")}, spending " : "an unmeasured number of checkpoints (an older row has no timed count), spending ")
            + $"{(syncMs / 1000.0).ToString("0.0", CultureInfo.InvariantCulture)}s total in its sync (fsync) phase and "
            + $"{((reading.WriteMs ?? 0) / 1000.0).ToString("0.0", CultureInfo.InvariantCulture)}s in its write phase"
            + (averageSyncMs is double average ? $" (an average of {(average / 1000.0).ToString("0.0", CultureInfo.InvariantCulture)}s of sync per checkpoint)" : string.Empty)
            + $", and {requested} {(requested == 1 ? "checkpoint was" : "checkpoints were")} REQUESTED rather than timed (started by WAL volume reaching max_wal_size, "
            + "a base backup, or a CHECKPOINT statement, not by checkpoint_timeout).";

        if (!reading.IsPressure)
        {
            return source + measured + longestDetail + harmDetail
                + " Neither line the self-alert judges is crossed (a store operation suffering inside a checkpoint sync, or any "
                + "requested checkpoint). How long a sync took does not fire it.";
        }

        return source + measured + longestDetail + harmDetail + " That is CHECKPOINTER PRESSURE: "
            + (reading.HarmInsideSync is int suffered && suffered > 0
                ? "a sync is an I/O stall every reader and writer on the store shares, and something suffered inside one; the sync "
                  + "figures above say how long those stalls ran. "
                : string.Empty)
            + (requested == 0
                ? string.Empty
                : "a requested checkpoint comes from WAL volume reaching max_wal_size, a base backup, or a CHECKPOINT statement, "
                  + "and PostgreSQL's counters do not say which; the log_checkpoints lines do. Raising max_wal_size is the remedy "
                  + "only for the first cause: when WAL volume did it, the store wrote more WAL between checkpoints than "
                  + "max_wal_size allows, so the checkpointer ran early and the next one is closer. ")
            + "The informational Store Checkpointer Pressure self-alert says the same.";
    }

    /// <summary>
    /// The coverage statement (#3582), in the issue's own words: "inventory covers N% of the database; X in
    /// K un-enumerated relations" — then what the reconciliation found. One sentence per fact, and the
    /// facts that are FINDINGS say so: a residual over the bar, catch-all rows missing from the newest
    /// sweep, rows for objects that still exist that the newest sweep never reached, aggregates holding bytes
    /// with compression off. Since #4619 two look-alikes are stated as what they are and NOT as findings:
    /// rows for objects that no longer exist (retired, their last row kept by the append-only series), and
    /// the one aggregate uncompressed by design. <paramref name="existenceRead"/> is false when the live
    /// existence check did not complete, which is the only way the note can tell that apart from a kind
    /// with no check. Bytes are stated in GiB to one decimal for a reader, beside the exact fields; counts
    /// invariant.
    /// </summary>
    internal static string InventoryNote(
        DarlingStoreMetricsReader.InventoryReconciliation inventory,
        IReadOnlyList<DarlingStoreMetricsReader.StoreMetricRow> latest,
        IReadOnlyList<DarlingStoreMetricsReader.ContinuousAggregateState>? aggregateStates,
        IReadOnlyList<DarlingStoreMetricsReader.UnenumeratedRelation>? largestUnenumerated,
        bool existenceRead)
    {
        var sb = new System.Text.StringBuilder();

        sb.Append("The inventory's named rows (hypertables, continuous aggregates, payload dimensions, named tables) ")
          .Append("account for ").Append(Gib(inventory.EnumeratedBytes)).Append(" of the ")
          .Append(Gib(inventory.DatabaseBytes)).Append(" database")
          .Append(inventory.EnumeratedPercent is { } ep ? $" ({Invariant(ep)}%)" : "")
          .Append(" as of the sweep at ").Append(inventory.SweepAt.ToString("o", CultureInfo.InvariantCulture)).Append('.');

        if (inventory.UnenumeratedBytes is { } otherBytes)
        {
            sb.Append(' ').Append(Gib(otherBytes)).Append(" sits in ")
              .Append(CountText.Plural(inventory.UnenumeratedRelationCount ?? 0, "un-enumerated user-schema relation"))
              .Append(" (object_kind other)");
            if (largestUnenumerated is { Count: > 0 })
            {
                sb.Append(", the largest being ")
                  .Append(string.Join(", ", largestUnenumerated.Take(3).Select(r => $"{r.Relation} ({Gib(r.TotalBytes)})")));
            }
            else if (largestUnenumerated is null)
            {
                sb.Append(": the live census naming them did not complete");
            }

            sb.Append("; ");
        }
        else
        {
            sb.Append(" The 'other' catch-all row is MISSING from this sweep, so the un-enumerated share is unknown; ");
        }

        if (inventory.SystemBytes is { } systemBytes)
        {
            sb.Append(Gib(systemBytes)).Append(" is PostgreSQL catalog and TimescaleDB bookkeeping in ")
              .Append(CountText.Plural(inventory.SystemRelationCount ?? 0, "relation")).Append(" (object_kind system).");
        }
        else
        {
            sb.Append("the 'system' catch-all row is MISSING from this sweep.");
        }

        if (inventory.Reconciled)
        {
            sb.Append(" RECONCILED: every row together accounts for ")
              .Append(inventory.AttributedPercent is { } ap ? $"{Invariant(ap)}%" : "an unknown share")
              .Append(" of pg_database_size; the residual of ").Append(CountText.Grouped(inventory.ResidualBytes))
              .Append(" bytes is the database directory's non-relation files plus whatever moved between the ")
              .Append("sweep's statements, inside the ").Append(Gib(inventory.ToleranceBytes)).Append(" bar.");
        }
        else if (!inventory.CatchAllPresent)
        {
            sb.Append(" NOT RECONCILED: without both catch-all rows the residual cannot be judged, the newest sweep ")
              .Append("did not produce them, which is a sweep failure to look at before reading any coverage figure here.");
        }
        else
        {
            sb.Append(" NOT RECONCILED, a finding: ").Append(Gib(Math.Abs(inventory.ResidualBytes)))
              .Append(inventory.ResidualBytes >= 0
                  ? " of pg_database_size is attributed to NO row of this inventory"
                  : " MORE is attributed to rows than pg_database_size holds")
              .Append(", past the ").Append(Gib(inventory.ToleranceBytes))
              .Append(" bar. Bytes the database holds that nothing here names are exactly the shape this block exists to ")
              .Append("catch; compare a pg_class census against the object rows (object_kind lists them) before trusting any per-object figure.");
        }

        /* #4619: rows from another sweep, three ways. All three stay out of the sums above; what the object's
           existence decides is which of them is a finding. The log lines named are DarlingWorker's (every
           sweep failure is an Error starting "Store self-metrics sweep") and TimescaleSupport.TryEnableAsync's
           / the worker's start-path fallback (both say "plain-PostgreSQL mode"). */
        if (inventory.StaleRowCount > 0)
        {
            sb.Append(' ').Append(CountText.Plural(inventory.StaleRowCount, "object row"))
              .Append(inventory.StaleRowCount == 1 ? " is" : " are").Append(" for objects that still exist but are not from the store row's sweep, so the newest ")
              .Append("sweep did not reach them; they are excluded from these sums. The Darling service log (darling-service_yyyyMMdd.log) ")
              .Append("says which of two causes it is: a sweep that fails logs an Error starting 'Store self-metrics sweep', and a ")
              .Append("service running in plain-PostgreSQL mode skips the hypertable, continuous-aggregate, background-job and ")
              .Append("job_history rows and says so at startup, in a line containing 'plain-PostgreSQL mode'.");
        }

        if (inventory.DroppedObjects.Count > 0)
        {
            sb.Append(' ').Append(CountText.Plural(inventory.DroppedObjects.Count, "object row"))
              .Append(inventory.DroppedObjects.Count == 1 ? " is" : " are").Append(" for objects that no longer exist (dropped or retired since their last row) ")
              .Append("and are excluded from these sums. That is history, not a sweep failure: the series is append-only, so a ")
              .Append("retired object's last row stays its newest for ").Append(Invariant(StoreSelfMetrics.RetentionDays))
              .Append(" days. The most recent: ")
              .Append(string.Join(", ", inventory.DroppedObjects.Take(3).Select(d =>
                  $"{d.ObjectName} ({d.ObjectKind}, last row {d.LastRowAt.ToString("o", CultureInfo.InvariantCulture)})")))
              .Append(" (dropped_objects lists them).");
        }

        if (inventory.UncheckedRowCount > 0)
        {
            sb.Append(' ').Append(CountText.Plural(inventory.UncheckedRowCount, "object row"))
              .Append(inventory.UncheckedRowCount == 1 ? " is" : " are").Append(" not from the store row's sweep and are excluded from these sums, with no verdict on ")
              .Append("whether their objects still exist: ")
              .Append(existenceRead
                  ? "their kind has no existence check on this store (the hypertable, continuous-aggregate and background-job checks read TimescaleDB's catalogs)."
                  : "the live existence check did not complete.");
        }

        var hasTimescaleRows = latest.Any(r =>
            r.ObjectKind == StoreSelfMetrics.HypertableObjectKind || r.ObjectKind == StoreSelfMetrics.ContinuousAggregateObjectKind);
        if (!hasTimescaleRows)
        {
            sb.Append(" No hypertable or continuous-aggregate rows were recorded (a plain-PostgreSQL store, or TimescaleDB ")
              .Append("unavailable to the sweep): on such a store the collector tables are ordinary tables and are counted ")
              .Append("under 'other' rather than by name, so a low enumerated share here is that, not a fault.");
        }

        if (aggregateStates is { Count: > 0 })
        {
            /* #4619: collection_health_hourly is uncompressed BY DESIGN — the paragraph on
               TimescaleSupport.CollectionHealthRetentionInterval says why — so it is explained rather than
               counted as a finding. Matched by name, not by off-grid membership, so a future off-grid
               aggregate is reported until someone writes down why it is uncompressed too. */
            var byDesign = aggregateStates
                .Where(s => !s.CompressionEnabled && s.ViewName == TimescaleSupport.CollectionHealthHourlyView)
                .ToList();
            var uncompressed = aggregateStates
                .Where(s => !s.CompressionEnabled && s.ViewName != TimescaleSupport.CollectionHealthHourlyView)
                .Select(s => s.ViewName)
                .ToHashSet(StringComparer.Ordinal);
            var uncompressedBytes = latest
                .Where(r => r.ObjectKind == StoreSelfMetrics.ContinuousAggregateObjectKind
                            && r.MetricTime == inventory.SweepAt
                            && uncompressed.Contains(r.ObjectName))
                .Sum(r => r.TotalBytes ?? 0);
            if (uncompressed.Count > 0)
            {
                sb.Append(' ').Append(Invariant(uncompressed.Count)).Append(" of ").Append(CountText.Plural(aggregateStates.Count, "continuous aggregate"))
                  .Append(uncompressed.Count == 1 ? " has" : " have").Append(" compression DISABLED and ").Append(uncompressed.Count == 1 ? "holds " : "hold ").Append(Gib(uncompressedBytes))
                  .Append(" between them (compression_enabled on each continuous_aggregate object; the policy job ids beside it)")
                  .Append(byDesign.Count > 0 ? ", not counting the one uncompressed by design below." : ".");
            }

            if (byDesign.Count > 0)
            {
                sb.Append(' ').Append(TimescaleSupport.CollectionHealthHourlyView)
                  .Append(" is uncompressed by design: each refresh re-materializes its last ")
                  .Append(TimescaleSupport.CollectionHealthRefreshStartOffset).Append(" and its retention keeps ")
                  .Append(TimescaleSupport.CollectionHealthRetentionInterval)
                  .Append(", so every chunk it holds is inside its refresh window. This store compresses an aggregate's chunk only ")
                  .Append("once it is a whole chunk past the refresh window, because compressing inside the window would be undone ")
                  .Append("by the next refresh, and no chunk of this one gets that old before retention drops it.");
            }
        }
        else if (aggregateStates is null)
        {
            sb.Append(" The live read of each aggregate's compression and policy state did not complete, so those fields are null on the continuous_aggregate objects.");
        }

        return sb.ToString();
    }

    /// <summary>Bytes for a reader, in the largest binary unit that gives a whole-number part: a 235 GiB
    /// aggregate family reads as GiB, a 73 KiB registry table as KiB, and neither as "0.0 GiB". The exact
    /// byte fields sit beside every sentence this decorates; this is for the sentence.</summary>
    internal static string Gib(long bytes)
    {
        var magnitude = Math.Abs(bytes);
        return magnitude >= 1L << 30 ? (bytes / (double)(1L << 30)).ToString("0.0", CultureInfo.InvariantCulture) + " GiB"
            : magnitude >= 1L << 20 ? (bytes / (double)(1L << 20)).ToString("0.0", CultureInfo.InvariantCulture) + " MiB"
            : magnitude >= 1L << 10 ? (bytes / (double)(1L << 10)).ToString("0.0", CultureInfo.InvariantCulture) + " KiB"
            : CountText.Grouped(bytes) + " bytes";
    }

    private static string Invariant(double value) => value.ToString(CultureInfo.InvariantCulture);

    /// <summary>
    /// What an empty <c>timescaledb_information.job_history</c> means on THIS store (#3175), and for WHOM
    /// (#3574). Two halves, concatenated. The first is the GUC's: one sentence per state, and the states
    /// deliberately do not share one — the whole defect is that "off" and "nothing happened" produce the
    /// same empty result, so a note that hedged across both would reproduce it in prose; <c>Off</c> splits
    /// again on whether anything SET it off, because the two need different actions (one heals itself, the
    /// other needs an override removed). The second half is the evidence's, from
    /// <see cref="JobHistoryVisibilityNote"/>: the ownership rule the view enforces, which role this block
    /// read as, what that role is allowed to see, what it saw, and whether the four conditions of the
    /// contradiction hold. It is appended to every arm on which the view exists — including the GUC-off
    /// arms, because a reader who heals the GUC and then checks as the wrong role walks into the same trap
    /// one step later — and omitted only where there is no view to be filtered.
    /// </summary>
    internal static string JobHistoryNote(
        DarlingStoreMetricsReader.JobExecutionLoggingReading reading,
        DarlingStoreMetricsReader.JobHistoryEvidence evidence)
        => JobHistoryNote(reading, evidence, DarlingStoreMetricsReader.OwnerJobHistoryEvidence.Absent);

    /// <summary>
    /// The full note (#3175 + #3574 + the managed-mode self-proof): the GUC's half, the connection's own
    /// visibility half, then — wherever this connection is NOT itself an admitted reader — the OWNER's
    /// half from <see cref="OwnerEvidenceNote"/>. Omitted where the view does not exist
    /// (<c>NotApplicable</c>) and where this connection already has <c>All</c> standing, because there the
    /// connection's own count IS the census and a second census would be noise beside it.
    /// </summary>
    internal static string JobHistoryNote(
        DarlingStoreMetricsReader.JobExecutionLoggingReading reading,
        DarlingStoreMetricsReader.JobHistoryEvidence evidence,
        DarlingStoreMetricsReader.OwnerJobHistoryEvidence owner)
    {
        var note = GucNote(reading) + JobHistoryVisibilityNote(reading, evidence);

        if (evidence.Status == DarlingStoreMetricsReader.JobHistoryEvidenceStatus.NotApplicable
            || evidence.Visibility == DarlingStoreMetricsReader.JobHistoryVisibility.All)
        {
            return note;
        }

        return note + OwnerEvidenceNote(reading, owner);
    }

    private static string GucNote(DarlingStoreMetricsReader.JobExecutionLoggingReading reading)
        => reading.Status switch
        {
            DarlingStoreMetricsReader.JobExecutionLoggingStatus.On =>
                "timescaledb.enable_job_execution_logging is ON, so timescaledb_information.job_history holds one row "
                + "per background-job run and a MAXIMUM over it is a census of the runs it covers. It covers runs from "
                + "the moment logging was turned on, never before: nothing was written for earlier runs, so an empty "
                + "window that predates that point is expected and is not evidence about those runs.",

            /* #3175 arms, corrected (#3582 follow-up): an OFF setting does not make the view EMPTY. TimescaleDB
               2.28.1 writes a FAILED run's history row regardless of this GUC (job_stat_history.c gates only
               the success path; measured on a fresh rig with the GUC off, the telemetry job's one failure was
               the view's one row), so the honest reading of an OFF store's job_history is "a census of
               failures, not of runs". The earlier wording — "returns zero rows" — contradicted the visibility
               arm appended right after it, which correctly says any rows an admitted reader sees now are
               failures. */
            DarlingStoreMetricsReader.JobExecutionLoggingStatus.Off when reading.OffByExplicitOverride =>
                "timescaledb.enable_job_execution_logging is OFF and something SET it off: 'source' is not 'default'. "
                + "timescaledb_information.job_history is recording FAILED runs only: TimescaleDB writes a failure's row "
                + "regardless of this setting and a successful run's only while it is on, so a maximum over it is a "
                + "census of failures and NOT of runs, an empty result means no failure was recorded while the setting "
                + "was off, NOT 'no run exceeded the line', and a non-empty one is failures, not a sign logging is secretly "
                + "on. The service's managed conf "
                + "block does not correct this one, because whatever set it is winning by last-occurrence: either an "
                + "ALTER SYSTEM (which lands in postgresql.auto.conf, read after postgresql.conf and so beating the "
                + "managed block outright, cleared with ALTER SYSTEM RESET) or a hand-added line placed after the "
                + "managed block in postgresql.conf itself. 'source_file' names which file won when the connection is "
                + "privileged enough to see it, that column is superuser-only, so it is normally null here. Until the "
                + "override is removed the only surface is job_stats (the last_run_duration_ms in this response), "
                + "which carries one sample per job, not one row per run.",

            DarlingStoreMetricsReader.JobExecutionLoggingStatus.Off =>
                "timescaledb.enable_job_execution_logging is OFF, so timescaledb_information.job_history is recording "
                + "FAILED runs only: TimescaleDB writes a failure's row regardless of this setting and a successful run's "
                + "only while it is on. A maximum over it is therefore a census of failures and NOT of runs: an empty "
                + "result means no failure was recorded while the setting was off, NOT 'no run exceeded the line', so do "
                + "not read an empty job_history on this store as a clean result, and do not read a non-empty one as "
                + "logging being secretly on. A "
                + "managed store turns it on by gaining the v11 postgresql.conf block on the next server start the "
                + "service owns; runs before that point wrote nothing and cannot be recovered. Until then the only "
                + "surface is job_stats (the last_run_duration_ms in this response), which carries one sample per "
                + "job, not one row per run.",

            DarlingStoreMetricsReader.JobExecutionLoggingStatus.NotRegistered =>
                "timescaledb.enable_job_execution_logging is not a setting this connection knows about, which means "
                + "either this store is plain PostgreSQL or the timescaledb extension is not installed in this "
                + "database: the GUC is defined by the VERSIONED TimescaleDB library, and the preloaded loader only "
                + "pulls that in for a database that has the extension. Both cases have the same consequence here: "
                + "timescaledb_information.job_history does not exist on this connection, so there is no per-run "
                + "surface at all, and the series above carries no background-job rows either.",

            _ =>
                "The pg_settings probe for timescaledb.enable_job_execution_logging did not complete, so whether "
                + "timescaledb_information.job_history is recording is UNKNOWN, which is not the same as off. Treat "
                + "an empty job_history on this store as unexplained rather than as a clean result until this reads.",
        };

    /// <summary>
    /// The visibility rule, stated with a measurement (#3574). The rule itself is one sentence and it is the
    /// same on every arm: history rows are visible only to members of the job's owner role or of the database
    /// owner, and the <c>jobs</c> / <c>job_stats</c> views a reader checks first are NOT filtered, which is
    /// the trap. What follows it depends on what the evidence read established about THIS reader:
    /// <list type="bullet">
    /// <item><b>None</b> — the managed-mode <c>mcp</c> role's reading on every store: the view shows this
    /// connection nothing by construction, so its zero is the filter and not the table, and the note names
    /// the role that can see and says what the unfiltered <c>job_stats</c> saw in the meantime.</item>
    /// <item><b>All</b> — the count is a census, and the flag is self-proving: rows seen means recording is
    /// a measurement; zero rows with runs in the window and the GUC on is the CONTRADICTION, named as such,
    /// with the one benign cause and how to settle it; zero rows with no runs proves nothing either way and
    /// the note says so rather than calling it clean.</item>
    /// <item><b>Partial</b> — a census of the jobs this reader owns, stated as a fraction, no verdict.</item>
    /// <item><b>Unknown</b> after an <c>Observed</c> read — no jobs exist, so there is no owner to be a
    /// member of; after an <c>Unreadable</c> one — the flag stays a GUC echo and the note says so.</item>
    /// </list>
    /// Empty for <see cref="DarlingStoreMetricsReader.JobHistoryEvidenceStatus.NotApplicable"/>: the view
    /// does not exist on that connection, and a rule about who may read a view that is not there would be
    /// noise on the one arm whose existing text already says everything true.
    ///
    /// <para>Counts are formatted invariant and timestamps as ISO 8601 UTC so the sentence a caller reads
    /// agrees byte-for-byte with the fields beside it.</para>
    /// </summary>
    internal static string JobHistoryVisibilityNote(
        DarlingStoreMetricsReader.JobExecutionLoggingReading reading,
        DarlingStoreMetricsReader.JobHistoryEvidence evidence)
    {
        const string rule =
            " WHO CAN SEE THE ROWS: timescaledb_information.job_history shows a row only to a member of the job's "
            + "owner role or of the database owner (its own WHERE clause: pg_has_role(current_user, <database "
            + "owner>, 'MEMBER') OR pg_has_role(current_user, <job owner>, 'MEMBER')), while the jobs and "
            + "job_stats views show every role every job, so a role that can list all the jobs can still read an "
            + "empty history on a store that is recording perfectly, and a zero from a role outside those "
            + "memberships contradicts nothing.";

        switch (evidence.Status)
        {
            case DarlingStoreMetricsReader.JobHistoryEvidenceStatus.NotApplicable:
                return "";

            case DarlingStoreMetricsReader.JobHistoryEvidenceStatus.Unreadable:
                return rule
                    + " The evidence read behind this block did not complete, so what THIS connection sees in "
                    + "job_history is UNKNOWN and 'recording' above is the GUC's word alone, not a measurement.";
        }

        var role = evidence.ReaderRole ?? "(unknown role)";
        var window = Invariant(DarlingStoreMetricsReader.JobHistoryEvidenceWindowHours);
        var rows = Invariant(evidence.RowsObserved ?? 0);
        var ran = Invariant(evidence.JobsRunInWindow ?? 0);
        var rowsCount = evidence.RowsObserved ?? 0;
        var ranCount = evidence.JobsRunInWindow ?? 0;
        var newestRow = evidence.NewestRowAt is { } nr ? nr.ToString("o", CultureInfo.InvariantCulture) : null;
        var newestRun = evidence.NewestRunStartedAt is { } ns ? ns.ToString("o", CultureInfo.InvariantCulture) : null;

        switch (evidence.Visibility)
        {
            case DarlingStoreMetricsReader.JobHistoryVisibility.None:
                return rule
                    + $" This block read as '{role}', which is a member of NEITHER, so the view shows this connection "
                    + $"NOTHING by construction: rows_observed = {rows} here is the filter, not the table, and says "
                    + "nothing about whether recording works. The service's owner role (the role that created the "
                    + "jobs) sees the rows; read job_history as that role before concluding anything from an empty "
                    + $"result. Meanwhile job_stats, which is not filtered, says {CountText.Plural(ranCount, "job")} started a run in the "
                    + $"last {window} hours"
                    + (newestRun is null ? "." : $" (newest start {newestRun}).");

            case DarlingStoreMetricsReader.JobHistoryVisibility.Partial:
                return rule
                    + $" This block read as '{role}', which is a member of the owner of "
                    + $"{Invariant(evidence.HistoryVisibleJobCount ?? 0)} of {Invariant(evidence.JobCount ?? 0)} jobs "
                    + "and not of the database owner, so the count is a census of THOSE jobs only: "
                    + $"{CountText.Plural(rowsCount, "row")} with a start {McpHelpers.InTheLast($"{window} hours")}"
                    + (newestRow is null ? ", none ever." : $", newest {newestRow}.")
                    + " A job outside that set shows this role nothing, whatever it recorded.";

            case DarlingStoreMetricsReader.JobHistoryVisibility.All:
            {
                var standing = evidence.ReaderIsDatabaseOwnerMember == true
                    ? "a member of the database owner"
                    : "a member of every job's owner";
                var census =
                    $" This block read as '{role}', which is {standing}, so the count is a census: {CountText.Plural(rowsCount, "row")} with a "
                    + $"start {McpHelpers.InTheLast($"{window} hours")}"
                    + (newestRow is null ? ", none ever" : $", newest {newestRow}")
                    + $"; job_stats says {CountText.Plural(ranCount, "job")} started a run in the same window"
                    + (newestRun is null ? "." : $" (newest start {newestRun}).");

                if (evidence.ContradictsRecording(reading.Recording))
                {
                    return rule + census
                        + " CONTRADICTION: the GUC says recording, this role can see every job's history, jobs "
                        + "started runs inside the window, and the view showed NONE of them, do not read this zero "
                        + "as quiet. The one benign cause is logging switched on AFTER the last of those starts (the "
                        + "managed v11 heal lands on a service-owned server start and writes nothing for earlier "
                        + "runs), which the next hourly run settles: re-read after it. A zero that persists while "
                        + "jobs_run_in_window climbs means the instrument is not writing what the GUC says it is, "
                        + "and that is a finding, not a quiet hour.";
                }

                if (reading.Recording && evidence.RowsObserved is > 0)
                {
                    return rule + census
                        + " 'recording' is therefore a measurement here, not a GUC echo.";
                }

                if (reading.Recording)
                {
                    /* Zero rows, zero runs: nothing happened for the instrument to catch, so the zero is not
                       evidence either way — and saying "clean" here would be the exact mis-reading #3175 and
                       #3574 exist to prevent, one level down. */
                    return rule + census
                        + " No job started a run in the window, so there was nothing to record and this zero "
                        + "proves nothing either way; it is not a clean result, it is an absence of information.";
                }

                if (reading.Status == DarlingStoreMetricsReader.JobExecutionLoggingStatus.Unreadable)
                {
                    /* The GUC could not be read but the view could: the rows are real and this reader sees
                       them all, but whether they are the successes logging records or the failures TimescaleDB
                       writes regardless cannot be said without the setting — so it is not said. */
                    return rule + census
                        + " Whether logging is on could not be read, so these rows are not classified: TimescaleDB "
                        + "writes a FAILED run's row regardless of the setting and a successful run's only while "
                        + "it is on.";
                }

                /* GUC off, reader admitted: say what it will see once logging is on, and what it sees even
                   now — TimescaleDB writes a FAILED run's row regardless of the setting (the
                   bgw_job_stat_history_update path in 2.28.1 logs failures unconditionally), so a non-zero
                   count with the GUC off is failures, not a sign that logging is secretly on. */
                return rule + census
                    + " Once logging is on this connection will see the rows; any it sees now are FAILED runs, "
                    + "which TimescaleDB writes regardless of the setting: successes need it on.";
            }

            default:
                return rule
                    + $" This block read as '{role}'; timescaledb_information.jobs lists no jobs on this connection, "
                    + "so there is no owner to be a member of and nothing for history to record yet.";
        }
    }

    /// <summary>
    /// The OWNER's half of the note (#3574, managed-mode self-proof) — appended only where this connection
    /// is not itself an admitted reader, which in managed mode is every response. It says where the number
    /// came from in so many words: the service's hourly self-metrics sweep, running as the owner role, not
    /// this connection. Then, per what the series holds:
    /// <list type="bullet">
    /// <item><b>Observed</b> — the owner's count, its instant, and the population beside it; rows seen with
    /// the GUC on is <c>recording</c> proven by the owner's measurement; zero rows with runs and the GUC on
    /// is the CONTRADICTION, from the owner's numbers, with the same benign cause and the same way to
    /// settle it; zero rows with nothing run proves nothing; GUC off classifies any rows as failures.</item>
    /// <item><b>Stale</b> — the count and its age, and that it is not read as current: the sweep is hourly
    /// and this row is past <see cref="DarlingStoreMetricsReader.OwnerEvidenceFreshHours"/>, which means
    /// the sweep itself is not landing.</item>
    /// <item><b>Filtered</b> — the sweep's role was not admitted either, named, so the reader knows the
    /// connection string to look at; no count was recorded.</item>
    /// <item><b>Absent</b> — the series holds no owner row yet, so nothing on this block is a measurement.</item>
    /// </list>
    /// </summary>
    internal static string OwnerEvidenceNote(
        DarlingStoreMetricsReader.JobExecutionLoggingReading reading,
        DarlingStoreMetricsReader.OwnerJobHistoryEvidence owner)
    {
        const string source =
            " THE OWNER'S OWN COUNT: the service's hourly self-metrics sweep runs on the owner pool, the role that created "
            + "the jobs and that the view admits, and persists what it sees into the series, so the owner_* fields here "
            + "come from the service's sweep, not from this connection.";

        switch (owner.Status)
        {
            case DarlingStoreMetricsReader.OwnerJobHistoryEvidenceStatus.Absent:
                return source
                    + " The series holds no such row yet (it lands within an hour of a service start on a store at this "
                    + "build, and only where TimescaleDB is available), so nothing in this block is a measurement of "
                    + "recording until it does.";

            case DarlingStoreMetricsReader.OwnerJobHistoryEvidenceStatus.Filtered:
                return source
                    + $" The sweep's role '{owner.ReaderRole}' was itself NOT admitted to every job's history at "
                    + $"{Stamp(owner.ObservedAt)}, so it recorded no count: the service's own connection string names a role "
                    + "outside the owner memberships, and that, not recording, is the thing to fix"
                    + (owner.JobsRunInWindow is { } filteredRan
                        ? $"; the unfiltered job_stats saw {CountText.Plural(filteredRan, "job")} start a run in the {Window(owner)}-hour window before it."
                        : ".");
        }

        var rows = Invariant(owner.RowsObserved ?? 0);
        var ran = Invariant(owner.JobsRunInWindow ?? 0);
        var rowsCount = owner.RowsObserved ?? 0;
        var ranCount = owner.JobsRunInWindow ?? 0;
        var census =
            $" Reading as '{owner.ReaderRole}' at {Stamp(owner.ObservedAt)}, the sweep saw {CountText.Plural(rowsCount, "row")} with a start in the "
            + $"{Window(owner)} hours before that instant"
            + (owner.NewestRowAt is { } newest ? $" (newest {Stamp(newest)})" : ", none ever")
            + $", while job_stats says {CountText.Plural(ranCount, "job")} started a run in the same window.";

        if (owner.Status == DarlingStoreMetricsReader.OwnerJobHistoryEvidenceStatus.Stale)
        {
            return source + census
                + $" That reading is {Invariant(owner.AgeHours ?? 0)} hours old, the sweep is hourly, so at least two "
                + "consecutive sweeps have not landed (its own Warning line says why), and it describes a window that no "
                + "longer speaks for now: it is shown, not read as current evidence, and no contradiction is judged from it.";
        }

        if (owner.ContradictsRecording(reading.Recording))
        {
            return source + census
                + " CONTRADICTION (from the owner's numbers): the GUC says recording, the owner sees every job's history, "
                + "jobs started runs inside the window, and the view showed the owner NONE of them, do not read this zero "
                + "as quiet. The one benign cause is logging switched on AFTER the last of those starts (the managed v11 "
                + "heal lands on a service-owned server start and writes nothing for earlier runs), which the next hourly "
                + "sweep settles: re-read after it. A zero that persists while owner_jobs_run_in_window climbs means the "
                + "instrument is not writing what the GUC says it is, and that is a finding, not a quiet hour.";
        }

        if (reading.Recording && owner.RowsObserved is > 0)
        {
            return source + census
                + " 'recording' is therefore a measurement on this store after all: the service's, taken hourly as the "
                + "owner, not a GUC echo.";
        }

        if (reading.Recording)
        {
            return source + census
                + " No job started a run in that window, so there was nothing to record and the owner's zero proves "
                + "nothing either way; it is not a clean result, it is an absence of information.";
        }

        if (reading.Status == DarlingStoreMetricsReader.JobExecutionLoggingStatus.Unreadable)
        {
            return source + census
                + " Whether logging is on could not be read, so the owner's rows are not classified: TimescaleDB writes a "
                + "FAILED run's row regardless of the setting and a successful run's only while it is on.";
        }

        return source + census
            + " With the setting off, any rows the owner saw are FAILED runs, which TimescaleDB writes regardless of it: "
            + "successes need it on.";
    }

    private static string Stamp(DateTime? at) =>
        at is { } value ? value.ToString("o", CultureInfo.InvariantCulture) : "(unknown instant)";

    private static string Window(DarlingStoreMetricsReader.OwnerJobHistoryEvidence owner) =>
        owner.WindowHours is { } hours
            ? hours.ToString("0.##", CultureInfo.InvariantCulture)
            : Invariant(DarlingStoreMetricsReader.JobHistoryEvidenceWindowHours);

    private static string Invariant(long value) => value.ToString(CultureInfo.InvariantCulture);
}
