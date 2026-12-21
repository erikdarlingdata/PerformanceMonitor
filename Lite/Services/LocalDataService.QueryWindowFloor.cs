/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The relations a window-floor probe (<see cref="LocalDataService.GetQueryWindowFloorAsync"/>) may read. Each is a closed member that maps
/// to ONE <c>v_</c> view with <c>server_id</c> and a time column (<see cref="LocalDataService.QueryWindowRelationTimeColumn"/>), so nothing
/// a user typed reaches the probe's SQL. The three raw-only relations (<see cref="QueryStats"/>, <see cref="ProcedureStats"/>,
/// <see cref="QueryStoreStats"/>) have no rollup to fall back on when the window reaches past retained data (#4231). A new surface adds its
/// own member and its arm in <c>QueryWindowRelationView</c>, and <c>DataStartBannerTests</c> pins that every member names a real archive
/// view with the probe's time column. <see cref="JobHistory"/> (#4966) lists runs by event time while the probe measures the collector's
/// coverage (<c>collection_time</c>).
/// </summary>
public enum QueryWindowRelation
{
    QueryStats,
    // Group A (Queries tab: Plan Corrections)
    PlanCorrection,
    ProcedureStats,
    QueryStoreStats,
    // Group B (#4966): the Blocking tab's Blocked Process Reports and Deadlocks grids.
    /* The Blocked Process Reports grid: the XE collector's table (blocked_process_reports). The grid also lists the
       always-on DMV blocking snapshots' rows beside it, so its coverage is the EARLIER of this collector's and that
       one's (DmvBlockingSnapshots, QueryWindowRelationAlsoCoveredBy). Holds a row only when a block runs past the
       threshold, so coverage comes from collector runs. The grid filters on the report's own event_time. */
    BlockedProcessReports,
    /* The Deadlocks grid (deadlocks): a row only when one happens, so coverage comes from collector runs. The grid
       filters on the deadlock's own deadlock_time. */
    Deadlocks,
    /* The always-on DMV blocking snapshots (dmv_blocking_snapshots) that the Blocked Process Reports grid lists beside
       its XE reports. Not a surface of its own: it is probed only as the second collector behind
       BlockedProcessReports, for a server whose blocked process threshold is unset (so no XE report is ever stored) and
       for the stretch before the XE collector was switched on. Its event_time IS its collection_time. */
    DmvBlockingSnapshots,
    QuerySnapshots,

    /* Group C of #4966: Collection Health, System Events, Config Changes and Long Queries. */
    CollectionLog,
    SystemHealthEvents,
    DefaultTraceEvents,
    ServerConfig,
    DatabaseConfig,
    TraceFlags,
    LongQueryCompletions,

    WaitingTasks,
    MemoryPressureEvents,

    /* The Job History tab (#4966): the run history copied from msdb. */
    JobHistory,

    /* The Blocking tab's Lock Wait Trend (#4966): the wait_stats collector. */
    WaitStats,
    /* The Latches & Spinlocks tab's two trend charts (#4966): the cumulative-delta tables the trends read. */
    LatchStats,
    SpinlockStats,

    /* #7005: the MCP trend and snapshot reads over the periodic collectors. Each collector stores a row every cycle, so these
       probe like WaitStats: the collector's runs show the store covered a window's start, and the window's time column is
       collection_time. */
    CpuUtilization,
    CpuScheduler,
    MemoryStats,
    MemoryGrantStats,
    FileIoStats,
    TempDbStats,
    PerfmonStats,
    PlanCacheStats,
    /* get_client_timeouts: the attention XE events, which hold a row only when a client gave up, so the collector's runs show coverage. */
    AttentionEvents
}

public partial class LocalDataService
{
    internal static string QueryWindowRelationView(QueryWindowRelation relation) => relation switch
    {
        QueryWindowRelation.QueryStats => "v_query_stats",
        // Group A (Queries tab: Plan Corrections)
        QueryWindowRelation.PlanCorrection => "v_plan_correction",
        QueryWindowRelation.ProcedureStats => "v_procedure_stats",
        QueryWindowRelation.QueryStoreStats => "v_query_store_stats",
        // Group B (#4966): the Blocking tab's Blocked Process Reports and Deadlocks grids.
        QueryWindowRelation.BlockedProcessReports => "v_blocked_process_reports",
        QueryWindowRelation.Deadlocks => "v_deadlocks",
        QueryWindowRelation.DmvBlockingSnapshots => "v_dmv_blocking_snapshots",
        QueryWindowRelation.QuerySnapshots => "v_query_snapshots",
        /* Group C of #4966: Collection Health, System Events, Config Changes and Long Queries. */
        QueryWindowRelation.CollectionLog => "v_collection_log",
        QueryWindowRelation.SystemHealthEvents => "v_system_health_events",
        QueryWindowRelation.DefaultTraceEvents => "v_default_trace_events",
        QueryWindowRelation.ServerConfig => "v_server_config",
        QueryWindowRelation.DatabaseConfig => "v_database_config",
        QueryWindowRelation.TraceFlags => "v_trace_flags",
        QueryWindowRelation.LongQueryCompletions => "v_long_query_completions",
        QueryWindowRelation.WaitingTasks => "v_waiting_tasks",
        QueryWindowRelation.MemoryPressureEvents => "v_memory_pressure_events",
        QueryWindowRelation.JobHistory => "v_job_history",
        QueryWindowRelation.WaitStats => "v_wait_stats",
        QueryWindowRelation.LatchStats => "v_latch_stats",
        QueryWindowRelation.SpinlockStats => "v_spinlock_stats",
        QueryWindowRelation.CpuUtilization => "v_cpu_utilization_stats",
        QueryWindowRelation.CpuScheduler => "v_cpu_scheduler_stats",
        QueryWindowRelation.MemoryStats => "v_memory_stats",
        QueryWindowRelation.MemoryGrantStats => "v_memory_grant_stats",
        QueryWindowRelation.FileIoStats => "v_file_io_stats",
        QueryWindowRelation.TempDbStats => "v_tempdb_stats",
        QueryWindowRelation.PerfmonStats => "v_perfmon_stats",
        QueryWindowRelation.PlanCacheStats => "v_plan_cache_stats",
        QueryWindowRelation.AttentionEvents => "v_attention_events",
        _ => throw new ArgumentOutOfRangeException(nameof(relation), relation, "unknown QueryWindowRelation")
    };

    /// <summary>
    /// #7005: <see cref="GetQueryWindowFloorAsync"/> over every server that holds a row of <paramref name="relation"/> in the window, for a read
    /// that spans servers (<c>get_alert_history</c>): the earliest floor any of those servers answers. Null when no server holds a row. UTC relations only.
    /// </summary>
    public async Task<DateTime?> GetFleetWindowFloorAsync(QueryWindowRelation relation, DateTime startUtc, DateTime endUtc, IReadOnlyCollection<int>? serverIds = null)
    {
        var timeColumn = QueryWindowRelationTimeColumn(relation);
        var scope = ServerScopeSql(serverIds);
        /* #7256: the window's servers are asked of the hot tables alone when the Parquet archives of the relation (and of
           collection_log, for a relation with a collector) hold nothing at or after the start. The views open every archive
           file however short the window is. A rebuild of the archive views during the read sends it back to the views. */
        var view = QueryWindowRelationView(relation);
        var collectorName = QueryWindowRelationCollector(relation);
        var generation = _duckDb.ArchiveViewGeneration;
        var hotOnly = ArchiveHoldsNothingFrom(await GetArchiveSpanAsync(view.Substring(2), timeColumn, CancellationToken.None), startUtc)
            && (collectorName is null || ArchiveHoldsNothingFrom(await GetArchiveSpanAsync("collection_log", "collection_time", CancellationToken.None), startUtc));
        var ids = await ReadWindowServerIdsAsync(hotOnly);
        if (hotOnly && _duckDb.ArchiveViewGeneration != generation)
        {
            ids = await ReadWindowServerIdsAsync(hot: false);
        }

        async Task<System.Collections.Generic.List<int>> ReadWindowServerIdsAsync(bool hot)
        {
            var found = new System.Collections.Generic.List<int>();
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            /* A server with a logged run of the relation's collector in the window counts as well as one with a row (a quiet collector stores none); the collector name is from the closed map. */
            var runs = collectorName is { } collector
                ? $" UNION SELECT server_id FROM {(hot ? "collection_log" : "v_collection_log")} WHERE collector_name = '{collector}' AND collection_time > $1 AND collection_time <= $2{scope}"
                : "";
            command.CommandText = $"SELECT server_id FROM (SELECT server_id FROM {(hot ? view.Substring(2) : view)} WHERE {timeColumn} > $1 AND {timeColumn} <= $2{scope}{runs}) AS u GROUP BY server_id ORDER BY server_id";
            command.Parameters.Add(new DuckDBParameter { Value = startUtc });
            command.Parameters.Add(new DuckDBParameter { Value = endUtc });
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                found.Add((int)ToInt64(reader.GetValue(0)));
            }

            return found;
        }

        return await EarliestCoverageAsync(ids, id => GetQueryWindowFloorAsync(relation, id, startUtc, endUtc, includeAlsoCovered: false), startUtc);
    }

    /// <summary>
    /// #7005: whether a relation's collector stores a row every cycle, so a server with no row of it was never collected, as against the
    /// event and snapshot tables, which hold a row only when something happened and whose collector runs show the store covered a window.
    /// </summary>
    internal static bool QueryWindowRelationStoresEveryCycle(QueryWindowRelation relation) => relation is
        QueryWindowRelation.WaitStats or QueryWindowRelation.LatchStats or QueryWindowRelation.SpinlockStats
        or QueryWindowRelation.CpuUtilization or QueryWindowRelation.CpuScheduler or QueryWindowRelation.MemoryStats
        or QueryWindowRelation.MemoryGrantStats or QueryWindowRelation.FileIoStats or QueryWindowRelation.TempDbStats
        or QueryWindowRelation.PerfmonStats or QueryWindowRelation.PlanCacheStats;

    /// <summary>#7005: whether the collector has any logged run for the server (any status, any time the log still holds).</summary>
    public async Task<bool> HasCollectorRunAsync(int serverId, string collectorName)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT 1 FROM v_collection_log WHERE server_id = $1 AND collector_name = $2 LIMIT 1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = collectorName });
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    /// <summary>#11044: whether one collector has EVER logged a <c>SUCCESS</c> run for this server, ignoring any window. Asked after
    /// <see cref="HasCollectorRunAsync"/> found a run, to tell a collector whose every run failed from one that ran and stored nothing.
    /// Darling's twin is <c>DarlingDataReader.CollectorEverSucceededSql</c>.</summary>
    public async Task<bool> HasCollectorSucceededAsync(int serverId, string collectorName)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT 1 FROM v_collection_log WHERE server_id = $1 AND collector_name = $2 AND status = 'SUCCESS' LIMIT 1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = collectorName });
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    /// <summary>#11044: whether any server configuration capture is stored for this server.</summary>
    public async Task<bool> HasServerConfigCaptureAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT 1 FROM v_server_config WHERE server_id = $1 LIMIT 1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    /// <summary>The scope a fleet-form probe adds for a read over some servers (<c>get_resource_use_by_tag</c> with a server, or with the enabled ones): an AND clause over the ids, which are ints, so nothing a caller passes reaches the SQL as text. Empty for no scope (every server).</summary>
    private static string ServerScopeSql(IReadOnlyCollection<int>? serverIds) =>
        serverIds is null ? "" : $" AND server_id IN ({(serverIds.Count == 0 ? "NULL" : string.Join(",", serverIds.Select(id => id.ToString(System.Globalization.CultureInfo.InvariantCulture))))})";

    /// <summary>#7005: the oldest row of <paramref name="relation"/> any server holds (the aged-out answer of a read that spans servers). Null when the relation is empty. UTC relations only.</summary>
    public async Task<DateTime?> GetOldestFleetWindowRowAsync(QueryWindowRelation relation, IReadOnlyCollection<int>? serverIds = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT min({QueryWindowRelationTimeColumn(relation)}) FROM {QueryWindowRelationView(relation)}{(serverIds is null ? "" : " WHERE 1 = 1" + ServerScopeSql(serverIds))}";
        return await command.ExecuteScalarAsync() is DateTime first ? first : null;
    }

    /// <summary>
    /// The collector whose runs <c>collection_log</c> records for a relation the probe reads by coverage, or null for
    /// <see cref="QueryWindowRelation.QueryStats"/>, <see cref="QueryWindowRelation.QueryStoreStats"/> and
    /// <see cref="QueryWindowRelation.CollectionLog"/>, which keep the row-only probe. A closed map, so nothing a caller passes reaches the
    /// probe's SQL. For ProcedureStats (#5449) the floor is the earlier of the first row and the first run in the window: the log and the
    /// table share one archive horizon, so the earlier of the two cannot report coverage the table lost.
    /// </summary>
    internal static string? QueryWindowRelationCollector(QueryWindowRelation relation) => relation switch
    {
        // Group A (Queries tab: Plan Corrections)
        QueryWindowRelation.PlanCorrection => "plan_correction",
        QueryWindowRelation.QuerySnapshots => "query_snapshots",
        // Group B (#4966): the Blocking tab's Blocked Process Reports and Deadlocks grids.
        QueryWindowRelation.BlockedProcessReports => "blocked_process_report",
        QueryWindowRelation.Deadlocks => "deadlocks",
        QueryWindowRelation.DmvBlockingSnapshots => "dmv_blocking_snapshot",
        QueryWindowRelation.WaitingTasks => "waiting_tasks",
        /* #5449: procedure_stats stores a row only for a procedure that did work in a cycle (first sightings and counter resets
           too), so a window that opens on an idle stretch has no row near its start though the store covered it. The collector's
           runs are what show the coverage, as for the snapshot tables above. */
        QueryWindowRelation.ProcedureStats => "procedure_stats",
        QueryWindowRelation.MemoryPressureEvents => "memory_pressure_events",
        /* Group C of #4966. Every event and snapshot table below holds a row only when something happened or changed
           (system_health and default trace events, long-query completions, and the config snapshots, which the
           collectors take at load), so a collector's runs are what show the store covered a quiet start.
           CollectionLog is the run log itself, one dense row per run, so it keeps the row-only probe. */
        QueryWindowRelation.SystemHealthEvents => "system_health_events",
        QueryWindowRelation.DefaultTraceEvents => "default_trace_events",
        QueryWindowRelation.ServerConfig => "server_config",
        QueryWindowRelation.DatabaseConfig => "database_config",
        QueryWindowRelation.TraceFlags => "trace_flags",
        QueryWindowRelation.LongQueryCompletions => "long_query_completions",
        /* The Job History tab (#4966). job_history holds a row only when an Agent job ran, and the first collection copies the
           history msdb already holds, so a quiet start is covered by the collector's runs, not by a row near the window's start. */
        QueryWindowRelation.JobHistory => "job_history",
        /* The Lock Wait Trend (#4966) draws a rate series, so a quiet start is covered by the collector's runs. */
        QueryWindowRelation.WaitStats => "wait_stats",
        /* The Latches & Spinlocks trends (#4966): a flat zero is drawn wherever the read is empty, and the first sample of a
           class has no delta, so a collector's runs (not the oldest row) say the store covered the window's start. */
        QueryWindowRelation.LatchStats => "latch_stats",
        QueryWindowRelation.SpinlockStats => "spinlock_stats",
        /* #7005: the periodic collectors the MCP trends read; a run in the window shows the store covered it. */
        QueryWindowRelation.CpuUtilization => "cpu_utilization",
        QueryWindowRelation.CpuScheduler => "cpu_scheduler_stats",
        QueryWindowRelation.MemoryStats => "memory_stats",
        QueryWindowRelation.MemoryGrantStats => "memory_grant_stats",
        QueryWindowRelation.FileIoStats => "file_io_stats",
        QueryWindowRelation.TempDbStats => "tempdb_stats",
        QueryWindowRelation.PerfmonStats => "perfmon_stats",
        QueryWindowRelation.PlanCacheStats => "plan_cache_stats",
        QueryWindowRelation.AttentionEvents => "attention",
        _ => null
    };

    /// <summary>
    /// The time column of a relation's view that the probe compares against the window (#4966), the column the surface's grid filters on,
    /// so a banner never names a time later than the earliest row its grid shows. <c>collection_time</c> for most relations,
    /// <c>capture_time</c> for the three config snapshots (<c>ICollectorSchemaInfo.PrefixTimeColumnName</c>), <c>event_time</c> for the
    /// event relations (#4989), <c>deadlock_time</c> for Deadlocks and <c>sample_time</c> for Memory Pressure Events. These are the XE
    /// <c>@timestamp</c> and UTC, so <see cref="QueryWindowRelationTimeIsServerLocal"/> stays false for them. A server's first run can store events
    /// older than itself (the Default Trace holds days, system_health reads back
    /// <see cref="PerformanceMonitor.Collectors.CollectorContext.EventFallbackWindow"/>), so reading <c>collection_time</c> there would name the run above
    /// older rows. Long Queries stays on <c>collection_time</c> and its grid notice also considers the oldest completion shown
    /// (<c>ServerTab.EarlierOfFloorAndRowShown</c>). The Default Trace's <c>event_time</c> is the server's wall clock as stored, so the probe converts it
    /// as its grid does (#4989). The archive purges these tables by <c>collection_time</c>. A closed map, so nothing a caller passes reaches the
    /// probe's SQL. The collector's runs in <c>v_collection_log</c> always read <c>collection_time</c>, UTC.
    /// </summary>
    internal static string QueryWindowRelationTimeColumn(QueryWindowRelation relation) => relation switch
    {
        QueryWindowRelation.ServerConfig or QueryWindowRelation.DatabaseConfig or QueryWindowRelation.TraceFlags => "capture_time",
        QueryWindowRelation.SystemHealthEvents or QueryWindowRelation.DefaultTraceEvents or QueryWindowRelation.BlockedProcessReports => "event_time",
        QueryWindowRelation.Deadlocks => "deadlock_time",
        QueryWindowRelation.MemoryPressureEvents => "sample_time",
        _ => "collection_time"
    };

    /// <summary>
    /// The second relation whose coverage also feeds a grid (#4966), or null. Only the Blocked Process Reports grid has one: it lists the XE
    /// collector's reports and the always-on DMV blocking snapshots (<see cref="GetRecentBlockedProcessReportsAsync"/>), which stand in
    /// where no blocked process threshold is set. The probe answers the earlier of the two coverages (<see cref="EarlierCoverageFloor"/>),
    /// as the Darling viewer's grid does. A closed map, so nothing a caller passes reaches the probe's SQL.
    /// </summary>
    internal static QueryWindowRelation? QueryWindowRelationAlsoCoveredBy(QueryWindowRelation relation) =>
        relation == QueryWindowRelation.BlockedProcessReports ? QueryWindowRelation.DmvBlockingSnapshots : null;

    /// <summary>The earlier of two probe answers, a null (nothing to report in the window) giving way to the other; null when both are.</summary>
    internal static DateTime? EarlierCoverageFloor(DateTime? first, DateTime? second) =>
        first is DateTime a && second is DateTime b ? (a <= b ? a : b) : first ?? second;

    /// <summary>The later of two probe answers, a null (nothing to report in the window) giving way to the other; null when both are. For separate series read in one answer, where the later start is the one a reader could mistake for "none happened".</summary>
    internal static DateTime? LaterCoverageFloor(DateTime? first, DateTime? second) =>
        first is DateTime a && second is DateTime b ? (a >= b ? a : b) : first ?? second;

    /// <summary>
    /// Whether the relation's time column (<see cref="QueryWindowRelationTimeColumn"/>) holds the monitored server's LOCAL wall-clock time
    /// instead of UTC (#4989). Only the Default Trace does: <c>ft.StartTime</c> is stored as the trace wrote it, and
    /// <see cref="GetDefaultTraceEventsAsync"/> converts each row to UTC through the server's clock.
    /// </summary>
    internal static bool QueryWindowRelationTimeIsServerLocal(QueryWindowRelation relation) =>
        relation == QueryWindowRelation.DefaultTraceEvents;

    /// <summary>
    /// Where this server's data starts for the requested window. NULL when the server holds no row after <paramref name="startUtc"/> and at
    /// or before <paramref name="endUtc"/> (for the coverage relations, no row and no logged run of the collector). <paramref name="startUtc"/>
    /// when the server also holds a row at or before the window's start (the window was served whole). Otherwise the first row inside the window
    /// (the data starts late). One probe shared by every Queries-tab grid, the banners and every MCP tool that reads a
    /// <see cref="QueryWindowRelation"/>, so the floor has one definition. Twin of Darling's <c>DarlingDataReader.GetQueryStoreWindowFloorAsync</c>
    /// (#2364) and #4953's <c>DataWindowFloor</c>: a custom range can start before the archive's oldest month
    /// (<see cref="RetentionService.ArchiveRetentionMonths"/>), and a server added mid-window has less history than the window asks for.
    /// <para>Reads the <c>v_</c> view (hot table UNION ALL the parquet archive, <see cref="Database.DuckDbInitializer.CreateArchiveViewsAsync"/>),
    /// so a row found here is a row the matching grid or tool reads.</para>
    /// <para>It is not the oldest row: an unbounded <c>MIN(collection_time)</c> reads every archived row for the server because DuckDB has no
    /// <c>(server_id, collection_time)</c> index. Callers only compare the result with the window's start
    /// (<see cref="Mcp.McpQueryTools.IsWindowTruncated"/>, <see cref="Mcp.McpQueryTools.EffectiveWindowStart"/>), so any floor at or before it is the
    /// same answer. The first row inside the window alone cannot answer it on a sparse table, where a false banner would rise.</para>
    /// <para>Active Queries, Current Waits, Plan Corrections, Memory Pressure Events and Procedure Stats read coverage, not rows (#5449): they
    /// hold a row only when something happened, so an idle server has no row near the window's start though the store covered it. A run in
    /// <c>v_collection_log</c> proves the collector was collecting, and the log shares the table's archive horizon
    /// (<see cref="RetentionService.ArchiveRetentionMonths"/>). The answer is NULL for no row and no run, the window's start when a row or run
    /// sits at or before it, else the earlier first row or run inside the window.</para>
    /// <para>Two steps: the first is bounded on both sides so DuckDB's zone maps prune row groups and files outside the window. It ends the probe
    /// when the window holds no row (NULL) or its first row is at the start. Only otherwise does a <c>LIMIT 1</c> query ask whether any row
    /// sits before the start.</para>
    /// <para>The Default Trace (#4989) stores its server-local time, so the probe converts through <paramref name="serverClock"/>: the server's own
    /// clock (#4766), or <see cref="ServerTimeHelper.ActiveServerClock"/> when <c>null</c>, as its grid does (<c>GetServerLocalQueryWindowFloorAsync</c>).
    /// Every UTC relation keeps the single-query path and ignores the clock.</para>
    /// <para>The Blocked Process Reports grid (#4966) takes the earlier of two collectors' answers
    /// (<see cref="QueryWindowRelationAlsoCoveredBy"/>, <see cref="EarlierCoverageFloor"/>). A tool that reads only the first collector's report XML passes
    /// <c>includeAlsoCovered: false</c>.</para>
    /// </summary>
    public async Task<DateTime?> GetQueryWindowFloorAsync(QueryWindowRelation relation, int serverId, DateTime startUtc, DateTime endUtc, ServerClock? serverClock = null, bool includeAlsoCovered = true, DateTime? rowsNotBeforeUtc = null, CancellationToken cancellationToken = default)
    {
        var own = await GetOwnQueryWindowFloorAsync(relation, serverId, startUtc, endUtc, serverClock, rowsNotBeforeUtc, cancellationToken);
        return includeAlsoCovered && QueryWindowRelationAlsoCoveredBy(relation) is QueryWindowRelation also
            ? EarlierCoverageFloor(own, await GetOwnQueryWindowFloorAsync(also, serverId, startUtc, endUtc, serverClock, rowsNotBeforeUtc, cancellationToken))
            : own;
    }

    /// <summary>One relation's own probe, which <see cref="GetQueryWindowFloorAsync"/> documents. Each call opens and releases its
    /// own connection, so the two answers of a grid fed by two collectors never nest the non-recursive read lock.</summary>
    private async Task<DateTime?> GetOwnQueryWindowFloorAsync(QueryWindowRelation relation, int serverId, DateTime startUtc, DateTime endUtc, ServerClock? serverClock, DateTime? rowsNotBeforeUtc = null, CancellationToken cancellationToken = default)
    {
        var view = QueryWindowRelationView(relation);
        using var _q = TimeQuery("GetQueryWindowFloorAsync", $"{view} window floor");
        var collector = QueryWindowRelationCollector(relation);
        var timeColumn = QueryWindowRelationTimeColumn(relation);

        /* #7256: what the table's Parquet archive holds in time, taken BEFORE this read's own lock (a lookup that waits for a
           slot or another reader's lookup must not do it while holding the non-recursive read lock). Read once per archive
           generation. Null (unknown, or a view that removes copies on a natural key) keeps the whole-view probe below. */
        var archiveTable = view.Substring(2);
        var spanGeneration = _duckDb.ArchiveViewGeneration;
        ArchiveSpan? archiveSpan = QueryWindowRelationTimeIsServerLocal(relation)
            ? null
            : await GetArchiveSpanAsync(archiveTable, timeColumn, cancellationToken);
        ArchiveSpan? logSpan = collector is null || QueryWindowRelationTimeIsServerLocal(relation)
            ? null
            : await GetArchiveSpanAsync("collection_log", "collection_time", cancellationToken);

        /* #5371: a token (the Collection Health pass's) reaches the lock wait, the open and the two statements of the generic
           path below; a caller that passes none keeps the original uninterruptible read. */
        using var connection = await OpenConnectionAsync(timer: null, cancellationToken);

        /* The span was taken before the lock wait. An archive-and-reset or an export that ran during the wait moved older rows to
           Parquet and bumped the generation inside its write lock, so the span is stale and the view probe below must run. The
           read lock is held here, so this check is exact. */
        if (_duckDb.ArchiveViewGeneration != spanGeneration)
        {
            archiveSpan = null;
            logSpan = null;
        }

        /* #7256: the first query asks for rows inside [start, end]. When the archive holds nothing at or after the start, only the
           hot table can hold them, so it reads that alone and never opens an archive file (the view opens every one, however
           narrow the window). The span is exact here: the generation was checked under this connection's read lock. */
        var windowRelation = ArchiveHoldsNothingFrom(archiveSpan, startUtc) ? archiveTable : view;
        var windowLogRelation = ArchiveHoldsNothingFrom(logSpan, startUtc) ? "collection_log" : "v_collection_log";

        /* #4989: a time column that holds the server's wall clock (the Default Trace) goes through the clock, the way the
           grid reads it. Every UTC relation keeps the single-query path below. */
        if (QueryWindowRelationTimeIsServerLocal(relation))
        {
            return await GetServerLocalQueryWindowFloorAsync(
                connection, view, timeColumn, collector, serverId, startUtc, endUtc, serverClock ?? ServerTimeHelper.ActiveServerClock);
        }

        /* #6180: the rows' own first time can be bounded below (rowsNotBeforeUtc). A page whose size cut left its oldest rows off
           reads the store without them: the collector's runs, and any row before the start, still prove coverage, and the first
           row counted inside the window is no older than the bound (the newest row the page serves), so the caller's own floor
           (the oldest row it serves, EarlierCoverageFloor) is what a left-out row can no longer pull earlier. */
        var rowsFloorInline = rowsNotBeforeUtc is null ? "" : $" AND {timeColumn} >= $4";
        DateTime? firstInWindow;
        using (var windowCommand = connection.CreateCommand())
        {
            /* Coverage relations take the earlier of the first row and the collector's first run in the window.
               LEAST skips a NULL, so either one alone answers. */
            windowCommand.CommandText = collector is null
                ? $@"
SELECT MIN({timeColumn})
FROM {windowRelation}
WHERE server_id = $1
AND   {timeColumn} > $2
AND   {timeColumn} <= $3{rowsFloorInline}"
                : $@"
SELECT LEAST(
    (SELECT MIN({timeColumn}) FROM {windowRelation} WHERE server_id = $1 AND {timeColumn} > $2 AND {timeColumn} <= $3{rowsFloorInline}),
    (SELECT MIN(collection_time) FROM {windowLogRelation} WHERE server_id = $1 AND collector_name = '{collector}' AND collection_time > $2 AND collection_time <= $3))";
            windowCommand.Parameters.Add(new DuckDBParameter { Value = serverId });
            windowCommand.Parameters.Add(new DuckDBParameter { Value = startUtc });
            windowCommand.Parameters.Add(new DuckDBParameter { Value = endUtc });
            if (rowsNotBeforeUtc is DateTime rowsFloor)
            {
                windowCommand.Parameters.Add(new DuckDBParameter { Value = rowsFloor });
            }
            firstInWindow = await windowCommand.ExecuteScalarAsync(cancellationToken) is DateTime first ? first : null;
        }

        if (firstInWindow is not DateTime firstRow || firstRow <= startUtc)
        {
            return firstInWindow;
        }

        /* #7256: the older-row probe asks the hot table first and stops at its first row at or before the start, so a server whose
           hot table holds one never reads the archive. The view, which opens every archive file, is read when the archive's cached
           span reaches back to the window start or is unknown. That span covers every server in the archive, so the view is
           skipped only when the whole archive holds nothing at or before the start. A server with no such row of its own still
           reads the view when another server's archived rows are that old. The answer is the same either way: a row at or before
           the start exists in the view exactly when it exists in the hot table or in the archive. A row exactly at the start is
           outside the window (start exclusive) and proves the window was served from its start. */
        if (archiveSpan is not null)
        {
            if (await HasRowAtOrBeforeAsync(connection, archiveTable, timeColumn, serverId, startUtc, cancellationToken))
            {
                return startUtc;
            }
        }

        if (archiveSpan is null || (archiveSpan.Value.Oldest is DateTime archiveOldest && archiveOldest <= startUtc))
        {
            if (await HasRowAtOrBeforeAsync(connection, view, timeColumn, serverId, startUtc, cancellationToken))
            {
                return startUtc;
            }
        }

        if (collector is null)
        {
            return firstRow;
        }

        /* No row at or before the start: a run of the collector at or before it still proves the window is covered. */
        return await HasCollectorRunAtOrBeforeAsync(connection, collector, serverId, startUtc) ? startUtc : firstRow;
    }

    /// <summary>Whether <paramref name="relation"/> (a table or a <c>v_</c> view) holds a row of the server at or before <paramref name="startUtc"/>.
    /// It stops at the first one.</summary>
    private static async Task<bool> HasRowAtOrBeforeAsync(
        LockedConnection connection, string relation, string timeColumn, int serverId, DateTime startUtc, CancellationToken cancellationToken)
    {
        using var olderCommand = connection.CreateCommand();
        olderCommand.CommandText = $@"
SELECT 1
FROM {relation}
WHERE server_id = $1
AND   {timeColumn} <= $2
LIMIT 1";
        olderCommand.Parameters.Add(new DuckDBParameter { Value = serverId });
        olderCommand.Parameters.Add(new DuckDBParameter { Value = startUtc });
        return await olderCommand.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>Whether the collector's runs in <c>v_collection_log</c> (<c>collection_time</c>, UTC) include one at or before
    /// <paramref name="startUtc"/>.</summary>
    private static async Task<bool> HasCollectorRunAtOrBeforeAsync(LockedConnection connection, string collector, int serverId, DateTime startUtc)
    {
        using var olderRunCommand = connection.CreateCommand();
        olderRunCommand.CommandText = $@"
SELECT 1
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = '{collector}'
AND   collection_time <= $2
LIMIT 1";
        olderRunCommand.Parameters.Add(new DuckDBParameter { Value = serverId });
        olderRunCommand.Parameters.Add(new DuckDBParameter { Value = startUtc });
        return await olderRunCommand.ExecuteScalarAsync() is not null;
    }

    /// <summary>
    /// <see cref="GetQueryWindowFloorAsync"/> for a relation whose time column is the monitored server's wall clock (#4989, the Default
    /// Trace's <c>event_time</c>). It answers what the UTC path answers from the rows the grid shows (<see cref="GetDefaultTraceEventsAsync"/>).
    /// <list type="number">
    /// <item>The candidate rows are read over the grid's pre-filter: the server-local bounds of the UTC window, an hour wider on each side to
    /// cover a daylight-saving change. Each row is converted to UTC through <paramref name="clock"/> at the offset of the row's own date (#4766),
    /// giving the earliest row in (<paramref name="startUtc"/>, <paramref name="endUtc"/>] and whether a row sits at or before the start.</item>
    /// <item>The collector's runs in <c>v_collection_log</c> are UTC and not converted: the earlier of the first run and the first row is taken in C#.</item>
    /// <item>When that first time is after the start, the server holds an older row if the scan found one converting to at or before the start, or any
    /// row sits below the pre-filter's lower bound. Then an older run of the collector counts, as on the UTC path.</item>
    /// </list>
    /// </summary>
    private static async Task<DateTime?> GetServerLocalQueryWindowFloorAsync(
        LockedConnection connection, string view, string timeColumn, string? collector, int serverId,
        DateTime startUtc, DateTime endUtc, ServerClock clock)
    {
        /* The grid's pre-filter, bound for bound (GetDefaultTraceEventsAsync). */
        var padStart = clock.ToServerLocal(startUtc).AddHours(-1);
        var padEnd = clock.ToServerLocal(endUtc).AddHours(1);

        DateTime? firstRow = null;
        var olderRowInPad = false;
        using (var rowsCommand = connection.CreateCommand())
        {
            rowsCommand.CommandText = $@"
SELECT {timeColumn}
FROM {view}
WHERE server_id = $1
AND   {timeColumn} >= $2
AND   {timeColumn} <= $3";
            rowsCommand.Parameters.Add(new DuckDBParameter { Value = serverId });
            rowsCommand.Parameters.Add(new DuckDBParameter { Value = padStart });
            rowsCommand.Parameters.Add(new DuckDBParameter { Value = padEnd });
            using var reader = await rowsCommand.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var eventUtc = clock.ToUtc(reader.GetDateTime(0));
                if (eventUtc <= startUtc)
                {
                    olderRowInPad = true;
                }
                else if (eventUtc <= endUtc && (firstRow is null || eventUtc < firstRow))
                {
                    firstRow = eventUtc;
                }
            }
        }

        DateTime? firstRun = null;
        if (collector is not null)
        {
            using var runCommand = connection.CreateCommand();
            runCommand.CommandText = $@"
SELECT MIN(collection_time)
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = '{collector}'
AND   collection_time > $2
AND   collection_time <= $3";
            runCommand.Parameters.Add(new DuckDBParameter { Value = serverId });
            runCommand.Parameters.Add(new DuckDBParameter { Value = startUtc });
            runCommand.Parameters.Add(new DuckDBParameter { Value = endUtc });
            firstRun = await runCommand.ExecuteScalarAsync() is DateTime run ? run : null;
        }

        var first = firstRow;
        if (firstRun is DateTime firstRunUtc && (first is null || firstRunUtc < first))
        {
            first = firstRunUtc;
        }

        /* As the UTC path: nothing in the window answers NULL, and a first time at the start is the answer. */
        if (first is not DateTime firstInWindow || firstInWindow <= startUtc)
        {
            return first;
        }

        if (olderRowInPad)
        {
            return startUtc;
        }

        using (var olderCommand = connection.CreateCommand())
        {
            olderCommand.CommandText = $@"
SELECT 1
FROM {view}
WHERE server_id = $1
AND   {timeColumn} < $2
LIMIT 1";
            olderCommand.Parameters.Add(new DuckDBParameter { Value = serverId });
            olderCommand.Parameters.Add(new DuckDBParameter { Value = padStart });
            if (await olderCommand.ExecuteScalarAsync() is not null)
            {
                return startUtc;
            }
        }

        return collector is not null && await HasCollectorRunAtOrBeforeAsync(connection, collector, serverId, startUtc)
            ? startUtc
            : firstInWindow;
    }
}
