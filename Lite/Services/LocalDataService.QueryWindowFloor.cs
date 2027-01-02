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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The relations a window-floor probe (<see cref="LocalDataService.GetQueryWindowFloorAsync"/>) may read. A closed
/// set, so nothing a user typed reaches the SQL. A new surface adds a member and its arm in
/// <c>QueryWindowRelationView</c>, pinned by <c>DataStartBannerTests</c>. The raw-only relations have no rollup past
/// retention (#4231). <see cref="JobHistory"/> (#4966) lists by event time but probes <c>collection_time</c>.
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
            /* A server with a good run of the relation's collector in the window counts as well as one with a row (a quiet collector stores none); the collector name is from the closed map. */
            var runs = collectorName is { } collector
                ? $" UNION SELECT server_id FROM {(hot ? "collection_log" : "v_collection_log")} WHERE collector_name = '{collector}' AND {CollectorWatchRules.GoodRunPredicateSql} AND collection_time > $1 AND collection_time <= $2{scope}"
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
    /// The collector whose <c>collection_log</c> runs prove coverage for a relation, or null for the row-only probes.
    /// A closed map, so nothing a caller passes reaches the SQL. For ProcedureStats (#5449) the floor is the earlier of
    /// the first row and first run, which share one archive horizon.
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
    /// The view's time column the probe compares (#4966): the one the surface's grid filters on, so a banner never names
    /// a time later than the grid's earliest row. Event columns (#4989) because a first run can store events older than
    /// itself. The XE times are UTC (<see cref="QueryWindowRelationTimeIsServerLocal"/> stays false). Long Queries stays
    /// on <c>collection_time</c> and its notice also considers the oldest row shown. The Default Trace's time is
    /// server-local and converted by the probe. A closed map. <c>v_collection_log</c> runs are always UTC.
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
    /// Where this server's data starts for the window: NULL when no row (or, for coverage relations, no run either) is in
    /// (<paramref name="startUtc"/>, <paramref name="endUtc"/>]. <paramref name="startUtc"/> when something is at or
    /// before it, else the first row inside. Twin of Darling's <c>DarlingDataReader.GetQueryStoreWindowFloorAsync</c>.
    /// <para>Reads the hot table, then the parquet archive files (<see cref="ProbeSource"/>, #12935). Not an unbounded
    /// <c>MIN</c>: DuckDB has no <c>(server_id, collection_time)</c> index, and callers only compare with the window's start.</para>
    /// <para>Some relations read coverage, not rows (#5449): they hold rows only when something happens, and a run in
    /// <c>v_collection_log</c> (same archive horizon) proves collection.</para>
    /// <para>An older row is looked for first. With one, the window only has to hold a row or run; without one, the
    /// <c>MIN</c> over the window is read.</para>
    /// <para>The Default Trace (#4989) stores server-local time, converted through <paramref name="serverClock"/>
    /// (#4766), or <see cref="ServerTimeHelper.ActiveServerClock"/> when null.</para>
    /// <para>Blocked Process Reports takes the earlier of two collectors (#4966). <c>includeAlsoCovered: false</c> is for
    /// a tool that reads only the first.</para>
    /// <para>Only a run <see cref="CollectorWatchRules.GoodRunPredicateSql"/> calls good proves collection (#14583).</para>
    /// </summary>
    public async Task<DateTime?> GetQueryWindowFloorAsync(QueryWindowRelation relation, int serverId, DateTime startUtc, DateTime endUtc, ServerClock? serverClock = null, bool includeAlsoCovered = true, DateTime? rowsNotBeforeUtc = null, CancellationToken cancellationToken = default)
    {
        var own = await GetOwnQueryWindowFloorAsync(relation, serverId, startUtc, endUtc, serverClock, rowsNotBeforeUtc, cancellationToken);
        return includeAlsoCovered && QueryWindowRelationAlsoCoveredBy(relation) is QueryWindowRelation also
            ? EarlierCoverageFloor(own, await GetOwnQueryWindowFloorAsync(also, serverId, startUtc, endUtc, serverClock, rowsNotBeforeUtc, cancellationToken))
            : own;
    }

    /// <summary>The time of one server's oldest stored row, hot or archived, or null when it has none (#13313).</summary>
    public async Task<DateTime?> GetOldestStoredRowAsync(QueryWindowRelation relation, int serverId, CancellationToken cancellationToken = default)
    {
        using var slot = await WaitForArchiveSlotAsync(timer: null, cancellationToken);
        using var connection = await OpenConnectionAsync(timer: null, cancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT MIN({QueryWindowRelationTimeColumn(relation)}) FROM {QueryWindowRelationView(relation)} WHERE server_id = $1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
    }

    /// <summary>
    /// #13313: the start a comparison names for a baseline with no rows. When its rows are gone, that is the oldest row stored after it, whatever
    /// <paramref name="windowFloor"/> says: the floor can count logged runs, which outlive the rows. Null when a row is older than the baseline's end.
    /// </summary>
    internal async Task<DateTime?> GetEmptyBaselineStartAsync(
        QueryWindowRelation relation, int serverId, WatchVerdict? verdict, DateTime baselineEnd, DateTime? windowFloor, CancellationToken cancellationToken = default)
    {
        if (verdict?.Kind != WatchKind.NotHeld)
        {
            return windowFloor;
        }

        var oldest = await GetOldestStoredRowAsync(relation, serverId, cancellationToken);
        return oldest >= baselineEnd ? oldest : null;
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
           generation. Null (unknown, or a view that removes copies on a natural key) reads the view below. */
        var archiveTable = view.Substring(2);
        var spanGeneration = _duckDb.ArchiveViewGeneration;
        ArchiveSpan? archiveSpan = QueryWindowRelationTimeIsServerLocal(relation)
            ? null
            : await GetArchiveSpanAsync(archiveTable, timeColumn, cancellationToken);
        ArchiveSpan? logSpan = collector is null || QueryWindowRelationTimeIsServerLocal(relation)
            ? null
            : await GetArchiveSpanAsync("collection_log", "collection_time", cancellationToken);

        /* #5371: a token (the Collection Health pass's) reaches the lock wait, the open and every statement of the generic
           path below; a caller that passes none reads in the refresh pass's scope (#11847). */
        using var connection = await OpenConnectionAsync(timer: null, cancellationToken);

        /* The span was taken before the lock wait. An archive-and-reset or an export that ran during the wait moved older rows to
           Parquet and bumped the generation inside its write lock, so the span is stale and the view probe below must run. The
           read lock is held here, so this check is exact. */
        if (_duckDb.ArchiveViewGeneration != spanGeneration)
        {
            archiveSpan = null;
            logSpan = null;
        }

        /* #4989: a time column that holds the server's wall clock (the Default Trace) goes through the clock, the way the
           grid reads it. Every UTC relation takes the path below. */
        if (QueryWindowRelationTimeIsServerLocal(relation))
        {
            return await GetServerLocalQueryWindowFloorAsync(
                connection, view, timeColumn, collector, serverId, startUtc, endUtc, serverClock ?? ServerTimeHelper.ActiveServerClock);
        }

        var rows = ProbeSource.For(_duckDb, archiveTable, timeColumn, view, archiveSpan, "");
        var runs = collector is null
            ? (ProbeSource?)null
            : ProbeSource.For(_duckDb, "collection_log", "collection_time", "v_collection_log", logSpan, $" AND collector_name = '{collector}' AND {CollectorWatchRules.GoodRunPredicateSql}");

        /* #6180: the rows' own first time can be bounded below (rowsNotBeforeUtc). A page whose size cut left its oldest rows off
           reads the store without them: the collector's runs, and any row before the start, still prove coverage, and the first
           row counted inside the window is no older than the bound (the newest row the page serves), so the caller's own floor
           (the oldest row it serves, EarlierCoverageFloor) is what a left-out row can no longer pull earlier. */
        var rowsFloorInline = rowsNotBeforeUtc is null ? "" : $" AND {timeColumn} >= $4";
        object[] inWindow = [serverId, startUtc, endUtc];
        object[] rowsInWindow = rowsNotBeforeUtc is DateTime rowsFloor ? [.. inWindow, rowsFloor] : inWindow;
        const string runsInWindow = " AND collection_time > $2 AND collection_time <= $3";
        var rowsWindowWhere = $" AND {timeColumn} > $2 AND {timeColumn} <= $3{rowsFloorInline}";

        /* #12935: the older row comes first, hot tables before archives. When one exists the window only has to hold something,
           and no minimum is read. A window that holds nothing has no floor, so no archive is searched for an older row then. */
        object[] older = [serverId, startUtc];
        var olderRows = $" AND {timeColumn} <= $2";
        const string olderRuns = " AND collection_time <= $2";
        var hotIsOlder = await rows.HotHasAsync(connection, olderRows, older, cancellationToken)
            || (runs is ProbeSource hotRuns && await hotRuns.HotHasAsync(connection, olderRuns, older, cancellationToken));
        var rowsCanBeOlder = rows.ArchiveCanHoldAtOrBefore(startUtc);
        var runsCanBeOlder = runs is ProbeSource archivedLog && archivedLog.ArchiveCanHoldAtOrBefore(startUtc);
        if (hotIsOlder || rowsCanBeOlder || runsCanBeOlder)
        {
            /* A row exactly at the start is outside the window (start exclusive) and proves the window was served from its start. */
            var holds = await rows.HotHasAsync(connection, rowsWindowWhere, rowsInWindow, cancellationToken)
                || (runs is ProbeSource windowRuns && await windowRuns.HotHasAsync(connection, runsInWindow, inWindow, cancellationToken))
                || (!ArchiveHoldsNothingFrom(rows.Span, startUtc) && await rows.ArchiveHasAsync(connection, rowsWindowWhere, rowsInWindow, cancellationToken))
                || (runs is ProbeSource archivedRuns && !ArchiveHoldsNothingFrom(archivedRuns.Span, startUtc)
                    && await archivedRuns.ArchiveHasAsync(connection, runsInWindow, inWindow, cancellationToken));
            if (!holds)
            {
                return null;
            }

            if (hotIsOlder
                || (rowsCanBeOlder && await rows.ArchiveHasAsync(connection, olderRows, older, cancellationToken))
                || (runsCanBeOlder && runs is ProbeSource oldRuns && await oldRuns.ArchiveHasAsync(connection, olderRuns, older, cancellationToken)))
            {
                return startUtc;
            }
        }

        /* Nothing at or before the start: the first time in the window. Coverage relations take the earlier of the first row and
           the collector's first run. */
        var first = await rows.MinAsync(connection, startUtc, rowsWindowWhere, rowsInWindow, cancellationToken);
        return runs is ProbeSource log
            ? EarlierCoverageFloor(first, await log.MinAsync(connection, startUtc, runsInWindow, inWindow, cancellationToken))
            : first;
    }

    /// <summary>
    /// One relation the floor probe reads (#12935). With a known <see cref="Span"/> the hot table and the archive files are read
    /// apart, the files without <c>union_by_name</c> (which reads every footer before the first row), and over the view when that
    /// fails. An unknown span reads the view only.
    /// </summary>
    private sealed record ProbeSource(string Hot, string TimeColumn, string View, ArchiveSpan? Span, string? Files, string Scope)
    {
        public static ProbeSource For(DuckDbInitializer duckDb, string hot, string timeColumn, string view, ArchiveSpan? span, string scope)
        {
            var globs = span is null ? [] : duckDb.ArchiveParquetGlobs(hot);
            var files = globs.Count == 0 ? null : $"read_parquet({DuckDbInitializer.ParquetSourceSql(globs)})";
            /* Unknown too: a known span with no files to name (they left since), and a view that does not read all of them. */
            if ((files is null && span is ArchiveSpan s && s.Newest is not null) || (span is not null && !duckDb.ArchiveViewReads(hot, globs)))
            {
                span = null;
            }

            return new ProbeSource(hot, timeColumn, view, span, files, scope);
        }

        public bool ArchiveCanHoldAtOrBefore(DateTime startUtc) =>
            Span is null || (Span.Value.Oldest is DateTime oldest && oldest <= startUtc);

        public async Task<bool> HotHasAsync(LockedConnection connection, string where, object[] values, CancellationToken cancellationToken) =>
            Span is not null && await ReadAsync(connection, Exists(Hot, where), values, cancellationToken) is not null;

        public async Task<bool> ArchiveHasAsync(LockedConnection connection, string where, object[] values, CancellationToken cancellationToken) =>
            await ReadArchiveAsync(connection, relation => Exists(relation, where), values, cancellationToken) is not null;

        public async Task<DateTime?> MinAsync(
            LockedConnection connection, DateTime startUtc, string where, object[] values, CancellationToken cancellationToken)
        {
            var hot = Span is null ? null : await ReadAsync(connection, Min(Hot, where), values, cancellationToken) as DateTime?;
            var archived = ArchiveHoldsNothingFrom(Span, startUtc)
                ? null
                : await ReadArchiveAsync(connection, relation => Min(relation, where), values, cancellationToken) as DateTime?;
            return EarlierCoverageFloor(hot, archived);
        }

        private string Exists(string relation, string where) => $"SELECT 1 FROM {relation} WHERE server_id = $1{Scope}{where} LIMIT 1";

        private string Min(string relation, string where) => $"SELECT MIN({TimeColumn}) FROM {relation} WHERE server_id = $1{Scope}{where}";

        private async Task<object?> ReadArchiveAsync(
            LockedConnection connection, Func<string, string> sql, object[] values, CancellationToken cancellationToken)
        {
            if (Span is not null && Files is not null)
            {
                try
                {
                    return await ReadAsync(connection, sql(Files), values, cancellationToken);
                }
                /* A cancelled scope ends the probe too: a caller that passes no token reads in it (#11847). */
                catch (Exception ex) when (!ReadScope.Effective(cancellationToken).IsCancellationRequested)
                {
                    AppLogger.Warn("DataStart", $"Could not read the {Hot} archive files ({ex.GetType().Name}: {ex.Message}); reading the archive view instead");
                }
            }

            return await ReadAsync(connection, sql(View), values, cancellationToken);
        }

        /// <summary>The first column of the first row, or null for no row or a SQL NULL.</summary>
        private static async Task<object?> ReadAsync(LockedConnection connection, string sql, object[] values, CancellationToken cancellationToken)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            foreach (var value in values)
            {
                command.Parameters.Add(new DuckDBParameter { Value = value });
            }

            /* DuckDB loses an interrupt that comes before the statement starts. */
            ReadScope.Effective(cancellationToken).ThrowIfCancellationRequested();
            var result = await command.ExecuteScalarAsync(cancellationToken);
            return result is DBNull ? null : result;
        }
    }

    /// <summary>Whether the collector's good runs in <c>v_collection_log</c> (<c>collection_time</c>, UTC) include one at or before
    /// <paramref name="startUtc"/>.</summary>
    private static async Task<bool> HasCollectorRunAtOrBeforeAsync(LockedConnection connection, string collector, int serverId, DateTime startUtc)
    {
        using var olderRunCommand = connection.CreateCommand();
        olderRunCommand.CommandText = $@"
SELECT 1
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = '{collector}'
AND   {CollectorWatchRules.GoodRunPredicateSql}
AND   collection_time <= $2
LIMIT 1";
        olderRunCommand.Parameters.Add(new DuckDBParameter { Value = serverId });
        olderRunCommand.Parameters.Add(new DuckDBParameter { Value = startUtc });
        return await olderRunCommand.ExecuteScalarAsync() is not null;
    }

    /// <summary>
    /// <see cref="GetQueryWindowFloorAsync"/> for a time column in server wall clock (#4989). Candidate rows are read over
    /// the grid's pre-filter, an hour wider each side for daylight saving, and converted at each row's own offset
    /// (#4766). Collector runs are already UTC. An older row is one converting to at or before the start, or any row
    /// below the pre-filter.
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
AND   {CollectorWatchRules.GoodRunPredicateSql}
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
