/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The newest stored capture: its time, null when none passes the filter on the monitor's own statements, and the rows to show.</summary>
public sealed record LatestSnapshotRead(DateTime? BatchTime, List<ViewerQuerySnapshotRow> Rows)
{
    /// <summary>True when captures are stored, and each holds only the monitor's own statements while those are left out (#13682).</summary>
    public bool OnlyMonitorCaptures { get; init; }
}

/// <summary>
/// One Active-Queries snapshot row, the viewer copy of Lite's <c>QuerySnapshotRow</c>, plus the #1286 triage columns.
/// <see cref="CollectionTime"/> is naive UTC. <see cref="QueryPlan"/> / <see cref="LiveQueryPlan"/> are set only on the live path:
/// a stored row fetches on click via <see cref="ViewerDataService.GetQuerySnapshotPlanXmlAsync"/> (#4239).
/// </summary>
public sealed class ViewerQuerySnapshotRow
{
    public int SessionId { get; set; }
    public string DatabaseName { get; set; } = "";
    public string ElapsedTimeFormatted { get; set; } = "";
    public string QueryText { get; set; } = "";
    public string Status { get; set; } = "";
    public int BlockingSessionId { get; set; }
    public string WaitType { get; set; } = "";
    public long WaitTimeMs { get; set; }
    public string WaitResource { get; set; } = "";
    public long CpuTimeMs { get; set; }
    public long TotalElapsedTimeMs { get; set; }
    public long Reads { get; set; }
    public long Writes { get; set; }
    public long LogicalReads { get; set; }
    public double GrantedQueryMemoryGb { get; set; }
    public string TransactionIsolationLevel { get; set; } = "";
    public int Dop { get; set; }
    public int ParallelWorkerCount { get; set; }
    public DateTime CollectionTime { get; set; }
    public string? QueryPlan { get; set; }
    public string? LiveQueryPlan { get; set; }
    public string LoginName { get; set; } = "";
    public string HostName { get; set; } = "";
    public string ProgramName { get; set; } = "";
    public int OpenTransactionCount { get; set; }
    public decimal PercentComplete { get; set; }
    public string QueryHash { get; set; } = "";

    /* #1286 memory-grant / tempdb / transaction triage columns — collected into query_snapshots (verified
       present) and surfaced by Lite's WaitDrillDownWindow grid (not its leaner Active Queries grid). The
       Darling WaitDrillDownWindow mirrors that grid, so these bind there. */
    public double RequestedMemoryMb { get; set; }
    public double UsedMemoryMb { get; set; }
    public double MaxUsedMemoryMb { get; set; }
    public double TempdbCurrentMb { get; set; }
    public double TempdbAllocationsMb { get; set; }
    public double TranLogUsedMb { get; set; }
    public DateTime? TranStartTime { get; set; }
    public int RequestId { get; set; }

    /* Chain-view metadata (Wait Stats "Show Queries With This Wait" drill-down, LCK_M_* chain branch):
       set only when WaitDrillDownWindow walks blocking chains — the transitive blocked-session count and
       the "Head SPID X blocking N session(s)" path. Default 0 / empty for every other read. Mirrors Lite's
       QuerySnapshotRow.BlockedSessionCount / ChainBlockingPath. */
    public int BlockedSessionCount { get; set; }
    public string ChainBlockingPath { get; set; } = "";

    public bool HasQueryPlan { get; set; }
    public bool HasLiveQueryPlan { get; set; }
    public string CollectionTimeLocal =>
        CollectionTime == DateTime.MinValue ? "" : ViewerTimeHelper.FormatForDisplay(CollectionTime, "yyyy-MM-dd HH:mm:ss");

    /// <summary>The transaction begin time, empty when the request has no open transaction.
    /// <c>transaction_begin_time</c> is a SQL Server local wall-clock time, not naive UTC, so it converts via
    /// <see cref="ViewerDataService.FormatServerClock"/> like the other dm_exec_* times, not through <c>ForDisplay</c>
    /// (Lite's <c>ServerTimeHelper.FormatServerTime</c> takes naive UTC and would be wrong here in either SKU).</summary>
    public string TranStartTimeLocal => ViewerDataService.FormatServerClock(TranStartTime);
}

public sealed partial class ViewerDataService
{
    /* The Active-Queries column list Lite's GetLatestQuerySnapshotsAsync selects (Blocking.cs:131),
       shared by the window read and the latest-batch read so both materialize the same row shape. */
    private const string QuerySnapshotColumns = """
            session_id,
            database_name,
            elapsed_time_formatted,
            query_text,
            status,
            blocking_session_id,
            wait_type,
            wait_time_ms,
            wait_resource,
            cpu_time_ms,
            total_elapsed_time_ms,
            reads,
            writes,
            logical_reads,
            granted_query_memory_gb,
            transaction_isolation_level,
            dop,
            parallel_worker_count,
            query_plan IS NOT NULL AS has_query_plan,
            live_query_plan IS NOT NULL AS has_live_query_plan,
            collection_time,
            login_name,
            host_name,
            program_name,
            open_transaction_count,
            percent_complete,
            query_hash,
            requested_memory_mb,
            used_memory_mb,
            max_used_memory_mb,
            tempdb_current_mb,
            tempdb_allocations_mb,
            tran_log_used_mb,
            tran_start_time,
            request_id
        """;

    /// <summary>The Active-Queries grid cap (#4239) — the newest this many rows of the matched window, so a
    /// wide window with a busy server can't pull an unbounded amount of plan-bearing data into the viewer.</summary>
    private const int MaxLatestQuerySnapshotRows = 1000;

    /// <summary>
    /// The rows of the Active-Queries grid population: window $1/$2/$3, database filter $4, include-monitor switch $5, and the
    /// <c>WAITFOR</c> trim over the head blockers (<c>heads</c> in <see cref="LatestQuerySnapshotsSql"/>). The count, the page and the scan of the page's
    /// wide columns all take their rows through this one text, so they agree on the population. A head blocker is a membership test on the narrow
    /// <c>heads</c> keys, not a join, so the planner cannot hash or sort the window's wide rows to join them.
    /// </summary>
    private static readonly string QuerySnapshotPopulation = $"""
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($4::text[] IS NULL OR database_name = ANY($4))
        AND   ($5::boolean OR {PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramNamePredicate})
        AND   (query_text IS NULL OR query_text NOT LIKE 'WAITFOR%' OR (collection_time, session_id, {SnapshotSessionScope.Of("")}) IN (SELECT head_time, head_session, head_scope FROM heads))
        """;

    /// <summary>
    /// The Active-Queries grid read (Lite's <c>GetLatestQuerySnapshotsAsync</c>), the only snapshot read that caps, at the newest
    /// <see cref="MaxLatestQuerySnapshotRows"/> (#4239). <c>session_id, request_id</c> break ties so the cap is deterministic.
    /// $1 server_id, $2 window start, $3 window end (naive UTC). A <c>WAITFOR</c> row stays when another row of the SAME capture
    /// names it as its blocker (a head blocker with an open transaction). Same capture, not same window: session ids are reused.
    /// <para>The count (<c>total_count</c>, pre-cap) is its own aggregate and the page sorts narrow keys only: a window aggregate over
    /// the wide rows spills past <c>temp_file_limit</c>. The page's keys are an <c>InitPlan</c> array with a lower time bound, which
    /// keeps chunk exclusion and the <c>collection_time</c> index. A per-row lookup would decompress a batch per probe. The tail
    /// <c>LIMIT</c> repeats the cap because rows can share a <c>collection_id</c>. A window with no row returns no row.</para>
    /// </summary>
    public static readonly string LatestQuerySnapshotsSql = QuerySnapshotPageSql("collection_time DESC, cpu_time_ms DESC, session_id, request_id");

    /// <summary><see cref="LatestQuerySnapshotsSql"/> cut by the wait drill-down's figure instead of by time (#13459).</summary>
    internal static string RankedQuerySnapshotsSql(string sortProperty) => QuerySnapshotPageSql(
        $"{PerformanceMonitor.Common.WaitDrillDownHelper.SortColumn(sortProperty)} DESC NULLS LAST, collection_time DESC, session_id, request_id");

    private static string QuerySnapshotPageSql(string order) => $"""
        WITH heads AS (
            SELECT DISTINCT collection_time AS head_time, blocking_session_id AS head_session, {SnapshotSessionScope.Of("")} AS head_scope
            FROM query_snapshots
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   blocking_session_id > 0
            AND   blocking_session_id <> session_id
        ),
        matched_count AS (
            SELECT COUNT(*) AS total_count
            {QuerySnapshotPopulation}
        ),
        page AS MATERIALIZED (
            SELECT collection_time, collection_id
            {QuerySnapshotPopulation}
            ORDER BY {order}
            LIMIT {MaxLatestQuerySnapshotRows}
        )
        SELECT
        {QuerySnapshotColumns},
            (SELECT total_count FROM matched_count) AS total_count
        {QuerySnapshotPopulation}
        AND   collection_time >= (SELECT min(collection_time) FROM page)
        AND   collection_id = ANY (ARRAY(SELECT collection_id FROM page))
        ORDER BY {order}
        LIMIT {MaxLatestQuerySnapshotRows}
        """;

    /// <summary>The time of the newest capture $3 lets through.</summary>
    private static readonly string NewestCaptureTime = $"""
        SELECT MAX(collection_time) FROM query_snapshots WHERE server_id = $1
                                 AND ($3::boolean OR {PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramNamePredicate})
        """;

    /// <summary>The rows <see cref="LatestQuerySnapshotBatchSql"/> shows, the filter it shares with <see cref="EmptySnapshotBatchSql"/>.</summary>
    private static string LatestBatchRows(string newestTime) => $"""
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time = ({newestTime})
        AND   ($2::text[] IS NULL OR database_name = ANY($2))
        AND   ($3::boolean OR {PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramNamePredicate})
        AND   (query_text IS NULL OR query_text NOT LIKE 'WAITFOR%' OR EXISTS (
                  SELECT 1
                  FROM query_snapshots AS b
                  WHERE b.server_id = query_snapshots.server_id
                  AND   b.collection_time = query_snapshots.collection_time
                  AND   b.blocking_session_id = query_snapshots.session_id
                  AND   {SnapshotSessionScope.Of("b.")} = {SnapshotSessionScope.Of("query_snapshots.")}
                  AND   b.session_id <> b.blocking_session_id))
        """;

    /// <summary>
    /// The "Latest Snapshot" read: the newest STORED capture only (the viewer never queries the live server).
    /// $1 server_id, $2 database filter, $3 include the monitor's statements. The MAX(collection_time) anchor applies $3 too (#7573),
    /// so a capture holding only the monitor's statements is skipped. <c>WAITFOR</c> head blockers stay, as in
    /// <see cref="LatestQuerySnapshotsSql"/>.
    /// </summary>
    public static readonly string LatestQuerySnapshotBatchSql = $"""
        SELECT
        {QuerySnapshotColumns}
        {LatestBatchRows(NewestCaptureTime)}
        ORDER BY cpu_time_ms DESC
        """;

    /// <summary>
    /// Why <see cref="LatestQuerySnapshotBatchSql"/> had no row (#13682), with its parameters: the newest capture $3 lets through, whether
    /// that capture has a row to show after all (stored since), and whether the server has any capture.
    /// </summary>
    internal static readonly string EmptySnapshotBatchSql = $"""
        WITH newest (captured) AS MATERIALIZED ({NewestCaptureTime})
        SELECT
            (SELECT captured FROM newest),
            EXISTS (SELECT 1 {LatestBatchRows("SELECT captured FROM newest")}),
            EXISTS (SELECT 1 FROM query_snapshots WHERE server_id = $1)
        """;

    /// <summary>
    /// The log note of the run that wrote the capture at $2 on server $1 (#13682). A log row is stamped when its run ends, and the runs of
    /// one server never overlap, so the writer is the first run logged from $2 on, unless another capture lies between the two. The
    /// row count has to agree as well: a run whose log row was lost leaves the next run in first place.
    /// </summary>
    internal const string SnapshotRunNoteSql = """
        SELECT run.error_message
        FROM (SELECT collection_time, rows_collected, error_message
              FROM collection_log
              WHERE server_id = $1
              AND   collector_name = 'query_snapshots'
              AND   collection_time >= $2
              AND   collection_time <= $2 + INTERVAL '1 hour'
              ORDER BY collection_time
              LIMIT 1) AS run
        WHERE run.error_message IS NOT NULL
        AND   run.rows_collected = (SELECT COUNT(*) FROM query_snapshots WHERE server_id = $1 AND collection_time = $2)
        AND   NOT EXISTS (SELECT 1 FROM query_snapshots WHERE server_id = $1 AND collection_time > $2 AND collection_time <= run.collection_time)
        """;

    /// <summary>Active-Queries grid rows over [<paramref name="startUtc"/>, <paramref name="endUtc"/>], newest
    /// <see cref="MaxLatestQuerySnapshotRows"/> only. TotalCount is the full window's pre-cap match count, so
    /// the caller can show a "showing newest N of total" note when the window holds more than the cap.</summary>
    #pragma warning disable CA1068 // #7573: includeMonitor trails the token on purpose; putting it before would shift every positional caller
    public async Task<(int TotalCount, List<ViewerQuerySnapshotRow> Rows)> GetLatestQuerySnapshotsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default, bool includeMonitor = false)
    #pragma warning restore CA1068
    {
        await using var command = _dataSource.CreateCommand(LatestQuerySnapshotsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = includeMonitor });
        return await ReadQuerySnapshotsWithTotalAsync(command, cancellationToken);
    }

    /// <summary>
    /// The wait drill-down's rows for a wait too brief to be caught (#13459): the highest <see cref="MaxLatestQuerySnapshotRows"/> of the range
    /// by <paramref name="sortProperty"/>, with the count before the cap.
    /// </summary>
    public async Task<(int TotalCount, List<ViewerQuerySnapshotRow> Rows)> GetRankedQuerySnapshotsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, string sortProperty, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(RankedQuerySnapshotsSql(sortProperty));
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(null));
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = false });
        return await ReadQuerySnapshotsWithTotalAsync(command, cancellationToken);
    }

    /// <summary>The full rows of a set of collection ids, every request of a session (#13459). $1 server_id, $2/$3 first and last snapshot, $4 ids.</summary>
    internal static readonly string QuerySnapshotsByRowKeySql = $"""
        SELECT
        {QuerySnapshotColumns}
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <= $3
        AND   collection_id = ANY ($4)
        ORDER BY collection_time DESC, cpu_time_ms DESC, session_id, request_id
        """;

    /// <summary>
    /// A lock wait's head blockers over the range (#13459), the monitor's sessions included (#7573), each stamped with its blocked count and path.
    /// A head that runs nothing has no stored row, so its row holds the session and <c>no running request</c> only.
    /// </summary>
    public async Task<(PerformanceMonitor.Common.WaitDrillDownHelper.BlockingChainRead Chains, List<ViewerQuerySnapshotRow> Heads)> GetHeadBlockersAsync(
        int serverId, string waitType, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var chains = await BlockingChainReader.ReadAsync(
            _dataSource, serverId, startUtc, endUtc, waitType, DatabaseFilter.All, tags: null, includeMonitor: false,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
        var heads = chains.ShownHeads;
        var (keys, first, last) = chains.ShownRows();
        var byKey = new Dictionary<(DateTime, int, string), ViewerQuerySnapshotRow>();
        if (keys.Length > 0)
        {
            await using var command = _dataSource.CreateCommand(QuerySnapshotsByRowKeySql);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            AddServerWindowParameters(command, serverId, first, last);
            command.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = keys });
            foreach (var row in await ReadQuerySnapshotsAsync(command, cancellationToken))
                byKey.TryAdd(chains.Key(row.CollectionTime, row.SessionId, row.DatabaseName), row);
        }

        var rows = new List<ViewerQuerySnapshotRow>(heads.Count);
        foreach (var head in heads)
        {
            if (!byKey.TryGetValue(chains.Key(head.CollectionTime, head.SessionId, head.DatabaseName), out var row))
                row = new ViewerQuerySnapshotRow
                {
                    CollectionTime = head.CollectionTime,
                    SessionId = head.SessionId,
                    DatabaseName = head.DatabaseName,
                    Status = head.StatusWithoutRequest,
                };
            row.BlockedSessionCount = head.BlockedSessionCount;
            row.ChainBlockingPath = head.BlockingPath;
            rows.Add(row);
        }

        return (chains, rows);
    }

    /// <summary>
    /// The "Show Queries With This Wait" drill-down read (Lite's <c>GetQuerySnapshotsByWaitTypeAsync</c>).
    /// Matches the name as given or with one trailing space, which SQL Server reports on a few waits and some stored rows keep
    /// (#4884). The column stays bare in the predicate. $1 server_id, $2 window start, $3 window end (naive UTC), $4 wait_type.
    /// </summary>
    public static readonly string QuerySnapshotsByWaitTypeSql = $"""
        SELECT
        {QuerySnapshotColumns}
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($5::text[] IS NULL OR database_name = ANY($5))
        AND   wait_type IN ($4, $4 || ' ')
        AND   {PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramNamePredicate}
        AND   (query_text IS NULL OR query_text NOT LIKE 'WAITFOR%')
        ORDER BY collection_time DESC, cpu_time_ms DESC
        """;

    /// <summary>Active-Queries snapshot rows filtered to one <paramref name="waitType"/> over the window.</summary>
    public async Task<List<ViewerQuerySnapshotRow>> GetQuerySnapshotsByWaitTypeAsync(
        int serverId, string waitType, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(QuerySnapshotsByWaitTypeSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = waitType });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        return await ReadQuerySnapshotsAsync(command, cancellationToken);
    }

    /// <summary>
    /// The newest stored snapshot batch (rows at MAX(collection_time)) plus its time, for the "Latest Snapshot" button. The time is there
    /// without rows too (#13682), and null only when no capture passes <paramref name="includeMonitor"/>.
    /// </summary>
    #pragma warning disable CA1068 // #7573: includeMonitor trails the token on purpose; putting it before would shift every positional caller
    public async Task<LatestSnapshotRead> GetLatestQuerySnapshotBatchAsync(
        int serverId, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default, bool includeMonitor = false)
    #pragma warning restore CA1068
    {
        while (true)
        {
            await using var command = LatestBatchCommand(LatestQuerySnapshotBatchSql, serverId, databaseNames, includeMonitor);
            var rows = await ReadQuerySnapshotsAsync(command, cancellationToken);
            if (rows.Count > 0)
            {
                return new LatestSnapshotRead(rows[0].CollectionTime, rows);
            }

            await using var emptyCommand = LatestBatchCommand(EmptySnapshotBatchSql, serverId, databaseNames, includeMonitor);
            var token = ViewerReadScope.Effective(cancellationToken);
            await using var reader = await emptyCommand.ExecuteReaderAsync(token);
            await reader.ReadAsync(token);
            /* A capture with rows to show was stored between the two statements: read it. */
            if (reader.GetBoolean(1))
            {
                continue;
            }

            DateTime? newest = reader.IsDBNull(0) ? null : reader.GetDateTime(0);
            return new LatestSnapshotRead(newest, rows) { OnlyMonitorCaptures = newest is null && reader.GetBoolean(2) };
        }
    }

    private NpgsqlCommand LatestBatchCommand(string sql, int serverId, IReadOnlyList<string>? databaseNames, bool includeMonitor)
    {
        var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = includeMonitor });
        return command;
    }

    /// <summary>
    /// How many databases the run behind the capture at <paramref name="captureTimeUtc"/> reached when it stopped early (#13682). Null when
    /// it read them all, or when no run can be tied to the capture for certain.
    /// </summary>
    internal async Task<(int Reached, int Total)?> GetSnapshotPassStopAsync(int serverId, DateTime captureTimeUtc, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(SnapshotRunNoteSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(captureTimeUtc, DateTimeKind.Unspecified) });
        return PerformanceMonitor.Collectors.PassBudget.ReadStopNote(await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken)) as string);
    }

    /// <summary>
    /// The stored estimated plan for one snapshot row. query_snapshots enforces no key uniqueness, so <c>IS NOT NULL</c> and
    /// <c>LIMIT 1</c> keep a duplicate from shadowing the real one.
    /// <para><c>COALESCE(request_id, 0)</c>: <see cref="ReadQuerySnapshotRow"/> maps NULL to 0, and <c>= $4</c> never matches NULL
    /// (#4239, Lite's #4297).</para>
    /// </summary>
    public const string QuerySnapshotEstimatedPlanSql = """
        SELECT query_plan
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time = $2
        AND   session_id = $3
        AND   COALESCE(request_id, 0) = $4
        AND   ($5::text IS NULL OR database_name = $5)
        AND   query_plan IS NOT NULL
        LIMIT 1
        """;

    /// <summary>The stored live/actual execution plan for one snapshot row. See
    /// <see cref="QuerySnapshotEstimatedPlanSql"/> for the key-uniqueness and NULL-request_id notes.</summary>
    public const string QuerySnapshotLivePlanSql = """
        SELECT live_query_plan
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time = $2
        AND   session_id = $3
        AND   COALESCE(request_id, 0) = $4
        AND   ($5::text IS NULL OR database_name = $5)
        AND   live_query_plan IS NOT NULL
        LIMIT 1
        """;

    /// <summary>
    /// On-demand plan fetch for one Active-Queries / wait drill-down snapshot row (#4239): a stored-row read carries only the has-plan flags.
    /// <paramref name="collectionTimeUtc"/> must be the row's <see cref="ViewerQuerySnapshotRow.CollectionTime"/> exactly (naive UTC, microsecond-preserving),
    /// never <c>CollectionTimeLocal</c>, which is shifted for display. <paramref name="databaseName"/> is the row's own: on Azure SQL Database
    /// two databases can hold one session id (#13661). Returns null when no plan was captured for that request.
    /// </summary>
    public async Task<string?> GetQuerySnapshotPlanXmlAsync(
        int serverId, DateTime collectionTimeUtc, int sessionId, int requestId, bool live, string? databaseName = null, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(live ? QuerySnapshotLivePlanSql : QuerySnapshotEstimatedPlanSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = sessionId });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = requestId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = string.IsNullOrEmpty(databaseName) ? System.DBNull.Value : databaseName });
        var result = await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken));
        return result is string s ? s : null;
    }

    /// <summary>
    /// Maps one <c>query_snapshots</c> row (<see cref="QuerySnapshotColumns"/> shape, ordinals 0-34), shared by every store-read snapshot query.
    /// The has-plan flags come from the <c>IS NOT NULL</c> presence columns at 18/19 (never DBNull), and the plan XML properties stay null:
    /// <see cref="GetQuerySnapshotPlanXmlAsync"/> fetches plan text on demand (#4239).
    /// </summary>
    private static ViewerQuerySnapshotRow ReadQuerySnapshotRow(NpgsqlDataReader reader)
    {
        return new ViewerQuerySnapshotRow
        {
            SessionId = reader.IsDBNull(0) ? 0 : reader.GetInt32(0),
            DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
            ElapsedTimeFormatted = reader.IsDBNull(2) ? "" : ElapsedTimeText.WithoutZeroDays(reader.GetString(2)),
            QueryText = reader.IsDBNull(3) ? "" : reader.GetString(3),
            Status = reader.IsDBNull(4) ? "" : reader.GetString(4),
            BlockingSessionId = reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
            WaitType = reader.IsDBNull(6) ? "" : reader.GetString(6),
            WaitTimeMs = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
            WaitResource = reader.IsDBNull(8) ? "" : reader.GetString(8),
            CpuTimeMs = reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
            TotalElapsedTimeMs = reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
            Reads = reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
            Writes = reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
            LogicalReads = reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
            GrantedQueryMemoryGb = reader.IsDBNull(14) ? 0 : Convert.ToDouble(reader.GetValue(14)),
            TransactionIsolationLevel = reader.IsDBNull(15) ? "" : reader.GetString(15),
            Dop = reader.IsDBNull(16) ? 0 : reader.GetInt32(16),
            ParallelWorkerCount = reader.IsDBNull(17) ? 0 : reader.GetInt32(17),
            HasQueryPlan = reader.GetBoolean(18),
            HasLiveQueryPlan = reader.GetBoolean(19),
            QueryPlan = null,
            LiveQueryPlan = null,
            CollectionTime = reader.IsDBNull(20) ? DateTime.MinValue : reader.GetDateTime(20),
            LoginName = reader.IsDBNull(21) ? "" : reader.GetString(21),
            HostName = reader.IsDBNull(22) ? "" : reader.GetString(22),
            ProgramName = reader.IsDBNull(23) ? "" : reader.GetString(23),
            OpenTransactionCount = reader.IsDBNull(24) ? 0 : reader.GetInt32(24),
            PercentComplete = reader.IsDBNull(25) ? 0m : Convert.ToDecimal(reader.GetValue(25)),
            QueryHash = reader.IsDBNull(26) ? "" : reader.GetString(26),
            RequestedMemoryMb = reader.IsDBNull(27) ? 0 : Convert.ToDouble(reader.GetValue(27)),
            UsedMemoryMb = reader.IsDBNull(28) ? 0 : Convert.ToDouble(reader.GetValue(28)),
            MaxUsedMemoryMb = reader.IsDBNull(29) ? 0 : Convert.ToDouble(reader.GetValue(29)),
            TempdbCurrentMb = reader.IsDBNull(30) ? 0 : Convert.ToDouble(reader.GetValue(30)),
            TempdbAllocationsMb = reader.IsDBNull(31) ? 0 : Convert.ToDouble(reader.GetValue(31)),
            TranLogUsedMb = reader.IsDBNull(32) ? 0 : Convert.ToDouble(reader.GetValue(32)),
            TranStartTime = reader.IsDBNull(33) ? null : reader.GetDateTime(33),
            RequestId = reader.IsDBNull(34) ? 0 : reader.GetInt32(34),
        };
    }

    private static async Task<List<ViewerQuerySnapshotRow>> ReadQuerySnapshotsAsync(
        NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var rows = new List<ViewerQuerySnapshotRow>();

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(ReadQuerySnapshotRow(reader));
        }

        return rows;
    }

    /// <summary>The capped-read counterpart of <see cref="ReadQuerySnapshotsAsync"/> — also reads the
    /// trailing <c>total_count</c> column (ordinal 35, <see cref="LatestQuerySnapshotsSql"/> only) carrying
    /// the pre-cap match count, constant across every returned row.</summary>
    private static async Task<(int TotalCount, List<ViewerQuerySnapshotRow> Rows)> ReadQuerySnapshotsWithTotalAsync(
        NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var rows = new List<ViewerQuerySnapshotRow>();
        var totalCount = 0;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(ReadQuerySnapshotRow(reader));
            totalCount = (int)reader.GetInt64(35);
        }

        return (totalCount, rows);
    }

    /// <summary>
    /// Active-Queries buckets for the slicer, Lite's <c>GetActiveQuerySlicerDataAsync</c> ported, at the width <see cref="SlicerBuckets"/> picks
    /// for the window ($6 minutes). The default metric is session count (Value = SessionCount).
    /// $1 server_id, $2 window start, $3 window end (naive UTC).
    /// </summary>
    public static readonly string ActiveQuerySlicerSql = $"""
        SELECT
            date_bin(CAST($6 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}) AS bucket,
            COUNT(*) AS session_count,
            COALESCE(SUM(cpu_time_ms), 0) AS total_cpu,
            COALESCE(SUM(total_elapsed_time_ms), 0) AS total_elapsed,
            COALESCE(SUM(reads), 0) AS total_reads,
            COALESCE(SUM(logical_reads), 0) AS total_logical_reads,
            COALESCE(SUM(writes), 0) AS total_writes
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($4::text[] IS NULL OR database_name = ANY($4))
        AND   ($5::boolean OR {PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramNamePredicate})
        GROUP BY 1
        ORDER BY bucket
        """;

    /// <summary>
    /// Where this server's query_snapshots coverage starts for the range, through <see cref="DataWindowFloor"/>. The Active Queries tab shows
    /// "Showing since" when a custom range reaches back past what the store covers. Null when the range holds no row and no logged run, and when it lies
    /// wholly before the coverage (the run log outlives the table, so a logged run there makes the server count though its rows are purged).
    /// </summary>
    public Task<DateTime?> GetQuerySnapshotsDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("query_snapshots"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>Hourly Active-Queries slicer buckets over the window (Value = session count).</summary>
    #pragma warning disable CA1068 // #7573: includeMonitor trails the token on purpose; putting it before would shift every positional caller
    public async Task<List<TimeSliceBucket>> GetActiveQuerySlicerDataAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default, bool includeMonitor = false)
    #pragma warning restore CA1068
    {
        var items = new List<TimeSliceBucket>();

        await using var command = _dataSource.CreateCommand(ActiveQuerySlicerSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = includeMonitor });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = SlicerBuckets.MinutesFor(startUtc, endUtc) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            var sessions = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1));
            items.Add(new TimeSliceBucket
            {
                BucketTime = reader.GetDateTime(0),
                SessionCount = sessions,
                TotalCpu = reader.IsDBNull(2) ? 0 : Convert.ToDouble(reader.GetValue(2)),
                TotalElapsed = reader.IsDBNull(3) ? 0 : Convert.ToDouble(reader.GetValue(3)),
                TotalReads = reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
                TotalLogicalReads = reader.IsDBNull(5) ? 0 : Convert.ToDouble(reader.GetValue(5)),
                TotalWrites = reader.IsDBNull(6) ? 0 : Convert.ToDouble(reader.GetValue(6)),
                Value = sessions,
            });
        }

        return items;
    }
}
