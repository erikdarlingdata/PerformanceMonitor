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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using static PerformanceMonitor.Common.DeadlockGraphProcessParser;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// Current total blocked wait (#1839) from the newest <c>dmv_blocking_snapshots</c> snapshot, or null when there
    /// is none. One snapshot only, never a window, or ended blocking would keep the alert up. Reads the archive view
    /// because after a 512 MB reset the newest snapshot can be only in parquet and must read as stale, not absent.
    /// Each session counts once, whatever its number of blockers. The databases with a blocked session are named only where each database numbers its own sessions.
    /// </summary>
    public async Task<(DateTime SnapshotTime, long TotalWaitMs, int BlockedSessionCount, IReadOnlyList<string> BlockedDatabases)?> GetCurrentBlockingWaitAsync(int serverId)
    {
        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        /* The CAST of the count is needed: it is read as an int. The shared total carries its own. */
        command.CommandText = ApplySessionScope(@"
SELECT
    collection_time,
    " + BlockingWaits.SnapshotTotalWaitMsSql + @" AS total_wait_ms,
    CAST(COUNT(*) FILTER (WHERE blocked_spid IS NOT NULL AND is_blocked) AS INTEGER) AS blocked_sessions,
    LIST(DISTINCT session_scope) FILTER (WHERE session_scope <> '' AND is_blocked) AS blocked_databases
FROM (" + BlockingWaits.SnapshotSessionWaitsSql("collection_time", @"
    SELECT collection_time, wait_time_ms, blocked_spid, blocking_spid, /*SCOPE:*/ AS session_scope
    FROM v_dmv_blocking_snapshots
    WHERE server_id = $1
    AND   collection_time = (
        SELECT MAX(collection_time)
        FROM v_dmv_blocking_snapshots
        WHERE server_id = $1
    )
") + @") AS newest
GROUP BY collection_time", perDatabase);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            return null;
        }

        return (
            reader.GetDateTime(0),
            reader.IsDBNull(1) ? 0L : reader.GetInt64(1),
            reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
            reader.IsDBNull(3) ? [] : reader.GetFieldValue<List<string>>(3));
    }

    /// <summary>
    /// #9518: whether an empty blocked-process answer should say <c>blocked process threshold (s)</c> is 0. True only
    /// when the newest success run in the window noted it
    /// (<see cref="PerformanceMonitor.Common.BlockedProcessThresholdOffNote.TryParse"/>) and the DMV snapshot
    /// collector also ran. Darling twin: <c>BlockedProcessReportsOffReader.ReadAsync</c>.
    /// </summary>
    public async Task<bool> ReportsOffWithSnapshotCoverAsync(int serverId, DateTime startUtc, DateTime endUtc)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT
    (
        SELECT r.error_message
        FROM v_collection_log AS r
        WHERE r.server_id = $1
        AND   r.collector_name = $2
        AND   r.collection_time > $4
        AND   r.collection_time <= $5
        AND   r.status = 'SUCCESS'
        ORDER BY r.collection_time DESC
        LIMIT 1
    ) AS newest_report_run_note,
    EXISTS
    (
        SELECT 1
        FROM v_collection_log AS s
        WHERE s.server_id = $1
        AND   s.collector_name = $3
        AND   s.collection_time > $4
        AND   s.collection_time <= $5
        AND   s.status = 'SUCCESS'
    ) AS snapshot_ran";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = PerformanceMonitor.Collectors.BlockedProcessReportCollector.Instance.Name });
        command.Parameters.Add(new DuckDBParameter { Value = PerformanceMonitor.Collectors.DmvBlockingSnapshotCollector.Instance.Name });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });
        using var reader = await command.ExecuteReaderAsync();
        return await reader.ReadAsync()
            && !reader.IsDBNull(0)
            && PerformanceMonitor.Common.BlockedProcessThresholdOffNote.TryParse(reader.GetString(0))
            && reader.GetBoolean(1);
    }

    /// <summary>The Deadlocks grid's row cap — the default <paramref name="limit"/> of
    /// <see cref="GetRecentDeadlocksAsync"/>, so every grid caller reads exactly what it always read.</summary>
    public const int DeadlockGridCap = 50;

    /// <summary>
    /// Recent deadlocks, newest first, capped at <paramref name="limit"/>. MCP tools pass <c>limit + 1</c> to detect
    /// truncation (#3541). <paramref name="graphOnly"/> filters in SQL, so graph-less rows cannot use up the cap and
    /// hide older graphs.
    /// </summary>
    public async Task<List<DeadlockRow>> GetRecentDeadlocksAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null, int limit = DeadlockGridCap, bool graphOnly = false, bool windowOnCollectionTime = false, int graphRows = int.MaxValue)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        var graphClause = graphOnly
            ? @"
AND   deadlock_graph_xml IS NOT NULL
AND   deadlock_graph_xml <> ''"
            : string.Empty;

        /* The grid answers "what deadlocked in this window", so it windows on deadlock_time. The alert engine
           passes windowOnCollectionTime: its read is a delivery cursor, and on the event time a deadlock collected
           late (seconds, or hours after an outage) would fall out of the window before it ever alerted. */
        var windowCol = windowOnCollectionTime ? "collection_time" : "deadlock_time";
        command.CommandText = @"
SELECT
    collection_time,
    deadlock_time,
    victim_process_id,
    victim_sql_text,
    deadlock_graph_xml,
    database_name
FROM " + StoredEventCopies.Deadlocks(
            windowOnCollectionTime
                ? "server_id = $1 AND collection_time <= $3" + graphClause
                : "server_id = $1 AND deadlock_time > $2 AND deadlock_time <= $3" + graphClause,
            windowOnCollectionTime ? "$2" : null) + @" AS dl
ORDER BY deadlock_time DESC, collection_time DESC, deadlock_id DESC
LIMIT $4";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = limit });

        var items = new List<DeadlockRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var row = new DeadlockRow
            {
                CollectionTime = reader.GetDateTime(0),
                DeadlockTime = reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                VictimProcessId = reader.IsDBNull(2) ? "" : reader.GetString(2),
                VictimSqlText = reader.IsDBNull(3) ? "" : reader.GetString(3),
                DeadlockGraphXml = reader.IsDBNull(4) ? "" : reader.GetString(4),
                DatabaseName = reader.IsDBNull(5) ? null : reader.GetString(5)
            };
            if (items.Count >= graphRows)
            {
                row.DropGraph();
            }

            items.Add(row);
        }

        return items;
    }

    /// <summary>
    /// Gets bucketed metrics from query snapshots for the time-range slicer, at the width <see cref="SlicerBuckets"/> picks for the window:
    /// a minute over a short window, an hour over a day. The metric column is determined by the caller's sort preference.
    /// </summary>
    public async Task<List<TimeSliceBucket>> GetActiveQuerySlicerDataAsync(
        int serverId, int hoursBack, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, bool includeMonitor = false)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);
        var bucketMinutes = SlicerBuckets.MinutesFor(startTime, endTime);

        /* #7256: a window that starts after the newest archived row of query_snapshots reads the hot table alone. The view opens every Parquet file of it (one per day) however short the window is. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_snapshots", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<List<TimeSliceBucket>> ReadAsync(string relation)
        {
        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(databaseNames, "database_name", 5, out var dbValues) + MonitorSnapshotClause("program_name", includeMonitor);
        /* $4 is the bucket width in minutes, on the grid every width of SlicerBuckets divides. */
        var bucket = $"time_bucket(to_minutes(CAST($4 AS INTEGER)), collection_time, {TrendBuckets.OriginSql})";

        command.CommandText = @"
SELECT
    " + bucket + @" AS bucket,
    COUNT(*) AS session_count,
    COALESCE(SUM(cpu_time_ms), 0) AS total_cpu,
    COALESCE(SUM(total_elapsed_time_ms), 0) AS total_elapsed,
    COALESCE(SUM(reads), 0) AS total_reads,
    COALESCE(SUM(logical_reads), 0) AS total_logical_reads,
    COALESCE(SUM(writes), 0) AS total_writes
FROM v_query_snapshots AS w
" + SnapshotHeadsJoin("(" + SnapshotHeadsSql + ")", "w") + @"
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3" + dbClause + @"
AND   " + SnapshotWaitForClause("w") + @"
GROUP BY " + bucket + @"
ORDER BY bucket";
        command.CommandText = ApplySessionScope(command.CommandText, perDatabase).Replace("v_query_snapshots", relation, StringComparison.Ordinal);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var items = new List<TimeSliceBucket>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new TimeSliceBucket
            {
                BucketTime = reader.GetDateTime(0),
                SessionCount = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
                TotalCpu = reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
                TotalElapsed = reader.IsDBNull(3) ? 0 : ToDouble(reader.GetValue(3)),
                TotalReads = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                TotalLogicalReads = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
                TotalWrites = reader.IsDBNull(6) ? 0 : ToDouble(reader.GetValue(6)),
                Value = reader.IsDBNull(1) ? 0 : Convert.ToDouble(reader.GetValue(1)), // default: session count
            });
        }

        return items;
        }
    }

    /// <summary>
    /// #7573: leaves the monitor's own statements out of an Active Queries read unless <paramref name="includeMonitor"/> asks. The rows stay stored (a monitor
    /// query that blocks or is blocked has to be findable); a NULL program name is never hidden. The rule is the one in <see cref="PerformanceMonitor.Common.MonitorApplicationNames"/>.
    /// </summary>
    internal static string MonitorSnapshotClause(string column, bool includeMonitor) => includeMonitor
        ? ""
        : " AND " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramPredicate(column);

    /// <summary>
    /// The head blockers of the window $2 to $3 of server $1, read once: each (capture, session) that some OTHER session in the SAME capture names as
    /// its blocker. A session naming itself is not its own victim.
    /// </summary>
    private const string SnapshotHeadsSql = @"
    SELECT DISTINCT collection_time AS head_time, blocking_session_id AS head_session, /*SCOPE:*/ AS head_scope
    FROM v_query_snapshots
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   blocking_session_id > 0
    AND   blocking_session_id <> session_id
";

    /// <summary>Joins <paramref name="heads"/> (<see cref="SnapshotHeadsSql"/>, inline or as a CTE) to the snapshot rows of alias <paramref name="row"/>.</summary>
    private static string SnapshotHeadsJoin(string heads, string row) => $@"LEFT JOIN {heads} AS h
  ON  h.head_time = {row}.collection_time
  AND h.head_session = {row}.session_id
  AND h.head_scope = /*SCOPE:{row}.*/";

    /// <summary>The <c>WAITFOR</c> rule the list, its strip and the wait drill-down share (#13804): a head blocker stays. Needs <see cref="SnapshotHeadsJoin"/>.</summary>
    private static string SnapshotWaitForClause(string row) =>
        $"({row}.query_text IS NULL OR {PerformanceMonitor.Common.WaitForText.Before}{row}.query_text{PerformanceMonitor.Common.WaitForText.After} OR h.head_session IS NOT NULL)";

    /// <summary>
    /// <see cref="MonitorSnapshotClause"/> for the get_active_queries page, where a monitor session that heads a blocking chain stays (as a WAITFOR head does,
    /// via <c>h.session_id IS NOT NULL</c>): a monitor query that blocks has to be findable, and its victim's blocker is then named rather than reported as filtered.
    /// </summary>
    internal static string MonitorSnapshotPageClause(string column, bool includeMonitor) => includeMonitor
        ? ""
        : " AND (h.session_id IS NOT NULL OR " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramPredicate(column) + ")";

    /// <summary>
    /// The Active Queries grid read. A <c>WAITFOR</c> row is left out unless another row of the same capture names it
    /// as blocker (the classic head blocker holds an open transaction). Same capture, not window, because session ids
    /// are reused.
    /// </summary>
    public async Task<List<QuerySnapshotRow>> GetLatestQuerySnapshotsAsync(int serverId, int hoursBack = 4, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null, bool includeMonitor = false)
    {
        using var _q = TimeQuery("GetLatestQuerySnapshotsAsync", "v_query_snapshots latest");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        /* #7256: a window that starts after the newest archived row of query_snapshots reads the hot table alone. The view opens every Parquet file of it (one per day) however short the window is. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_snapshots", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<List<QuerySnapshotRow>> ReadAsync(string relation)
        {
        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues) + MonitorSnapshotClause("program_name", includeMonitor);

        command.CommandText = @"
SELECT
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
    collection_time,
    login_name,
    host_name,
    program_name,
    open_transaction_count,
    percent_complete,
    query_hash,
    request_id,
    collection_id
FROM v_query_snapshots AS w
" + SnapshotHeadsJoin("(" + SnapshotHeadsSql + ")", "w") + @"
WHERE w.server_id = $1
AND   w.collection_time > $2
AND   w.collection_time <= $3" + dbClause + @"
AND   " + SnapshotWaitForClause("w") + @"
ORDER BY w.collection_time DESC, w.cpu_time_ms DESC";
        command.CommandText = ApplySessionScope(command.CommandText, perDatabase).Replace("v_query_snapshots", relation, StringComparison.Ordinal);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var items = new List<QuerySnapshotRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new QuerySnapshotRow
            {
                SessionId = reader.IsDBNull(0) ? 0 : reader.GetInt32(0),
                DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                ElapsedTimeFormatted = reader.IsDBNull(2) ? "" : PerformanceMonitor.Common.ElapsedTimeText.WithoutZeroDays(reader.GetString(2)),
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
                GrantedQueryMemoryGb = reader.IsDBNull(14) ? 0 : ToDouble(reader.GetValue(14)),
                TransactionIsolationLevel = reader.IsDBNull(15) ? "" : reader.GetString(15),
                Dop = reader.IsDBNull(16) ? 0 : reader.GetInt32(16),
                ParallelWorkerCount = reader.IsDBNull(17) ? 0 : reader.GetInt32(17),
                HasQueryPlan = true, // not asked: see QuerySnapshotRow.HasQueryPlan
                HasLiveQueryPlan = true,
                CollectionTime = reader.IsDBNull(18) ? DateTime.MinValue : reader.GetDateTime(18),
                LoginName = reader.IsDBNull(19) ? "" : reader.GetString(19),
                HostName = reader.IsDBNull(20) ? "" : reader.GetString(20),
                ProgramName = reader.IsDBNull(21) ? "" : reader.GetString(21),
                OpenTransactionCount = reader.IsDBNull(22) ? 0 : reader.GetInt32(22),
                PercentComplete = reader.IsDBNull(23) ? 0m : Convert.ToDecimal(reader.GetValue(23)),
                QueryHash = reader.IsDBNull(24) ? "" : reader.GetString(24),
                RequestId = reader.IsDBNull(25) ? 0 : reader.GetInt32(25),
                CollectionId = reader.IsDBNull(26) ? null : reader.GetInt64(26)
            });
        }

        return items;
        }
    }

    /// <summary>Selects <c>query_plan</c> on <c>false</c>, <c>live_query_plan</c> on <c>true</c> — SQL can't
    /// parameterize a column name, so <see cref="GetSnapshotPlanTextAsync"/> picks the text at call time.</summary>
    private static string SnapshotPlanColumn(bool live) => live ? "live_query_plan" : "query_plan";

    /// <summary>
    /// One snapshot's plan XML by capture key (#4239). Bulk reads skip the plan, which is megabytes of XML.
    /// Reads <c>v_query_snapshots</c> so archived snapshots have a plan.
    ///
    /// <para>One capture can hold two rows with the same key and different live plans, so a caller that has the row passes its
    /// <paramref name="collectionId"/> (#13796). Without it <c>LIMIT 1</c> takes one of them. <c>request_id</c> is NULL
    /// before schema v34 and matches as 0.</para>
    ///
    /// <para>No <c>rowid</c> tie-break: DuckDB does not propagate <c>rowid</c> through this UNION view.
    /// <c>AND {column} IS NOT NULL</c> (#4297) stops a duplicate with no plan from winning.</para>
    /// </summary>
    public async Task<string?> GetSnapshotPlanTextAsync(int serverId, DateTime collectionTime, int sessionId, int requestId, bool live, string? databaseName = null, long? collectionId = null)
    {

        /* #7256: the capture is one instant, so a capture newer than the newest archived row of query_snapshots is read from the hot table alone. The view opens every Parquet file of it (one per day). */
        return await ReadWindowSkippingEmptyArchiveAsync("query_snapshots", "collection_time", collectionTime, ReadAsync, CancellationToken.None);

        async Task<string?> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var column = SnapshotPlanColumn(live);

        command.CommandText = $@"
SELECT {column}
FROM v_query_snapshots
WHERE server_id = $1
AND   collection_time = $2
AND   session_id = $3
AND   COALESCE(request_id, 0) = $4
AND   ($5 IS NULL OR database_name = $5)
AND   ($6 IS NULL OR collection_id = $6)
AND   {column} IS NOT NULL
LIMIT 1";
        command.CommandText = command.CommandText.Replace("v_query_snapshots", relation, StringComparison.Ordinal);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        command.Parameters.Add(new DuckDBParameter { Value = sessionId });
        command.Parameters.Add(new DuckDBParameter { Value = requestId });
        /* #13661: on Azure SQL Database two databases can hold one session id, so the row's own database is part of its key. */
        command.Parameters.Add(new DuckDBParameter { Value = string.IsNullOrEmpty(databaseName) ? DBNull.Value : databaseName });
        command.Parameters.Add(new DuckDBParameter { Value = collectionId is { } id ? id : DBNull.Value });

        var result = await command.ExecuteScalarAsync();
        return result is null or DBNull ? null : (string)result;
        }
    }

    /// <summary>Estimated plan for a grid row: the in-row <see cref="QuerySnapshotRow.QueryPlan"/> when a
    /// caller (the Live Snapshot handler) already populated it, else a store fetch gated on
    /// <see cref="QuerySnapshotRow.HasQueryPlan"/> so a live row without a plan never reaches the store.</summary>
    public Task<string?> ResolveSnapshotEstimatedPlanAsync(int serverId, QuerySnapshotRow row)
    {
        if (row.QueryPlan != null)
            return Task.FromResult<string?>(row.QueryPlan);
        if (!row.HasQueryPlan)
            return Task.FromResult<string?>(null);
        return GetSnapshotPlanTextAsync(serverId, row.CollectionTime, row.SessionId, row.RequestId, live: false, row.DatabaseName, row.CollectionId);
    }

    /// <summary>The actual/live-captured plan counterpart of <see cref="ResolveSnapshotEstimatedPlanAsync"/>.</summary>
    public Task<string?> ResolveSnapshotLivePlanAsync(int serverId, QuerySnapshotRow row)
    {
        if (row.LiveQueryPlan != null)
            return Task.FromResult<string?>(row.LiveQueryPlan);
        if (!row.HasLiveQueryPlan)
            return Task.FromResult<string?>(null);
        return GetSnapshotPlanTextAsync(serverId, row.CollectionTime, row.SessionId, row.RequestId, live: true, row.DatabaseName, row.CollectionId);
    }

    /// <summary>
    /// The get_active_queries MCP read (#3541): the newest <paramref name="cap"/> rows passing the filters, plus the
    /// filtered population size. Ties order by <c>session_id, request_id</c> so the cap cuts the same rows each read,
    /// as Darling does.
    ///
    /// <para>Head blockers are kept whatever their text when a row in the same capture names them (session ids are
    /// reused). <c>blocker_in_capture</c> false is an idle open-transaction blocker sys.dm_exec_requests never lists.
    /// <c>blocker_in_population</c> false is a blocker the database filter excluded.</para>
    ///
    /// <para>wait_type (#5235) matches exactly, ignoring case, with or without the trailing space
    /// <c>sys.dm_os_wait_stats</c> reports. A NULL wait never matches.</para>
    ///
    /// <para><paramref name="sortProperty"/> cuts the page by the wait drill-down's figure instead of by time (#13459).</para>
    ///
    /// <para>Predicates are composed as SQL text (values bound) because DuckDB cannot type a bare
    /// <c>$N IS NULL</c>.</para>
    /// </summary>
    public async Task<(List<QuerySnapshotRow> Rows, long PopulationCount)> GetActiveQueriesPageAsync(
        int serverId, int hoursBack, int cap, string? databaseName = null, bool blockingOnly = false, string? waitType = null, DateTime? asOfUtc = null, QueryTagReadScope? tags = null, bool includeMonitor = false, string? sortProperty = null)
    {
        using var _q = TimeQuery("GetActiveQueriesPageAsync", "v_query_snapshots filtered page (MCP)");
        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);

        /* #7256: a window that starts after the newest archived row of query_snapshots reads the hot table alone. The view opens every Parquet file of it (one per day) however short the window is. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_snapshots", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<(List<QuerySnapshotRow> Rows, long PopulationCount)> ReadAsync(string relation)
        {
        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(
            string.IsNullOrWhiteSpace(databaseName) ? null : new[] { databaseName.Trim() }, "w.database_name", 5, out var dbValues)
            + MonitorSnapshotPageClause("w.program_name", includeMonitor);
        var blockingClause = blockingOnly ? " AND (w.blocking_session_id > 0 OR h.session_id IS NOT NULL)" : "";
        var waitFilter = string.IsNullOrWhiteSpace(waitType) ? null : waitType.Trim();
        var waitClause = waitFilter == null ? "" : $" AND upper(w.wait_type) IN (upper(${5 + dbValues.Count}), upper(${5 + dbValues.Count}) || ' ')";
        var tagValues = new List<object>();

        command.CommandText = @"
WITH window_rows AS (
    SELECT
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
        collection_time,
        login_name,
        host_name,
        program_name,
        open_transaction_count,
        percent_complete,
        query_hash,
        request_id,
        tempdb_current_mb,
        tran_log_used_mb,
        tran_start_time,
        requested_memory_mb,
        used_memory_mb,
        max_used_memory_mb,
        tempdb_allocations_mb
    FROM v_query_snapshots
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
),
heads AS (
    /* (capture, session) pairs some OTHER session in the SAME capture points at. A session naming itself is not its own victim. */
    SELECT DISTINCT collection_time, blocking_session_id AS session_id, /*SCOPE:*/ AS session_scope
    FROM window_rows
    WHERE blocking_session_id > 0
    AND   blocking_session_id <> session_id
),
population AS (
    SELECT
        w.*,
        (h.session_id IS NOT NULL) AS is_head_blocker,
        EXISTS (
            SELECT 1
            FROM window_rows b
            WHERE b.collection_time = w.collection_time
            AND   b.session_id = w.blocking_session_id
            AND   /*SCOPE:b.*/ = /*SCOPE:w.*/
        ) AS blocker_in_capture
    FROM window_rows w
    LEFT JOIN heads h
      ON  h.collection_time = w.collection_time
      AND h.session_id = w.session_id
      AND h.session_scope = /*SCOPE:w.*/
    WHERE (w.query_text IS NULL OR " + PerformanceMonitor.Common.WaitForText.Before + "w.query_text" + PerformanceMonitor.Common.WaitForText.After + @" OR h.session_id IS NOT NULL)" + dbClause + blockingClause + waitClause + (tags is null ? "" : QueryTagReadScope.HashToken("w.query_hash")) + @"
)
SELECT
    p.session_id,
    p.database_name,
    p.elapsed_time_formatted,
    p.query_text,
    p.status,
    p.blocking_session_id,
    p.wait_type,
    p.wait_time_ms,
    p.wait_resource,
    p.cpu_time_ms,
    p.total_elapsed_time_ms,
    p.reads,
    p.writes,
    p.logical_reads,
    p.granted_query_memory_gb,
    p.transaction_isolation_level,
    p.dop,
    p.parallel_worker_count,
    p.collection_time,
    p.login_name,
    p.host_name,
    p.program_name,
    p.open_transaction_count,
    p.percent_complete,
    p.query_hash,
    p.is_head_blocker,
    p.blocker_in_capture,
    EXISTS (
        SELECT 1
        FROM population q
        WHERE q.collection_time = p.collection_time
        AND   q.session_id = p.blocking_session_id
        AND   /*SCOPE:q.*/ = /*SCOPE:p.*/
    ) AS blocker_in_population,
    COUNT(*) OVER () AS population_count,
    p.request_id,
    p.tempdb_current_mb,
    p.tran_log_used_mb,
    p.tran_start_time,
    p.requested_memory_mb,
    p.used_memory_mb,
    p.max_used_memory_mb,
    p.tempdb_allocations_mb
FROM population p
ORDER BY " + (sortProperty == null
    ? "p.collection_time DESC, p.cpu_time_ms DESC"
    : $"p.{PerformanceMonitor.Common.WaitDrillDownHelper.SortColumn(sortProperty)} DESC NULLS LAST, p.collection_time DESC") + @", p.session_id, p.request_id
LIMIT $4";
        command.CommandText = ApplySessionScope(command.CommandText, perDatabase).Replace("v_query_snapshots", relation, StringComparison.Ordinal);
        if (tags is not null)
        {
            command.CommandText = tags.Apply(command.CommandText, 5 + dbValues.Count + (waitFilter == null ? 0 : 1));
            tagValues.AddRange(tags.ParameterValues);
        }

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = cap });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        if (waitFilter != null)
            command.Parameters.Add(new DuckDBParameter { Value = waitFilter });
        foreach (var tagValue in tagValues)
            command.Parameters.Add(new DuckDBParameter { Value = tagValue });

        var items = new List<QuerySnapshotRow>();
        long populationCount = 0;
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new QuerySnapshotRow
            {
                SessionId = reader.IsDBNull(0) ? 0 : reader.GetInt32(0),
                DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                ElapsedTimeFormatted = reader.IsDBNull(2) ? "" : reader.GetString(2),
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
                GrantedQueryMemoryGb = reader.IsDBNull(14) ? 0 : ToDouble(reader.GetValue(14)),
                TransactionIsolationLevel = reader.IsDBNull(15) ? "" : reader.GetString(15),
                Dop = reader.IsDBNull(16) ? 0 : reader.GetInt32(16),
                ParallelWorkerCount = reader.IsDBNull(17) ? 0 : reader.GetInt32(17),
                CollectionTime = reader.IsDBNull(18) ? DateTime.MinValue : reader.GetDateTime(18),
                LoginName = reader.IsDBNull(19) ? "" : reader.GetString(19),
                HostName = reader.IsDBNull(20) ? "" : reader.GetString(20),
                ProgramName = reader.IsDBNull(21) ? "" : reader.GetString(21),
                OpenTransactionCount = reader.IsDBNull(22) ? 0 : reader.GetInt32(22),
                PercentComplete = reader.IsDBNull(23) ? 0m : Convert.ToDecimal(reader.GetValue(23)),
                QueryHash = reader.IsDBNull(24) ? "" : reader.GetString(24),
                IsHeadBlocker = !reader.IsDBNull(25) && reader.GetBoolean(25),
                BlockerInCapture = !reader.IsDBNull(26) && reader.GetBoolean(26),
                BlockerInPopulation = !reader.IsDBNull(27) && reader.GetBoolean(27),
                RequestId = reader.IsDBNull(29) ? 0 : reader.GetInt32(29),
                TempdbCurrentMb = reader.IsDBNull(30) ? 0 : ToDouble(reader.GetValue(30)),
                TranLogUsedMb = reader.IsDBNull(31) ? 0 : ToDouble(reader.GetValue(31)),
                TranStartTime = reader.IsDBNull(32) ? null : reader.GetDateTime(32),
                /* #12805: the wait drill-down's own columns. */
                RequestedMemoryMb = reader.IsDBNull(33) ? 0 : ToDouble(reader.GetValue(33)),
                UsedMemoryMb = reader.IsDBNull(34) ? 0 : ToDouble(reader.GetValue(34)),
                MaxUsedMemoryMb = reader.IsDBNull(35) ? 0 : ToDouble(reader.GetValue(35)),
                TempdbAllocationsMb = reader.IsDBNull(36) ? 0 : ToDouble(reader.GetValue(36)),
            });
            populationCount = Convert.ToInt64(reader.GetValue(28));
        }

        return (items, populationCount);
        }
    }

    /// <summary>
    /// Blocking and deadlock counts and the latest event time for alert badges, without the XML.
    /// </summary>
    /// <remarks>
    /// <paramref name="fromDate"/>/<paramref name="toDate"/> are naive UTC (#4766), since the badge's server is often
    /// not the one the desktop shows. A display read: it windows on event time, as the grids do.
    /// </remarks>
    public async Task<(int blockingCount, int deadlockCount, DateTime? latestEventTime)> GetAlertCountsAsync(int serverId, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);

        /* blocking_count takes the blocked process reports of each session_scope, else its DMV snapshot waits (AWS RDS
           writes no reports). latest_event_time includes DMV blocking recency too. */
        /* #5644: the count is WAITS, not report rows (BlockingWaits.WaitsCteSql, the definition the Overview tile, the
           alert and the analysis fact share): SQL Server writes a report for a still-blocked session every threshold
           seconds, so one one-minute wait put about eleven on this badge beside a tile that said 1. */
        command.CommandText = ApplySessionScope(@"
WITH " + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.DuckDb, "xe_waits",
            @"SELECT /*SCOPE:ev.*/ AS session_scope, blocked_spid, blocking_spid, event_time, wait_time_ms
    FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time > $2 AND event_time <= $3") + @" AS ev", new[] { "session_scope" }) + "," + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.DuckDb, "dmv_waits",
            @"SELECT /*SCOPE:*/ AS session_scope, blocked_spid, blocking_spid, event_time, wait_time_ms
    FROM v_dmv_blocking_snapshots
    WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3", new[] { "session_scope" }) + @"
SELECT
    " + BlockingWaits.ChosenWaitCountSql("xe_waits", "dmv_waits", new[] { "session_scope" }) + @" AS blocking_count,
    (SELECT " + StoredEventCopies.DeadlockDistinctCount + @" FROM v_deadlocks AS dl WHERE server_id = $1 AND deadlock_time > $2 AND deadlock_time <= $3) AS deadlock_count,
    (SELECT MAX(t) FROM (
        SELECT MAX(event_time) AS t FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time > $2 AND event_time <= $3") + @" AS ev
        UNION ALL
        SELECT MAX(event_time) AS t FROM v_dmv_blocking_snapshots
        WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
        UNION ALL
        SELECT MAX(deadlock_time) AS t FROM v_deadlocks AS dl WHERE server_id = $1 AND deadlock_time > $2 AND deadlock_time <= $3
    )) AS latest_event_time", perDatabase);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
            return (0, 0, null);

        var blockingCount = reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0));
        var deadlockCount = reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1));
        var latestEventTime = reader.IsDBNull(2) ? (DateTime?)null : reader.GetDateTime(2);

        return (blockingCount, deadlockCount, latestEventTime);
    }

    /// <summary>
    /// Recent blocked process reports (XE plus the DMV fallback), newest first, re-capped at <paramref name="limit"/>.
    /// MCP tools pass <c>limit + 1</c> to detect truncation (#3541). The DMV arm fetches the cap plus the XE rows in
    /// hand, because the merge drops DMV rows XE covers and a short page would read as complete.
    ///
    /// <para><paramref name="xmlOnly"/> keeps XE rows with a report and skips the DMV arm, so the limit counts
    /// reports.</para>
    /// </summary>
    public async Task<List<BlockedProcessReportRow>> GetRecentBlockedProcessReportsAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null, int limit = BlockedProcessReportGridCap, bool xmlOnly = false, bool windowOnCollectionTime = false, bool excludeMonitorOnlyPairs = false) =>
        (await ReadRecentBlockedProcessReportsAsync(serverId, hoursBack, fromDate, toDate, databaseNames, asOfUtc, limit, xmlOnly, windowOnCollectionTime, excludeMonitorOnlyPairs)).Rows;

    /// <summary>
    /// #12630: the alert engine's blocking read, one row per wait of each source with no row cap, on collection_time and
    /// without pairs that are both the monitor's own. The twin of the Darling alert adapter's two statements.
    /// </summary>
    public async Task<List<BlockedProcessAlertRow>> GetBlockingAlertWaitsAsync(int serverId, int hoursBack)
    {
        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, null);
        var pairClause = " AND " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorOnlyBlockingPairPredicate;
        const string columns = "event_time, database_name, blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocked_sql_text, blocking_sql_text, ";
        const string blocker = "blocking_status, blocking_open_transaction_count, ";

        var xe = "SELECT " + columns + "blocked_process_report_xml, contentious_object, /*SCOPE:*/ AS session_scope, " + blocker + "blocking_last_batch_completed AS blocking_last_batch_end FROM "
            + StoredEventCopies.BlockedProcessReports("server_id = $1 AND collection_time <= $3" + pairClause, collectedFrom: "$2") + " AS ev";
        var dmv = "SELECT " + columns + "CAST(NULL AS VARCHAR) AS blocked_process_report_xml, contentious_object, /*SCOPE:*/ AS session_scope, " + blocker + "blocking_last_request_end_time AS blocking_last_batch_end FROM v_dmv_blocking_snapshots "
            + "WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3" + pairClause;

        async Task<List<BlockedProcessAlertRow>> ReadAsync(LockedConnection connection, string source, string sourceName)
        {
            using var command = connection.CreateCommand();
            command.CommandText = ApplySessionScope(
                BlockedProcessReportMerge.AlertWaitsSql(PerformanceMonitor.Common.BlockingWaits.SqlDialect.DuckDb, source), perDatabase);
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = startTime });
            command.Parameters.Add(new DuckDBParameter { Value = endTime });

            var rows = new List<BlockedProcessAlertRow>();
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var row = new BlockedProcessAlertRow
                {
                    EventTime = reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                    DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                    BlockedSpid = reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
                    BlockingSpid = reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                    WaitTimeMs = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                    LockMode = reader.IsDBNull(5) ? "" : reader.GetString(5),
                    BlockedSqlText = reader.IsDBNull(6) ? "" : reader.GetString(6),
                    BlockingSqlText = reader.IsDBNull(7) ? "" : reader.GetString(7),
                    BlockedProcessReportXml = reader.IsDBNull(8) ? "" : reader.GetString(8),
                    ContentiousObject = reader.IsDBNull(9) ? "" : reader.GetString(9),
                    SessionScope = reader.GetString(10),
                    BlockingStatus = reader.IsDBNull(11) ? null : reader.GetString(11),
                    BlockingOpenTransactionCount = reader.IsDBNull(12) ? null : reader.GetInt32(12),
                    BlockingLastBatchEndServerLocal = BlockedProcessReportSentinel.OrNull(reader.IsDBNull(13) ? null : reader.GetDateTime(13)),
                    Source = sourceName
                };
                rows.Add(row);
            }

            return rows;
        }

        List<BlockedProcessAlertRow> items, dmvItems;
        /* Closed before the clock read, which opens its own connection and takes the store's read lock again. */
        using (var connection = await OpenConnectionAsync())
        {
            items = await ReadAsync(connection, xe, BlockedProcessAlertRow.XeReportSource);
            dmvItems = await ReadAsync(connection, dmv, BlockedProcessAlertRow.DmvSnapshotSource);
        }

        BlockedProcessReportMerge.AppendDmvFallbackRows(items, dmvItems, cap: int.MaxValue);

        /* The stored ends are on the monitored server's clock. It is read only when a card needs one, and the alert goes out without it. */
        var idle = items.Where(i => i.IdleBlockerLastBatchEndServerLocal.HasValue).ToList();
        if (idle.Count > 0)
        {
            try
            {
                if (await GetServerClockAsync(serverId) is { } clock)
                {
                    foreach (var row in idle)
                        row.BlockerLastBatchEndUtc = clock.ToUtc(row.IdleBlockerLastBatchEndServerLocal!.Value);
                }
            }
            catch (Exception ex)
            {
                AppLogger.Warn("Blocking", $"The server clock read failed for server {serverId}, so the blocking alert leaves out when the blocker's last batch ended: {ex.Message}");
            }
        }

        return items;
    }

    /// <summary>The Blocked Process Reports grid's row cap: the default <c>limit</c> of
    /// <see cref="GetRecentBlockedProcessReportsAsync"/> and <see cref="ReadRecentBlockedProcessReportsAsync"/>, and the
    /// cap the grid's "Showing since" notice judges the page by (#4966), so the read's <c>LIMIT</c> and the notice
    /// cannot drift apart. The same 200 as the Darling viewer's grid.</summary>
    public const int BlockedProcessReportGridCap = BlockedProcessReportMerge.DefaultCap;

    /// <summary>
    /// <see cref="GetRecentBlockedProcessReportsAsync"/>'s rows plus where a source that filled its cap stops the grid
    /// being complete (#4966). The merge can return fewer than <paramref name="limit"/> rows while the DMV read hit
    /// its LIMIT, so each source's count is checked before merging (<see cref="FilledPageStart"/>).
    /// </summary>
    public async Task<BlockedProcessReportsRead> ReadRecentBlockedProcessReportsAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null, int limit = BlockedProcessReportGridCap, bool xmlOnly = false, bool windowOnCollectionTime = false, bool excludeMonitorOnlyPairs = false)
    {
        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        /* $4 is the row cap, so the optional database list starts at $5. */
        var dbClause = BuildDbInClause(databaseNames, "database_name", 5, out var dbValues);
        var xmlClause = xmlOnly
            ? @"
AND   blocked_process_report_xml IS NOT NULL
AND   blocked_process_report_xml <> ''"
            : string.Empty;
        /* #9340: the alert read leaves out a pair whose two sessions are both the monitor's own (see the predicate); the grids keep them. */
        var pairClause = excludeMonitorOnlyPairs
            ? " AND " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorOnlyBlockingPairPredicate
            : string.Empty;

        /* The XE arm windows on event_time; the DMV arm stays on collection_time because
           dmv_blocking_snapshots.event_time IS its collection time. The alert engine opts out (see GetRecentDeadlocksAsync),
           and only that collection_time window needs the look-back collectedFrom adds. */
        var xeRows = windowOnCollectionTime
            ? StoredEventCopies.BlockedProcessReports("server_id = $1 AND collection_time <= $3" + xmlClause + pairClause + dbClause, collectedFrom: "$2")
            : StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time > $2 AND event_time <= $3" + xmlClause + pairClause + dbClause);

        command.CommandText = @"
SELECT
    collection_time,
    event_time,
    database_name,
    blocked_spid,
    blocked_ecid,
    blocking_spid,
    blocking_ecid,
    wait_time_ms,
    wait_resource,
    lock_mode,
    blocked_status,
    blocked_isolation_level,
    blocked_log_used,
    blocked_transaction_count,
    blocked_client_app,
    blocked_host_name,
    blocked_login_name,
    blocked_sql_text,
    blocking_status,
    blocking_isolation_level,
    blocking_client_app,
    blocking_host_name,
    blocking_login_name,
    blocking_sql_text,
    blocked_process_report_xml,
    blocked_transaction_name,
    blocking_transaction_name,
    blocked_last_tran_started,
    blocking_last_tran_started,
    blocked_last_batch_started,
    blocking_last_batch_started,
    blocked_last_batch_completed,
    blocking_last_batch_completed,
    blocked_priority,
    blocking_priority,
    contentious_object,
    monitor_loop,
    blocking_open_transaction_count,
    " + PerformanceMonitor.Common.BlockingWaits.SelfWaitSql + @" AS self_wait
FROM " + xeRows + @" AS ev
ORDER BY event_time DESC, collection_time DESC, blocked_report_id DESC
LIMIT $4";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = limit });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var items = new List<BlockedProcessReportRow>();
        using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
                items.Add(new BlockedProcessReportRow
                {
                    CollectionTime = reader.GetDateTime(0),
                    EventTime = reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                    DatabaseName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                    BlockedSpid = reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                    BlockedEcid = reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
                    BlockingSpid = reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
                    BlockingEcid = reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
                    WaitTimeMs = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                    WaitResource = reader.IsDBNull(8) ? "" : reader.GetString(8),
                    LockMode = reader.IsDBNull(9) ? "" : reader.GetString(9),
                    BlockedStatus = reader.IsDBNull(10) ? "" : reader.GetString(10),
                    BlockedIsolationLevel = reader.IsDBNull(11) ? "" : reader.GetString(11),
                    BlockedLogUsed = reader.IsDBNull(12) ? null : reader.GetInt64(12),
                    BlockedTransactionCount = reader.IsDBNull(13) ? null : reader.GetInt32(13),
                    BlockedClientApp = reader.IsDBNull(14) ? "" : reader.GetString(14),
                    BlockedHostName = reader.IsDBNull(15) ? "" : reader.GetString(15),
                    BlockedLoginName = reader.IsDBNull(16) ? "" : reader.GetString(16),
                    BlockedSqlText = reader.IsDBNull(17) ? "" : reader.GetString(17),
                    BlockingStatus = reader.IsDBNull(18) ? "" : reader.GetString(18),
                    BlockingIsolationLevel = reader.IsDBNull(19) ? "" : reader.GetString(19),
                    BlockingClientApp = reader.IsDBNull(20) ? "" : reader.GetString(20),
                    BlockingHostName = reader.IsDBNull(21) ? "" : reader.GetString(21),
                    BlockingLoginName = reader.IsDBNull(22) ? "" : reader.GetString(22),
                    BlockingSqlText = reader.IsDBNull(23) ? "" : reader.GetString(23),
                    BlockedProcessReportXml = reader.IsDBNull(24) ? "" : reader.GetString(24),
                    BlockedTransactionName = reader.IsDBNull(25) ? "" : reader.GetString(25),
                    BlockingTransactionName = reader.IsDBNull(26) ? "" : reader.GetString(26),
                    /* The report's 1900-01-01 "never" stamp (BlockedProcessReportSentinel) is answered as null, not as a date. */
                    BlockedLastTranStarted = BlockedProcessReportSentinel.OrNull(reader.IsDBNull(27) ? null : reader.GetDateTime(27)),
                    BlockingLastTranStarted = BlockedProcessReportSentinel.OrNull(reader.IsDBNull(28) ? null : reader.GetDateTime(28)),
                    BlockedLastBatchStarted = BlockedProcessReportSentinel.OrNull(reader.IsDBNull(29) ? null : reader.GetDateTime(29)),
                    BlockingLastBatchStarted = BlockedProcessReportSentinel.OrNull(reader.IsDBNull(30) ? null : reader.GetDateTime(30)),
                    BlockedLastBatchCompleted = BlockedProcessReportSentinel.OrNull(reader.IsDBNull(31) ? null : reader.GetDateTime(31)),
                    BlockingLastBatchCompleted = BlockedProcessReportSentinel.OrNull(reader.IsDBNull(32) ? null : reader.GetDateTime(32)),
                    BlockedPriority = reader.IsDBNull(33) ? null : reader.GetInt32(33),
                    BlockingPriority = reader.IsDBNull(34) ? null : reader.GetInt32(34),
                    ContentiousObject = reader.IsDBNull(35) ? "" : reader.GetString(35),
                    MonitorLoop = reader.IsDBNull(36) ? (int?)null : reader.GetInt32(36),
                    /* #7497: the report's own trancount for the blocking process; NULL on a row stored before v79 and on a report without the attribute. */
                    BlockingOpenTransactionCount = reader.IsDBNull(37) ? (int?)null : reader.GetInt32(37),
                    /* #10168: BlockingWaits.SelfWaitSql, the text the counting reads negate. */
                    SelfWait = !reader.IsDBNull(38) && reader.GetBoolean(38),
                    SessionScope = perDatabase && !reader.IsDBNull(2) ? reader.GetString(2) : ""
                });
            }
        }

        /* An XE read that returned a whole page (its LIMIT) left older reports out, whatever the merge below keeps. */
        var xeFilledPageStart = FilledPageStart(items, limit);

        // Always-on DMV blocking snapshot: surface its rows in the grid too, so the block-chain viewer is
        // reachable when the blocked-process-report XE captured nothing (AWS RDS). Same connection/lock.
        // Skipped under xmlOnly: a DMV snapshot never carries a report, so it has nothing to add to that page.
        DateTime? dmvFilledPageStart = null;
        if (!xmlOnly)
            dmvFilledPageStart = await AppendDmvBlockedProcessGridRowsAsync(connection.CreateCommand, items, serverId, startTime, endTime, databaseNames, limit, perDatabase, excludeMonitorOnlyPairs);

        return new BlockedProcessReportsRead(items, LaterOf(xeFilledPageStart, dmvFilledPageStart));
    }

    /// <summary>
    /// Oldest event time of a newest-first <paramref name="page"/> that filled its <paramref name="fetched"/> LIMIT,
    /// else null.
    /// </summary>
    internal static DateTime? FilledPageStart(IReadOnlyCollection<BlockedProcessReportRow> page, int fetched)
    {
        if (fetched <= 0 || page.Count < fetched)
        {
            return null;
        }

        DateTime? oldest = null;
        foreach (var row in page)
        {
            if (row.EventTime is DateTime time && (oldest is null || time < oldest))
            {
                oldest = time;
            }
        }

        return oldest;
    }

    private static DateTime? LaterOf(DateTime? first, DateTime? second) =>
        first is DateTime a && second is DateTime b ? (a >= b ? a : b) : first ?? second;

    /// <summary>
    /// Merges DMV blocking-snapshot rows into the XE list (XE preferred, deduped by SPID pair per minute and session scope), re-capped
    /// to
    /// <paramref name="cap"/>. Runs on the caller's connection because the read lock is non-recursive.
    /// </summary>
    private static async Task<DateTime?> AppendDmvBlockedProcessGridRowsAsync(
        Func<DuckDBCommand> createCommand, List<BlockedProcessReportRow> items, int serverId, DateTime startTime, DateTime endTime, IReadOnlyList<string>? databaseNames, int cap, bool perDatabase, bool excludeMonitorOnlyPairs = false)
    {
        var dmvItems = new List<BlockedProcessReportRow>();
        /* The DMV read's own cap: the grid's cap plus the XE rows in hand. */
        var dmvFetch = cap + items.Count;
        var dbClause = BuildDbInClause(databaseNames, "database_name", 5, out var dbValues);
        using (var command = createCommand())
        {
            command.CommandText = @"
SELECT
    collection_time, event_time, database_name,
    blocked_spid, blocked_ecid, blocking_spid, blocking_ecid,
    wait_time_ms, lock_mode, blocking_status, contentious_object,
    blocked_sql_text, blocking_sql_text,
    blocked_login_name, blocked_host_name, blocked_client_app,
    blocked_last_tran_started, blocking_last_tran_started, monitor_loop,
    blocking_login_name, blocking_host_name, blocking_client_app,
    blocking_login_time, blocking_last_request_end_time, blocking_open_transaction_count, blocking_tran_log_bytes_used,
    " + PerformanceMonitor.Common.BlockingWaits.SelfWaitSql + @" AS self_wait
FROM v_dmv_blocking_snapshots
WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3" + (excludeMonitorOnlyPairs ? " AND " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorOnlyBlockingPairPredicate : string.Empty) + dbClause + @"
ORDER BY event_time DESC
LIMIT $4";
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = startTime });
            command.Parameters.Add(new DuckDBParameter { Value = endTime });
            command.Parameters.Add(new DuckDBParameter { Value = dmvFetch });
            foreach (var db in dbValues)
                command.Parameters.Add(new DuckDBParameter { Value = db });

            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                dmvItems.Add(new BlockedProcessReportRow
                {
                    CollectionTime = reader.GetDateTime(0),
                    EventTime = reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                    DatabaseName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                    BlockedSpid = reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                    BlockedEcid = reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
                    BlockingSpid = reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
                    BlockingEcid = reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
                    WaitTimeMs = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                    LockMode = reader.IsDBNull(8) ? "" : reader.GetString(8),
                    BlockingStatus = reader.IsDBNull(9) ? "" : reader.GetString(9),
                    ContentiousObject = reader.IsDBNull(10) ? "" : reader.GetString(10),
                    BlockedSqlText = reader.IsDBNull(11) ? "" : reader.GetString(11),
                    BlockingSqlText = reader.IsDBNull(12) ? "" : reader.GetString(12),
                    BlockedLoginName = reader.IsDBNull(13) ? "" : reader.GetString(13),
                    BlockedHostName = reader.IsDBNull(14) ? "" : reader.GetString(14),
                    BlockedClientApp = reader.IsDBNull(15) ? "" : reader.GetString(15),
                    BlockedLastTranStarted = reader.IsDBNull(16) ? null : reader.GetDateTime(16),
                    BlockingLastTranStarted = reader.IsDBNull(17) ? null : reader.GetDateTime(17),
                    MonitorLoop = reader.IsDBNull(18) ? (int?)null : reader.GetInt32(18),
                    /* Blocking-side identity — the DMV snapshot is the only blocking source on AWS RDS / when the
                       BPR threshold is unset, so surface it here too (the XE path already sets these). */
                    BlockingLoginName = reader.IsDBNull(19) ? "" : reader.GetString(19),
                    BlockingHostName = reader.IsDBNull(20) ? "" : reader.GetString(20),
                    BlockingClientApp = reader.IsDBNull(21) ? "" : reader.GetString(21),
                    /* #5632: the head blocker's evidence (the two stamps are the monitored server's local clock, stored raw). */
                    BlockingLoginTime = reader.IsDBNull(22) ? null : reader.GetDateTime(22),
                    BlockingLastRequestEndTime = reader.IsDBNull(23) ? null : reader.GetDateTime(23),
                    BlockingOpenTransactionCount = reader.IsDBNull(24) ? null : reader.GetInt32(24),
                    BlockingTranLogBytesUsed = reader.IsDBNull(25) ? null : reader.GetInt64(25),
                    SelfWait = !reader.IsDBNull(26) && reader.GetBoolean(26),
                    SessionScope = perDatabase && !reader.IsDBNull(2) ? reader.GetString(2) : "",
                    Source = BlockedProcessAlertRow.DmvSnapshotSource
                });
            }
        }

        /* Dedup + re-cap moved verbatim to the shared BlockedProcessReportMerge (Phase-5 slice B)
           so the Darling Postgres adapter reproduces EXACTLY these XE-preferred fallback semantics. */
        var dmvFilledPageStart = FilledPageStart(dmvItems, dmvFetch);
        BlockedProcessReportMerge.AppendDmvFallbackRows(items, dmvItems, cap);
        return dmvFilledPageStart;
    }

    /// <summary>
    /// Blocked/blocker pair rows for <see cref="BlockingChainReconstructor"/>. Internal because
    /// <see cref="BlockingPairRow"/> is (CS0050). The DuckDB read lock is not recursive.
    /// <see cref="Analysis.BlockingPairRowQuery.SpidFilter"/> keeps the apex consistent with the drill-down and fact
    /// collectors.
    /// </summary>
    internal async Task<List<BlockingPairRow>> GetBlockingPairRowsAsync(int serverId, DateTime start, DateTime end)
    {
        var rows = new List<BlockingPairRow>();

        /* #7256: the DMV snapshot arm below reads v_dmv_blocking_snapshots, which opens every archive file under the read
           lock. A window newer than that archive reads the hot table alone. The snapshot's event_time IS its collection
           time (one value, written by the collector from the run's CollectionTime), so the span on collection_time bounds
           the event_time filter. The plan is taken before the read lock, the way the drill-down takes it. */
        var plan = await PlanArchiveReadAsync(System.Threading.CancellationToken.None, new ArchiveWindow("dmv_blocking_snapshots", "collection_time", start));
        var sessionScope = await SessionScopeAsync(serverId);

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = sessionScope($@"
SELECT
    {PerformanceMonitorLite.Analysis.BlockingPairRowQuery.LeadingColumns},
    blocked_sql_text, blocking_sql_text,
    {PerformanceMonitorLite.Analysis.BlockingPairRowQuery.IdentityColumns},
    contentious_object,
    {PerformanceMonitorLite.Analysis.BlockingPairRowQuery.TrailingIdentityColumns}
FROM {StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time > $2 AND event_time <= $3 " + PerformanceMonitorLite.Analysis.BlockingPairRowQuery.SpidFilter)} AS ev
ORDER BY event_time DESC, collection_time DESC, blocked_report_id DESC
LIMIT 5000");

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = start });
        command.Parameters.Add(new DuckDBParameter { Value = end });

        using (var reader = await command.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
                rows.Add(PerformanceMonitorLite.Analysis.BlockingPairRowQuery.Read(reader));
        }

        // Always-on DMV blocking snapshot: merge in the fallback rows so the viewer works even when the
        // blocked-process-report XE captured nothing (threshold unset / AWS RDS). Same connection/lock.
        /* #2443: CancellationToken.None because the viewer genuinely has no pass to abandon — this
           read serves a person waiting at a grid, not an analysis pass with a budget or a service
           stop. Stated here rather than defaulted in the shared method, so the exception belongs to
           the caller that actually has it. */
        await PerformanceMonitorLite.Analysis.BlockingPairRowQuery.AppendDmvSnapshotRowsAsync(
            connection.CreateCommand, rows, serverId, start, end, sessionScope, System.Threading.CancellationToken.None, plan: plan);

        return rows;
    }

    /// <summary>
    /// Gets bucketed metrics from blocked process reports and the DMV snapshots for the time-range slicer, at the width <see cref="SlicerBuckets"/> picks for
    /// the window: a minute over a short window, an hour over a day.
    /// </summary>
    public async Task<List<TimeSliceBucket>> GetBlockingSlicerDataAsync(
        int serverId, int hoursBack, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null)
    {
        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);
        var bucketMinutes = SlicerBuckets.MinutesFor(startTime, endTime);
        var dbClause = BuildDbInClause(databaseNames, "database_name", 5, out var dbValues);
        /* $4 is the bucket width in minutes, on the grid every width of SlicerBuckets divides. */
        static string BucketOf(string column) => $"time_bucket(to_minutes(CAST($4 AS INTEGER)), {column}, {TrendBuckets.OriginSql})";

        /* DMV snapshot rows count only in a minute where their scope has no report (#13667, #14539), so nothing double-counts.
           The distinct counts run over the chosen rows of the whole bucket: one blocker seen in two minutes is one blocker. */
        command.CommandText = ApplySessionScope(@"
WITH bpr AS MATERIALIZED (
    SELECT
        DATE_TRUNC('minute', event_time) AS event_minute,
        " + BucketOf("event_time") + @" AS bucket,
        /*SCOPE:*/ AS session_scope,
        wait_time_ms, blocking_spid, blocked_spid, database_name
    FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time > $2 AND event_time <= $3 AND " + BlockingWaits.NotSelfWaitSql + dbClause) + @" AS ev
),
dmv AS (
    SELECT
        DATE_TRUNC('minute', collection_time) AS event_minute,
        " + BucketOf("collection_time") + @" AS bucket,
        /*SCOPE:*/ AS session_scope,
        wait_time_ms, blocking_spid, blocked_spid, database_name,
        " + BlockingWaits.SnapshotSessionRowSql("collection_time", "/*SCOPE:*/") + @" AS session_row
    FROM v_dmv_blocking_snapshots
    WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3 AND " + BlockingWaits.NotSelfWaitSql + dbClause + @"
),
chosen AS (
    SELECT bucket, session_scope, wait_time_ms, blocking_spid, blocked_spid, database_name, 1 AS session_row, false AS from_snapshots FROM bpr
    UNION ALL
    SELECT bucket, session_scope, wait_time_ms, blocking_spid, blocked_spid, database_name, session_row, true AS from_snapshots FROM dmv
    WHERE NOT EXISTS (SELECT 1 FROM bpr WHERE bpr.event_minute = dmv.event_minute AND bpr.session_scope = dmv.session_scope)
),
scopes AS (
    SELECT
        bucket,
        COUNT(*) FILTER (WHERE session_row = 1) AS event_count,
        COALESCE(SUM(wait_time_ms) FILTER (WHERE session_row = 1), 0) / 1000.0 AS total_wait_sec,
        COUNT(DISTINCT blocking_spid) AS distinct_blockers,
        COUNT(DISTINCT blocked_spid) AS distinct_blocked,
        COUNT(DISTINCT database_name) AS distinct_databases,
        BOOL_OR(from_snapshots) AS from_snapshots
    FROM chosen
    GROUP BY bucket, session_scope
)
SELECT
    bucket,
    CAST(SUM(event_count) AS BIGINT) AS event_count,
    SUM(total_wait_sec) AS total_wait_sec,
    CAST(SUM(distinct_blockers) AS BIGINT) AS distinct_blockers,
    CAST(SUM(distinct_blocked) AS BIGINT) AS distinct_blocked,
    CAST(SUM(distinct_databases) AS BIGINT) AS distinct_databases,
    BOOL_OR(from_snapshots) AS from_snapshots
FROM scopes
GROUP BY bucket
ORDER BY bucket", perDatabase);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var items = new List<TimeSliceBucket>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var eventCount = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1));
            items.Add(new TimeSliceBucket
            {
                BucketTime = reader.GetDateTime(0),
                SessionCount = eventCount,
                TotalCpu = reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
                TotalElapsed = reader.IsDBNull(3) ? 0 : ToDouble(reader.GetValue(3)),
                TotalReads = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                TotalLogicalReads = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
                Value = eventCount,
                FromSnapshots = reader.GetBoolean(6),
            });
        }

        return items;
    }

    /// <summary>
    /// Gets bucketed metrics from deadlocks for the time-range slicer, at the width <see cref="SlicerBuckets"/> picks for the window:
    /// a minute over a short window, an hour over a day.
    /// </summary>
    public async Task<List<TimeSliceBucket>> GetDeadlockSlicerDataAsync(
        int serverId, int hoursBack, DateTime? fromDate = null, DateTime? toDate = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);
        var bucketMinutes = SlicerBuckets.MinutesFor(startTime, endTime);
        /* $4 is the bucket width in minutes, on the grid every width of SlicerBuckets divides. */
        var bucket = $"time_bucket(to_minutes(CAST($4 AS INTEGER)), deadlock_time, {TrendBuckets.OriginSql})";

        command.CommandText = @"
SELECT
    " + bucket + @" AS bucket,
    " + StoredEventCopies.DeadlockDistinctCount + @" AS deadlock_count
FROM v_deadlocks AS dl
WHERE server_id = $1 AND deadlock_time > $2 AND deadlock_time <= $3
GROUP BY " + bucket + @"
ORDER BY bucket";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });

        var items = new List<TimeSliceBucket>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var count = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1));
            items.Add(new TimeSliceBucket
            {
                BucketTime = reader.GetDateTime(0),
                SessionCount = count,
                Value = count,
            });
        }

        return items;
    }

    /// <summary>
    /// #5098: whether the window has an XE report, with the predicate of the <c>bpr</c> arm of
    /// <see cref="GetBlockingTrendAsync"/> and <see cref="GetBlockingDurationStatsAsync"/>, so the note names the XE
    /// start when they drew XE alone. Excludes self-waits (#6705).
    /// </summary>
    public async Task<bool> HasBlockedProcessReportsInWindowAsync(int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        command.CommandText = "SELECT 1 FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time > $2 AND event_time <= $3 AND " + BlockingWaits.NotSelfWaitSql + dbClause) + " AS ev LIMIT 1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        using var reader = await command.ExecuteReaderAsync();
        return await reader.ReadAsync();
    }

    /// <summary>
    /// #5098: the earliest XE report in the window, for naming when capture started, so self-waits count here (#6705).
    /// </summary>
    public async Task<DateTime?> GetEarliestBlockedProcessReportInWindowAsync(int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        command.CommandText = "SELECT MIN(ev.event_time) FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time > $2 AND event_time <= $3" + dbClause) + " AS ev";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        return await command.ExecuteScalarAsync() is DateTime first ? first : null;
    }

    /// <summary>
    /// #5098: the threshold history over the window (on at start, first above-zero snapshot, zero seen before on),
    /// matching the Darling viewer's <c>BlockedProcessThresholdOnSql</c>. <c>capture_time</c> is UTC.
    /// </summary>
    public async Task<(bool OnAtWindowStart, DateTime? FirstOnInWindow, bool SawZeroSnapshot)> GetBlockedProcessThresholdOnAsync(int serverId, DateTime startUtc, DateTime endUtc)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
WITH before AS (
    SELECT c.value_in_use
    FROM v_server_config AS c
    WHERE c.server_id = $1 AND c.configuration_name = 'blocked process threshold (s)' AND c.capture_time <= $2
    ORDER BY c.capture_time DESC
    LIMIT 1),
inside AS (
    SELECT c.capture_time, c.value_in_use
    FROM v_server_config AS c
    WHERE c.server_id = $1 AND c.configuration_name = 'blocked process threshold (s)' AND c.capture_time > $2 AND c.capture_time <= $3),
first_on AS (
    SELECT MIN(i.capture_time) AS capture_time FROM inside AS i WHERE i.value_in_use > 0)
SELECT
    COALESCE((SELECT b.value_in_use > 0 FROM before AS b), FALSE),
    (SELECT f.capture_time FROM first_on AS f),
    EXISTS (SELECT 1 FROM before AS b WHERE b.value_in_use = 0)
        OR EXISTS (SELECT 1 FROM inside AS i CROSS JOIN first_on AS f
                   WHERE i.value_in_use = 0 AND (f.capture_time IS NULL OR i.capture_time < f.capture_time))";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });

        using var reader = await command.ExecuteReaderAsync();
        await reader.ReadAsync();
        return (reader.GetBoolean(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1), reader.GetBoolean(2));
    }

    /// <summary>
    /// #5098: where XE blocked process data starts, via
    /// <see cref="PerformanceMonitor.Common.BlockingThresholdCoverage.Combine"/>. Reads run sequentially and a throw
    /// is the caller's, so a failed probe costs only the note.
    /// </summary>
    public static async Task<DateTime?> CombineBlockingXeStartAsync(
        Func<Task<DateTime?>> collectorFloorOf, Func<Task<DateTime?>> earliestReportOf,
        Func<Task<(bool OnAtWindowStart, DateTime? FirstOnInWindow, bool SawZeroSnapshot)>> thresholdOf)
    {
        var collector = await collectorFloorOf();
        var report = await earliestReportOf();
        var threshold = await thresholdOf();
        return PerformanceMonitor.Common.BlockingThresholdCoverage.Combine(
            collector, report, threshold.OnAtWindowStart, threshold.FirstOnInWindow, threshold.SawZeroSnapshot);
    }

    /// <summary>#5098: the Blocking tab's XE start for a window: <see cref="CombineBlockingXeStartAsync"/> over this store.</summary>
    public Task<DateTime?> GetBlockingXeDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null) =>
        CombineBlockingXeStartAsync(
            () => GetQueryWindowFloorAsync(QueryWindowRelation.BlockedProcessReports, serverId, startUtc, endUtc, includeAlsoCovered: false),
            () => GetEarliestBlockedProcessReportInWindowAsync(serverId, startUtc, endUtc, databaseNames),
            () => GetBlockedProcessThresholdOnAsync(serverId, startUtc, endUtc));

    /// <summary>
    /// Where the data of the blocking trend and the blocking duration charts starts: the earlier of the XE start and the DMV snapshots'
    /// first coverage, since they draw the snapshots in every minute with no report (#14516, #14539).
    /// </summary>
    public async Task<DateTime?> GetBlockingDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null)
    {
        var reports = await GetBlockingXeDataStartAsync(serverId, startUtc, endUtc, databaseNames);
        var snapshots = await GetQueryWindowFloorAsync(QueryWindowRelation.DmvBlockingSnapshots, serverId, startUtc, endUtc, goodRunsOnly: true);
        return reports is null || snapshots < reports ? snapshots : reports;
    }

    /// <summary>
    /// Gets the blocking trend: blocked-process reports per minute (report rows, not blocked sessions, since one wait can
    /// write several reports, #7219). A minute where a scope has no report counts its blocked sessions in each DMV snapshot instead (#13667, #14516).
    /// </summary>
    public async Task<List<TrendPoint>> GetBlockingTrendAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null)
    {
        var perDatabase = await SessionIdsPerDatabaseAsync(serverId);
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);
        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);

        /* Use blocked_process_reports from XE session - more reliable than point-in-time snapshots
           Group by event_time (when blocking actually occurred) rather than collection_time */
        /* DMV snapshot rows count only in a minute where their scope has no report (#13667, #14516), so nothing double-counts.
           A session counts once in each snapshot, however many blockers it has. */
        command.CommandText = ApplySessionScope(@"
WITH bpr AS (
    SELECT DATE_TRUNC('minute', event_time) AS bucket, /*SCOPE:*/ AS session_scope, COUNT(*) AS incident_count, '" + BlockingWaits.ReportSource + @"' AS source
    FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time > $2 AND event_time <= $3 AND " + BlockingWaits.NotSelfWaitSql + dbClause) + @" AS ev
    GROUP BY 1, 2
),
dmv AS (
    SELECT DATE_TRUNC('minute', event_time) AS bucket, session_scope, COUNT(*) AS incident_count, '" + BlockingWaits.SnapshotSource + @"' AS source
    FROM (
        SELECT event_time, /*SCOPE:*/ AS session_scope,
            " + BlockingWaits.SnapshotSessionRowSql("event_time", "/*SCOPE:*/") + @" AS session_row
        FROM v_dmv_blocking_snapshots
        WHERE server_id = $1 AND event_time > $2 AND event_time <= $3 AND " + BlockingWaits.NotSelfWaitSql + dbClause + @"
    ) AS session_rows
    WHERE session_row = 1
    GROUP BY 1, 2
)
SELECT
    bucket,
    CAST(SUM(incident_count) AS BIGINT) AS incident_count,
    " + BlockingWaits.CombinedSourceSql + @" AS source
FROM (
    SELECT bucket, incident_count, source FROM bpr
    UNION ALL
    SELECT bucket, incident_count, source FROM dmv
    WHERE NOT EXISTS (SELECT 1 FROM bpr WHERE bpr.bucket = dmv.bucket AND bpr.session_scope = dmv.session_scope)
) AS arms
GROUP BY bucket
ORDER BY bucket", perDatabase);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var items = new List<TrendPoint>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new TrendPoint
            {
                Time = reader.GetDateTime(0),
                Count = reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1)),
                Source = reader.IsDBNull(2) ? null : reader.GetString(2)
            });
        }
        return items;
    }

    /// <summary>
    /// Gets deadlock trend (count of deadlocks per minute bucket).
    /// </summary>
    public async Task<List<TrendPoint>> GetDeadlockTrendAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        command.CommandText = @"
SELECT
    bucket,
    deadlock_count
FROM (
    SELECT
        DATE_TRUNC('minute', deadlock_time) AS bucket,
        " + StoredEventCopies.DeadlockDistinctCount + @" AS deadlock_count
    FROM v_deadlocks AS dl
    WHERE server_id = $1 AND deadlock_time > $2 AND deadlock_time <= $3
    GROUP BY DATE_TRUNC('minute', deadlock_time)
) sub
ORDER BY bucket";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        var items = new List<TrendPoint>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new TrendPoint
            {
                Time = reader.GetDateTime(0),
                Count = reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1))
            });
        }
        return items;
    }

    /* ───────────────── the denominator an empty trend needs (#2485) ───────────────── */

    /// <summary>
    /// Successful runs per blocking collector in the window. Edge tables give no rows both for "found nothing" and
    /// "never ran", and <c>collection_log</c> tells them apart. Both capture paths count, as
    /// <see cref="GetBlockingTrendAsync"/> unions them. Darling's twin
    /// <c>DarlingBlockingTrendReader.BlockingCaptureCountsSql</c> must stay in step.
    /// </summary>
    public Task<List<CollectorCaptureCount>> GetBlockingCaptureCountsAsync(
        int serverId, int hoursBack, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null) =>
        GetCaptureCountsAsync(serverId, hoursBack, "collector_name IN ('blocked_process_report', 'dmv_blocking_snapshot')", fromDate, toDate, asOfUtc);

    /// <summary>
    /// Successful runs of the deadlock collector inside the window. Deadlocks come only from the <c>deadlocks</c>
    /// collector's system_health read, so there is one capture path.
    /// </summary>
    public Task<List<CollectorCaptureCount>> GetDeadlockCaptureCountsAsync(
        int serverId, int hoursBack, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null) =>
        GetCaptureCountsAsync(serverId, hoursBack, "collector_name = 'deadlocks'", fromDate, toDate, asOfUtc);

    /// <summary>
    /// Whether either blocking collector ever ran successfully here, ignoring the window: tells a gap from "not
    /// collecting". Asks about runs, not events, because a server that never blocked has no event rows. Darling twin:
    /// <c>DarlingBlockingTrendReader.HasAnyBlockingCollectorRunAsync</c>.
    /// </summary>
    public Task<bool> HasAnyBlockingCollectorRunAsync(int serverId) =>
        HasAnyCaptureAsync(serverId, "collector_name IN ('blocked_process_report', 'dmv_blocking_snapshot')");

    /// <summary>Whether the deadlock collector has EVER run successfully for this server. See
    /// <see cref="HasAnyBlockingCollectorRunAsync"/> for why the question is asked at all.</summary>
    public Task<bool> HasAnyDeadlockCollectorRunAsync(int serverId) =>
        HasAnyCaptureAsync(serverId, "collector_name = 'deadlocks'");

    /// <summary>
    /// The shared body behind the two capture-count reads. The collector predicate is a compile-time literal from the two
    /// call sites, never caller input, so it is concatenated rather than bound.
    /// </summary>
    /* fromDate/toDate let a CALLER pin one instant across the trend read and this one. Resolving now
       independently in each means the two can straddle a row that arrives between them, and the whole
       point of asking both is that their answers are compared. Darling's twin takes explicit bounds
       for the same reason. */
    private async Task<List<CollectorCaptureCount>> GetCaptureCountsAsync(
        int serverId, int hoursBack, string collectorPredicate, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        command.CommandText = @"
SELECT
    collector_name,
    COUNT(*),
    MIN(collection_time),
    MAX(collection_time)
FROM v_collection_log
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   status = 'SUCCESS'
AND   " + collectorPredicate + @"
GROUP BY collector_name
ORDER BY collector_name";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        var items = new List<CollectorCaptureCount>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new CollectorCaptureCount(
                reader.GetString(0),
                reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
                reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                reader.IsDBNull(3) ? null : reader.GetDateTime(3)));
        }
        return items;
    }

    /// <summary>The shared body behind the two existence probes. Same literal-predicate contract as
    /// <see cref="GetCaptureCountsAsync"/>.</summary>
    private async Task<bool> HasAnyCaptureAsync(int serverId, string collectorPredicate)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT 1
FROM v_collection_log
WHERE server_id = $1
AND   status = 'SUCCESS'
AND   " + collectorPredicate + @"
LIMIT 1";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    /// <summary>
    /// The bucketed statement text (#4349, matching #4234/#4340's shape), pulled out of
    /// <see cref="GetLockWaitTrendAsync"/> so its shape is checkable without a live DuckDB.
    /// </summary>
    internal static readonly string LockWaitTrendSql = $@"
WITH raw AS
(
    SELECT
        collection_time,
        wait_type,
        delta_wait_time_ms,
        /* #3540: the STORED interval where the row has one; 0 (no delta knowable) becomes NULL through NULLIF
           and the reader drops the row rather than reading 0.00. NULL (a pre-v60 row) falls back to the LAG. */
        CASE WHEN sample_interval_seconds IS NULL
             THEN extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (PARTITION BY wait_type ORDER BY collection_time))))
             ELSE NULLIF(sample_interval_seconds, 0)
        END AS interval_seconds
    FROM v_wait_stats
    WHERE server_id = $1
    AND   wait_type LIKE 'LCK%'
    /* A pre-v60 row takes its interval from the row before it, so the row stamped on $2 is read as that predecessor only:
       the read below drops it, and every row it returns was collected in ($2, $3]. */
    AND   collection_time >= $2
    AND   collection_time <= $3
),
rated AS
(
    SELECT
        collection_time,
        wait_type,
        CASE WHEN interval_seconds > 0 AND delta_wait_time_ms >= 0 THEN delta_wait_time_ms END AS rated_wait_ms,
        CASE WHEN interval_seconds > 0 AND delta_wait_time_ms >= 0 THEN interval_seconds END AS rated_seconds
    FROM raw
    WHERE collection_time > $2
)
SELECT
    wait_type,
    GREATEST(time_bucket(to_minutes(CAST($4 AS INTEGER)), collection_time, {TrendBuckets.OriginSql}), $2) AS bucket_start,
    SUM(rated_wait_ms) / SUM(rated_seconds) AS wait_time_ms_per_second,
    MIN(collection_time) AS first_collection_time,
    COUNT(*) AS collection_count
FROM rated
GROUP BY wait_type, 2
HAVING COUNT(rated_seconds) > 0
ORDER BY wait_type, 2";

    /// <summary>
    /// LCK% wait trend as per-second rates by wait type.
    ///
    /// <para>#2484: <paramref name="asOfUtc"/> anchors the MCP window (#4766). collection_time is UTC.</para>
    /// <para>#4349: each series is bucketed to <see cref="TrendBudget.Chart"/>'s budget, and single-collection buckets
    /// keep their raw time.</para>
    /// </summary>
    public async Task<List<LockWaitTrendPoint>> GetLockWaitTrendAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endTime - startTime).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        command.CommandText = LockWaitTrendSql;

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });

        var rows = new List<(string WaitType, DateTime BucketStart, DateTime FirstCollectionTime, double Rate)>();
        var everyBucketSingleton = true;

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            if (Convert.ToInt64(reader.GetValue(4)) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.IsDBNull(0) ? string.Empty : reader.GetString(0),
                reader.GetDateTime(1),
                reader.GetDateTime(3),
                reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2))));
        }

        var items = new List<LockWaitTrendPoint>();
        foreach (var row in rows)
        {
            items.Add(new LockWaitTrendPoint
            {
                CollectionTime = everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                WaitType = row.WaitType,
                WaitTimeMsPerSecond = row.Rate
            });
        }
        return items;
    }
}

/// <summary>
/// One collector's successful run count inside a window, with the first and last of those runs: the denominator an empty
/// blocking or deadlock trend needs (#2485). Darling's twin is <c>DarlingBlockingTrendReader.CaptureCount</c>.
/// </summary>
public sealed record CollectorCaptureCount(string CollectorName, long Runs, DateTime? FirstRunAt, DateTime? LastRunAt);

public class LockWaitTrendPoint
{
    public DateTime CollectionTime { get; set; }
    public string WaitType { get; set; } = string.Empty;
    public double WaitTimeMsPerSecond { get; set; }
}

public class TrendPoint
{
    public DateTime Time { get; set; }
    public int Count { get; set; }

    /// <summary>#5244: which collector answered, "blocked-process-report" or "DMV snapshot", set only by the blocking trend read.</summary>
    public string? Source { get; set; }
}

/// <summary>
/// Lite's deadlock grid row. Alert-consumed members are on <see cref="DeadlockAlertRow"/>.
/// </summary>
public class DeadlockRow : DeadlockAlertRow
{
    public DateTime CollectionTime { get; set; }
    public DateTime? DeadlockTime { get; set; }

    /// <summary>The database the deadlock was captured for. On an Azure SQL Database <c>master</c> target
    /// this is the user database whose deadlock it is.</summary>
    public string? DatabaseName { get; set; }
}

/// <summary>
/// One parsed process per deadlock graph.
///
/// <para>The timestamps are in different frames: <c>DeadlockTime</c> is XE naive UTC
/// (<see cref="ServerTimeHelper.FormatServerTime"/>), <c>LastTranStarted</c> is SQL Server's local clock
/// (<see cref="ServerTimeHelper.FormatServerClock"/>). No clock-frame test covers this pair.</para>
/// </summary>
public class DeadlockProcessDetail : DeadlockProcessInfo
{
    public string DeadlockTimeLocal => ServerTimeHelper.FormatServerTime(DeadlockTime);
    public string VictimDisplay => IsVictim ? "Victim" : "";
    public string WaitTimeFormatted => WaitTime > 0 ? $"{WaitTime:N0} ms" : "";
    public string LastTranStartedLocal => ServerTimeHelper.FormatServerClock(LastTranStarted);

    /* The database the collector stored for the whole deadlock, not this process's own. */
    private string? _storedDatabaseName;

    /// <summary>
    /// The database a process's plan is read in: <paramref name="graphDatabase"/>, else on an Azure SQL Database the one the collector stored,
    /// because a deadlock there stays inside one database (#13652). Elsewhere the plan cache is server-wide and the graph's answer stands.
    /// </summary>
    internal string PlanDatabaseName(string? graphDatabase, int engineEdition)
        => (string.IsNullOrWhiteSpace(graphDatabase) && engineEdition == PerformanceMonitor.Collectors.CollectorEngineCapability.AzureSqlDatabaseEngineEdition
            ? _storedDatabaseName
            : graphDatabase) ?? "";

    /// <summary>
    /// Parses a list of <see cref="DeadlockRow"/> into per-process detail rows via the shared
    /// <see cref="DeadlockGraphProcessParser"/>. Lite never captures a victim plan, so the plan input is null.
    /// </summary>
    public static List<DeadlockProcessDetail> ParseFromRows(List<DeadlockRow> rows)
        => rows.SelectMany(r =>
        {
            var processes = DeadlockGraphProcessParser.Parse<DeadlockProcessDetail>(
                new[] { new DeadlockGraphInput(r.DeadlockGraphXml, r.DeadlockTime, r.VictimSqlText, null) });
            processes.ForEach(p => p._storedDatabaseName = r.DatabaseName);
            return processes;
        }).ToList();
}

/// <summary>
/// The Blocked Process Reports grid's rows plus where a capped read stops the grid being complete (#4966).
/// </summary>
/// <param name="Rows">Merged rows, newest first, at most <see cref="LocalDataService.BlockedProcessReportGridCap"/>
/// for a grid read.</param>
/// <param name="CappedSourceStartUtc">Oldest event time of the source that filled its cap (the later if both), else
/// null.</param>
public sealed record BlockedProcessReportsRead(List<BlockedProcessReportRow> Rows, DateTime? CappedSourceStartUtc);

/// <summary>
/// Lite's blocked-process grid row. Alert-consumed members are on <see cref="BlockedProcessAlertRow"/>.
/// </summary>
public class BlockedProcessReportRow : BlockedProcessAlertRow
{
    /// <summary>#12805: the Source column's words.</summary>
    public string? SourceLabel => PerformanceMonitor.Ui.BlockingSourceLabel.Words(Source);

    public DateTime CollectionTime { get; set; }
    public int BlockedEcid { get; set; }
    public int BlockingEcid { get; set; }
    public int? MonitorLoop { get; set; }

    public string WaitResource { get; set; } = "";
    public string BlockedStatus { get; set; } = "";
    public string BlockedIsolationLevel { get; set; } = "";
    /* #13737: a report's figures. Null on a snapshot row, which does not collect them. */
    public long? BlockedLogUsed { get; set; }
    public int? BlockedTransactionCount { get; set; }
    public string BlockedClientApp { get; set; } = "";
    public string BlockedHostName { get; set; } = "";
    public string BlockedLoginName { get; set; } = "";
    public string BlockingIsolationLevel { get; set; } = "";
    public string BlockingClientApp { get; set; } = "";
    public string BlockingHostName { get; set; } = "";
    public string BlockingLoginName { get; set; } = "";
    public string BlockedTransactionName { get; set; } = "";
    public string BlockingTransactionName { get; set; } = "";
    public DateTime? BlockedLastTranStarted { get; set; }
    public DateTime? BlockingLastTranStarted { get; set; }
    public DateTime? BlockedLastBatchStarted { get; set; }
    public DateTime? BlockingLastBatchStarted { get; set; }
    public DateTime? BlockedLastBatchCompleted { get; set; }
    public DateTime? BlockingLastBatchCompleted { get; set; }
    /* #13737: 0 is the default priority, so a row that did not measure it is null. */
    public int? BlockedPriority { get; set; }
    public int? BlockingPriority { get; set; }

    /* #5632: the head blocker's evidence. The login time, last request end time and log bytes are DMV-snapshot rows only (null on an XE report row unless a
       same-minute DMV row for the pair was folded into it by BlockedProcessReportMerge). The open transaction count (#7497) is also on a report row, from
       the report's trancount for the blocking process, and a folded DMV value fills it only when it is null. The two stamps are the monitored server's local clock, stored raw. */
    public DateTime? BlockingLoginTime { get; set; }
    public DateTime? BlockingLastRequestEndTime { get; set; }
    public long? BlockingTranLogBytesUsed { get; set; }

    /// <inheritdoc/>
    public override void FillHeadEvidenceFrom(BlockedProcessAlertRow dmvRow)
    {
        if (dmvRow is not BlockedProcessReportRow dmv) return;
        BlockingLastTranStarted ??= dmv.BlockingLastTranStarted;
        BlockingLoginTime ??= dmv.BlockingLoginTime;
        BlockingLastRequestEndTime ??= dmv.BlockingLastRequestEndTime;
        BlockingOpenTransactionCount ??= dmv.BlockingOpenTransactionCount;
        BlockingTranLogBytesUsed ??= dmv.BlockingTranLogBytesUsed;
    }

    /* #5632 part 4: the grid's text for the four. The two stamps are the monitored server's own clock, so they take the server-clock
       renderer (not the UTC one EventTime uses); a NULL is an empty cell, and the columns sort on the numbers above, not on this text. */
    public string BlockingLoginTimeLocal => ServerTimeHelper.FormatServerClock(BlockingLoginTime);
    public string BlockingLastRequestEndTimeLocal => ServerTimeHelper.FormatServerClock(BlockingLastRequestEndTime);
    public string BlockingOpenTransactionCountText => BlockingHeadEvidenceText.FormatCount(BlockingOpenTransactionCount);
    public string BlockingTranLogBytesUsedText => BlockingHeadEvidenceText.FormatLogBytes(BlockingTranLogBytesUsed);

    public string EventTimeLocal => ServerTimeHelper.FormatServerTime(EventTime);
    public string WaitTimeFormatted => WaitTimeMs < 1000 ? $"{WaitTimeMs} ms" : $"{WaitTimeMs / 1000.0:F1} sec";
    public bool IsLongBlock => WaitTimeMs > 30000;
    /* EventTime above is the XE @timestamp and is naive UTC. These three are attributes of the
       blocked-process report XML, which SQL Server writes in the monitored server's own clock, so
       they take the server-clock renderer instead: one row, two frames, two renderers. */
    public string BlockedLastTranStartedLocal => ServerTimeHelper.FormatServerClock(BlockedLastTranStarted);
    public string BlockedLastBatchStartedLocal => ServerTimeHelper.FormatServerClock(BlockedLastBatchStarted);
    public string BlockedLastBatchCompletedLocal => ServerTimeHelper.FormatServerClock(BlockedLastBatchCompleted);
}

public class QuerySnapshotRow
{
    /// <summary>Gates "Get Actual Plan (re-run)" in the query grids' plan menu — the re-run executes this row's
    /// query text (ServerTab.Plans.cs). Row types the re-run handler has no case for simply omit this property,
    /// so the menu item's binding falls back to Collapsed and the verb is hidden rather than silently no-op.</summary>
    public bool CanGetActualPlan => !string.IsNullOrEmpty(QueryText);

    /// <summary>The stored row's own number, for the click that reads its plan (#13796). Null for a row that is not stored.</summary>
    public long? CollectionId { get; set; }
    public int SessionId { get; set; }
    public string DatabaseName { get; set; } = "";
    public string ElapsedTimeFormatted { get; set; } = "";
    public string QueryText { get; set; } = "";
    public string Status { get; set; } = "";
    public int BlockingSessionId { get; set; }
    public string WaitType { get; set; } = "";
    public long WaitTimeMs { get; set; }
    public long CpuTimeMs { get; set; }
    public long TotalElapsedTimeMs { get; set; }
    public long Reads { get; set; }
    public long Writes { get; set; }
    public long LogicalReads { get; set; }
    public double GrantedQueryMemoryGb { get; set; }
    public string TransactionIsolationLevel { get; set; } = "";
    public int Dop { get; set; }
    public int ParallelWorkerCount { get; set; }
    public string WaitResource { get; set; } = "";
    public DateTime CollectionTime { get; set; }
    public string? QueryPlan { get; set; }
    public string? LiveQueryPlan { get; set; }
    public string LoginName { get; set; } = "";
    public string HostName { get; set; } = "";
    public string ProgramName { get; set; } = "";
    public int OpenTransactionCount { get; set; }
    public decimal PercentComplete { get; set; }
    public string QueryHash { get; set; } = "";

    /// <summary>Some row in the SAME capture names this session as its blocker (#3541 A13) — the reason a
    /// WAITFOR row can be on the MCP page. Set by <see cref="LocalDataService.GetActiveQueriesPageAsync"/> only.</summary>
    public bool IsHeadBlocker { get; set; }

    /// <summary>For a victim: its blocker had a row in the same capture at all. False is the idle
    /// open-transaction head blocker sys.dm_exec_requests never lists. MCP read only.</summary>
    public bool BlockerInCapture { get; set; }

    /// <summary>For a victim: its blocker also passes the caller's filters, so it is in the population the
    /// page is drawn from (it may still be past the page — the tool checks that). MCP read only.</summary>
    public bool BlockerInPopulation { get; set; }

    /// <summary>
    /// False when this capture is known to have no plan. A bulk read makes it true for every row, as DuckDB answers <c>query_plan IS NOT NULL</c> only by
    /// loading the plans themselves, from the table as from Parquet (#13796). The click reads the plan (#4239), or says that none was stored.
    /// </summary>
    public bool HasQueryPlan { get; set; }
    /// <summary>See <see cref="HasQueryPlan"/> — the same independence, for <see cref="LiveQueryPlan"/>.</summary>
    public bool HasLiveQueryPlan { get; set; }
    public string CollectionTimeLocal => CollectionTime == DateTime.MinValue ? "" : ServerTimeHelper.FormatServerTime(CollectionTime);

    // Sessions this session is blocking at the same collection_time (SQL-derived in the
    // snapshot queries; Chain mode overwrites it with the chain walker's transitive count)
    public int BlockedSessionCount { get; set; }

    // Wait-drilldown triage columns collected from dm_exec_query_memory_grants,
    // session/task tempdb space usage, and dm_tran_* (schema v34)
    public double RequestedMemoryMb { get; set; }
    public double UsedMemoryMb { get; set; }
    public double MaxUsedMemoryMb { get; set; }
    public double TempdbCurrentMb { get; set; }
    public double TempdbAllocationsMb { get; set; }
    public double TranLogUsedMb { get; set; }
    public DateTime? TranStartTime { get; set; }
    public int RequestId { get; set; }

    /// <summary>The rows the wait drill-down's read matched before its cap, the same on every row of the read (#13459).</summary>
    public long MatchedRowCount { get; set; }
    /// <summary>The transaction begin time, empty when the request has no open transaction.
    /// <c>query_snapshots.tran_start_time</c> is <c>MIN(transaction_begin_time)</c> off
    /// <c>sys.dm_tran_active_transactions</c>, the server's own wall clock rather than naive UTC, so it renders through
    /// <see cref="ServerTimeHelper.FormatServerClock"/>.</summary>
    public string TranStartTimeLocal => ServerTimeHelper.FormatServerClock(TranStartTime);

    // Chain mode — set by WaitDrillDownWindow when showing head blockers
    public string ChainBlockingPath { get; set; } = "";
}
