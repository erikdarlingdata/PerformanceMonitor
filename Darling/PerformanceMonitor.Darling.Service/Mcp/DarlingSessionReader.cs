/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Service-side reads for the session MCP tools (<see cref="DarlingMcpSessionTools"/>), over the same collected data as Lite, so the
/// MCP host never references the WPF viewer project. All are stored reads keyed by <c>server_id</c>.
/// <para>get_session_stats reads the latest per-application snapshot from <c>v_session_stats</c>. get_active_queries and
/// get_waiting_tasks read base tables (there is no <c>v_waiting_tasks</c>). The collector writes <c>resource_description</c> NULL.
/// SQL strings are public consts so tests can pin them without a live Postgres.</para>
/// </summary>
internal static class DarlingSessionReader
{
    /* ─────────────────────────── result rows ─────────────────────────── */

    /// <summary>One captured query snapshot — the columns Lite's get_active_queries surfaces.</summary>
    public sealed record ActiveQueryRow(
        DateTime CollectionTime, int SessionId, string? DatabaseName, string? Status, long CpuTimeMs,
        long TotalElapsedTimeMs, string? ElapsedTimeFormatted, long LogicalReads, long Reads, long Writes,
        string? WaitType, long WaitTimeMs, int BlockingSessionId, int Dop, int ParallelWorkerCount,
        double GrantedQueryMemoryGb, string? TransactionIsolationLevel, int OpenTransactionCount,
        string? LoginName, string? HostName, string? ProgramName, string? QueryText)
    {
        /// <summary>Some row in the SAME capture names this session as its blocker (#3541 A13) — the reason a
        /// WAITFOR row can be on the page.</summary>
        public bool IsHeadBlocker { get; init; }

        /// <summary>For a victim: its blocker had a row in the same capture at all. False is the idle
        /// open-transaction head blocker sys.dm_exec_requests never lists.</summary>
        public bool BlockerInCapture { get; init; }

        /// <summary>For a victim: its blocker also passes the caller's filters, so it is in the population the
        /// page is drawn from (it may still be past the page — the tool checks that).</summary>
        public bool BlockerInPopulation { get; init; }

        /// <summary>The lock or page the request waits on (the stored wait_resource); null when none.</summary>
        public string? WaitResource { get; init; }

        /// <summary>Progress of a long-running command (the stored percent_complete); null when the engine reports none.</summary>
        public double? PercentComplete { get; init; }

        /// <summary>The request's query hash as captured; null when absent.</summary>
        public string? QueryHash { get; init; }

        /// <summary>The request id as captured (#5228); null when the snapshot stored none. The plan read keys
        /// on it, a NULL matching <c>request_id = 0</c>, so a caller omitting it still finds the row.</summary>
        public int? RequestId { get; init; }

        /// <summary>The snapshot carries an estimated plan (#5228) — a presence flag, never the XML, which
        /// <c>get_active_query_plan_xml</c> reads on demand.</summary>
        public bool HasQueryPlan { get; init; }

        /// <summary>The snapshot carries a live/actual plan (#5228); see <see cref="HasQueryPlan"/>.</summary>
        public bool HasLiveQueryPlan { get; init; }

        /// <summary>Current tempdb space held by the session in MB (#10350); null when not captured or zero.</summary>
        public double? TempdbCurrentMb { get; init; }

        /// <summary>Transaction log space used by the session in MB (#10350); null when not captured or zero.</summary>
        public double? TranLogUsedMb { get; init; }

        /// <summary>Open transaction start time converted to naive UTC via the server clock (#10350); null when no open transaction.</summary>
        public DateTime? TranStartTimeUtc { get; init; }
    }

    /// <summary>One waiting-task snapshot row.</summary>
    public sealed record WaitingTaskRow(
        DateTime CollectionTime, int SessionId, string? WaitType, long WaitDurationMs,
        int? BlockingSessionId, string? ResourceDescription, string? DatabaseName,
        int ThreadCount = 1, bool IntraQueryParallelism = false, IReadOnlyList<int>? BlockingSessionIds = null);

    /* ─────────────────────────── session stats (latest snapshot, per application) ─────────────────────────── */

    /* ─────────────────────────── session stats: moved to Storage (#6388) ─────────────────────────── */

    /// <summary>The latest-snapshot read, now <see cref="DarlingSessionStatsReader.LatestSql"/> in Storage so the Viewer reads
    /// the same text (#6388).</summary>
    public const string LatestSessionStatsSql = DarlingSessionStatsReader.LatestSql;

    public static Task<List<SessionStatRow>> GetLatestSessionStatsAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default) =>
        DarlingSessionStatsReader.GetLatestAsync(postgres, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken);


    /* ─────────────────────────── active queries (query snapshots over the window) ─────────────────────────── */

    /// <summary>
    /// The row test for a snapshot row's membership in the population: the WAITFOR trim, then the database, query tag, blocking_only,
    /// wait_type and include-monitor filters ($5 to $8). The row read, count, blocker probe and snapshot list share this text, so a listed
    /// snapshot holds exactly the table's rows (#6302). A monitor or WAITFOR session heading a chain stays. NULL program names are never
    /// hidden (#7573).
    /// </summary>
    private static string PopulationPredicate(string row, string head) => $$"""
        ({{row}}.query_text IS NULL OR {{PerformanceMonitor.Common.WaitForText.Before}}{{row}}.query_text{{PerformanceMonitor.Common.WaitForText.After}} OR {{head}}.session_id IS NOT NULL)
            {{DatabaseFilter.All.Clause(row + ".database_name", 5)}}
            /*TAG:hash:{{row}}.query_hash*/
            AND   (NOT $6::boolean OR {{row}}.blocking_session_id > 0 OR {{head}}.session_id IS NOT NULL)
            AND   ($7::text IS NULL OR upper({{row}}.wait_type) IN (upper($7), upper($7) || ' '))
            AND   ($8::boolean OR {{head}}.session_id IS NOT NULL OR {{PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramPredicate(row + ".program_name")}})
        """;

    /// <summary>
    /// The (capture, session) pairs some other session in the same capture points at, over the window at $1, $2 and $3. Keys only, so the set stays small beside the
    /// window's wide rows. A session naming itself is not its own victim. Materialized so the row read, its count and its blocker probe share one copy.
    /// </summary>
    private static readonly string HeadBlockersCte = $"""
        heads AS MATERIALIZED (
            SELECT DISTINCT collection_time, blocking_session_id AS session_id, {SnapshotSessionScope.Of("")} AS session_scope
            FROM query_snapshots
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   blocking_session_id > 0
            AND   blocking_session_id <> session_id
        )
        """;

    /// <summary>
    /// The snapshot list's population (#6302, #9148): <c>window_rows</c> (the server's snapshots in $2..$3), the head blockers, and <c>population</c> (the row test above).
    /// The list needs only the capture time and a count, but three CTEs read <c>window_rows</c>, so the planner's default materializes every row with all its
    /// columns, query text included, and a week of that spills to temp files. Inlined, each read takes only the columns it uses and the text is decompressed once for the trim.
    /// </summary>
    private static readonly string ActiveQuerySnapshotsPopulationCtes = PopulationCtes();

    private static string PopulationCtes() => $$"""
        WITH window_rows AS NOT MATERIALIZED (
            SELECT
                collection_time,
                session_id,
                database_name,
                status,
                cpu_time_ms,
                total_elapsed_time_ms,
                elapsed_time_formatted,
                logical_reads,
                reads,
                writes,
                wait_type,
                wait_time_ms,
                blocking_session_id,
                dop,
                parallel_worker_count,
                CAST(granted_query_memory_gb AS double precision) AS granted_query_memory_gb,
                transaction_isolation_level,
                open_transaction_count,
                login_name,
                host_name,
                program_name,
                query_text,
                wait_resource,
                CAST(percent_complete AS double precision) AS percent_complete,
                query_hash,
                request_id,
                (query_plan IS NOT NULL) AS has_query_plan,
                (live_query_plan IS NOT NULL) AS has_live_query_plan
            FROM query_snapshots
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        ),
        heads AS (
            /* (capture, session) pairs some OTHER session in the SAME capture points at. A session naming itself is not its own victim. */
            SELECT DISTINCT collection_time, blocking_session_id AS session_id, {{SnapshotSessionScope.Of("")}} AS session_scope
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
                    AND   {{SnapshotSessionScope.Of("b.")}} = {{SnapshotSessionScope.Of("w.")}}
                ) AS blocker_in_capture
            FROM window_rows AS w
            LEFT JOIN heads AS h
              ON  h.collection_time = w.collection_time
              AND h.session_id = w.session_id
              AND h.session_scope = {{SnapshotSessionScope.Of("w.")}}
            WHERE {{PopulationPredicate("w", "h")}}
        )
        """;

    /// <summary>
    /// Captured query snapshots over the window, from the base <c>query_snapshots</c> table. $1 server_id, $2/$3 window (naive UTC),
    /// $4 row cap, $5 databases (<c>text[]</c>, NULL = all, #5245), $6 blocking_only, $7 wait_type (NULL = all, #5235).
    /// <para>Every filter is in the statement (#3541), so <c>population_count</c> counts filtered rows. The cap is fetched at
    /// <c>limit + 1</c> to observe truncation. Ties break on session and request id.</para>
    /// <para>#10110: nothing wide is held. The count is its own aggregate, not <c>COUNT(*) OVER ()</c>, which keeps every row in a
    /// tuplestore and hits <c>temp_file_limit</c> (53400). The page is a top-N sort of keys only, and a second scan reads the columns
    /// with the keys as an <c>InitPlan</c> array and a time lower bound, keeping chunk exclusion without per-row decompression.</para>
    /// <para>Head blockers are never stripped: the classic one is in <c>WAITFOR</c> with an open transaction, so a row named as a blocker
    /// in the SAME capture is kept (session ids are reused across captures).</para>
    /// <para><c>blocker_in_capture</c> is FALSE when the blocker has no row there (idle in an open transaction), and
    /// <c>blocker_in_population</c> is FALSE when it fails the caller's filters.</para>
    /// <para>wait_type matches the request's own wait exactly, case ignored, <c>%</c> and <c>_</c> literal, with and without a trailing
    /// space that some stored rows carry.</para>
    /// </summary>
    public static readonly string ActiveQueriesSql = ActiveQueriesStatement(
        x => $"{x}.collection_time DESC, {x}.cpu_time_ms DESC, {x}.session_id, {x}.request_id");

    /// <summary><see cref="ActiveQueriesSql"/> cut by the wait drill-down's figure instead of by time (#13459).</summary>
    internal static string RankedActiveQueriesSql(string sortProperty) => ActiveQueriesStatement(
        x => $"{x}.{WaitDrillDownHelper.SortColumn(sortProperty)} DESC NULLS LAST, {x}.collection_time DESC, {x}.session_id, {x}.request_id");

    /// <summary>
    /// The full rows of a lock drill-down's head blockers (#13459), in <see cref="ActiveQueriesSql"/>'s columns. $1 server_id, $2/$3 first and last
    /// snapshot of a head, $4 their collection_ids. One scan: every row is a head, so nothing is counted and no blocker is looked up. A head
    /// names itself as its blocker, or no session.
    /// </summary>
    internal const string HeadBlockerRowsSql = """
        SELECT
            w.collection_time,
            w.session_id,
            w.database_name,
            w.status,
            w.cpu_time_ms,
            w.total_elapsed_time_ms,
            w.elapsed_time_formatted,
            w.logical_reads,
            w.reads,
            w.writes,
            w.wait_type,
            w.wait_time_ms,
            w.blocking_session_id,
            w.dop,
            w.parallel_worker_count,
            CAST(w.granted_query_memory_gb AS double precision) AS granted_query_memory_gb,
            w.transaction_isolation_level,
            w.open_transaction_count,
            w.login_name,
            w.host_name,
            w.program_name,
            w.query_text,
            TRUE AS is_head_blocker,
            (w.blocking_session_id = w.session_id) AS blocker_in_capture,
            (w.blocking_session_id = w.session_id) AS blocker_in_population,
            CAST(cardinality($4) AS bigint) AS population_count,
            w.wait_resource,
            CAST(w.percent_complete AS double precision) AS percent_complete,
            w.query_hash,
            w.request_id,
            (w.query_plan IS NOT NULL) AS has_query_plan,
            (w.live_query_plan IS NOT NULL) AS has_live_query_plan,
            CAST(w.tempdb_current_mb AS double precision) AS tempdb_current_mb,
            CAST(w.tran_log_used_mb AS double precision) AS tran_log_used_mb,
            w.tran_start_time
        FROM query_snapshots AS w
        WHERE w.server_id = $1
        AND   w.collection_time >= $2
        AND   w.collection_time <= $3
        AND   w.collection_id = ANY ($4)
        ORDER BY w.collection_time DESC, w.cpu_time_ms DESC, w.session_id, w.request_id
        """;

    private static string ActiveQueriesStatement(Func<string, string> order) => $$"""
        WITH {{HeadBlockersCte}},
        matched_count AS (
            SELECT COUNT(*) AS total_count
            FROM query_snapshots AS w
            LEFT JOIN heads AS h
              ON  h.collection_time = w.collection_time
              AND h.session_id = w.session_id
              AND h.session_scope = {{SnapshotSessionScope.Of("w.")}}
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
            AND   {{PopulationPredicate("w", "h")}}
        ),
        page AS MATERIALIZED (
            SELECT
                w.collection_time,
                w.collection_id
            FROM query_snapshots AS w
            LEFT JOIN heads AS h
              ON  h.collection_time = w.collection_time
              AND h.session_id = w.session_id
              AND h.session_scope = {{SnapshotSessionScope.Of("w.")}}
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
            AND   {{PopulationPredicate("w", "h")}}
            ORDER BY {{order("w")}}
            LIMIT $4
        )
        SELECT
            p.collection_time,
            p.session_id,
            p.database_name,
            p.status,
            p.cpu_time_ms,
            p.total_elapsed_time_ms,
            p.elapsed_time_formatted,
            p.logical_reads,
            p.reads,
            p.writes,
            p.wait_type,
            p.wait_time_ms,
            p.blocking_session_id,
            p.dop,
            p.parallel_worker_count,
            p.granted_query_memory_gb,
            p.transaction_isolation_level,
            p.open_transaction_count,
            p.login_name,
            p.host_name,
            p.program_name,
            p.query_text,
            p.is_head_blocker,
            EXISTS (
                SELECT 1
                FROM query_snapshots AS b
                WHERE b.server_id = $1
                AND   b.collection_time = p.collection_time
                AND   b.session_id = p.blocking_session_id
                AND   {{SnapshotSessionScope.Of("b.")}} = {{SnapshotSessionScope.Of("p.")}}
            ) AS blocker_in_capture,
            EXISTS (
                SELECT 1
                FROM query_snapshots AS q
                LEFT JOIN heads AS hq
                  ON  hq.collection_time = q.collection_time
                  AND hq.session_id = q.session_id
                  AND hq.session_scope = {{SnapshotSessionScope.Of("q.")}}
                WHERE q.server_id = $1
                AND   q.collection_time = p.collection_time
                AND   q.session_id = p.blocking_session_id
                AND   {{SnapshotSessionScope.Of("q.")}} = {{SnapshotSessionScope.Of("p.")}}
                AND   {{PopulationPredicate("q", "hq")}}
            ) AS blocker_in_population,
            (SELECT total_count FROM matched_count) AS population_count,
            p.wait_resource,
            p.percent_complete,
            p.query_hash,
            p.request_id,
            p.has_query_plan,
            p.has_live_query_plan,
            p.tempdb_current_mb,
            p.tran_log_used_mb,
            p.tran_start_time
        FROM (
            SELECT
                w.collection_time,
                w.session_id,
                w.database_name,
                w.status,
                w.cpu_time_ms,
                w.total_elapsed_time_ms,
                w.elapsed_time_formatted,
                w.logical_reads,
                w.reads,
                w.writes,
                w.wait_type,
                w.wait_time_ms,
                w.blocking_session_id,
                w.dop,
                w.parallel_worker_count,
                CAST(w.granted_query_memory_gb AS double precision) AS granted_query_memory_gb,
                w.transaction_isolation_level,
                w.open_transaction_count,
                w.login_name,
                w.host_name,
                w.program_name,
                w.query_text,
                (h.session_id IS NOT NULL) AS is_head_blocker,
                w.wait_resource,
                CAST(w.percent_complete AS double precision) AS percent_complete,
                w.query_hash,
                w.request_id,
                (w.query_plan IS NOT NULL) AS has_query_plan,
                (w.live_query_plan IS NOT NULL) AS has_live_query_plan,
                CAST(w.tempdb_current_mb AS double precision) AS tempdb_current_mb,
                CAST(w.tran_log_used_mb AS double precision) AS tran_log_used_mb,
                w.tran_start_time
            FROM query_snapshots AS w
            LEFT JOIN heads AS h
              ON  h.collection_time = w.collection_time
              AND h.session_id = w.session_id
              AND h.session_scope = {{SnapshotSessionScope.Of("w.")}}
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
            AND   w.collection_time >= (SELECT min(collection_time) FROM page)
            AND   w.collection_id = ANY (ARRAY(SELECT collection_id FROM page))
            AND   {{PopulationPredicate("w", "h")}}
        ) AS p
        ORDER BY {{order("p")}}
        LIMIT $4
        """;

    /// <summary>One snapshot row's memory grant and tempdb allocation figures, which only the wait drill-down shows.</summary>
    public sealed record DrillDownMemory(double? RequestedMb, double? UsedMb, double? MaxUsedMb, double? TempdbAllocationsMb);

    /// <summary>#12805: those figures for the rows of a drill-down page, by (collection_time, session_id, request_id, database_name). $1 server, $2, $3 and $6 the
    /// rows' keys. A session can have two requests in a snapshot, each with its own grant (#13459). A row stored without a request id counts as request 0.</summary>
    internal static async Task<Dictionary<(DateTime, int, int, string), DrillDownMemory>> GetDrillDownMemoryAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<ActiveQueryRow> rows, CancellationToken cancellationToken)
    {
        var memory = new Dictionary<(DateTime, int, int, string), DrillDownMemory>();
        if (rows.Count == 0) return memory;

        await using var command = postgres.CreateCommand("""
            SELECT collection_time, session_id, COALESCE(request_id, 0),
                CAST(requested_memory_mb AS double precision), CAST(used_memory_mb AS double precision),
                CAST(max_used_memory_mb AS double precision), CAST(tempdb_allocations_mb AS double precision),
                COALESCE(database_name, '')
            FROM query_snapshots
            WHERE server_id = $1
            AND   collection_time >= $4
            AND   collection_time <= $5
            AND   (collection_time, session_id, COALESCE(request_id, 0)) IN (SELECT * FROM unnest($2::timestamp[], $3::integer[], $6::integer[]))
            """);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = rows.Select(r => DateTime.SpecifyKind(r.CollectionTime, DateTimeKind.Unspecified)).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = rows.Select(r => r.SessionId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(rows.Min(r => r.CollectionTime), DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(rows.Max(r => r.CollectionTime), DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = rows.Select(r => r.RequestId ?? 0).ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            memory[(reader.GetDateTime(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetString(7))] = new DrillDownMemory(
                reader.IsDBNull(3) ? null : reader.GetDouble(3), reader.IsDBNull(4) ? null : reader.GetDouble(4),
                reader.IsDBNull(5) ? null : reader.GetDouble(5), reader.IsDBNull(6) ? null : reader.GetDouble(6));
        }

        return memory;
    }

    /// <summary>The filtered page plus the filtered population's size, from one statement.</summary>
    public sealed record ActiveQueriesPage(List<ActiveQueryRow> Rows, long PopulationCount);

    /// <summary>
    /// The newest <paramref name="cap"/> snapshots over the window that pass the filters, with the filtered population's count (#3541 A13). Callers detecting truncation
    /// pass <c>limit + 1</c> and read the extra row as the signal. <paramref name="databaseName"/> null = every database. <paramref name="blockingOnly"/> keeps victims
    /// and the head blockers of victims in the same capture. <paramref name="waitType"/> null = every wait (#5235), else only rows waiting on that wait type at the capture,
    /// any case. One database name, as <see cref="DatabaseFilter.One"/>.
    /// </summary>
    #pragma warning disable CA1068 // #7573: includeMonitor trails the token on purpose; putting it before would shift every positional caller
    public static Task<ActiveQueriesPage> GetActiveQueriesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap,
        string? databaseName = null, bool blockingOnly = false, string? waitType = null, CancellationToken cancellationToken = default, bool includeMonitor = false) =>
    #pragma warning restore CA1068
        GetActiveQueriesAsync(postgres, serverId, startUtc, endUtc, cap, DatabaseFilter.One(databaseName), blockingOnly, waitType, cancellationToken, includeMonitor);

    /// <summary>
    /// The same read over a SET of databases (#5245): <paramref name="databases"/> empty (<see cref="DatabaseFilter.All"/>) is
    /// every database, otherwise only the rows of the named databases are the population.
    /// </summary>
    #pragma warning disable CA1068 // #7573: includeMonitor trails the token on purpose; putting it before would shift every positional caller
    internal static Task<ActiveQueriesPage> GetActiveQueriesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap,
        DatabaseFilter databases, bool blockingOnly = false, string? waitType = null, CancellationToken cancellationToken = default, bool includeMonitor = false) =>
    #pragma warning restore CA1068
        GetActiveQueriesAsync(postgres, serverId, startUtc, endUtc, cap, databases, blockingOnly, waitType, tags: null, includeMonitor, cancellationToken);

    /// <summary>
    /// The same read narrowed to a query tag (#5984): <paramref name="tags"/> keeps only snapshot rows whose <c>query_hash</c> carries the tag
    /// (or a tag beneath it), or none. It sits in the population, with the database filter, so the cap and the population count both see it.
    /// </summary>
    internal static Task<ActiveQueriesPage> GetActiveQueriesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap,
        DatabaseFilter databases, bool blockingOnly, string? waitType, QueryTagFilter? tags, bool includeMonitor, CancellationToken cancellationToken) =>
        ReadActiveQueriesAsync(postgres, ActiveQueriesSql, serverId, startUtc, endUtc, cap, databases, blockingOnly, waitType, tags, includeMonitor, cancellationToken);

    /// <summary>The same read cut by the wait drill-down's figure, so the rows it keeps are the highest of the window (#13459).</summary>
    internal static Task<ActiveQueriesPage> GetRankedActiveQueriesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, string sortProperty,
        DatabaseFilter databases, bool blockingOnly, string? waitType, QueryTagFilter? tags, bool includeMonitor, CancellationToken cancellationToken) =>
        ReadActiveQueriesAsync(postgres, RankedActiveQueriesSql(sortProperty), serverId, startUtc, endUtc, cap, databases, blockingOnly, waitType, tags, includeMonitor, cancellationToken);

    /// <summary>The full rows of a lock drill-down's head blockers, every request of them (#13459).</summary>
    internal static async Task<List<ActiveQueryRow>> GetHeadBlockerRowsAsync(
        NpgsqlDataSource postgres, int serverId, WaitDrillDownHelper.BlockingChainRead chains, CancellationToken cancellationToken)
    {
        var (keys, first, last) = chains.ShownRows();
        if (keys.Length == 0) return [];
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);
        await using var command = postgres.CreateCommand(HeadBlockerRowsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, first, last);
        command.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = keys });
        return (await ReadActiveQueryRowsAsync(command, clock, cancellationToken)).Rows;
    }

    private static async Task<ActiveQueriesPage> ReadActiveQueriesAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc, int cap,
        DatabaseFilter databases, bool blockingOnly, string? waitType, QueryTagFilter? tags, bool includeMonitor, CancellationToken cancellationToken)
    {
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);
        await using var command = postgres.CreateCommand(QueryTagReadJoin.Apply(sql, serverId, tags));
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, cap);
        command.Parameters.Add(databases.Parameter());
        DarlingMcpReadParameters.AddBoolean(command, blockingOnly);
        DarlingMcpReadParameters.AddNullableText(command, waitType);
        DarlingMcpReadParameters.AddBoolean(command, includeMonitor);
        return await ReadActiveQueryRowsAsync(command, clock, cancellationToken);
    }

    private static async Task<ActiveQueriesPage> ReadActiveQueryRowsAsync(NpgsqlCommand command, ServerClock clock, CancellationToken cancellationToken)
    {
        var rows = new List<ActiveQueryRow>();
        long populationCount = 0;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ActiveQueryRow(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                reader.IsDBNull(10) ? null : reader.GetString(10),
                reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                reader.IsDBNull(12) ? 0 : reader.GetInt32(12),
                reader.IsDBNull(13) ? 0 : reader.GetInt32(13),
                reader.IsDBNull(14) ? 0 : reader.GetInt32(14),
                reader.IsDBNull(15) ? 0 : reader.GetDouble(15),
                reader.IsDBNull(16) ? null : reader.GetString(16),
                reader.IsDBNull(17) ? 0 : reader.GetInt32(17),
                reader.IsDBNull(18) ? null : reader.GetString(18),
                reader.IsDBNull(19) ? null : reader.GetString(19),
                reader.IsDBNull(20) ? null : reader.GetString(20),
                reader.IsDBNull(21) ? null : reader.GetString(21))
            {
                IsHeadBlocker = !reader.IsDBNull(22) && reader.GetBoolean(22),
                BlockerInCapture = !reader.IsDBNull(23) && reader.GetBoolean(23),
                BlockerInPopulation = !reader.IsDBNull(24) && reader.GetBoolean(24),
                WaitResource = reader.IsDBNull(26) ? null : reader.GetString(26),
                PercentComplete = reader.IsDBNull(27) ? null : reader.GetDouble(27),
                QueryHash = reader.IsDBNull(28) ? null : reader.GetString(28),
                RequestId = reader.IsDBNull(29) ? null : reader.GetInt32(29),
                HasQueryPlan = !reader.IsDBNull(30) && reader.GetBoolean(30),
                HasLiveQueryPlan = !reader.IsDBNull(31) && reader.GetBoolean(31),
                TempdbCurrentMb = reader.IsDBNull(32) ? null : reader.GetDouble(32),
                TranLogUsedMb = reader.IsDBNull(33) ? null : reader.GetDouble(33),
                TranStartTimeUtc = DarlingServerClockReader.ToUtc(clock, reader, 34),
            });
            populationCount = reader.GetInt64(25);
        }

        return new ActiveQueriesPage(rows, populationCount);
    }

    /// <summary>
    /// The snapshot list (#6302): one row per distinct <c>collection_time</c> in the population (the row read's own, so the WAITFOR trim and the database, blocking_only
    /// and wait_type filters apply), newest first, with the rows each holds. The row read's cap is on rows, not captures: a busy hour's 50-row page can hold two snapshots
    /// and hide the rest, so the web's picker cannot be built from that page. $4 caps the snapshots. <c>snapshot_count</c> is the population's whole count above the cap (the #3613 idiom).
    /// </summary>
    public static readonly string ActiveQuerySnapshotsSql = $$"""
        {{ActiveQuerySnapshotsPopulationCtes}}
        , snapshots AS (
            SELECT
                collection_time,
                COUNT(*) AS row_count
            FROM population
            GROUP BY collection_time
        )
        SELECT
            s.collection_time,
            s.row_count,
            COUNT(*) OVER () AS snapshot_count
        FROM snapshots AS s
        ORDER BY s.collection_time DESC
        LIMIT $4
        """;

    /// <summary>One stored snapshot: its capture instant (naive UTC) and the rows it holds under the filters.</summary>
    public sealed record ActiveQuerySnapshot(DateTime CollectionTime, long RowCount);

    /// <summary>The newest <paramref name="cap"/> snapshots and the filtered population's whole snapshot count.</summary>
    public sealed record ActiveQuerySnapshotsPage(List<ActiveQuerySnapshot> Snapshots, long SnapshotCount);

    /// <summary>The snapshot list over the window (#6302); callers detecting truncation pass <c>cap + 1</c>.</summary>
    #pragma warning disable CA1068 // #7573: includeMonitor trails the token on purpose; putting it before would shift every positional caller
    internal static Task<ActiveQuerySnapshotsPage> GetActiveQuerySnapshotsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap,
        DatabaseFilter databases, bool blockingOnly = false, string? waitType = null, CancellationToken cancellationToken = default, bool includeMonitor = false) =>
    #pragma warning restore CA1068
        GetActiveQuerySnapshotsAsync(postgres, serverId, startUtc, endUtc, cap, databases, blockingOnly, waitType, tags: null, includeMonitor, cancellationToken);

    /// <summary>The same list narrowed to a query tag (#5984), as the row read is: the tag sits in the population.</summary>
    internal static async Task<ActiveQuerySnapshotsPage> GetActiveQuerySnapshotsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap,
        DatabaseFilter databases, bool blockingOnly, string? waitType, QueryTagFilter? tags, bool includeMonitor, CancellationToken cancellationToken)
    {
        var snapshots = new List<ActiveQuerySnapshot>();
        long count = 0;
        await using var command = postgres.CreateCommand(QueryTagReadJoin.Apply(ActiveQuerySnapshotsSql, serverId, tags));
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, cap);
        command.Parameters.Add(databases.Parameter());
        DarlingMcpReadParameters.AddBoolean(command, blockingOnly);
        DarlingMcpReadParameters.AddNullableText(command, waitType);
        DarlingMcpReadParameters.AddBoolean(command, includeMonitor);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            snapshots.Add(new ActiveQuerySnapshot(reader.GetDateTime(0), reader.GetInt64(1)));
            count = reader.GetInt64(2);
        }

        return new ActiveQuerySnapshotsPage(snapshots, count);
    }

    /* ─────────────────────────── waiting tasks (base table over the window) ─────────────────────────── */

    /// <summary>
    /// Recent waiting tasks over the window, newest first then longest wait. $1 server_id, $2/$3 window (naive UTC), $4 row cap,
    /// $5 databases as <c>text[]</c> (#5244, SQL NULL = all), filtered ahead of the cap (#3541).
    /// <para>One row per session and wait type per snapshot (#5633): <c>thread_count</c>, the longest duration. A self-blocker is flagged
    /// <c>intra_query_parallelism</c>, not reported. Duration, resource and blocker come from the longest-waiting thread (ordered
    /// <c>array_agg</c>), since independent <c>MAX</c>es would mix threads. A real blocker from another thread is never dropped, and
    /// <c>blocking_session_ids</c> lists them when there is more than one.</para>
    /// <para>The wait type is grouped trimmed, since some stored rows carry a trailing space (#4884).</para>
    /// </summary>
    public static readonly string WaitingTasksSql = $$"""
        SELECT
            collection_time,
            session_id,
            rtrim(wait_type) AS wait_type,
            MAX(wait_duration_ms) AS wait_duration_ms,
            COALESCE(
                (array_agg(CASE WHEN blocking_session_id <> session_id THEN blocking_session_id END
                           ORDER BY wait_duration_ms DESC NULLS LAST, blocking_session_id NULLS LAST))[1],
                (array_agg(blocking_session_id ORDER BY wait_duration_ms DESC NULLS LAST, blocking_session_id)
                    FILTER (WHERE blocking_session_id <> session_id))[1]) AS blocking_session_id,
            (array_agg(resource_description ORDER BY wait_duration_ms DESC NULLS LAST, blocking_session_id NULLS LAST, resource_description DESC NULLS LAST))[1] AS resource_description,
            database_name,
            COUNT(*) AS thread_count,
            COALESCE(BOOL_OR(blocking_session_id = session_id), FALSE) AS intra_query_parallelism,
            CASE WHEN COUNT(DISTINCT blocking_session_id) FILTER (WHERE blocking_session_id <> session_id) > 1
                 THEN array_agg(DISTINCT blocking_session_id ORDER BY blocking_session_id) FILTER (WHERE blocking_session_id <> session_id)
            END AS blocking_session_ids
        FROM waiting_tasks
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   wait_type IS NOT NULL
        {{DatabaseFilter.All.Clause("database_name", 5)}}
        /* #7573: the monitor's own waits, left out unless $6 asks. The rows stay stored; a row stored before program_name existed has NULL and is never hidden. */
        AND   ($6::boolean OR {{PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramPredicate("program_name")}})
        GROUP BY collection_time, session_id, rtrim(wait_type), database_name
        ORDER BY collection_time DESC, MAX(wait_duration_ms) DESC, session_id, rtrim(wait_type), database_name
        LIMIT $4
        """;

    /// <summary>The newest <paramref name="cap"/> waiting tasks over the window. Callers detecting truncation
    /// pass <c>limit + 1</c> and read the extra row as the signal.</summary>
    public static Task<List<WaitingTaskRow>> GetWaitingTasksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, CancellationToken cancellationToken = default) =>
        GetWaitingTasksAsync(postgres, serverId, startUtc, endUtc, cap, DatabaseFilter.All, cancellationToken);

    /// <summary>
    /// The same read over a SET of databases (#5244): <paramref name="databases"/> empty (<see cref="DatabaseFilter.All"/>) is every
    /// database, otherwise only the named databases' waiting tasks are the population, and the cap applies to them.
    /// </summary>
    #pragma warning disable CA1068 // #7573: includeMonitor trails the token on purpose; putting it before would shift every positional caller
    internal static async Task<List<WaitingTaskRow>> GetWaitingTasksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, DatabaseFilter databases,
        CancellationToken cancellationToken = default, bool includeMonitor = false)
    {
    #pragma warning restore CA1068
        var rows = new List<WaitingTaskRow>();
        await using var command = postgres.CreateCommand(WaitingTasksSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddInt(command, cap);
        command.Parameters.Add(databases.Parameter());
        DarlingMcpReadParameters.AddBoolean(command, includeMonitor);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new WaitingTaskRow(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetInt32(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.IsDBNull(7) ? 1 : (int)reader.GetInt64(7),
                !reader.IsDBNull(8) && reader.GetBoolean(8),
                reader.IsDBNull(9) ? null : reader.GetFieldValue<int[]>(9)));
        }

        return rows;
    }
}
