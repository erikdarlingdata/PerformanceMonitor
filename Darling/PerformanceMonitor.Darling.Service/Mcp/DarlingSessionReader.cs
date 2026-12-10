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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Service-side reads for the session MCP tools (<see cref="DarlingMcpSessionTools"/>) — the SAME
/// collected data Lite's <c>McpSessionTools</c> / <c>McpWaitTools</c> and the viewer read, adapted here
/// so the MCP host never references the WPF viewer project. Each is a STORED read (no live
/// monitored-server hit) keyed by <c>server_id</c>.
///
/// <para>
/// get_session_stats reads the LATEST per-application snapshot from <c>v_session_stats</c> (Lite's
/// <c>GetLatestSessionStatsAsync</c> — the store-faithful per-<c>program_name</c> shape, NOT the
/// Dashboard's server-wide <c>session_summary_stats</c> summary; where the two diverge slices 1+2 follow
/// Lite). get_active_queries reads the <c>query_snapshots</c> base table over the window (the viewer's
/// <c>LatestQuerySnapshotsSql</c>). get_waiting_tasks reads the <c>waiting_tasks</c> BASE table (there is
/// no <c>v_waiting_tasks</c> passthrough view — the base table has existed since V1, and the viewer's
/// trend reads hit it directly the same way); <c>resource_description</c> is stored but the collector
/// writes it NULL ("no longer collected"). Every SQL string is a public const so Darling.Tests can pin the
/// dialect + columns without a live Postgres.
/// </para>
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
    /// The row test that makes a snapshot row part of the population, over a row alias and the alias of its left join to the head
    /// blockers (<see cref="HeadBlockersCte"/>): the WAITFOR trim, then the database, query tag, blocking_only, wait_type and
    /// include-monitor filters at $5, $6, $7 and $8. The row read, its count, its blocker probe and the snapshot list all take their
    /// rows through this one text, so a snapshot the picker lists (#6302) holds exactly the rows the table then shows.
    /// A monitor session that heads a blocking chain stays, as a WAITFOR head does: a monitor query that blocks has to be findable,
    /// and its victim's blocker is then named instead of reading as filtered. A NULL program name is never hidden (#7573).
    /// </summary>
    private static string PopulationPredicate(string row, string head) => $$"""
        ({{row}}.query_text NOT LIKE 'WAITFOR%' OR {{head}}.session_id IS NOT NULL)
            {{DatabaseFilter.All.Clause(row + ".database_name", 5)}}
            /*TAG:hash:{{row}}.query_hash*/
            AND   (NOT $6::boolean OR {{row}}.blocking_session_id > 0 OR {{head}}.session_id IS NOT NULL)
            AND   ($7::text IS NULL OR upper({{row}}.wait_type) IN (upper($7), upper($7) || ' '))
            AND   ($8::boolean OR {{head}}.session_id IS NOT NULL OR {{PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramPredicate(row + ".program_name")}})
        """;

    /// <summary>
    /// The (capture, session) pairs some OTHER session in the SAME capture points at, over the window at $1, $2 and $3: keys only, with
    /// no query text, so the set stays small beside the window's wide rows. A session naming itself is not its own victim. Materialized
    /// so the row read, its count and its blocker probe read one copy rather than each deriving the DISTINCT again.
    /// </summary>
    private const string HeadBlockersCte = """
        heads AS MATERIALIZED (
            SELECT DISTINCT collection_time, blocking_session_id AS session_id
            FROM query_snapshots
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   blocking_session_id > 0
            AND   blocking_session_id <> session_id
        )
        """;

    /// <summary>
    /// The snapshot list's population (#6302, #9148): <c>window_rows</c> (the server's snapshots in $2..$3), the head blockers, and
    /// <c>population</c> (the row test above). The list keeps only the capture time and a count, but <c>window_rows</c> is read by
    /// three CTEs, so left to the planner's default it materializes every row of the window with all of its columns, the query text
    /// among them, and a week of that spills to temp files before a count is taken. Inlined, each read takes only the columns it uses,
    /// the text is decompressed once for the trim, and nothing spills.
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
            SELECT DISTINCT collection_time, blocking_session_id AS session_id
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
                ) AS blocker_in_capture
            FROM window_rows AS w
            LEFT JOIN heads AS h
              ON  h.collection_time = w.collection_time
              AND h.session_id = w.session_id
            WHERE {{PopulationPredicate("w", "h")}}
        )
        """;

    /// <summary>
    /// The captured query snapshots over the window — the viewer's <c>LatestQuerySnapshotsSql</c> projected
    /// to the columns Lite's get_active_queries surfaces, from the base <c>query_snapshots</c> table (the
    /// viewer reads base here too). granted_query_memory_gb is <c>numeric(18,2)</c> → double precision.
    /// $1 server_id, $2/$3 window (naive UTC), $4 row cap, $5 database filter (<c>text[]</c>, NULL = all; #5245), $6 blocking_only,
    /// $7 wait_type filter (NULL = all; #5235).
    ///
    /// <para><b>The database predicate is the list form (#5245).</b> <see cref="DatabaseFilter.Clause"/> on <c>w.database_name</c>
    /// at $5, so one name and several names are the same statement text; <see cref="DatabaseFilter.Parameter"/> binds the set.
    /// This read has ONE tier (the base <c>query_snapshots</c> table), so the clause is in the one place the filter belongs: the
    /// population, which also feeds <c>blocker_in_population</c>, so a head blocker outside the set stays off the page.</para>
    ///
    /// <para><b>Every filter is part of the query (#3541 A13).</b> The filters are predicates on the same statement, so
    /// <c>population_count</c> is the count of the FILTERED rows and the page is the newest of them, and the cap is the
    /// caller's, fetched at <c>limit + 1</c> so truncation is observed rather than inferred.</para>
    ///
    /// <para><b>Nothing wide is held (#10110).</b> The count is its own aggregate (<c>matched_count</c>) over the population
    /// predicate, not a <c>COUNT(*) OVER ()</c> beside the rows: a window aggregate keeps every matched row, query text
    /// among them, in a tuplestore until the count is known, and a wide window passes the store's <c>temp_file_limit</c>
    /// (53400). The page is a plain top-N sort over the base table with the same predicate, and it holds keys only: its output is <c>collection_time</c>
    /// and <c>collection_id</c>, the id the collector stamps on every row, and the sort carries the three further sort columns beside them. The head-blocker flag is not in the page:
    /// <c>is_head_blocker</c> is computed in the outer scan's join to <c>heads</c>. So the sort keeps at most the
    /// newest <c>$4</c> narrow keys, however the scan feeds it and however wide the query text is. The page's columns are then read
    /// for those rows in one more scan of the same window: the page's keys are an <c>InitPlan</c> array (<c>collection_id = ANY (ARRAY(SELECT ... FROM page))</c>) and its oldest capture time a lower bound,
    /// so the scan keeps the window's chunk exclusion and holds no join to the page. A per-row lookup of the page's keys is the shape this read does not take: over compressed chunks every probe decompresses a
    /// batch, and the planner prices each at the same cost whatever the chunk is. The population text repeats on the scan, so the array test runs on the page's rows and the boundary capture's, and the
    /// scan's sort holds exactly the page's rows. The two blocker flags are probes of the base table made for those rows alone, after the cap.
    /// The head-blocker set is the one materialized CTE and holds keys only. The outer <c>ORDER BY</c> keeps the page in order
    /// and its <c>LIMIT</c> repeats the cap on the statement's own tail. The rows, their order and the counts are the
    /// same as a window aggregate over the whole population. Ties on the capture time and CPU break on session and request id,
    /// so a page is the same page on every read.</para>
    ///
    /// <para><b>Head blockers are never stripped (#3541 A13).</b> The WAITFOR trim exists to drop the idle
    /// shells a monitoring session leaves in dm_exec_requests, but the classic head blocker IS a session
    /// sitting in <c>WAITFOR</c> with an open transaction — and this read dropped it while its victims'
    /// <c>blocking_session_id</c> pointed at the session that was no longer on the page. A row is kept
    /// whatever its text when some row in the SAME capture names it as its blocker. Same capture, not same
    /// window: session ids are reused, so "any row in the window points at this session id" would resurrect
    /// unrelated sessions from other snapshots, which is what the old C# arm did.</para>
    ///
    /// <para><b>The two blocker-presence flags.</b> <c>blocker_in_capture</c>: the victim's blocker had a row
    /// in the same capture at all — FALSE is the other classic head blocker, a session idle in an open
    /// transaction, which sys.dm_exec_requests never lists and so was never captured; the tool says so on the
    /// row rather than leaving a dangling id. <c>blocker_in_population</c>: the blocker also passes the
    /// caller's own filters (a head blocker in another database under a <c>database_name</c> filter does
    /// not) — the caller asked for that database, so the row is honoured and the victim says its blocker was
    /// filtered. A blocker that passes both but falls past the page is detected by the tool, which has the
    /// page.</para>
    ///
    /// <para><b>The wait_type filter (#5235)</b> is a population predicate beside <c>database_name</c>, so
    /// <c>population_count</c> and <c>LIMIT</c> see it and it ANDs with the other filters. It matches the request's
    /// OWN wait at the capture (<c>query_snapshots.wait_type</c>; a NULL wait never matches), by exact name with
    /// the case ignored: one equality, so a <c>%</c> or <c>_</c> in the input is literal. Case is ignored because a
    /// case miss would read as a true <c>empty</c>. The stored value may carry the trailing space an older
    /// collector wrote, so the match takes the name with and without one. A head blocker on another
    /// wait leaves the page, and its victims say <c>blocker_not_shown = filtered</c> (the database filter's rule).</para>
    /// </summary>
    public static readonly string ActiveQueriesSql = $$"""
        WITH {{HeadBlockersCte}},
        matched_count AS (
            SELECT COUNT(*) AS total_count
            FROM query_snapshots AS w
            LEFT JOIN heads AS h
              ON  h.collection_time = w.collection_time
              AND h.session_id = w.session_id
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
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
            AND   {{PopulationPredicate("w", "h")}}
            ORDER BY w.collection_time DESC, w.cpu_time_ms DESC, w.session_id, w.request_id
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
            ) AS blocker_in_capture,
            EXISTS (
                SELECT 1
                FROM query_snapshots AS q
                LEFT JOIN heads AS hq
                  ON  hq.collection_time = q.collection_time
                  AND hq.session_id = q.session_id
                WHERE q.server_id = $1
                AND   q.collection_time = p.collection_time
                AND   q.session_id = p.blocking_session_id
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
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
            AND   w.collection_time >= (SELECT min(collection_time) FROM page)
            AND   w.collection_id = ANY (ARRAY(SELECT collection_id FROM page))
            AND   {{PopulationPredicate("w", "h")}}
        ) AS p
        ORDER BY p.collection_time DESC, p.cpu_time_ms DESC, p.session_id, p.request_id
        LIMIT $4
        """;

    /// <summary>The filtered page plus the filtered population's size, from one statement.</summary>
    public sealed record ActiveQueriesPage(List<ActiveQueryRow> Rows, long PopulationCount);

    /// <summary>
    /// The newest <paramref name="cap"/> snapshots over the window that pass the filters, with the filtered
    /// population's count (#3541 A13). Callers detecting truncation pass <c>limit + 1</c> and read the extra
    /// row as the signal. <paramref name="databaseName"/> null = every database; <paramref name="blockingOnly"/>
    /// keeps victims and the head blockers of victims in the same capture; <paramref name="waitType"/> null = every
    /// wait (#5235), else only the rows waiting on that wait type at the capture, any case. One database name, as <see cref="DatabaseFilter.One"/>.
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
    internal static async Task<ActiveQueriesPage> GetActiveQueriesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap,
        DatabaseFilter databases, bool blockingOnly, string? waitType, QueryTagFilter? tags, bool includeMonitor, CancellationToken cancellationToken)
    {
        var rows = new List<ActiveQueryRow>();
        long populationCount = 0;
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);
        await using var command = postgres.CreateCommand(QueryTagReadJoin.Apply(ActiveQueriesSql, serverId, tags));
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
    /// The snapshot list (#6302): one row per distinct <c>collection_time</c> in the population (the same one the row read above sees,
    /// so the WAITFOR trim and the database, blocking_only and wait_type filters apply), newest first, with the rows each holds.
    /// A snapshot is a capture instant, and the row read's cap is on ROWS, not captures: a busy hour's 50-row page can hold two
    /// snapshots and hide the rest, so the web's picker cannot be built from that page. $4 caps the snapshots; <c>snapshot_count</c>
    /// is the population's whole count above the cap (the #3613 idiom).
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
    /// The recently-captured waiting tasks over the window — the base <c>waiting_tasks</c> table (there is no
    /// <c>v_waiting_tasks</c> view), newest first then longest wait. resource_description is stored but always
    /// NULL (the collector no longer collects it). $1 server_id, $2/$3 window (naive UTC), $4 row cap, $5 the databases as one
    /// <c>text[]</c> (#5244, <see cref="DatabaseFilter.Clause"/>): SQL NULL is every database, otherwise only the named databases'
    /// rows. The predicate sits in the WHERE, ahead of the cap, so the page is the newest N of the chosen databases.
    ///
    /// <para><b>One row per session and wait type (#5633 item 18).</b> The collector stores one row per waiting TASK (thread), so a
    /// parallel query's exchange waits came back as dozens of identical-looking rows, all blocked by their own session id.
    /// The read rolls the threads of one session and wait type up within a snapshot: <c>thread_count</c> says how many, the
    /// duration is the longest, and a blocker equal to the session itself is not reported as a blocker (it is the query's own
    /// threads waiting on each other) but flagged <c>intra_query_parallelism</c>. A different session blocking any of the threads
    /// is kept as <c>blocking_session_id</c>. The cap applies to the rolled-up rows.</para>
    ///
    /// <para><b>The row is one thread's wait, not a blend (#5633 review L-a).</b> <c>wait_duration_ms</c>, <c>resource_description</c>
    /// and <c>blocking_session_id</c> all come from the LONGEST-waiting thread of the group (an ordered <c>array_agg</c>), where they used
    /// to be three independent <c>MAX</c>es: the alphabetically greatest resource text printed beside another thread's duration, and
    /// a lower-numbered second blocker was hidden. When that thread waits on its own session (parallelism) the blocker is the
    /// longest-waiting thread blocked by another session, so a real blocker is never dropped. <c>blocking_session_ids</c> lists every
    /// distinct blocker other than the session itself, only when the threads have more than one.</para>
    ///
    /// <para><b>The wait type is grouped and projected trimmed (#5633 review).</b> Rows written before #4884 carry a trailing space
    /// (<c>'LCK_M_X '</c>), and a raw <c>GROUP BY wait_type</c> split one wait into two rows; <c>rtrim(wait_type)</c> is what Lite and
    /// <c>ViewerDataService.BlockingTrends</c> already group on.</para>
    ///
    /// <para>The cap is a PARAMETER, not a literal (#3541 A3). It was <c>LIMIT 500</c> under a tool that
    /// advertised <c>limit</c>, applied it with <c>Take(limit)</c>, and then published a bare envelope with no
    /// window, no count and no bound — so a caller could not tell thirty tasks from thirty of five thousand.</para>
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
        ORDER BY collection_time DESC, MAX(wait_duration_ms) DESC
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
