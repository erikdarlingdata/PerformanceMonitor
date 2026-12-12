/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// Validates that a database name exists on the server and returns the properly quoted name.
    /// This prevents SQL injection via malicious database names.
    /// </summary>
    private static async Task<string?> GetValidatedDatabaseNameAsync(
        SqlConnection connection, string databaseName, int commandTimeoutSeconds = 30, CancellationToken cancellationToken = default)
    {
        using var command = new SqlCommand(@"
SELECT
    quoted_name = QUOTENAME(d.name)
FROM sys.databases AS d
WHERE d.name = @database_name;", connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new SqlParameter("@database_name", SqlDbType.NVarChar, 128) { Value = databaseName });
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result as string;
    }

    /// <summary>
    /// Gets the Top Queries strip's buckets for a server over a time period, at the width <see cref="SlicerBuckets"/> picks for the
    /// window: a minute over a short window, an hour over a day. A restart row (a stored sample interval of 0) is left out, so its
    /// query is not counted and a bucket that holds only restart rows is not drawn. A row with no stored interval is kept.
    /// </summary>
    public async Task<List<TimeSliceBucket>> GetQueryStatsSlicerDataAsync(
        int serverId, int hoursBack, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);
        var bucketMinutes = SlicerBuckets.MinutesFor(startTime, endTime);

        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_stats", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<List<TimeSliceBucket>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 5, out var dbValues);
        /* $4 is the bucket width in minutes, on the grid every width of SlicerBuckets divides. */
        var bucket = $"time_bucket(to_minutes(CAST($4 AS INTEGER)), collection_time, {TrendBuckets.OriginSql})";

        command.CommandText = @"
SELECT
    " + bucket + @" AS bucket,
    COUNT(DISTINCT query_hash) AS query_count,
    COALESCE(SUM(delta_worker_time), 0) / 1000.0 AS total_cpu_ms,
    COALESCE(SUM(delta_elapsed_time), 0) / 1000.0 AS total_elapsed_ms,
    COALESCE(SUM(delta_logical_reads), 0) AS total_reads,
    COALESCE(SUM(delta_logical_writes), 0) AS total_writes,
    COALESCE(SUM(delta_physical_reads), 0) AS total_physical_reads
FROM v_query_stats
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   sample_interval_seconds IS DISTINCT FROM 0" + dbClause + @"
GROUP BY " + bucket + @"
ORDER BY bucket";

        command.CommandText = SwapArchiveView(command.CommandText, "query_stats", relation);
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
                TotalWrites = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
                TotalLogicalReads = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                TotalPhysicalReads = reader.IsDBNull(6) ? 0 : ToDouble(reader.GetValue(6)),
                Value = reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)), // default: total CPU
            });
        }
        return items;
    }
        }

    /// <summary>
    /// The statement behind <see cref="GetTopQueriesByCpuAsync"/>, split out so a test can run it beside the pre-#5381
    /// statement it replaced. <paramref name="dbClause"/> is the <see cref="BuildDbInClause"/> predicate (or empty);
    /// <paramref name="candidates"/> is the ranking cut TopFill asked for.
    /// </summary>
    internal static string TopQueriesByCpuSql(string dbClause, int candidates) => @"
WITH winners AS (
    /* #8549 pass 1 of 2, as Darling's reads do (#5226): rank every group of the window on the NARROW columns, the grouping key and the
       ranking sum. The wide row below (forty aggregates and a distinct count that hashes every row's text) used to share the GROUP BY
       that ranks, so the whole window paid for it, groups that never reached the page included. Everything that decides which groups
       exist or survive is the old statement's, unchanged: the window, the last-execution floor, the database, exclusion and tag
       filters, the grouping key, both HAVING predicates, the ordering and its tie-break. */
    SELECT
        database_name AS win_database_name,
        query_hash AS win_query_hash,
        host_object_name AS win_host_object_name
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   last_execution_time >= $2 + $5 * INTERVAL '1' MINUTE" + dbClause + @"
    GROUP BY database_name, query_hash, host_object_name
    HAVING (SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0)
    /* #3541 A13: the parallelism floor is part of the QUERY, on the grouped population before the ranking
       and the cap - see the method's note. $6 = 0 admits every group; NULL max_dop (never captured) reads
       as 0 and stays out of a filtered page, as the C# arm it replaces did. */
    AND   COALESCE(MAX(max_dop), 0) >= $6
    /* #5299 round 3 (O16): the ranking ends on the whole group key, so a tie at the candidate cut picks the same keys in every
       refill round, as the Darling and Viewer twins do. */
    ORDER BY SUM(delta_worker_time) DESC, database_name, query_hash, host_object_name
    LIMIT " + candidates + @"
),
ranked AS (
    /* #8549 pass 2 of 2: the wide row, built for pass 1's winners only, over the same window and floor. The join is the exact
       NULL-safe match on the grouping key (host_object_name is NULL on every ad-hoc row), and a winner is unique per key, so no
       row repeats and every figure is what the single pass gave. */
    SELECT
        database_name,
        query_hash,
        MAX(last_execution_time) AS last_execution_time,
        MAX(creation_time) AS creation_time,
        SUM(delta_execution_count) AS total_executions,
        SUM(delta_worker_time) AS total_cpu_us,
        SUM(delta_elapsed_time) AS total_elapsed_us,
        SUM(delta_logical_reads) AS total_reads,
        SUM(delta_rows) AS total_rows,
        SUM(delta_logical_writes) AS total_writes,
        SUM(delta_physical_reads) AS total_physical_reads,
        SUM(delta_spills) AS total_spills,
        MIN(min_dop) AS min_dop,
        MAX(max_dop) AS max_dop,
        MIN(min_worker_time) AS min_worker_time,
        MAX(max_worker_time) AS max_worker_time,
        MIN(min_elapsed_time) AS min_elapsed_time,
        MAX(max_elapsed_time) AS max_elapsed_time,
        MIN(min_physical_reads) AS min_physical_reads,
        MAX(max_physical_reads) AS max_physical_reads,
        MIN(min_rows) AS min_rows,
        MAX(max_rows) AS max_rows,
        MIN(min_grant_kb) AS min_grant_kb,
        MAX(max_grant_kb) AS max_grant_kb,
        MIN(min_spills) AS min_spills,
        MAX(max_spills) AS max_spills,
        MAX(query_plan_hash) AS query_plan_hash,
        MAX(sql_handle) AS sql_handle,
        MAX(plan_handle) AS plan_handle,
        MIN(min_used_grant_kb) AS min_used_grant_kb,
        MAX(max_used_grant_kb) AS max_used_grant_kb,
        MIN(min_ideal_grant_kb) AS min_ideal_grant_kb,
        MAX(max_ideal_grant_kb) AS max_ideal_grant_kb,
        MIN(min_reserved_threads) AS min_reserved_threads,
        MAX(max_reserved_threads) AS max_reserved_threads,
        MIN(min_used_threads) AS min_used_threads,
        MAX(max_used_threads) AS max_used_threads,
        MAX(total_clr_time) AS total_clr_time,
        MAX(plan_generation_num) AS plan_generation_num,
        MAX(CAST(delta_worker_time AS DOUBLE PRECISION) / NULLIF(sample_interval_seconds, 0) / 1000.0) AS worker_time_per_second,
        /* #2012: distinct statement texts merged into this group. query_hash is a SHAPE hash, so
           ad-hoc literal variants collapse - > 1 means the representative text below labels a blend
           (stage 2 folded host_object_name into the key, so INSERT...EXEC statements hosted by
           DIFFERENT procs no longer merge; only ad-hoc blends and pre-upgrade NULL-host history
           can still count > 1). DuckDB's 64-bit hash() stands in for Darling's #1767 content
           digest: comparing fixed-size hashes instead of arbitrarily long batch texts (a review
           note on the twin's asymmetry); a same-group 64-bit collision is negligible for a
           display count. */
        COUNT(DISTINCT hash(query_text)) AS distinct_texts,
        host_object_name
    FROM v_query_stats AS q
    JOIN winners AS w
      ON  q.database_name IS NOT DISTINCT FROM w.win_database_name
      AND q.query_hash IS NOT DISTINCT FROM w.win_query_hash
      AND q.host_object_name IS NOT DISTINCT FROM w.win_host_object_name
    WHERE q.server_id = $1
    AND   q.collection_time > $2
    AND   q.collection_time <= $3
    AND   q.last_execution_time >= $2 + $5 * INTERVAL '1' MINUTE
    GROUP BY database_name, query_hash, host_object_name
),
module AS (
    /* #1568 module attribution: one procedure_stats identity per sql_handle (latest collection_time
       wins) so a statement whose sql_handle matches a cached procedure/function/trigger inherits its
       db.schema.object and the query_stats row never fans out. Both stores persist the SAME normalized
       CONVERT(varchar(130), ..., 1) handle text, so the join key lines up; unmatched -> ad hoc.
       #7256: this one stays on v_procedure_stats. Its answer is the NEWEST row of each handle over all history, not the window's, so
       reading the hot table alone could drop a module whose only row is archived. */
    /* #8549: the newest row of each handle comes from one aggregate, no sort. This was a ROW_NUMBER over every row of the ranked
       handles, which sorts them (295 ms against 64 ms for 3.46 million procedure_stats rows). arg_max over (collection_time,
       collection_id) keeps the same tie-break, the row collected last. The three names travel in one struct so they come from the
       same row: arg_max skips a NULL argument, and a module whose newest row has NULL names must still answer NULL, as before. */
    SELECT
        sql_handle,
        newest.o AS object_name,
        newest.s AS schema_name,
        newest.d AS database_name
    FROM
    (
        SELECT
            sql_handle,
            arg_max({'o': object_name, 's': schema_name, 'd': database_name}, (collection_time, collection_id)) AS newest
        FROM v_procedure_stats
        WHERE server_id = $1
        AND   sql_handle IS NOT NULL
        AND   sql_handle <> ''
        /* #6096: only the handles of the ranked groups. Without this the window below ranked EVERY procedure_stats row
           the archive holds for the server (432,000 rows from one day of a 344-database server, 3.2 s of the read; it grows
           with the archive, not the window, so a month of history made this read take minutes). The page joins on
           sql_handle alone, so a handle outside the ranked groups was never used, and a handle inside them keeps the
           same newest row.
           #8549: and only the groups with no host_object_name. QueryStatsRow.ModuleName shows the host when the group has one, so
           nothing reads the stitch's answer for it. */
        AND   sql_handle IN (SELECT sql_handle FROM ranked WHERE host_object_name IS NULL)
        GROUP BY sql_handle
    ) AS ranked_modules
),
texts AS (
    /* #5381: the representative text is fetched AFTER the ranking, for the candidate groups only, and from the
       read's own window. It used to be a LATERAL 'newest text per group' over the WHOLE archive with no time
       filter, which DuckDB runs as a window over every archived row with query_text carried through it: the read's
       memory grew with the archive (an out of memory at Lite's 1 GB limit from three daily files), not with the
       window. This is one aggregate over the window's rows of the candidate groups: it keeps one text per group, and
       the parquet files outside the window are pruned by collection_time.
       The pick is the one the lateral made: the newest row of the group's OWN key (#2012 stage 2: the host
       constraint, NOT DISTINCT FROM so ad-hoc NULL hosts still match ad-hoc rows) that carries a text, a tie on the
       time broken on the row collected last (#5299 round 2 N3). The plan comes from that same row, even when it is NULL.
       Difference from the lateral, on purpose: the text comes from the window, so a window that ends in the past
       shows the window's newest statement rather than the newest one ever captured. */
    SELECT
        w_pick.database_name,
        w_pick.query_hash,
        w_pick.host_object_name,
        w_pick.w.t AS query_text,
        w_pick.w.p AS query_plan_xml
    FROM
    (
        /* #5381 G1: text and plan are packed into ONE struct and picked together. Two separate arg_max calls
           would each skip rows whose OWN argument is NULL, so a newest row with text but a NULL plan would
           take the plan from an older row; the lateral this replaces read both from the one row. */
        SELECT
            q.database_name,
            q.query_hash,
            q.host_object_name,
            arg_max(struct_pack(t := q.query_text, p := q.query_plan_xml), (q.collection_time, q.collection_id))
                FILTER (WHERE q.query_text IS NOT NULL) AS w
        FROM v_query_stats q
        JOIN ranked r
          ON  r.query_hash = q.query_hash
          AND r.database_name = q.database_name
          AND r.host_object_name IS NOT DISTINCT FROM q.host_object_name
        WHERE q.server_id = $1
        AND   q.collection_time > $2
        AND   q.collection_time <= $3
        GROUP BY q.database_name, q.query_hash, q.host_object_name
    ) w_pick
),
page AS (
SELECT
    r.*,
    t.query_text,
    t.query_plan_xml AS query_plan,
    m.object_name AS module_object_name,
    m.schema_name AS module_schema_name,
    m.database_name AS module_database_name,
    ROW_NUMBER() OVER (ORDER BY r.total_cpu_us DESC, r.database_name, r.query_hash, r.host_object_name) AS page_ord
FROM ranked r
LEFT JOIN texts t
       ON  t.database_name = r.database_name
       AND t.query_hash = r.query_hash
       AND t.host_object_name IS NOT DISTINCT FROM r.host_object_name
LEFT JOIN module m ON m.sql_handle = r.sql_handle
WHERE t.query_text IS NULL OR t.query_text NOT LIKE 'WAITFOR%'
ORDER BY r.total_cpu_us DESC, r.database_name, r.query_hash, r.host_object_name
LIMIT $4
)
/* #5313: the count row rides beside the page so a round trimmed to nothing still reports whether more candidates exist. */
SELECT p.*, c.candidate_count
FROM (SELECT COUNT(*) AS candidate_count FROM ranked) c
LEFT JOIN page p ON TRUE
ORDER BY p.page_ord";

    /// <summary>
    /// #6127: what an empty <see cref="GetTopQueriesByCpuAsync"/> left unsaid. The ranking keeps only groups whose summed
    /// deltas are above zero, so a window of first sightings and unmoved repeats ranks nothing while the archive holds its
    /// snapshots. Returns how many snapshots the window stored and the newest snapshot at or before the window's end that
    /// carries a measured delta (null when none does), over the same database filter. Darling's twin is
    /// <c>GetQueryStatsSnapshotProbeAsync</c>.
    /// </summary>
    public async Task<(long SnapshotsInWindow, DateTime? NewestMeasuredDeltaAt)> GetQueryStatsSnapshotProbeAsync(
        int serverId, int hoursBack, DateTime? asOfUtc = null, IReadOnlyList<string>? databaseNames = null)
    {
        using var _q = TimeQuery("GetQueryStatsSnapshotProbeAsync", "v_query_stats snapshot probe");
        using var connection = await OpenConnectionAsync();

        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);
        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);

        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT
    (SELECT COUNT(*) FROM v_query_stats
     WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3" + dbClause + @"),
    (SELECT MAX(collection_time) FROM v_query_stats
     WHERE server_id = $1 AND collection_time <= $3" + dbClause + @"
     AND   (delta_execution_count > 0 OR delta_elapsed_time > 0))";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        using var reader = await command.ExecuteReaderAsync();
        await reader.ReadAsync();
        return (
            reader.IsDBNull(0) ? 0 : Convert.ToInt64(reader.GetValue(0)),
            reader.IsDBNull(1) ? null : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc));
    }

    /// <summary>
    /// The top-N query-stats groups by CPU over the window. <paramref name="minMaxDop"/> is the lifetime
    /// <c>max_dop</c> floor a group must reach to be RANKED at all (#3541 A13): 0 for no parallelism filter
    /// (the grids' read, byte-identical to before), 2 for the MCP tool's <c>parallel_only</c>, the caller's
    /// <c>min_dop</c> otherwise. It is a HAVING predicate on the grouped population, before the CPU ordering
    /// and the cap, so the page is the top-N of the filtered population — the tool used to filter the
    /// returned top-N page in C#, and a box whose hottest plans were all serial answered an empty page while
    /// the window held parallel plans. Darling's <c>TopQueriesSql</c> carries the same floor as its $6.
    /// </summary>
    public async Task<List<QueryStatsRow>> GetTopQueriesByCpuAsync(int serverId, int hoursBack = 24, int top = 50, DateTime? fromDate = null, DateTime? toDate = null, ServerClock? serverClock = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null, int minMaxDop = 0, QueryTagReadScope? tags = null, IReadOnlyList<string>? excludeDatabaseNames = null)
    {
        using var _q = TimeQuery("GetTopQueriesByCpuAsync", "v_query_stats top N by CPU");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        /* #7256: a window that starts after the newest archived row reads the hot table alone. The view opens every Parquet file
           of query_stats (one per day) however short the window is. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_stats", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<List<QueryStatsRow>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 7, out var dbValues);
        /* #7725: the databases the server dropped, left out of the listed-databases ranking (the fill reads them with databaseNames).
           NULL-safe like the procedures read: a row with no database name stays. */
        dbClause += BuildDbExcludeClause(excludeDatabaseNames, "database_name", 7 + dbValues.Count, out var excludeValues);
        /* #5992: the query tag filter rides the same place as the database filter, before the ranking and the cap. */
        var tagValues = new List<object>();
        if (tags is not null) { dbClause += QueryTagReadScope.HashToken("query_hash"); tagValues.AddRange(tags.ParameterValues); }

        /* #5313: one round at a candidate limit; TopFill asks again with a larger one while WAITFOR shells left the page short. */
        async Task<(List<QueryStatsRow> Rows, int CandidateCount)> RunRoundAsync(int candidates)
        {
        using var command = connection.CreateCommand();
        command.CommandText = TopQueriesByCpuSql(dbClause, candidates);
        if (tags is not null) command.CommandText = tags.Apply(command.CommandText, 7 + dbValues.Count + excludeValues.Count);
        if (relation != "v_query_stats") command.CommandText = command.CommandText.Replace("v_query_stats", relation, StringComparison.Ordinal);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = top });
        /* $5 shifts the window's UTC start into the server's clock for the last_execution_time floor (a
           server-local column). It converts ONE bound, so it is the offset in force at that bound (#4766); no
           serverClock means UTC, as the old zero default did. */
        command.Parameters.Add(new DuckDBParameter { Value = (serverClock ?? ServerClock.Utc).OffsetMinutesAt(startTime) });
        command.Parameters.Add(new DuckDBParameter { Value = minMaxDop });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        foreach (var db in excludeValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        foreach (var tagValue in tagValues)
            command.Parameters.Add(new DuckDBParameter { Value = tagValue });

        var items = new List<QueryStatsRow>();
        var candidateCount = 0;
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            candidateCount = reader.IsDBNull(48) ? 0 : Convert.ToInt32(reader.GetValue(48));
            if (reader.IsDBNull(47))
            {
                continue;
            }

            items.Add(new QueryStatsRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                QueryHash = reader.IsDBNull(1) ? "" : reader.GetString(1),
                LastExecutionTime = reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                CreationTime = reader.IsDBNull(3) ? null : reader.GetDateTime(3),
                TotalExecutions = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                TotalCpuUs = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                TotalElapsedUs = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                TotalLogicalReads = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                TotalRows = reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                TotalLogicalWrites = reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                TotalPhysicalReads = reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                TotalSpills = reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                MinDop = reader.IsDBNull(12) ? 0 : reader.GetInt32(12),
                MaxDop = reader.IsDBNull(13) ? 0 : reader.GetInt32(13),
                MinCpuUs = reader.IsDBNull(14) ? 0 : reader.GetInt64(14),
                MaxCpuUs = reader.IsDBNull(15) ? 0 : reader.GetInt64(15),
                MinElapsedUs = reader.IsDBNull(16) ? 0 : reader.GetInt64(16),
                MaxElapsedUs = reader.IsDBNull(17) ? 0 : reader.GetInt64(17),
                MinPhysicalReads = reader.IsDBNull(18) ? 0 : reader.GetInt64(18),
                MaxPhysicalReads = reader.IsDBNull(19) ? 0 : reader.GetInt64(19),
                MinRows = reader.IsDBNull(20) ? 0 : reader.GetInt64(20),
                MaxRows = reader.IsDBNull(21) ? 0 : reader.GetInt64(21),
                MinGrantKb = reader.IsDBNull(22) ? 0 : reader.GetInt64(22),
                MaxGrantKb = reader.IsDBNull(23) ? 0 : reader.GetInt64(23),
                MinSpills = reader.IsDBNull(24) ? 0 : reader.GetInt64(24),
                MaxSpills = reader.IsDBNull(25) ? 0 : reader.GetInt64(25),
                QueryPlanHash = reader.IsDBNull(26) ? "" : reader.GetString(26),
                SqlHandle = reader.IsDBNull(27) ? "" : reader.GetString(27),
                PlanHandle = reader.IsDBNull(28) ? "" : reader.GetString(28),
                MinUsedGrantKb = reader.IsDBNull(29) ? 0 : reader.GetInt64(29),
                MaxUsedGrantKb = reader.IsDBNull(30) ? 0 : reader.GetInt64(30),
                MinIdealGrantKb = reader.IsDBNull(31) ? 0 : reader.GetInt64(31),
                MaxIdealGrantKb = reader.IsDBNull(32) ? 0 : reader.GetInt64(32),
                MinReservedThreads = reader.IsDBNull(33) ? 0 : reader.GetInt64(33),
                MaxReservedThreads = reader.IsDBNull(34) ? 0 : reader.GetInt64(34),
                MinUsedThreads = reader.IsDBNull(35) ? 0 : reader.GetInt64(35),
                MaxUsedThreads = reader.IsDBNull(36) ? 0 : reader.GetInt64(36),
                TotalClrUs = reader.IsDBNull(37) ? 0 : reader.GetInt64(37),
                PlanGenerationNum = reader.IsDBNull(38) ? 0 : reader.GetInt64(38),
                WorkerTimePerSecond = reader.IsDBNull(39) ? 0 : ToDouble(reader.GetValue(39)),
                DistinctTexts = reader.IsDBNull(40) ? 0 : reader.GetInt64(40),
                HostObjectName = reader.IsDBNull(41) ? null : reader.GetString(41),
                QueryText = reader.IsDBNull(42) ? "" : reader.GetString(42),
                QueryPlan = reader.IsDBNull(43) ? null : reader.GetString(43),
                ModuleObjectName = reader.IsDBNull(44) ? "" : reader.GetString(44),
                ModuleSchemaName = reader.IsDBNull(45) ? "" : reader.GetString(45),
                ModuleDatabaseName = reader.IsDBNull(46) ? "" : reader.GetString(46)
            });
        }

        return (items, candidateCount);
        }

        return await TopFill.RunAsync(top, RunRoundAsync);
        }
    }

    /// <summary>
    /// Gets query stats comparison between a current time range and a baseline range.
    /// Returns delta percentages for duration, CPU, reads, and execution count.
    /// </summary>
    public async Task<List<QueryStatsComparisonItem>> GetQueryStatsComparisonAsync(
        int serverId,
        DateTime currentStart, DateTime currentEnd,
        DateTime baselineStart, DateTime baselineEnd,
        IReadOnlyList<string>? databaseNames = null)
    {
        using var _q = TimeQuery("GetQueryStatsComparisonAsync", "v_query_stats comparison");
        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_stats", "collection_time", currentStart < baselineStart ? currentStart : baselineStart, ReadAsync, CancellationToken.None);

        async Task<List<QueryStatsComparisonItem>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 6, out var dbValues);

        command.CommandText = @"
WITH top_current AS (
    SELECT query_hash, database_name
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time > $2 AND collection_time <= $3" + dbClause + @"
    AND   delta_execution_count > 0
    GROUP BY query_hash, database_name
    ORDER BY SUM(delta_execution_count) DESC
    LIMIT 100
),
top_baseline AS (
    SELECT query_hash, database_name
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time > $4 AND collection_time <= $5" + dbClause + @"
    AND   delta_execution_count > 0
    GROUP BY query_hash, database_name
    ORDER BY SUM(delta_execution_count) DESC
    LIMIT 100
),
top_hashes AS (
    SELECT DISTINCT query_hash, database_name
    FROM (
        SELECT * FROM top_current
        UNION ALL
        SELECT * FROM top_baseline
    ) combined
),
current_period AS (
    SELECT th.database_name, th.query_hash,
           SUM(qs.delta_execution_count) AS exec_count,
           SUM(qs.delta_elapsed_time)::DOUBLE PRECISION / NULLIF(SUM(qs.delta_execution_count), 0) / 1000.0 AS avg_duration_ms,
           SUM(qs.delta_worker_time)::DOUBLE PRECISION / NULLIF(SUM(qs.delta_execution_count), 0) / 1000.0 AS avg_cpu_ms,
           SUM(qs.delta_physical_reads)::DOUBLE PRECISION / NULLIF(SUM(qs.delta_execution_count), 0) AS avg_reads,
           MAX(qs.query_text) AS query_text
    FROM top_hashes th
    INNER JOIN v_query_stats qs
      ON  qs.query_hash IS NOT DISTINCT FROM th.query_hash
      AND qs.database_name IS NOT DISTINCT FROM th.database_name
    WHERE qs.server_id = $1
    AND   qs.collection_time > $2 AND qs.collection_time <= $3
    AND   qs.delta_execution_count > 0
    GROUP BY th.database_name, th.query_hash
),
baseline_period AS (
    SELECT th.database_name, th.query_hash,
           SUM(qs.delta_execution_count) AS exec_count,
           SUM(qs.delta_elapsed_time)::DOUBLE PRECISION / NULLIF(SUM(qs.delta_execution_count), 0) / 1000.0 AS avg_duration_ms,
           SUM(qs.delta_worker_time)::DOUBLE PRECISION / NULLIF(SUM(qs.delta_execution_count), 0) / 1000.0 AS avg_cpu_ms,
           SUM(qs.delta_physical_reads)::DOUBLE PRECISION / NULLIF(SUM(qs.delta_execution_count), 0) AS avg_reads,
           MAX(qs.query_text) AS query_text
    FROM top_hashes th
    INNER JOIN v_query_stats qs
      ON  qs.query_hash IS NOT DISTINCT FROM th.query_hash
      AND qs.database_name IS NOT DISTINCT FROM th.database_name
    WHERE qs.server_id = $1
    AND   qs.collection_time > $4 AND qs.collection_time <= $5
    AND   qs.delta_execution_count > 0
    GROUP BY th.database_name, th.query_hash
)
SELECT COALESCE(c.database_name, b.database_name) AS database_name,
       COALESCE(c.query_hash, b.query_hash) AS query_hash,
       COALESCE(c.query_text, b.query_text) AS query_text,
       c.exec_count, c.avg_duration_ms, c.avg_cpu_ms, c.avg_reads,
       b.exec_count AS baseline_exec_count,
       b.avg_duration_ms AS baseline_avg_duration_ms,
       b.avg_cpu_ms AS baseline_avg_cpu_ms,
       b.avg_reads AS baseline_avg_reads
FROM current_period c
FULL OUTER JOIN baseline_period b
  ON  c.database_name IS NOT DISTINCT FROM b.database_name
  AND c.query_hash IS NOT DISTINCT FROM b.query_hash;";

        command.CommandText = SwapArchiveView(command.CommandText, "query_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = currentStart });
        command.Parameters.Add(new DuckDBParameter { Value = currentEnd });
        command.Parameters.Add(new DuckDBParameter { Value = baselineStart });
        command.Parameters.Add(new DuckDBParameter { Value = baselineEnd });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var items = new List<QueryStatsComparisonItem>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new QueryStatsComparisonItem
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                QueryHash = reader.IsDBNull(1) ? "" : reader.GetString(1),
                QueryText = reader.IsDBNull(2) ? "" : reader.GetString(2),
                ExecutionCount = reader.IsDBNull(3) ? 0 : ToInt64(reader.GetValue(3)),
                AvgDurationMs = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                AvgCpuMs = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
                AvgReads = reader.IsDBNull(6) ? 0 : ToDouble(reader.GetValue(6)),
                BaselineExecutionCount = reader.IsDBNull(7) ? 0 : ToInt64(reader.GetValue(7)),
                BaselineAvgDurationMs = reader.IsDBNull(8) ? 0 : ToDouble(reader.GetValue(8)),
                BaselineAvgCpuMs = reader.IsDBNull(9) ? 0 : ToDouble(reader.GetValue(9)),
                BaselineAvgReads = reader.IsDBNull(10) ? 0 : ToDouble(reader.GetValue(10)),
            });
        }

        return items;
        }
    }

    /// <summary>
    /// #11325: the host object of one query_hash, as Darling's twin reads it (DarlingTrendReader.HostObjectSql): the same table, the
    /// interval-honest rows (a stored interval of 0 is a restart row, as <see cref="GetQueryStatsSlicerDataAsync"/> leaves it out), and
    /// one database. A hash with no host object (ad-hoc rows keep host_object_name NULL) answers null. A hash seen under more than one
    /// host object takes its newest host object in the window. The count of distinct hashes the host object holds is not read: no
    /// index bounds it. Not wrapped in a try/catch, so an error in this read is an error and not an answer without the host_object keys.
    /// </summary>
    public async Task<string?> GetHostObjectAsync(
        int serverId, string databaseName, string queryHash, int hoursBack = 24, DateTime? asOfUtc = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, null, null, asOfUtc);

        return await ReadWindowSkippingEmptyArchiveAsync("query_stats", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<string?> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT host_object_name
FROM v_query_stats
WHERE server_id = $1
AND   database_name = $2
AND   query_hash = $3
AND   collection_time > $4
AND   collection_time <= $5
AND   host_object_name IS NOT NULL
AND   sample_interval_seconds IS DISTINCT FROM 0
ORDER BY collection_time DESC, host_object_name
LIMIT 1";

        command.CommandText = SwapArchiveView(command.CommandText, "query_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = databaseName });
        command.Parameters.Add(new DuckDBParameter { Value = queryHash });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        using var reader = await command.ExecuteReaderAsync();
        return await reader.ReadAsync() && !reader.IsDBNull(0) ? reader.GetString(0) : null;
        }
    }

    /// <summary>
    /// Gets collection-level history for a specific query hash (for drilldown).
    /// </summary>
    public async Task<List<QueryStatsHistoryRow>> GetQueryStatsHistoryAsync(int serverId, string databaseName, string queryHash, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_stats", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<List<QueryStatsHistoryRow>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT
    collection_time,
    delta_execution_count,
    delta_worker_time,
    delta_elapsed_time,
    delta_logical_reads,
    delta_logical_writes,
    delta_physical_reads,
    delta_rows,
    delta_spills,
    min_dop,
    max_dop,
    min_worker_time,
    max_worker_time,
    min_elapsed_time,
    max_elapsed_time,
    query_plan_hash,
    min_grant_kb,
    max_grant_kb,
    min_used_grant_kb,
    max_used_grant_kb,
    min_ideal_grant_kb,
    max_ideal_grant_kb,
    min_reserved_threads,
    max_reserved_threads,
    min_used_threads,
    max_used_threads,
    min_physical_reads,
    max_physical_reads,
    min_rows,
    max_rows,
    min_spills,
    max_spills,
    total_clr_time,
    creation_time,
    last_execution_time,
    execution_count,
    total_worker_time,
    total_elapsed_time,
    total_logical_reads,
    total_logical_writes,
    total_physical_reads,
    total_rows,
    total_spills,
    sql_handle,
    plan_handle,
    query_hash,
    sample_interval_seconds
FROM v_query_stats
WHERE server_id = $1
AND   database_name = $2
AND   query_hash = $3
AND   collection_time > $4
AND   collection_time <= $5
ORDER BY collection_time";

        command.CommandText = SwapArchiveView(command.CommandText, "query_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = databaseName });
        command.Parameters.Add(new DuckDBParameter { Value = queryHash });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        var items = new List<QueryStatsHistoryRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new QueryStatsHistoryRow
            {
                CollectionTime = reader.GetDateTime(0),
                DeltaExecutions = reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                DeltaCpuUs = reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                DeltaElapsedUs = reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                DeltaLogicalReads = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                DeltaLogicalWrites = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                DeltaPhysicalReads = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                DeltaRows = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                DeltaSpills = reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                MinDop = reader.IsDBNull(9) ? 0 : reader.GetInt32(9),
                MaxDop = reader.IsDBNull(10) ? 0 : reader.GetInt32(10),
                MinCpuUs = reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                MaxCpuUs = reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
                MinElapsedUs = reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
                MaxElapsedUs = reader.IsDBNull(14) ? 0 : reader.GetInt64(14),
                QueryPlanHash = reader.IsDBNull(15) ? "" : reader.GetString(15),
                MinGrantKb = reader.IsDBNull(16) ? 0 : reader.GetInt64(16),
                MaxGrantKb = reader.IsDBNull(17) ? 0 : reader.GetInt64(17),
                MinUsedGrantKb = reader.IsDBNull(18) ? 0 : reader.GetInt64(18),
                MaxUsedGrantKb = reader.IsDBNull(19) ? 0 : reader.GetInt64(19),
                MinIdealGrantKb = reader.IsDBNull(20) ? 0 : reader.GetInt64(20),
                MaxIdealGrantKb = reader.IsDBNull(21) ? 0 : reader.GetInt64(21),
                MinReservedThreads = reader.IsDBNull(22) ? 0 : reader.GetInt64(22),
                MaxReservedThreads = reader.IsDBNull(23) ? 0 : reader.GetInt64(23),
                MinUsedThreads = reader.IsDBNull(24) ? 0 : reader.GetInt64(24),
                MaxUsedThreads = reader.IsDBNull(25) ? 0 : reader.GetInt64(25),
                MinPhysicalReads = reader.IsDBNull(26) ? 0 : reader.GetInt64(26),
                MaxPhysicalReads = reader.IsDBNull(27) ? 0 : reader.GetInt64(27),
                MinRows = reader.IsDBNull(28) ? 0 : reader.GetInt64(28),
                MaxRows = reader.IsDBNull(29) ? 0 : reader.GetInt64(29),
                MinSpills = reader.IsDBNull(30) ? 0 : reader.GetInt64(30),
                MaxSpills = reader.IsDBNull(31) ? 0 : reader.GetInt64(31),
                TotalClrTimeUs = reader.IsDBNull(32) ? 0 : reader.GetInt64(32),
                CreationTime = reader.IsDBNull(33) ? (DateTime?)null : reader.GetDateTime(33),
                LastExecutionTime = reader.IsDBNull(34) ? (DateTime?)null : reader.GetDateTime(34),
                TotalExecutions = reader.IsDBNull(35) ? 0 : reader.GetInt64(35),
                TotalCpuUs = reader.IsDBNull(36) ? 0 : reader.GetInt64(36),
                TotalElapsedUs = reader.IsDBNull(37) ? 0 : reader.GetInt64(37),
                TotalLogicalReads = reader.IsDBNull(38) ? 0 : reader.GetInt64(38),
                TotalLogicalWrites = reader.IsDBNull(39) ? 0 : reader.GetInt64(39),
                TotalPhysicalReads = reader.IsDBNull(40) ? 0 : reader.GetInt64(40),
                TotalRows = reader.IsDBNull(41) ? 0 : reader.GetInt64(41),
                TotalSpills = reader.IsDBNull(42) ? 0 : reader.GetInt64(42),
                SqlHandle = reader.IsDBNull(43) ? "" : reader.GetString(43),
                PlanHandle = reader.IsDBNull(44) ? "" : reader.GetString(44),
                QueryHash = reader.IsDBNull(45) ? "" : reader.GetString(45),
                SampleIntervalSeconds = reader.IsDBNull(46) ? (int?)null : reader.GetInt32(46)
            });
        }

        return items;
    }
        }

    /// <summary>
    /// Gets collection-level history for a specific procedure (for drilldown).
    /// </summary>
    public async Task<List<ProcedureStatsHistoryRow>> GetProcedureStatsHistoryAsync(int serverId, string databaseName, string schemaName, string objectName, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);

        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        return await ReadWindowSkippingEmptyArchiveAsync("procedure_stats", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<List<ProcedureStatsHistoryRow>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT
    collection_time,
    delta_execution_count,
    delta_worker_time,
    delta_elapsed_time,
    delta_logical_reads,
    delta_logical_writes,
    delta_physical_reads,
    min_worker_time,
    max_worker_time,
    min_elapsed_time,
    max_elapsed_time,
    total_spills,
    min_logical_reads,
    max_logical_reads,
    min_physical_reads,
    max_physical_reads,
    min_logical_writes,
    max_logical_writes,
    min_spills,
    max_spills,
    sql_handle,
    plan_handle,
    cached_time,
    last_execution_time,
    object_type,
    execution_count,
    total_worker_time,
    total_elapsed_time,
    total_logical_reads,
    total_physical_reads,
    total_logical_writes,
    delta_spills,
    /* #3540 (v61): the STORED interval where the row has one — including 0, which the grid shows as the
       Interval (sec) 0 the query_stats history has always shown for an unknowable row — and the LAG over
       collection_time this read always derived for a pre-v61 row (NULL) that never recorded one. */
    COALESCE(sample_interval_seconds, CAST(extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))) AS BIGINT)) AS sample_interval_seconds
FROM v_procedure_stats
WHERE server_id = $1
AND   database_name = $2
AND   schema_name = $3
AND   object_name = $4
/* A pre-v61 row takes its interval from the row before it, so the row stamped on $5 is read as that predecessor only:
   QUALIFY drops it after the LAG, and every row returned was collected in ($5, $6]. */
AND   collection_time >= $5
AND   collection_time <= $6
QUALIFY collection_time > $5
ORDER BY collection_time";

        command.CommandText = SwapArchiveView(command.CommandText, "procedure_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = databaseName });
        command.Parameters.Add(new DuckDBParameter { Value = schemaName });
        command.Parameters.Add(new DuckDBParameter { Value = objectName });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });

        var items = new List<ProcedureStatsHistoryRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new ProcedureStatsHistoryRow
            {
                CollectionTime = reader.GetDateTime(0),
                DeltaExecutions = reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                DeltaCpuUs = reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                DeltaElapsedUs = reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                DeltaLogicalReads = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                DeltaLogicalWrites = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                DeltaPhysicalReads = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                MinWorkerTimeUs = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                MaxWorkerTimeUs = reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                MinElapsedTimeUs = reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                MaxElapsedTimeUs = reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                TotalSpills = reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                MinLogicalReads = reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
                MaxLogicalReads = reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
                MinPhysicalReads = reader.IsDBNull(14) ? 0 : reader.GetInt64(14),
                MaxPhysicalReads = reader.IsDBNull(15) ? 0 : reader.GetInt64(15),
                MinLogicalWrites = reader.IsDBNull(16) ? 0 : reader.GetInt64(16),
                MaxLogicalWrites = reader.IsDBNull(17) ? 0 : reader.GetInt64(17),
                MinSpills = reader.IsDBNull(18) ? 0 : reader.GetInt64(18),
                MaxSpills = reader.IsDBNull(19) ? 0 : reader.GetInt64(19),
                SqlHandle = reader.IsDBNull(20) ? "" : reader.GetString(20),
                PlanHandle = reader.IsDBNull(21) ? "" : reader.GetString(21),
                CachedTime = reader.IsDBNull(22) ? (DateTime?)null : reader.GetDateTime(22),
                LastExecutionTime = reader.IsDBNull(23) ? (DateTime?)null : reader.GetDateTime(23),
                ObjectType = reader.IsDBNull(24) ? "" : reader.GetString(24),
                TotalExecutions = reader.IsDBNull(25) ? 0 : reader.GetInt64(25),
                TotalCpuUs = reader.IsDBNull(26) ? 0 : reader.GetInt64(26),
                TotalElapsedUs = reader.IsDBNull(27) ? 0 : reader.GetInt64(27),
                TotalLogicalReads = reader.IsDBNull(28) ? 0 : reader.GetInt64(28),
                TotalPhysicalReads = reader.IsDBNull(29) ? 0 : reader.GetInt64(29),
                TotalLogicalWrites = reader.IsDBNull(30) ? 0 : reader.GetInt64(30),
                DeltaSpills = reader.IsDBNull(31) ? 0 : reader.GetInt64(31),
                SampleIntervalSeconds = reader.IsDBNull(32) ? (int?)null : Convert.ToInt32(reader.GetValue(32))
            });
        }

        return items;
    }
        }

    /// <summary>
    /// #5449: the rows the per-procedure history CHART plots: the history rows plus a zero row at each collector run that
    /// stored nothing for this procedure between its first and last stored row (see <see cref="ProcedureHistoryIdleRuns"/>).
    /// The collector keeps no row for a procedure that did no work in a cycle, where an older store kept one with deltas 0, so
    /// without these the chart draws a line across the quiet minutes. Only SUCCESS runs count: a failed run says nothing about
    /// the procedure. The grid keeps listing the stored rows.
    /// </summary>
    public async Task<List<ProcedureStatsHistoryRow>> GetProcedureStatsHistoryChartRowsAsync(int serverId, IReadOnlyList<ProcedureStatsHistoryRow> history)
    {
        if (history.Count == 0)
        {
            return new List<ProcedureStatsHistoryRow>();
        }

        var ordered = history.OrderBy(r => r.CollectionTime).ToList();
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT collection_time
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = 'procedure_stats'
AND   status = 'SUCCESS'
AND   collection_time > $2
AND   collection_time <= $3
ORDER BY collection_time";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = ordered[0].CollectionTime });
        command.Parameters.Add(new DuckDBParameter { Value = ordered[^1].CollectionTime });

        var runs = new List<DateTime>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            runs.Add(reader.GetDateTime(0));
        }

        var idle = ProcedureHistoryIdleRuns.IdleRunTimes(ordered.Select(r => r.CollectionTime).ToList(), runs);
        return ProcedureHistoryIdleRuns.ChartRows(ordered, idle);
    }

    /// <summary>
    /// Looks up a cached query plan from DuckDB by server_id and query_hash.
    /// Returns the most recently collected plan XML, or null if not found.
    /// </summary>
    public async Task<string?> GetCachedQueryPlanAsync(int serverId, string queryHash)
    {
        const string query = @"
SELECT query_plan_xml
FROM v_query_stats
WHERE server_id = $1
AND   query_hash = $2
AND   query_plan_xml IS NOT NULL
AND   query_plan_xml <> ''
ORDER BY collection_time DESC
LIMIT 1";

        using var connection = await OpenConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = query;
        cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = queryHash });
        var result = await cmd.ExecuteScalarAsync();
        return result as string;
    }

    public async Task<string?> GetCachedProcedurePlanAsync(int serverId, string planHandle, CancellationToken cancellationToken = default)
    {
        const string query = @"
SELECT query_plan_xml
FROM v_query_stats
WHERE server_id = $1
AND   plan_handle = $2
AND   query_plan_xml IS NOT NULL
AND   query_plan_xml <> ''
ORDER BY collection_time DESC
LIMIT 1";

        using var connection = await OpenConnectionAsync(timer: null, cancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = query;
        cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = planHandle });
        var result = await cmd.ExecuteScalarAsync(cancellationToken);
        return result as string;
    }

    /// <summary>
    /// Fetches a query plan on-demand from the remote server by query hash.
    /// </summary>
    public static async Task<string?> FetchQueryPlanOnDemandAsync(string connectionString, string queryHash)
    {
        const string query = @"
SELECT TOP (1)
    query_plan_text = tqp.query_plan
FROM sys.dm_exec_query_stats AS qs
OUTER APPLY sys.dm_exec_text_query_plan(qs.plan_handle, qs.statement_start_offset, qs.statement_end_offset) AS tqp
WHERE CONVERT(varchar(64), qs.query_hash, 1) = @query_hash
AND   tqp.query_plan IS NOT NULL
ORDER BY
    qs.total_elapsed_time DESC
OPTION(RECOMPILE);";

        using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        using var command = new SqlCommand(query, connection) { CommandTimeout = 30 };
        command.Parameters.Add(new SqlParameter("@query_hash", SqlDbType.VarChar, 64) { Value = queryHash });
        var result = await command.ExecuteScalarAsync();
        return result as string;
    }

    /// <summary>
    /// Fetches a procedure plan on-demand from the remote server by object name.
    /// Uses three-part naming with sp_executesql for Azure SQL DB compatibility.
    /// </summary>
    public static async Task<string?> FetchProcedurePlanOnDemandAsync(string connectionString, string databaseName, string schemaName, string objectName)
    {
        using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();

        /*
        Validate the database name exists and get the QUOTENAME'd version
        to prevent SQL injection via malicious database names
        */
        var quotedDbName = await GetValidatedDatabaseNameAsync(connection, databaseName);
        if (quotedDbName == null)
        {
            return null;
        }

        /*
        Use three-part naming (database.sys.sp_executesql) instead of USE statement
        for Azure SQL DB compatibility
        */
        var query = $@"
EXECUTE {quotedDbName}.sys.sp_executesql
    N'
SELECT TOP (1)
    query_plan_text = tqp.query_plan
FROM sys.dm_exec_procedure_stats AS ps
OUTER APPLY sys.dm_exec_text_query_plan(ps.plan_handle, 0, -1) AS tqp
WHERE ps.database_id = DB_ID()
AND   OBJECT_NAME(ps.object_id, ps.database_id) COLLATE DATABASE_DEFAULT = @object_name COLLATE DATABASE_DEFAULT
AND   OBJECT_SCHEMA_NAME(ps.object_id, ps.database_id) COLLATE DATABASE_DEFAULT = @schema_name COLLATE DATABASE_DEFAULT
AND   tqp.query_plan IS NOT NULL
ORDER BY
    ps.total_elapsed_time DESC
OPTION(RECOMPILE);',
    N'@object_name sysname, @schema_name sysname',
    @object_name,
    @schema_name;";

        using var command = new SqlCommand(query, connection) { CommandTimeout = 30 };
        command.Parameters.Add(new SqlParameter("@object_name", SqlDbType.NVarChar, 128) { Value = objectName });
        command.Parameters.Add(new SqlParameter("@schema_name", SqlDbType.NVarChar, 128) { Value = schemaName });
        var result = await command.ExecuteScalarAsync();
        return result as string;
    }

    /// <summary>
    /// Fetches a query plan on-demand by sql_handle + statement offsets.
    /// Used for Blocked Process Reports, where query_hash is not present in the
    /// XE event payload — only the sql_handle and offsets from executionStack frames.
    /// </summary>
    public static async Task<string?> FetchPlanBySqlHandleAsync(
        string connectionString,
        string databaseName,
        string sqlHandleHex,
        int statementStartOffset,
        int statementEndOffset)
    {
        if (string.IsNullOrWhiteSpace(sqlHandleHex)) return null;
        var handleBytes = HexStringToBytes(sqlHandleHex);
        if (handleBytes == null || handleBytes.Length == 0) return null;

        using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();

        var quotedDbName = await GetValidatedDatabaseNameAsync(connection, databaseName)
                           ?? "[master]";

        var query = $@"
EXECUTE {quotedDbName}.sys.sp_executesql
    N'
SELECT TOP (1)
    query_plan_text = tqp.query_plan
FROM sys.dm_exec_query_stats AS qs
OUTER APPLY sys.dm_exec_text_query_plan(qs.plan_handle, qs.statement_start_offset, qs.statement_end_offset) AS tqp
WHERE qs.sql_handle = @h
AND   qs.statement_start_offset = @stmt_start
AND   qs.statement_end_offset = @stmt_end
AND   tqp.query_plan IS NOT NULL
ORDER BY
    qs.last_execution_time DESC
OPTION(RECOMPILE);',
    N'@h varbinary(64), @stmt_start integer, @stmt_end integer',
    @h, @stmt_start, @stmt_end;";

        using var command = new SqlCommand(query, connection) { CommandTimeout = 30 };
        command.Parameters.Add(new SqlParameter("@h", SqlDbType.VarBinary, 64) { Value = handleBytes });
        command.Parameters.Add(new SqlParameter("@stmt_start", SqlDbType.Int) { Value = statementStartOffset });
        command.Parameters.Add(new SqlParameter("@stmt_end", SqlDbType.Int) { Value = statementEndOffset });
        var result = await command.ExecuteScalarAsync();
        return result as string;
    }

    private static byte[]? HexStringToBytes(string hex)
    {
        var start = hex.StartsWith("0x", StringComparison.OrdinalIgnoreCase) ? 2 : 0;
        var len = hex.Length - start;
        if (len <= 0 || (len % 2) != 0) return null;
        var bytes = new byte[len / 2];
        for (int i = 0; i < bytes.Length; i++)
        {
            if (!byte.TryParse(hex.AsSpan(start + i * 2, 2),
                               System.Globalization.NumberStyles.HexNumber,
                               System.Globalization.CultureInfo.InvariantCulture,
                               out bytes[i]))
            {
                return null;
            }
        }
        return bytes;
    }

    /// <summary>
    /// Gets the Top Procedures strip's buckets for a server, at the width <see cref="SlicerBuckets"/> picks for the window: a minute
    /// over a short window, an hour over a day. A restart row (a stored sample interval of 0) is left out, so a bucket that holds
    /// only restart rows is not drawn. A row with no stored interval is kept.
    /// </summary>
    public async Task<List<TimeSliceBucket>> GetProcStatsSlicerDataAsync(
        int serverId, int hoursBack, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);
        var bucketMinutes = SlicerBuckets.MinutesFor(startTime, endTime);

        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        return await ReadWindowSkippingEmptyArchiveAsync("procedure_stats", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<List<TimeSliceBucket>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 5, out var dbValues);
        /* $4 is the bucket width in minutes, on the grid every width of SlicerBuckets divides. */
        var bucket = $"time_bucket(to_minutes(CAST($4 AS INTEGER)), collection_time, {TrendBuckets.OriginSql})";

        command.CommandText = @"
SELECT
    " + bucket + @" AS bucket,
    /* #5449: a procedure that did no work in a cycle has no stored row now (old data still has its zero-delta row), so
       the count is of procedures WITH work: the same number on both. */
    COUNT(DISTINCT object_name) FILTER (WHERE COALESCE(delta_execution_count, 0) > 0 OR COALESCE(delta_worker_time, 0) > 0 OR COALESCE(delta_elapsed_time, 0) > 0) AS proc_count,
    COALESCE(SUM(delta_worker_time), 0) / 1000.0 AS total_cpu_ms,
    COALESCE(SUM(delta_elapsed_time), 0) / 1000.0 AS total_elapsed_ms,
    COALESCE(SUM(delta_logical_reads), 0) AS total_reads,
    COALESCE(SUM(delta_logical_writes), 0) AS total_writes,
    COALESCE(SUM(delta_physical_reads), 0) AS total_physical_reads
FROM v_procedure_stats
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   sample_interval_seconds IS DISTINCT FROM 0" + dbClause + @"
GROUP BY " + bucket + @"
ORDER BY bucket";

        command.CommandText = SwapArchiveView(command.CommandText, "procedure_stats", relation);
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
                /* Ordinal 4 (total_reads) is the LOGICAL-reads aggregate — TotalReads and TotalLogicalReads
                   are deliberate aliases of it, same as the query-stats and Query Store slicers. Physical
                   reads ride separately at ordinal 6; this reader shipped without that mapping, so the
                   physical column was computed and then dropped on the floor (#3556, the #3530 bug's twin). */
                TotalReads = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                TotalWrites = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
                TotalLogicalReads = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                TotalPhysicalReads = reader.IsDBNull(6) ? 0 : ToDouble(reader.GetValue(6)),
                Value = reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
            });
        }
        return items;
    }
        }

    public async Task<List<ProcedureStatsRow>> GetTopProceduresByCpuAsync(int serverId, int hoursBack = 24, int top = 50, DateTime? fromDate = null, DateTime? toDate = null, ServerClock? serverClock = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null, IReadOnlyList<string>? excludeDatabaseNames = null, QueryTagReadScope? tags = null)
    {
        using var _q = TimeQuery("GetTopProceduresByCpuAsync", "v_procedure_stats top N by CPU");
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        return await ReadWindowSkippingEmptyArchiveAsync("procedure_stats", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<List<ProcedureStatsRow>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 6, out var dbValues);

        /* #5633 review: databases the server dropped, left out of an all-databases ranking. NULL-safe: a row with no database name stays. */
        var excludeClause = BuildDbExcludeClause(excludeDatabaseNames, "database_name", 6 + dbValues.Count, out var excludeValues);
        var tagValues = new List<object>();
        command.CommandText = @"
SELECT
    database_name,
    schema_name,
    object_name,
    object_type,
    SUM(delta_execution_count) AS total_executions,
    SUM(delta_worker_time) AS total_cpu_us,
    SUM(delta_elapsed_time) AS total_elapsed_us,
    SUM(delta_logical_reads) AS total_reads,
    SUM(delta_logical_writes) AS total_writes,
    SUM(delta_physical_reads) AS total_physical_reads,
    MIN(min_worker_time) AS min_worker_time,
    MAX(max_worker_time) AS max_worker_time,
    MIN(min_elapsed_time) AS min_elapsed_time,
    MAX(max_elapsed_time) AS max_elapsed_time,
    MIN(min_logical_reads) AS min_logical_reads,
    MAX(max_logical_reads) AS max_logical_reads,
    MIN(min_physical_reads) AS min_physical_reads,
    MAX(max_physical_reads) AS max_physical_reads,
    MIN(min_logical_writes) AS min_logical_writes,
    MAX(max_logical_writes) AS max_logical_writes,
    SUM(delta_spills) AS total_spills,
    MIN(min_spills) AS min_spills,
    MAX(max_spills) AS max_spills,
    MAX(cached_time) AS cached_time,
    MAX(last_execution_time) AS last_execution_time,
    MAX(sql_handle) AS sql_handle,
    MAX(plan_handle) AS plan_handle,
    CAST(SUM(delta_spills) AS DOUBLE PRECISION) / NULLIF(SUM(delta_execution_count), 0) AS avg_spills
FROM v_procedure_stats
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   last_execution_time >= $2 + $5 * INTERVAL '1' MINUTE" + dbClause + excludeClause + (tags is null ? "" : QueryTagReadScope.ObjectToken("database_name", "schema_name", "object_name")) + @"
GROUP BY database_name, schema_name, object_name, object_type
HAVING SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0
/* #7908: the ranking ends on the whole group key, so procedures tied at the cut (zero CPU on a quiet window) come back in
   one order every time, as the queries read and Darling's procedures read do. */
ORDER BY SUM(delta_worker_time) DESC, database_name, schema_name, object_name, object_type
LIMIT $4";
        if (tags is not null)
        {
            command.CommandText = tags.Apply(command.CommandText, 6 + dbValues.Count + excludeValues.Count);
            tagValues.AddRange(tags.ParameterValues);
        }

        command.CommandText = SwapArchiveView(command.CommandText, "procedure_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = top });
        /* $5: the window start on the server's clock, as in GetTopQueriesByCpuAsync (#4766). */
        command.Parameters.Add(new DuckDBParameter { Value = (serverClock ?? ServerClock.Utc).OffsetMinutesAt(startTime) });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        foreach (var db in excludeValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        foreach (var tagValue in tagValues)
            command.Parameters.Add(new DuckDBParameter { Value = tagValue });

        var items = new List<ProcedureStatsRow>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new ProcedureStatsRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                SchemaName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                ObjectName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                ObjectType = reader.IsDBNull(3) ? "" : reader.GetString(3),
                TotalExecutions = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                TotalCpuUs = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                TotalElapsedUs = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                TotalLogicalReads = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                TotalLogicalWrites = reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                TotalPhysicalReads = reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                MinWorkerTimeUs = reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                MaxWorkerTimeUs = reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                MinElapsedTimeUs = reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
                MaxElapsedTimeUs = reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
                MinLogicalReads = reader.IsDBNull(14) ? 0 : reader.GetInt64(14),
                MaxLogicalReads = reader.IsDBNull(15) ? 0 : reader.GetInt64(15),
                MinPhysicalReads = reader.IsDBNull(16) ? 0 : reader.GetInt64(16),
                MaxPhysicalReads = reader.IsDBNull(17) ? 0 : reader.GetInt64(17),
                MinLogicalWrites = reader.IsDBNull(18) ? 0 : reader.GetInt64(18),
                MaxLogicalWrites = reader.IsDBNull(19) ? 0 : reader.GetInt64(19),
                TotalSpills = reader.IsDBNull(20) ? 0 : reader.GetInt64(20),
                MinSpills = reader.IsDBNull(21) ? 0 : reader.GetInt64(21),
                MaxSpills = reader.IsDBNull(22) ? 0 : reader.GetInt64(22),
                CachedTime = reader.IsDBNull(23) ? (DateTime?)null : reader.GetDateTime(23),
                LastExecutionTime = reader.IsDBNull(24) ? (DateTime?)null : reader.GetDateTime(24),
                SqlHandle = reader.IsDBNull(25) ? "" : reader.GetString(25),
                PlanHandle = reader.IsDBNull(26) ? "" : reader.GetString(26),
                AvgSpills = reader.IsDBNull(27) ? 0 : ToDouble(reader.GetValue(27))
            });
        }

        return items;
    }
        }

    /// <summary>
    /// The statement behind <see cref="GetProcedureStatsComparisonAsync"/>, split out so a test can run it beside the
    /// pre-#5381 statement it replaced. <paramref name="dbClause"/> is the <see cref="BuildDbInClause"/> predicate (or empty).
    /// </summary>
    internal static string ProcedureStatsComparisonSql(string dbClause) => @"
WITH top_current AS (
    SELECT database_name, schema_name, object_name
    FROM v_procedure_stats
    WHERE server_id = $1
    AND   collection_time > $2 AND collection_time <= $3" + dbClause + @"
    AND   delta_execution_count > 0
    GROUP BY database_name, schema_name, object_name
    ORDER BY SUM(delta_execution_count) DESC
    LIMIT 100
),
top_baseline AS (
    SELECT database_name, schema_name, object_name
    FROM v_procedure_stats
    WHERE server_id = $1
    AND   collection_time > $4 AND collection_time <= $5" + dbClause + @"
    AND   delta_execution_count > 0
    GROUP BY database_name, schema_name, object_name
    ORDER BY SUM(delta_execution_count) DESC
    LIMIT 100
),
top_procs AS (
    SELECT DISTINCT database_name, schema_name, object_name
    FROM (
        SELECT * FROM top_current
        UNION ALL
        SELECT * FROM top_baseline
    ) combined
),
current_period AS (
    SELECT tp.database_name, tp.schema_name, tp.object_name,
           SUM(ps.delta_execution_count) AS exec_count,
           SUM(ps.delta_elapsed_time)::DOUBLE PRECISION / NULLIF(SUM(ps.delta_execution_count), 0) / 1000.0 AS avg_duration_ms,
           SUM(ps.delta_worker_time)::DOUBLE PRECISION / NULLIF(SUM(ps.delta_execution_count), 0) / 1000.0 AS avg_cpu_ms,
           SUM(ps.delta_physical_reads)::DOUBLE PRECISION / NULLIF(SUM(ps.delta_execution_count), 0) AS avg_reads,
           MAX(ps.sql_handle) AS sql_handle
    FROM top_procs tp
    INNER JOIN v_procedure_stats ps
      ON  ps.database_name IS NOT DISTINCT FROM tp.database_name
      AND ps.schema_name IS NOT DISTINCT FROM tp.schema_name
      AND ps.object_name IS NOT DISTINCT FROM tp.object_name
    WHERE ps.server_id = $1
    AND   ps.collection_time > $2 AND ps.collection_time <= $3
    AND   ps.delta_execution_count > 0
    GROUP BY tp.database_name, tp.schema_name, tp.object_name
),
baseline_period AS (
    SELECT tp.database_name, tp.schema_name, tp.object_name,
           SUM(ps.delta_execution_count) AS exec_count,
           SUM(ps.delta_elapsed_time)::DOUBLE PRECISION / NULLIF(SUM(ps.delta_execution_count), 0) / 1000.0 AS avg_duration_ms,
           SUM(ps.delta_worker_time)::DOUBLE PRECISION / NULLIF(SUM(ps.delta_execution_count), 0) / 1000.0 AS avg_cpu_ms,
           SUM(ps.delta_physical_reads)::DOUBLE PRECISION / NULLIF(SUM(ps.delta_execution_count), 0) AS avg_reads,
           MAX(ps.sql_handle) AS sql_handle
    FROM top_procs tp
    INNER JOIN v_procedure_stats ps
      ON  ps.database_name IS NOT DISTINCT FROM tp.database_name
      AND ps.schema_name IS NOT DISTINCT FROM tp.schema_name
      AND ps.object_name IS NOT DISTINCT FROM tp.object_name
    WHERE ps.server_id = $1
    AND   ps.collection_time > $4 AND ps.collection_time <= $5
    AND   ps.delta_execution_count > 0
    GROUP BY tp.database_name, tp.schema_name, tp.object_name
),
joined AS (
    SELECT COALESCE(c.database_name, b.database_name) AS database_name,
           COALESCE(c.schema_name, b.schema_name) AS schema_name,
           COALESCE(c.object_name, b.object_name) AS object_name,
           c.exec_count, c.avg_duration_ms, c.avg_cpu_ms, c.avg_reads,
           b.exec_count AS baseline_exec_count,
           b.avg_duration_ms AS baseline_avg_duration_ms,
           b.avg_cpu_ms AS baseline_avg_cpu_ms,
           b.avg_reads AS baseline_avg_reads,
           COALESCE(c.sql_handle, b.sql_handle) AS text_handle
    FROM current_period c
    FULL OUTER JOIN baseline_period b
      ON  c.database_name IS NOT DISTINCT FROM b.database_name
      AND c.schema_name IS NOT DISTINCT FROM b.schema_name
      AND c.object_name IS NOT DISTINCT FROM b.object_name
),
texts AS (
    /* #1981: a REPRESENTATIVE statement of the procedure, resolved through the same normalized
       sql_handle join the #1568 module attribution relies on (both stores persist the identical
       CONVERT(varchar(130), ..., 1) text). procedure_stats captures no text of its own, so this is
       the latest captured statement from inside the module - parity with the other two comparison
       grids' text columns, labeled a statement rather than the definition.
       #5381: fetched AFTER the comparison is built, for the compared procedures' handles only, and from the
       comparison's own two ranges, not the span between them (a baseline weeks before the current range would
       otherwise read every file in the gap). It was a LATERAL over v_query_stats with no time
       filter, which DuckDB runs as a window over every archived query_stats row with query_text carried through
       it, so the read's memory grew with the archive (an out of memory at Lite's 1 GB limit from five daily
       files). The pick is the same - the newest row of the handle that carries a text - with the row collected
       last winning a tie on the time, as every other newest-text pick does (#5299 round 2 N3). Difference from
       the lateral, on purpose: a handle with no captured statement inside the window now reads blank rather
       than showing an older statement from outside it. */
    SELECT qs.sql_handle,
           arg_max(qs.query_text, (qs.collection_time, qs.collection_id)) AS query_text
    FROM v_query_stats qs
    JOIN (SELECT DISTINCT text_handle FROM joined WHERE text_handle IS NOT NULL) h
      ON h.text_handle = qs.sql_handle
    WHERE qs.server_id = $1
    AND   qs.query_text IS NOT NULL
    AND   ((qs.collection_time > $2 AND qs.collection_time <= $3)
        OR (qs.collection_time > $4 AND qs.collection_time <= $5))
    GROUP BY qs.sql_handle
)
SELECT j.database_name, j.schema_name, j.object_name,
       j.exec_count, j.avg_duration_ms, j.avg_cpu_ms, j.avg_reads,
       j.baseline_exec_count, j.baseline_avg_duration_ms, j.baseline_avg_cpu_ms, j.baseline_avg_reads,
       t.query_text
FROM joined j
LEFT JOIN texts t ON t.sql_handle = j.text_handle;";

    /// <summary>
    /// Gets procedure stats comparison between a current time range and a baseline range.
    /// </summary>
    public async Task<List<ProcedureStatsComparisonItem>> GetProcedureStatsComparisonAsync(
        int serverId,
        DateTime currentStart, DateTime currentEnd,
        DateTime baselineStart, DateTime baselineEnd,
        IReadOnlyList<string>? databaseNames = null)
    {
        using var _q = TimeQuery("GetProcedureStatsComparisonAsync", "v_procedure_stats comparison");
        /* #7256: the statement reads procedure_stats and query_stats (the text lookup), and each is read as its hot table alone when its own
           archive holds nothing at or after the start of the earlier range. */
        string[] tables = ["procedure_stats", "query_stats"];
        return await ReadWindowSkippingEmptyArchivesAsync(tables, "collection_time", currentStart < baselineStart ? currentStart : baselineStart, ReadAsync, CancellationToken.None);

        async Task<List<ProcedureStatsComparisonItem>> ReadAsync(Func<string, string> relationFor)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 6, out var dbValues);

        command.CommandText = ProcedureStatsComparisonSql(dbClause);

        command.CommandText = SwapViews(command.CommandText, tables, relationFor);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = currentStart });
        command.Parameters.Add(new DuckDBParameter { Value = currentEnd });
        command.Parameters.Add(new DuckDBParameter { Value = baselineStart });
        command.Parameters.Add(new DuckDBParameter { Value = baselineEnd });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var items = new List<ProcedureStatsComparisonItem>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            items.Add(new ProcedureStatsComparisonItem
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                SchemaName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                ObjectName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                ExecutionCount = reader.IsDBNull(3) ? 0 : ToInt64(reader.GetValue(3)),
                AvgDurationMs = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                AvgCpuMs = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
                AvgReads = reader.IsDBNull(6) ? 0 : ToDouble(reader.GetValue(6)),
                BaselineExecutionCount = reader.IsDBNull(7) ? 0 : ToInt64(reader.GetValue(7)),
                BaselineAvgDurationMs = reader.IsDBNull(8) ? 0 : ToDouble(reader.GetValue(8)),
                BaselineAvgCpuMs = reader.IsDBNull(9) ? 0 : ToDouble(reader.GetValue(9)),
                BaselineAvgReads = reader.IsDBNull(10) ? 0 : ToDouble(reader.GetValue(10)),
                QueryText = reader.IsDBNull(11) ? "" : reader.GetString(11),
            });
        }

        return items;
        }
    }

    /// <summary>
    /// Gets query duration trend — elapsed ms per second per collection snapshot, the summed
    /// <c>delta_elapsed_time</c> divided by the collection's interval.
    /// <para><b>The interval is the one the store HAS (#3653 A11).</b> <c>query_stats</c> has carried
    /// <c>sample_interval_seconds</c> since its first schema, stamped per row by the shared delta calculator
    /// from the same two collection instants a LAG over <c>collection_time</c> re-derives — on a steady series
    /// the two agree to the second, and they differ exactly where they must: a row the calculator could not
    /// difference (first sighting, counter reset, a gap past the delta policy — in practice a restart) stores
    /// <c>0</c> beside a <c>0</c> delta, and the LAG this read used to recompute divided that fabricated 0 by
    /// the real elapsed seconds into a confident <c>0.00 ms/sec</c> at exactly the instant nothing was
    /// knowable. Read the way <see cref="GetProcedureDurationTrendAsync"/> has read since v61: <c>MAX</c> over
    /// the collection's rows (a plan the TOP (150) just readmitted stores 0 beside its siblings' real interval
    /// and contributes 0 to the sums, so MAX is the measured interval and is 0 only when EVERY row was
    /// unknowable), <c>NULLIF(…, 0)</c> so the restart collection is UNRATED, and the LAG only for a
    /// pre-v61 collection (NULL) that never recorded one, so history renders exactly as it did.
    /// <c>COALESCE(NULLIF(sample_interval_seconds, 0), LAG)</c> would be the wrong spelling — it falls back
    /// to a fabricated interval on precisely the restart row. Darling's twin is the per-collection CTE
    /// <c>DurationTrendRouting.BuildBucketedRawTrendSql</c> builds.</para>
    /// <para><b>An unrated collection is a point with no rate, not a missing point (#3541 A12, #3540 A8).</b>
    /// The first collection of a pre-v61 stretch has a NULL LAG, a restart collection a NULL interval; either
    /// way the <c>CASE ... ELSE 0 END</c> this replaced published that unknowable as a measured 0.0, and every
    /// trend chart and MCP duration series began with a fabricated quiet instant. Contract rule 5 — zero is a
    /// measurement — so the CASE has no ELSE and the rate columns are NULL for that row (and for the
    /// two-collections-in-one-second case, whose denominator is 0 and whose rate is equally undefined). The
    /// row is KEPT rather than filtered: the collection happened, the MCP payload's <c>effective_start</c> is
    /// truthfully its instant, and a window holding exactly one collection is "one collection, no rate yet"
    /// rather than an empty series. <see cref="QueryTrendPoint"/> carries the nulls; the MCP tool publishes
    /// them with the reason and the charts skip them (a chart has nowhere to draw "unknown"). The three
    /// sibling trends in this file and <c>GetQueryStoreDurationTrendAsync</c> apply the same rule; Darling's
    /// <c>DarlingTrendReader</c> raw reads and its Query Store rollup builder are the twins.</para>
    /// <para>#4234: the Performance Trends chart is the only product caller, and it used to get one point per
    /// collection — a 7-day chart on a 1-minute cadence was thousands of rows. Now gathered into buckets sized
    /// by <see cref="TrendBuckets.AutoMinutes"/> against <see cref="TrendBudget.Chart"/>, the same shape
    /// <c>ReadBucketedDurationTrendAsync</c> (<c>LocalDataService.TrendBuckets.cs</c>) already reads for the MCP
    /// tools, through the shared <see cref="ReadDurationTrendChartAsync"/>. A bucket's rate is its RATED
    /// collections' summed work over their summed seconds, never the mean of the per-collection rates, and a
    /// bucket with no rated collection still gets a row with a NULL rate (no <c>HAVING</c>) — the same #3541
    /// A12 contract above, now applied per bucket instead of per collection. Every point is stamped at its
    /// bucket's start UNLESS every bucket the call returned held exactly one physical collection, in which case
    /// each is stamped at that collection's own time — so a window narrow enough to need no merging renders
    /// exactly as the unbucketed read did.</para>
    /// </summary>
    public Task<List<QueryTrendPoint>> GetQueryDurationTrendAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null) =>
        ReadDurationTrendChartAsync("v_query_stats", serverId, hoursBack, fromDate, toDate, databaseNames, asOfUtc);

    /// <summary>
    /// The shared body of the two bucketed duration-trend chart reads (#4234): <see cref="GetQueryDurationTrendAsync"/>
    /// and <see cref="GetProcedureDurationTrendAsync"/> differ only in which view they read, via
    /// <paramref name="view"/> — one of the two constants those callers pass, never caller text — so the SQL
    /// text (<see cref="DurationTrendChartSql"/>) and the row-buffering/stamping below are written once.
    /// </summary>
    private async Task<List<QueryTrendPoint>> ReadDurationTrendChartAsync(
        string view, int serverId, int hoursBack, DateTime? fromDate, DateTime? toDate, IReadOnlyList<string>? databaseNames, DateTime? asOfUtc)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc);

        /* #7256: a table whose archive holds nothing at or after the start of what the statement reads is read as the hot table alone. The procedure grain
           also reads the collection log its axis comes from. The statement is built with the view's name, because the procedure form is chosen by it,
           and each view is swapped for its hot table afterwards. */
        var tables = view == "v_procedure_stats" ? new[] { "procedure_stats", "collection_log" } : new[] { "query_stats" };
        return await ReadWindowSkippingEmptyArchivesAsync(tables, "collection_time", startTime.AddSeconds(-CollectorDeltaCalculator.DefaultMaxGapSeconds), ReadAsync, CancellationToken.None);

        async Task<List<QueryTrendPoint>> ReadAsync(Func<string, string> relationFor)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        var widthParamIndex = 4 + dbValues.Count;
        var bucketMinutes = AutoChartBucketMinutes(startTime, endTime);

        command.CommandText = SwapViews(DurationTrendChartSql(view, dbClause, widthParamIndex), tables, relationFor);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });

        var rows = new List<(DateTime BucketStart, double? ElapsedMsPerSecond, double? ExecutionsPerSecond, DateTime FirstCollectionTime, long CollectionCount, long? ExecutionCount)>();
        var everyBucketSingleton = true;

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var collectionCount = ToInt64(reader.GetValue(4));
            if (collectionCount != 1)
                everyBucketSingleton = false;

            /* NULL stays NULL (#3541 A12, at the bucket level): a bucket whose every collection was unrated
               (a restart, or the window's first pre-v61 collection with no LAG) is kept rather than dropped,
               its count null with its rates (#8073: the executions summed are the rated collections'). */
            rows.Add((
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? null : ToDouble(reader.GetValue(1)),
                reader.IsDBNull(2) ? null : ToDouble(reader.GetValue(2)),
                reader.GetDateTime(3),
                collectionCount,
                reader.IsDBNull(5) ? null : ToInt64(reader.GetValue(5))));
        }

        var items = new List<QueryTrendPoint>(rows.Count);
        foreach (var row in rows)
        {
            items.Add(new QueryTrendPoint
            {
                CollectionTime = everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                Value = row.ElapsedMsPerSecond,
                ExecutionCount = row.ExecutionCount,
                ExecutionsPerSecond = row.ExecutionsPerSecond
            });
        }

        return items;
    }
        }

    /// <summary>
    /// The narrowest ladder width (#4234) that keeps a single-series chart near <see cref="TrendBudget.Chart"/>'s
    /// point budget over <paramref name="startTime"/>..<paramref name="endTime"/> — the desktop's own window, so
    /// <c>seriesCount</c> is always 1, unlike an MCP call that may draw more than one line.
    /// </summary>
    private static int AutoChartBucketMinutes(DateTime startTime, DateTime endTime) =>
        TrendBuckets.AutoMinutes(Math.Max(1, (int)Math.Ceiling((endTime - startTime).TotalMinutes)), 1, TrendBudget.Chart.AutoPoints);

    /// <summary>
    /// The SQL shared by the two bucketed duration-trend chart reads (#4234), Darling viewer's
    /// <c>ViewerDataService.QueryTrends.ReadBucketedDurationTrendAsync</c> in DuckDB's dialect: the per-collection
    /// <c>raw</c> CTE unchanged since v61 (#3653 A11's three-state stored interval), a <c>rated</c> CTE zeroing out
    /// an unrated collection's work/executions/seconds rather than its rate directly (so the bucket sums work and
    /// seconds separately and divides once — summed rates, never averaged ones), then one row per bucket.
    /// <c>bucket_start</c> is clamped to the window start (<c>GREATEST</c>) so an unaligned window's first,
    /// partial bucket does not render before it. No <c>HAVING</c> on the rate: a bucket with no rated collection still gets a
    /// row, its rate NULL — the per-collection contract above, applied per bucket. With a database filter the filter sits
    /// INSIDE the aggregates (#5414 M1: a collection the chosen databases had no rows in still counts its seconds) and
    /// whether the chosen databases had any row at all is one window-level <c>WHERE EXISTS</c> (the empty chart), never a per-bucket test, so a bucket they were quiet in reads 0 and is not missing (#5414 round 2). <paramref name="dbClause"/> is
    /// <see cref="LocalDataService.BuildDbInClause"/>'s own <c>$4..</c> numbering, unchanged by bucketing; the
    /// width is appended as its OWN trailing parameter at <paramref name="widthParamIndex"/> so that numbering
    /// never shifts, mirroring the wait/perfmon trend reads' own width parameter.
    /// </summary>
    internal static string DurationTrendChartSql(string relation, string dbClause, int widthParamIndex) => $@"
WITH {(relation == "v_procedure_stats" ? ProcedureCollectionsSql(dbClause) : QueryCollectionsSql(relation, dbClause, includeElapsed: true))}
rated AS
(
    SELECT
        collection_time,
        CASE WHEN interval_seconds > 0 THEN total_elapsed_ms END AS rated_elapsed_ms,
        CASE WHEN interval_seconds > 0 THEN total_executions END AS rated_executions,
        CASE WHEN interval_seconds > 0 THEN interval_seconds END AS rated_seconds{(dbClause.Length == 0 ? "" : ",\n        matched_rows")}
    FROM raw
)
SELECT
    GREATEST(time_bucket(to_minutes(CAST(${widthParamIndex} AS INTEGER)), collection_time, {TrendBuckets.OriginSql}), $2) AS bucket_start,
    /* No ELSE, no HAVING: a bucket whose every collection is unrated sums to NULL over NULL and keeps its row
       — never a fabricated 0 (#3541 A12 at the bucket level). */
    SUM(rated_elapsed_ms) / SUM(rated_seconds) AS elapsed_ms_per_second,
    CAST(SUM(rated_executions) AS DOUBLE PRECISION) / SUM(rated_seconds) AS executions_per_second,
    MIN(collection_time) AS first_collection_time,
    COUNT(*) AS collection_count,
    SUM(rated_executions) AS execution_count
FROM rated{(dbClause.Length == 0 ? "" : "\nWHERE EXISTS (SELECT 1 FROM rated WHERE matched_rows > 0)")}
GROUP BY 1
ORDER BY 1";

    /// <summary>
    /// #7161: the collections of the query grain, as the leading <c>raw</c> CTE of the bucketed duration-trend and execution-count
    /// reads (<c>total_elapsed_ms</c> only when <paramref name="includeElapsed"/>, <c>total_executions</c>, <c>interval_seconds</c>,
    /// and <c>matched_rows</c> under a database filter). A collection's seconds are its gap to the previous collection, never the
    /// longest <c>sample_interval_seconds</c> of any one query in it: the collector keeps only queries that ran in the last ten
    /// minutes, so a query that runs every 15 or 30 minutes returns with its own long interval beside siblings at 60 s, and
    /// <c>MAX</c> over the collection stretched the whole minute to that length and cut the rate about 15-fold. The gap is NULL
    /// (unrated) past <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/>, the collector's own limit. The three states
    /// stay distinct: every row stored 0 (a restart) is unrated whatever the gap, and the first collection of the store, which
    /// has no previous one, keeps its stored interval. The table is read from an hour before <c>$2</c> so the first in-window
    /// collection has its previous one, and the collections before <c>$2</c> are dropped after the LAG.
    /// Darling's twin is <c>DurationTrendRouting.RawCollectionsCte</c>.
    /// </summary>
    internal static string QueryCollectionsSql(string relation, string dbClause, bool includeElapsed)
    {
        const int gap = CollectorDeltaCalculator.DefaultMaxGapSeconds;
        var elapsed = includeElapsed ? $"\n            {FilteredSum("delta_elapsed_time", dbClause)} / 1000.0 AS total_elapsed_ms," : "";
        var elapsedOut = includeElapsed ? "\n        total_elapsed_ms," : "";
        var matched = dbClause.Length == 0 ? "" : $",\n            COUNT(*) FILTER (WHERE {DbInPredicate(dbClause)}) AS matched_rows";
        var matchedOut = dbClause.Length == 0 ? "" : ",\n        matched_rows";
        return $@"raw AS
(
    SELECT
        collection_time,{elapsedOut}
        total_executions,
        CASE
            WHEN stored_interval = 0 THEN NULL
            WHEN gap_seconds IS NOT NULL THEN CASE WHEN gap_seconds <= {gap} THEN gap_seconds END
            ELSE NULLIF(stored_interval, 0)
        END AS interval_seconds{matchedOut}
    FROM
    (
        SELECT
            collection_time,{elapsed}
            {FilteredSum("delta_execution_count", dbClause)} AS total_executions,
            MAX(sample_interval_seconds) AS stored_interval,
            extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time)))) AS gap_seconds{matched}
        FROM {relation}
        WHERE server_id = $1
        AND   collection_time >= $2 - to_seconds({gap})
        AND   collection_time <= $3
        GROUP BY collection_time
    ) AS g
    WHERE collection_time > $2
),";
    }

    /// <summary>
    /// #5449: the collections of the procedure grain, as the leading CTEs of both bucketed duration-trend reads, ending in
    /// <c>raw</c> with the query grain's columns (<c>collection_time</c>, <c>total_elapsed_ms</c>, <c>total_executions</c>,
    /// <c>interval_seconds</c>, and <c>matched_rows</c> under a database filter). The collector stores no row for a procedure
    /// that did no work in a cycle, so the grain's time axis is the collector's SUCCESS runs: a run that stored rows is a point
    /// at its stored collection_time, a run that stored none is an idle point (work 0) at its log time. The log stamps a run's
    /// start and the rows follow it, so run k owns [t_k, t_k+1): it is idle when no stored collection falls there, and a slip
    /// adds or drops a 0, never double-counts seconds. A point's seconds are its gap to the previous point, NULL (unrated) past
    /// <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/> (the collector's own limit, so a point it measured is rated).
    /// A restart collection (every stored interval 0) stays unrated whatever the gap (#3540), the store's first point keeps its
    /// stored interval, and an idle point with no previous point is unrated. A collection that returns after a quiet stretch
    /// carries its whole delta in the run that stored it, over that run's gap, never its own long interval: bucket totals are
    /// exact. Both tables are read from an hour before <c>$2</c> so the first in-window point has its previous point, and the
    /// points before <c>$2</c> are dropped after the LAG. With no log (an imported or old store) the axis is the stored
    /// collections alone. The database filter stays inside the sums; an idle point has 0 matched rows.
    ///
    /// <para>Rows and runs are read to <c>$3</c> plus the gap policy and the points are cut at <c>$3</c> last: a window can end between
    /// a run's log time and its rows (a few hundred ms later), and a run whose rows sit past <c>$3</c> would otherwise read as idle
    /// and plot a false 0 at its log time. The next run's time (the LEAD) is read past <c>$3</c> for the same reason (#5449).</para>
    /// </summary>
    internal static string ProcedureCollectionsSql(string dbClause)
    {
        var withFilter = dbClause.Length != 0;
        var storedMatched = withFilter ? $",\n        COUNT(*) FILTER (WHERE {DbInPredicate(dbClause)}) AS matched_rows" : "";
        var axisMatched = withFilter ? ",\n        matched_rows" : "";
        var idleMatched = withFilter ? ",\n        CAST(0 AS BIGINT) AS matched_rows" : "";
        const int gap = CollectorDeltaCalculator.DefaultMaxGapSeconds;
        return $@"stored AS
(
    SELECT
        collection_time,
        {FilteredSum("delta_elapsed_time", dbClause)} / 1000.0 AS total_elapsed_ms,
        {FilteredSum("delta_execution_count", dbClause)} AS total_executions,
        MAX(sample_interval_seconds) AS stored_interval,
        TRUE AS is_stored{storedMatched}
    FROM v_procedure_stats
    WHERE server_id = $1
    AND   collection_time >= $2 - to_seconds({gap})
    AND   collection_time <= $3 + to_seconds({gap})
    GROUP BY collection_time
),
axis AS
(
    SELECT
        collection_time,
        total_elapsed_ms,
        total_executions,
        stored_interval,
        is_stored{axisMatched}
    FROM stored
    UNION ALL
    SELECT
        r.t AS collection_time,
        CAST(0 AS DOUBLE PRECISION) AS total_elapsed_ms,
        CAST(0 AS BIGINT) AS total_executions,
        CAST(NULL AS BIGINT) AS stored_interval,
        FALSE AS is_stored{idleMatched}
    FROM
    (
        SELECT
            collection_time AS t,
            LEAD(collection_time) OVER (ORDER BY collection_time) AS next_t
        FROM v_collection_log
        WHERE server_id = $1
        AND   collector_name = 'procedure_stats'
        AND   status = 'SUCCESS'
        AND   collection_time >= $2 - to_seconds({gap})
        AND   collection_time <= $3 + to_seconds({gap})
    ) AS r
    WHERE NOT EXISTS
    (
        SELECT 1
        FROM stored AS s
        WHERE s.collection_time >= r.t
        AND   (r.next_t IS NULL OR s.collection_time < r.next_t)
    )
),
raw AS
(
    SELECT
        collection_time,
        total_elapsed_ms,
        total_executions,
        CASE
            -- #5449: a stored collection whose rows ALL carry interval 0 reads as a restart and stays unrated, its seconds out of the
            -- bucket. This is the chosen three-state rule. It also catches a collection of only 0/0 rows (a quiet server whose procedure
            -- returns at or past the 3600 s gap policy): SQL cannot tell that from a collector restart, so the minute is unrated and
            -- counted in unrated_collections rather than rated 0.
            WHEN is_stored AND stored_interval = 0 THEN NULL
            WHEN prev_t IS NOT NULL
            THEN CASE
                     WHEN extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', prev_t))) <= {gap}
                     THEN extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', prev_t)))
                 END
            WHEN is_stored THEN NULLIF(stored_interval, 0)
        END AS interval_seconds{axisMatched}
    FROM
    (
        SELECT
            *,
            LAG(collection_time) OVER (ORDER BY collection_time) AS prev_t
        FROM axis
    ) AS a
    WHERE collection_time > $2
    AND   collection_time <= $3
),";
    }

    /// <summary>
    /// Whether this server has EVER recorded a query-stats sample, ignoring any window.
    /// <para>Lets an empty query-duration trend say WHICH kind of nothing it found — see
    /// <c>LocalDataService.HasAnyMemoryStatAsync</c> for the reasoning. Reads <c>v_query_stats</c>, the
    /// same source <see cref="GetQueryDurationTrendAsync"/> reads here. Darling's twin probes the BASE
    /// <c>query_stats</c> table instead, because ITS duration trend does — on a Darling store
    /// <c>v_query_stats</c> is the payload-resolving view rather than a passthrough. Each probe follows
    /// its own read; the SENTENCES the two SKUs return are identical, which is what the caller sees.</para>
    /// </summary>
    public async Task<bool> HasAnyQueryStatAsync(int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT 1
FROM v_query_stats
WHERE server_id = $1
LIMIT 1";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    /// <summary>
    /// Gets procedure duration trend — elapsed time per second per collection snapshot.
    ///
    /// <para>#3540 (v61): the interval is the collection's STORED one where the rows have it — <c>MAX</c>
    /// over the collection's rows, because a plan first seen in an otherwise steady pass (a TOP (150)
    /// readmission) carries 0 beside its siblings' real interval and contributes 0 to the sums; MAX is 0
    /// only when EVERY row was unknowable (a restart), and that 0 becomes NULL through <c>NULLIF</c> so the
    /// rates are NULL — an UNRATED point, kept rather than rendered as 0.00 ms/sec (#3541 A12: see
    /// <see cref="GetQueryDurationTrendAsync"/> for why the row stays). NULL (a pre-v61 collection that never
    /// recorded one) falls back to the LAG over collection_time this read always used, so history renders
    /// exactly as it did. No <c>ELSE 0</c>: the first row of a pre-v61 series carries NULL rates rather than a
    /// fabricated 0.0.</para>
    /// <para>#4234: bucketed the same way and for the same reason as <see cref="GetQueryDurationTrendAsync"/> —
    /// see that method's own #4234 paragraph for the shape, the summed-rate rule and the singleton-window
    /// stamping. This read supplies <c>v_procedure_stats</c> as <see cref="ReadDurationTrendChartAsync"/>'s
    /// <c>view</c>; everything else is shared.</para>
    /// </summary>
    public Task<List<QueryTrendPoint>> GetProcedureDurationTrendAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null, DateTime? asOfUtc = null) =>
        ReadDurationTrendChartAsync("v_procedure_stats", serverId, hoursBack, fromDate, toDate, databaseNames, asOfUtc);

    /// <summary>
    /// Gets execution count trend — executions per second per collection snapshot from query_stats: the
    /// executions column of <see cref="GetQueryDurationTrendAsync"/> on its own, reading the interval the
    /// same way (#3653 A11 — the stored <c>sample_interval_seconds</c>, 0 → unrated, LAG only for a pre-v61
    /// collection). An unrated collection carries a NULL rate, not 0 — see
    /// <see cref="GetQueryDurationTrendAsync"/> (#3541 A12).
    /// <para>#4234: bucketed the same way and for the same reason as <see cref="GetQueryDurationTrendAsync"/> —
    /// see that method's own #4234 paragraph. This read has no shared builder of its own (it is the only one
    /// of the three that projects a single rate column, executions only), so it buckets in place below rather
    /// than through <see cref="ReadDurationTrendChartAsync"/>.</para>
    /// </summary>
    public async Task<List<QueryTrendPoint>> GetExecutionCountTrendAsync(int serverId, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);

        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_stats", "collection_time", startTime.AddSeconds(-CollectorDeltaCalculator.DefaultMaxGapSeconds), ReadAsync, CancellationToken.None);

        async Task<List<QueryTrendPoint>> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);
        var widthParamIndex = 4 + dbValues.Count;
        var bucketMinutes = AutoChartBucketMinutes(startTime, endTime);

        command.CommandText = ExecutionCountTrendChartSql(dbClause, widthParamIndex);

        command.CommandText = SwapArchiveView(command.CommandText, "query_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });

        var rows = new List<(DateTime BucketStart, double? ExecutionsPerSecond, DateTime FirstCollectionTime, long CollectionCount)>();
        var everyBucketSingleton = true;

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var collectionCount = ToInt64(reader.GetValue(3));
            if (collectionCount != 1)
                everyBucketSingleton = false;

            /* NULL stays NULL (#3541 A12, at the bucket level) — see GetQueryDurationTrendAsync. */
            rows.Add((
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? null : ToDouble(reader.GetValue(1)),
                reader.GetDateTime(2),
                collectionCount));
        }

        var items = new List<QueryTrendPoint>(rows.Count);
        foreach (var row in rows)
        {
            items.Add(new QueryTrendPoint
            {
                CollectionTime = everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                Value = row.ExecutionsPerSecond
            });
        }
        return items;
    }
        }

    /// <summary>
    /// The SQL for the bucketed execution-count trend chart (#4234): the same <c>raw</c>/<c>rated</c>/bucketed
    /// shape as <see cref="DurationTrendChartSql"/>, projecting only <c>executions_per_second</c> — see that
    /// method's doc comment for the rules (no ELSE, no HAVING, GREATEST-clamped bucket start, trailing width
    /// parameter). Reads <c>v_query_stats</c> only; there is no procedure-side execution-count chart.
    /// </summary>
    internal static string ExecutionCountTrendChartSql(string dbClause, int widthParamIndex) => $@"
WITH {QueryCollectionsSql("v_query_stats", dbClause, includeElapsed: false)}
rated AS
(
    SELECT
        collection_time,
        CASE WHEN interval_seconds > 0 THEN total_executions END AS rated_executions,
        CASE WHEN interval_seconds > 0 THEN interval_seconds END AS rated_seconds{(dbClause.Length == 0 ? "" : ",\n        matched_rows")}
    FROM raw
)
SELECT
    GREATEST(time_bucket(to_minutes(CAST(${widthParamIndex} AS INTEGER)), collection_time, {TrendBuckets.OriginSql}), $2) AS bucket_start,
    /* No ELSE, no HAVING: an unrated bucket (every collection a restart, or the window's first pre-v61
       collection) sums to NULL over NULL and keeps its row — never a fabricated 0 (#3541 A12). */
    CAST(SUM(rated_executions) AS DOUBLE PRECISION) / SUM(rated_seconds) AS executions_per_second,
    MIN(collection_time) AS first_collection_time,
    COUNT(*) AS collection_count
FROM rated{(dbClause.Length == 0 ? "" : "\nWHERE EXISTS (SELECT 1 FROM rated WHERE matched_rows > 0)")}
GROUP BY 1
ORDER BY 1";

    /// <summary>The same probe over <c>v_procedure_stats</c>, the source
    /// <see cref="GetProcedureDurationTrendAsync"/> reads. See <see cref="HasAnyQueryStatAsync"/>.</summary>
    public Task<bool> HasAnyProcedureStatAsync(int serverId) => HasAnyRowAsync("v_procedure_stats", serverId);

    /// <summary>
    /// The same probe over <c>v_query_store_stats</c>. See <see cref="HasAnyQueryStatAsync"/>.
    /// <para>Worth the most of the trends' probes: zero rows here has a cause the others do not, which is that
    /// Query Store can be OFF on every database. A server with no Query Store data is not a server with no
    /// slow queries.</para>
    /// </summary>
    public Task<bool> HasAnyQueryStoreStatAsync(int serverId) => HasAnyRowAsync("v_query_store_stats", serverId);

    /*
        The view name is interpolated because DuckDB cannot parameterize a FROM target. Every caller is one
        of the two literals above -- no caller-supplied string reaches this -- and the server id stays a
        bound parameter.
    */
    private async Task<bool> HasAnyRowAsync(string viewName, int serverId)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = $"SELECT 1 FROM {viewName} WHERE server_id = $1 LIMIT 1";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        return await command.ExecuteScalarAsync() is not null and not DBNull;
    }

    private static readonly Dictionary<HeatmapMetric, string[]> BucketLabelsMap = new()
    {
        [HeatmapMetric.Duration] = new[] { "0-1ms", "1-10ms", "10-100ms", "100ms-1s", "1-10s", "10-100s", ">100s" },
        [HeatmapMetric.Cpu] = new[] { "0-1ms", "1-10ms", "10-100ms", "100ms-1s", "1-10s", "10-100s", ">100s" },
        [HeatmapMetric.LogicalReads] = new[] { "0-1", "1-10", "10-100", "100-1K", "1K-10K", "10K-100K", ">100K" },
        [HeatmapMetric.LogicalWrites] = new[] { "0-1", "1-10", "10-100", "100-1K", "1K-10K", "10K-100K", ">100K" },
        [HeatmapMetric.ExecutionCount] = new[] { "0-1", "1-10", "10-100", "100-1K", "1K-10K", "10K-100K", ">100K" }
    };

    private static string GetMetricColumn(HeatmapMetric metric) => metric switch
    {
        HeatmapMetric.Duration => "(delta_elapsed_time / 1000.0) / NULLIF(delta_execution_count, 0)",
        HeatmapMetric.Cpu => "(delta_worker_time / 1000.0) / NULLIF(delta_execution_count, 0)",
        HeatmapMetric.LogicalReads => "CAST(delta_logical_reads AS DOUBLE PRECISION) / NULLIF(delta_execution_count, 0)",
        HeatmapMetric.LogicalWrites => "CAST(delta_logical_writes AS DOUBLE PRECISION) / NULLIF(delta_execution_count, 0)",
        HeatmapMetric.ExecutionCount => "CAST(delta_execution_count AS DOUBLE PRECISION)",
        _ => "(delta_elapsed_time / 1000.0) / NULLIF(delta_execution_count, 0)"
    };

    /// <summary>
    /// The heatmap's column width. Must equal the <c>INTERVAL '5 minutes'</c> the read's <c>time_bucket</c> uses:
    /// <see cref="HeatmapColumns"/> lays the columns out at this width, and a stored row lands in the column whose
    /// start is its own bucket.
    /// </summary>
    internal const int HeatmapBucketMinutes = 5;

    /// <summary>#11264: the characters of a cell's top query text the tab's heatmap read returns, cut once per cell after the group by.</summary>
    internal const int QueryHeatmapPreviewWidth = 120;

    /// <summary>
    /// #4966: one column per <see cref="HeatmapBucketMinutes"/>-minute bucket across the asked range, from the bucket
    /// that holds <paramref name="startUtc"/> (the range's start, or where the data starts when the range starts before
    /// it: <see cref="GetHeatmapColumnsStartAsync"/>) through the one that holds <paramref name="endUtc"/>, empty ones
    /// included, so a gap in the data draws as a gap (the columns used to be only the buckets that hold a row, and
    /// the chart's X axis counts columns: rows at the start and the end of a 7-day range drew two adjacent columns).
    /// Buckets are aligned to the epoch, which is where DuckDB's <c>time_bucket</c> puts a sub-day bucket too (its
    /// origin is a whole number of days from tick 0), so every bucket the read returns has a column.
    /// </summary>
    internal static DateTime[] HeatmapColumns(DateTime startUtc, DateTime endUtc)
    {
        var width = TimeSpan.FromMinutes(HeatmapBucketMinutes).Ticks;
        var first = HeatmapColumnStart(startUtc).Ticks;
        var last = HeatmapColumnStart(endUtc).Ticks;
        if (last < first)
        {
            return Array.Empty<DateTime>();
        }

        var columns = new DateTime[(int)((last - first) / width) + 1];
        for (var i = 0; i < columns.Length; i++)
        {
            columns[i] = new DateTime(first + i * width, DateTimeKind.Unspecified);
        }

        return columns;
    }

    /// <summary>
    /// #4966: the start of the <see cref="HeatmapBucketMinutes"/>-minute column that holds <paramref name="instant"/>:
    /// where <see cref="HeatmapColumns"/> puts the column of a row stored at it, and the time the Query Heatmap's notice
    /// names for a data start inside it (<c>ServerTab.FirstColumnDrawn</c>).
    /// </summary>
    internal static DateTime HeatmapColumnStart(DateTime instant) =>
        new(instant.Ticks - instant.Ticks % TimeSpan.FromMinutes(HeatmapBucketMinutes).Ticks, DateTimeKind.Unspecified);

    /// <summary>
    /// #4991: where the heatmap's columns start: the range's start, or, when the range starts before the data, the data
    /// start, whose column is the first one drawn and the time the Query Heatmap's "Showing since" notice names
    /// (#4966). The notice and these columns are decided the same way, so the
    /// columns move exactly when the notice shows: the notice's own probe (<see cref="GetQueryWindowFloorAsync"/>, the
    /// <see cref="QueryWindowRelation.QueryStats"/> relation, over the same UTC window the read took) and its own
    /// verdict (<see cref="Mcp.McpQueryTools.IsWindowTruncated"/>, which gives a start 90 minutes of slack), judged on
    /// the start of the data start's column (<see cref="HeatmapColumnStart"/>), because that is the time the notice
    /// names: a data start just past the slack whose column starts inside it shows no notice, so it trims no column. The span
    /// before the data is what the notice already explains, and drawing it made a year-wide range over a few days of
    /// data ~105,000 columns, nearly all of them empty. A gap AFTER the data starts is not this: every bucket from
    /// here to the range end still has a column. The heatmap is not a capped read, so the capped grids' floor
    /// (<c>ServerTab.CapAwareWindowFloor</c>, which gets no slack) does not apply. A range no longer than the slack
    /// (<see cref="Mcp.McpQueryTools.CanWindowBeTruncated"/>) can never get the notice, so it skips the probe and starts
    /// at the range start. A probe that throws costs only the trim: the columns span
    /// the range, as they did before, and the chart is still drawn (the notice step's own rule for the same probe).
    /// </summary>
    private Task<DateTime> GetHeatmapColumnsStartAsync(int serverId, DateTime startUtc, DateTime endUtc) =>
        HeatmapColumnsStartAsync(() => GetQueryWindowFloorAsync(QueryWindowRelation.QueryStats, serverId, startUtc, endUtc), startUtc, endUtc);

    /// <summary>
    /// #4966: the body of <see cref="GetHeatmapColumnsStartAsync"/> with the probe passed in, so the tests count the
    /// probe's calls (none for a range no longer than the slack) and drive a throwing probe without a store.
    /// </summary>
    internal static async Task<DateTime> HeatmapColumnsStartAsync(Func<Task<DateTime?>> probe, DateTime startUtc, DateTime endUtc)
    {
        if (!Mcp.McpQueryTools.CanWindowBeTruncated(startUtc, endUtc))
        {
            return startUtc;
        }

        try
        {
            var floor = await probe();
            return floor is DateTime dataStart && Mcp.McpQueryTools.IsWindowTruncated(HeatmapColumnStart(dataStart), startUtc) ? dataStart : startUtc;
        }
        catch (Exception ex)
        {
            AppLogger.Warn("Heatmap", $"data-start probe failed, so the columns span the whole range: {ex.Message}");
            return startUtc;
        }
    }

    public async Task<HeatmapResult> GetQueryHeatmapAsync(int serverId, HeatmapMetric metric, int hoursBack = 24, DateTime? fromDate = null, DateTime? toDate = null, IReadOnlyList<string>? databaseNames = null)
    {
        var (startTime, endTime) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);

        /* #4991: where the columns start, probed BEFORE this read opens its connection rather than under it: the probe
           takes its own read lock, and a read lock taken under one this thread already holds only works through
           AcquireReadLock's recursion escape. A range with no row at all still answers the empty result below. */
        var columnsStart = await GetHeatmapColumnsStartAsync(serverId, startTime, endTime);

        /* #7256: a window that starts after the newest archived row reads the hot table alone. */
        return await ReadWindowSkippingEmptyArchiveAsync("query_stats", "collection_time", startTime, ReadAsync, CancellationToken.None);

        async Task<HeatmapResult> ReadAsync(string relation)
        {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        var metricExpr = GetMetricColumn(metric);
        var dbClause = BuildDbInClause(databaseNames, "database_name", 4, out var dbValues);

        AppLogger.Info("Heatmap", $"GetQueryHeatmapAsync: serverId={serverId}, metric={metric}, hoursBack={hoursBack}, start={startTime:O}, end={endTime:O}");

        command.CommandText = $@"
WITH per_query AS (
    SELECT
        time_bucket(INTERVAL '5 minutes', collection_time) AS time_bin,
        {metricExpr} AS metric_value,
        query_hash,
        query_text,
        delta_execution_count
    FROM v_query_stats
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   delta_execution_count > 0
    AND   {metricExpr} IS NOT NULL{dbClause}
)
/* #11264: the cell's top query is picked ONCE, as one row, so its hash and its text belong together, and the pick breaks a tie of the
   execution count the same way every read: the greater hash wins (a NULL hash is the greatest, so it wins a tie as the Viewer's does). The
   key holds no text: the text in the key made the read about twice as slow. The text is cut to the preview width after the group by, once per cell, not per row of the window. */
SELECT
    time_bin,
    bucket_index,
    query_count,
    pick.h AS top_query_hash,
    LEFT(pick.t, {QueryHeatmapPreviewWidth}) AS top_query_text
FROM (
    SELECT
        time_bin,
        CASE
            WHEN metric_value < 1 THEN 0
            WHEN metric_value < 10 THEN 1
            WHEN metric_value < 100 THEN 2
            WHEN metric_value < 1000 THEN 3
            WHEN metric_value < 10000 THEN 4
            WHEN metric_value < 100000 THEN 5
            ELSE 6
        END AS bucket_index,
        COUNT(DISTINCT COALESCE(query_hash, '')) AS query_count, /* #7881: distinct queries, not sample rows; a NULL hash is one group */
        ARG_MAX(
            {{'h': query_hash, 't': query_text}},
            {{'c': delta_execution_count, 'n': query_hash IS NULL, 'h': query_hash}}) AS pick
    FROM per_query
    GROUP BY time_bin, bucket_index
) AS cells
ORDER BY time_bin, bucket_index";

        command.CommandText = SwapArchiveView(command.CommandText, "query_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        foreach (var db in dbValues)
            command.Parameters.Add(new DuckDBParameter { Value = db });

        var rawCells = new List<HeatmapCell>();
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            rawCells.Add(new HeatmapCell
            {
                TimeBucket = reader.GetDateTime(0),
                BucketIndex = (int)ToDouble(reader.GetValue(1)),
                Count = (long)ToDouble(reader.GetValue(2)),
                TopQueryHash = reader.IsDBNull(3) ? "" : reader.GetString(3),
                TopQueryText = reader.IsDBNull(4) ? "" : reader.GetString(4)
            });
        }

        if (rawCells.Count == 0)
            return new HeatmapResult();

        /* #4966: a column for every bucket from the first column to the range end, not just the buckets that hold a row. A
           range that holds no row at all still answers the empty result above, so the chart says it has no data.
           #4991: the first column is the range start, or the notice's time when the range starts before the data. */
        var times = HeatmapColumns(columnsStart, endTime);
        var timeIndex = new Dictionary<DateTime, int>();
        for (int i = 0; i < times.Length; i++) timeIndex[times[i]] = i;

        int numBuckets = 7;
        var intensities = new double[numBuckets, times.Length];
        var cellDetails = new HeatmapCell[numBuckets, times.Length];

        foreach (var cell in rawCells)
        {
            if (!timeIndex.TryGetValue(cell.TimeBucket, out int col)) continue;
            int row = Math.Clamp(cell.BucketIndex, 0, numBuckets - 1);
            intensities[row, col] = cell.Count;
            cellDetails[row, col] = cell;
        }

        return new HeatmapResult
        {
            Intensities = intensities,
            TimeBuckets = times,
            BucketLabels = BucketLabelsMap[metric],
            CellDetails = cellDetails
        };
        }
    }
}

public enum HeatmapMetric
{
    Duration,
    Cpu,
    LogicalReads,
    LogicalWrites,
    ExecutionCount
}

public class HeatmapCell
{
    public DateTime TimeBucket { get; set; }
    public int BucketIndex { get; set; }
    public long Count { get; set; }
    public string TopQueryHash { get; set; } = "";
    public string TopQueryText { get; set; } = "";
}

public class HeatmapResult
{
    public double[,] Intensities { get; set; } = new double[0, 0];
    public DateTime[] TimeBuckets { get; set; } = Array.Empty<DateTime>();
    public string[] BucketLabels { get; set; } = Array.Empty<string>();
    public HeatmapCell[,] CellDetails { get; set; } = new HeatmapCell[0, 0];
}

/// <summary>
/// One point of a per-collection rate series. The rates are NULLABLE (#3541 A12): the window's first
/// collection has no previous one to difference against, so it has no rate — <see cref="HasRate"/> is false
/// and the three rate members are null, never 0 (a Query Store point that stored its end is rated over its
/// own length instead, #4765, so only one that stored no end is left unrated this way). The MCP tool publishes
/// such a point with the reason; the charts skip it. Darling's twin is <c>DarlingTrendReader.QueryDurationTrendPoint</c>.
/// </summary>
public class QueryTrendPoint
{
    public DateTime CollectionTime { get; set; }
    public double? Value { get; set; }
    /// <summary>
    /// The executions summed over the point (#8073): the numerator <see cref="ExecutionsPerSecond"/> was built
    /// from, so a caller summing it over a window gets the executions that ran. On the plan-cache trends it sums
    /// the point's rated collections only (an unrated collection's deltas were never measured, so a point with no
    /// rated collection carries null); a Query Store interval always stores its count, so that trend carries it
    /// even on an unrated point. Darling's twin is <c>QueryDurationTrendPoint.ExecutionCount</c>.
    /// </summary>
    public long? ExecutionCount { get; set; }

    /// <summary>
    /// Executions per second, the rate the charts plot: a double, because a server doing 0.4 executions a second
    /// is quiet rather than idle and only a double can say so. Darling's twin is
    /// <c>QueryDurationTrendPoint.ExecutionsPerSecond</c>.
    /// </summary>
    public double? ExecutionsPerSecond { get; set; }

    /// <summary>Whether this point carries a rate at all — false for the window's first differenced
    /// collection and for one landing in the same second as its predecessor (no denominator). On a bucketed
    /// point (#3897), false only when every collection in the bucket was one of those.</summary>
    public bool HasRate => Value.HasValue;

    /// <summary>The bucket's worst single collection's elapsed ms per second (#3897). Null on a point that is not a
    /// bucket of collections (the desktop reads, the Query Store trend).</summary>
    public double? PeakElapsedMsPerSecond { get; set; }

    /// <summary>The first collection inside a bucketed point (#3897) — what <c>effective_start</c> reports, since
    /// the point is stamped at its bucket's start. Null on an unbucketed point, whose own time is its collection.</summary>
    public DateTime? FirstCollectionTime { get; set; }

    /// <summary>How many of a bucketed point's collections had no knowable rate and were left out of it (#3897).
    /// Null on an unbucketed point, which is its own single collection — unrated or not, per <see cref="HasRate"/>.</summary>
    public long? UnratedInBucket { get; set; }

    /// <summary>#8575: set only on a Query Store point whose interval was still OPEN when it was last captured: the seconds its
    /// totals cover (the newest snapshot that stored one of its rows, less the interval's start), shorter than the interval's length.
    /// The rates are over this, not over the whole interval, and are null when it is under 60 seconds. Null on a closed interval and
    /// on every other trend. Darling's twin is <c>QueryDurationTrendPoint.PartialCoveredSeconds</c>.</summary>
    public double? PartialCoveredSeconds { get; set; }

    /// <summary>#11187: set only on a Query Store point: the stored end of its interval (naive UTC, as <see cref="CollectionTime"/> is the
    /// start), so the span is read, not guessed from the gap to the next point. Null where the point stored no end, and on every
    /// other trend. Darling's twin is <c>QueryDurationTrendPoint.IntervalEnd</c>.</summary>
    public DateTime? IntervalEnd { get; set; }
}

public class QueryStatsRow
{
    /// <summary>#5993: the row's query tag as a path ("Parent / Child"), or null. Set from the map after the read; the grid shows it.</summary>
    public string? QueryTag { get; set; }

    /// <summary>#5993: the row carries a key the "Assign query tag..." menu item can bind.</summary>
    public bool CanAssignQueryTag => Helpers.QueryTagGrid.TargetOf(this) != null;

    /// <summary>Gates "Get Actual Plan (re-run)" — see <see cref="QuerySnapshotRow.CanGetActualPlan"/>.</summary>
    public bool CanGetActualPlan => !string.IsNullOrEmpty(QueryText);

    public string DatabaseName { get; set; } = "";
    /// <summary>#7725: true for a row from a database the server no longer lists (the ranking puts the listed databases first and fills what the limit leaves from the dropped ones).</summary>
    public bool IsDropped { get; set; }
    /// <summary>#7725: what the grid's database cell shows: the name, with " (dropped)" after a database the server no longer lists.</summary>
    public string DatabaseDisplay => PerformanceMonitor.Common.DroppedDatabaseMark.Display(DatabaseName, IsDropped);
    public string QueryHash { get; set; } = "";
    public DateTime? LastExecutionTime { get; set; }
    public DateTime? CreationTime { get; set; }
    public string LastExecutionTimeLocal => Services.ServerTimeHelper.FormatServerClock(LastExecutionTime);
    public string CreationTimeLocal => Services.ServerTimeHelper.FormatServerClock(CreationTime);
    public long TotalExecutions { get; set; }
    public long TotalCpuUs { get; set; }
    public long TotalElapsedUs { get; set; }
    public long TotalLogicalReads { get; set; }
    public long TotalRows { get; set; }
    public long TotalLogicalWrites { get; set; }
    public long TotalPhysicalReads { get; set; }
    public long TotalSpills { get; set; }
    public int MinDop { get; set; }
    public int MaxDop { get; set; }
    public long MinCpuUs { get; set; }
    public long MaxCpuUs { get; set; }
    public long MinElapsedUs { get; set; }
    public long MaxElapsedUs { get; set; }
    public long MinPhysicalReads { get; set; }
    public long MaxPhysicalReads { get; set; }
    public long MinRows { get; set; }
    public long MaxRows { get; set; }
    public long MinGrantKb { get; set; }
    public long MaxGrantKb { get; set; }
    public long MinUsedGrantKb { get; set; }
    public long MaxUsedGrantKb { get; set; }
    public long MinIdealGrantKb { get; set; }
    public long MaxIdealGrantKb { get; set; }
    public long MinReservedThreads { get; set; }
    public long MaxReservedThreads { get; set; }
    public long MinUsedThreads { get; set; }
    public long MaxUsedThreads { get; set; }
    public long TotalClrUs { get; set; }
    public long MinSpills { get; set; }
    public long MaxSpills { get; set; }
    public long PlanGenerationNum { get; set; }
    public double WorkerTimePerSecond { get; set; }
    public string QueryPlanHash { get; set; } = "";
    public string SqlHandle { get; set; } = "";
    public string PlanHandle { get; set; } = "";
    public string QueryText { get; set; } = "";

    /// <summary>#2012: distinct statement texts merged into this group; > 1 means
    /// <see cref="QueryText"/> is one representative of a blend (ad-hoc literal variants, or
    /// pre-stage-2 history where <see cref="HostObjectName"/> hadn't split INSERT...EXEC
    /// callers yet).</summary>
    public long DistinctTexts { get; set; }

    /// <summary>#2012 stage 2: the statement's hosting module (<c>schema.object</c>) captured at
    /// collection from dm_exec_sql_text.objectid; null for ad-hoc/prepared text and for rows
    /// collected before the column existed. Part of the group key, so same-hash statements hosted
    /// by different procs (INSERT...EXEC) land in separate rows.</summary>
    public string? HostObjectName { get; set; }
    public string? QueryPlan { get; set; }
    public bool HasQueryPlan => !string.IsNullOrEmpty(QueryPlan);

    /* #1568 module attribution (read-time stitch of query_stats.sql_handle -> procedure_stats): the
       matched procedure/function/trigger's identity, or empty when this statement is ad hoc. */
    public string ModuleObjectName { get; set; } = "";
    public string ModuleSchemaName { get; set; } = "";
    public string ModuleDatabaseName { get; set; } = "";

    /// <summary>Grid "Module" column: the collection-time <see cref="HostObjectName"/> when present
    /// (#2012 stage 2 — authoritative, resolved on the monitored server), else the #1568 sql_handle
    /// stitch's <c>database.schema.object</c> for older rows, else the literal <c>ad hoc</c>.</summary>
    public string ModuleName =>
        !string.IsNullOrEmpty(HostObjectName)
            ? $"{DatabaseName}.{HostObjectName}"
            : string.IsNullOrEmpty(ModuleObjectName)
                ? "ad hoc"
                : $"{ModuleDatabaseName}.{ModuleSchemaName}.{ModuleObjectName}";

    public double TotalCpuMs => TotalCpuUs / 1000.0;
    public double TotalElapsedMs => TotalElapsedUs / 1000.0;
    public double AvgCpuMs => TotalExecutions > 0 ? TotalCpuMs / TotalExecutions : 0;
    public double AvgElapsedMs => TotalExecutions > 0 ? TotalElapsedMs / TotalExecutions : 0;
    public double AvgReads => TotalExecutions > 0 ? (double)TotalLogicalReads / TotalExecutions : 0;
    public double MinCpuMs => MinCpuUs / 1000.0;
    public double MaxCpuMs => MaxCpuUs / 1000.0;
    public double MinElapsedMs => MinElapsedUs / 1000.0;
    public double MaxElapsedMs => MaxElapsedUs / 1000.0;
    // total_clr_time is stored in microseconds (like worker/elapsed time)
    public double TotalClrMs => TotalClrUs / 1000.0;
}

public class ProcedureStatsRow
{
    /// <summary>#5993: the row's query tag as a path ("Parent / Child"), or null. Set from the map after the read; the grid shows it.</summary>
    public string? QueryTag { get; set; }

    /// <summary>#5993: the row carries a key the "Assign query tag..." menu item can bind.</summary>
    public bool CanAssignQueryTag => Helpers.QueryTagGrid.TargetOf(this) != null;

    public string DatabaseName { get; set; } = "";
    /// <summary>#7725: true for a row from a database the server no longer lists (the ranking puts the listed databases first and fills what the limit leaves from the dropped ones).</summary>
    public bool IsDropped { get; set; }
    /// <summary>#7725: what the grid's database cell shows: the name, with " (dropped)" after a database the server no longer lists.</summary>
    public string DatabaseDisplay => PerformanceMonitor.Common.DroppedDatabaseMark.Display(DatabaseName, IsDropped);
    public string SchemaName { get; set; } = "";
    public string ObjectName { get; set; } = "";
    public string ObjectType { get; set; } = "";
    public long TotalExecutions { get; set; }
    public long TotalCpuUs { get; set; }
    public long TotalElapsedUs { get; set; }
    public long TotalLogicalReads { get; set; }
    public long TotalLogicalWrites { get; set; }
    public long TotalPhysicalReads { get; set; }
    public long MinWorkerTimeUs { get; set; }
    public long MaxWorkerTimeUs { get; set; }
    public long MinElapsedTimeUs { get; set; }
    public long MaxElapsedTimeUs { get; set; }
    public long MinLogicalReads { get; set; }
    public long MaxLogicalReads { get; set; }
    public long MinPhysicalReads { get; set; }
    public long MaxPhysicalReads { get; set; }
    public long MinLogicalWrites { get; set; }
    public long MaxLogicalWrites { get; set; }
    public long TotalSpills { get; set; }
    public double AvgSpills { get; set; }
    public long MinSpills { get; set; }
    public long MaxSpills { get; set; }
    public DateTime? CachedTime { get; set; }
    public DateTime? LastExecutionTime { get; set; }
    public string SqlHandle { get; set; } = "";
    public string PlanHandle { get; set; } = "";
    public string FullName => string.IsNullOrEmpty(SchemaName) ? ObjectName : $"{SchemaName}.{ObjectName}";
    public double TotalCpuMs => TotalCpuUs / 1000.0;
    public double TotalElapsedMs => TotalElapsedUs / 1000.0;
    public double AvgCpuMs => TotalExecutions > 0 ? TotalCpuMs / TotalExecutions : 0;
    public double AvgElapsedMs => TotalExecutions > 0 ? TotalElapsedMs / TotalExecutions : 0;
    public double AvgReads => TotalExecutions > 0 ? (double)TotalLogicalReads / TotalExecutions : 0;
    public double MinCpuMs => MinWorkerTimeUs / 1000.0;
    public double MaxCpuMs => MaxWorkerTimeUs / 1000.0;
    public double MinElapsedMs => MinElapsedTimeUs / 1000.0;
    public double MaxElapsedMs => MaxElapsedTimeUs / 1000.0;
    public string CachedTimeFormatted => Services.ServerTimeHelper.FormatServerClock(CachedTime);
    public string LastExecutionTimeLocal => Services.ServerTimeHelper.FormatServerClock(LastExecutionTime);
}

public class QueryStatsHistoryRow
{
    public DateTime CollectionTime { get; set; }
    public long DeltaExecutions { get; set; }
    public long DeltaCpuUs { get; set; }
    public long DeltaElapsedUs { get; set; }
    public long DeltaLogicalReads { get; set; }
    public long DeltaLogicalWrites { get; set; }
    public long DeltaPhysicalReads { get; set; }
    public long DeltaRows { get; set; }
    public long DeltaSpills { get; set; }
    public int? MinDop { get; set; }
    public int? MaxDop { get; set; }
    /// <summary>How many distinct plan hashes the point's rows carry (#7608). Set by get_query_trend's fold.</summary>
    public int PlanCount { get; set; }
    public long MinCpuUs { get; set; }
    public long MaxCpuUs { get; set; }
    public long MinElapsedUs { get; set; }
    public long MaxElapsedUs { get; set; }
    public long MinGrantKb { get; set; }
    public long MaxGrantKb { get; set; }
    public long MinUsedGrantKb { get; set; }
    public long MaxUsedGrantKb { get; set; }
    public long MinIdealGrantKb { get; set; }
    public long MaxIdealGrantKb { get; set; }
    public long MinReservedThreads { get; set; }
    public long MaxReservedThreads { get; set; }
    public long MinUsedThreads { get; set; }
    public long MaxUsedThreads { get; set; }
    public long MinPhysicalReads { get; set; }
    public long MaxPhysicalReads { get; set; }
    public long MinRows { get; set; }
    public long MaxRows { get; set; }
    public long MinSpills { get; set; }
    public long MaxSpills { get; set; }
    public long TotalClrTimeUs { get; set; }
    public string QueryPlanHash { get; set; } = "";
    public DateTime? CreationTime { get; set; }
    public DateTime? LastExecutionTime { get; set; }
    public long TotalExecutions { get; set; }
    public long TotalCpuUs { get; set; }
    public long TotalElapsedUs { get; set; }
    public long TotalLogicalReads { get; set; }
    public long TotalLogicalWrites { get; set; }
    public long TotalPhysicalReads { get; set; }
    public long TotalRows { get; set; }
    public long TotalSpills { get; set; }
    public string SqlHandle { get; set; } = "";
    public string PlanHandle { get; set; } = "";
    public string QueryHash { get; set; } = "";
    public int? SampleIntervalSeconds { get; set; }
    public double DeltaCpuMs => DeltaCpuUs / 1000.0;
    public double DeltaElapsedMs => DeltaElapsedUs / 1000.0;
    public double AvgCpuMs => DeltaExecutions > 0 ? DeltaCpuMs / DeltaExecutions : 0;
    public double AvgElapsedMs => DeltaExecutions > 0 ? DeltaElapsedMs / DeltaExecutions : 0;
    public double AvgReads => DeltaExecutions > 0 ? (double)DeltaLogicalReads / DeltaExecutions : 0;
    public double AvgPhysicalReads => DeltaExecutions > 0 ? (double)DeltaPhysicalReads / DeltaExecutions : 0;
    public double AvgWrites => DeltaExecutions > 0 ? (double)DeltaLogicalWrites / DeltaExecutions : 0;
    public double AvgRows => DeltaExecutions > 0 ? (double)DeltaRows / DeltaExecutions : 0;
    public double MinCpuMs => MinCpuUs / 1000.0;
    public double MaxCpuMs => MaxCpuUs / 1000.0;
    public double MinElapsedMs => MinElapsedUs / 1000.0;
    public double MaxElapsedMs => MaxElapsedUs / 1000.0;
    public double TotalClrMs => TotalClrTimeUs / 1000.0;
    public double TotalCpuMs => TotalCpuUs / 1000.0;
    public double TotalElapsedMs => TotalElapsedUs / 1000.0;
    /// <summary>
    /// The zone the window that shows this row draws its chart in (#4766): its opening tab's picker zone. The window
    /// sets it on every row it loads, so <see cref="CollectionTimeLocal"/> is worded in that zone and not in the zone
    /// of whichever server's tab is selected when the row is drawn (a history window stays open after another tab is
    /// selected). Null on a row no window set, such as the server tab's own grids, which render only while their tab
    /// is selected: the text is then <see cref="ServerTimeHelper.FormatServerTime(DateTime?, string)"/>'s. Not bound
    /// in any grid.
    /// </summary>
    public Func<TimeZoneInfo>? Zone { get; set; }
    /// <summary>
    /// The clock of the server the window that shows this row was opened for (#4766): its opening tab's own clock,
    /// read each time the row draws, so a collected clock that arrives while the window is open is picked up. The
    /// window sets it on every row it loads, beside <see cref="Zone"/>. It words <see cref="CreationTimeLocal"/> and
    /// <see cref="LastExecutionTimeLocal"/>, which are that server's own wall clock: in UTC and Local modes they are
    /// converted on this clock and not on the clock of whichever server's tab is selected when the row is drawn. Null
    /// on a row no window set, such as the server tab's own grids, which render only while their tab is selected: the
    /// text is then <see cref="ServerTimeHelper.FormatServerClock(DateTime?, string)"/>'s, on the selected tab's
    /// clock. Not bound in any grid.
    /// </summary>
    public Func<ServerClock>? Clock { get; set; }
    /* CreationTimeLocal and LastExecutionTimeLocal below are the SQL server's own wall clock, not an instant, so they
       stay off Zone: FormatServerClock shows them as they stand in Server mode, and sent through Zone they would be
       read as UTC and moved by the server's offset. In UTC and Local modes they are converted on Clock. */
    public string CollectionTimeLocal => Worded(Zone, CollectionTime);
    public string CreationTimeLocal => Clock is null
        ? ServerTimeHelper.FormatServerClock(CreationTime)
        : ServerTimeHelper.FormatServerClock(CreationTime, Clock());
    public string LastExecutionTimeLocal => Clock is null
        ? ServerTimeHelper.FormatServerClock(LastExecutionTime)
        : ServerTimeHelper.FormatServerClock(LastExecutionTime, Clock());

    /// <summary>Words a naive-UTC instant in <see cref="Zone"/> when the window set one, else on the selected tab's clock.</summary>
    private static string Worded(Func<TimeZoneInfo>? zone, DateTime? naiveUtc) =>
        naiveUtc is not { } instant ? ""
        : zone is null ? ServerTimeHelper.FormatServerTime(instant)
        : DisplayZone.Format(instant, zone(), "yyyy-MM-dd HH:mm:ss");
}

public class ProcedureStatsHistoryRow
{
    public DateTime CollectionTime { get; set; }
    public long DeltaExecutions { get; set; }
    public long DeltaCpuUs { get; set; }
    public long DeltaElapsedUs { get; set; }
    public long DeltaLogicalReads { get; set; }
    public long DeltaLogicalWrites { get; set; }
    public long DeltaPhysicalReads { get; set; }
    public long MinWorkerTimeUs { get; set; }
    public long MaxWorkerTimeUs { get; set; }
    public long MinElapsedTimeUs { get; set; }
    public long MaxElapsedTimeUs { get; set; }
    public long TotalSpills { get; set; }
    public long MinLogicalReads { get; set; }
    public long MaxLogicalReads { get; set; }
    public long MinPhysicalReads { get; set; }
    public long MaxPhysicalReads { get; set; }
    public long MinLogicalWrites { get; set; }
    public long MaxLogicalWrites { get; set; }
    public long MinSpills { get; set; }
    public long MaxSpills { get; set; }
    public string SqlHandle { get; set; } = "";
    public string PlanHandle { get; set; } = "";
    public DateTime? CachedTime { get; set; }
    public DateTime? LastExecutionTime { get; set; }
    public string ObjectType { get; set; } = "";
    public long TotalExecutions { get; set; }
    public long TotalCpuUs { get; set; }
    public long TotalElapsedUs { get; set; }
    public long TotalLogicalReads { get; set; }
    public long TotalPhysicalReads { get; set; }
    public long TotalLogicalWrites { get; set; }
    public long DeltaSpills { get; set; }
    public int? SampleIntervalSeconds { get; set; }
    public double DeltaCpuMs => DeltaCpuUs / 1000.0;
    public double DeltaElapsedMs => DeltaElapsedUs / 1000.0;
    public double AvgCpuMs => DeltaExecutions > 0 ? DeltaCpuMs / DeltaExecutions : 0;
    public double AvgElapsedMs => DeltaExecutions > 0 ? DeltaElapsedMs / DeltaExecutions : 0;
    public double AvgReads => DeltaExecutions > 0 ? (double)DeltaLogicalReads / DeltaExecutions : 0;
    public double AvgPhysicalReads => DeltaExecutions > 0 ? (double)DeltaPhysicalReads / DeltaExecutions : 0;
    public double AvgWrites => DeltaExecutions > 0 ? (double)DeltaLogicalWrites / DeltaExecutions : 0;
    public double AvgSpills => DeltaExecutions > 0 ? (double)DeltaSpills / DeltaExecutions : 0;
    public double MinCpuMs => MinWorkerTimeUs / 1000.0;
    public double MaxCpuMs => MaxWorkerTimeUs / 1000.0;
    public double MinElapsedMs => MinElapsedTimeUs / 1000.0;
    public double MaxElapsedMs => MaxElapsedTimeUs / 1000.0;
    public double TotalCpuMs => TotalCpuUs / 1000.0;
    public double TotalElapsedMs => TotalElapsedUs / 1000.0;
    /// <summary>
    /// The zone the window that shows this row draws its chart in (#4766): its opening tab's picker zone. The window
    /// sets it on every row it loads, so <see cref="CollectionTimeLocal"/> is worded in that zone and not in the zone
    /// of whichever server's tab is selected when the row is drawn (a history window stays open after another tab is
    /// selected). Null on a row no window set, such as the server tab's own grids, which render only while their tab
    /// is selected: the text is then <see cref="ServerTimeHelper.FormatServerTime(DateTime?, string)"/>'s. Not bound
    /// in any grid.
    /// </summary>
    public Func<TimeZoneInfo>? Zone { get; set; }
    /// <summary>
    /// The clock of the server the window that shows this row was opened for (#4766): its opening tab's own clock,
    /// read each time the row draws, so a collected clock that arrives while the window is open is picked up. The
    /// window sets it on every row it loads, beside <see cref="Zone"/>. It words <see cref="CachedTimeLocal"/> and
    /// <see cref="LastExecutionTimeLocal"/>, which are that server's own wall clock: in UTC and Local modes they are
    /// converted on this clock and not on the clock of whichever server's tab is selected when the row is drawn. Null
    /// on a row no window set, such as the server tab's own grids, which render only while their tab is selected: the
    /// text is then <see cref="ServerTimeHelper.FormatServerClock(DateTime?, string)"/>'s, on the selected tab's
    /// clock. Not bound in any grid.
    /// </summary>
    public Func<ServerClock>? Clock { get; set; }
    /* CachedTimeLocal and LastExecutionTimeLocal below are the SQL server's own wall clock, not an instant, so they
       stay off Zone: FormatServerClock shows them as they stand in Server mode, and sent through Zone they would be
       read as UTC and moved by the server's offset. In UTC and Local modes they are converted on Clock. */
    public string CollectionTimeLocal => Worded(Zone, CollectionTime);
    public string CachedTimeLocal => Clock is null
        ? ServerTimeHelper.FormatServerClock(CachedTime)
        : ServerTimeHelper.FormatServerClock(CachedTime, Clock());
    public string LastExecutionTimeLocal => Clock is null
        ? ServerTimeHelper.FormatServerClock(LastExecutionTime)
        : ServerTimeHelper.FormatServerClock(LastExecutionTime, Clock());

    /// <summary>Words a naive-UTC instant in <see cref="Zone"/> when the window set one, else on the selected tab's clock.</summary>
    private static string Worded(Func<TimeZoneInfo>? zone, DateTime? naiveUtc) =>
        naiveUtc is not { } instant ? ""
        : zone is null ? ServerTimeHelper.FormatServerTime(instant)
        : DisplayZone.Format(instant, zone(), "yyyy-MM-dd HH:mm:ss");
}
