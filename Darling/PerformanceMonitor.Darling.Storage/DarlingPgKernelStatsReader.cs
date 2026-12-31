/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads <c>collect.pg_kernel_stats</c>, the kernel's own CPU and disk figures per query (#2603).
/// <para>Deltas, because the counters are cumulative. A reset is detected as <c>DarlingPgWaitSamplingReader</c> does, plus <c>stats_since</c>
/// changing (authoritative). The backwards check still catches a wraparound the stamp would not.</para>
/// <para>Ranked by CPU, the figure this table adds. Elapsed time lives in <c>pg_statement_stats</c>.</para>
/// </summary>
public static class DarlingPgKernelStatsReader
{
    /// <param name="TotalCpuMs">User plus system CPU across the window. The ranking figure.</param>
    /// <param name="ExecReadBytes">Bytes that reached the DEVICE. Zero means the page cache served the
    /// read, not that nothing was read.</param>
    /// <param name="CounterReset">The extension's counters were reset inside the window, so the figures
    /// cover only the time since. Detected from <c>stats_since</c> moving or any counter going backwards.</param>
    /// <param name="CountersOlderThanWindow">The counters were reset, yet what is left started before the window, so it holds CPU from before it
    /// (#14334). The five figures are then null, never 0.</param>
    /// <param name="QueryText">#7428: the statement text for <see cref="QueryId"/> in <c>collect.pg_statement_text</c>, or null when the
    /// hourly capture has not reached that id (and for id 0). Never an empty string standing in for "none".</param>
    public sealed record PgKernelStatRow(
        string? DatabaseName,
        long QueryId,
        double? TotalCpuMs,
        double? ExecUserTimeMs,
        double? ExecSystemTimeMs,
        long? ExecReadBytes,
        long? ExecWriteBytes,
        long? MajorFaults,
        bool CounterReset,
        DateTime CaptureTime,
        string? QueryText = null,
        bool CountersOlderThanWindow = false);

    /// <summary>
    /// One page of per-query CPU plus the denominator its shares are taken over (#3541 A7).
    /// <para><c>WindowTotalCpuMs</c> is user plus system CPU across EVERY (database, query) series in the window, not the page. It comes off the same
    /// statement as a window aggregate before <c>LIMIT</c>, and sits on the page and not on <see cref="PgKernelStatRow"/> because it is a fact about the window.
    /// Null when the window has series and none of them has a figure, 0 when it has no series.</para>
    /// <para><c>SeriesWithoutFigures</c> counts the window's series that total leaves out (<see cref="PgKernelStatRow.CountersOlderThanWindow"/>), on the page or not.</para>
    /// </summary>
    public sealed record PgKernelStatsPage(List<PgKernelStatRow> Rows, double? WindowTotalCpuMs, long SeriesWithoutFigures = 0);

    /// <summary>Why <paramref name="count"/> statements or databases (<paramref name="noun"/>) have no kernel figures, or null when all have them.</summary>
    public static string? WithoutFiguresNote(long count, string noun) => count <= 0
        ? null
        : $"{CountText.Plural(count, noun)} {(count == 1 ? "has" : "have")} no figures and {(count == 1 ? "is" : "are")} in no total, because the counters were reset "
          + "and what is left started before this time range, so it includes older CPU.";

    /* Newest and oldest per (database, query) in the window, then differenced. The reset arm takes the
       newest value WHOLE rather than clamping to zero: GREATEST(new - old, 0) reports "no CPU" across a
       restart, which reads as a quiet server rather than as a reset. When those newest counters started
       before the window ($2, naive UTC like stats_since) they are not the window's, so the figures are NULL.

       #3541 A7: window_total_cpu_ms is the WHOLE window's user + system CPU, on every row. A window aggregate
       over the differenced result - evaluated before ORDER BY / LIMIT - so it sums every series the window
       holds rather than the rows the cap admits. The tool used to divide each row by the sum of the rows it
       had fetched, so a three-row page summed to 100% of "total" CPU by construction.

       THE ORDER BY, AND WHY THERE IS A `differenced` LAYER. This read shipped `ORDER BY 3 + 4 DESC`, meant as
       "ordinal 3 plus ordinal 4" - user_ms plus system_ms. PostgreSQL reads a bare integer in ORDER BY as an
       output-column ordinal, but `3 + 4` is an EXPRESSION, so it is the constant 7, and a constant sort key
       orders nothing: the planner dropped it and the rows came back sorted by the tiebreak alone,
       (database_name, query_id). Verified with EXPLAIN on PostgreSQL 18 - `ORDER BY 1 + 2 DESC, x` plans as
       `Sort Key: x`. So "ranked by total CPU" was never true, and every page this read served under a limit
       was the alphabetically-first series rather than the hottest, which the A7 work found the moment a
       three-row page's shares came back 60 / 10 / 30. Found by executing the statement, not by reading it;
       a dozen string assertions on this SQL passed throughout. An ORDER BY cannot name a select-list alias
       inside an expression either, so the CASEs are given names one layer down and the outer query sorts
       by `user_ms + system_ms` - which also lets the window aggregate reference them by name instead of
       repeating both CASEs.

       #7428: the statement text is joined AFTER the cap, in a wrapper over the ranked page, so only the page's
       rows look anything up. The text store is keyed on (server_id, queryid) with that pair as its PRIMARY KEY
       (#2219), so the join is an index lookup per row on every store and cannot multiply a row, including when
       one query id appears under two databases: both rows carry the same text. */
    /// <summary>The newest-minus-oldest differencing of every (database, query) series in the window, the CTEs both the ranked read and the #12291 summary read build on. $1 server_id, $2/$3 window.</summary>
    private const string DifferencedCtes = """
        newest AS (
            SELECT DISTINCT ON (database_name, query_id)
                   database_name, query_id, exec_user_time_ms, exec_system_time_ms,
                   exec_read_bytes, exec_write_bytes, major_faults, stats_since, collection_time
            FROM pg_kernel_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            ORDER BY database_name, query_id, collection_time DESC
        ),
        oldest AS (
            SELECT DISTINCT ON (database_name, query_id)
                   database_name, query_id, exec_user_time_ms, exec_system_time_ms,
                   exec_read_bytes, exec_write_bytes, major_faults, stats_since
            FROM pg_kernel_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            ORDER BY database_name, query_id, collection_time ASC
        ),
        paired AS (
            SELECT
                n.database_name,
                n.query_id,
                n.collection_time,
                n.stats_since,
                (n.stats_since IS DISTINCT FROM o.stats_since)
                    OR n.exec_user_time_ms   < o.exec_user_time_ms
                    OR n.exec_system_time_ms < o.exec_system_time_ms
                    OR n.exec_read_bytes     < o.exec_read_bytes
                    OR n.exec_write_bytes    < o.exec_write_bytes
                    OR n.major_faults        < o.major_faults             AS counter_reset,
                n.exec_user_time_ms   AS n_user,
                n.exec_system_time_ms AS n_system,
                n.exec_read_bytes     AS n_reads,
                n.exec_write_bytes    AS n_writes,
                n.major_faults        AS n_majflts,
                coalesce(o.exec_user_time_ms, 0)   AS o_user,
                coalesce(o.exec_system_time_ms, 0) AS o_system,
                coalesce(o.exec_read_bytes, 0)     AS o_reads,
                coalesce(o.exec_write_bytes, 0)    AS o_writes,
                coalesce(o.major_faults, 0)        AS o_majflts
            FROM newest AS n
            LEFT JOIN oldest AS o
              ON  o.database_name IS NOT DISTINCT FROM n.database_name
              AND o.query_id = n.query_id
        ),
        dated AS (
            SELECT *, coalesce(counter_reset AND stats_since < $2, false) AS counters_older_than_window
            FROM paired
        ),
        differenced AS (
            SELECT
                database_name,
                query_id,
                CASE WHEN counters_older_than_window THEN NULL WHEN counter_reset THEN n_user   ELSE n_user   - o_user   END AS user_ms,
                CASE WHEN counters_older_than_window THEN NULL WHEN counter_reset THEN n_system ELSE n_system - o_system END AS system_ms,
                CASE WHEN counters_older_than_window THEN NULL WHEN counter_reset THEN n_reads  ELSE n_reads  - o_reads  END AS read_bytes,
                CASE WHEN counters_older_than_window THEN NULL WHEN counter_reset THEN n_writes ELSE n_writes - o_writes END AS write_bytes,
                CASE WHEN counters_older_than_window THEN NULL WHEN counter_reset THEN n_majflts ELSE n_majflts - o_majflts END AS major_faults,
                counter_reset,
                counters_older_than_window,
                collection_time
            FROM dated
        )
        """;

    private static string BuildPgKernelStatsSql(string rankedCte) => $"""
        WITH {DifferencedCtes},
        {rankedCte}
        SELECT
            r.database_name, r.query_id, r.user_ms, r.system_ms, r.read_bytes, r.write_bytes,
            r.major_faults, r.counter_reset, r.collection_time, r.window_total_cpu_ms,
            t.query_text, r.counters_older_than_window, r.series_without_figures
        FROM ranked AS r
        LEFT JOIN collect.pg_statement_text AS t
               ON  t.server_id = $1
               AND t.queryid   = r.query_id
        ORDER BY r.user_ms + r.system_ms DESC NULLS LAST, r.database_name, r.query_id
        LIMIT $4
        """;

    /// <summary>The kernel read as it has always run: the window's first <c>$4</c> series by CPU. $1 server_id, $2/$3 window, $4 row cap.</summary>
    public static readonly string PgKernelStatsSql = BuildPgKernelStatsSql("""
        ranked AS (
            SELECT
                database_name,
                query_id,
                user_ms,
                system_ms,
                read_bytes,
                write_bytes,
                major_faults,
                counter_reset,
                counters_older_than_window,
                collection_time,
                SUM(user_ms + system_ms) OVER () AS window_total_cpu_ms,
                COUNT(*) FILTER (WHERE counters_older_than_window) OVER () AS series_without_figures
            FROM differenced
            ORDER BY user_ms + system_ms DESC NULLS LAST, database_name, query_id
            LIMIT $4
        )
        """);

    /// <summary>
    /// #12273: the same read pinned to one queryid in <c>$5</c>, one row per database that ran it. The pin sits after the window aggregate and before
    /// the cap, so the id is returned even when it ranks below <c>$4</c> and <c>window_total_cpu_ms</c> stays the whole window's CPU. A separate
    /// statement so the unpinned read keeps its plan.
    /// </summary>
    public static readonly string PgKernelStatsPinnedSql = BuildPgKernelStatsSql("""
        ranked AS (
            SELECT
                database_name,
                query_id,
                user_ms,
                system_ms,
                read_bytes,
                write_bytes,
                major_faults,
                counter_reset,
                counters_older_than_window,
                collection_time,
                window_total_cpu_ms,
                series_without_figures
            FROM (
                SELECT
                    database_name,
                    query_id,
                    user_ms,
                    system_ms,
                    read_bytes,
                    write_bytes,
                    major_faults,
                    counter_reset,
                    counters_older_than_window,
                    collection_time,
                    SUM(user_ms + system_ms) OVER () AS window_total_cpu_ms,
                    COUNT(*) FILTER (WHERE counters_older_than_window) OVER () AS series_without_figures
                FROM differenced
            ) AS windowed
            WHERE query_id = $5
            ORDER BY user_ms + system_ms DESC NULLS LAST, database_name, query_id
            LIMIT $4
        )
        """);

    /// <summary>
    /// #12291: the single-query page's kernel read as ONE row of sums over every database that ran <c>$4</c> (narrowed to <c>$5</c> when not NULL,
    /// $1 server_id, $2/$3 window), summed in SQL so no per-database row or statement text reaches the service. A NULL <c>database_name</c> is out under a filter.
    /// </summary>
    public static readonly string PgKernelStatsSummarySql = $"""
        WITH {DifferencedCtes},
        pinned AS (
            SELECT user_ms, system_ms, read_bytes, write_bytes, counters_older_than_window
            FROM differenced
            WHERE query_id = $4
            AND   ($5::text IS NULL OR database_name = $5)
        )
        SELECT
            CAST(coalesce(SUM(user_ms), 0) AS double precision),
            CAST(coalesce(SUM(system_ms), 0) AS double precision),
            CAST(coalesce(SUM(read_bytes), 0) AS bigint),
            CAST(coalesce(SUM(write_bytes), 0) AS bigint),
            CAST(COUNT(*) FILTER (WHERE NOT counters_older_than_window) AS integer),
            CAST(COUNT(*) FILTER (WHERE counters_older_than_window) AS integer)
        FROM pinned
        """;

    /// <summary>
    /// The paged read: <paramref name="limit"/> rows, most CPU first, and the whole window's CPU beside them.
    /// The MCP tool asks for <c>limit + 1</c> so it can OBSERVE truncation rather than infer it.
    /// </summary>
    public static Task<PgKernelStatsPage> GetPgKernelStatsPageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default) =>
        GetPgKernelStatsPageAsync(postgres, serverId, startUtc, endUtc, limit, queryId: null, cancellationToken);

    /// <summary>
    /// #12273: the paged read pinned to <paramref name="queryId"/> (null reads what the overload above reads). A pinned read returns that id, one row
    /// per database, even when it ranks below <paramref name="limit"/>, and the page total stays the whole window's CPU.
    /// </summary>
    public static async Task<PgKernelStatsPage> GetPgKernelStatsPageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        long? queryId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgKernelStatRow>();
        double? windowTotalCpuMs = 0;
        long seriesWithoutFigures = 0;
        await using var command = postgres.CreateCommand(queryId is null ? PgKernelStatsSql : PgKernelStatsPinnedSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the BIND — see any sibling reader: Npgsql infers timestamptz from
           Kind=Utc and PostgreSQL resolves the comparison against these NAIVE columns at the store
           session's TimeZone, so east of UTC the window slides off the data. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);
        if (queryId is not null)
            command.Parameters.AddWithValue(queryId.Value);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* A stored NULL still reads 0. Only a series with older counters has no figures. */
            var older = reader.GetBoolean(11);
            double? userMs = older ? null : reader.IsDBNull(2) ? 0 : reader.GetDouble(2);
            double? systemMs = older ? null : reader.IsDBNull(3) ? 0 : reader.GetDouble(3);
            /* Identical on every row (OVER () with no partition); the last write wins with the same number. */
            windowTotalCpuMs = reader.IsDBNull(9) ? null : Convert.ToDouble(reader.GetValue(9));
            seriesWithoutFigures = reader.GetInt64(12);

            rows.Add(new PgKernelStatRow(
                DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
                QueryId: reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                TotalCpuMs: userMs + systemMs,
                ExecUserTimeMs: userMs,
                ExecSystemTimeMs: systemMs,
                ExecReadBytes: older ? null : reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                ExecWriteBytes: older ? null : reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                MajorFaults: older ? null : reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                CounterReset: !reader.IsDBNull(7) && reader.GetBoolean(7),
                CaptureTime: reader.IsDBNull(8)
                    ? default
                    : DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc),
                QueryText: reader.IsDBNull(10) ? null : reader.GetString(10),
                CountersOlderThanWindow: older));
        }

        return new PgKernelStatsPage(rows, windowTotalCpuMs, seriesWithoutFigures);
    }

    /// <summary>The sums of one queryid's kernel figures over the databases that ran it, and how many they are (#12291). Zero databases is the all-zero summary.
    /// <c>DatabasesWithoutFigures</c> are in no sum: their counters started before the window (#14334).</summary>
    public sealed record PgKernelStatsSummary(double ExecUserTimeMs, double ExecSystemTimeMs, long ExecReadBytes, long ExecWriteBytes, int Databases, int DatabasesWithoutFigures);

    /// <summary>#12291: one row of <see cref="PgKernelStatsSummarySql"/>. Nothing but the sums and the two counts crosses to the service.</summary>
    public static async Task<PgKernelStatsSummary> GetPgKernelStatsSummaryAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, long queryId, string? database,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(PgKernelStatsSummarySql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(queryId);
        command.Parameters.Add(new NpgsqlParameter { Value = string.IsNullOrEmpty(database) ? DBNull.Value : database, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? new PgKernelStatsSummary(reader.GetDouble(0), reader.GetDouble(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt32(4), reader.GetInt32(5))
            : new PgKernelStatsSummary(0, 0, 0, 0, 0, 0);
    }
}
