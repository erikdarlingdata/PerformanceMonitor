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

    /* A reset takes the newest value whole: GREATEST(new - old, 0) would report "no CPU" across a restart. When those counters started
       before the window ($2, naive UTC like stats_since), the figures are NULL (#14334).

       window_total_cpu_ms sums every series of the window, not the page: the window aggregate runs before LIMIT (#3541 A7).

       ORDER BY needs the named columns of `differenced`: in an ORDER BY expression PostgreSQL reads `3 + 4` as the constant 7
       and cannot see a select-list alias.

       The statement text is joined after the cap, so only the page's rows look it up, by its primary key (#7428). */

    /// <summary>The newest-minus-oldest differencing of every (database, query) series in the window, the CTEs both the ranked read and the #12291 summary read build on. $1 server_id, $2/$3 window.</summary>
    /// <remarks>#14350: nothing here needs the range sorted. TimescaleDB's <c>first()</c>/<c>last()</c> would do it in one scan, but a store on plain
    /// PostgreSQL has neither. <c>max()</c> picks a series' one row at that time, and the join on the time gives the hash a second key.</remarks>
    private const string DifferencedCtes = """
        bounds AS (
            SELECT database_name, query_id, max(collection_time) AS newest_time, min(collection_time) AS oldest_time
            FROM pg_kernel_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            GROUP BY database_name, query_id
            HAVING max(collection_time) > $2
        ),
        ends AS (
            SELECT
                b.database_name,
                b.query_id,
                b.newest_time AS collection_time,
                max(k.stats_since) FILTER (WHERE k.collection_time = b.newest_time) AS stats_since,
                max(k.stats_since) FILTER (WHERE k.collection_time = b.oldest_time) AS o_since,
                max(k.exec_user_time_ms) FILTER (WHERE k.collection_time = b.newest_time) AS n_user,
                max(k.exec_system_time_ms) FILTER (WHERE k.collection_time = b.newest_time) AS n_system,
                max(k.exec_read_bytes) FILTER (WHERE k.collection_time = b.newest_time) AS n_reads,
                max(k.exec_write_bytes) FILTER (WHERE k.collection_time = b.newest_time) AS n_writes,
                max(k.major_faults) FILTER (WHERE k.collection_time = b.newest_time) AS n_majflts,
                max(k.exec_user_time_ms) FILTER (WHERE k.collection_time = b.oldest_time) AS o_user,
                max(k.exec_system_time_ms) FILTER (WHERE k.collection_time = b.oldest_time) AS o_system,
                max(k.exec_read_bytes) FILTER (WHERE k.collection_time = b.oldest_time) AS o_reads,
                max(k.exec_write_bytes) FILTER (WHERE k.collection_time = b.oldest_time) AS o_writes,
                max(k.major_faults) FILTER (WHERE k.collection_time = b.oldest_time) AS o_majflts
            FROM bounds AS b
            CROSS JOIN LATERAL (VALUES (b.newest_time), (b.oldest_time)) AS e (end_time)
            JOIN pg_kernel_stats AS k
              ON  k.query_id = b.query_id
              AND k.collection_time = e.end_time
              AND k.database_name IS NOT DISTINCT FROM b.database_name
            WHERE k.server_id = $1
            AND   k.collection_time >= $2
            AND   k.collection_time <= $3
            GROUP BY b.database_name, b.query_id, b.newest_time
        ),
        paired AS (
            SELECT
                database_name,
                query_id,
                collection_time,
                stats_since,
                (stats_since IS DISTINCT FROM o_since)
                    OR n_user    < o_user
                    OR n_system  < o_system
                    OR n_reads   < o_reads
                    OR n_writes  < o_writes
                    OR n_majflts < o_majflts AS counter_reset,
                n_user,
                n_system,
                n_reads,
                n_writes,
                n_majflts,
                coalesce(o_user, 0)    AS o_user,
                coalesce(o_system, 0)  AS o_system,
                coalesce(o_reads, 0)   AS o_reads,
                coalesce(o_writes, 0)  AS o_writes,
                coalesce(o_majflts, 0) AS o_majflts
            FROM ends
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
