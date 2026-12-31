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
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads I/O by (backend_type, object, context) from <c>pg_io_stats</c>, differenced across the window.
/// </summary>
public static class DarlingPgIoReader
{
    /// <summary>#6206: the first PostgreSQL major with <c>pg_stat_io</c>.</summary>
    public const int PgStatIoFirstMajor = 16;

    /// <summary>
    /// #6206, #8918: why <c>pg_io_stats</c> is not collected when the probed major is below <see cref="PgStatIoFirstMajor"/>, or null when the
    /// major is unknown or new enough. The one copy for the MCP reads and the Viewer's I/O tab.
    /// </summary>
    public static string? NotCollectedForVersionMessage(string serverName, int? postgresMajorVersion) =>
        postgresMajorVersion is > 0 and < PgStatIoFirstMajor
            ? $"{serverName} runs PostgreSQL {postgresMajorVersion}, which has no pg_stat_io (it arrived in PostgreSQL {PgStatIoFirstMajor}), "
              + "so I/O by backend type, object and context is not collected for this server. There is no setup step "
              + "that changes this on the monitored server short of upgrading it."
            : null;

    public sealed record PgIoRow(
        string? BackendType,
        string? ObjectType,
        string? Context,
        long Reads,
        double ReadTimeMs,
        long Hits,
        long Extends,
        double ExtendTimeMs,
        long Evictions,
        long Reuses,
        long Writes,
        double WriteTimeMs,
        long OpBytes,
        bool WriteCountersTracked,
        DateTime? StatsReset,
        /* PG18's measured byte totals (#2655), summed over the window like every other counter here. A NULL
           column (below 18, or an operation the row never does) sums to 0, so each total has a flag of its
           own: ByteCountersTracked for the read bytes, then the write and the extend bytes. */
        decimal ReadBytes,
        decimal WriteBytes,
        decimal ExtendBytes,
        bool ByteCountersTracked,
        bool WriteBytesTracked = false,
        bool ExtendBytesTracked = false,
        /* The reads with a recorded time. Null counts all of them. */
        long? TimedReads = null)
    {
        /// <summary>The row holds measured bytes for at least one operation, so nothing in it is an estimate from the block size.</summary>
        public bool AnyBytesTracked => ByteCountersTracked || WriteBytesTracked || ExtendBytesTracked;

        /// <summary>The bytes read, measured or from the block size. Null when the server reports neither.</summary>
        public decimal? ReadVolume => ByteCountersTracked ? ReadBytes : Estimated(Reads);

        /// <summary>The bytes written, and null too where the engine has no write counters.</summary>
        public decimal? WriteVolume => !WriteCountersTracked ? null : WriteBytesTracked ? WriteBytes : Estimated(Writes);

        /// <summary>The bytes extended, measured or from the block size like the reads. Null when the server reports neither.</summary>
        public decimal? ExtendVolume => ExtendBytesTracked ? ExtendBytes : Estimated(Extends);

        /// <summary>WAL I/O, which <c>track_wal_io_timing</c> times and not <c>track_io_timing</c>.</summary>
        public bool IsWal => ObjectType == "wal";

        private decimal? Estimated(long operations) => !AnyBytesTracked && OpBytes > 0 ? (decimal)operations * OpBytes : null;
    }

    /// <summary>
    /// Which times of a page are measured, one rule for <c>get_pg_io_stats</c> and the Viewer's grid (#13450, #13527). A row sums the whole
    /// window, so <c>track_io_timing</c> has to hold for all of it. Operations with a zero time were not timed.
    /// </summary>
    /// <param name="Timed">The times of everything but WAL count.</param>
    /// <param name="PartOnly">They do not, because the server took them for a part of the window only.</param>
    public sealed record PgIoTimes(bool Timed, bool PartOnly)
    {
        public static PgIoTimes Of(IReadOnlyList<PgIoRow> rows, bool? setting, DarlingPgIoTiming.Summary? timing)
        {
            var recorded = rows.Any(r => !r.IsWal && (r.ReadTimeMs > 0 || r.WriteTimeMs > 0 || r.ExtendTimeMs > 0));
            return new(
                setting ?? recorded,
                timing is { Changes.Count: > 0 } || (setting == false && recorded && timing is { HasUnknownPart: true }));
        }

        public double? ReadMs(PgIoRow row) => Measured(row, row.ReadTimeMs, row.Reads);

        /// <summary>The average over the reads that recorded a time, null without one.</summary>
        public double? AvgReadMs(PgIoRow row) => (row.TimedReads ?? row.Reads) is > 0 and var reads ? ReadMs(row) / reads : null;

        /// <summary>A shown read time covers only some of the row's reads.</summary>
        public bool ReadsPartlyTimed(PgIoRow row) => ReadMs(row) > 0 && row.TimedReads < row.Reads;

        public double? WriteMs(PgIoRow row) => Measured(row, row.WriteTimeMs, row.Writes);

        public double? ExtendMs(PgIoRow row) => Measured(row, row.ExtendTimeMs, row.Extends);

        private double? Measured(PgIoRow row, double timeMs, long operations) =>
            timeMs > 0 ? (Timed || row.IsWal ? timeMs : null) : Timed && !row.IsWal && operations == 0 ? 0 : null;
    }

    /// <summary>
    /// One page of I/O combinations plus the denominators for their shares (#3541 A7).
    /// <para>The window totals cover EVERY combination that moved, not only the page, so they sit here and not on <see cref="PgIoRow"/>
    /// where a reader could sum a per-row copy.</para>
    /// <para><c>WindowTotalReadTimeMs</c> sums stored zeros when <c>track_io_timing</c> is off, and goes null with the other time
    /// figures.</para>
    /// </summary>
    public sealed record PgIoPage(List<PgIoRow> Rows, long WindowTotalReads, double WindowTotalReadTimeMs);

    /// <summary>
    /// Sums positive differences per interval: the counters are cumulative, so last-minus-first goes negative after
    /// <c>pg_stat_reset_shared('io')</c> or a restart. A step onto another node counts 0 (<see cref="PostmasterRestart.OtherNodeByStatsResetSql"/>).
    /// <para>Untracked counters return 0, so a caller MUST read <c>write_counters_tracked</c> to tell "no writes" from "not measured".
    /// PostgreSQL uses NULL there, but <c>GREATEST(NULL, 0)</c> returns 0 and the outer <c>coalesce</c> flattens it.</para>
    /// <para>Aurora PostgreSQL 16 reports <c>writes = 0</c>, which reads as tracked (#8092), so <see cref="GetPgIoPageAsync"/> gates the
    /// flag on the registry's engine kind (<see cref="IsAuroraTargetAsync"/>): on Aurora <c>WriteCountersTracked</c> is
    /// false.</para>
    /// <para><c>window_total_reads</c> and <c>window_total_read_time_ms</c> sum the grouped result before <c>LIMIT</c>, so they cover the
    /// whole window (#3541 A7). They are appended LAST so the positional reader's ordinals stand.</para>
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 row cap.</para>
    /// </summary>
    public const string PgIoSql = PgIoBodySql + ByReadTimeSql;

    /// <summary><see cref="PgIoSql"/> with the most reads first, for a window whose read times do not count.</summary>
    public const string PgIoByReadsSql = PgIoBodySql + ByReadsSql;

    internal const string ByReadTimeSql = "\nORDER BY coalesce(SUM(d_read_time_ms), 0) DESC, coalesce(SUM(d_reads), 0) DESC\nLIMIT $4";

    internal const string ByReadsSql = "\nORDER BY coalesce(SUM(d_reads), 0) DESC, coalesce(SUM(d_hits), 0) DESC\nLIMIT $4";

    private const string PgIoBodySql = $"""
        WITH steps AS (
            SELECT
                backend_type,
                object_type,
                context,
                stats_reset,
                {PostmasterRestart.OtherNodeByStatsResetSql} AS other_node,
                reads - LAG(reads) OVER series AS d_reads,
                read_time_ms - LAG(read_time_ms) OVER series AS d_read_time_ms,
                hits - LAG(hits) OVER series AS d_hits,
                extends - LAG(extends) OVER series AS d_extends,
                extend_time_ms - LAG(extend_time_ms) OVER series AS d_extend_time_ms,
                evictions - LAG(evictions) OVER series AS d_evictions,
                reuses - LAG(reuses) OVER series AS d_reuses,
                writes - LAG(writes) OVER series AS d_writes,
                write_time_ms - LAG(write_time_ms) OVER series AS d_write_time_ms,
                op_bytes,
                read_bytes - LAG(read_bytes) OVER series AS d_read_bytes,
                write_bytes - LAG(write_bytes) OVER series AS d_write_bytes,
                extend_bytes - LAG(extend_bytes) OVER series AS d_extend_bytes,
                /* Whether this combination tracks writes AT ALL, as opposed to having written nothing.
                   Aurora reports NULL or 0 here across the board, so the C# gate on the registry's engine
                   kind settles it there; a self-managed target reports numbers. */
                (writes IS NOT NULL) AS writes_tracked,
                /* Measured bytes, PG18 and above. Each volume has its own flag, because a row reports only the
                   operations its backend does: the checkpointer writes and never reads (#13527). */
                (read_bytes IS NOT NULL) AS byte_counters_tracked,
                (write_bytes IS NOT NULL) AS write_bytes_tracked,
                (extend_bytes IS NOT NULL) AS extend_bytes_tracked
            FROM pg_io_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            WINDOW series AS (
                PARTITION BY backend_type, object_type, context
                ORDER BY collection_time
            )
        ),
        /* The step onto another node compares two servers' counters, so it counts nothing. */
        differenced AS (
            SELECT
                backend_type, object_type, context, stats_reset, op_bytes,
                writes_tracked, byte_counters_tracked, write_bytes_tracked, extend_bytes_tracked,
                CASE WHEN other_node THEN 0 ELSE GREATEST(d_reads, 0) END AS d_reads,
                CASE WHEN other_node THEN 0 ELSE GREATEST(d_read_time_ms, 0) END AS d_read_time_ms,
                CASE WHEN other_node THEN 0 ELSE GREATEST(d_hits, 0) END AS d_hits,
                CASE WHEN other_node THEN 0 ELSE GREATEST(d_extends, 0) END AS d_extends,
                CASE WHEN other_node THEN 0 ELSE GREATEST(d_extend_time_ms, 0) END AS d_extend_time_ms,
                CASE WHEN other_node THEN 0 ELSE GREATEST(d_evictions, 0) END AS d_evictions,
                CASE WHEN other_node THEN 0 ELSE GREATEST(d_reuses, 0) END AS d_reuses,
                CASE WHEN other_node THEN 0 ELSE GREATEST(d_writes, 0) END AS d_writes,
                CASE WHEN other_node THEN 0 ELSE GREATEST(d_write_time_ms, 0) END AS d_write_time_ms,
                CASE WHEN other_node THEN 0 ELSE GREATEST(d_read_bytes, 0) END AS d_read_bytes,
                CASE WHEN other_node THEN 0 ELSE GREATEST(d_write_bytes, 0) END AS d_write_bytes,
                CASE WHEN other_node THEN 0 ELSE GREATEST(d_extend_bytes, 0) END AS d_extend_bytes
            FROM steps
        )
        SELECT
            backend_type,
            object_type,
            context,
            CAST(coalesce(SUM(d_reads), 0) AS bigint)      AS reads,
            coalesce(SUM(d_read_time_ms), 0)               AS read_time_ms,
            CAST(coalesce(SUM(d_hits), 0) AS bigint)       AS hits,
            CAST(coalesce(SUM(d_extends), 0) AS bigint)    AS extends,
            coalesce(SUM(d_extend_time_ms), 0)             AS extend_time_ms,
            CAST(coalesce(SUM(d_evictions), 0) AS bigint)  AS evictions,
            CAST(coalesce(SUM(d_reuses), 0) AS bigint)     AS reuses,
            CAST(coalesce(SUM(d_writes), 0) AS bigint)     AS writes,
            coalesce(SUM(d_write_time_ms), 0)              AS write_time_ms,
            CAST(coalesce(MAX(op_bytes), 0) AS bigint)     AS op_bytes,
            bool_or(writes_tracked)                        AS write_counters_tracked,
            MAX(stats_reset)                               AS stats_reset,
            coalesce(SUM(d_read_bytes), 0)                 AS read_bytes,
            coalesce(SUM(d_write_bytes), 0)                AS write_bytes,
            coalesce(SUM(d_extend_bytes), 0)               AS extend_bytes,
            bool_or(byte_counters_tracked)                 AS byte_counters_tracked,
            /* #3541 A7: the WINDOW's totals, not the page's - see the remarks. Same on every row. */
            CAST(SUM(coalesce(SUM(d_reads), 0)) OVER () AS bigint) AS window_total_reads,
            SUM(coalesce(SUM(d_read_time_ms), 0)) OVER ()          AS window_total_read_time_ms,
            bool_or(write_bytes_tracked)                   AS write_bytes_tracked,
            bool_or(extend_bytes_tracked)                  AS extend_bytes_tracked,
            /* The divisor of an average read time: the reads of the steps that recorded one, as in the trend. */
            CAST(coalesce(SUM(d_reads) FILTER (WHERE d_read_time_ms > 0), 0) AS bigint) AS timed_reads
        FROM differenced
        GROUP BY backend_type, object_type, context
        /* Anything that moved, ordered by the work that actually costs time. A combination with no
           activity in the window is not a finding and would crowd out the ones that are. The read-count
           key is NOT a cosmetic tiebreak: track_io_timing is off by DEFAULT, so on a stock server every
           time sum here is zero and the count is the entire ordering — the tool reports which key decided
           (#3536), and dropping the second key would make the untracked case effectively unordered. */
        HAVING coalesce(SUM(d_reads), 0) + coalesce(SUM(d_writes), 0)
             + coalesce(SUM(d_extends), 0) + coalesce(SUM(d_hits), 0) > 0
        """;

    /// <summary>The rows alone — the WPF Viewer's grid, which has no column for the window totals.</summary>
    public static async Task<List<PgIoRow>> GetPgIoAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default) =>
        (await GetPgIoPageAsync(postgres, serverId, startUtc, endUtc, limit, cancellationToken)).Rows;

    /// <summary>The page with the most read time first.</summary>
    public static Task<PgIoPage> GetPgIoPageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default) =>
        GetPgIoPageAsync(postgres, serverId, startUtc, endUtc, limit, byReads: false, cancellationToken);

    /// <summary>
    /// The paged read: <paramref name="limit"/> rows, busiest first (by read time, or by reads with <paramref name="byReads"/>), and the whole window's reads and read
    /// time beside them. The MCP tool asks for <c>limit + 1</c> so it can OBSERVE truncation rather than infer it.
    /// </summary>
    public static async Task<PgIoPage> GetPgIoPageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        bool byReads, CancellationToken cancellationToken = default)
    {
        /* #5495: a long window reads whole hours from collect.pg_io_stats_hourly and only its two edges from raw rows. One
           REPEATABLE READ transaction holds the count guard and the stitched read on one snapshot. Any other outcome (a store below V170, a
           window the rollup does not cover, a count that differs, any fault) reads the raw statement, whose result is identical. */
        var start = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified);
        var end = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified);
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        PgIoPage? fromRollup = null;
        try
        {
            fromRollup = await TryReadFromRollupAsync(connection, serverId, start, end, limit, byReads, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Fall through to the raw statement below; the transaction was disposed (rolled back) with the failed attempt. */
        }

        var page = fromRollup ?? await ReadRawAsync();

        /* #8092: on an Aurora target the write side is unmeasured whatever the engine wrote into the counter. */
        return await IsAuroraTargetAsync(connection, serverId, cancellationToken)
            ? page with { Rows = page.Rows.Select(r => r with { WriteCountersTracked = false }).ToList() }
            : page;

        async Task<PgIoPage> ReadRawAsync()
        {
            await using var command = new NpgsqlCommand(byReads ? PgIoByReadsSql : PgIoSql, connection) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds };
            command.Parameters.AddWithValue(serverId);
            /* Kind-Unspecified at the BIND, per the store's naive-UTC discipline: a Kind=Utc DateTime makes
               Npgsql infer timestamptz, and PostgreSQL then resolves the comparison against these naive
               timestamp columns by converting THEM at the store session's TimeZone - east of UTC every fresh
               row falls out of the window and the read silently returns nothing. Hidden by UTC-hosted test
               stores; found by the round-2 review. */
            command.Parameters.AddWithValue(start);
            command.Parameters.AddWithValue(end);
            command.Parameters.AddWithValue(limit);
            return await ReadPageAsync(command, cancellationToken);
        }
    }

    /// <summary>The registry's engine token for one server, the column <c>PostgresTargetFactsSql</c> reads.</summary>
    public const string TargetEngineKindSql = "SELECT engine_kind FROM servers WHERE server_id = $1";

    /// <summary>
    /// Whether the registry calls this server Amazon Aurora PostgreSQL (#8092), decoded through <see cref="MonitoredEngineKind.IsAurora"/>, so an
    /// absent or unrecognised token answers false and the SQL's own <c>writes IS NOT NULL</c> stands. Aurora's storage layer writes the data files, and
    /// the engine reports the write side of <c>pg_stat_io</c> as NULL on some majors and 0 on others, so it is unmeasured either way.
    /// </summary>
    public static async Task<bool> IsAuroraTargetAsync(NpgsqlConnection connection, int serverId, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(TargetEngineKindSql, connection) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds };
        command.Parameters.AddWithValue(serverId);
        return MonitoredEngineKind.IsAurora(await command.ExecuteScalarAsync(cancellationToken) as string);
    }

    /// <summary><see cref="IsAuroraTargetAsync(NpgsqlConnection, int, CancellationToken)"/> on a session of its own.</summary>
    public static async Task<bool> IsAuroraTargetAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        return await IsAuroraTargetAsync(connection, serverId, cancellationToken);
    }

    /// <summary>
    /// The rollup route of <see cref="GetPgIoPageAsync"/>: the count guard and the stitched read in one REPEATABLE READ transaction. Returns null
    /// when the guard returns no span (a window under 6 hours, one the rollup does not cover, or a count that differs). A store below V170 or any
    /// other fault throws, and the caller reads raw.
    /// </summary>
    private static async Task<PgIoPage?> TryReadFromRollupAsync(
        NpgsqlConnection connection, int serverId, DateTime start, DateTime end, int limit, bool byReads, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        DateTime h1, h2;
        await using (var guard = new NpgsqlCommand(PgIoStatsHourly.GuardSql, connection, transaction) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds })
        {
            guard.Parameters.AddWithValue(serverId);
            guard.Parameters.AddWithValue(start);
            guard.Parameters.AddWithValue(end);
            await using var span = await guard.ExecuteReaderAsync(cancellationToken);
            if (!await span.ReadAsync(cancellationToken))
            {
                return null;
            }

            h1 = span.GetDateTime(0);
            h2 = span.GetDateTime(1);
        }

        await using var stitched = new NpgsqlCommand(byReads ? PgIoStatsHourly.StitchedByReadsSql : PgIoStatsHourly.StitchedReadSql, connection, transaction) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds };
        stitched.Parameters.AddWithValue(serverId);
        stitched.Parameters.AddWithValue(start);
        stitched.Parameters.AddWithValue(end);
        stitched.Parameters.AddWithValue(limit);
        stitched.Parameters.AddWithValue(DateTime.SpecifyKind(h1, DateTimeKind.Unspecified));
        stitched.Parameters.AddWithValue(DateTime.SpecifyKind(h2, DateTimeKind.Unspecified));
        return await ReadPageAsync(stitched, cancellationToken);
    }

    private static async Task<PgIoPage> ReadPageAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var rows = new List<PgIoRow>();
        long windowTotalReads = 0;
        double windowTotalReadTimeMs = 0;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* Identical on every row (OVER () with no partition); the last write wins with the same number. */
            windowTotalReads = reader.IsDBNull(19) ? 0 : reader.GetInt64(19);
            windowTotalReadTimeMs = reader.IsDBNull(20) ? 0 : reader.GetDouble(20);
            rows.Add(new PgIoRow(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.GetInt64(3),
                reader.GetDouble(4),
                reader.GetInt64(5),
                reader.GetInt64(6),
                reader.GetDouble(7),
                reader.GetInt64(8),
                reader.GetInt64(9),
                reader.GetInt64(10),
                reader.GetDouble(11),
                reader.GetInt64(12),
                !reader.IsDBNull(13) && reader.GetBoolean(13),
                reader.IsDBNull(14) ? null : reader.GetDateTime(14),
                reader.GetDecimal(15),
                reader.GetDecimal(16),
                reader.GetDecimal(17),
                !reader.IsDBNull(18) && reader.GetBoolean(18),
                !reader.IsDBNull(21) && reader.GetBoolean(21),
                !reader.IsDBNull(22) && reader.GetBoolean(22),
                reader.GetInt64(23)));
        }

        return new PgIoPage(rows, windowTotalReads, windowTotalReadTimeMs);
    }

    /// <summary>
    /// What a <c>context</c> value MEANS, the dimension with no SQL Server counterpart. Lives beside the query so the MCP tool and the Viewer's
    /// I/O tab share one copy (#2530). An unseen context gets an explicit "unrecognized" answer, since a blank beside a large number reads as nothing to say.
    /// </summary>
    public static string ContextMeaning(string? context) => context switch
    {
        "normal" => "Ordinary buffer-pool traffic. Reads here are cache misses that shared_buffers could "
                  + "have absorbed, so a high read share with a low hit share is the classic case for more "
                  + "memory or a better index.",
        "bulkread" => "A sequential scan deliberately using a small ring buffer so it cannot evict the "
                    + "buffer pool. High volume here is a scan-heavy workload, NOT memory pressure — adding "
                    + "shared_buffers will not reduce it, because these reads bypass the pool by design.",
        "bulkwrite" => "A bulk write (COPY, CREATE TABLE AS, some ALTER TABLE) using its own ring buffer.",
        "vacuum" => "Vacuum's ring buffer. Volume here is autovacuum doing its job; pair it with "
                  + "get_pg_autovacuum_health to see whether it is keeping up.",
        "index" => "Index-specific I/O, reported separately from the relation's own.",
        "walreplay" => "A standby applying WAL. This is replica catch-up work, not query I/O, and it is the "
                     + "first thing to check when a reader lags.",
        _ => "Unrecognized context — treat the raw counters as authoritative and check the PostgreSQL "
           + "documentation for this server's major version.",
    };
}
