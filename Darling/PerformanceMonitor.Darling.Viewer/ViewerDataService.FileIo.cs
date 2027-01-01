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

using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One file's I/O-latency point for the File I/O tab's Latency sub-tab, mirroring Lite's <c>FileIoTrendPoint</c>. The read
/// averages stall-ms per op by (bucket, database_name, file_name). A side with no operations in the bucket has null latencies (#13745).
/// <para>#4234: <c>CollectionTime</c> is a <c>date_bin</c> bucket start, or the raw collection time when every bucket holds one
/// collection (<see cref="ViewerDataService.GetFileIoLatencyTrendAsync"/>).</para>
/// </summary>
public sealed record FileIoLatencyPoint(
    DateTime CollectionTime,
    string DatabaseName,
    string FileName,
    double? AvgReadLatencyMs,
    double? AvgWriteLatencyMs,
    double? AvgQueuedReadLatencyMs,
    double? AvgQueuedWriteLatencyMs,
    long Reads = 0,
    long Writes = 0,
    bool InReadTen = false,
    bool InWriteTen = false);

/// <summary>
/// One point of the Overview timeline's I/O Latency row (#6970):
/// <see cref="ViewerDataService.GetFileIoOverviewLatencyTrendAsync"/>.
/// </summary>
/// <remarks>
/// #7624: <c>Reads</c> (summed across the ranked files) and <c>BucketMinutes</c> drive the read floor before an anomaly mark.
/// </remarks>
public sealed record FileIoOverviewLatencyPoint(DateTime CollectionTime, double ReadLatencyMs, long Reads = 0, int BucketMinutes = 0);

/// <summary>
/// One file's throughput point (MB/s) for the Throughput sub-tab, mirroring Lite's <c>FileIoThroughputPoint</c>.
/// <c>file_label</c> is <c>database_name.file_name</c>. Rates use <c>sample_interval_seconds</c>, LAG-derived for pre-V127
/// rows (#3540).
/// <para>#4234: <c>CollectionTime</c> is a bucket start, or the raw time when every bucket holds one collection
/// (<see cref="ViewerDataService.GetFileIoThroughputTrendAsync"/>).</para>
/// </summary>
public sealed record FileIoThroughputPoint(
    DateTime CollectionTime,
    string FileLabel,
    double ReadMbPerSec,
    double WriteMbPerSec);

public sealed partial class ViewerDataService
{
    /// <summary>
    /// The ranking and rating CTEs (<c>file_totals</c>, <c>ranked_files</c>, <c>top_files</c>, <c>rated</c>) shared by
    /// <see cref="FileIoLatencyTrendSql"/> and <see cref="FileIoOverviewLatencyTrendSql"/>, so both rank the same files and rate
    /// the same rows. $1 server_id, $2 window start, $3 window end, $5 database filter.
    /// </summary>
    private const string FileIoLatencyRatedCtes = $$"""
        WITH file_totals AS (
            SELECT
                database_name,
                file_name,
                COALESCE(SUM(delta_reads), 0) AS total_reads,
                COALESCE(SUM(delta_writes), 0) AS total_writes
            FROM v_file_io_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   (delta_reads > 0 OR delta_writes > 0)
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            GROUP BY database_name, file_name
        ),
        /* Release walk V9: the two charts are about different files, so each picks its own. The ten busiest
           files by reads feed the read chart and the ten busiest by writes feed the write chart; a file in
           either list is charted. Ranking on reads + writes put only log files in the ten on a server whose
           logs carry the most operations, and the read chart (and the Overview I/O Latency lane, which reads
           the same rows) then held nothing but log files with no reads. A tie on one count goes to the file with more
           of the other, so equally busy files rank by total activity. */
        ranked_files AS (
            SELECT
                database_name,
                file_name,
                total_reads,
                total_writes,
                ROW_NUMBER() OVER (ORDER BY total_reads DESC NULLS LAST, total_writes DESC NULLS LAST, database_name COLLATE "C" NULLS LAST, file_name COLLATE "C" NULLS LAST) AS read_rank,
                ROW_NUMBER() OVER (ORDER BY total_writes DESC NULLS LAST, total_reads DESC NULLS LAST, database_name COLLATE "C" NULLS LAST, file_name COLLATE "C" NULLS LAST) AS write_rank
            FROM file_totals
        ),
        /* Round 2, L4: the read says which ten each file is in (the two flags), so the charts draw exactly the files the read
           ranked instead of ranking again on the bucketed counts, which drop rows with no interval and break ties in another order. */
        top_files AS (
            SELECT
                database_name,
                file_name,
                (read_rank <= 10 AND total_reads > 0) AS in_read_ten,
                (write_rank <= 10 AND total_writes > 0) AS in_write_ten
            FROM ranked_files
            WHERE (read_rank <= 10 AND total_reads > 0)
            OR    (write_rank <= 10 AND total_writes > 0)
        ),
        rated AS (
            SELECT
                f.collection_time,
                f.database_name,
                f.file_name,
                tf.in_read_ten,
                tf.in_write_ten,
                /* #3540: a stored interval of 0 means this row's own deltas are not knowable, so they are
                   nulled out of the sums below — the row still counts as a physical collection (collection_count)
                   but contributes nothing to a bucket's rate. */
                CASE WHEN f.sample_interval_seconds IS DISTINCT FROM 0 THEN f.delta_reads END AS rated_reads,
                CASE WHEN f.sample_interval_seconds IS DISTINCT FROM 0 THEN f.delta_writes END AS rated_writes,
                CASE WHEN f.sample_interval_seconds IS DISTINCT FROM 0 THEN f.delta_stall_read_ms END AS rated_stall_read_ms,
                CASE WHEN f.sample_interval_seconds IS DISTINCT FROM 0 THEN f.delta_stall_write_ms END AS rated_stall_write_ms,
                CASE WHEN f.sample_interval_seconds IS DISTINCT FROM 0 THEN COALESCE(f.delta_stall_queued_read_ms, 0) END AS rated_stall_queued_read_ms,
                CASE WHEN f.sample_interval_seconds IS DISTINCT FROM 0 THEN COALESCE(f.delta_stall_queued_write_ms, 0) END AS rated_stall_queued_write_ms
            FROM v_file_io_stats f
            JOIN top_files tf ON tf.database_name = f.database_name AND tf.file_name = f.file_name
            WHERE f.server_id = $1
            AND   f.collection_time > $2
            AND   f.collection_time <= $3
        )
        """;

    /// <summary>
    /// The bucketed File I/O latency read over <c>v_file_io_stats</c> (#4234): the 10 busiest files by reads and 10 by writes.
    /// Latency is summed stall over summed ops, stalls CAST to double first. Missing queued-stall columns count as 0.
    /// <para>#3540: a row with <c>sample_interval_seconds</c> = 0 has its deltas nulled, not counted as 0, but stays in the FROM
    /// so it counts in <c>collection_count</c>. <c>IS DISTINCT FROM 0</c> keeps pre-V127 NULLs.
    /// <c>HAVING COUNT(rated_reads) &gt; 0</c> drops all-unrated buckets. #13745: a side with no operations is NULL, never 0 ms.</para>
    /// <para><c>first_collection_time</c> and <c>collection_count</c> tell a singleton bucket from a merged one.
    /// $1 server_id, $2 start, $3 end (naive UTC), $4 bucket minutes, $5 database filter (#5312, text[], NULL = all),
    /// applied inside <c>top_files</c>.</para>
    /// </summary>
    public const string FileIoLatencyTrendSql = $$"""
        {{FileIoLatencyRatedCtes}}
        SELECT
            database_name,
            file_name,
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
            CASE WHEN SUM(rated_reads) > 0
                 THEN SUM(CAST(rated_stall_read_ms AS double precision)) / SUM(rated_reads)
                 END AS avg_read_latency_ms,
            CASE WHEN SUM(rated_writes) > 0
                 THEN SUM(CAST(rated_stall_write_ms AS double precision)) / SUM(rated_writes)
                 END AS avg_write_latency_ms,
            CASE WHEN SUM(rated_reads) > 0
                 THEN SUM(CAST(rated_stall_queued_read_ms AS double precision)) / SUM(rated_reads)
                 END AS avg_queued_read_latency_ms,
            CASE WHEN SUM(rated_writes) > 0
                 THEN SUM(CAST(rated_stall_queued_write_ms AS double precision)) / SUM(rated_writes)
                 END AS avg_queued_write_latency_ms,
            MIN(collection_time) AS first_collection_time,
            COUNT(*) AS collection_count,
            /* Release walk V9b: the bucket's read and write counts ride along so the Overview lane can weight the
               files' latencies by operations (total stall over total operations) instead of averaging a no-read
               log file as 0 ms. */
            COALESCE(SUM(rated_reads), 0)::bigint AS total_reads,
            COALESCE(SUM(rated_writes), 0)::bigint AS total_writes,
            bool_or(in_read_ten) AS in_read_ten,
            bool_or(in_write_ten) AS in_write_ten
        FROM rated
        GROUP BY database_name, file_name, 3
        HAVING COUNT(rated_reads) > 0
        ORDER BY lower(database_name), database_name, file_name, 3
        """;

    /// <summary>
    /// #6970: <see cref="FileIoLatencyTrendSql"/> folded to one row per bucket for the Overview's single read-latency line,
    /// weighted like <c>IoLatencyWeighting.Weighted</c>. A bucket with no reads returns 0 stall and 0 reads.
    /// <para>Grouped by (bucket_start, first_collection_time) so the caller stamps the raw time when
    /// <c>max_collection_count</c> is 1 on every row, else the bucket start. $1 server_id, $2 start, $3 end (naive UTC),
    /// $4 bucket minutes, $5 database filter (NULL here).</para>
    /// </summary>
    public const string FileIoOverviewLatencyTrendSql = $$"""
        {{FileIoLatencyRatedCtes}},
        file_buckets AS (
            SELECT
                GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                MIN(collection_time) AS first_collection_time,
                COUNT(*) AS collection_count,
                COALESCE(SUM(rated_reads), 0)::bigint AS reads,
                COALESCE(SUM(CAST(rated_stall_read_ms AS double precision)), 0) AS stall_read_ms
            FROM rated
            GROUP BY database_name, file_name, 1
            HAVING COUNT(rated_reads) > 0
        )
        SELECT
            bucket_start,
            first_collection_time,
            COALESCE(SUM(stall_read_ms) FILTER (WHERE reads > 0), 0) AS stall_read_ms,
            COALESCE(SUM(reads) FILTER (WHERE reads > 0), 0)::bigint AS reads,
            MAX(collection_count) AS max_collection_count
        FROM file_buckets
        GROUP BY bucket_start, first_collection_time
        ORDER BY bucket_start, first_collection_time
        """;

    /// <summary>
    /// The bucketed File I/O throughput read (#4234): the 10 busiest files by delta bytes. The interval is the row's
    /// <c>sample_interval_seconds</c>, LAG-derived for pre-V127 rows, and unknowable intervals null the row (#3540).
    /// A bucket's MB/s is rated bytes over rated seconds, never an average of rates. No rated collection, no row (#3653).
    /// <para><c>first_collection_time</c> and <c>collection_count</c> cover every physical row, so a lone unrated collection is
    /// not a singleton. $1 server_id, $2 start, $3 end (naive UTC), $4 bucket minutes, $5 database filter (#5312, text[],
    /// NULL = all), applied inside <c>top_files</c>.</para>
    /// </summary>
    public const string FileIoThroughputTrendSql = $$"""
        WITH ranked_files AS (
            SELECT database_name, file_name
            FROM v_file_io_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   (delta_read_bytes > 0 OR delta_write_bytes > 0)
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            GROUP BY database_name, file_name
            ORDER BY SUM(delta_read_bytes + delta_write_bytes) DESC NULLS LAST, database_name COLLATE "C" NULLS LAST, file_name COLLATE "C" NULLS LAST
            LIMIT 10
        ),
        /* The LAG below partitions on this number, because sorting every row on two names costs far more. */
        top_files AS (
            SELECT database_name, file_name, ROW_NUMBER() OVER () AS file_no
            FROM ranked_files
        ),
        with_interval AS (
            SELECT
                f.collection_time,
                f.database_name || '.' || f.file_name AS file_label,
                f.delta_read_bytes,
                f.delta_write_bytes,
                /* #3540: the STORED interval where the row has one — 0 (no delta knowable) becomes NULL
                   through NULLIF and is nulled out below, exactly as it always dropped the first row per
                   file. NULL (a pre-V127 row that never recorded one) falls back to the LAG this read
                   always used. */
                CASE WHEN f.sample_interval_seconds IS NULL
                     THEN EXTRACT(EPOCH FROM (f.collection_time - LAG(f.collection_time) OVER (
                              PARTITION BY tf.file_no
                              ORDER BY f.collection_time
                          )))
                     ELSE NULLIF(f.sample_interval_seconds, 0)
                END AS interval_seconds
            FROM v_file_io_stats f
            JOIN top_files tf ON tf.database_name = f.database_name AND tf.file_name = f.file_name
            WHERE f.server_id = $1
            /* A pre-V127 row takes its interval from the row before it, so the row stamped on $2 is read as that predecessor only:
               the read below drops it, and every row it returns was collected in ($2, $3]. */
            AND   f.collection_time >= $2
            AND   f.collection_time <= $3
        ),
        rated AS (
            SELECT
                collection_time,
                file_label,
                CASE WHEN interval_seconds > 0 THEN delta_read_bytes END AS rated_read_bytes,
                CASE WHEN interval_seconds > 0 THEN delta_write_bytes END AS rated_write_bytes,
                CASE WHEN interval_seconds > 0 THEN interval_seconds END AS rated_seconds
            FROM with_interval
            WHERE collection_time > $2
        )
        SELECT
            file_label,
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
            CAST(SUM(rated_read_bytes) AS double precision) / SUM(rated_seconds) / 1048576.0 AS read_mb_per_sec,
            CAST(SUM(rated_write_bytes) AS double precision) / SUM(rated_seconds) / 1048576.0 AS write_mb_per_sec,
            MIN(collection_time) AS first_collection_time,
            COUNT(*) AS collection_count
        FROM rated
        GROUP BY file_label, 2
        HAVING COUNT(rated_seconds) > 0
        ORDER BY file_label, 2
        """;

    /// <summary>
    /// #14559: plans the next trend read of this file with hash joins and hash grouping. The groups are few (ranked files times chart buckets),
    /// but the planner misjudges their number and sorts every row to disk. JIT is off because PostgreSQL 16 and 17 add a huge cost to a sort the
    /// statement still needs, which would start a full JIT compile. SET LOCAL ends with the transaction.
    /// </summary>
    private static async Task SetFileIoTrendPlanAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        await using var set = new NpgsqlCommand("SET LOCAL enable_sort = off; SET LOCAL jit = off", connection, transaction)
        {
            CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds,
        };
        await set.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Per-file latency points (top 10 by reads and by writes) for the Latency sub-tab.
    /// <para>#4234: bucketed to <see cref="TrendBudget.Chart"/> by window width alone. When every bucket holds one collection,
    /// points are stamped at <c>first_collection_time</c> (<see cref="FileIoLatencyPoint"/>).</para>
    /// </summary>
    public async Task<List<FileIoLatencyPoint>> GetFileIoLatencyTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var items = new List<FileIoLatencyPoint>();

        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        var readToken = ViewerReadScope.Effective(cancellationToken);
        await using var connection = await _dataSource.OpenConnectionAsync(readToken);
        await using var transaction = await connection.BeginTransactionAsync(readToken);
        await SetFileIoTrendPlanAsync(connection, transaction, readToken);

        await using var command = new NpgsqlCommand(FileIoLatencyTrendSql, connection, transaction);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));

        var rows = new List<(string DatabaseName, string FileName, DateTime BucketStart, DateTime FirstCollectionTime,
            double? AvgRead, double? AvgWrite, double? AvgQueuedRead, double? AvgQueuedWrite, long Reads, long Writes, bool InReadTen, bool InWriteTen)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(8) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.GetDateTime(2),
                reader.GetDateTime(7),
                reader.IsDBNull(3) ? null : reader.GetDouble(3),
                reader.IsDBNull(4) ? null : reader.GetDouble(4),
                reader.IsDBNull(5) ? null : reader.GetDouble(5),
                reader.IsDBNull(6) ? null : reader.GetDouble(6),
                reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                !reader.IsDBNull(11) && reader.GetBoolean(11),
                !reader.IsDBNull(12) && reader.GetBoolean(12)));
        }

        foreach (var row in rows)
        {
            items.Add(new FileIoLatencyPoint(
                everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                row.DatabaseName,
                row.FileName,
                row.AvgRead,
                row.AvgWrite,
                row.AvgQueuedRead,
                row.AvgQueuedWrite,
                row.Reads,
                row.Writes,
                row.InReadTen,
                row.InWriteTen));
        }

        return items;
    }

    /// <summary>
    /// The Overview timeline's I/O Latency row (#6970): one read-latency point per time, weighted by reads across the ranked
    /// files, from <see cref="FileIoOverviewLatencyTrendSql"/>. The series equals grouping <see cref="GetFileIoLatencyTrendAsync"/>'s
    /// points by <c>CollectionTime</c> through <c>IoLatencyWeighting.Weighted</c>, without a row per file per bucket. Same window,
    /// bucket width and singleton stamping as that read.
    /// </summary>
    public async Task<List<FileIoOverviewLatencyPoint>> GetFileIoOverviewLatencyTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        var readToken = ViewerReadScope.Effective(cancellationToken);
        await using var connection = await _dataSource.OpenConnectionAsync(readToken);
        await using var transaction = await connection.BeginTransactionAsync(readToken);
        await SetFileIoTrendPlanAsync(connection, transaction, readToken);

        await using var command = new NpgsqlCommand(FileIoOverviewLatencyTrendSql, connection, transaction);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });
        command.Parameters.Add(DatabaseFilterParameter(null));

        var rows = new List<(DateTime BucketStart, DateTime FirstCollectionTime, double Stall, long Reads)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(4) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((reader.GetDateTime(0), reader.GetDateTime(1), reader.GetDouble(2), reader.GetInt64(3)));
        }

        return rows
            .GroupBy(r => everyBucketSingleton ? r.FirstCollectionTime : r.BucketStart)
            .OrderBy(g => g.Key)
            .Select(g => new FileIoOverviewLatencyPoint(
                g.Key,
                PerformanceMonitor.Ui.IoLatencyWeighting.Weighted(g.Select(r => (r.Reads > 0 ? r.Stall / r.Reads : 0.0, r.Reads))),
                g.Sum(r => r.Reads),
                bucketMinutes))
            .ToList();
    }

    /// <summary>
    /// Per-file throughput points (MB/s, top 10 files by delta bytes) for one server, for the Throughput sub-tab.
    /// <para>#4234: bucket width and singleton stamping are those of <see cref="GetFileIoLatencyTrendAsync"/>.</para>
    /// </summary>
    public async Task<List<FileIoThroughputPoint>> GetFileIoThroughputTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var items = new List<FileIoThroughputPoint>();

        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        var readToken = ViewerReadScope.Effective(cancellationToken);
        await using var connection = await _dataSource.OpenConnectionAsync(readToken);
        await using var transaction = await connection.BeginTransactionAsync(readToken);
        await SetFileIoTrendPlanAsync(connection, transaction, readToken);

        await using var command = new NpgsqlCommand(FileIoThroughputTrendSql, connection, transaction);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));

        var rows = new List<(string FileLabel, DateTime BucketStart, DateTime FirstCollectionTime, double Read, double Write)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(5) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.GetDateTime(1),
                reader.GetDateTime(4),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetDouble(3)));
        }

        foreach (var row in rows)
        {
            items.Add(new FileIoThroughputPoint(
                everyBucketSingleton ? row.FirstCollectionTime : row.BucketStart,
                row.FileLabel,
                row.Read,
                row.Write));
        }

        return items;
    }
}
