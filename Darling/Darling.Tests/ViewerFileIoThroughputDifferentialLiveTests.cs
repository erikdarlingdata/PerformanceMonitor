/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

/* #1776 own-store: the test mints its own scratch database through ScratchPostgres and never touches the shared store. */

namespace Darling.Tests;

/// <summary>
/// #14559: <see cref="ViewerDataService.FileIoThroughputTrendSql"/> finds each row's predecessor by a file number instead of by names, and
/// returns the same rows. The seed has rows with no stored interval, one file name in two databases, two files with one label, NULL names
/// and ties at the tenth file. Delete this test after the next release (#10206).
/// </summary>
public sealed class ViewerFileIoThroughputDifferentialLiveTests
{
    private const int ServerId = -971014;

    /// <summary>The statement at 3ccec139a9, without its comments.</summary>
    private const string NamePartitionedSql = """
        WITH top_files AS (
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
        with_interval AS (
            SELECT
                f.collection_time,
                f.database_name || '.' || f.file_name AS file_label,
                f.delta_read_bytes,
                f.delta_write_bytes,
                CASE WHEN f.sample_interval_seconds IS NULL
                     THEN EXTRACT(EPOCH FROM (f.collection_time - LAG(f.collection_time) OVER (
                              PARTITION BY f.server_id, f.database_name, f.file_name
                              ORDER BY f.collection_time
                          )))
                     ELSE NULLIF(f.sample_interval_seconds, 0)
                END AS interval_seconds
            FROM v_file_io_stats f
            JOIN top_files tf ON tf.database_name = f.database_name AND tf.file_name = f.file_name
            WHERE f.server_id = $1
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
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, TIMESTAMP '2000-01-01 00:00:00'), $2) AS bucket_start,
            CAST(SUM(rated_read_bytes) AS double precision) / SUM(rated_seconds) / 1048576.0 AS read_mb_per_sec,
            CAST(SUM(rated_write_bytes) AS double precision) / SUM(rated_seconds) / 1048576.0 AS write_mb_per_sec,
            MIN(collection_time) AS first_collection_time,
            COUNT(*) AS collection_count
        FROM rated
        GROUP BY file_label, 2
        HAVING COUNT(rated_seconds) > 0
        ORDER BY file_label, 2
        """;

    private const string SeedSql = """
        WITH files (database_name, file_name, factor) AS (
            VALUES ('db1', 'f1', 9), ('db2', 'f1', 8), ('db2', 'f2', 7), ('a.b', 'c', 6), ('a', 'b.c', 5),
                   (NULL, 'f3', 4), ('db3', NULL, 4),
                   ('tie', 't1', 1), ('tie', 't2', 1), ('tie', 't3', 1), ('tie', 't4', 1), ('tie', 't5', 1)
        )
        INSERT INTO file_io_stats
            (collection_id, collection_time, server_id, server_name, database_name, file_name,
             delta_read_bytes, delta_write_bytes, sample_interval_seconds)
        SELECT 1, TIMESTAMP '2026-03-10 12:00:00' + n * INTERVAL '1 minute' + CASE WHEN n = 0 THEN INTERVAL '0' ELSE f.factor * INTERVAL '1.000001 second' END,
               $1, 'throughput-14559', f.database_name, f.file_name,
               CASE WHEN n = 7 THEN NULL ELSE f.factor * 1000003 * (n + 1) END, f.factor * 2000029,
               CASE WHEN n IN (5, 6) THEN 60 WHEN n = 9 THEN 0 END
        FROM files AS f
        CROSS JOIN generate_series(0, 12) AS n
        /* A gap of its own in each file, so a LAG that reads another file's row gives another interval. */
        WHERE (n + f.factor) % 5 <> 0 OR n = 0
        """;

    [Fact]
    public async Task FileNumberPartition_ReturnsTheRowsOfTheNamePartition_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live File I/O throughput differential test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using (var seed = new NpgsqlCommand(SeedSql, connection))
        {
            seed.Parameters.AddWithValue(ServerId);
            await seed.ExecuteNonQueryAsync(ct);
        }

        var start = new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Unspecified);

        async Task<int> CompareAsync(DateTime from, DateTime to, int bucketMinutes, string[]? databases)
        {
            void Bind(NpgsqlCommand command)
            {
                command.Parameters.AddWithValue(ServerId);
                command.Parameters.AddWithValue(from);
                command.Parameters.AddWithValue(to);
                command.Parameters.AddWithValue(bucketMinutes);
                command.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text,
                    Value = (object?)databases ?? DBNull.Value,
                });
            }

            return await StoreQueryDifferential.AssertSameRowsAsync(
                connection, NamePartitionedSql, Bind, ViewerDataService.FileIoThroughputTrendSql, Bind, cancellationToken: ct);
        }

        Assert.True(await CompareAsync(start, start.AddMinutes(20), 1, null) > 0);
        Assert.True(await CompareAsync(start, start.AddMinutes(20), 5, null) > 0);
        Assert.True(await CompareAsync(start, start.AddMinutes(20), 1, ["db2"]) > 0);
        Assert.Equal(0, await CompareAsync(start.AddDays(-2), start.AddDays(-1), 1, null));
    }
}
