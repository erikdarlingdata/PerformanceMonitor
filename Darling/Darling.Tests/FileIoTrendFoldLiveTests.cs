/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11777: get_file_io_trend's trend statement totals the series with one aggregate over the window and folds per collection on a
/// two-column key, instead of putting window sums on every raw row and ranking every raw row. The rows must not move: this store holds
/// the shapes that decide them (files that share a series and a collection, more series than are charted, a tie, a restart row, an idle
/// row, a negative delta, an unrated row, a row with no database, a row with no file name, a row before the window), and every filter
/// is compared, row for row, with the statement the read ran before.
/// </summary>
// #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's rows.
public sealed class FileIoTrendFoldLiveTests
{
    private const int ServerId = -911_778;

    private static int _next;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The trend statement before this change, verbatim in what it computes: window sums on every raw row, then a dense rank.</summary>
    private const string WindowSumTrendSql = $"""
        WITH base AS (
            SELECT
                collection_time,
                database_name,
                file_type,
                CASE WHEN cardinality($4::text[]) = 1 THEN file_name END AS file_name,
                delta_reads,
                delta_writes,
                delta_stall_read_ms,
                delta_stall_write_ms,
                (delta_reads > 0 OR delta_writes > 0) AS active
            FROM v_file_io_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   sample_interval_seconds IS DISTINCT FROM 0
        ),
        totalled AS (
            SELECT
                base.*,
                SUM(delta_stall_read_ms + delta_stall_write_ms) FILTER (WHERE active) OVER series AS stall_ms,
                SUM(delta_reads + delta_writes) FILTER (WHERE active) OVER series AS ops,
                COUNT(*) FILTER (WHERE active) OVER series AS active_rows
            FROM base
            WINDOW series AS (PARTITION BY database_name, file_type, file_name)
        ),
        ranked AS (
            SELECT
                collection_time,
                database_name,
                file_type,
                file_name,
                delta_reads,
                delta_writes,
                delta_stall_read_ms,
                delta_stall_write_ms,
                DENSE_RANK() OVER (
                    ORDER BY stall_ms DESC,
                             ops DESC,
                             database_name,
                             file_type,
                             file_name
                ) AS series_rank
            FROM totalled
            WHERE active_rows > 0
        ),
        labelled AS (
            SELECT
                collection_time,
                CASE WHEN series_rank <= $5 THEN database_name ELSE '(other)' END AS database_name,
                CASE WHEN series_rank <= $5 THEN file_type ELSE '(other)' END AS file_type,
                CASE
                    WHEN series_rank <= $5 THEN file_name
                    WHEN cardinality($4::text[]) = 1 THEN '(other)'
                    ELSE NULL
                END AS file_name,
                delta_reads,
                delta_writes,
                delta_stall_read_ms,
                delta_stall_write_ms
            FROM ranked
            /* The lookup this replaced matched on database_name = and file_type =, which a NULL never satisfies:
               a row with no database or no file type ranked a series but charted nothing. */
            WHERE database_name IS NOT NULL
            AND   file_type IS NOT NULL
        ),
        per_collection AS (
            SELECT
                collection_time,
                database_name,
                file_type,
                file_name,
                SUM(delta_reads) AS reads,
                SUM(delta_writes) AS writes,
                SUM(CAST(delta_stall_read_ms AS double precision)) AS stall_read_ms,
                SUM(CAST(delta_stall_write_ms AS double precision)) AS stall_write_ms
            FROM labelled
            GROUP BY collection_time, database_name, file_type, file_name
        )
        SELECT
            GREATEST(date_bin(CAST($6 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            database_name,
            file_type,
            file_name,
            CAST(SUM(reads) AS bigint) AS reads,
            CAST(SUM(writes) AS bigint) AS writes,
            SUM(stall_read_ms) AS stall_read_ms,
            SUM(stall_write_ms) AS stall_write_ms,
            SUM(stall_read_ms) / NULLIF(CAST(SUM(reads) AS double precision), 0) AS avg_read_latency_ms,
            SUM(stall_write_ms) / NULLIF(CAST(SUM(writes) AS double precision), 0) AS avg_write_latency_ms,
            MAX(stall_read_ms / NULLIF(CAST(reads AS double precision), 0)) AS peak_read_latency_ms,
            MAX(stall_write_ms / NULLIF(CAST(writes AS double precision), 0)) AS peak_write_latency_ms
        FROM per_collection
        GROUP BY 1, 2, 3, 4
        ORDER BY 1, 2, 3, 4
        """;

    private static async Task<string> RunAsync(NpgsqlConnection c, string sql, DateTime start, DateTime end, string[]? databases, int charted, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        DarlingMcpReadParameters.AddWindow(cmd, ServerId, start, end);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)databases ?? DBNull.Value });
        DarlingMcpReadParameters.AddInt(cmd, charted);
        DarlingMcpReadParameters.AddInt(cmd, 60);
        var text = new StringBuilder();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            for (var i = 0; i < reader.FieldCount; i++)
            {
                text.Append(reader.IsDBNull(i) ? "~" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture)).Append('|');
            }

            text.Append('\n');
        }

        return text.ToString();
    }

    private static async Task InsertAsync(NpgsqlConnection c, DateTime end, string? db, string? file, string type, int minutesAgo,
        int reads, int writes, int stallRead, int stallWrite, int? intervalSeconds, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            @"INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type,
                  delta_reads, delta_writes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
              VALUES (911778000000 + $11, $1, $2, 'fold', $3, $4, $5, $6, $7, $8, $9, $10)", c);
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(end.AddMinutes(-minutesAgo), DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(ServerId);
        cmd.Parameters.Add(new NpgsqlParameter { Value = (object?)db ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        cmd.Parameters.Add(new NpgsqlParameter { Value = (object?)file ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        cmd.Parameters.AddWithValue(type);
        cmd.Parameters.AddWithValue(reads);
        cmd.Parameters.AddWithValue(writes);
        cmd.Parameters.AddWithValue(stallRead);
        cmd.Parameters.AddWithValue(stallWrite);
        cmd.Parameters.AddWithValue(intervalSeconds is null ? DBNull.Value : intervalSeconds.Value);
        cmd.Parameters.AddWithValue((long)Interlocked.Increment(ref _next));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task TheTrend_IsTheSameAsTheWindowSumTrend_ForEveryFilterAndFold_OnTheShapesThatDecideTheRows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        var end = DateTime.SpecifyKind(LiveClock.AnchoredEnd(), DateTimeKind.Unspecified);
        var start = end.AddHours(-6);

        /* Alpha ROWS: two files in one collection (their sums fold per collection), a third file, and an idle row that ranks nothing.
           Alpha LOG: one busy collection. */
        await InsertAsync(c, end, "Alpha", "A1", "ROWS", 10, 10, 5, 100, 50, 300, ct);
        await InsertAsync(c, end, "Alpha", "A3", "ROWS", 10, 2, 2, 20, 20, 300, ct);
        await InsertAsync(c, end, "Alpha", "A1", "ROWS", 20, 4, 0, 40, 0, 300, ct);
        await InsertAsync(c, end, "Alpha", "A3", "ROWS", 30, 2, 2, 20, 20, 300, ct);
        await InsertAsync(c, end, "Alpha", "A2", "LOG", 15, 0, 8, 0, 90, 300, ct);
        await InsertAsync(c, end, "Alpha", "A2", "LOG", 25, 0, 0, 7, 7, 300, ct);
        /* A series that appears mid window, a tie on stall and operations (the names break it), a restart row that ranks and charts
           nothing, a negative delta, and a row that never recorded an interval. */
        await InsertAsync(c, end, "Beta", "B1", "ROWS", 40, 5, 5, 100, 100, 300, ct);
        await InsertAsync(c, end, "Gamma", "G1", "ROWS", 50, 3, 3, 30, 30, 300, ct);
        await InsertAsync(c, end, "Delta", "D1", "ROWS", 50, 3, 3, 30, 30, 300, ct);
        await InsertAsync(c, end, "Epsilon", "E1", "ROWS", 45, 999, 999, 9999, 9999, 0, ct);
        await InsertAsync(c, end, "Epsilon", "E1", "ROWS", 55, 1, 0, 5, 0, 300, ct);
        await InsertAsync(c, end, "Zeta", "Z1", "ROWS", 35, -5, 3, 10, 10, null, ct);
        /* A row with no database ranks a series but charts nothing, a row with no file name is its own series when one database is named. */
        await InsertAsync(c, end, null, "N1", "ROWS", 12, 20, 20, 400, 400, 300, ct);
        await InsertAsync(c, end, "Alpha", null, "ROWS", 22, 1, 1, 9, 9, 300, ct);
        /* Two rows of one file in one collection. */
        await InsertAsync(c, end, "Beta", "B1", "ROWS", 40, 1, 1, 7, 7, 300, ct);
        /* Outside the window: before its start. */
        await InsertAsync(c, end, "Alpha", "A9", "ROWS", 400, 50, 50, 5000, 5000, 300, ct);

        foreach (var charted in new[] { 0, 2, 3, 20 })
        {
            foreach (var databases in new string[]?[] { null, ["Alpha"], ["Beta"], ["Alpha", "Beta"], ["Nope"] })
            {
                var expected = await RunAsync(c, WindowSumTrendSql, start, end, databases, charted, ct);
                var actual = await RunAsync(c, DarlingTrendReader.FileIoTrendSql, start, end, databases, charted, ct);
                Assert.Equal(expected, actual);
                Assert.Equal(databases is { Length: 1 } && databases[0] == "Nope", expected.Length == 0);
            }
        }

        /* The fold is real in this store: with two charted series the rest pool into one "(other)" line. */
        var folded = await RunAsync(c, DarlingTrendReader.FileIoTrendSql, start, end, null, 2, ct);
        Assert.Contains("(other)|(other)|~|", folded, StringComparison.Ordinal);
        var named = await RunAsync(c, DarlingTrendReader.FileIoTrendSql, start, end, ["Alpha"], 2, ct);
        Assert.Contains("(other)|(other)|(other)|", named, StringComparison.Ordinal);
    }
}
