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
/// #11777: get_file_io_trend's series statement ranks in two levels (one row per file, then per series) instead of asking
/// COUNT(DISTINCT file_name) of every row, which sorted the whole window. The ranking must not move: this store holds the shapes
/// that decide an order (a file that appears mid window, a tie, a restart row, an idle row, a negative delta, an unrated row, two files
/// in one series), and each filter's answer is compared, row for row, with the statement the read ran before.
/// </summary>
// #1776 own-store: this class mints its own scratch database through ScratchPostgres and never touches another test's rows.
public sealed class FileIoSeriesRankingLiveTests
{
    private const int ServerId = -911_777;

    private static int _next;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The statement before #11777, verbatim in what it computes: one level, COUNT(DISTINCT file_name).</summary>
    private const string SingleLevelSeriesSql = """
        WITH ranked AS (
            SELECT
                database_name,
                file_type,
                CASE WHEN cardinality($4::text[]) = 1 THEN file_name END AS file_name,
                COUNT(DISTINCT file_name) AS files,
                CAST(SUM(delta_stall_read_ms + delta_stall_write_ms) AS bigint) AS stall_ms,
                CAST(SUM(delta_reads + delta_writes) AS bigint) AS ops,
                ROW_NUMBER() OVER (
                    ORDER BY SUM(delta_stall_read_ms + delta_stall_write_ms) DESC,
                             SUM(delta_reads + delta_writes) DESC,
                             database_name,
                             file_type,
                             CASE WHEN cardinality($4::text[]) = 1 THEN file_name END
                ) AS series_rank
            FROM v_file_io_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   (delta_reads > 0 OR delta_writes > 0)
            AND   sample_interval_seconds IS DISTINCT FROM 0
            GROUP BY database_name, file_type, CASE WHEN cardinality($4::text[]) = 1 THEN file_name END
        )
        SELECT database_name, file_type, file_name, files, stall_ms, ops, series_rank
        FROM ranked
        ORDER BY series_rank
        """;

    private static async Task<string> RunAsync(NpgsqlConnection c, string sql, DateTime start, DateTime end, string[]? databases, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, c);
        DarlingMcpReadParameters.AddWindow(cmd, ServerId, start, end);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)databases ?? DBNull.Value });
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

    private static async Task InsertAsync(NpgsqlConnection c, DateTime end, string db, string file, string type, int minutesAgo,
        int reads, int writes, int stallRead, int stallWrite, int? intervalSeconds, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            @"INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type,
                  delta_reads, delta_writes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
              VALUES (911777000000 + $11, $1, $2, 'ranking', $3, $4, $5, $6, $7, $8, $9, $10)", c);
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(end.AddMinutes(-minutesAgo), DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(ServerId);
        cmd.Parameters.AddWithValue(db);
        cmd.Parameters.AddWithValue(file);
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
    public async Task TheSeriesRanking_IsTheSameAsTheSingleLevelRanking_ForEveryFilter_OnTheShapesThatDecideAnOrder()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        var end = DateTime.SpecifyKind(LiveClock.AnchoredEnd(), DateTimeKind.Unspecified);
        var start = end.AddHours(-6);

        /* Alpha ROWS: two files (stall 190 + 40), and an idle row that ranks nothing. Alpha LOG: stall 90. */
        await InsertAsync(c, end, "Alpha", "A1", "ROWS", 10, 10, 5, 100, 50, 300, ct);
        await InsertAsync(c, end, "Alpha", "A1", "ROWS", 20, 4, 0, 40, 0, 300, ct);
        await InsertAsync(c, end, "Alpha", "A3", "ROWS", 30, 2, 2, 20, 20, 300, ct);
        await InsertAsync(c, end, "Alpha", "A2", "LOG", 15, 0, 8, 0, 90, 300, ct);
        await InsertAsync(c, end, "Alpha", "A2", "LOG", 25, 0, 0, 7, 7, 300, ct);
        /* A file that first appears in the middle of the window. */
        await InsertAsync(c, end, "Beta", "B1", "ROWS", 40, 5, 5, 100, 100, 300, ct);
        /* Two series with the same stall and the same operations: the names break the tie. */
        await InsertAsync(c, end, "Gamma", "G1", "ROWS", 50, 3, 3, 30, 30, 300, ct);
        await InsertAsync(c, end, "Delta", "D1", "ROWS", 50, 3, 3, 30, 30, 300, ct);
        /* A restart row (interval 0) carries a garbage delta and ranks nothing, the row beside it ranks. */
        await InsertAsync(c, end, "Epsilon", "E1", "ROWS", 45, 999, 999, 9999, 9999, 0, ct);
        await InsertAsync(c, end, "Epsilon", "E1", "ROWS", 55, 1, 0, 5, 0, 300, ct);
        /* A negative delta (active through its writes) and a row that never recorded an interval (kept). */
        await InsertAsync(c, end, "Zeta", "Z1", "ROWS", 35, -5, 3, 10, 10, null, ct);
        /* Outside the window: before its start. */
        await InsertAsync(c, end, "Alpha", "A9", "ROWS", 400, 50, 50, 5000, 5000, 300, ct);

        var all = await RunAsync(c, DarlingTrendReader.FileIoSeriesSql, start, end, null, ct);
        Assert.Equal(
            "Alpha|ROWS|~|2|230|23|1|\n" + "Beta|ROWS|~|1|200|10|2|\n" + "Alpha|LOG|~|1|90|8|3|\n" + "Delta|ROWS|~|1|60|6|4|\n"
            + "Gamma|ROWS|~|1|60|6|5|\n" + "Zeta|ROWS|~|1|20|-2|6|\n" + "Epsilon|ROWS|~|1|5|1|7|\n",
            all);
        Assert.Equal(await RunAsync(c, SingleLevelSeriesSql, start, end, null, ct), all);

        var one = await RunAsync(c, DarlingTrendReader.FileIoSeriesSql, start, end, ["Alpha"], ct);
        Assert.Equal("Alpha|ROWS|A1|1|190|19|1|\n" + "Alpha|LOG|A2|1|90|8|2|\n" + "Alpha|ROWS|A3|1|40|4|3|\n", one);
        Assert.Equal(await RunAsync(c, SingleLevelSeriesSql, start, end, ["Alpha"], ct), one);

        var two = await RunAsync(c, DarlingTrendReader.FileIoSeriesSql, start, end, ["Alpha", "Beta"], ct);
        Assert.Equal("Alpha|ROWS|~|2|230|23|1|\n" + "Beta|ROWS|~|1|200|10|2|\n" + "Alpha|LOG|~|1|90|8|3|\n", two);
        Assert.Equal(await RunAsync(c, SingleLevelSeriesSql, start, end, ["Alpha", "Beta"], ct), two);

        Assert.Equal(string.Empty, await RunAsync(c, DarlingTrendReader.FileIoSeriesSql, start, end, ["Nope"], ct));
    }
}
