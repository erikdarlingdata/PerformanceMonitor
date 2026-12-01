/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10102: the days of a long Query Store top window are read from <c>collect.query_store_top_daily</c> as one half-open range arm per
/// whole day (<see cref="DarlingDataReader.WithDayArms"/>), up to <see cref="DarlingDataReader.QueryStoreTopDailyMaxDayArms"/> days, so
/// the planner reads the heap pages once in page order. The arms select the rows of the one range <c>[$8, $9)</c>, at the edges of the
/// span, at the bound and past it. Each live fact mints its own scratch database.
/// </summary>
/* #1776 own-store: reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres and then works
   entirely inside it, the same shape as QueryStoreTopDailyReadLiveTests. */
public sealed partial class QueryStoreTopDailyDayArmsLiveTests
{
    private const string SkipText = "Set DARLING_TEST_PG to a Postgres connection string to run the day arms' live pins (each mints its own scratch database).";
    private const int DaysSeeded = 70;
    private const int KeysPerDay = 120;
    private static readonly DateOnly FirstDay = new(2026, 1, 1);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The days predicate in a statement of its own: the server's rows of the days, in key order. Parameters $2 to $7 are the other
    /// bound values of the read, unused here.</summary>
    private static readonly string RangeSql =
        "SELECT day, database_name, query_id FROM collect.query_store_top_daily WHERE server_id = $1 AND "
        + DarlingDataReader.QueryStoreTopDailyDayRangeSql
        + " ORDER BY day, database_name, query_id";

    /// <summary>Two servers, each with <see cref="KeysPerDay"/> keys on each of <see cref="DaysSeeded"/> consecutive days from <see cref="FirstDay"/>.</summary>
    private const string SeedSql = @"
INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES (1, 'srv1', TRUE), (2, 'srv2', TRUE);

INSERT INTO collect.query_store_top_daily
(server_id, day, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name, interval_rows,
 execution_count_sum, avg_duration_us_n, avg_cpu_time_us_n, avg_logical_io_reads_n, avg_logical_io_writes_n, avg_physical_io_reads_n, avg_rowcount_n,
 avg_duration_us_wsum, avg_cpu_time_us_wsum, avg_logical_io_reads_wsum, avg_logical_io_writes_wsum, avg_physical_io_reads_wsum, avg_rowcount_wsum,
 last_execution_time_max, query_plan_hash_max)
SELECT s, DATE '2026-01-01' + d, 'db' || (q % 3), q, q, 'h' || q, 'Regular', NULL, NULL, 1,
       3, 1, 1, 1, 1, 1, 1,
       q, q, q, q, q, q, TIMESTAMP '2026-01-01 12:00:00' + d * INTERVAL '1 day', 'p'
FROM generate_series(1, 2) AS s
CROSS JOIN generate_series(0, 69) AS d
CROSS JOIN generate_series(1, 120) AS q;";

    private static async Task RunLiveAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var bodySucceeded = false;
        try
        {
            await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, SeedSql, ct);
            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    private static NpgsqlCommand Bind(NpgsqlConnection connection, string sql, DateOnly start, DateOnly end)
    {
        var command = new NpgsqlCommand(sql, connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 1 });
        for (var unused = 2; unused <= 7; unused++)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value });
        }

        command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = start, NpgsqlDbType = NpgsqlDbType.Date });
        command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = end, NpgsqlDbType = NpgsqlDbType.Date });
        return command;
    }

    private static async Task<List<string>> RowsAsync(NpgsqlConnection connection, string sql, DateOnly start, DateOnly end, CancellationToken ct)
    {
        await using var command = Bind(connection, sql, start, end);
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Create(CultureInfo.InvariantCulture, $"{reader.GetFieldValue<DateOnly>(0):yyyy-MM-dd}|{reader.GetString(1)}|{reader.GetInt64(2)}"));
        }

        return rows;
    }

    private static async Task<string> ExplainAsync(NpgsqlConnection connection, string sql, DateOnly start, DateOnly end, CancellationToken ct)
    {
        await using var command = Bind(connection, "EXPLAIN " + sql, start, end);
        var lines = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            lines.Add(reader.GetString(0));
        }

        return string.Join('\n', lines);
    }

    private static int Arms(string sql) =>
        sql.Split("day >= $8::date + ", StringSplitOptions.None).Length - 1;

    [Fact]
    public void TheDayArms_AreOneRangePerWholeDay_UpToTheBound_AndTheSingleRangeBeyondIt()
    {
        Assert.Equal(62, DarlingDataReader.QueryStoreTopDailyMaxDayArms);
        Assert.Contains(DarlingDataReader.QueryStoreTopDailyDayRangeSql, RangeSql, StringComparison.Ordinal);

        foreach (var days in new[] { 1, 2, 7, DarlingDataReader.QueryStoreTopDailyMaxDayArms })
        {
            var arms = DarlingDataReader.WithDayArms(RangeSql, days);
            Assert.Equal(days, Arms(arms));
            Assert.DoesNotContain(DarlingDataReader.QueryStoreTopDailyDayRangeSql, arms, StringComparison.Ordinal);
            Assert.DoesNotContain("$9", arms, StringComparison.Ordinal);
            Assert.Contains("day >= $8::date + 0 AND day < $8::date + 1", arms, StringComparison.Ordinal);
            Assert.Contains($"day >= $8::date + {days - 1} AND day < $8::date + {days}", arms, StringComparison.Ordinal);
            Assert.Contains("ORDER BY day, database_name, query_id", arms, StringComparison.Ordinal);
        }

        foreach (var days in new[] { int.MinValue, -1, 0, DarlingDataReader.QueryStoreTopDailyMaxDayArms + 1, 365, int.MaxValue })
        {
            Assert.Equal(RangeSql, DarlingDataReader.WithDayArms(RangeSql, days));
        }
    }

    /// <summary>
    /// The arms return the rows of the range: spans of one day at the first, middle and last seeded day, a week at both ends, the bound and
    /// one day past it, the whole table, and spans that begin before the seed or end after it. Every case that overlaps the seed returns rows.
    /// </summary>
    [Theory]
    [InlineData(0, 1)]
    [InlineData(34, 1)]
    [InlineData(69, 1)]
    [InlineData(0, 2)]
    [InlineData(0, 7)]
    [InlineData(63, 7)]
    [InlineData(12, 31)]
    [InlineData(0, 62)]
    [InlineData(7, 62)]
    [InlineData(8, 62)]
    [InlineData(0, 63)]
    [InlineData(5, 63)]
    [InlineData(0, 70)]
    [InlineData(-3, 5)]
    [InlineData(-3, 1)]
    [InlineData(66, 10)]
    [InlineData(70, 4)]
    [InlineData(-10, 3)]
    public async Task TheDayArms_ReturnTheRowsOfTheRange_AtTheEdgesOfTheSpan_AtTheBound_AndPastIt(int startOffset, int days)
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            var start = FirstDay.AddDays(startOffset);
            var end = start.AddDays(days);
            var arms = DarlingDataReader.WithDayArms(RangeSql, days);

            /* Past the bound the statement is the single range, and within it the arms. */
            Assert.Equal(days > DarlingDataReader.QueryStoreTopDailyMaxDayArms ? 0 : days, Arms(arms));

            var expected = await RowsAsync(connection, RangeSql, start, end, ct);
            var actual = await RowsAsync(connection, arms, start, end, ct);

            var seededDays = Math.Max(0, Math.Min(startOffset + days, DaysSeeded) - Math.Max(startOffset, 0));
            Assert.Equal(seededDays * KeysPerDay, expected.Count);
            Assert.True(expected.SequenceEqual(actual, StringComparer.Ordinal),
                $"start {start:yyyy-MM-dd}, {days} days: the arms returned {actual.Count} rows and the range {expected.Count}.");

            /* The span is [start, end): the end day is not read, and the first day is. */
            Assert.DoesNotContain(actual, r => r.StartsWith(end.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), StringComparison.Ordinal));
            if (seededDays > 0)
            {
                var first = start < FirstDay ? FirstDay : start;
                Assert.StartsWith(first.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), actual[0], StringComparison.Ordinal);
            }
        });
    }
}
