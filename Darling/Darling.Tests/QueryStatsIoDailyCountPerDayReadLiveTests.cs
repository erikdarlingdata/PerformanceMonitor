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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it materializes continuous aggregates. */

/// <summary>
/// #11247: the per-day unique-query counts the Daily Summary reads from the plain io daily, in both rollup tiers. A day older than the read boundary with a
/// stored row reads that row, the days from the boundary on are one live range read, and an older day with no stored row is probed. The oracle is a direct
/// <c>count(DISTINCT query_hash)</c> per day from the io daily, for each server.
/// </summary>
public sealed class QueryStatsIoDailyCountPerDayReadLiveTests
{
    private const int ServerA = QueryStatsIoDailyCountLiveTests.ServerOne;
    private const int ServerB = QueryStatsIoDailyCountLiveTests.ServerTwo;
    private const string Sales = "Sales";
    private const string Orders = "Orders";
    private const long WrongStoredCount = 41;
    private const long WrongBoundaryCount = 99;

    /// <summary>Hourly tier: every day of the window reads its direct count, the stored day reads its stored value, and a stored row for one server answers for no other.</summary>
    [Fact]
    public Task TheHourlyTier_ReadsEveryDaysDirectCountPerServer_AndTheStoredValueOfAStoredDay() =>
        AssertPerDayCountsAsync(RetentionTier.Hourly);

    /// <summary>Daily tier: the same days and the same counts, read from the io daily as the relation.</summary>
    [Fact]
    public Task TheDailyTier_ReadsEveryDaysDirectCountPerServer_AndTheStoredValueOfAStoredDay() =>
        AssertPerDayCountsAsync(RetentionTier.Daily);

    private static Task AssertPerDayCountsAsync(RetentionTier tier) =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await SeedAsync(connection, today, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var start = today.AddDays(-20);
            var end = today.AddDays(1);
            var sql = await StatementAsync(source, tier, start, ct);

            /* Stored rows: two older days of the first server (one of them deliberately wrong), one older day of the second server, and a wrong row on the
               boundary day, which the read never takes. The older days 18 and 7 back have no stored row for either server, and 19 back has none for the
               second server, whose neighbour's row does not answer for it. */
            var wrongDay = today.AddDays(-19);
            await InsertStoredAsync(connection, ServerA, today.AddDays(-20), await DirectCountAsync(connection, ServerA, today.AddDays(-20), ct), ct);
            await InsertStoredAsync(connection, ServerA, wrongDay, WrongStoredCount, ct);
            await InsertStoredAsync(connection, ServerB, today.AddDays(-20), await DirectCountAsync(connection, ServerB, today.AddDays(-20), ct), ct);
            await InsertStoredAsync(connection, ServerA, today.AddDays(-6), WrongBoundaryCount, ct);

            foreach (var server in new[] { ServerA, ServerB })
            {
                var read = await ReadCountsAsync(connection, sql, server, start, end, ct);
                var direct = await DirectCountsAsync(connection, server, ct);
                Assert.NotEmpty(direct);

                foreach (var (day, count) in direct)
                {
                    var expected = server == ServerA && day == wrongDay ? WrongStoredCount : count;
                    Assert.True(read.TryGetValue(day, out var actual), $"{tier} tier, server {server}: day {day:yyyy-MM-dd} (today{(day - today).Days}) is missing from the read");
                    Assert.True(expected == actual, $"{tier} tier, server {server}: day {day:yyyy-MM-dd} (today{(day - today).Days}) reads {actual}, expected {expected}");
                }

                Assert.DoesNotContain(read.Keys, d => !direct.ContainsKey(d));
            }
        });

    internal static async Task<string> StatementAsync(NpgsqlDataSource source, RetentionTier tier, DateTime start, CancellationToken ct)
    {
        var coverage = await QueryStatsIoDailyCountLiveTests.SettledCoverageAsync(source, ct);
        return DailySummarySql.RangeSqlFor(tier, coverage, start);
    }

    internal static async Task<Dictionary<DateTime, long>> ReadCountsAsync(
        NpgsqlConnection connection, string sql, int server, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in new object?[]
        {
            server,
            DateTime.SpecifyKind(start, DateTimeKind.Unspecified),
            DateTime.SpecifyKind(end, DateTimeKind.Unspecified),
            DateTime.SpecifyKind(EventWindowFloor.For(start), DateTimeKind.Unspecified),
        })
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value });
        }

        await DailySummaryRunBinder.BindAsync(connection, command, server, start, end, cancellationToken: ct);

        var counts = new Dictionary<DateTime, long>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            counts[reader.GetDateTime(0)] = reader.IsDBNull(3) ? -1L : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture);
        }

        return counts;
    }

    /// <summary>The oracle: each day's distinct non-NULL hashes of one server, counted from the io daily itself, for every day the io daily holds.</summary>
    internal static async Task<Dictionary<DateTime, long>> DirectCountsAsync(NpgsqlConnection connection, int server, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            $"SELECT bucket, count(DISTINCT query_hash) FROM collect.{TimescaleSupport.QueryStatsIoDailyView} WHERE server_id = $1 GROUP BY bucket", connection);
        command.Parameters.AddWithValue(server);
        var counts = new Dictionary<DateTime, long>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            counts[reader.GetDateTime(0)] = reader.GetInt64(1);
        }

        return counts;
    }

    private static async Task<long> DirectCountAsync(NpgsqlConnection connection, int server, DateTime day, CancellationToken ct) =>
        (await DirectCountsAsync(connection, server, ct))[day];

    internal static async Task InsertStoredAsync(NpgsqlConnection connection, int server, DateTime day, long count, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand("INSERT INTO collect.query_stats_io_daily_cnt (server_id, bucket, unique_hashes) VALUES ($1, $2, $3)", connection);
        insert.Parameters.AddWithValue(server);
        insert.Parameters.AddWithValue(DateTime.SpecifyKind(day, DateTimeKind.Unspecified));
        insert.Parameters.AddWithValue((int)count);
        await insert.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Two servers over 20 days back to today. The io daily holds rows on every day for both, with its own hashes on 20, 19, 18, 7, 6 (the boundary day), 5 and
    /// 0 days back, and none on 17 days back, an empty day inside its range. The interval rollups cover every day so the io daily is the relation the read names. The io hourly holds a row on
    /// every day but the empty one, so the hourly tier's own arm adds no count for it.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime today, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerB, "b11247-b", ct);
        for (var back = 20; back >= 0; back--)
        {
            var day = today.AddDays(-back);
            await QueryStatsIoDailyCountLiveTests.SeedMaterializationAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, ServerA, day.AddHours(1), "0xH1", Sales, ct);
            if (back > 0)
            {
                await QueryStatsIoDailyCountLiveTests.SeedMaterializationAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, ServerA, day, "0xH1", Sales, ct);
            }

            if (back != 17)
            {
                await QueryStatsIoDailyCountLiveTests.SeedIoHourlyAsync(connection, ServerA, day.AddHours(1), "0xH1", ct);
            }
        }

        var perDay = new (int Server, int Back, string?[] Hashes)[]
        {
            (ServerA, 20, new[] { "0xH1", "0xH2", "0xH3" }),
            (ServerA, 19, new[] { "0xH1", "0xH2" }),
            (ServerA, 18, new[] { "0xH1", "0xH2", "0xH3", null }),
            (ServerA, 7, new[] { "0xH1", "0xH2" }),
            (ServerA, 6, new[] { "0xH1", "0xH2", "0xH3", "0xH4", "0xH5" }),
            (ServerA, 5, new[] { "0xH1" }),
            (ServerA, 0, new[] { "0xH1", "0xH2" }),
            (ServerB, 20, new[] { "0xH1" }),
            (ServerB, 19, new[] { "0xH1", "0xH2", "0xH3", "0xH4" }),
            (ServerB, 18, new[] { "0xH2", "0xH3" }),
            (ServerB, 7, new[] { "0xH5" }),
            (ServerB, 6, new[] { "0xH1", "0xH2" }),
            (ServerB, 5, new[] { "0xH1", "0xH2", "0xH3" }),
            (ServerB, 0, new[] { "0xH4" }),
        };
        foreach (var (server, back, hashes) in perDay)
        {
            foreach (var hash in hashes)
            {
                await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, server, today.AddDays(-back), hash, Sales, ct);
            }
        }

        /* Today is not over, so the hourly tier counts it from the io hourly. */
        await QueryStatsIoDailyCountLiveTests.SeedIoHourlyAsync(connection, ServerA, today.AddHours(1), "0xH2", ct);
        await QueryStatsIoDailyCountLiveTests.SeedIoHourlyAsync(connection, ServerB, today.AddHours(1), "0xH4", ct);

        /* Every other day but the empty one holds one hash for both servers, so the io daily alone answers each day the read returns. */
        var listed = perDay.Select(p => p.Back).Append(17).ToHashSet();
        for (var back = 1; back < 20; back++)
        {
            if (listed.Contains(back))
            {
                continue;
            }

            foreach (var server in new[] { ServerA, ServerB })
            {
                await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, server, today.AddDays(-back), "0xH1", Sales, ct);
            }
        }

        /* One hash in two databases on the same day is one distinct hash. */
        await QueryStatsIoDailyCountLiveTests.SeedIoDailyAsync(connection, ServerA, today.AddDays(-18), "0xH1", Orders, ct);
    }
}
