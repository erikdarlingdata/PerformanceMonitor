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
using PerformanceMonitor.Darling.Storage;
using Xunit;
using IoStore = Darling.Tests.QueryStatsIoDailyCountLiveTests;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it materializes continuous aggregates. */

/// <summary>#13613: the writer of the stored top query lists (<see cref="QueryStatsTopLists"/>), over seeded io rollups.</summary>
public sealed class QueryStatsTopListsLiveTests
{
    private const string IoDaily = TimescaleSupport.QueryStatsIoDailyView;
    private const string IoHourly = TimescaleSupport.QueryStatsIoHourlyView;

    private sealed record StoredList(bool SoFar, DateTime Bucket, DateTime ThroughAt, decimal WorkerCut, decimal ElapsedCut, decimal ExecutionCut, int Pairs);

    private sealed record Pair(string Database, string Hash, decimal Worker, decimal Elapsed, decimal Executions);

    /// <summary>2,500 pairs on two servers, each measure in its own order: the list is the union of the three top 1,000s with the sums of both servers. The
    /// pair with a NULL hash has more worker time than the first pair left out, so it is that cut and not a listed pair.</summary>
    [Fact]
    public Task ADaysList_HoldsTheTopPairsOfEachMeasure_WithExactSumsOverEveryServer_AndTheFirstLeftOutValueAsCut() =>
        IoStore.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            const int pairs = 2500;
            var day = today.AddDays(-1);
            await IoStore.SeedIoHourlyAsync(connection, IoStore.ServerOne, day, "0xH", ct);
            await IoStore.SeedIoDailyAsync(connection, IoStore.ServerOne, day, null, "Sales", ct);
            var materialization = await MaterializationAsync(connection, IoDaily, ct);
            await ExecuteAsync(connection, $@"
INSERT INTO {materialization}
SELECT r.*
FROM {materialization} AS m
CROSS JOIN generate_series(1, {pairs}) AS n
CROSS JOIN (VALUES ({IoStore.ServerOne}, 1, 1, 1), ({IoStore.ServerTwo}, 2, 3, 4)) AS s (id, w, e, x)
CROSS JOIN LATERAL jsonb_populate_record(m, jsonb_build_object(
    'server_id', s.id, 'query_hash', 'h' || n, 'worker_time_sum', n * s.w,
    'elapsed_time_sum', ({pairs} + 1 - n) * s.e, 'execution_count_sum', (n * 7919 % ({pairs} + 1)) * s.x)) AS r;
UPDATE {materialization} SET worker_time_sum = 5000 WHERE query_hash IS NULL;", ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await SettleAsync(source, connection, today, today, ct);
            var result = await QueryStatsTopLists.RunTickAsync(source, today.AddHours(5), full: true, null, ct);
            Assert.Equal(new QueryStatsTopLists.TickResult(1, 1, 0, 0, false), result);

            var all = Enumerable.Range(1, pairs)
                .Select(n => new Pair("Sales", "h" + n, n * 3m, (pairs + 1 - n) * 4m, (n * 7919 % (pairs + 1)) * 5m))
                .ToList();
            const int top = QueryStatsTopLists.PairsPerMeasure;
            var expected = all.OrderByDescending(p => p.Worker).Take(top)
                .Union(all.OrderByDescending(p => p.Elapsed).Take(top))
                .Union(all.OrderByDescending(p => p.Executions).Take(top))
                .OrderBy(p => p.Hash, StringComparer.Ordinal)
                .ToList();
            Assert.True(expected.Count is > top and < pairs, $"The seed lists {expected.Count} pairs.");

            var list = Assert.Single(await ReadListsAsync(connection, ct));
            Assert.Equal(new StoredList(false, day, today, 5000m, (pairs - top) * 4m, (pairs - top) * 5m, expected.Count), list);
            Assert.Equal(expected, await ReadPairsAsync(connection, false, day, ct));
        });

    /// <summary>The list of today so far ends where the io hourly ends, and the next hour's list takes its place.</summary>
    [Fact]
    public Task TheSoFarList_CoversTheHoursPastTheDaily_AndIsReplacedWhenTheHourlyMovesOn() =>
        IoStore.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await IoStore.SeedIoDailyAsync(connection, IoStore.ServerOne, today.AddDays(-1), "0xH", "Sales", ct);
            for (var hour = -1; hour < 4; hour++)
            {
                await IoStore.SeedIoHourlyAsync(connection, IoStore.ServerOne, today.AddHours(hour), "0xH", ct);
            }

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            foreach (var (hours, now, built) in new[] { (2, new TimeSpan(2, 5, 0), 2), (3, new TimeSpan(3, 30, 0), 1) })
            {
                await SettleAsync(source, connection, today, today.AddHours(hours), ct);
                var result = await QueryStatsTopLists.RunTickAsync(source, today + now, full: false, null, ct);
                Assert.Equal(new QueryStatsTopLists.TickResult(built, built, 0, 0, false), result);

                var list = Assert.Single(await ReadListsAsync(connection, ct), l => l.SoFar);
                Assert.Equal(new StoredList(true, today, today.AddHours(hours), 0m, 0m, 0m, 1), list);
                Assert.Equal(new Pair("Sales", "0xH", hours, hours, hours), Assert.Single(await ReadPairsAsync(connection, true, today, ct)));
            }
        });

    /// <summary>A manual refresh of the io daily deletes the lists of its days and the next full tick stores the new sums. One of the io hourly deletes the list
    /// of today so far.</summary>
    [Fact]
    public Task AManualRefresh_DeletesTheListsOfItsRange_AndTheNextFullTickBuildsThemAgain() =>
        IoStore.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var day = today.AddDays(-3);
            var now = today.AddHours(5);
            foreach (var hour in new[] { day.AddDays(-1), day, day.AddHours(3), today })
            {
                await IoStore.SeedIoHourlyAsync(connection, IoStore.ServerOne, hour, "0xH", ct);
            }

            await IoStore.RepairAsync(connection, day, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await SettleAsync(source, connection, today, today.AddHours(4), ct);
            await QueryStatsTopLists.RunTickAsync(source, now, full: true, null, ct);
            Assert.Equal(2m, Assert.Single(await ReadPairsAsync(connection, false, day, ct)).Executions);

            await IoStore.SeedIoHourlyAsync(connection, IoStore.ServerOne, day.AddHours(5), "0xH", ct);
            await IoStore.RepairAsync(connection, day, ct);
            var afterDaily = await ReadListsAsync(connection, ct);
            Assert.DoesNotContain(afterDaily, l => l.Bucket == day);
            Assert.Contains(afterDaily, l => l.SoFar);
            Assert.Empty(await ReadPairsAsync(connection, false, day, ct));

            await SettleAsync(source, connection, today, today.AddHours(4), ct);
            var result = await QueryStatsTopLists.RunTickAsync(source, now, full: true, null, ct);
            Assert.Equal(new QueryStatsTopLists.TickResult(1, 1, 0, 0, false), result);
            Assert.Equal(3m, Assert.Single(await ReadPairsAsync(connection, false, day, ct)).Executions);

            await RollupBackfill.RepairAsync(connection, IoHourly, today, today.AddDays(1), new RefreshDisclosure(_ => { }), ct);
            var afterHourly = await ReadListsAsync(connection, ct);
            Assert.DoesNotContain(afterHourly, l => l.SoFar);
            Assert.Contains(afterHourly, l => l.Bucket == day);
        });

    /// <summary>An hour that arrives after the refresh opens its day again: the day's list goes, none is built while the io daily has the day to rebuild, and
    /// the next tick after an operator's plain refresh stores the new sums.</summary>
    [Fact]
    public Task ADayTheDailyHasToRebuild_HasNoList_UntilAnyRefreshHasBuiltIt() =>
        IoStore.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var day = today.AddDays(-12);
            var now = today.AddHours(5);
            foreach (var hour in new[] { day.AddDays(-1), day, today })
            {
                await IoStore.SeedIoHourlyAsync(connection, IoStore.ServerOne, hour, "0xH", ct);
            }

            await IoStore.RepairAsync(connection, day, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await SettleAsync(source, connection, today, today.AddHours(4), ct);
            await QueryStatsTopLists.RunTickAsync(source, now, full: true, null, ct);
            Assert.Equal(1m, Assert.Single(await ReadPairsAsync(connection, false, day, ct)).Executions);

            await IoStore.SeedIoHourlyAsync(connection, IoStore.ServerOne, day.AddHours(5), "0xH", ct);
            await QueryStatsTopLists.RunTickAsync(source, now, full: true, null, ct);
            Assert.DoesNotContain(await ReadListsAsync(connection, ct), l => l.Bucket == day);
            Assert.Empty(await ReadPairsAsync(connection, false, day, ct));

            await IoStore.RefreshWithoutTheHookAsync(connection, day, day.AddDays(1), ct);
            await QueryStatsTopLists.RunTickAsync(source, now, full: true, null, ct);
            Assert.Equal(2m, Assert.Single(await ReadPairsAsync(connection, false, day, ct)).Executions);
        });

    /// <summary>A day that changed with nothing left in the log to show it: the hourly build of today so far builds the list with the oldest build again.</summary>
    [Fact]
    public Task TheHourlyTick_AlsoBuildsTheOldestListAgain() =>
        IoStore.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var day = today.AddDays(-12);
            var now = today.AddHours(5);
            foreach (var hour in new[] { day.AddDays(-1), day, today })
            {
                await IoStore.SeedIoHourlyAsync(connection, IoStore.ServerOne, hour, "0xH", ct);
            }

            await IoStore.RepairAsync(connection, day, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await SettleAsync(source, connection, today, today.AddHours(4), ct);
            for (var tick = 0; tick < 10; tick++)
            {
                await QueryStatsTopLists.RunTickAsync(source, now, full: true, null, ct);
            }

            await IoStore.SeedIoHourlyAsync(connection, IoStore.ServerOne, day.AddHours(5), "0xH", ct);
            await IoStore.RefreshWithoutTheHookAsync(connection, day, day.AddDays(1), ct);
            await ExecuteAsync(connection, $"UPDATE collect.{QueryStatsTopLists.ListTable} SET built_at = DATE '{today:yyyy-MM-dd}' - 3 WHERE bucket = DATE '{day:yyyy-MM-dd}'", ct);
            await SettleAsync(source, connection, today, today.AddHours(5), ct);

            Assert.Equal(new QueryStatsTopLists.TickResult(2, 2, 0, 0, false), await QueryStatsTopLists.RunTickAsync(source, now.AddMinutes(30), full: false, null, ct));
            Assert.Equal(2m, Assert.Single(await ReadPairsAsync(connection, false, day, ct)).Executions);

            await SettleAsync(source, connection, today, today.AddHours(6), ct);
            Assert.Equal(new QueryStatsTopLists.TickResult(1, 1, 0, 0, false), await QueryStatsTopLists.RunTickAsync(source, now.AddMinutes(90), full: false, null, ct));
        });

    /// <summary>Five days without a list: the first tick builds the newest and two older ones and deletes a list past its keep time, and the next builds the
    /// rest.</summary>
    [Fact]
    public Task MissingOlderDays_AreBuiltAFewPerTick_AndAListPastItsKeepTimeIsDeleted() =>
        IoStore.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            await IoStore.SeedIoHourlyAsync(connection, IoStore.ServerOne, today.AddHours(-1), "0xH", ct);
            for (var back = 1; back <= 5; back++)
            {
                await IoStore.SeedIoDailyAsync(connection, IoStore.ServerOne, today.AddDays(-back), "0xH", "Sales", ct);
            }

            await ExecuteAsync(connection, $@"
INSERT INTO collect.{QueryStatsTopLists.ListTable} (so_far, bucket, through_at, worker_time_cut, elapsed_time_cut, execution_count_cut, pairs, built_at)
SELECT false, d, d + interval '1 day', 0, 0, 0, 1, d + interval '6 days' FROM (SELECT DATE '{today:yyyy-MM-dd}' - {QueryStatsTopLists.KeepDays + 1} + time '00:00' AS d) AS old;
INSERT INTO collect.{QueryStatsTopLists.PairTable} (so_far, bucket, database_name, query_hash, worker_time_sum, elapsed_time_sum, execution_count_sum)
SELECT false, bucket, 'Sales', '0xOld', 1, 1, 1 FROM collect.{QueryStatsTopLists.ListTable};", ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await SettleAsync(source, connection, today, today, ct);
            var now = today.AddHours(5);

            Assert.Equal(new QueryStatsTopLists.TickResult(5, 3, 2, 0, false), await QueryStatsTopLists.RunTickAsync(source, now, full: true, null, ct));
            Assert.Equal([-3, -2, -1], (await ReadListsAsync(connection, ct)).Select(l => (l.Bucket - today).Days).Order());
            Assert.Empty(await ReadPairsAsync(connection, false, today.AddDays(-QueryStatsTopLists.KeepDays - 1), ct));

            Assert.Equal(new QueryStatsTopLists.TickResult(2, 2, 0, 0, false), await QueryStatsTopLists.RunTickAsync(source, now, full: true, null, ct));
            Assert.Equal([-5, -4, -3, -2, -1], (await ReadListsAsync(connection, ct)).Select(l => (l.Bucket - today).Days).Order());
        });

    /// <summary>Moves both rollups' watermarks, which the seeds leave alone, and settles the io daily's invalidation log.</summary>
    private static async Task SettleAsync(NpgsqlDataSource source, NpgsqlConnection connection, DateTime dailyEnd, DateTime hourlyEnd, CancellationToken ct)
    {
        foreach (var (view, end) in new[] { (IoDaily, dailyEnd), (IoHourly, hourlyEnd) })
        {
            await using var move = new NpgsqlCommand(@"
UPDATE _timescaledb_catalog.continuous_aggs_watermark AS w
SET watermark = _timescaledb_functions.to_unix_microseconds($2::timestamp AT TIME ZONE 'UTC')
FROM _timescaledb_catalog.continuous_agg AS ca
WHERE ca.user_view_name = $1 AND w.mat_hypertable_id = ca.mat_hypertable_id", connection);
            move.Parameters.AddWithValue(view);
            move.Parameters.AddWithValue(end);
            Assert.Equal(1, await move.ExecuteNonQueryAsync(ct));
        }

        var coverage = await IoStore.SettledCoverageAsync(source, ct);
        Assert.Equal(dailyEnd, coverage.WholeThrough(IoDaily));
        Assert.Equal(hourlyEnd, coverage.WholeThrough(IoHourly));
    }

    private static async Task<string> MaterializationAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var resolved = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(resolved);
        return $"\"{resolved.Value.Schema}\".\"{resolved.Value.Name}\"";
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<List<StoredList>> ReadListsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT so_far, bucket, through_at, worker_time_cut, elapsed_time_cut, execution_count_cut, pairs FROM collect.query_stats_top_list ORDER BY so_far, bucket", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var lists = new List<StoredList>();
        while (await reader.ReadAsync(ct))
        {
            lists.Add(new StoredList(
                reader.GetBoolean(0), reader.GetDateTime(1), reader.GetDateTime(2),
                reader.GetDecimal(3), reader.GetDecimal(4), reader.GetDecimal(5), reader.GetInt32(6)));
        }

        return lists;
    }

    private static async Task<List<Pair>> ReadPairsAsync(NpgsqlConnection connection, bool soFar, DateTime bucket, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
SELECT database_name, query_hash, worker_time_sum, elapsed_time_sum, execution_count_sum
FROM collect.query_stats_top_pair WHERE so_far = $1 AND bucket = $2", connection);
        command.Parameters.AddWithValue(soFar);
        command.Parameters.AddWithValue(bucket);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var pairs = new List<Pair>();
        while (await reader.ReadAsync(ct))
        {
            pairs.Add(new Pair(reader.GetString(0), reader.GetString(1), reader.GetDecimal(2), reader.GetDecimal(3), reader.GetDecimal(4)));
        }

        return pairs.OrderBy(p => p.Hash, StringComparer.Ordinal).ToList();
    }
}
