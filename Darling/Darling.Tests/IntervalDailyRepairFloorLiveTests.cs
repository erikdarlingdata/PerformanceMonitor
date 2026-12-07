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

/// <summary>
/// #10684, end to end on a scratch store: the Query Store interval hourly keeps 7 days and the interval daily built from it keeps 12,
/// so the days between exist only in the interval daily. A forced refresh over a range whose source holds no row deletes what the
/// aggregate holds there, so a forced repair (the backfill commands and the hole repair run one) must not start below the first day
/// the source holds whole. The day-grain daily reads the interval daily and has no retention, so the same holds for it. Each test
/// seeds eleven days, refreshes the whole chain, then drops the source's old days the way retention does, and compares the rows of
/// every day (count plus a hash of the row text) before and after the repair.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here goes through
   ScratchPostgres.CreateAsync, which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then
   works entirely inside it. It never touches the shared database's tables, so it cannot race the live
   collection, and serializing it would be pure slowdown. Leave it out; this comment is here so the next sweep
   does not "fix" it. */
public sealed class IntervalDailyRepairFloorLiveTests
{
    private const int ServerId = -1068401;
    private const string ServerName = "interval-daily-floor";
    private const int Days = 11;

    /// <summary>Fixed anchor day (never wall clock), so the tests pass at any hour.</summary>
    private static readonly DateTime D0 = new(2026, 3, 2, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly string Hourly = TimescaleSupport.QueryStoreStatsIntervalHourlyView;
    private static readonly string Parent = TimescaleSupport.QueryStoreStatsIntervalDailyView;
    private static readonly string Child = TimescaleSupport.QueryStoreStatsDayGrainDailyView;
    private static readonly string CorrectedHourly = TimescaleSupport.QueryStoreStatsCorrectedHourlyView;
    private static readonly string CorrectedDaily = TimescaleSupport.QueryStoreStatsCorrectedDailyView;

    /// <summary>What <see cref="ChangeRawRowAsync"/> adds to one raw row's execution count.</summary>
    private const long ChangedBy = 4987;

    /// <summary>The scratch database's connection string, for a test that needs a second session.</summary>
    private static readonly System.Threading.AsyncLocal<string?> ScratchConnectionString = new();

    /// <summary>The source's oldest day starts at midnight: the hourly holds days D0+5 on, the interval daily also holds D0 to D0+4.</summary>
    private static readonly DateTime WholeEdge = D0.AddDays(5);

    /// <summary>The source's oldest day starts mid-day: the hourly holds D0+5 from 10:00 on, the interval daily holds D0+5 whole.</summary>
    private static readonly DateTime PartialEdge = D0.AddDays(5).AddHours(10);

    /// <summary>(a) A forced repair of one day the interval hourly no longer holds leaves that day as it was, and so does a repair over
    /// the whole range, the way the backfill command runs it.</summary>
    [Fact]
    public async Task ForcedRepair_OverDaysTheHourlyNoLongerHolds_LeavesTheIntervalDailyAsItWas()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Parent, ct);
            Assert.Equal(Days, before.Count);

            await RollupBackfill.RepairAsync(connection, Parent, D0.AddDays(2), D0.AddDays(3), Silent(), ct);
            AssertSame(before, await SnapshotAsync(connection, Parent, ct), "a repair over one day the hourly no longer holds");

            await RollupBackfill.RepairAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), ct);
            AssertSame(before, await SnapshotAsync(connection, Parent, ct), "a repair over the whole range");
        });
    }

    /// <summary>(b) The hourly's oldest day starts mid-day and the interval daily holds that day whole: a forced repair over it keeps it.</summary>
    [Fact]
    public async Task ForcedRepair_OverAPartialHourlyDay_KeepsTheWholeDayTheIntervalDailyHolds()
    {
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Parent, ct);

            await RollupBackfill.RepairAsync(connection, Parent, D0.AddDays(5), D0.AddDays(6), Silent(), ct);
            AssertSame(before, await SnapshotAsync(connection, Parent, ct), "a repair over the partial day");

            await RollupBackfill.RepairAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), ct);
            AssertSame(before, await SnapshotAsync(connection, Parent, ct), "a repair over the whole range");
        });
    }

    /// <summary>The floor skips a partial day only when the interval daily holds a row for it: a day it holds none for is still built from
    /// the hours the source has, so the aggregate does not stay short of its source.</summary>
    [Fact]
    public async Task ForcedRepair_OverAPartialHourlyDay_BuildsADayTheIntervalDailyHoldsNoRowFor()
    {
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Parent, ct);
            Assert.False(before.ContainsKey(D0.AddDays(5)));

            await RollupBackfill.RepairAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), ct);

            var after = await SnapshotAsync(connection, Parent, ct);
            var rebuilt = after.Where(day => day.Key != D0.AddDays(5)).ToDictionary(day => day.Key, day => day.Value);
            AssertSame(before, rebuilt, "a repair that builds the day the aggregate lacked");
            Assert.Equal(28L, after[D0.AddDays(5)].Rows);   // hours 10 to 23, two queries an hour
        }, parentWithoutDay: D0.AddDays(5));
    }

    /// <summary>A source that holds no row at all runs no refresh over the days the interval daily holds.</summary>
    [Fact]
    public async Task ForcedRepair_WhenTheHourlyHoldsNoRow_LeavesTheIntervalDailyAndTheDayGrainDaily()
    {
        await RunAsync(D0.AddDays(Days), async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Parent, ct);
            var childBefore = await SnapshotAsync(connection, Child, ct);
            Assert.Equal(Days, before.Count);

            await RollupBackfill.RepairAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), ct);
            AssertSame(before, await SnapshotAsync(connection, Parent, ct), "a repair with an empty source");
            AssertSame(childBefore, await SnapshotAsync(connection, Child, ct), "the day-grain daily");
        });
    }

    /// <summary>(d) After a repair of the interval daily, a forced refresh of the day-grain daily over the same days keeps them.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_AfterTheIntervalDailyRepair_KeepsEveryDay()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var childBefore = await SnapshotAsync(connection, Child, ct);
            Assert.Equal(Days, childBefore.Count);

            await RollupBackfill.RepairAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), ct);
            await RollupBackfill.RepairAsync(connection, Child, D0, D0.AddDays(Days), Silent(), ct);
            AssertSame(childBefore, await SnapshotAsync(connection, Child, ct), "the day-grain daily after both repairs");
        });
    }

    /// <summary>(d, retention) The interval daily's own retention drops its oldest days and the day-grain daily keeps them: a forced
    /// refresh of the day-grain daily over those days must not empty them.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_OverDaysTheIntervalDailyNoLongerHolds_KeepsThem()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            await DropChunksAsync(connection, Parent, D0.AddDays(2), ct);
            var oldest = await OldestAsync(connection, Parent, ct);
            Assert.True(oldest is DateTime held && held > D0 && held <= D0.AddDays(3), $"the interval daily's retention left its oldest row at {oldest:o}");

            var childBefore = await SnapshotAsync(connection, Child, ct);
            Assert.Equal(Days, childBefore.Count);

            await RollupBackfill.RepairAsync(connection, Child, D0, D0.AddDays(Days), Silent(), ct);
            AssertSame(childBefore, await SnapshotAsync(connection, Child, ct), "the day-grain daily over days its source no longer holds");
        }, oneDayParentChunks: true);
    }

    /// <summary>#10720 item 2: with no interval daily row for the hourly's partial first day D, the interval daily repair builds D from the
    /// hours the hourly still holds. The day-grain daily already holds D whole, and a forced repair of it must not read the partial D as
    /// whole: the range is split around D and the other days are rebuilt as before.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_OverAPartialDayTheIntervalDailyBuilt_KeepsTheDayItHolds()
    {
        var day = D0.AddDays(5);
        await RunAsync(PartialEdge, async (connection, ct) =>
        {
            var childBefore = await SnapshotAsync(connection, Child, ct);
            Assert.True(childBefore.ContainsKey(day));
            Assert.False((await SnapshotAsync(connection, Parent, ct)).ContainsKey(day));

            await RollupBackfill.RepairAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), ct);
            Assert.Equal(28L, (await SnapshotAsync(connection, Parent, ct))[day].Rows);   // the partial day, hours 10 to 23

            await RollupBackfill.RepairAsync(connection, Child, D0, D0.AddDays(Days), Silent(), ct);
            AssertSame(childBefore, await SnapshotAsync(connection, Child, ct), "a repair of the day-grain daily over the partial day");
        }, dropParentDayAfterChild: day);
    }

    /// <summary>#10720 item 3: the corrected hourly keeps 90 days and reads the 7-day interval hourly, so a forced repair over the days the
    /// interval hourly no longer holds must not empty them.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheCorrectedHourly_OverDaysTheIntervalHourlyNoLongerHolds_KeepsThem()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, CorrectedHourly, ct);
            Assert.Equal(Days, before.Count);

            await RollupBackfill.RepairAsync(connection, CorrectedHourly, D0, D0.AddDays(Days), Silent(), ct);
            AssertSame(before, await SnapshotAsync(connection, CorrectedHourly, ct), "a repair of the corrected hourly over the whole range");
        });
    }

    /// <summary>#10720 item 3: a corrected daily with no copy marker has no floor of its own, and keeps the days its 7-day source lost.</summary>
    [Fact]
    public async Task ForcedRepair_OfAnUnmarkedCorrectedDaily_OverDaysTheIntervalHourlyNoLongerHolds_KeepsThem()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            Assert.Null(await TimescaleSupport.ReadQueryStoreDailyCopyMarkerAsync(connection, ct));
            var before = await SnapshotAsync(connection, CorrectedDaily, ct);
            Assert.Equal(Days, before.Count);

            await RollupBackfill.RepairAsync(connection, CorrectedDaily, D0, D0.AddDays(Days), Silent(), ct);
            AssertSame(before, await SnapshotAsync(connection, CorrectedDaily, ct), "a repair of the corrected daily over the whole range");
        });
    }

    /// <summary>#10720 item 7: the clamp must not skip the days above the floor. One raw row on a day the hourly holds changes, and a forced
    /// repair of the hourly and the interval daily puts the new value in the interval daily for that day while every day below the floor
    /// stays as it was.</summary>
    [Fact]
    public async Task ForcedRepair_OverTheDaysAboveTheFloor_RebuildsThemFromTheChangedSource()
    {
        var day = D0.AddDays(7);
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Parent, ct);
            var sumBefore = await SumExecutionCountAsync(connection, Parent, day, ct);
            await ChangeRawRowAsync(connection, day, ct);

            await RollupBackfill.RepairAsync(connection, Hourly, day, day.AddDays(1), Silent(), ct);
            await RollupBackfill.RepairAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), ct);

            Assert.Equal(sumBefore + ChangedBy, await SumExecutionCountAsync(connection, Parent, day, ct));
            var after = await SnapshotAsync(connection, Parent, ct);
            AssertSame(before.Where(d => d.Key != day).ToDictionary(d => d.Key, d => d.Value),
                after.Where(d => d.Key != day).ToDictionary(d => d.Key, d => d.Value), "the days other than the changed day");
        });
    }

    /// <summary>#10720 item 7: the day-grain daily's floor is not always the end of time. After the interval daily takes the changed value
    /// for a day above its floor, a forced repair of the day-grain daily over the whole range puts that value in it.</summary>
    [Fact]
    public async Task ForcedRepair_OfTheDayGrainDaily_OverTheDaysAboveTheFloor_RebuildsThemFromTheChangedSource()
    {
        var day = D0.AddDays(7);
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Child, ct);
            await ChangeRawRowAsync(connection, day, ct);
            await RollupBackfill.RepairAsync(connection, Hourly, day, day.AddDays(1), Silent(), ct);
            await RollupBackfill.RepairAsync(connection, Parent, D0, D0.AddDays(Days), Silent(), ct);

            await RollupBackfill.RepairAsync(connection, Child, D0, D0.AddDays(Days), Silent(), ct);

            var after = await SnapshotAsync(connection, Child, ct);
            Assert.NotEqual(before[day], after[day]);
            AssertSame(before.Where(d => d.Key != day).ToDictionary(d => d.Key, d => d.Value),
                after.Where(d => d.Key != day).ToDictionary(d => d.Key, d => d.Value), "the days other than the changed day");
        });
    }

    /// <summary>#10720 item 7: a forced repair of the interval daily waits out a concurrent refresh of it (its materialization is locked and
    /// the session gives up a lock wait at once, so the first attempt answers 55P03). During the wait the interval hourly's retention
    /// drops three more days and the lock is released. The retry reads the floor again, so the days the retention dropped keep the rows the
    /// interval daily holds. A retry on the floor read before the wait would refresh them from an empty source.</summary>
    [Fact]
    public async Task ForcedRepair_RetriedAfterAConcurrentRefresh_ReadsTheFloorAgain()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            var before = await SnapshotAsync(connection, Parent, ct);
            var relation = await ResolveAsync(connection, Parent, ct);

            await using var other = new NpgsqlConnection(ScratchConnectionString.Value);
            await other.OpenAsync(ct);
            var hold = await other.BeginTransactionAsync(ct);
            await using (var lockParent = new NpgsqlCommand($"LOCK TABLE {relation} IN ACCESS EXCLUSIVE MODE", other, hold))
            {
                await lockParent.ExecuteNonQueryAsync(ct);
            }

            await using (var timeout = new NpgsqlCommand("SET lock_timeout = '100ms'", connection))
            {
                await timeout.ExecuteNonQueryAsync(ct);
            }

            var waits = 0;
            await RollupBackfill.RunSliceAsync(
                connection, Parent, D0, D0.AddDays(Days), Silent(), ct, concurrentRefreshAttempts: 3, force: true,
                concurrentWait: _ =>
                {
                    waits++;
                    if (waits > 1)
                    {
                        return;
                    }

                    hold.Rollback();
                    RetainFromAsync(other, WholeEdge.AddDays(3), ct).GetAwaiter().GetResult();
                });
            Assert.Equal(1, waits);
            Assert.Equal(WholeEdge.AddDays(3), await OldestAsync(connection, Hourly, ct));

            AssertSame(before, await SnapshotAsync(connection, Parent, ct), "a retry after a concurrent refresh and a retention drop");
        });
    }

    /// <summary>#10720 item 7, the marked corrected daily: its floor is the copy marker's, raised to the interval hourly's oldest day
    /// (#10626). The first attempt answers 55P03, retention drops three more days of the interval hourly during the wait, and the retry
    /// reads the marker's floor again, so those days keep the rows the corrected daily holds. A retry on the floor read before the
    /// wait would refresh them from an empty source.</summary>
    [Fact]
    public async Task ForcedRepair_OfAMarkedCorrectedDaily_RetriedAfterAConcurrentRefresh_ReadsTheFloorAgain()
    {
        await RunAsync(WholeEdge, async (connection, ct) =>
        {
            await LegacyQueryStoreHourlyFreezeTests.WriteMarkerAsync(
                connection, new QueryStoreDailyCopyMarker(D0, D0, D0, QueryStoreDailyCopyMarker.Done), ct);
            Assert.NotNull(await TimescaleSupport.ReadQueryStoreDailyCopyMarkerAsync(connection, ct));
            var before = await SnapshotAsync(connection, CorrectedDaily, ct);
            Assert.Equal(Days, before.Count);
            var relation = await ResolveAsync(connection, CorrectedDaily, ct);

            await using var other = new NpgsqlConnection(ScratchConnectionString.Value);
            await other.OpenAsync(ct);
            var hold = await other.BeginTransactionAsync(ct);
            await using (var lockDaily = new NpgsqlCommand($"LOCK TABLE {relation} IN ACCESS EXCLUSIVE MODE", other, hold))
            {
                await lockDaily.ExecuteNonQueryAsync(ct);
            }

            await using (var timeout = new NpgsqlCommand("SET lock_timeout = '100ms'", connection))
            {
                await timeout.ExecuteNonQueryAsync(ct);
            }

            var waits = 0;
            await RollupBackfill.RunSliceAsync(
                connection, CorrectedDaily, D0, D0.AddDays(Days), Silent(), ct, concurrentRefreshAttempts: 3, force: true,
                concurrentWait: _ =>
                {
                    waits++;
                    if (waits > 1)
                    {
                        return;
                    }

                    hold.Rollback();
                    RetainFromAsync(other, WholeEdge.AddDays(3), ct).GetAwaiter().GetResult();
                });
            Assert.Equal(1, waits);
            Assert.Equal(WholeEdge.AddDays(3), await OldestAsync(connection, Hourly, ct));

            AssertSame(before, await SnapshotAsync(connection, CorrectedDaily, ct), "a retry of a marked corrected daily after a retention drop");
        });
    }

    private static RefreshDisclosure Silent() => new(message => Assert.Fail($"the refresh degraded unexpectedly: {message}"));

    private static void AssertSame(IReadOnlyDictionary<DateTime, (long Rows, string Hash)> before, IReadOnlyDictionary<DateTime, (long Rows, string Hash)> after, string what)
    {
        var diffs = before.Keys.Union(after.Keys).OrderBy(d => d)
            .Where(d => !before.TryGetValue(d, out var b) || !after.TryGetValue(d, out var a) || b != a)
            .Select(d => $"{d:yyyy-MM-dd} {(before.TryGetValue(d, out var b) ? b.Rows.ToString(CultureInfo.InvariantCulture) : "none")} -> {(after.TryGetValue(d, out var a) ? a.Rows.ToString(CultureInfo.InvariantCulture) : "none")} rows")
            .ToArray();
        Assert.True(diffs.Length == 0, $"{what} changed the days: {string.Join(", ", diffs)}");
    }

    /// <summary>Seeds eleven whole days, refreshes the chain, drops the interval hourly's days below <paramref name="sourceEdge"/> the way
    /// retention does (its chunks, and the rows a chunk's width leaves), and hands the body a store whose interval daily holds days its
    /// source does not.</summary>
    private static async Task RunAsync(DateTime sourceEdge, Func<NpgsqlConnection, CancellationToken, Task> body,
        bool oneDayParentChunks = false, DateTime? parentWithoutDay = null, DateTime? dropParentDayAfterChild = null)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10684 tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        ScratchConnectionString.Value = scratch.ConnectionString;
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #10684 tests need TimescaleDB.");

            /* The interval daily's materialization is wider than a day, and retention drops whole chunks only. One-day chunks let a
               test drop the interval daily's oldest days the way its own retention does. */
            if (oneDayParentChunks)
            {
                await using var narrow = new NpgsqlCommand(
                    $"SELECT set_chunk_time_interval('{await ResolveAsync(connection, Parent, ct)}'::regclass, INTERVAL '1 day')", connection);
                await narrow.ExecuteScalarAsync(ct);
            }

            for (var i = 0; i < Days; i++)
            {
                await InsertDayAsync(connection, D0.AddDays(i), ct);
            }

            await RefreshAsync(connection, Hourly, D0, D0.AddDays(Days), ct);
            await RefreshAsync(connection, CorrectedHourly, D0, D0.AddDays(Days), ct);
            await RefreshAsync(connection, CorrectedDaily, D0, D0.AddDays(Days), ct);
            if (parentWithoutDay is DateTime without)
            {
                await RefreshAsync(connection, Parent, D0, without, ct);
                await RefreshAsync(connection, Parent, without.AddDays(1), D0.AddDays(Days), ct);
            }
            else
            {
                await RefreshAsync(connection, Parent, D0, D0.AddDays(Days), ct);
            }

            await RefreshAsync(connection, Child, D0, D0.AddDays(Days), ct);
            if (dropParentDayAfterChild is DateTime parentDay)
            {
                /* The interval daily holds no row for the day while the day-grain daily built from it still does. */
                await using var remove = new NpgsqlCommand($"DELETE FROM {await ResolveAsync(connection, Parent, ct)} WHERE bucket = $1", connection);
                remove.Parameters.AddWithValue(parentDay);
                await remove.ExecuteNonQueryAsync(ct);
            }

            await RetainFromAsync(connection, sourceEdge, ct);

            Assert.Equal(sourceEdge >= D0.AddDays(Days) ? null : sourceEdge, await OldestAsync(connection, Hourly, ct));

            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Retention: the chunks below the edge go from raw and from the hourly (drop_chunks on a continuous aggregate takes its
    /// materialization), and the daily keeps what it built. A chunk that straddles the edge keeps its rows, so what is left of
    /// raw below the edge is deleted and the hourly refreshed over it: the hourly then holds nothing below the edge.</summary>
    private static async Task RetainFromAsync(NpgsqlConnection connection, DateTime sourceEdge, CancellationToken ct)
    {
        await DropChunksAsync(connection, "query_store_stats", sourceEdge, ct);
        await DropChunksAsync(connection, Hourly, sourceEdge, ct);
        await using (var trim = new NpgsqlCommand(
            "DELETE FROM collect.query_store_stats WHERE server_id = $1 AND collection_time < $2", connection))
        {
            trim.Parameters.AddWithValue(ServerId);
            trim.Parameters.AddWithValue(sourceEdge);
            await trim.ExecuteNonQueryAsync(ct);
        }

        await RefreshAsync(connection, Hourly, D0, sourceEdge.Date.AddDays(1), ct);
    }

    /// <summary>Migrates, enables TimescaleDB, builds every aggregate with its real policy, then stops the scheduler
    /// so only the explicit refreshes in the tests run. False when TimescaleDB is not available.</summary>
    private static async Task<bool> PrepareAsync(NpgsqlConnection connection, string connectionString, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);

        /* #1922: CREATE EXTENSION can end the backend it runs on when timescaledb is on disk but not preloaded,
           so it runs on the probe's own connection, never on the one these tests keep using. */
        if (!await LiveTimescaleProbe.TryEnableAsync(connectionString, ct))
        {
            return false;
        }

        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        return true;
    }

    /// <summary>One whole day of raw: 24 hours, two queries an hour, each hour its own Query Store interval.</summary>
    private static async Task InsertDayAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
    execution_type_desc, first_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
    max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc)
SELECT (extract(epoch FROM $1::timestamp)::bigint * 100) + h * 10 + q, $1::timestamp + (h * interval '1 hour') + interval '30 minutes', $2::int, $3::text, 'FloorDb', 100 + q, 1000 + q,
    'Regular', $1::timestamp, 'mod', md5('floor' || q), 10 + h, 500 + h, 300, 900, 700, 'PRIMARY', (extract(epoch FROM $1::timestamp)::bigint / 3600) + h, $1::timestamp + (h * interval '1 hour')
FROM generate_series(0, 23) AS h CROSS JOIN generate_series(0, 1) AS q", connection);
        seed.Parameters.AddWithValue(day);
        seed.Parameters.AddWithValue(ServerId);
        seed.Parameters.AddWithValue(ServerName);
        await seed.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> ResolveAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(materialization);
        return $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
    }

    /// <summary>Retention's drop: whole chunks older than <paramref name="olderThan"/> of the table or continuous aggregate named.</summary>
    private static async Task DropChunksAsync(NpgsqlConnection connection, string relation, DateTime olderThan, CancellationToken ct)
    {
        await using var drop = new NpgsqlCommand($"SELECT count(*) FROM drop_chunks('collect.{relation}'::regclass, older_than => $1::timestamp)", connection);
        drop.Parameters.AddWithValue(olderThan);
        await drop.ExecuteScalarAsync(ct);
    }

    private static async Task<long> SumExecutionCountAsync(NpgsqlConnection connection, string view, DateTime day, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(
            $"SELECT coalesce(sum(execution_count), 0)::bigint FROM {await ResolveAsync(connection, view, ct)} WHERE server_id = $1 AND date_trunc('day', bucket) = $2", connection);
        read.Parameters.AddWithValue(ServerId);
        read.Parameters.AddWithValue(day);
        return (long)(await read.ExecuteScalarAsync(ct))!;
    }

    /// <summary>Raises the execution count of one raw row of <paramref name="day"/> (hour 3, first query) by <see cref="ChangedBy"/>.</summary>
    private static async Task ChangeRawRowAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var change = new NpgsqlCommand(
            "UPDATE collect.query_store_stats SET execution_count = execution_count + $3 WHERE server_id = $1 AND collection_time = $2::timestamp + interval '3 hours 30 minutes' AND query_id = 100", connection);
        change.Parameters.AddWithValue(ServerId);
        change.Parameters.AddWithValue(day);
        change.Parameters.AddWithValue(ChangedBy);
        Assert.Equal(1, await change.ExecuteNonQueryAsync(ct));
    }

    private static async Task<DateTime?> OldestAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand($"SELECT min(bucket) FROM {await ResolveAsync(connection, view, ct)} WHERE server_id = $1", connection);
        read.Parameters.AddWithValue(ServerId);
        return await read.ExecuteScalarAsync(ct) as DateTime?;
    }

    /// <summary>Per day: the row count and a hash of the rows' text, read from the aggregate's materialization.</summary>
    private static async Task<IReadOnlyDictionary<DateTime, (long Rows, string Hash)>> SnapshotAsync(
        NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var relation = await ResolveAsync(connection, view, ct);
        await using var read = new NpgsqlCommand($@"
SELECT date_trunc('day', t.bucket) AS day, count(*), md5(string_agg(t::text, E'\n' ORDER BY t::text))
FROM {relation} AS t WHERE t.server_id = $1 GROUP BY 1 ORDER BY 1", connection);
        read.Parameters.AddWithValue(ServerId);
        var result = new Dictionary<DateTime, (long, string)>();
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            result[reader.GetDateTime(0)] = (reader.GetInt64(1), reader.GetString(2));
        }

        return result;
    }
}
