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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it materializes a continuous aggregate and deletes raw rows. */
/// <summary>
/// #11563: the Top Consumers read for a window the retention router sends to raw reads the CPU and execution half from the io hourly rollup
/// for the window's whole hours and from raw rows only at the edges. The oracle is the raw statement (a null route). Each fact seeds its own
/// rows on a fixed clock, refreshes the rollup, and reads through <see cref="DarlingFinOpsDatabaseResourcesReader.ReadTopResourceConsumersWithRouteAsync"/>
/// with the route <see cref="FinOpsIoHourlyRoute"/> resolves. #11584: the whole read resolves that route over the rollup probe its caller holds.
/// </summary>
public sealed class FinOpsTopConsumersWholeHoursLiveTests
{
    private const int ServerId = -1156301;
    private const string ServerName = "a11563-top-consumers-whole-hours";
    private const string IoView = TimescaleSupport.QueryStatsIoHourlyView;
    private const int TopN = 50;

    private static readonly DateTime RollupFrom = At(5, 0, 0);
    private static readonly DateTime RollupCeiling = At(12, 9, 0);

    /* The window opens inside an hour, so its first hour is partial. */
    private static readonly DateTime Cutoff = At(8, 10, 20);

    private static DateTime At(int day, int hour, int minute, int second = 0) => new(2026, 1, day, hour, minute, second, DateTimeKind.Unspecified);

    private static RollupCoverage Coverage(DateTime? floor, DateTime? ceiling)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (floor is DateTime f) floors[IoView] = f;
        if (ceiling is DateTime c) ceilings[IoView] = c;
        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
    }

    private static async Task<(IReadOnlyList<TopResourceConsumer> ByTotal, IReadOnlyList<TopResourceConsumer> ByAvg)> ReadAsync(
        NpgsqlDataSource source, FinOpsIoHourlyRoute.Route? route, CancellationToken ct) =>
        await DarlingFinOpsDatabaseResourcesReader.ReadTopResourceConsumersWithRouteAsync(
            source, ServerId, RetentionTier.Raw, Coverage(RollupFrom, RollupCeiling), Cutoff, route, 60, TopN, ct);

    private static TopResourceConsumer Db(IReadOnlyList<TopResourceConsumer> rows, string name) => rows.Single(r => r.DatabaseName == name);

    /// <summary>
    /// Raw rows over several whole hours, a partial first hour, a row on the rollup's ceiling and rows past it, a zero-interval row, a NULL
    /// interval row, and rows with no worker time (each in a bucket of its own). The routed read returns the raw read's rows, grid for grid.
    /// After the raw rows of the whole hours are deleted the routed read still returns them, which only the rollup can give.
    /// </summary>
    [Fact]
    public Task RoutedRead_OverWholeHoursAndEdges_EqualsTheRawRead_AndReadsTheWholeHoursFromTheRollup() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            /* Before the cutoff, in the partial first hour: in no read. */
            await PlantAsync(connection, ct, At(8, 10, 10), "0xEARLY", "DbA", 7, 70_000);
            /* The partial first hour: raw at the edge. The hour's last second is raw too, and 11:00:00 sharp is the rollup's first bucket. */
            await PlantAsync(connection, ct, At(8, 10, 30), "0xP1", "DbA", 5, 50_000);
            await PlantAsync(connection, ct, At(8, 10, 59, 59), "0xP2", "DbC", 1, 10_000);
            await PlantAsync(connection, ct, At(8, 11, 0), "0xP3", "DbC", 2, 20_000);
            /* Whole hours. */
            await PlantAsync(connection, ct, At(9, 3, 10), "0xW1", "DbA", 10, 100_000);
            await PlantAsync(connection, ct, At(10, 14, 30), "0xW2", "DbB", 20, 900_000);
            await PlantAsync(connection, ct, At(10, 14, 40), "0xW3", "DbB", 4, 40_000);
            await PlantAsync(connection, ct, At(11, 20, 5), "0xW4", "DbC", 3, 30_000);
            /* A restart row (interval 0) that no read counts, and a NULL interval that every read counts. */
            await PlantAsync(connection, ct, At(10, 14, 31), "0xW5", "DbB", 9, 99_999_999, interval: 0);
            await PlantAsync(connection, ct, At(10, 14, 32), "0xW6", "DbA", 1, 1_000, interval: null);
            /* No worker time, each in a bucket of its own: counted by no read, and DbD has no other row. */
            await PlantAsync(connection, ct, At(9, 4, 0), "0xN1", "DbA", 6, null);
            await PlantAsync(connection, ct, At(9, 12, 0), "0xN2", "DbD", 7, null);
            /* The rollup's last whole hour, its ceiling and past it. */
            await PlantAsync(connection, ct, At(12, 8, 59, 30), "0xE1", "DbB", 1, 10_000);
            await PlantAsync(connection, ct, At(12, 9, 0), "0xE2", "DbB", 2, 20_000);
            await PlantAsync(connection, ct, At(12, 9, 40), "0xE3", "DbB", 5, 100_000);
            await PlantAsync(connection, ct, At(12, 10, 5), "0xE4", "DbE", 2, 5_000);

            await PlantIoAsync(connection, ct, At(8, 10, 5), "DbA", 5_000_000, 5_000_000);
            await PlantIoAsync(connection, ct, At(9, 3, 10), "DbA", 3_000_000, 1_000_000);
            await PlantIoAsync(connection, ct, At(10, 14, 30), "DbB", 9_000_000, 2_000_000);
            await PlantIoAsync(connection, ct, At(12, 10, 5), "DbE", 700_000, 300_000);
            await PlantIoAsync(connection, ct, At(11, 1, 0), "DbG", 500_000, 500_000);

            await RefreshAsync(connection, RollupFrom, RollupCeiling, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var route = await FinOpsIoHourlyRoute.ResolveAsync(source, ServerId, RollupAvailability.All, Coverage(RollupFrom, RollupCeiling), Cutoff, ct);
            Assert.NotNull(route);
            Assert.Equal((At(8, 11, 0), RollupCeiling), (route.HourlyStartUtc, route.HourlyEndUtc));

            var raw = await ReadAsync(source, null, ct);
            var routed = await ReadAsync(source, route, ct);

            Assert.Equal(raw.ByTotal, routed.ByTotal);
            Assert.Equal(raw.ByAvg, routed.ByAvg);

            /* The seed's own arithmetic, so the two reads agree on the right figures and not on the same wrong ones. */
            Assert.Equal((151L, 16L), (Db(routed.ByTotal, "DbA").CpuTimeMs, Db(routed.ByTotal, "DbA").ExecutionCount));
            Assert.Equal((1070L, 32L), (Db(routed.ByTotal, "DbB").CpuTimeMs, Db(routed.ByTotal, "DbB").ExecutionCount));
            Assert.Equal((60L, 6L), (Db(routed.ByTotal, "DbC").CpuTimeMs, Db(routed.ByTotal, "DbC").ExecutionCount));
            Assert.Equal((5L, 2L), (Db(routed.ByTotal, "DbE").CpuTimeMs, Db(routed.ByTotal, "DbE").ExecutionCount));
            Assert.DoesNotContain(routed.ByTotal, r => r.DatabaseName == "DbD");
            Assert.Contains(routed.ByTotal, r => r.DatabaseName == "DbG" && r.IoTotalMb > 0m);
            Assert.True(Db(routed.ByTotal, "DbA").IoTotalMb > 0m);

            /* Raw retention drops the whole hours' rows: the rollup still holds them, raw no longer does. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3",
                ServerId, route.HourlyStartUtc, route.HourlyEndUtc);

            var routedAfter = await ReadAsync(source, route, ct);
            Assert.Equal(raw.ByTotal, routedAfter.ByTotal);
            Assert.Equal(raw.ByAvg, routedAfter.ByAvg);
            var rawAfter = await ReadAsync(source, null, ct);
            Assert.NotEqual(raw.ByTotal, rawAfter.ByTotal);
        });

    /// <summary>
    /// A bucket that mixes a sample with a worker time and a sample without one: the rollup counts both samples' executions and has no column
    /// to tell them apart, so the routed read's execution count is the rollup's (the High Impact route reads the same rollup under the same
    /// difference). CPU is the same sum either way. The difference is documented on <see cref="DarlingFinOpsDatabaseResourcesReader.TopResourceConsumersSqlForRoute"/>.
    /// </summary>
    [Fact]
    public Task RoutedRead_InABucketMixingNullAndNonNullWorkTime_CountsTheRollupsExecutions_AndTheSameCpu() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantAsync(connection, ct, At(9, 3, 10), "0xOK", "DbA", 10, 100_000);
            await PlantAsync(connection, ct, At(9, 5, 10), "0xMIX", "DbM", 4, 40_000);
            await PlantAsync(connection, ct, At(9, 5, 20), "0xMIX", "DbM", 6, null);
            await RefreshAsync(connection, RollupFrom, RollupCeiling, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var route = await FinOpsIoHourlyRoute.ResolveAsync(source, ServerId, RollupAvailability.All, Coverage(RollupFrom, RollupCeiling), Cutoff, ct);
            Assert.NotNull(route);

            var raw = await ReadAsync(source, null, ct);
            var routed = await ReadAsync(source, route, ct);

            Assert.Equal(Db(raw.ByTotal, "DbA"), Db(routed.ByTotal, "DbA"));
            Assert.Equal(40L, Db(raw.ByTotal, "DbM").CpuTimeMs);
            Assert.Equal(4L, Db(raw.ByTotal, "DbM").ExecutionCount);
            Assert.Equal(40L, Db(routed.ByTotal, "DbM").CpuTimeMs);
            Assert.Equal(10L, Db(routed.ByTotal, "DbM").ExecutionCount);
        });

    /// <summary>
    /// A server with a raw hour the rollup lacks: the hole check sends the read to the raw statement, which includes that hour's CPU. The same
    /// read over the route without the hole check misses it, so the check is what keeps the answer whole.
    /// </summary>
    [Fact]
    public Task RoutedRead_WithARawHourTheRollupLacks_ReadsRaw() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantAsync(connection, ct, At(8, 10, 30), "0xP1", "DbA", 5, 50_000);
            await PlantAsync(connection, ct, At(9, 3, 10), "0xW1", "DbA", 10, 100_000);
            await PlantAsync(connection, ct, At(11, 20, 5), "0xHOLE", "DbC", 3, 30_000);

            /* The rollup is refreshed up to day 10 only, while its recorded ceiling says it holds everything up to day 12. */
            await RefreshAsync(connection, RollupFrom, At(10, 0, 0), ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = Coverage(RollupFrom, RollupCeiling);
            Assert.Null(await FinOpsIoHourlyRoute.ResolveAsync(source, ServerId, RollupAvailability.All, coverage, Cutoff, ct));

            var withoutCheck = FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, coverage, Cutoff);
            Assert.NotNull(withoutCheck);
            Assert.False(await FinOpsIoHourlyRoute.HasNoHoleAsync(source, ServerId, withoutCheck, ct));

            var raw = await ReadAsync(source, null, ct);
            Assert.Equal((30L, 3L), (Db(raw.ByTotal, "DbC").CpuTimeMs, Db(raw.ByTotal, "DbC").ExecutionCount));
            var forced = await ReadAsync(source, withoutCheck, ct);
            Assert.DoesNotContain(forced.ByTotal, r => r.DatabaseName == "DbC");
        });

    /// <summary>
    /// No rollup coverage for the window, through the whole read: the store has the rollup but it holds no bucket yet, so the route is null and
    /// the raw statement answers with the rows seeded in the last day. A rollup that is not available or has no floor or ceiling resolves no route.
    /// </summary>
    [Fact]
    public Task GetTopResourceConsumersAsync_WithNoRollupCoverage_ReadsRaw() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var at = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-2), DateTimeKind.Unspecified);
            await PlantAsync(connection, ct, at, "0xNOW1", "DbA", 5, 50_000);
            await PlantAsync(connection, ct, at.AddMinutes(1), "0xNOW2", "DbB", 2, 20_000);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
            var cutoff = DateTime.UtcNow.AddHours(-24);
            Assert.Null(await FinOpsIoHourlyRoute.ResolveAsync(source, ServerId, rollups, coverage, cutoff, ct));

            var (byTotal, _) = await DarlingFinOpsDatabaseResourcesReader.GetTopResourceConsumersAsync(source, ServerId, rollups, coverage, cutoff, 60, TopN, ct);
            Assert.Equal((50L, 5L), (Db(byTotal, "DbA").CpuTimeMs, Db(byTotal, "DbA").ExecutionCount));
            Assert.Equal((20L, 2L), (Db(byTotal, "DbB").CpuTimeMs, Db(byTotal, "DbB").ExecutionCount));

            Assert.Null(FinOpsIoHourlyRoute.Resolve(RollupAvailability.None, Coverage(RollupFrom, RollupCeiling), Cutoff));
            Assert.Null(FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(null, RollupCeiling), Cutoff));
            Assert.Null(FinOpsIoHourlyRoute.Resolve(RollupAvailability.All, Coverage(RollupFrom, null), Cutoff));
        });

    /// <summary>The start of the current hour, so the seed's rows sit in the same hours at any time of day.</summary>
    private static DateTime ThisHour()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
    }

    /// <summary>
    /// Three rows in three databases: DbA 50 hours back and DbB 20 hours back, both in hours the io hourly rollup holds and raw no longer does, and
    /// DbC in the newest hour, which only raw holds. A read over the rollup returns all three databases, a raw read returns DbC alone.
    /// </summary>
    private static async Task SeedHoursHeldByTheRollupAsync(NpgsqlConnection connection, DateTime hour, CancellationToken ct)
    {
        await PlantAsync(connection, ct, hour.AddHours(-50).AddMinutes(10), "0xOLD", "DbA", 4, 40_000);
        await PlantAsync(connection, ct, hour.AddHours(-20).AddMinutes(10), "0xMID", "DbB", 6, 60_000);
        await PlantAsync(connection, ct, hour.AddHours(-1).AddMinutes(10), "0xNEW", "DbC", 2, 20_000);
        await RefreshAsync(connection, hour.AddHours(-70), hour.AddHours(-1), ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time < $2", ServerId, hour.AddHours(-1));
    }

    /// <summary>
    /// #11584: the read takes its route from the rollup probe the caller passes in, the probe its retention tier came from, and runs no probe of its
    /// own. The caller's probe says the store has no rollups while the store has the io hourly, so the read is the raw statement and returns the newest
    /// hour alone. A read that asks the store again resolves a route over the rollup and returns the hours raw no longer holds.
    /// </summary>
    [Fact]
    public Task GetTopResourceConsumersAsync_ReadsRaw_WhenTheCallersProbeHasNoRollup_AlthoughTheStoreHasOne() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var hour = ThisHour();
            await SeedHoursHeldByTheRollupAsync(connection, hour, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var cutoff = DateTime.UtcNow.AddHours(-60);

            var (byTotal, byAvg) = await DarlingFinOpsDatabaseResourcesReader.GetTopResourceConsumersAsync(
                source, ServerId, RollupAvailability.None, RollupCoverage.Unknown, cutoff, 60, TopN, ct);
            Assert.Equal((20L, 2L), (Db(byTotal, "DbC").CpuTimeMs, Db(byTotal, "DbC").ExecutionCount));
            Assert.DoesNotContain(byTotal, r => r.DatabaseName is "DbA" or "DbB");
            Assert.DoesNotContain(byAvg, r => r.DatabaseName is "DbA" or "DbB");
            Assert.Equal(0, ComposeStoreAvailability.ProbesStartedFor(source));

            /* The seed tells the two routes apart: the store's own probe resolves a route, and that route returns the hours raw no longer holds. */
            var storeRoute = await FinOpsIoHourlyRoute.ResolveAsync(source, ServerId, cutoff, ct);
            Assert.NotNull(storeRoute);
            var viaStore = await DarlingFinOpsDatabaseResourcesReader.ReadTopResourceConsumersWithRouteAsync(
                source, ServerId, RetentionTier.Raw, RollupCoverage.Unknown, cutoff, storeRoute, 60, TopN, ct);
            Assert.Equal((40L, 4L), (Db(viaStore.ByTotal, "DbA").CpuTimeMs, Db(viaStore.ByTotal, "DbA").ExecutionCount));
            Assert.Equal((60L, 6L), (Db(viaStore.ByTotal, "DbB").CpuTimeMs, Db(viaStore.ByTotal, "DbB").ExecutionCount));
        });

    /// <summary>
    /// #11584: the route's rollup range is the caller's coverage. The caller's probe holds the io hourly up to a ceiling earlier than the store's
    /// own, so the hours above that ceiling are read from raw, which no longer holds them: DbB is in the rollup and past the caller's ceiling, and
    /// the read leaves it out. A read that asks the store again reads the rollup up to the store's ceiling and returns it.
    /// </summary>
    [Fact]
    public Task GetTopResourceConsumersAsync_ReadsTheRollupOnlyToTheCallersCeiling_NotTheStores() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var hour = ThisHour();
            await SeedHoursHeldByTheRollupAsync(connection, hour, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var cutoff = DateTime.UtcNow.AddHours(-60);
            var callersCoverage = Coverage(hour.AddHours(-70), hour.AddHours(-40));

            var (byTotal, _) = await DarlingFinOpsDatabaseResourcesReader.GetTopResourceConsumersAsync(
                source, ServerId, RollupAvailability.All, callersCoverage, cutoff, 60, TopN, ct);
            Assert.Equal((40L, 4L), (Db(byTotal, "DbA").CpuTimeMs, Db(byTotal, "DbA").ExecutionCount));
            Assert.Equal((20L, 2L), (Db(byTotal, "DbC").CpuTimeMs, Db(byTotal, "DbC").ExecutionCount));
            Assert.DoesNotContain(byTotal, r => r.DatabaseName == "DbB");
            Assert.Equal(0, ComposeStoreAvailability.ProbesStartedFor(source));

            /* The seed tells the two routes apart: the store's own route reaches the hour DbB ran in, and returns it. */
            var storeRoute = await FinOpsIoHourlyRoute.ResolveAsync(source, ServerId, cutoff, ct);
            Assert.NotNull(storeRoute);
            Assert.True(storeRoute.HourlyEndUtc >= hour.AddHours(-19), $"the store's route ends at {storeRoute.HourlyEndUtc:s}, before the end of the hour DbB ran in");
            var viaStore = await DarlingFinOpsDatabaseResourcesReader.ReadTopResourceConsumersWithRouteAsync(
                source, ServerId, RetentionTier.Raw, callersCoverage, cutoff, storeRoute, 60, TopN, ct);
            Assert.Equal((60L, 6L), (Db(viaStore.ByTotal, "DbB").CpuTimeMs, Db(viaStore.ByTotal, "DbB").ExecutionCount));
        });

    private static async Task<List<DatabaseResourceUsage>> ReadUsageAsync(NpgsqlDataSource source, FinOpsIoHourlyRoute.Route? route, CancellationToken ct) =>
        await DarlingFinOpsDatabaseResourcesReader.ReadDatabaseResourceUsageWithRouteAsync(
            source, ServerId, RetentionTier.Raw, Coverage(RollupFrom, RollupCeiling), Cutoff, route, 60, ct);

    private static DatabaseResourceUsage Usage(IReadOnlyList<DatabaseResourceUsage> rows, string name) => rows.Single(r => r.DatabaseName == name);

    /// <summary>
    /// #11777: the Database Resources usage read for a window the router sends to raw reads the CPU, the three I/O sums and the executions from the
    /// io hourly rollup for the whole hours. Same seed shape as the top consumers fact above, and every row carries reads and writes in proportion to
    /// its executions (100 logical reads, 10 physical reads and 1 write per execution). The routed read equals the raw read on every column, and
    /// after the whole hours' raw rows are deleted it still returns them, which only the rollup can give.
    /// </summary>
    [Fact]
    public Task UsageRoutedRead_OverWholeHoursAndEdges_EqualsTheRawRead_AndReadsTheWholeHoursFromTheRollup() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await PlantAsync(connection, ct, At(8, 10, 10), "0xEARLY", "DbA", 7, 70_000);
            await PlantAsync(connection, ct, At(8, 10, 30), "0xP1", "DbA", 5, 50_000);
            await PlantAsync(connection, ct, At(8, 10, 59, 59), "0xP2", "DbC", 1, 10_000);
            await PlantAsync(connection, ct, At(8, 11, 0), "0xP3", "DbC", 2, 20_000);
            await PlantAsync(connection, ct, At(9, 3, 10), "0xW1", "DbA", 10, 100_000);
            await PlantAsync(connection, ct, At(10, 14, 30), "0xW2", "DbB", 20, 900_000);
            await PlantAsync(connection, ct, At(10, 14, 40), "0xW3", "DbB", 4, 40_000);
            await PlantAsync(connection, ct, At(11, 20, 5), "0xW4", "DbC", 3, 30_000);
            await PlantAsync(connection, ct, At(10, 14, 31), "0xW5", "DbB", 9, 99_999_999, interval: 0);
            await PlantAsync(connection, ct, At(10, 14, 32), "0xW6", "DbA", 1, 1_000, interval: null);
            await PlantAsync(connection, ct, At(9, 4, 0), "0xN1", "DbA", 6, null);
            await PlantAsync(connection, ct, At(9, 12, 0), "0xN2", "DbD", 7, null);
            await PlantAsync(connection, ct, At(12, 8, 59, 30), "0xE1", "DbB", 1, 10_000);
            await PlantAsync(connection, ct, At(12, 9, 0), "0xE2", "DbB", 2, 20_000);
            await PlantAsync(connection, ct, At(12, 9, 40), "0xE3", "DbB", 5, 100_000);
            await PlantAsync(connection, ct, At(12, 10, 5), "0xE4", "DbE", 2, 5_000);

            await PlantIoAsync(connection, ct, At(8, 10, 5), "DbA", 5_000_000, 5_000_000);
            await PlantIoAsync(connection, ct, At(10, 14, 30), "DbB", 9_000_000, 2_000_000);
            await PlantIoAsync(connection, ct, At(11, 1, 0), "DbG", 500_000, 500_000);

            await RefreshAsync(connection, RollupFrom, RollupCeiling, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var route = await FinOpsIoHourlyRoute.ResolveAsync(source, ServerId, RollupAvailability.All, Coverage(RollupFrom, RollupCeiling), Cutoff, ct);
            Assert.NotNull(route);

            var raw = await ReadUsageAsync(source, null, ct);
            var routed = await ReadUsageAsync(source, route, ct);
            Assert.Equal(raw, routed);

            /* The seed's own arithmetic: DbA runs 5 + 10 + 1 executions, DbB 20 + 4 + 1 + 2 + 5. */
            var dbA = Usage(routed, "DbA");
            Assert.Equal((151L, 1600L, 160L, 16L, 16L), (dbA.CpuTimeMs, dbA.LogicalReads, dbA.PhysicalReads, dbA.LogicalWrites, dbA.ExecutionCount));
            var dbB = Usage(routed, "DbB");
            Assert.Equal((1070L, 3200L, 320L, 32L, 32L), (dbB.CpuTimeMs, dbB.LogicalReads, dbB.PhysicalReads, dbB.LogicalWrites, dbB.ExecutionCount));
            Assert.DoesNotContain(routed, r => r.DatabaseName == "DbD");
            Assert.Contains(routed, r => r.DatabaseName == "DbG" && r.IoReadMb > 0m);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3",
                ServerId, route.HourlyStartUtc, route.HourlyEndUtc);

            Assert.Equal(raw, await ReadUsageAsync(source, route, ct));
            Assert.NotEqual(raw, await ReadUsageAsync(source, null, ct));
        });

    /// <summary>
    /// #11777: through the whole read. The store's own probe says the io hourly holds the hours DbA and DbB ran in, and raw no longer does: only the
    /// route can return them. The read resolves that route itself when it is given none. A caller's shared route is the route both reads take:
    /// resolved once for the two reads, and a shared route that is null makes the read the raw statement, which returns the newest hour alone.
    /// </summary>
    [Fact]
    public Task GetDatabaseResourceUsageAsync_ReadsTheWholeHoursFromTheRollup_AndTakesTheCallersSharedRoute() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var hour = ThisHour();
            await SeedHoursHeldByTheRollupAsync(connection, hour, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
            var cutoff = DateTime.UtcNow.AddHours(-60);

            var own = await DarlingFinOpsDatabaseResourcesReader.GetDatabaseResourceUsageAsync(source, ServerId, rollups, coverage, cutoff, 60, ct);
            Assert.Equal((40L, 400L, 4L), (Usage(own, "DbA").CpuTimeMs, Usage(own, "DbA").LogicalReads, Usage(own, "DbA").ExecutionCount));
            Assert.Equal((60L, 600L, 6L), (Usage(own, "DbB").CpuTimeMs, Usage(own, "DbB").LogicalReads, Usage(own, "DbB").ExecutionCount));
            Assert.Equal((20L, 200L, 2L), (Usage(own, "DbC").CpuTimeMs, Usage(own, "DbC").LogicalReads, Usage(own, "DbC").ExecutionCount));

            var resolutions = 0;
            var shared = new Lazy<Task<FinOpsIoHourlyRoute.Route?>>(() =>
            {
                resolutions++;
                return FinOpsIoHourlyRoute.ResolveAsync(source, ServerId, rollups, coverage, cutoff, ct);
            });
            var usage = await DarlingFinOpsDatabaseResourcesReader.GetDatabaseResourceUsageAsync(source, ServerId, rollups, coverage, cutoff, 60, ct, shared);
            var (byTotal, _) = await DarlingFinOpsDatabaseResourcesReader.GetTopResourceConsumersAsync(source, ServerId, rollups, coverage, cutoff, 60, TopN, ct, shared);
            Assert.Equal(own, usage);
            Assert.Equal((40L, 4L), (Db(byTotal, "DbA").CpuTimeMs, Db(byTotal, "DbA").ExecutionCount));
            Assert.Equal(1, resolutions);

            var noRoute = new Lazy<Task<FinOpsIoHourlyRoute.Route?>>(() => Task.FromResult<FinOpsIoHourlyRoute.Route?>(null));
            var rawOnly = await DarlingFinOpsDatabaseResourcesReader.GetDatabaseResourceUsageAsync(source, ServerId, rollups, coverage, cutoff, 60, ct, noRoute);
            Assert.Equal((20L, 200L, 2L), (Usage(rawOnly, "DbC").CpuTimeMs, Usage(rawOnly, "DbC").LogicalReads, Usage(rawOnly, "DbC").ExecutionCount));
            Assert.DoesNotContain(rawOnly, r => r.DatabaseName is "DbA" or "DbB");
        });

    /// <summary>
    /// #11777: no rollup coverage for the window, through the whole read: the store has the io hourly but it holds no bucket yet, so the route is
    /// null and the raw statement answers with the rows seeded in the last day.
    /// </summary>
    [Fact]
    public Task GetDatabaseResourceUsageAsync_WithNoRollupCoverage_ReadsRaw() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            var at = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-2), DateTimeKind.Unspecified);
            await PlantAsync(connection, ct, at, "0xNOW1", "DbA", 5, 50_000);
            await PlantAsync(connection, ct, at.AddMinutes(1), "0xNOW2", "DbB", 2, 20_000);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
            var cutoff = DateTime.UtcNow.AddHours(-24);
            Assert.Null(await FinOpsIoHourlyRoute.ResolveAsync(source, ServerId, rollups, coverage, cutoff, ct));

            var usage = await DarlingFinOpsDatabaseResourcesReader.GetDatabaseResourceUsageAsync(source, ServerId, rollups, coverage, cutoff, 60, ct);
            Assert.Equal((50L, 500L, 50L, 5L, 5L), (Usage(usage, "DbA").CpuTimeMs, Usage(usage, "DbA").LogicalReads, Usage(usage, "DbA").PhysicalReads, Usage(usage, "DbA").LogicalWrites, Usage(usage, "DbA").ExecutionCount));
            Assert.Equal((20L, 200L, 20L, 2L, 2L), (Usage(usage, "DbB").CpuTimeMs, Usage(usage, "DbB").LogicalReads, Usage(usage, "DbB").PhysicalReads, Usage(usage, "DbB").LogicalWrites, Usage(usage, "DbB").ExecutionCount));
        });

    /* Reads and writes follow the executions (100 logical reads, 10 physical reads and 1 write each), so a figure's source is checkable by hand. */
    private static async Task PlantAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string hash, string db, long exec, long? cpuUs, int? interval = 60)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name,
                query_hash, delta_execution_count, delta_worker_time, sample_interval_seconds, last_execution_time,
                delta_logical_reads, delta_physical_reads, delta_logical_writes)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, db, hash, exec,
            (object?)cpuUs ?? DBNull.Value, (object?)interval ?? DBNull.Value, at, exec * 100, exec * 10, exec);
    }

    private static async Task PlantIoAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string db, long readBytes, long writeBytes)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name,
                file_type, physical_name, size_mb, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes,
                delta_stall_read_ms, delta_stall_write_ms)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, db, db + ".mdf", "ROWS", "D:\\data\\" + db + ".mdf",
            100m, 10L, 10L, readBytes, writeBytes, 120L, 30L);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{IoView}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Mints a scratch TimescaleDB store with the continuous aggregates and this class's server registered, and runs the body on it.</summary>
    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11563 top consumers whole-hours tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #11563 top consumers whole-hours tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var bodySucceeded = false;
        try
        {
            await body(scratch, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }
}
