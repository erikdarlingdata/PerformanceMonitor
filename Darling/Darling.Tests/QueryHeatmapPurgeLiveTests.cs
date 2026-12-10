/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres (QueryHeatmapHourlyLiveTests.RunAsync) and never touches another test's rows. */

/// <summary>
/// #9993: the retention purge against the Query Heatmap's cell table, seeded from the REAL clock because the purge computes its cutoff from
/// DateTime.UtcNow (#5608). Kept apart from <see cref="QueryHeatmapHourlyLiveTests"/>, which reads plans and so must stay on LiveClock.
/// </summary>
[Collection("timing")]
public sealed class QueryHeatmapPurgeLiveTests
{
    private const int ServerId = QueryHeatmapHourlyLiveTests.ServerId;
    private static readonly DateTime TickNow = QueryHeatmapHourlyLiveTests.TickNow;
    private static readonly QueryHeatmapHourlyLiveTests.Row[] HourRows = QueryHeatmapHourlyLiveTests.HourRows;

    /// <summary>
    /// The retention purge (purge_now with custom days) deletes raw <c>query_stats</c> rows below its cutoff. The hours of the cell table that start before
    /// that cutoff must go with them: an hour whose raw rows are gone still has the ledger's count, so without the prune it reads as whole and the Viewer
    /// draws cells raw no longer holds. The Viewer's cell list equals the raw statement's before the purge and after it, and the table keeps the hours
    /// from the cutoff on.
    /// </summary>
    [Fact]
    public Task ThePurge_PrunesTheCellTable_ToItsOwnCutoff_SoAnHourWithoutRawRowsIsNotReadAsWhole() => QueryHeatmapHourlyLiveTests.RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        /* Hours around a cutoff the purge computes from the clock: ten days back, so the hour containing it is T0 and the hour before it holds no raw row after the purge. */
        const int purgeDays = 10;
        /* #5608: the real clock on purpose, not LiveClock. PurgeAsync takes its cutoff from DateTime.UtcNow, so an hour seeded from the
           DARLING_TEST_CLOCK_UTC override (hours ahead of it at the 23:30 and 00:30 legs) sits after the real cutoff and the purge deletes none
           of it. This file reads no plan, so the real clock does not trip the plan-shape rule of LiveClockCensusTests. */
        var now = DateTime.UtcNow;
        var t0 = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddDays(-purgeDays);
        var hours = Enumerable.Range(-1, 6).Select(h => t0.AddHours(h)).ToArray();
        foreach (var hour in hours)
        {
            await QueryHeatmapHourlyLiveTests.SeedHourAsync(connection, hour, HourRows, ct);
        }

        await QueryStatsLedgerSeed.SeedAsync(connection, hours[0], hours[^1].AddHours(1), ct);
        foreach (var hour in hours)
        {
            await QueryHeatmapHourly.BuildHourAsync(connection, new[] { ServerId }, hour, TickNow, ct);
        }

        var start = hours[0].AddMinutes(-30);
        var end = hours[^1].AddMinutes(20);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var rawBefore = await QueryHeatmapHourlyLiveTests.RawWindowCellsAsync(connection, HeatmapMetric.Duration, null, start, end, ct);
        Assert.True(rawBefore.SequenceEqual(await QueryHeatmapHourlyLiveTests.ViewerCellsAsync(viewer, HeatmapMetric.Duration, null, start, end, ct)));

        await DarlingRetention.PurgeAsync(dataSource, timescaleAvailable: false, NullLogger.Instance, ct, retentionDaysFor: _ => purgeDays);

        var rawAfter = await QueryHeatmapHourlyLiveTests.RawWindowCellsAsync(connection, HeatmapMetric.Duration, null, start, end, ct);
        Assert.True(rawAfter.Count < rawBefore.Count, "the purge deleted no raw rows of the window");
        Assert.True(rawAfter.SequenceEqual(await QueryHeatmapHourlyLiveTests.ViewerCellsAsync(viewer, HeatmapMetric.Duration, null, start, end, ct)),
            $"raw answers {rawAfter.Count} cells and the Viewer a different list");
        Assert.Equal(0L, await QueryHeatmapHourlyLiveTests.CountAsync(connection, $"SELECT count(*) FROM collect.query_heatmap_hourly WHERE bucket < '{t0.AddHours(1):yyyy-MM-dd HH:mm:ss}'", ct));
        Assert.Equal(0L, await QueryHeatmapHourlyLiveTests.CountAsync(connection, $"SELECT count(*) FROM collect.query_heatmap_hourly_built WHERE bucket < '{t0.AddHours(1):yyyy-MM-dd HH:mm:ss}'", ct));
        Assert.True(await QueryHeatmapHourlyLiveTests.CountAsync(connection, $"SELECT count(*) FROM collect.query_heatmap_hourly WHERE bucket >= '{t0.AddHours(2):yyyy-MM-dd HH:mm:ss}'", ct) > 0);
    });

    private sealed class NeverBehind : ICollectionPressure
    {
        public string? BehindReason() => null;
    }

    /// <summary>
    /// A paced purge whose wall budget runs out the moment its raw <c>query_stats</c> delete lands (the clock reads spent once rows below the cutoff
    /// are gone) still leaves the Viewer's heatmap answering what raw holds. The hour ledger (kept ninety days) still counts the deleted hours, so an hour
    /// whose cells outlive its raw rows would read as whole from the stored cells. The cell prune runs after the raw loop, so the spent budget skips it
    /// and the cells stay. What keeps those hours on raw is MarkPurgedSql, which the purge runs outside the budget gate before the loop and again
    /// right after the raw delete: it sets raw_rows to -1 on every built hour below the cutoff, so none of them reads as whole. This fact fails with
    /// the mark turned off.
    /// </summary>
    [Fact]
    public Task APacedPurgeThatRunsOutOfBudgetAfterTheRawDelete_LeavesNoStoredCellsOverDeletedRawRows() => QueryHeatmapHourlyLiveTests.RunAsync(async (scratch, connection, dataSource, ct) =>
    {
        /* Real clock, #5608: see the sibling fact. */
        const int purgeDays = 10;
        var now = DateTime.UtcNow;
        var t0 = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddDays(-purgeDays);
        var hours = Enumerable.Range(-1, 6).Select(h => t0.AddHours(h)).ToArray();
        foreach (var hour in hours)
        {
            await QueryHeatmapHourlyLiveTests.SeedHourAsync(connection, hour, HourRows, ct);
        }

        await QueryStatsLedgerSeed.SeedAsync(connection, hours[0], hours[^1].AddHours(1), ct);
        foreach (var hour in hours)
        {
            await QueryHeatmapHourly.BuildHourAsync(connection, new[] { ServerId }, hour, TickNow, ct);
        }

        var start = hours[0].AddMinutes(-30);
        var end = hours[^1].AddMinutes(20);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var rawBefore = await QueryHeatmapHourlyLiveTests.RawWindowCellsAsync(connection, HeatmapMetric.Duration, null, start, end, ct);
        Assert.True(rawBefore.SequenceEqual(await QueryHeatmapHourlyLiveTests.ViewerCellsAsync(viewer, HeatmapMetric.Duration, null, start, end, ct)));

        /* Spent once the raw rows of the hour before t0 (all below the purge's cutoff, which falls inside t0's hour) are gone. The clock is read synchronously inside the purge, on the test's own idle connection. */
        var cutoff = t0;
        double Clock()
        {
            using var command = new NpgsqlCommand("SELECT count(*) FROM query_stats WHERE collection_time < $1", connection);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = cutoff });
            return Convert.ToInt64(command.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture) == 0 ? 1_000_000 : 0;
        }

        var pacer = new RetentionWalPacer(rateBytesPerSecond: 1_000_000_000, delay: (_, _) => Task.CompletedTask);
        pacer.Yield = new RetentionCollectionYield(new NeverBehind(), TimeSpan.FromSeconds(50), logger: null, delay: (_, _) => Task.CompletedTask, secondsClock: Clock);
        await DarlingRetention.PurgeWithPacerAsync(dataSource, timescaleAvailable: false, NullLogger.Instance, ct, retentionDaysFor: _ => purgeDays, walPacer: pacer);

        var rawAfter = await QueryHeatmapHourlyLiveTests.RawWindowCellsAsync(connection, HeatmapMetric.Duration, null, start, end, ct);
        Assert.True(rawAfter.Count < rawBefore.Count, "the purge deleted no raw rows of the window");
        Assert.True(rawAfter.SequenceEqual(await QueryHeatmapHourlyLiveTests.ViewerCellsAsync(viewer, HeatmapMetric.Duration, null, start, end, ct)),
            $"raw answers {rawAfter.Count} cells and the Viewer a different list: an hour was read from stored cells over deleted raw rows");
    });
}
