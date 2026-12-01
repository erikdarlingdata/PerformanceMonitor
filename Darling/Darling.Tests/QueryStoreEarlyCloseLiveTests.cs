/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10111: a day closes a server's own longest interval plus the collector's catch-up after it ends, not a day and an hour after, once the
/// server's interval length can be trusted. Yesterday's rollup is then built early on the day after, the reads take it, and the answers
/// are the interval table's. Without a trusted length the day-long close time stays.
///
/// <para><b>#1776 own-store</b>: the tests work in a scratch database of their own, so the class is deliberately NOT in the
/// <c>live-postgres</c> collection.</para>
/// </summary>
[Collection(ViewerLoggerStaticsCollection.Name)]
public sealed class QueryStoreEarlyCloseLiveTests
{
    private const int ServerId = QueryStoreClosedDayRollupLiveTests.ServerId;
    private static readonly DateTime DataEnd = QueryStoreClosedDayRollupLiveTests.DataEnd;

    private const string HealthSql = @"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT row_number() OVER (), c.t, @server_id, 'rollup-9111', d.database_name, 60
FROM (SELECT DISTINCT database_name FROM collect.query_store_interval_wide WHERE server_id = @server_id) AS d
CROSS JOIN generate_series(@from::timestamp, @to::timestamp, interval '6 hours') AS c(t)";

    private static async Task<string[]> ReadAsync(ViewerDataService viewer, DateTime start, DateTime end, System.Threading.CancellationToken ct, Action<DateOnly[], DateOnly[]> sources)
    {
        var grid = await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, start, end, 50, null, literalEndUtc: null, tags: null, ct);
        var slicer = await viewer.GetQueryStoreSlicerWithReachAsync(ServerId, start, end, null, ct);
        Assert.True(grid.Plan is { UseTable: true } && slicer.Plan is { UseTable: true }, "a read did not take the interval-table route, so the comparison would prove nothing");
        Assert.NotEmpty(grid.Rows);
        Assert.NotEmpty(slicer.Buckets);
        sources(grid.Plan!.Value.Source!.RollupDays.ToArray(), slicer.Plan!.Value.Source!.RollupDays.ToArray());
        return grid.Rows.Select(QueryStoreClosedDayRollupLiveTests.GridLine)
            .Concat(slicer.Buckets.Select(b => JsonSerializer.Serialize(new object?[] { b.BucketTime, b.SessionCount, b.TotalCpu, b.TotalElapsed, b.TotalReads, b.TotalWrites, b.TotalPhysicalReads })))
            .ToArray();
    }

    [Fact]
    public async Task YesterdaysDay_IsBuiltEarlyForATrustedServer_ReadFromItsRollup_AndAnswersAsTheIntervalTableDoes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(QueryStoreClosedDayRollupLiveTests.BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #10111 early close live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await QueryStoreClosedDayRollupLiveTests.SeedAsync(ct);

        /* Three hours into the day after the last seeded day (the 22nd). A day closed a day and an hour after it ends would be the 21st. */
        var now = DataEnd.AddHours(3);
        var lastDay = DateOnly.FromDateTime(DataEnd.AddDays(-1));
        /* Half past the hour: the slicer takes the first day's whole hours from the hourly rollup and the half hour from the interval table. */
        var start = DataEnd.AddDays(-9).AddHours(13).AddMinutes(30);

        /* Nothing is built: the interval table's answer, which every later read must give. */
        var expected = await ReadAsync(store.Viewer, start, now, ct, (_, _) => { });

        /* No health capture, so the server's interval length cannot be trusted: the day-long close time holds, and the 22nd is not built. */
        await QueryStoreClosedDayRollupLiveTests.TickAsync(store, QueryStoreClosedDayRollupLiveTests.KeepEverything, ct, now: now);
        Assert.Equal(lastDay.AddDays(-1), DateOnly.FromDateTime(await QueryStoreClosedDayRollupLiveTests.ScalarAsync<DateTime>(store.Connection,
            "SELECT max(day_utc)::timestamp FROM collect.query_store_closed_day_built WHERE NOT removed AND NOT rebuild_needed", ct)));

        /* One hour intervals over the whole range: the 22nd closed at 02:00 on the 23rd, so the next tick builds it. */
        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, HealthSql, ct,
            ("server_id", ServerId), ("from", DataEnd.AddDays(-30)), ("to", DataEnd.AddDays(2)));
        await QueryStoreClosedDayRollupLiveTests.TickAsync(store, QueryStoreClosedDayRollupLiveTests.KeepEverything, ct, now: now);
        Assert.Equal(lastDay, DateOnly.FromDateTime(await QueryStoreClosedDayRollupLiveTests.ScalarAsync<DateTime>(store.Connection,
            "SELECT max(day_utc)::timestamp FROM collect.query_store_closed_day_built WHERE NOT removed AND NOT rebuild_needed", ct)));

        DateOnly[] gridDays = [], slicerDays = [];
        var actual = await ReadAsync(store.Viewer, start, now, ct, (g, s) => { gridDays = g; slicerDays = s; });
        Assert.Contains(lastDay, gridDays);
        Assert.Contains(lastDay, slicerDays);
        Assert.Contains(DateOnly.FromDateTime(start), slicerDays);
        Assert.Equal(expected, actual);
    }

    [Fact]
    public void ARowWrittenIntoYesterday_IsLate_BecauseYesterdayCanBeBuilt_AndARowWrittenIntoTodayIsNot()
    {
        var now = new DateTime(2026, 9, 23, 3, 0, 0, DateTimeKind.Utc);
        var yesterday = new DateOnly(2026, 9, 22);
        Assert.Equal([yesterday], QueryStoreClosedDayRollup.LateDays([yesterday, new DateOnly(2026, 9, 23)], now));
    }
}
