/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10220: what a tick of the daily Query Store summary reports. <c>Built</c> counts the days the tick processed, as it always has, and
/// the tick now also says how many of them a pass 2 found unchanged and how many summary rows it computed and wrote, so the
/// <c>store_pass_steps</c> detail of a pass 2 over an unchanged day reads as nothing written and not as a day rebuilt.
/// </summary>
[Collection("live-postgres")]
public sealed class QueryStoreTopDailyStepCountsTests
{
    [Fact]
    public void ATickThatBuiltNothing_HasNoDetailAndStillReportsWhatItRemoved()
    {
        var counts = DarlingWorker.QueryStoreTopDailyStepCounts(new QueryStoreTopDaily.TickResult(0, 0, 0, 3));

        Assert.Equal(0L, counts.Built);
        Assert.Equal(3L, counts.Removed);
        Assert.Equal(0, counts.Failed);
        Assert.Null(counts.Detail);
    }

    [Fact]
    public void ATickThatBuiltDays_SaysHowManyWereUnchanged_HowManyRowsWereWritten_AndHowManyAreDeferred()
    {
        var counts = DarlingWorker.QueryStoreTopDailyStepCounts(
            new QueryStoreTopDaily.TickResult(1, 2, 1, 0, Deferred: 4, Unchanged: 2, RowsComputed: 900, RowsWritten: 31));

        Assert.Equal(3L, counts.Built);
        Assert.Equal(1, counts.Failed);
        Assert.Equal("2 of 3 day(s) unchanged, 31 of 900 summary row(s) written, 4 left for the next tick", counts.Detail);
    }

    [Fact]
    public void ATickWithOnlyDeferredDays_SaysOnlyThat()
    {
        var counts = DarlingWorker.QueryStoreTopDailyStepCounts(new QueryStoreTopDaily.TickResult(0, 0, 0, 0, Deferred: 7));

        Assert.Contains("7", counts.Detail);
        Assert.DoesNotContain("0", counts.Detail);
    }

    [Fact]
    public async Task APassTwoTickOverAnUnchangedDay_ReportsItUnchangedWithNothingWritten_AndOneThatChangedReportsOnlyItsRows()
    {
        await QueryStoreTopDailyPassTwoDiffLiveTests.RunLiveAsync(async (scratch, connection, ct) =>
        {
            await QueryStoreTopDailyPassTwoDiffLiveTests.SeedGroupsAsync(connection, ct);
            await QueryStoreTopDailyPassTwoDiffLiveTests.CoverAsync(connection, 1, ct);
            await using var source = QueryStoreTopDailyPassTwoDiffLiveTests.DataSource(scratch);
            var dayEnd = QueryStoreTopDailyPassTwoDiffLiveTests.NextDay;
            const int Retention = QueryStoreTopDailyPassTwoDiffLiveTests.RetentionDays;

            /* The first build writes every row it computes. */
            var pass1 = await QueryStoreTopDaily.RunTickAsync(source, dayEnd.AddHours(2), Retention, NullLogger.Instance, ct);
            Assert.Equal(1, pass1.BuiltPass1);
            Assert.Equal(0, pass1.Unchanged);
            Assert.Equal(5L, pass1.RowsComputed);
            Assert.Equal(5L, pass1.RowsWritten);

            /* Pass 2 over the same source computes the same five rows and writes none. */
            var pass2 = await QueryStoreTopDaily.RunTickAsync(source, dayEnd.AddHours(25), Retention, NullLogger.Instance, ct);
            Assert.Equal(1, pass2.BuiltPass2);
            Assert.Equal(0, pass2.Failed);
            Assert.Equal(1, pass2.Unchanged);
            Assert.Equal(5L, pass2.RowsComputed);
            Assert.Equal(0L, pass2.RowsWritten);
            Assert.Equal("1 of 1 day(s) unchanged, 0 of 5 summary row(s) written", DarlingWorker.QueryStoreTopDailyStepCounts(pass2).Detail);

            /* A day whose source changed in one group is reported as changed, with the one row it wrote. */
            var second = new DateTime(2026, 1, 11, 0, 0, 0, DateTimeKind.Unspecified);
            await QueryStoreTopDailyPassTwoDiffLiveTests.ExecAsync(connection, @"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, query_hash, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc)
VALUES
(TIMESTAMP '2026-01-11 05:00:00', 1, 'db1', 1, 1, 'Regular', TIMESTAMP '2026-01-11 04:50:00', TIMESTAMP '2026-01-11 05:00:00', 'h1', 3, 30, 900001, TIMESTAMP '2026-01-11 04:50:00'),
(TIMESTAMP '2026-01-11 06:00:00', 1, 'db1', 2, 2, 'Regular', TIMESTAMP '2026-01-11 05:50:00', TIMESTAMP '2026-01-11 06:00:00', 'h2', 4, 40, 900002, TIMESTAMP '2026-01-11 05:50:00')", ct);
            var next1 = await QueryStoreTopDaily.RunTickAsync(source, second.AddDays(1).AddHours(2), Retention, NullLogger.Instance, ct);
            Assert.Equal(1, next1.BuiltPass1);
            Assert.Equal(2L, next1.RowsComputed);
            Assert.Equal(2L, next1.RowsWritten);

            await QueryStoreTopDailyPassTwoDiffLiveTests.ExecAsync(connection,
                "UPDATE collect.query_store_interval_wide SET avg_duration_us = 41 WHERE server_id = 1 AND query_id = 2 AND collection_time >= TIMESTAMP '2026-01-11'", ct);
            var next2 = await QueryStoreTopDaily.RunTickAsync(source, second.AddDays(1).AddHours(25), Retention, NullLogger.Instance, ct);
            Assert.Equal(1, next2.BuiltPass2);
            Assert.Equal(0, next2.Unchanged);
            Assert.Equal(2L, next2.RowsComputed);
            Assert.Equal(1L, next2.RowsWritten);
        });
    }
}
