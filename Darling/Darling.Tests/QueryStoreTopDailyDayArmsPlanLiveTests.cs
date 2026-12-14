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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #10102: the plan of the day arms with the narrow (server_id, day) index (see QueryStoreTopDailyDayArmsLiveTests.cs). */
public sealed partial class QueryStoreTopDailyDayArmsLiveTests
{
    /// <summary>
    /// The statement is a bitmap heap scan: the arms are a BitmapOr of index scans and one Bitmap Heap Scan, with the sequential scan off so
    /// the choice does not depend on the size of the seed. With the narrow index of #10102 built, the arms' index scans are on it, not on
    /// the nine-column unique key.
    /// </summary>
    [Fact]
    public async Task TheDayArms_ArePlannedAsABitmapHeapScan_AndTheNarrowIndexServesThem()
    {
        await RunLiveAsync(async (connection, ct) =>
        {
            await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, "ANALYZE collect.query_store_top_daily", ct);
            await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, "SET enable_seqscan = off", ct);
            var start = FirstDay.AddDays(10);
            var end = start.AddDays(5);
            var arms = DarlingDataReader.WithDayArms(RangeSql, 5);

            var withoutIndex = await ExplainAsync(connection, arms, start, end, ct);
            Assert.Contains("BitmapOr", withoutIndex, StringComparison.Ordinal);
            Assert.Contains("Bitmap Heap Scan on query_store_top_daily", withoutIndex, StringComparison.Ordinal);
            Assert.DoesNotContain(PgTableTuning.QueryStoreTopDailyServerDayIndexName, withoutIndex, StringComparison.Ordinal);

            var create = PgTableTuning.Statements.Single(s => s.Contains(PgTableTuning.QueryStoreTopDailyServerDayIndexName + " ON", StringComparison.Ordinal));
            await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, create, ct);
            await QueryStoreTopDailyReadLiveTests.ExecAsync(connection, "ANALYZE collect.query_store_top_daily", ct);

            var withIndex = await ExplainAsync(connection, arms, start, end, ct);
            Assert.Contains("Bitmap Heap Scan on query_store_top_daily", withIndex, StringComparison.Ordinal);
            Assert.Contains("Bitmap Index Scan on " + PgTableTuning.QueryStoreTopDailyServerDayIndexName, withIndex, StringComparison.Ordinal);
            Assert.DoesNotContain("on ux_query_store_top_daily", withIndex, StringComparison.Ordinal);

            /* The rows are the same with the index in place. */
            var expected = await RowsAsync(connection, RangeSql, start, end, ct);
            var actual = await RowsAsync(connection, arms, start, end, ct);
            Assert.Equal(5 * KeysPerDay, expected.Count);
            Assert.True(expected.SequenceEqual(actual, StringComparer.Ordinal));
        });
    }
}
