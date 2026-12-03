/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4605's BRIN index ensure, without a store: the build-or-skip decision (PostgreSQL 16 floor, hypertable
/// guard), the shape of the build SQL, and the log level of a cancel during the delay.
/// </summary>
public sealed class QueryStoreIntervalWideBrinIndexTests
{
    [Theory]
    [InlineData(160000, false, QueryStoreIntervalWideBrinIndex.BrinAction.Build)]
    [InlineData(180006, false, QueryStoreIntervalWideBrinIndex.BrinAction.Build)]
    [InlineData(159999, false, QueryStoreIntervalWideBrinIndex.BrinAction.SkipServerVersionBelowSixteen)]
    [InlineData(150013, false, QueryStoreIntervalWideBrinIndex.BrinAction.SkipServerVersionBelowSixteen)]
    [InlineData(140000, false, QueryStoreIntervalWideBrinIndex.BrinAction.SkipServerVersionBelowSixteen)]
    [InlineData(180006, true, QueryStoreIntervalWideBrinIndex.BrinAction.SkipHypertable)]
    [InlineData(160000, true, QueryStoreIntervalWideBrinIndex.BrinAction.SkipHypertable)]
    [InlineData(150000, true, QueryStoreIntervalWideBrinIndex.BrinAction.SkipServerVersionBelowSixteen)]
    public void Decide_BuildsOnlyOnSixteenOrNewer_AndNeverOnAHypertable(
        int serverVersionNum, bool hypertable, QueryStoreIntervalWideBrinIndex.BrinAction expected)
    {
        Assert.Equal(expected, QueryStoreIntervalWideBrinIndex.Decide(serverVersionNum, hypertable).Action);
    }

    [Fact]
    public void Decide_NamesItsReasonForEverySkip()
    {
        var oldServer = QueryStoreIntervalWideBrinIndex.Decide(150000, false).Reason;
        Assert.Contains("150000", oldServer);
        Assert.Contains("non-HOT below PG 16", oldServer);

        var hypertable = QueryStoreIntervalWideBrinIndex.Decide(180000, true).Reason;
        Assert.Contains("hypertable", hypertable);
        Assert.Contains("CONCURRENTLY", hypertable);

        Assert.Empty(QueryStoreIntervalWideBrinIndex.Decide(180000, false).Reason);
    }

    [Fact]
    public void TheBuildSql_IsConcurrent_Idempotent_AndABrinOnCollectionTime()
    {
        var sql = QueryStoreIntervalWideBrinIndex.CreateSql;
        Assert.Contains("CREATE INDEX CONCURRENTLY IF NOT EXISTS", sql);
        Assert.Contains("USING brin (collection_time)", sql);
        /* #5594: off. An autosummarize work item waits for the table's lock and cancels a running autovacuum. */
        Assert.Contains("autosummarize = off", sql);
        Assert.DoesNotContain("autosummarize = on", sql);
        Assert.Contains("autosummarize = off", QueryStoreIntervalWideBrinIndex.Spec.IndexDefinition);
        Assert.Contains("ix_query_store_interval_wide_collection_time_brin", sql);
        Assert.Contains("DROP INDEX CONCURRENTLY IF EXISTS", QueryStoreIntervalWideBrinIndex.DropSql);
    }

    [Fact]
    public async Task RunDelayed_CancelledDuringTheDelay_LogsAtDebug_NotInformation()
    {
        await using var dataSource = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Timeout=1");
        var logger = new DarlingSelfAlertTests.CapturingLogger();
        using var cts = new CancellationTokenSource();
        cts.CancelAfter(TimeSpan.FromMilliseconds(200));

        await QueryStoreBackgroundIndexes.RunDelayedAsync(dataSource, logger, TimeSpan.FromMinutes(20), QueryStoreBackgroundIndexes.All, cts.Token);

        var entry = Assert.Single(logger.Entries);
        Assert.Equal(LogLevel.Debug, entry.Level);
        Assert.Contains("cancelled before it started", entry.Message);
    }
}
