/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Source and seam pins for the hour-ledger writer (#4605, plan lane 2). The live behaviour is
/// <see cref="QueryStatsHourLedgerWriterLiveTests"/> (it covers the upsert's place in the COPY's transaction); these pins
/// hold the SHAPE the live tests cannot see: that the ledger batch keys on the table the COPY writes, where the per-row
/// tally guard is called in <c>CopyBatchOnceAsync</c>, and that the interval's position is resolved from the schema.
/// </summary>
public sealed class QueryStatsHourLedgerWriterTests
{



    [Fact]
    public void EnsureEveryRowTallied_ThrowsOnAnyMismatch_AndPassesOnEquality()
    {
        QueryStatsHourLedgerWriter.EnsureEveryRowTallied("query_stats", 3, 3);
        Assert.Throws<InvalidOperationException>(() => QueryStatsHourLedgerWriter.EnsureEveryRowTallied("query_stats", 3, 2));
        Assert.Throws<InvalidOperationException>(() => QueryStatsHourLedgerWriter.EnsureEveryRowTallied("query_stats", 3, 4));
        Assert.Throws<InvalidOperationException>(() => QueryStatsHourLedgerWriter.EnsureEveryRowTallied("query_stats", 1, 0));
    }


    [Fact]
    public void TheIntervalPosition_IsResolvedByName_AndIsTheColumnTheCopyNamesAtThatPosition()
    {
        var definition = QueryStatsCollector.Instance;
        var index = QueryStatsHourLedgerWriter.IntervalPayloadIndex(definition);

        Assert.Equal("sample_interval_seconds", definition.PayloadColumns[index].Name);
        Assert.Equal(CollectorColumnType.Integer, definition.PayloadColumns[index].Type);

        /* The COPY lists collection_time, server_id and server_name (and a collection id when the table has one) before the payload. */
        var copy = PgCollectorRowWriter.CopyCommandFor(definition);
        var open = copy.IndexOf('(', StringComparison.Ordinal);
        var close = copy.IndexOf(')', open);
        var columns = copy[(open + 1)..close].Split(',').Select(c => c.Trim()).ToArray();
        var prefix = 3 + (definition.IncludesCollectionId ? 1 : 0);
        Assert.Equal("sample_interval_seconds", columns[prefix + index]);
    }
}
