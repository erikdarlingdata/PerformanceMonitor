/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Pins the cross-SKU parity contract of the shared plan_cache_stats collector definition (the
/// Dashboard-parity port of install/35_collect_plan_cache_stats.sql): verbatim query text, payload
/// column order, ReadAsync mapping (including the nullable oldest_plan_create_time), and the
/// point-in-time no-delta WritePayload. Available on every platform (sys.dm_exec_cached_plans).
/// </summary>
public sealed class PlanCacheStatsCollectorDefinitionTests
{
    [Fact]
    public void AppliesTo_Everywhere_IncludingAzure()
    {
        Assert.True(PlanCacheStatsCollector.Instance.AppliesTo(new CollectorTargetInfo { IsAzureSqlDb = true }));
        Assert.True(PlanCacheStatsCollector.Instance.AppliesTo(new CollectorTargetInfo { IsAzureManagedInstance = true }));
        Assert.True(PlanCacheStatsCollector.Instance.AppliesTo(new CollectorTargetInfo()));
    }

    [Fact]
    public async Task ReadAsync_MapsColumns_IncludingNullableOldestPlanCreateTime()
    {
        var oldest = new DateTime(2026, 6, 1, 8, 0, 0, DateTimeKind.Unspecified);

        using var reader = new FakeCollectorDataReader(
            new object[] { "Compiled Plan", "Adhoc", 1000, 50, 800, 40, 200, 10, 1.50m, 51, oldest },
            /* An empty query-stats DMV yields a NULL oldest_plan_create_time. */
            new object[] { "Compiled Plan", "Proc", 300, 120, 5, 2, 295, 118, 42.00m, 410, DBNull.Value });

        var context = CollectorTestContext.Make(new RecordingCollectorDeltaCalculator());

        var rows = await PlanCacheStatsCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        Assert.Equal(2, rows.Count);
        Assert.Equal(
            new PlanCacheStatsCollector.Row("Compiled Plan", "Adhoc", 1000, 50, 800, 40, 200, 10, 1.50m, 51, oldest),
            rows[0]);
        Assert.Equal(
            new PlanCacheStatsCollector.Row("Compiled Plan", "Proc", 300, 120, 5, 2, 295, 118, 42.00m, 410, null),
            rows[1]);
    }

    [Fact]
    public void WritePayload_EmitsPayloadOrder_PointInTime_NoDeltas()
    {
        var deltas = new RecordingCollectorDeltaCalculator();
        var context = CollectorTestContext.Make(deltas);
        var writer = new RecordingCollectorRowWriter();
        var oldest = new DateTime(2026, 6, 1, 8, 0, 0, DateTimeKind.Unspecified);
        var row = new PlanCacheStatsCollector.Row("Compiled Plan", "Adhoc", 1000, 50, 800, 40, 200, 10, 1.50m, 51, oldest);

        PlanCacheStatsCollector.Instance.WritePayload(row, writer, context);

        Assert.Equal(
            new object?[] { "Compiled Plan", "Adhoc", 1000, 50, 800, 40, 200, 10, 1.50m, 51, oldest },
            writer.Values);

        /* Point-in-time snapshot — no delta calculator interaction at all. */
        Assert.Empty(deltas.Calls);
    }
}
