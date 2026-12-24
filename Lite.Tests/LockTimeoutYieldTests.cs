/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #1805: a SQL error 1222 from the one collector that deliberately sets a 1-second
/// <c>SET LOCK_TIMEOUT</c> guard (query_snapshots) is a YIELD, not a collection failure. These hold the
/// shared catalog flag, the guard in the query each engine runs, and the health tracking's neutrality.
/// </summary>
[Trait("Stage", "Guard")]
public class LockTimeoutYieldTests
{
    private const int ServerId = 42;

    /* ── the shared flag ── */

    [Fact]
    public void Catalog_Helper_Answers_By_Name_And_Defaults_Unknown_To_False()
    {
        Assert.True(CollectorCatalog.YieldsOnLockTimeout("query_snapshots"));
        Assert.False(CollectorCatalog.YieldsOnLockTimeout("wait_stats"));
        /* Unknown names default FALSE — the opposite of AppliesTo's true, deliberately: a 1222
           from a collector the catalog does not know is unexpected and must stay an ERROR. */
        Assert.False(CollectorCatalog.YieldsOnLockTimeout("no_such_collector"));
    }

    /* The guard is what keeps a snapshot from waiting in a blocking chain on the monitored server. */
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void The_Flagged_Collector_Really_Carries_The_Guard_In_Both_Query_Variants(bool isAzureSqlDb)
    {
        var context = new CollectorContext
        {
            ServerId = ServerId,
            ServerName = "test-server",
            CollectionTime = new DateTime(2026, 7, 11, 12, 0, 0, DateTimeKind.Utc),
            Deltas = new RecordingCollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { IsAzureSqlDb = isAzureSqlDb },
        };

        var query = QuerySnapshotsCollector.Instance.BuildQuery(context);

        Assert.Contains("SET LOCK_TIMEOUT 1000;", query.Text, StringComparison.Ordinal);
    }

    /* ── health tracking neutrality ── */

    private static RemoteCollectorService CreateService() =>
        new(duckDb: null!, serverManager: null!, scheduleManager: null!);

    [Fact]
    public void Yield_Alone_Is_Not_An_Erroring_Collector()
    {
        var service = CreateService();

        service.RecordCollectorResult(ServerId, "query_snapshots", "YIELDED",
            "Lock-timeout yield (SQL error #1222)");

        var summary = service.GetHealthSummary(ServerId);
        Assert.Equal(0, summary.ErroringCollectors);
        Assert.Empty(summary.Errors);
    }

    [Fact]
    public void Yield_Does_Not_Reset_A_Real_Error_Streak()
    {
        /* A yield is not proof the collector works (SUCCESS is), so it must not clear the FAILING
           signal the way a success does. */
        var service = CreateService();

        service.RecordCollectorResult(ServerId, "query_snapshots", "ERROR", "genuine failure");
        service.RecordCollectorResult(ServerId, "query_snapshots", "YIELDED",
            "Lock-timeout yield (SQL error #1222)");

        var summary = service.GetHealthSummary(ServerId);
        Assert.Equal(1, summary.ErroringCollectors);

        /* And the inverse control: an actual success clears it. */
        service.RecordCollectorResult(ServerId, "query_snapshots", "SUCCESS");
        Assert.Equal(0, service.GetHealthSummary(ServerId).ErroringCollectors);
    }
}
