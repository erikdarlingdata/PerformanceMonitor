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
using System.Text.Json;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using ViewerHealthRow = PerformanceMonitor.Darling.Viewer.CollectorHealthRow;

namespace Darling.Tests;

/// <summary>
/// #6912: a collector that does not run on the server's engine reads <c>not_collected</c> in collection health whatever older runs it has
/// logged, and is not counted as failing. On an Amazon RDS Web or Express target the Extended Events collectors stopped with #6893, and the
/// SESSION_MISSING runs they logged before that stayed inside the seven-day window and banded them FAILING.
/// </summary>
public sealed class EngineGatedCollectionHealthTests
{
    private const string Name = "RDS-WEB-1";

    /// <summary>A collector whose every run in the window failed, the shape the stale pre-gate SESSION_MISSING runs band as.</summary>
    private static CollectorHealth Failing(string collector)
    {
        var last = DateTime.UtcNow.AddMinutes(-1);
        return new CollectorHealth
        {
            CollectorName = collector,
            TotalRuns = 315,
            SuccessCount = 0,
            ErrorCount = 315,
            SessionMissingCount = 315,
            LastRunTime = last,
            LastError = "SESSION_MISSING",
        };
    }

    private static CollectorHealth Healthy(string collector)
    {
        var last = DateTime.UtcNow.AddMinutes(-1);
        return new CollectorHealth { CollectorName = collector, TotalRuns = 10, SuccessCount = 10, LastSuccessTime = last, LastRunTime = last };
    }

    private static DarlingGatedCollectorRows.EngineGate RdsWebOrExpressGate() =>
        new(Name, 2, null, AwsRdsKind.RdsWebOrExpress, FleetEngineGatedCollectors.For(2, null, AwsRdsKind.RdsWebOrExpress));

    [Fact]
    public void RdsWebOrExpress_GatesTheXeCollectors_AndAPlainServerGatesNone()
    {
        var gated = FleetEngineGatedCollectors.For(2, null, AwsRdsKind.RdsWebOrExpress);

        Assert.Contains("attention", gated);
        Assert.Contains("long_query_completions", gated);
        Assert.DoesNotContain("wait_stats", gated);
        Assert.Empty(FleetEngineGatedCollectors.For(2, null, AwsRdsKind.None));
        Assert.Empty(FleetEngineGatedCollectors.For(CollectorEngineCapability.UnknownEngineEdition, null, AwsRdsKind.None));
    }

    [Fact]
    public void AGatedCollectorWithOldSessionMissingRuns_ReadsNotCollected_AndTheOthersStay()
    {
        var gate = RdsWebOrExpressGate();
        var attention = Failing("attention");
        var waits = Healthy("wait_stats");
        Assert.Equal("FAILING", attention.HealthStatus);

        var running = gate.RowsThatRun(new[] { attention, waits });
        var notCollected = JsonSerializer.Serialize(gate.NotCollectedRows(new[] { attention, waits }));

        Assert.Equal(new[] { "wait_stats" }, running.Select(r => r.CollectorName));
        Assert.Contains("\"collector\":\"attention\"", notCollected, StringComparison.Ordinal);
        Assert.Contains("\"status\":\"not_collected\"", notCollected, StringComparison.Ordinal);
        Assert.Contains("Amazon RDS", notCollected, StringComparison.Ordinal);
        Assert.DoesNotContain("wait_stats", notCollected, StringComparison.Ordinal);
    }

    [Fact]
    public void TheCountSurfaces_CountAGatedCollectorAsNotCollected_NotFailing()
    {
        var gate = RdsWebOrExpressGate();
        var rows = new[] { Failing("attention"), Failing("long_query_completions"), Healthy("wait_stats") };

        var tally = new CollectorHealthClassifier.BandTally();
        foreach (var row in rows)
        {
            tally = tally.Add(row.CollectorName, row.HealthStatus, alwaysOnOff: false, engineGated: gate.IsGated(row.CollectorName));
        }

        Assert.Equal(new CollectorHealthClassifier.BandTally(Healthy: 1, Warning: 0, Failing: 0, NotCollected: 2, NoPermission: 0, Total: 3), tally);

        /* Without the gate the same rows are the two failing collectors the viewer's status bar reported. */
        var ungated = new CollectorHealthClassifier.BandTally();
        foreach (var row in rows)
        {
            ungated = ungated.Add(row.CollectorName, row.HealthStatus, alwaysOnOff: false, engineGated: false);
        }

        Assert.Equal(2, ungated.Failing);
    }

    [Fact]
    public void AGatedDeadlocksCollector_ReadsAsNoDeadlockCapture_OnTheFleetCard()
    {
        var gated = FleetEngineGatedCollectors.For(2, null, AwsRdsKind.RdsWebOrExpress);
        Assert.Contains("deadlocks", gated);
        var deadlocks = Failing("deadlocks");
        Assert.Equal("FAILING", deadlocks.HealthStatus);

        var counts = DarlingFleetReader.AddCollector(default, deadlocks, alwaysOnOff: false, engineGated: true);

        /* No band at all, the same null a server with no deadlocks row in the window has, which the card classifies as a silent collector.
           The stale FAILING band would have classified as a deadlock capture that was read (a Read source, counted as covered). */
        Assert.Null(counts.DeadlockBand);
        Assert.Equal(FleetDeadlockSource.CollectorSilent, FleetDeadlockCoverage.ClassifyDeadlockSource(isPostgres: false, counts.DeadlockBand));
        Assert.Equal(0, counts.Failing);
        Assert.Equal(1, counts.NotCollected);

        var ungated = DarlingFleetReader.AddCollector(default, deadlocks, alwaysOnOff: false, engineGated: false);
        Assert.Equal("FAILING", ungated.DeadlockBand);
        Assert.Equal(1, ungated.Failing);
    }

    /// <summary>
    /// #12431: the fleet card reads the CPU collector's band by its name. An Aurora target whose pg_cpu_utilization runs band EXTENSION_MISSING reads
    /// cpu_source PerformanceInsightsOff, another collector's EXTENSION_MISSING does not, and a row the engine does not run leaves no band.
    /// </summary>
    [Fact]
    public void APgCpuCollectorBandingExtensionMissing_ReadsPerformanceInsightsOff_OnTheAuroraFleetCard_AndAGatedRowLeavesNoBand()
    {
        CollectorHealth Skipped(string collector) => new()
        {
            CollectorName = collector,
            TotalRuns = 4,
            ExtensionMissingCount = 4,
            LastRunTime = DateTime.UtcNow.AddMinutes(-1),
        };

        var now = new DateTime(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc);
        FleetCpuSource SourceOf(DarlingFleetReader.CollectorCounts counts) =>
            DarlingFleetReader.BuildCard(
                new DarlingFleetReader.FleetServerRow(1, "pg-1", "pg-1", null, MonitoredEngineKind.AuroraPostgres, false),
                new DarlingFleetReader.CpuRow(null, null),
                new DarlingFleetReader.PgCpuRow(null, null, null),
                default,
                default,
                default,
                default,
                default,
                default,
                now.AddSeconds(-30),
                counts,
                null,
                now,
                TimeSpan.FromHours(1),
                DeadlockRateThresholds.Default).CpuSource;

        var cpu = Skipped("pg_cpu_utilization");
        Assert.Equal(CollectorHealthClassifier.ExtensionMissing, cpu.HealthStatus);

        Assert.Equal(FleetCpuSource.PerformanceInsightsOff, SourceOf(DarlingFleetReader.AddCollector(default, cpu, alwaysOnOff: false, engineGated: false)));
        Assert.Equal(FleetCpuSource.NotCollected, SourceOf(DarlingFleetReader.AddCollector(default, Skipped("pg_wait_insights"), alwaysOnOff: false, engineGated: false)));
        Assert.Equal(FleetCpuSource.NotCollected, SourceOf(DarlingFleetReader.AddCollector(default, cpu, alwaysOnOff: false, engineGated: true)));
    }

    private static ViewerHealthRow ViewerRow(string collector, bool failing)
    {
        var last = DateTime.UtcNow.AddMinutes(-1);
        return new ViewerHealthRow
        {
            CollectorName = collector,
            TotalRuns = 315,
            SuccessCount = failing ? 0 : 315,
            ErrorCount = failing ? 315 : 0,
            LastSuccessTime = failing ? null : last,
            LastRunTime = last,
        };
    }

    [Fact]
    public void TheViewersCollectionHealthTab_ShowsAGatedCollectorAsNotCollected_WithTheEnginesSentence()
    {
        var attention = ViewerRow("attention", failing: true);
        var waits = ViewerRow("wait_stats", failing: false);
        var broken = ViewerRow("query_stats", failing: true);
        Assert.Equal("FAILING", attention.DisplayStatus);

        ViewerServerTab.ApplyEngineGate(new() { attention, waits, broken }, Name, 2, null, AwsRdsKind.RdsWebOrExpress);

        Assert.Equal("not_collected", attention.DisplayStatus);
        Assert.Contains("Amazon RDS", attention.NoteFormatted, StringComparison.Ordinal);
        Assert.Equal("HEALTHY", waits.DisplayStatus);
        /* A collector the engine runs keeps its band, failing or not. */
        Assert.Equal("FAILING", broken.DisplayStatus);
    }

    [Fact]
    public void TheViewersCollectionHealthTab_MakesNoClaimForAServerWhoseEngineIsPlainOrUnread()
    {
        var attention = ViewerRow("attention", failing: true);

        ViewerServerTab.ApplyEngineGate(new() { attention }, "SQL-1", 2, null, AwsRdsKind.None);
        Assert.Equal("FAILING", attention.DisplayStatus);

        ViewerServerTab.ApplyEngineGate(new() { attention }, "SQL-2", CollectorEngineCapability.UnknownEngineEdition, null, AwsRdsKind.None);
        Assert.Equal("FAILING", attention.DisplayStatus);
    }

    [Fact]
    public void SweepPressurePanel_LeavesAGatedCollectorsRunsOut_SoItNamesTheSamePeakCollectorAsTheTool()
    {
        /* attention is the heaviest collector in the window, but it stopped running on an Amazon RDS Web or Express instance (#6893). */
        var costs = new List<(ViewerHealthRow Row, double Avg, double P95, double Max)>
        {
            (new ViewerHealthRow { CollectorName = "attention" }, 20_000, 30_000, 40_000),
            (new ViewerHealthRow { CollectorName = "wait_stats" }, 500, 800, 900),
        };
        var gated = FleetEngineGatedCollectors.For(2, null, AwsRdsKind.RdsWebOrExpress);

        var ungated = ViewerDataService.BuildSweepPressure(costs, 1, Array.Empty<CollectorScheduleRow>(), null);
        Assert.Equal("attention", ungated.Pressure.PeakCollectorName);
        Assert.Contains(ungated.Heaviest, r => r.Collector == "attention");

        var report = ViewerDataService.BuildSweepPressure(costs, 1, Array.Empty<CollectorScheduleRow>(), gated);
        Assert.Equal("wait_stats", report.Pressure.PeakCollectorName);
        Assert.DoesNotContain(report.Heaviest, r => r.Collector == "attention");
        Assert.Contains(report.Heaviest, r => r.Collector == "wait_stats");
    }
}
