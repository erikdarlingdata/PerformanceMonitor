/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;
using static Darling.Tests.RdsCsvlogDiscardSupport;

namespace Darling.Tests;

/// <summary>
/// #12603: each RDS csvlog route of the runner hands the discards its read counted, by cause, to the run's measurements.
/// </summary>
public sealed class RdsCsvlogRunnerMeasurementTests
{
    private static ServerRuntime TargetA() => new()
    {
        Config = new MonitoredServer { Name = "target-a", Host = RdsCsvlogDiscardSupport.Host },
        ConnectionString = "Host=" + RdsCsvlogDiscardSupport.Host + ";Port=1;Username=none;Password=none;Database=none;Timeout=1",
        Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql },
        StorageName = "target-a",
        ServerId = 1,
    };

    private static Task<CollectorRunResult> RunRouteAsync(
        string route, DarlingCollectorRunner runner, RdsLogSource logs, NpgsqlDataSource store, CancellationToken cancellationToken)
    {
        switch (route)
        {
            case "log events":
                runner.UseRdsLogEventIngestorForTests(new RdsLogEventIngestor(store, TestLogHashKeys.Fixed, logs)
                {
                    RowWriter = (rows, _) => Task.FromResult(rows.Count),
                });

                return runner.IngestRdsLogEventsAsync(TargetA(), cancellationToken);

            case "deadlocks":
                runner.UseRdsDeadlockIngestorForTests(new RdsDeadlockIngestor(store, logs)
                {
                    RowWriter = (rows, _) => Task.FromResult(rows.Count),
                });

                return runner.IngestRdsDeadlocksAsync(TargetA(), cancellationToken);

            case "plans":
                runner.UseRdsPlanIngestorForTests(new RdsPlanIngestor(store, logs)
                {
                    RowWriter = (rows, _) => Task.FromResult(rows.Count),
                });

                return runner.IngestRdsPlansAsync(TargetA(), cancellationToken);

            default:
                throw new ArgumentOutOfRangeException(nameof(route), route, "Unknown csvlog route.");
        }
    }

    /// <summary>A read whose first segment is the cut end of a record is counted as a head fragment. Every route writes that count under its own
    /// label beside the total, and no label for a cause that did not fire.</summary>
    [Theory]
    [InlineData("log events")]
    [InlineData("deadlocks")]
    [InlineData("plans")]
    public async Task EveryRoute_WritesTheReadsDiscardsByCause_BesideTheTotal(string route)
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var runner = new DarlingCollectorRunner(store, new CollectorDeltaCalculator(), logHashKey: TestLogHashKeys.Fixed)
        {
            TargetLogSettingsForTests = (TimezoneIsUtc: true, UsesCsvlog: true),
        };
        var client = new ScriptedRds((RestOf(Failed(1)) + Failed(2), false, "A-1"));

        var run = await RunRouteAsync(route, runner, new RdsLogSource(_ => client), store, TestContext.Current.CancellationToken);

        Assert.Contains(new CollectorMeasurement(PgLogEventsCollector.CsvRecordsDiscardedMeasurement, 1), run.Measurements);
        Assert.Contains(new CollectorMeasurement(DarlingCollectorRunner.CsvDiscardHeadFragmentMeasurement, 1), run.Measurements);

        var otherCauses = new[]
        {
            DarlingCollectorRunner.CsvDiscardShapeMeasurement,
            DarlingCollectorRunner.CsvDiscardCarryBoundMeasurement,
            DarlingCollectorRunner.CsvDiscardTruncationNoticeMeasurement,
            DarlingCollectorRunner.CsvDiscardRotationMeasurement,
        };

        Assert.DoesNotContain(run.Measurements, m => otherCauses.Contains(m.Label));
    }

    /// <summary>A caller that passes the counts by cause and no total still gets its pairs written.</summary>
    [Fact]
    public void TheCountsByCause_AreWritten_WhenTheCallerPassesNoTotal()
    {
        using var store = NpgsqlDataSource.Create(DeadStore);
        var runner = new DarlingCollectorRunner(store, new CollectorDeltaCalculator());

        var measurements = runner.MeasurementsFor(
            TargetA(), foreignZoneLines: 0, csvRecordsDiscarded: 0, csvDiscards: new CsvDiscardCounts(HeadFragment: 2));

        Assert.Equal(
            new[] { (DarlingCollectorRunner.CsvDiscardHeadFragmentMeasurement, 2L) },
            measurements.Select(m => (m.Label, m.Value)).ToArray());
    }
}
