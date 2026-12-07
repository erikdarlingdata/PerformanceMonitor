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
using System.Threading;
using System.Threading.Tasks;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10653: the PerfCast tab lists the SQL Server and edition limits' own assumptions after the CPU ones, as
/// <c>get_headroom_projection</c>'s limits section does, rendered on an STA thread from the engine's real result.
/// </summary>
public sealed class PerfCastTabLimitsAssumptionsRenderTests
{
    private static readonly DateTime AsOf = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private const string QueueNotCollected = "worker_threads_queue_not_collected";

    private static SqlLimitsResult Evaluate(WorkerThreadSample sample) =>
        SqlLimitsEngine.Evaluate(new SqlLimitsRequest(
            new SqlServerEditionInfo(PerfCastPlatform.SqlServer, 16, "Standard Edition (64-bit)"), null, 1, false, null, null, null,
            new[] { sample }, Array.Empty<DatabaseFileSize>(), Array.Empty<IdentityCapacityLink>(), null, null));

    private static CpuProjection Seed()
    {
        var hours = Enumerable.Range(0, 24)
            .Select(i => new CpuProjectionHour(AsOf.AddHours(i), 40, 30, 35, 45, 30, 50))
            .ToList();
        var summary = new PerfCastSummary(
            new PerfCastSubject("server", "srv-a"),
            40,
            new PerfCastLimit("cpu", 80, "percent of today's CPUs", "80% of today's 8 CPUs"),
            new PerfCastHeadroom(PerfCastHeadroomState.NotReached, "queries", null, 1, null, "Headroom sentence."),
            new[] { new PerfCastAssumption("weekly_shape", "The workload keeps its weekly shape over the lookahead.") },
            false,
            null);
        return new CpuProjection(null, 8, 4, 1, 50, hours, Array.Empty<CpuCountChange>(), null, null, null, summary, true);
    }

    /// <summary>The store facts of one worker sample, the facts <see cref="DarlingSqlLimitsReader"/> gives the Viewer's limits read.</summary>
    private static SqlLimitsStoreFacts Facts(WorkerThreadSample sample) =>
        new(DarlingSqlLimitsReader.StatusOk, null, new SqlServerEditionInfo(PerfCastPlatform.SqlServer, 16, "Standard Edition (64-bit)"), null, null, null, null,
            new[] { sample }, Array.Empty<DatabaseFileSize>(), Array.Empty<IdentityCapacityLink>(), null, null, AsOf, null, null);

    /// <summary>The tab's limits through the Viewer service's own step (<see cref="ViewerDataService.JudgeLimitsAsync"/>), then rendered.</summary>
    private static async Task<List<string>> ShownAsync(WorkerThreadSample sample)
    {
        var projection = Seed();
        var limits = await ViewerDataService.JudgeLimitsAsync(
            Facts(sample), new CpuProjectionRequest(Array.Empty<CpuHourSample>(), Array.Empty<CpuCountSample>(), Array.Empty<LoadHourSample>(), AsOf),
            projection, CancellationToken.None);
        Assert.Equal(DarlingSqlLimitsReader.StatusOk, limits.Status);
        var tab = new PerfCastTab();
        tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, projection, null, limits));
        return Assert.IsAssignableFrom<IEnumerable<PerfCastAssumption>>(((ItemsControl)tab.FindName("AssumptionsList")).ItemsSource)
            .Select(a => a.Sentence)
            .ToList();
    }

    [Fact]
    public void AWorkerSampleAtTheMaxWithNoQueueCount_ShowsTheAssumption_AndAMeasuredZeroQueueDoesNot()
    {
        StaTestThread.Run(async () =>
        {
            /* 600 of 600 workers at 1x: with no queue count the engine says waiting was not measured, with a measured zero it does not. */
            var unmeasured = new WorkerThreadSample(AsOf.AddHours(-1), 600, 600, null);
            var measured = new WorkerThreadSample(AsOf.AddHours(-1), 600, 600, 0);
            var engine = Evaluate(unmeasured);
            var assumption = Assert.Single(engine.Assumptions, a => a.Key == QueueNotCollected);
            Assert.DoesNotContain(Evaluate(measured).Assumptions, a => a.Key == QueueNotCollected);

            /* The service's limits step carries the judged assumptions to the tab, which lists them after the CPU one. */
            var shown = await ShownAsync(unmeasured);
            Assert.Contains(assumption.Sentence, shown);
            Assert.Equal("The workload keeps its weekly shape over the lookahead.", shown[0]);
            Assert.DoesNotContain(assumption.Sentence, await ShownAsync(measured));
        });
    }
}
