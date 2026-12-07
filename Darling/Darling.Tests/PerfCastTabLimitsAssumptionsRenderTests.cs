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

    private static List<string> Shown(SqlLimitsResult result)
    {
        var tab = new PerfCastTab();
        tab.Show(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Seed(), null,
            new ViewerPerfCastLimits(DarlingSqlLimitsReader.StatusOk, null, SqlLimitsSummaries.Map(result, 1, 1, growthHolds: false), result.Assumptions)));
        return Assert.IsAssignableFrom<IEnumerable<PerfCastAssumption>>(((ItemsControl)tab.FindName("AssumptionsList")).ItemsSource)
            .Select(a => a.Sentence)
            .ToList();
    }

    [Fact]
    public void AWorkerSampleAtTheMaxWithNoQueueCount_ShowsTheAssumption_AndAMeasuredZeroQueueDoesNot()
    {
        StaTestThread.Run(() =>
        {
            /* 600 of 600 workers at 1x: with no queue count the engine says waiting was not measured, with a measured zero it does not. */
            var unmeasured = Evaluate(new WorkerThreadSample(AsOf.AddHours(-1), 600, 600, null));
            var measured = Evaluate(new WorkerThreadSample(AsOf.AddHours(-1), 600, 600, 0));
            var assumption = Assert.Single(unmeasured.Assumptions, a => a.Key == QueueNotCollected);
            Assert.DoesNotContain(measured.Assumptions, a => a.Key == QueueNotCollected);

            var shown = Shown(unmeasured);
            Assert.Contains(assumption.Sentence, shown);
            Assert.Equal("The workload keeps its weekly shape over the lookahead.", shown[0]);
            Assert.DoesNotContain(assumption.Sentence, Shown(measured));

            /* Every one of the limits' assumptions is listed, after the CPU one. */
            Assert.Equal(unmeasured.Assumptions.Select(a => a.Sentence), shown.Skip(1));
        });
    }
}
