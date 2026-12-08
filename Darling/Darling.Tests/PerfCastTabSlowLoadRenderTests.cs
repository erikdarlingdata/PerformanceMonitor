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
using System.Threading.Tasks;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11075: a PerfCast load past the slow-load threshold writes one SlowLoad line naming the server and the read that took the time, and
/// the reads the data service books on the query's clock are named in it. The read is held on a hook the test releases, and the threshold
/// is 0 ms, so every load is past it by construction and no clock decides the outcome.
/// </summary>
public sealed class PerfCastTabSlowLoadRenderTests
{
    private static readonly DateTime AsOf = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private static CpuProjection Projection()
    {
        var hours = Enumerable.Range(0, 24)
            .Select(i => new CpuProjectionHour(AsOf.AddHours(i), 40, 30, 35, 45, 30, 50))
            .ToList();
        var summary = new PerfCastSummary(
            new PerfCastSubject("server", "Sales"),
            52.5,
            new PerfCastLimit("cpu", 80, "percent of today's CPUs", "80% of today's 8 CPUs"),
            new PerfCastHeadroom(PerfCastHeadroomState.NotReached, "queries", null, 1, null, "Headroom sentence."),
            Array.Empty<PerfCastAssumption>(),
            false,
            null);
        return new CpuProjection(null, 8, 4, 1, 63, hours, Array.Empty<CpuCountChange>(), null, null, null, summary, true);
    }

    [Fact]
    public void ALoadPastTheThreshold_WritesOneSlowLoadLine_NamingTheServerAndTheReads()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab { SlowThresholdMs = 0 };
            var lines = new List<string>();
            tab.SlowLoadSink = lines.Add;
            var held = new TaskCompletionSource<ViewerPerfCastRead>(TaskCreationOptions.RunContinuationsAsynchronously);
            var planRisk = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            tab.InitializeWith(
                new[] { new DarlingServer(5, "Sales", "Sales", true, null) },
                (query, token) =>
                {
                    /* The data service books its own reads on the query's clock: one stands in here. */
                    Assert.NotNull(query.Timer);
                    _ = query.Timer.Track("perfcast plan risk read", planRisk.Task);
                    return held.Task;
                });

            var load = tab.LoadProjectionAsync();
            planRisk.SetResult(0);
            held.SetResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Projection()));
            await load;

            var line = Assert.Single(lines);
            Assert.StartsWith("slow load: PerfCast > Sales took ", line, StringComparison.Ordinal);
            Assert.Contains("perfcast projection read ", line, StringComparison.Ordinal);
            Assert.Contains("perfcast plan risk read ", line, StringComparison.Ordinal);
            Assert.Contains("show projection ", line, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void ALoadUnderTheThreshold_WritesNoLine()
    {
        StaTestThread.Run(async () =>
        {
            var tab = new PerfCastTab { SlowThresholdMs = int.MaxValue };
            var lines = new List<string>();
            tab.SlowLoadSink = lines.Add;
            tab.InitializeWith(
                new[] { new DarlingServer(5, "Sales", "Sales", true, null) },
                (_, _) => Task.FromResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Projection())));

            await tab.LoadProjectionAsync();
            Assert.Empty(lines);
        });
    }
}
