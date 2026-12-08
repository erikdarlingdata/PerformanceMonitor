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
    public void ASupersededLoadWhoseReadReturns_StillWritesItsLine_WithItsOpenReadMarked()
    {
        StaTestThread.Run(async () =>
        {
            /* The first pick's read ignores its token and is held, so it returns normally after a second pick has taken over. Its own side
               read is never finished, so only a line from the first load names it, marked stopped by a newer pick. */
            var tab = new PerfCastTab { SlowThresholdMs = 0 };
            var lines = new List<string>();
            tab.SlowLoadSink = lines.Add;
            var held = new TaskCompletionSource<ViewerPerfCastRead>(TaskCreationOptions.RunContinuationsAsynchronously);
            var neverEnds = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            var calls = 0;
            tab.InitializeWith(
                new[] { new DarlingServer(5, "Sales", "Sales", true, null) },
                (query, token) =>
                {
                    if (++calls == 1)
                    {
                        _ = query.Timer!.Track("first pick side read", neverEnds.Task);
                        return held.Task;
                    }

                    return Task.FromResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Projection()));
                });

            var first = tab.LoadProjectionAsync();
            await tab.LoadProjectionAsync();
            held.SetResult(new ViewerPerfCastRead(ViewerPerfCastRead.Data, null, Projection()));
            await first;

            Assert.Equal(2, calls);
            Assert.Equal(2, lines.Count);
            var firstLine = Assert.Single(lines, l => l.Contains("first pick side read ", StringComparison.Ordinal));
            Assert.Contains("(stopped by a newer pick)", firstLine, StringComparison.Ordinal);
            Assert.DoesNotContain("show projection ", firstLine, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void ASupersededLoadsReadThatEndedBeforeItsWatcherBookedIt_IsNotMarkedStopped()
    {
        /* #11075: the watcher of a read that has already ended is held back on the clock's booking gate, so the read is still in flight
           on the clock when the superseded load finishes. Only the read still out is marked stopped by a newer pick. */
        var bookings = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timer = new ViewerLoadTimer(0) { BookingGate = bookings.Task };
        _ = timer.Track("perfcast projection read", Task.FromResult(1));
        _ = timer.Track("still out", new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously).Task);

        timer.MarkSuperseded();
        var line = timer.Finish("PerfCast");
        bookings.SetResult();

        Assert.NotNull(line);
        Assert.Contains("perfcast projection read ", line, StringComparison.Ordinal);
        Assert.Contains(" ms (stopped by a newer pick)", line, StringComparison.Ordinal);
        Assert.Single(System.Text.RegularExpressions.Regex.Matches(line, System.Text.RegularExpressions.Regex.Escape("(stopped by a newer pick)")));
        Assert.Matches(@"still out \d+ ms \(stopped by a newer pick\)", line);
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
