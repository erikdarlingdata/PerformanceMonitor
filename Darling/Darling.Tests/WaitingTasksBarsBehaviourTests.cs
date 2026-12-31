/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #7571: the Blocking tab's Waiting Tasks and Blocked Sessions charts read one row per (collection time, wait type) and per
/// (collection time, database). They are drawn as one bar per collection time with a segment per group, not as one line through every
/// row, and the Wait Stats tab's Waiting Tasks grid carries <c>thread_count</c>. The shipped page runs under Node
/// (<c>waiting-tasks-bars-harness.mjs</c>) against a scripted <c>/api/read</c>; Node is skipped when it is not installed.
/// </summary>
public sealed class WaitingTasksBarsBehaviourTests
{
    private static readonly ScenarioRuns Harness = new(RunHarness);

    private static JsonElement Run(string scenario) => Harness.Get(scenario);

    private static JsonElement RunHarness(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "waiting-tasks-bars-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(scenario);

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the waiting tasks bars harness did not finish in 30 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the waiting tasks bars harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static int[] Ints(JsonElement chart, string key) => chart.GetProperty(key).EnumerateArray().Select(e => e.GetInt32()).ToArray();

    private static string[] Text(JsonElement chart) => chart.GetProperty("text").EnumerateArray().Select(e => e.GetString() ?? "").ToArray();

    [Fact]
    public void WaitingTasks_TwoWaitTypesAtOneTime_AreOneBarWithTwoSegments_NotALine()
    {
        var waiting = Run("default").GetProperty("waiting");

        // Three collection times, so three bars, and the time that had two wait types stacks two segments.
        Assert.Equal(0, waiting.GetProperty("lines").GetInt32());
        Assert.Equal(3, waiting.GetProperty("barColumns").GetInt32());
        Assert.Equal(new[] { 2, 1, 1 }, Ints(waiting, "segmentsPerColumn"));
        // The wait type names the segment in the legend.
        Assert.Contains("CXCONSUMER", Text(waiting));
        Assert.Contains("LATCH_EX", Text(waiting));
        Assert.Contains("PREEMPTIVE_OS_CREATEFILE", Text(waiting));
    }

    [Fact]
    public void BlockedSessions_TwoDatabasesAtOneTime_AreOneBarWithTwoSegments_NotALine()
    {
        var blocked = Run("default").GetProperty("blocked");

        Assert.Equal(0, blocked.GetProperty("lines").GetInt32());
        Assert.Equal(2, blocked.GetProperty("barColumns").GetInt32());
        Assert.Equal(new[] { 2, 1 }, Ints(blocked, "segmentsPerColumn"));
        Assert.Contains("Sales", Text(blocked));
        Assert.Contains("Orders", Text(blocked));
    }

    [Fact]
    public void BothCharts_SayInTheirHeadingThatABarIsAnAverage()
    {
        /* #13875: the grouped legend lists wait types and databases, so the series label that says average is not drawn. */
        var run = Run("default");
        foreach (var chart in new[] { "waiting", "blocked" })
        {
            Assert.Contains("average per collection", run.GetProperty(chart).GetProperty("heading").GetString()!, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public void ABarIsWideEnoughToSee_AndNeverASlab()
    {
        var run = Run("default");

        foreach (var chart in new[] { run.GetProperty("waiting"), run.GetProperty("blocked") })
        {
            var widths = Ints(chart, "widths");
            Assert.NotEmpty(widths);
            Assert.All(widths, w => Assert.InRange(w, 8, 64));
        }
    }

    [Fact]
    public void CollectionsAMinuteApartInADayWindow_StillDrawBarsYouCanSee()
    {
        var waiting = Run("close").GetProperty("waiting");

        Assert.Equal(3, waiting.GetProperty("barColumns").GetInt32());
        // The tightest gap (one minute in 24 hours) is well under a pixel; the floor keeps each bar at 8 px.
        Assert.All(Ints(waiting, "widths"), w => Assert.True(w >= 8, "a bar one minute from its neighbour was " + w + " px wide, under the 8 px floor"));
    }

    [Fact]
    public void ALoneCollectionInADayWindow_IsOneBarNoWiderThan64Px_NotASlabAcrossThePlot()
    {
        var waiting = Run("lone").GetProperty("waiting");

        Assert.Equal(1, waiting.GetProperty("barColumns").GetInt32());
        /* #7684 item 10: one sample on a day axis is one collection wide, which is the 8 px floor, not the 64 px a bar takes when it has no
        neighbour to measure (about an hour and a half of the axis for one 2 ms wait). */
        Assert.All(Ints(waiting, "widths"), w => Assert.True(w >= 8 && w <= 12, "a lone bar was " + w + " px wide, not the 8 px floor"));
    }

    /// <summary>#13897: a few far-apart buckets with data draw bars one bucket wide, the same as one bucket alone, not 64 px slabs.</summary>
    [Fact]
    public void FarApartBuckets_DrawBarsOneBucketWide_NotTheWidestBar()
    {
        foreach (var chart in new[] { "waiting", "blocked" })
        {
            var two = Ints(Run("sparse").GetProperty(chart), "widths");
            // 15 minutes of a 24 hour axis: one width for both bars, the same as a single bar's.
            Assert.Equal(Ints(Run("sparseOne").GetProperty(chart), "widths"), two);
            Assert.InRange(Assert.Single(two), 8, 12);
            // An hour of the same axis is about four times as wide, and still not the 64 px the gap between the two would allow.
            Assert.InRange(Assert.Single(Ints(Run("sparseHour").GetProperty(chart), "widths")), 25, 45);
        }
    }

    [Fact]
    public void ABucketInEveryStep_DrawsTheSameBars_WhetherOrNotTheReplyStatesTheWidth()
    {
        foreach (var chart in new[] { "waiting", "blocked" })
        {
            Assert.Equal(Ints(Run("denseUnstated").GetProperty(chart), "widths"), Ints(Run("dense").GetProperty(chart), "widths"));
        }
    }

    [Fact]
    public void ACustomViewStackedBar_IsSizedByTheBucketItsReplyStates()
    {
        var bars = Run("composed").GetProperty("bars").EnumerateArray().ToArray();

        // One hour of a 72 hour axis is about the 8 px floor to 14 px, and the gap between the two would allow 64 px.
        Assert.Equal(2, bars.Length);
        Assert.All(bars, b => Assert.InRange(b.GetProperty("width").GetDouble(), 8, 16));
    }

    [Fact]
    public void AZoomedBarChart_DrawsNoRowOutsideTheRange_ButKeepsABucketThatReachesIn_AndALineKeepsItsNeighbours()
    {
        // A row 9 hours before and one 8 hours after a two hour zoom: only the row inside is a bar.
        var zoom = Run("zoom");
        Assert.Single(zoom.GetProperty("bars").EnumerateArray());
        Assert.Equal(new[] { 3 }, Ints(zoom, "linePoints"));

        // The hour bucket that starts half an hour before the zoom is drawn at its start, beside the row inside. The one 11 hours before is not.
        var bars = Run("zoomReach").GetProperty("bars").EnumerateArray().ToArray();
        Assert.Equal(2, bars.Length);
        Assert.True(bars[0].GetProperty("x").GetDouble() < bars[1].GetProperty("x").GetDouble() - 100);
    }

    /// <summary>#13897: the last bar is moved back into the plot, and does not cover the bar before it.</summary>
    [Fact]
    public void AZoomThatEndsEarlyInAnHour_DrawsThatHoursBarBesideTheOneBefore()
    {
        var bars = Run("zoomEnd").GetProperty("bars").EnumerateArray().Select(b => (X: b.GetProperty("x").GetDouble(), Width: b.GetProperty("width").GetDouble())).ToArray();

        Assert.Equal(4, bars.Length);
        Assert.All(bars, b => Assert.InRange(b.Width, 30, 64));
        Assert.All(bars.Zip(bars.Skip(1)), pair => Assert.True(pair.First.X + pair.First.Width <= pair.Second.X + 0.01, "a bar covers the one before it"));

        // A last hour of zero has no bar, so the one before it keeps its width.
        var quiet = Run("zoomEndZero").GetProperty("bars").EnumerateArray().Select(b => b.GetProperty("width").GetDouble()).ToArray();
        Assert.Equal(3, quiet.Length);
        Assert.Equal(bars[0].Width, quiet[2], 2);
    }

    /// <summary>#13998: a row of zero draws no bar, so the bars beside it at the axis start and end keep their whole width.</summary>
    [Theory]
    [InlineData("zeroStart")]
    [InlineData("zeroAfterStart")]
    [InlineData("zeroBeforeLast")]
    public void ARowOfZeroAtAnEdge_TakesNoRoomFromItsNeighbour(string scenario)
    {
        var bars = Run(scenario).GetProperty("bars").EnumerateArray().Select(b => (X: b.GetProperty("x").GetDouble(), Width: b.GetProperty("width").GetDouble())).ToArray();

        Assert.Equal(5, bars.Length);
        Assert.All(bars, b => Assert.Equal(bars[2].Width, b.Width, 2));
        Assert.All(bars.Zip(bars.Skip(1)), pair => Assert.True(pair.First.X + pair.First.Width <= pair.Second.X + 0.01, "a bar covers the one before it"));
    }

    [Fact]
    public void MoreThanEightWaitTypes_FoldTheSmallestIntoOther_SoTheBarKeepsItsWholeHeight()
    {
        var waiting = Run("many").GetProperty("waiting");

        Assert.Equal(1, waiting.GetProperty("barColumns").GetInt32());
        Assert.Equal(new[] { 8 }, Ints(waiting, "segmentsPerColumn"));
        Assert.Contains("(other)", Text(waiting));
    }

    [Fact]
    public void BlockedSessions_DatabasesNamedLikeTheTimeColumnAndThePrototype_AreSegmentsOfTheirOwn()
    {
        // A database is data: one named collection_time must not overwrite the bar's time, and one named __proto__ must not be
        // assigned to the point's prototype. At the first time Sales has 1 blocked session, collection_time 2 and __proto__ 3.
        var blocked = Run("names").GetProperty("blocked");
        var run = Run("names");

        Assert.Equal(2, blocked.GetProperty("barColumns").GetInt32());
        Assert.Equal(new[] { 3, 1 }, Ints(blocked, "segmentsPerColumn"));
        // Segment heights are proportional to the counts: 1 : 2 : 3, smallest first (Sales, collection_time, __proto__).
        var heights = blocked.GetProperty("heights").EnumerateArray().Select(e => e.GetDouble()).ToArray();
        Assert.Equal(3, heights.Length);
        Assert.Equal(2.0, heights[1] / heights[0], 2);
        Assert.Equal(3.0, heights[2] / heights[0], 2);
        // The legend names each database as it is spelled.
        Assert.Contains("collection_time", Text(blocked));
        Assert.Contains("__proto__", Text(blocked));
        Assert.Contains("Sales", Text(blocked));
        // Hovering the first bar names its real time and gives each database its own count.
        Assert.Equal(run.GetProperty("expectedTime").GetString(), run.GetProperty("tooltipTime").GetString());
        var rows = run.GetProperty("tooltipRows").EnumerateArray()
            .Select(r => r.EnumerateArray().Select(e => e.GetString()).ToArray()).ToDictionary(r => r[0]!, r => r[1]);
        Assert.Equal("2", rows["collection_time"]);
        Assert.Equal("3", rows["__proto__"]);
        Assert.Equal("1", rows["Sales"]);
    }

    /// <summary>
    /// #7877: <c>blocked_count</c> is a bucket mean, so a database blocked in 2 of 5 collections is 0.4. The hover prints it to one decimal,
    /// the way the other mean panels do: a whole-number format printed that as 0 and 1.5 as 2.
    /// </summary>
    [Fact]
    public void BlockedSessions_AreBucketMeans_SoTheTooltipShowsOneDecimal()
    {
        var run = Run("mean");

        var rows = run.GetProperty("tooltipRows").EnumerateArray()
            .Select(r => r.EnumerateArray().Select(e => e.GetString()).ToArray()).ToDictionary(r => r[0]!, r => r[1]);
        Assert.Equal("0.4", rows["Sales"]);
        Assert.Equal("1.5", rows["Orders"]);
    }

    /// <summary>
    /// #7974: the mean is over every collection that ran in the bucket, so a database blocked in 1 of 60 collections is 0.017. A one-decimal
    /// format printed that as "0.0", the same as a database that never blocked.
    /// </summary>
    [Fact]
    public void BlockedSessions_ASporadicDatabase_ReadsItsSmallNonzeroMean_NeverZero()
    {
        var run = Run("mean");

        var rows = run.GetProperty("tooltipRows").EnumerateArray()
            .Select(r => r.EnumerateArray().Select(e => e.GetString()).ToArray()).ToDictionary(r => r[0]!, r => r[1]);
        Assert.Equal("0.017", rows["Billing"]);
    }

    [Fact]
    public void WaitingTasksGrid_ShowsThreadCount_BesideTheDuration()
    {
        var run = Run("grid");
        var headers = run.GetProperty("headers").EnumerateArray().Select(e => e.GetString()).ToList();

        var duration = headers.IndexOf("Duration");
        Assert.True(duration >= 0, "the grid lost its Duration column");
        Assert.Equal("Threads", headers[duration + 1]);
        Assert.Contains("2", run.GetProperty("cells").EnumerateArray().Select(e => e.GetString()));
    }
}
