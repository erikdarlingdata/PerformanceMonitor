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
/// #7386: a web viewer line chart over a range longer than the server's history starts its time axis where the server's data
/// starts, so a server with three hours of history under "Past day" does not spend seven eighths of the plot on empty time.
/// The picked start stays the floor, a chart never hides a point it plotted, and a zoomed window is exact. These run the
/// shipped <c>charts.js</c> and <c>util.js</c> under Node (<c>web-chart-data-start-harness.mjs</c>); a point's place is its
/// fraction of the plot width, 0 at the left edge and 1 at the right. Node is skipped when it is not installed.
/// </summary>
public sealed class WebChartDataStartBehaviourTests
{
    private static readonly Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-chart-data-start-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped chart script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the chart data start harness did not finish in 20 s");
            }

            Assert.True(proc.ExitCode == 0, "the chart data start harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n')[0]);
            return doc.RootElement.Clone();
        }
    }

    private static double First(JsonElement r, string name) => r.GetProperty(name).GetProperty("first").GetDouble();

    /// <summary>The report's case: three hours of history under a 24 hour window. Without the data start the line sits in the right
    /// eighth (first point at 0.875 of the width); with it the line fills the plot, at 1,000 px and at 500 px.</summary>
    [Fact]
    public void AChartWhoseDataStartsLate_HasNoDeadSpaceOnTheLeft()
    {
        var r = Run();
        Assert.InRange(First(r, "noClaim"), 0.87, 0.88);
        Assert.InRange(First(r, "late"), 0.0, 0.03);
        Assert.InRange(First(r, "lateNarrow"), 0.0, 0.03);
        Assert.Equal(1.0, r.GetProperty("late").GetProperty("last").GetDouble(), 3);
        // Every point is still drawn: the axis changed, the data did not.
        Assert.Equal(r.GetProperty("noClaim").GetProperty("count").GetInt32(), r.GetProperty("late").GetProperty("count").GetInt32());
    }

    /// <summary>A server with data for the whole range draws as it does without a claim, and a page that dropped the claim
    /// (any other page) keeps the picked window.</summary>
    [Fact]
    public void AServerWithDataForTheWholeRange_DrawsAsBefore_AndNoClaimKeepsThePickedWindow()
    {
        var r = Run();
        Assert.True(r.GetProperty("fullSame").GetBoolean());
        Assert.Equal(0.0, r.GetProperty("fullFirst").GetDouble(), 6);
        Assert.InRange(First(r, "dropped"), 0.87, 0.88);
    }

    /// <summary>A point older than the server's data start (another relation with its own retention) is plotted inside the
    /// plot, not cut off the left edge: the axis moves back to it, and the picked start stays the floor.</summary>
    [Fact]
    public void AChartWithAnOlderPlottedPoint_IsNotTrimmed()
    {
        var r = Run();
        Assert.InRange(First(r, "olderPoint"), 0.0, 0.03);
        Assert.Equal(41, r.GetProperty("olderPoint").GetProperty("count").GetInt32());
    }

    /// <summary>A zoomed chart is exact: the window is marked exact, and a point three hours back in a window of four hours
    /// back to one hour back sits a third of the way in, whatever the server's data start is.</summary>
    [Fact]
    public void AZoomedChart_IsNeverTrimmed()
    {
        var r = Run();
        Assert.InRange(First(r, "zoomed"), 0.33, 0.34);
        Assert.Equal(First(r, "zoomed"), First(r, "zoomedNoClaim"), 6);
        Assert.True(r.GetProperty("zoomApplied").GetProperty("exact").GetBoolean());
    }

    /// <summary>#13035: a bucket that starts before the picked window and reaches into it is drawn at the left edge, alone or as the start of the line,
    /// and its tooltip keeps its own start time. A zoomed chart leaves its neighbour point outside the plot.</summary>
    [Fact]
    public void ABucketThatStartsBeforeTheWindow_IsDrawnAtItsLeftEdge_WithItsOwnTime()
    {
        var r = Run();
        var alone = r.GetProperty("reachesIn");
        Assert.Equal(0.0, Assert.Single(alone.GetProperty("dots").EnumerateArray()).GetDouble(), 6);
        Assert.Equal(r.GetProperty("reachesInTime").GetString(), alone.GetProperty("time").GetString());
        Assert.Equal(0.0, r.GetProperty("reachesInLine").GetProperty("line").GetProperty("first").GetDouble(), 6);
        Assert.True(r.GetProperty("reachesInZoomed").GetProperty("line").GetProperty("first").GetDouble() < 0);
    }

    /// <summary>#13035: a bucket drawn at the left edge is closer to its neighbour than one bucket. The two share the room there, neither covers
    /// the other, and every later stacked bar stays as wide.</summary>
    [Theory]
    [InlineData("barsReachIn")]
    [InlineData("barsReachInLate")]
    public void ABucketThatStartsBeforeTheWindow_CoversNoOtherStackedBar_AndLeavesThemAsWide(string name)
    {
        var r = Run();
        (double X, double Width)[] Bars(string of) => r.GetProperty(of).EnumerateArray()
            .Select(b => (b.GetProperty("x").GetDouble(), b.GetProperty("width").GetDouble())).ToArray();
        var inside = Bars("barsInside");
        var reachIn = Bars(name);
        var full = inside[0].Width;
        Assert.Equal(24, inside.Length);
        Assert.Equal(25, reachIn.Length);
        Assert.All(inside.Concat(reachIn.Skip(2)), b => Assert.Equal(full, b.Width, 6));
        Assert.All(reachIn.Take(2), b => Assert.InRange(b.Width, (full / 2) - 1e-6, full + 1e-6));
        Assert.All(reachIn.Zip(reachIn.Skip(1)), pair => Assert.True(pair.First.X + pair.First.Width <= pair.Second.X + 1e-6, $"{pair.First} covers {pair.Second}"));
    }

    private static string[] Notes(JsonElement r, string name) =>
        r.GetProperty("notes").GetProperty(name).EnumerateArray().Select(n => n.GetString()!).ToArray();

    /// <summary>#13022: a line panel whose axis was trimmed inside the picked range says where its data starts, once for the charts of one
    /// read. An axis over the whole range shows the empty span, and a zoomed one is the span the reader asked for, so neither says it.</summary>
    [Fact]
    public void ALinePanel_SaysWhereItsDataStarts_OnlyWhenItsAxisWasTrimmed()
    {
        var r = Run();
        var start = r.GetProperty("notes").GetProperty("start").GetString()!;
        foreach (var name in new[] { "trimmed", "tool", "pair", "pairFirstZoomed", "noNote", "noNotePair", "laterStart" })
        {
            Assert.Contains(start, Assert.Single(Notes(r, name)), StringComparison.Ordinal);
        }

        Assert.True(r.GetProperty("notes").GetProperty("zoomHeld").GetBoolean());
        foreach (var name in new[] { "whole", "olderServer", "optedOut", "pairWhole", "zoomed", "noStart", "startAtWindow" })
        {
            Assert.Empty(Notes(r, name));
        }
    }

    /// <summary>#13022: the note follows the chart between two loads: a brushed zoom hides it, a reset brings it back, and the charts of one
    /// read still show one.</summary>
    [Fact]
    public void TheDataStartNote_FollowsAZoomAndItsReset()
    {
        var r = Run();
        var start = r.GetProperty("notes").GetProperty("start").GetString()!;
        foreach (var name in new[] { "reset", "resetAgain", "pairReset", "underReset" })
        {
            Assert.Contains(start, Assert.Single(Notes(r, name)), StringComparison.Ordinal);
        }

        Assert.True(r.GetProperty("notes").GetProperty("brushHeld").GetBoolean());
        Assert.Empty(Notes(r, "brushed"));
        Assert.Empty(Notes(r, "underZoomed"));
    }

    /// <summary>The twin of ChartAxisStart.XStart: the later of the picked start and the data start less a run-in, never before the
    /// picked start, and no change for a missing start, one at the end, or one that leaves under 30 minutes.</summary>
    [Fact]
    public void XStartMs_IsTheTwinOfTheDesktopRule()
    {
        var pure = Run().GetProperty("pure");
        // 24 hours, data from 3 hours back: 21 hours in, less a fiftieth of the 3 hours shown (3.6 minutes).
        Assert.InRange(pure.GetProperty("late").GetDouble(), 1256.3, 1256.5);
        Assert.True(pure.GetProperty("older").GetBoolean());
        Assert.True(pure.GetProperty("none").GetBoolean());
        Assert.True(pure.GetProperty("atEnd").GetBoolean());
        Assert.True(pure.GetProperty("aMinuteAgo").GetBoolean());
    }
}
