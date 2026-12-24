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
/// What the web Memory tab's pressure events panels draw, from the shipped <c>server-tabs.js</c> run under Node
/// (<c>web-memory-pressure-harness.mjs</c>) against the rows <c>get_memory_pressure_events</c> sends: the samples are
/// counted per hour the way the desktop chart counts them (indicator 2 medium, 3 and above severe, per source), hours
/// with no sample are drawn as 0 across the window, and the notice says what a 0 means. Node is skipped when it is not
/// installed.
/// </summary>
public sealed class WebMemoryPressureChartBehaviourTests
{
    private static JsonElement Run(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-memory-pressure-harness.mjs"));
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
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the memory pressure harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the memory pressure harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            var result = doc.RootElement.Clone();
            Assert.Empty(result.GetProperty("errors").EnumerateArray());
            Assert.Empty(result.GetProperty("rejections").EnumerateArray());
            return result;
        }
    }

    [Fact]
    public void Samples_AreCountedPerHour_ByPressureSourceAndSeverity()
    {
        var chart = Run("counts").GetProperty("charts")[0];
        var rows = chart.GetProperty("points").EnumerateArray()
            .Select(p => p.EnumerateArray().Select(v => v.ValueKind == JsonValueKind.Number ? v.GetInt32() : -1).Skip(1).ToArray())
            .ToArray();

        // Hours oldest first: [sql medium, sql severe, os medium, os severe]. One sample 3 hours back; an hour 1 back holds
        // a SQL medium, a SQL severe with OS medium, and an OS severe; the OS-only normal sample is not drawn.
        Assert.Contains(new[] { 1, 0, 0, 0 }, rows);
        Assert.Contains(new[] { 1, 1, 1, 1 }, rows);
        Assert.Equal(2, rows.Count(r => r.Sum() > 0));
        Assert.Equal(4, chart.GetProperty("series").GetArrayLength());
        Assert.Equal("events", chart.GetProperty("unit").GetString());
        Assert.Equal("stacked-bar", chart.GetProperty("mode").GetString());
    }

    /// <summary>#7691: a server with several memory nodes stores one record per node for the same event. The chart counts an event
    /// once: rows at one second with one notification, or 1 ms apart in one second, are one; two notifications at one second are two.</summary>
    [Fact]
    public void RecordsOfOneEventOnSeveralNodes_AreCountedOnce_ButTwoNotificationsAreTwo()
    {
        var chart = Run("nodes").GetProperty("charts")[0];
        var rows = chart.GetProperty("points").EnumerateArray()
            .Select(p => p.EnumerateArray().Select(v => v.ValueKind == JsonValueKind.Number ? v.GetInt32() : -1).Skip(1).ToArray())
            .Where(r => r.Sum() > 0)
            .Select(r => r[0])
            .ToArray();

        // Hours oldest first, SQL medium count: 1 (same second twice), 2 (two notifications), 1 (1 ms apart).
        Assert.Equal(new[] { 1, 2, 1 }, rows);
    }

    [Fact]
    public void HoursWithNoSample_AreDrawnAsZero_AcrossTheWindow_AndTheNoticeSaysWhatAZeroMeans()
    {
        var r = Run("counts");
        var points = r.GetProperty("charts")[0].GetProperty("points");

        // A 6 hour window is 7 hourly buckets whether or not an event fell in them.
        Assert.InRange(points.GetArrayLength(), 6, 8);
        var zero = points.EnumerateArray().Count(p => p.EnumerateArray().Skip(1).All(v => v.GetInt32() == 0));
        Assert.True(zero >= 4, "empty hours must be present as 0");
        // #7558: the note only explains what a 0 hour means, so it is the quiet caption, not the yellow notice.
        var notice = Assert.Single(r.GetProperty("captions").EnumerateArray()).GetString()!;
        Assert.Contains("an hour with none draws no bar", notice, StringComparison.Ordinal);
        Assert.Contains("before collection began", notice, StringComparison.Ordinal);
    }

    [Fact]
    public void ASampleThatNeverReachedMedium_IsNotDrawn_ButTheTableStillListsIt()
    {
        var r = Run("quiet");
        Assert.Empty(r.GetProperty("charts").EnumerateArray());
        Assert.Equal(2, r.GetProperty("tableRows").GetInt32());
        Assert.Contains(r.GetProperty("empties").EnumerateArray(), e => e.GetString()!.Contains("reached medium pressure", StringComparison.Ordinal)
            && e.GetString()!.Contains("before collection began", StringComparison.Ordinal));
    }

    /// <summary>#13021: a chart with nothing to draw says what was not watched in place of its own claim.</summary>
    [Theory]
    [InlineData("quietpartly", "was watched", 1)]
    [InlineData("unwatched", "did not run in this range", 2)]
    public void ARangeNotWatchedToItsEnd_TakesTheChartsClaimAway(string scenario, string said, int panelsWithIt)
    {
        var r = Run(scenario);
        Assert.Empty(r.GetProperty("charts").EnumerateArray());
        var empties = r.GetProperty("empties").EnumerateArray().Select(e => e.GetString()!).ToArray();
        Assert.Equal(panelsWithIt, empties.Count(e => e.Contains(said, StringComparison.Ordinal)));
        Assert.DoesNotContain(empties, e => e.Contains("healthy state", StringComparison.Ordinal) || e.Contains("reached medium pressure", StringComparison.Ordinal));
    }

    [Fact]
    public void ADataAnswerThatCarriesAWindowNote_DrawsItOnTheGrid_AndNotOnTheChart()
    {
        var r = Run("floor");
        var notes = r.GetProperty("notices").EnumerateArray().Select(n => n.GetString()!).Where(n => n.Contains("partial window", StringComparison.OrdinalIgnoreCase)).ToArray();
        Assert.Single(notes);
        Assert.Equal(1, r.GetProperty("tableRows").GetInt32());
    }

    [Fact]
    public void AnEmptyAnswer_DrawsNoChart_AndOneRead_FeedsBothPanels()
    {
        var r = Run("empty");
        Assert.Empty(r.GetProperty("charts").EnumerateArray());
        Assert.Contains(r.GetProperty("empties").EnumerateArray(), e => e.GetString()!.Contains("healthy state", StringComparison.Ordinal)
            && e.GetString()!.Contains("before collection began", StringComparison.Ordinal));
        Assert.Single(r.GetProperty("fetches").EnumerateArray());
    }

    [Fact]
    public void AnAnswerThatReadNothing_IsNotShownAsNoPressure_OnEitherPanel()
    {
        var empties = Run("unavailable").GetProperty("empties").EnumerateArray().Select(e => e.GetString()!).ToArray();

        Assert.Equal(2, empties.Length);
        Assert.All(empties, e => Assert.StartsWith("Nothing was collected in this window", e, StringComparison.Ordinal));
    }

    [Fact]
    public void TheGrid_ShowsANodeColumn_OnlyWhenTheRowsInViewHoldMoreThanOneNode()
    {
        // #7691: one event is stored once per memory node, so on a multi-node server the twin rows need the node to tell them apart.
        var two = Run("twonodes");
        var heads = two.GetProperty("tableHeads").EnumerateArray().Select(h => h.GetString()!).ToArray();
        Assert.Equal(new[] { "Time", "Notification", "Node", "SQL Server process", "Operating system" }, heads);
        var cells = two.GetProperty("tableCells").EnumerateArray()
            .Select(row => row.EnumerateArray().Select(c => c.GetString()!).ToArray()).ToArray();
        Assert.Equal(2, cells.Length);
        Assert.Equal(new[] { "0", "1" }, cells.Select(c => c[2]).OrderBy(n => n, StringComparer.Ordinal).ToArray());

        // One node on every row, or no node at all (rows stored before the column), is not worth a column.
        var one = Run("onenode");
        Assert.DoesNotContain("Node", one.GetProperty("tableHeads").EnumerateArray().Select(h => h.GetString()!));
        Assert.Equal(3, one.GetProperty("tableRows").GetInt32());
    }

    [Fact]
    public void ThePlanCachePanels_SayTheyShowOneSnapshot_NotTheWindow()
    {
        var heads = Run("plancache").GetProperty("panelHeads").EnumerateArray().Select(h => h.GetString()!).ToArray();
        foreach (var title in new[] { "Plan Cache", "Plan Cache by Type" })
        {
            // The tab also draws a Plan Cache size trend over the window, whose heading is rightly just the range: look at the snapshot panels only.
            var head = Assert.Single(heads, h => h.StartsWith(title + " latest snapshot", StringComparison.Ordinal));
            Assert.Contains("latest snapshot", head, StringComparison.Ordinal);
            Assert.DoesNotContain("last 24 hours", head, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void TheGrid_ListsTheNewestSampleFirst_WhileTheReadStaysOldestFirst()
    {
        // #7578: the read sends oldest first. The "counts" scenario's oldest sample is process Medium, system Normal and its newest
        // is process Normal, system Severe, so the first grid row must be the newest.
        var cells = Run("counts").GetProperty("tableCells").EnumerateArray()
            .Select(row => row.EnumerateArray().Select(c => c.GetString()!).ToArray()).ToArray();
        Assert.Equal(5, cells.Length);
        Assert.Equal(new[] { "Normal", "Severe" }, cells[0].TakeLast(2).ToArray());
        Assert.Equal(new[] { "Medium", "Normal" }, cells[^1].TakeLast(2).ToArray());
    }
}
