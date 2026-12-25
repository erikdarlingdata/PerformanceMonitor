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
/// The web Query Heatmap colour grid (#6293), run under Node (<c>web-query-heatmap-harness.mjs</c>) with the shipped page script on a
/// fake DOM: how the read's cells are laid out by time and magnitude bucket, the shade each count gets, what hover and a click show,
/// and that "Show Active Queries at This Time" opens the Active Queries tab at the cell's time. Node is skipped when it is not installed.
/// </summary>
public sealed class WebQueryHeatmapBehaviourTests
{
    private static readonly ScenarioRuns Harness = new(RunHarness);

    private static JsonElement Run(string scenario) => Harness.Get(scenario);

    private static JsonElement RunHarness(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-query-heatmap-harness.mjs"));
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
                Assert.Fail("the query heatmap harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the query heatmap harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    /// <summary>
    /// Three cells (14:00, 14:05 and 14:20) become 5 time columns by 7 magnitude rows: the two quiet bins between are empty columns, not
    /// squeezed out, and each count's shade rises with the count while an empty cell stays 0, so "no query" is never the lightest shade.
    /// </summary>
    [Fact]
    public void TheCellsLayOutOnATimeByMagnitudeGrid_WithQuietBinsKeptAsEmptyColumns_AndShadesThatRiseWithTheCount()
    {
        var r = Run("model");

        Assert.Equal(5, r.GetProperty("columns").GetInt32());
        Assert.Equal(7, r.GetProperty("rows").GetInt32());
        Assert.Equal(3, r.GetProperty("filled").GetInt32());
        Assert.True(r.GetProperty("gapColumnsEmpty").GetBoolean());
        Assert.Equal(40, r.GetProperty("max").GetInt32());

        var low = r.GetProperty("shadeLow").GetInt32();
        var mid = r.GetProperty("shadeMid").GetInt32();
        var high = r.GetProperty("shadeHigh").GetInt32();
        Assert.True(low >= 1 && low < mid && mid < high && high == 8, $"low {low}, mid {mid}, high {high}");
        Assert.Equal(0, r.GetProperty("shadeOfZero").GetInt32());
        Assert.Equal(0, r.GetProperty("shadeOfNull").GetInt32());
        Assert.Equal(8, r.GetProperty("shadeOfOneOfOne").GetInt32());
        Assert.True(r.GetProperty("monotone").GetBoolean());
        Assert.True(r.GetProperty("empty").GetBoolean());
    }

    /// <summary>
    /// The bin is the Viewer's 5 minutes up to a day (#11775: 288 columns by 7 rows, the 2016 cells the read allows, served from the
    /// built hourly cells), then widens so a window stays near 144 columns (the read keeps the newest cells first). The metric picker is the Viewer's, minus logical reads.
    /// </summary>
    [Fact]
    public void TheBinWidthWidensWithTheWindow_AndTheMetricsAreTheViewersWithoutLogicalReads()
    {
        var r = Run("model");

        Assert.Equal(new[] { 5, 5, 5, 70, 1440 }, r.GetProperty("bins").EnumerateArray().Select(e => e.GetInt32()).ToArray());
        Assert.Equal(new[] { "duration", "cpu", "logical_writes", "execution_count" }, r.GetProperty("metrics").EnumerateArray().Select(e => e.GetString()).ToArray());
    }

    /// <summary>
    /// 32 of the 35 cells are empty (outlined, no shade class) and 3 are shaded; hover and click show the cell's values; the action button
    /// appears only for the clicked cell and opens Active Queries at the middle of its bin; "Show as table" swaps in the table of the same
    /// cells and back.
    /// </summary>
    [Fact]
    public void HoverShowsTheCellsValues_AClickOffersShowActiveQueriesAtThatTime_AndTheTableIsOneClickAway()
    {
        var r = Run("render");

        Assert.Equal(35, r.GetProperty("cells").GetInt32());
        Assert.Equal(32, r.GetProperty("emptyCells").GetInt32());
        Assert.Equal(3, r.GetProperty("shaded").GetInt32());

        var hover = r.GetProperty("hoverText").GetString()!;
        Assert.Contains("100ms-1s", hover, StringComparison.Ordinal);
        Assert.Contains("40 queries", hover, StringComparison.Ordinal);
        Assert.Contains("SELECT 1", hover, StringComparison.Ordinal);
        Assert.Equal(hover, r.GetProperty("tooltip").GetString());
        Assert.True(r.GetProperty("openHiddenAtStart").GetBoolean());
        Assert.True(r.GetProperty("openHiddenOnHover").GetBoolean());
        Assert.True(r.GetProperty("afterLeave").GetBoolean());
        Assert.False(r.GetProperty("openHiddenAfterClick").GetBoolean());

        // 2026-10-21 14:05:00 UTC plus half the 5-minute bin.
        var calls = r.GetProperty("calls").EnumerateArray().ToArray();
        var call = Assert.Single(calls);
        Assert.Equal("SRV1", call.GetProperty("server").GetString());
        Assert.Equal("queries", call.GetProperty("item").GetString());
        Assert.Equal(new DateTimeOffset(2026, 10, 21, 14, 5, 0, TimeSpan.Zero).ToUnixTimeMilliseconds() + 150_000, call.GetProperty("tMs").GetInt64());

        Assert.True(r.GetProperty("gridShownAtStart").GetBoolean());
        Assert.True(r.GetProperty("tableHiddenAtStart").GetBoolean());
        Assert.True(r.GetProperty("tableShownAfterToggle").GetBoolean());
        Assert.True(r.GetProperty("gridHiddenAfterToggle").GetBoolean());
        Assert.Equal("true", r.GetProperty("pressed").GetString());
        Assert.Equal("3", r.GetProperty("tableRows").GetString());
        Assert.True(r.GetProperty("gridBack").GetBoolean());
    }

    /// <summary>
    /// #7542: the grid shares the panel's width instead of drawing 6 px cells. The label row has as many columns as the cell rows, and the
    /// table asks for at least 6 px (plus the 1 px gap) per column, so a narrow window scrolls inside the wrap instead of squeezing the
    /// columns away. Checked for a day (144 ten minute columns) and a week (144 seventy minute columns).
    /// </summary>
    [Theory]
    [InlineData("day", 144)]
    [InlineData("week", 144)]
    public void TheGridFillsThePanel_WithLabelsOverEveryColumn_AndSixPixelsAsTheMinimumPerColumn(string range, int columns)
    {
        var r = Run("layout").GetProperty(range);

        Assert.Equal(columns, r.GetProperty("cellsInRow").GetInt32());
        Assert.Equal(columns, r.GetProperty("labelColumns").GetInt32());
        Assert.False(r.GetProperty("fixedCellWidth").GetBoolean());
        Assert.Equal($"calc(var(--qh-head) + {columns * 7 + 2}px)", r.GetProperty("minWidth").GetString());
    }

    /// <summary>
    /// #7683: on a quiet server the grid ran from the first bin to the last, so one 10 minute bin was stretched across the panel as if it were
    /// a day. The columns now run across the reply's window (a day of 10 minute bins is 145 columns when the window starts and ends mid-bin),
    /// and each bin sits at its own place in it.
    /// </summary>
    [Fact]
    public void OneBinInADayWindow_IsOneColumnAtItsOwnPlace_NotTheWholePanel()
    {
        var r = Run("window");
        var one = r.GetProperty("one");

        Assert.Equal(145, one.GetProperty("columns").GetInt32());
        Assert.Equal(145, one.GetProperty("cellsInRow").GetInt32());
        Assert.Equal(r.GetProperty("windowStartMs").GetInt64(), one.GetProperty("startMs").GetInt64());
        Assert.Equal(new[] { 72 }, one.GetProperty("filledColumns").EnumerateArray().Select(e => e.GetInt32()).ToArray());
        Assert.Equal("calc(var(--qh-head) + 1017px)", one.GetProperty("minWidth").GetString());
    }

    /// <summary>#7683: bins only in the last hour sit at the right-hand end of the day, with the other columns empty on the left.</summary>
    [Fact]
    public void BinsOnlyInTheLastHour_SitAtTheEndOfTheWindow()
    {
        var last = Run("window").GetProperty("lastHour");

        Assert.Equal(145, last.GetProperty("columns").GetInt32());
        Assert.Equal(new[] { 139, 142, 144 }, last.GetProperty("filledColumns").EnumerateArray().Select(e => e.GetInt32()).ToArray());
    }

    /// <summary>#7683: a cut read dropped its oldest bins, so the grid starts at the first bin it returned, not at a window start it has no data for.</summary>
    [Fact]
    public void ACutRead_StartsAtTheFirstBinItReturned()
    {
        var r = Run("window");
        var cut = r.GetProperty("cut");

        Assert.Equal(r.GetProperty("cutStartMs").GetInt64(), cut.GetProperty("startMs").GetInt64());
        Assert.Equal(19, cut.GetProperty("columns").GetInt32());
    }

    /// <summary>
    /// #7683: 145 ten minute columns end in a last label with one column under it, too narrow for its text, so that label is blank and the
    /// one before it still shows its time.
    /// </summary>
    [Theory]
    [InlineData("one")]
    [InlineData("lastHour")]
    public void ALastTickLabelWithOneColumnUnderIt_IsBlank_AndTheOneBeforeItIsNot(string draw)
    {
        var d = Run("window").GetProperty(draw);

        Assert.Equal(1, d.GetProperty("lastTickSpan").GetInt32());
        Assert.Equal("", d.GetProperty("lastTickText").GetString());
        Assert.NotEqual("", d.GetProperty("tickBeforeLastText").GetString());
    }

    /// <summary>
    /// #7653: the last label sits over whatever columns are left after the 12-column ticks, and its text ran past the table's right edge,
    /// so the panel grew a sideways scrollbar for a label alone. A label over fewer columns than a tick is blank whatever its span: 7 columns
    /// on a cut read and 11 on a day that ends at 22:45. The label before it keeps its time, and the columns still count in the row.
    /// </summary>
    [Theory]
    [InlineData("cut", 7, 19)]
    [InlineData("eleven", 11, 143)]
    public void ALastTickLabelOverAPartialTick_IsBlank_WhateverItsSpan(string draw, int span, int columns)
    {
        var d = Run("window").GetProperty(draw);

        Assert.Equal(columns, d.GetProperty("columns").GetInt32());
        Assert.Equal(columns, d.GetProperty("cellsInRow").GetInt32());
        Assert.Equal(span, d.GetProperty("lastTickSpan").GetInt32());
        Assert.Equal("", d.GetProperty("lastTickText").GetString());
        Assert.NotEqual("", d.GetProperty("tickBeforeLastText").GetString());
    }

    /// <summary>
    /// #7683: a 7 day window whose oldest 4 days are past retention (window_truncated, effective_start 4 days in) starts its grid at
    /// effective_start's bin, so no column before the data is drawn as "no query". The same reply without window_truncated still starts at
    /// window_start.
    /// </summary>
    [Fact]
    public void AWindowCutByRetention_StartsAtTheEffectiveStartBin_AndOneThatIsNotStartsAtTheWindowStart()
    {
        var r = Run("retention");
        var cut = r.GetProperty("retentionCut");

        Assert.Equal(r.GetProperty("effectiveStartBinMs").GetInt64(), cut.GetProperty("startMs").GetInt64());
        Assert.Equal(62, cut.GetProperty("columns").GetInt32());
        Assert.Equal(62, cut.GetProperty("cellsInRow").GetInt32());
        Assert.Equal(new[] { 0, 10, 61 }, cut.GetProperty("filledColumns").EnumerateArray().Select(e => e.GetInt32()).ToArray());

        foreach (var name in new[] { "notTruncated", "noFlag" })
        {
            var full = r.GetProperty(name);
            Assert.Equal(r.GetProperty("windowStartBinMs").GetInt64(), full.GetProperty("startMs").GetInt64());
            Assert.Equal(145, full.GetProperty("columns").GetInt32());
            Assert.Equal(new[] { 83, 93, 144 }, full.GetProperty("filledColumns").EnumerateArray().Select(e => e.GetInt32()).ToArray());
        }
    }

    /// <summary>An answer with no cells draws no grid and no empty cells: the table's own empty text shows, never a grid of blanks.</summary>
    [Fact]
    public void TheCaptionSaysWhatIsAtTheTop_ForTheMetricPicked()
    {
        // #6353: the caption said "the slowest queries are at the top" for every metric; the rows follow the metric picked.
        var captions = Run("caption").GetProperty("captions");

        Assert.Contains("the slowest queries are at the top", captions.GetProperty("duration").GetString());
        Assert.Contains("the most-executed queries are at the top", captions.GetProperty("execution_count").GetString());
        Assert.DoesNotContain("slowest", captions.GetProperty("execution_count").GetString());
        Assert.Contains("the queries using the most CPU are at the top", captions.GetProperty("cpu").GetString());
        Assert.Contains("the queries doing the most logical writes are at the top", captions.GetProperty("logical_writes").GetString());
    }

    [Fact]
    public void AnAnswerWithNoCells_DrawsNoGrid()
    {
        var r = Run("renderEmpty");

        Assert.Equal(0, r.GetProperty("tds").GetInt32());
        Assert.Equal(0, r.GetProperty("toggle").GetInt32());
        Assert.True(r.GetProperty("tableShown").GetBoolean());
    }

    /// <summary>#12018: a card that opens on its table prints every text, so its one read asks for them. Only a card that opens on the grid leaves them out.</summary>
    [Fact]
    public void TheFirstRead_LeavesTheTextsOut_OnlyWhenTheCardOpensOnTheGrid()
    {
        var r = Run("firstRead");

        Assert.True(r.GetProperty("gridAsksOnDemand").GetBoolean());
        Assert.False(r.GetProperty("tableAsksOnDemand").GetBoolean());
    }

    /// <summary>
    /// #12018: the first read leaves the texts of long cells out. The grid paints from it with no further read, a hover on a pending cell shows the bin, count and hash
    /// at once and fills the text from one read of the hour that holds the cell (a second cell of that hour makes no read, a hover that leaves before the delay makes none),
    /// a selected cell reads its own hour, a cell no row answers keeps its hash, a grid drawn again is not filled by the old answer, and Show as table makes one full read
    /// of the painted window and as_of and shows the table with the texts.
    /// </summary>
    [Fact]
    public void ThePendingCells_PaintFromTheFirstRead_AndTheirTextsComeOnHoverAndOnTheTable()
    {
        var r = Run("pending");

        Assert.Equal(4, r.GetProperty("cellsPainted").GetInt32());
        Assert.Equal(0, r.GetProperty("readsAtPaint").GetInt32());
        Assert.EndsWith("Query hash 0xA1", r.GetProperty("titleBeforeRead").GetString());
        Assert.EndsWith("Query hash 0xA1", r.GetProperty("hoverAtOnce").GetString());
        Assert.Equal(0, r.GetProperty("readsAtOnce").GetInt32());
        Assert.EndsWith("SELECT whole text of A", r.GetProperty("hoverFilled").GetString());
        Assert.Equal(1, r.GetProperty("readsAfterA").GetInt32());
        var hour = r.GetProperty("hourRead")[0];
        Assert.Equal(1, hour.GetProperty("hours").GetInt32());
        Assert.Equal("2026-10-21T15:00:00.000Z", hour.GetProperty("as_of").GetString());
        Assert.Equal("duration", hour.GetProperty("metric").GetString());
        Assert.Equal(5, hour.GetProperty("bucket_minutes").GetInt32());
        Assert.False(hour.GetProperty("ton").GetBoolean());

        Assert.EndsWith("SELECT whole text of B", r.GetProperty("hoverBAtOnce").GetString());
        Assert.Equal(1, r.GetProperty("readsAfterB").GetInt32());
        Assert.Equal(1, r.GetProperty("readsAfterQuickPass").GetInt32());
        Assert.EndsWith("SELECT whole text of C", r.GetProperty("selectedFilled").GetString());
        Assert.Equal(2, r.GetProperty("readsAfterC").GetInt32());

        Assert.Equal(0, r.GetProperty("tableBuiltBeforeToggle").GetInt32());
        Assert.Equal("4", r.GetProperty("tableRows").GetString());
        Assert.Equal("SELECT whole text of A|SELECT whole text of B|SELECT whole text of C|SELECT 1", r.GetProperty("tableTexts").GetString());
        Assert.Equal(3, r.GetProperty("readsAfterTable").GetInt32());
        var table = r.GetProperty("tableRead");
        Assert.Equal(24, table.GetProperty("hours").GetInt32());
        Assert.Equal("2026-10-21T16:00:00.0000000Z", table.GetProperty("as_of").GetString());
        Assert.Equal(2016, table.GetProperty("limit").GetInt32());
        Assert.False(table.GetProperty("ton").GetBoolean());
        Assert.Equal(3, r.GetProperty("readsAfterToggles").GetInt32());

        Assert.EndsWith("Query hash 0xFF", r.GetProperty("orphanLine").GetString());
        Assert.EndsWith("Query hash 0xA1", r.GetProperty("staleLine").GetString());
    }
}
