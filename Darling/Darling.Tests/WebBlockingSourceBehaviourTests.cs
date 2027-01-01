/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #5244: the web viewer's blocking panels say which collector answered (<c>web-blocking-source-harness.mjs</c>, the shipped
/// <c>panels.js</c>, <c>util.js</c> and <c>pages/server-tabs.js</c> run under Node with a stub fetch). get_blocking_trend and
/// get_blocking_stats already carry a top-level <c>source</c> ("blocked-process-report" or "DMV snapshot", null with no rows); the
/// panels that draw them show it as a line above the chart: Blocking Events on the Overview and Blocking tabs, and Blocking Severity.
/// No other panel gets one, and no line is drawn when the answer has no rows or carries no recognized source. Node is skipped when
/// it is not installed, as <see cref="WebDatabaseFilterChipsBehaviourTests"/> does.
/// </summary>
public sealed class WebBlockingSourceBehaviourTests
{
    private static JsonElement Run(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-blocking-source-harness.mjs"));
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
            if (!proc.WaitForExit(60000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the blocking source harness did not finish in 60 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the blocking source harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            var result = doc.RootElement.Clone();
            Assert.Empty(result.GetProperty("rejections").EnumerateArray());
            return result;
        }
    }

    /// <summary>The source rows above the chart and the heading's subtitle spans of every panel with that title, one entry per panel.</summary>
    private static (string[] Rows, string[] Subtitles)[] Lines(JsonElement r, string title) =>
        r.GetProperty("panels").EnumerateArray()
            .Where(p => p.GetProperty("title").GetString() == title)
            .Select(p => (
                p.GetProperty("strips").EnumerateArray().Select(s => s.GetString()!).ToArray(),
                p.GetProperty("subtitles").EnumerateArray().Select(s => s.GetString()!).ToArray()))
            .ToArray();

    [Theory]
    [InlineData("xe", "Source: blocked process reports", "Blocked Process Report Trend")]
    [InlineData("dmv", "Source: DMV snapshots", "Blocking Snapshot Trend")]
    [InlineData("both", "Source: blocked process reports and DMV snapshots", "Blocking Trend")]
    public void BlockingEventsAndSeverity_NameTheCollectorThatAnswered(string scenario, string expected, string trendTitle)
    {
        var r = Run(scenario);

        /* Blocking Events and Blocking Severity are on the Blocking tab (the Overview draws blocking as one of its five strips, #6291). */
        /* #7543: the source is a span of the heading's subtitle, beside the window label, and no row above the chart takes height from the plot. */
        var events = Lines(r, trendTitle);
        Assert.Single(events);
        Assert.Empty(events[0].Rows);
        Assert.Equal(new[] { " " + expected }, events[0].Subtitles);
        var severity = Lines(r, "Blocking Severity");
        Assert.Single(severity);
        Assert.Empty(severity[0].Rows);
        Assert.Equal(new[] { " " + expected }, severity[0].Subtitles);
    }

    [Theory]
    [InlineData("zeroRows")]
    [InlineData("envelope")]
    [InlineData("noSource")]
    [InlineData("other")]
    public void NoRows_OrNoRecognizedSource_DrawsNoSourceLine(string scenario)
    {
        var r = Run(scenario);

        Assert.All(r.GetProperty("panels").EnumerateArray(), p => Assert.Empty(p.GetProperty("strips").EnumerateArray()));
        Assert.All(r.GetProperty("panels").EnumerateArray(), p => Assert.DoesNotContain(p.GetProperty("subtitles").EnumerateArray(), s => s.GetString()!.Contains("Source:", System.StringComparison.Ordinal)));
    }

    /// <summary>#13839: each trend says itself that it counts separately monitored databases, also when the lists are empty. Blocking of one picked
    /// database counts no other one.</summary>
    [Theory]
    [InlineData("separate", "Blocked Process Report Trend", "Deadlock Trend", "Blocking Severity", "Deadlock Severity")]
    [InlineData("separateFiltered", "Deadlock Severity")]
    public void ATrendThatCountsSeparateDatabases_SaysSo(string scenario, params string[] expected)
    {
        var noted = Run(scenario).GetProperty("panels").EnumerateArray()
            .Where(p => p.GetProperty("notices").EnumerateArray().Any(n => n.GetString()!.Contains("included here", System.StringComparison.Ordinal)))
            .Select(p => p.GetProperty("title").GetString());

        Assert.Equal(expected, noted);
    }

    /// <summary>#13750: with the blocked process threshold at 0 the Blocking tab says once why there are no reports and how to turn them on, and the
    /// trend claims nothing about reports. A quiet server with the threshold on keeps the trend's own text.</summary>
    [Fact]
    public void WithTheThresholdAtZero_TheBlockingTabSaysOnceHowToTurnTheReportsOn()
    {
        static (string Panel, string Line)[] Empties(string scenario) => Run(scenario).GetProperty("panels").EnumerateArray()
            .Where(p => p.GetProperty("tab").GetString() == "blocking")
            .SelectMany(p => p.GetProperty("empties").EnumerateArray().Select(e => (p.GetProperty("title").GetString()!, e.GetString()!.Split("More detail")[0])))
            .ToArray();

        var off = Empties("thresholdOff");
        var (panel, line) = Assert.Single(off, e => e.Line.Contains("threshold", System.StringComparison.Ordinal));
        Assert.Equal("Blocked Process Reports", panel);
        Assert.Contains("sp_configure", line, System.StringComparison.Ordinal);
        Assert.DoesNotContain("reports", Assert.Single(off, e => e.Panel == "Blocked Process Report Trend").Line, System.StringComparison.Ordinal);

        /* The setting went to 0 inside the range: how much of it was read comes first. */
        var part = Assert.Single(Empties("thresholdOffPart"), e => e.Panel == "Blocked Process Reports").Line;
        Assert.Contains("Only 10:00 to 11:00 was watched", part, System.StringComparison.Ordinal);
        Assert.DoesNotContain("threshold", part, System.StringComparison.Ordinal);

        Assert.Equal(
            "No blocked process reports in this window: an empty trend here means none were captured, not that nothing was collected.",
            Assert.Single(Empties("thresholdOn"), e => e.Panel == "Blocked Process Report Trend").Line);
    }

    /// <summary>
    /// #7682: the CPU tab's CPU Utilization chart on a server that cannot report host CPU (SQL Server on Linux before 2025 CU1) draws the SQL line
    /// alone and says why under it. Other and Total are null on every sample there, and a line of nulls drawn as zeros or a legend entry with no line
    /// would claim the host was measured. A server that does report it keeps all three lines and gets no note.
    /// </summary>
    [Theory]
    [InlineData("cpuLinux", new[] { "SQL CPU %" }, 1)]
    [InlineData("cpuMeasured", new[] { "SQL CPU %", "Other %", "Total %" }, 0)]
    public void CpuUtilization_WithNoHostFigure_DrawsTheSqlLineAndSaysWhy(string scenario, string[] labels, int notes)
    {
        var r = Run(scenario);

        var chart = Assert.Single(r.GetProperty("charts").EnumerateArray(), c => c.GetProperty("title").GetString() == "CPU Utilization");
        Assert.Equal(labels, chart.GetProperty("labels").EnumerateArray().Select(l => l.GetString()!).ToArray());
        var panel = Assert.Single(r.GetProperty("panels").EnumerateArray(), p => p.GetProperty("title").GetString() == "CPU Utilization");
        var shown = panel.GetProperty("notices").EnumerateArray().Select(n => n.GetString()!).ToArray();
        Assert.Equal(notes, shown.Length);
        Assert.All(shown, n => Assert.Contains("cannot report host CPU", n, System.StringComparison.Ordinal));
    }

    /// <summary>The empty sentences every panel of one tab drew, for the panels with that title.</summary>
    private static string[][] Empties(JsonElement r, string tab, string title) =>
        r.GetProperty("panels").EnumerateArray()
            .Where(p => p.GetProperty("tab").GetString() == tab && p.GetProperty("title").GetString() == title)
            .Select(p => p.GetProperty("empties").EnumerateArray().Select(s => s.GetString()!).ToArray())
            .ToArray();

    /// <summary>#5644 W16: each deadlock read answers its own empty message (the trend's carries the collector-run count, the table's says
    /// "specified time range"). The trend and the table say one sentence, whatever the read said.</summary>
    [Fact]
    public void TheDeadlockEmptyStates_OnTheBlockingTab_SayThePagesSentence()
    {
        var r = Run("deadlockEmpty");
        const string One = "No deadlocks in this window.";

        /* The chart is titled Deadlock Trend. */
        Assert.Equal(new[] { One }, Assert.Single(Empties(r, "blocking", "Deadlock Trend")));
        Assert.Equal(new[] { One }, Assert.Single(Empties(r, "blocking", "Deadlocks")));
        /* Severity charts wait times, and a stored deadlock can carry none, so "no deadlocks" would be false there (#12805). */
        Assert.Equal(new[] { "No deadlock wait times in this window." }, Assert.Single(Empties(r, "blocking", "Deadlock Severity")));
    }

    /// <summary>#13034: a deadlock read that left a span uncounted shows its own message, once, in the grid and in the trend beside it.</summary>
    [Fact]
    public void ADeadlockReadWithAnUncountedSpan_ShowsItsOwnMessage_Once()
    {
        var watched = Run("deadlockLoss");
        Assert.Contains("a span was not counted", Assert.Single(Assert.Single(Empties(watched, "blocking", "Deadlocks"))));
        Assert.Contains("a span was not counted", Assert.Single(Assert.Single(Empties(watched, "blocking", "Deadlock Trend"))));

        var cut = Run("deadlockLossCut");
        Assert.Contains(
            "a span was not counted",
            Assert.Single(Assert.Single(Empties(cut, "blocking", "Deadlocks"))));
    }

    /// <summary>#5644 W16: the panels that are NOT deadlock states keep the read's own message (the sentence is a per-panel opt-in).</summary>
    [Fact]
    public void ABlockingEmptyState_StillShowsTheReadsOwnMessage()
    {
        var r = Run("deadlockEmpty");

        /* get_blocking_stats answered the envelope, so Blocking Severity (same read as Deadlock Severity) shows the read's message. */
        Assert.Equal(new[] { "No blocking or deadlock data in the specified time range." }, Assert.Single(Empties(r, "blocking", "Blocking Severity")));
    }

    /// <summary>#5644 W16: the chart counts one point per blocked-process REPORT while the tile beside it counts one event per wait, so
    /// the chart says reports (title, legend and empty sentence), on the Overview and Blocking tabs and in the starter dashboard.</summary>
    [Fact]
    public void TheBlockingTrendChart_SaysItCountsBlockedProcessReports()
    {
        var tabs = ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "server-tabs.js");
        var templates = ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "view-templates.js");

        Assert.DoesNotContain("\"Blocking Events\"", tabs);
        Assert.DoesNotContain("\"Blocking Events\"", templates);
        Assert.Single(System.Text.RegularExpressions.Regex.Matches(tabs, "linePanel\\(\"Blocked Process Report Trend\", \"get_blocking_trend\""));
        Assert.Contains("const BLOCKING_REPORT_SERIES = [{ key: \"count\", label: \"Reports\" }];", tabs);
        Assert.DoesNotContain("No blocking events in this window — an empty trend", tabs);
        /* The starter dashboard panel has no collector tag to follow, so it words itself for both sources. */
        Assert.Contains("title: \"Blocking trend (reports or blocked sessions)\"", templates);
        Assert.Contains("label: \"Reports or blocked sessions\"", templates);
        Assert.DoesNotContain("title: \"Blocked Process Report Trend\"", templates);
        /* The axis caption says it too: the Blocking tab chart and the starter dashboard panel carry unit "reports". */
        Assert.Single(System.Text.RegularExpressions.Regex.Matches(tabs, "unit: \"reports\","));
        Assert.Contains("unit: \"reports or blocked sessions\",", templates);
    }

    /// <summary>#5644 W16 review: only a true negative (status "empty") takes the page's one sentence. A not_collected or unavailable
    /// deadlock read keeps its own message; "No deadlocks in this window." over an Azure SQL Database target would be a false all-clear.</summary>
    [Fact]
    public void ANotCollectedOrUnavailableDeadlockRead_KeepsItsOwnMessage_NotTheAllClear()
    {
        var r = Run("deadlockNotCollected");
        const string One = "No deadlocks in this window.";
        var trend = Assert.Single(Empties(r, "blocking", "Deadlock Trend"));
        var table = Assert.Single(Empties(r, "blocking", "Deadlocks"));
        var severity = Assert.Single(Empties(r, "blocking", "Deadlock Severity"));
        Assert.All(new[] { trend, table, severity }, e => { Assert.Single(e); Assert.NotEqual(One, e[0]); Assert.False(string.IsNullOrWhiteSpace(e[0])); });
        Assert.Equal("Deadlock data is unavailable right now: the collector has not run.", table[0]);
    }

    /// <summary>#5644 W16 review: when get_blocking_trend falls back to the DMV snapshot its points are blocked sessions, not blocked process
    /// reports, so the title, legend and axis caption follow the answer's collector tag.</summary>
    [Theory]
    [InlineData("xe", "Blocked Process Report Trend", "Reports", "reports")]
    [InlineData("dmv", "Blocking Snapshot Trend", "Blocked sessions", "blocked sessions")]
    public void TheBlockingTrendChart_WordsItselfByTheCollectorThatAnswered(string scenario, string title, string label, string unit)
    {
        var r = Run(scenario);
        var charts = r.GetProperty("charts").EnumerateArray()
            .Where(c => c.GetProperty("labels").EnumerateArray().Any(l => l.GetString() == label))
            .ToList();
        Assert.Single(charts);
        Assert.All(charts, c =>
        {
            Assert.Equal(title, c.GetProperty("title").GetString());
            Assert.Equal(unit, c.GetProperty("unit").GetString());
        });
    }

    [Fact]
    public void OnlyTheBlockingPanelsGetOne()
    {
        var r = Run("dmv");

        var titles = r.GetProperty("panels").EnumerateArray()
            .Where(p => p.GetProperty("subtitles").EnumerateArray().Any(s => s.GetString()!.Contains("Source:", System.StringComparison.Ordinal)))
            .Select(p => p.GetProperty("title").GetString())
            .ToArray();
        Assert.Equal(new[] { "Blocking Snapshot Trend", "Blocking Severity" }, titles);
    }
}
