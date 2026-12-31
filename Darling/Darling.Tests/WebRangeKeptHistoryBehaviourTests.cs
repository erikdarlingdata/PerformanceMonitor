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
using System.Text.RegularExpressions;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// Most reads keep 7 days (<c>McpHelpers.MaxHoursBack</c>). The server page's Range stops there
/// (<see cref="WebServerPageRangeTests"/>), but a Custom View's read panel stores its own hours and can still ask
/// for more. A read that refuses a window for that reason is asked again, once, for the hours it keeps, and the
/// panel shows that data with a notice naming the window it covers. These drive 30 days into the panels directly,
/// so every ranged read is proven to take that path. Run from the shipped <c>util.js</c>, <c>panels.js</c> and
/// <c>pages/server-tabs.js</c> under Node (<c>web-kept-history-harness.mjs</c>): the descriptor loader and the
/// hand-built composites, their fetches, notices, errors and chart windows. Node is skipped when it is not
/// installed, the way <see cref="AlertNotebookRenderBehaviourTests"/> does; the last test pins the routing in the
/// source text so it holds without Node too.
/// </summary>
public sealed class WebRangeKeptHistoryBehaviourTests
{
    private const string KeptNotice = "This view reads at most 168 hours (7 days) at a time, so it shows the last 7 days.";

    /// <summary>How the notice ends when the retry is refused too. The second-refusal pin and the census guard both read
    /// it, so the guard cannot drift from the text the page shows.</summary>
    private const string PickShorter = "Pick a shorter range.";

    /// <param name="scenario">The harness scenario; one that ends in "Local" takes the browser's zone after a colon.</param>
    /// <param name="result">What the harness printed.</param>
    /// <param name="input">The JSON answer the page reads, for a scenario that draws a server note (HARNESS_INPUT).</param>
    internal static bool TryRun(string scenario, out JsonElement result, string? input = null)
    {
        result = default;
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        if (input is not null)
        {
            psi.Environment["HARNESS_INPUT"] = input;
        }

        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-kept-history-harness.mjs"));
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
            return false;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the kept-history harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the kept-history harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            result = doc.RootElement.Clone();
            return true;
        }
    }

    private static string[] Strings(JsonElement node, string name) =>
        node.GetProperty(name).EnumerateArray().Select(e => e.GetString()!).ToArray();

    private static int?[] ChartHours(JsonElement node) =>
        node.GetProperty("chartHours").EnumerateArray().Select(e => e.ValueKind == JsonValueKind.Null ? (int?)null : e.GetInt32()).ToArray();

    [Fact]
    public void ARefusedWindow_IsAskedAgainOnceForTheHoursTheReadKeeps_AndThePanelSaysSo()
    {
        if (!TryRun("loaderRefused", out var r)) return;

        Assert.Equal(
            new[]
            {
                "/api/read/get_cpu_utilization?server=SRV1&hours=720",
                "/api/read/get_cpu_utilization?server=SRV1&hours=168",
            },
            Strings(r, "fetches"));
        Assert.Equal(KeptNotice, Assert.Single(Strings(r, "notices")));
        Assert.Empty(Strings(r, "errors"));
        Assert.Equal(0, r.GetProperty("loading").GetInt32());
        /* The chart spans the 7 days the read answered for, not the 30 the page asked for (#2802). */
        Assert.Equal(new int?[] { 168 }, ChartHours(r));
    }

    /// <summary>The footer's "Updated" time stamps only while the page's read-error count holds still, and that count is the red
    /// strips drawn. A read narrowed to the widest window it takes and then answered draws data and a notice, so it must not move
    /// the count; a failure that draws a red strip must.</summary>
    [Fact]
    public void ANarrowedReadThatIsThenAnswered_DrawsNoRedStrip_AndLeavesTheReadErrorCountAlone()
    {
        if (!TryRun("loaderRefused", out var narrowed)) return;
        Assert.Equal(0, narrowed.GetProperty("readErrors").GetInt32());

        if (!TryRun("loaderOtherError", out var failed)) return;
        Assert.Single(Strings(failed, "errors"));
        Assert.Equal(1, failed.GetProperty("readErrors").GetInt32());

        if (!TryRun("loaderRefusedTwice", out var refusedTwice)) return;
        Assert.Empty(Strings(refusedTwice, "errors"));
        Assert.Equal(0, refusedTwice.GetProperty("readErrors").GetInt32());
    }

    [Fact]
    public void ARefusedWindowWhoseRetryIsEmpty_ShowsTheNoticeBesideTheEmptyAnswer()
    {
        if (!TryRun("loaderRefusedEmpty", out var r)) return;

        Assert.Equal(2, Strings(r, "fetches").Length);
        Assert.Equal(KeptNotice, Assert.Single(Strings(r, "notices")));
        Assert.Equal("No CPU samples in this window.", Assert.Single(Strings(r, "empties")));
        Assert.Empty(Strings(r, "errors"));
    }

    [Fact]
    public void AnAcceptedWindow_MakesNoSecondCall_AndShowsNoNotice()
    {
        if (!TryRun("loaderAccepted", out var loader)) return;
        Assert.Equal("/api/read/get_cpu_utilization?server=SRV1&hours=720", Assert.Single(Strings(loader, "fetches")));
        Assert.Empty(Strings(loader, "notices"));
        Assert.Equal(new int?[] { 720 }, ChartHours(loader));

        TryRun("fileIoAccepted", out var composite);
        Assert.Equal("/api/read/get_file_io_trend?server=SRV1&hours=720", Assert.Single(Strings(composite, "fetches")));
        Assert.Empty(Strings(composite, "notices"));
        Assert.Equal(new int?[] { 720 }, ChartHours(composite));
    }

    [Fact]
    public void AnyOtherError_StaysAnError_WithNoSecondCall()
    {
        if (!TryRun("loaderOtherError", out var failed)) return;
        Assert.Single(Strings(failed, "fetches"));
        Assert.Equal("The store did not answer.", Assert.Single(Strings(failed, "errors")));
        Assert.Empty(Strings(failed, "notices"));

        /* A row-cap refusal also says "exceeds maximum of", but with no hours: it is not a window refusal. */
        TryRun("loaderTopRefusal", out var top);
        Assert.Single(Strings(top, "fetches"));
        Assert.Equal("top value '1001' exceeds maximum of 1000. Use a smaller value.", Assert.Single(Strings(top, "errors")));
        Assert.Empty(Strings(top, "notices"));
    }

    [Fact]
    public void ARetryThatIsRefusedToo_IsNotAskedAThirdTime()
    {
        if (!TryRun("loaderRefusedTwice", out var r)) return;

        Assert.Equal(2, Strings(r, "fetches").Length);
        /* The second refusal falls back to the #2780 notice, which names the window the read now reports. */
        Assert.Equal(
            "This view reads at most 96 hours (4 days) at a time. " + PickShorter,
            Assert.Single(Strings(r, "notices")));
        Assert.Empty(Strings(r, "errors"));
    }

    /// <summary>#7586: on the Queries tab a row's History button runs the card's own pick closure: the Query picker moves to that row's
    /// hash and database, the trend is read for that row, and the picker scrolls into view. The closure is the only route to a row's history.</summary>
    [Fact]
    public void TheQueriesCardHistoryButton_SelectsThatRowInThePicker_AndReadsItsTrend()
    {
        if (!TryRun("historyPicksRow", out var r)) return;
        var found = r.GetProperty("found");
        Assert.Equal(2, found.GetProperty("buttons").GetInt32());
        Assert.Equal("0", found.GetProperty("startedOn").GetString());
        Assert.Equal("1", found.GetProperty("selected").GetString());
        var before = found.GetProperty("before").GetInt32();
        Assert.Equal(1, before);
        var reads = found.GetProperty("reads").EnumerateArray().ToArray();
        var read = Assert.Single(reads);
        Assert.Equal("0xBBB", read.GetProperty("query_hash").GetString());
        Assert.Equal("db2", read.GetProperty("database_name").GetString());
        Assert.Equal(1, found.GetProperty("scrolled").GetInt32());
        // The click's own synchronous work: the scroll starts before the chart slot is redrawn, because the redraw (a loading strip) shortens
        // the page and a smooth scroll begun after it stops short of the picker.
        Assert.Equal(new[] { "scroll", "redraw" }, Strings(found, "order"));
    }

    [Fact]
    public void AHandBuiltComposite_IsAskedAgainTheSameWay()
    {
        if (!TryRun("fileIoRefused", out var fileIo)) return;
        Assert.Equal(
            new[]
            {
                "/api/read/get_file_io_trend?server=SRV1&hours=720",
                "/api/read/get_file_io_trend?server=SRV1&hours=168",
            },
            Strings(fileIo, "fetches"));
        Assert.Equal(KeptNotice, Assert.Single(Strings(fileIo, "notices")));
        Assert.Equal(new int?[] { 168 }, ChartHours(fileIo));

        /* Wait Stats: its table read keeps 7 days; the trend read below it accepts 30 and is left unchanged. */
        TryRun("waitsTableRefusedTrendAccepted", out var waits);
        Assert.Equal(
            new[]
            {
                "/api/read/get_wait_stats?server=SRV1&hours=720&limit=20",
                "/api/read/get_wait_stats?server=SRV1&hours=168&limit=20",
                "/api/read/get_wait_trend?server=SRV1&wait_type=LCK_M_X&hours=720",
            },
            Strings(waits, "fetches"));
        Assert.Equal(KeptNotice, Assert.Single(Strings(waits, "notices")));
        Assert.Equal(new int?[] { 720 }, ChartHours(waits));
    }

    /// <summary>
    /// The view editor asks a read panel's read for a sample to find its fields: on Save for a panel with none, for
    /// Auto-detect fields, and for the field lists. The preview goes through renderPanel, so a sample read that did
    /// not follow the same rule would get the refusal: the preview showed 7 days while Auto-detect found no sample and
    /// Save refused the panel for having no fields. This runs the Save path (<c>ensureFieldConfigs</c>), and
    /// <see cref="TheLoaderAndTheComposites_RouteRangedReadsThroughTheSharedHelper"/> holds all three sample reads.
    /// </summary>
    [Fact]
    public void TheViewEditorsSampleRead_IsAskedAgainTheSameWay_SoSaveFindsTheFieldsThePreviewShows()
    {
        if (!TryRun("editorSampleRefused", out var r)) return;

        Assert.Equal(
            new[]
            {
                "/api/read/get_cpu_utilization?server=SRV1&hours=720",
                "/api/read/get_cpu_utilization?server=SRV1&hours=168",
            },
            Strings(r, "fetches"));
        var vizcfg = r.GetProperty("vizcfg");
        Assert.Equal(JsonValueKind.Object, vizcfg.ValueKind);
        Assert.Equal("samples", vizcfg.GetProperty("rowsKey").GetString());
        Assert.Equal(new[] { "sample_time", "cpu" }, vizcfg.GetProperty("columns").EnumerateArray().Select(c => c.GetProperty("key").GetString()!).ToArray());
    }

    /// <summary>
    /// Every tab of both registries at 30 days, with every read refusing it: each ranged read on the page, whether
    /// a descriptor, a fanout or a hand-built composite, is asked exactly once more at 168 hours, and no panel is
    /// left on the "Pick a shorter range." notice. The picker reads (wait, counter and query trends) are in the count,
    /// so a composite that bypasses the shared helper fails here.
    /// </summary>
    [Fact]
    public void EveryRangedReadOnEveryTab_IsAskedAgainOnceAtTheHoursItKeeps()
    {
        if (!TryRun("census", out var r)) return;

        var fetches = Strings(r, "fetches");
        var hoursParam = new Regex(@"([?&])hours=(\d+)");
        var ranged = fetches.Where(f => hoursParam.IsMatch(f)).ToArray();
        Assert.All(ranged, f => Assert.Contains(hoursParam.Match(f).Groups[2].Value, new[] { "720", "168" }));

        foreach (var read in ranged.GroupBy(f => hoursParam.Replace(f, "${1}hours=")))
        {
            var asked = read.Count(f => f.Contains("hours=720", StringComparison.Ordinal));
            var retried = read.Count(f => f.Contains("hours=168", StringComparison.Ordinal));
            Assert.True(asked > 0 && asked == retried, read.Key + " was asked at 720 hours " + asked + " time(s) and at 168 hours " + retried + " time(s)");
        }

        foreach (var trend in new[] { "get_wait_trend", "get_perfmon_trend", "get_query_trend", "get_file_io_trend", "get_wait_stats", "get_top_queries_by_cpu" })
        {
            Assert.Contains(ranged, f => f.StartsWith("/api/read/" + trend + "?", StringComparison.Ordinal) && f.Contains("hours=168", StringComparison.Ordinal));
        }

        Assert.DoesNotContain(Strings(r, "notices"), n => n.Contains(PickShorter, StringComparison.Ordinal));
        Assert.Contains(KeptNotice, Strings(r, "notices"));
        Assert.Empty(Strings(r, "errors"));
        Assert.Empty(Strings(r, "rejections"));
        Assert.Equal(0, r.GetProperty("loading").GetInt32());
    }

    /// <summary>#7538, #7651: the Queries tab's Top Queries composite names the databases a read left out. It draws the window note first, then
    /// the left-out sentence, then the grid; with no window note the left-out sentence is first. A read that left none out draws neither.</summary>
    [Fact]
    public void TheTopQueriesCard_DrawsTheLeftOutSentenceAfterTheWindowNote_AndBeforeTheGrid()
    {
        /* #9116: the page says the raw statistics table in its own words (plain-text.js). */
        const string WindowNote = "The window reaches further back than this server's raw query statistics retains, so the older part of it was not read.";
        const string LeftOut = "2 databases were left out because the server no longer lists them. They were dropped or detached: a_old, b_old.";
        var rows = new System.Text.Json.Nodes.JsonArray(new System.Text.Json.Nodes.JsonObject { ["query_id"] = 1, ["query_text"] = "select 1" });
        string Reply(bool withWindowNote, bool withLeftOut)
        {
            var o = new System.Text.Json.Nodes.JsonObject { ["queries"] = rows.DeepClone() };
            if (withWindowNote)
            {
                o["window_truncated"] = true;
                o["effective_start"] = "2026-01-02T00:00:00.0000000";
                o["truncation_note"] = WindowNote.Replace("raw query statistics", "raw query_stats", StringComparison.Ordinal);
            }

            if (withLeftOut)
            {
                o["databases_left_out"] = new System.Text.Json.Nodes.JsonArray("a_old", "b_old");
                o["databases_left_out_count"] = 2;
                o["databases_left_out_note"] = "These databases were left out of this read because the server's newest database snapshot no longer lists them. Name one in database_name to read its history.";
            }

            return o.ToJsonString();
        }

        string[] Order(bool withWindowNote, bool withLeftOut)
        {
            if (!TryRun("topQueriesLeftOutOrder", out var r, Reply(withWindowNote, withLeftOut))) return Array.Empty<string>();
            return r.GetProperty("found").GetProperty("order").EnumerateArray().Select(e => e.GetString()!).ToArray();
        }

        Assert.Equal(new[] { "notice: Older data in this range was not read.More detail" + WindowNote, "notice: " + LeftOut, "table" }, Order(true, true));
        Assert.Equal(new[] { "notice: " + LeftOut, "table" }, Order(false, true));
        Assert.Equal(new[] { "notice: Older data in this range was not read.More detail" + WindowNote, "table" }, Order(true, false));
    }

    /// <summary>
    /// The same routing as source, so it holds where Node is not installed: the descriptor loader runs through the
    /// shared helper, and no hand-built composite calls <c>readTool</c> directly with a window.
    /// </summary>
    [Fact]
    public void TheLoaderAndTheComposites_RouteRangedReadsThroughTheSharedHelper()
    {
        var util = ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "util.js");
        Assert.Contains("export async function readWithinKeptHistory(fetchWith, params) {", util, StringComparison.Ordinal);
        Assert.Contains("export function readToolWithinKeptHistory(tool, params, signal, options) {", util, StringComparison.Ordinal);
        Assert.Contains("export function keptWindowStrip(res) {", util, StringComparison.Ordinal);

        var panels = ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "panels.js");
        Assert.Contains("const res = await readWithinKeptHistory(", panels, StringComparison.Ordinal);
        Assert.Contains("const kept = keptWindowStrip(res);", panels, StringComparison.Ordinal);

        var serverTabs = ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "server-tabs.js");
        Assert.DoesNotMatch(new Regex(@"readTool\(\s*[A-Za-z_""]+\s*,\s*\{[^}]*\bhours\b"), serverTabs);
        Assert.Contains("const res = await readToolWithinKeptHistory(read, params, signal, plotPx > 0 ? { plotPx } : undefined);", serverTabs, StringComparison.Ordinal);

        /* The view editor's three sample reads (Save, Auto-detect fields, the field lists) send the panel's own params,
           hours included, so none of them may call readTool directly. */
        var editor = ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "editor.js");
        Assert.DoesNotMatch(new Regex(@"\breadTool\("), editor);
        Assert.Equal(3, Regex.Matches(editor, Regex.Escape("await readToolWithinKeptHistory(p.read, cleanParams(p.params));")).Count);
    }

    /// <summary>#7945: a trend read's rows are bucket starts whatever name the stamp carries (get_cpu_utilization stamps its buckets under
    /// sample_time, the trends under time or collection_time, system_health under event_time, the heatmap under time_bucket), so the bucket that
    /// starts at the range's end lies outside the range and is cut. A read of instants keeps the one stamped at the end.</summary>
    [Fact]
    public void TheCustomRange_CutsTheBucketThatStartsAtItsEnd_AndKeepsTheInstantAtItsEnd()
    {
        if (!TryRun("customBucketEdge", out var r)) return;
        var found = r.GetProperty("found");
        foreach (var read in new[] { "get_cpu_utilization", "get_wait_trend", "get_lock_wait_trend", "get_pg_connection_trend", "get_health_parser_system_health", "get_query_heatmap" })
        {
            Assert.True(found.GetProperty(read).GetInt32() == 2, read + " kept " + found.GetProperty(read).GetInt32() + " of 3 buckets; the one that starts at the range's end is outside it");
        }
        Assert.Equal(3, found.GetProperty("get_memory_pressure_events").GetInt32());
    }

    /// <summary>#13035: a bucket that starts before the picked range (07:15 to 10:30) and reaches into it is kept, whichever way its read states the
    /// width. One that ends at the range's start or starts at its end is outside it and cut, and so is an event five minutes before it. A half-hour
    /// bucket stamped off its grid (06:50, 07:05) is a first bucket its window cut short: it ends at the next grid line.</summary>
    [Fact]
    public void TheCustomRange_KeepsTheBucketItStartsInside_AndCutsTheOnesThatOnlyTouchIt()
    {
        if (!TryRun("customBucketOverlap", out var r)) return;
        var found = r.GetProperty("found");
        string Kept(string name) => found.GetProperty(name).GetString()!;
        Assert.Multiple(
            () => Assert.Equal("07:00", Kept("startsBefore")),
            () => Assert.Equal("06:00", Kept("coversAll")),
            () => Assert.Equal("08:00", Kept("touchesEdges")),
            () => Assert.Equal("07:00", Kept("rollupHours")),
            () => Assert.Equal("07:00 10:00", Kept("statedWidth")),
            () => Assert.Equal("", Kept("shortFirst")),
            () => Assert.Equal("07:05", Kept("shortFirstInside")),
            () => Assert.Equal("07:00 10:00", Kept("oneQuery")),
            () => Assert.Equal("07:15 10:30", Kept("events")));
    }

    /// <summary>#13035: a panel says that nothing happened only when that is known. A reply with no rows, or whose rows all ended before the range,
    /// keeps the panel's own sentence. A cut row whose width is not known may reach into the range, so the panel says something else.</summary>
    [Fact]
    public void AChartWhoseRowsTheRangeCut_SaysNothingHappened_OnlyWhenNoCutRowCanReachIntoIt()
    {
        foreach (var known in new[] { "none", "ended" })
        {
            if (!TryRun("customBucketEmpty:" + known, out var r)) return;
            Assert.Equal("nothing ran", Assert.Single(Strings(r, "empties")));
        }

        if (!TryRun("customBucketEmpty:unknown", out var unknown)) return;
        Assert.NotEqual("nothing ran", Assert.Single(Strings(unknown, "empties")));
    }

    /// <summary>#8577: a read cell that carries <c>as_of</c> (an alert notebook's read cells name the time of the alert) draws the
    /// <c>hours</c> ending there. It used to draw "the last N hours ending now", so a chart opened a day after its alert had its line outside the
    /// axis. The cell says which window it is with the composed cell's "Pinned: start to end". A cell with no <c>as_of</c>, or one whose
    /// <c>as_of</c> is not yet in the past (a link opened within minutes of the alert), keeps the window that ends now and shows no pin.</summary>
    [Fact]
    public void AReadCellWithAnAsOf_DrawsTheHoursEndingThere_AndSaysItIsPinned()
    {
        const long fourHours = 4L * 3600000;

        if (!TryRun("pinnedReadLine:pinned", out var pinned)) return;
        var asOf = pinned.GetProperty("found").GetProperty("asOfMs").GetInt64();
        var window = pinned.GetProperty("chartWindows")[0];
        Assert.Equal(asOf, window[1].GetInt64());
        Assert.Equal(asOf - fourHours, window[0].GetInt64());
        var times = pinned.GetProperty("chartPointTimes")[0].EnumerateArray().Select(t => t.GetInt64()).ToArray();
        Assert.Equal(2, times.Length);
        Assert.All(times, t => Assert.InRange(t, asOf - fourHours, asOf));
        var pin = Assert.Single(Strings(pinned, "pins"));
        Assert.StartsWith("Pinned: ", pin, StringComparison.Ordinal);
        Assert.Contains("\u2192", pin, StringComparison.Ordinal);

        foreach (var live in new[] { "live", "future" })
        {
            if (!TryRun("pinnedReadLine:" + live, out var r)) return;
            var found = r.GetProperty("found");
            var now = found.GetProperty("now").GetInt64();
            var w = r.GetProperty("chartWindows")[0];
            Assert.InRange(w[1].GetInt64(), now, now + 10000);
            Assert.Equal(fourHours, w[1].GetInt64() - w[0].GetInt64());
            Assert.Empty(Strings(r, "pins"));
        }
    }

    /// <summary>#8577: a read's own empty sentence says "in the last 4 hour(s)", which is false for a pinned window. The page names the
    /// window's end instead, and leaves the sentence of a read that ends now as it was.</summary>
    [Fact]
    public void AnEmptyReadWithAnAsOf_NamesTheWindowItEndsAt_NotTheLastHours()
    {
        if (!TryRun("pinnedReadEmpty:pinned", out var pinned)) return;
        var sentence = Assert.Single(Strings(pinned, "empties"));
        Assert.Contains("in the 4 hours ending ", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("in the last", sentence, StringComparison.Ordinal);
        Assert.Single(Strings(pinned, "pins"));

        if (!TryRun("pinnedReadEmpty:live", out var live)) return;
        Assert.Contains("in the last 4 hours matched", Assert.Single(Strings(live, "empties")), StringComparison.Ordinal);
        Assert.Empty(Strings(live, "pins"));
    }

    /// <summary>#8630: an alert notebook for an alert a day old carries <c>as_of</c> on every read cell. A read whose tool takes no <c>as_of</c>
    /// (in this catalog the server summary and the collection health) shows the present, so its cell says so and draws no "Pinned" badge. A read that takes one
    /// (CPU utilization) keeps its badge.</summary>
    [Fact]
    public void AnAlertNotebookCell_WhoseReadTakesNoAsOf_SaysCurrentState_AndNeverPinned()
    {
        if (!TryRun("alertNotebookPins", out var r)) return;

        var cells = r.GetProperty("found").GetProperty("cells").EnumerateArray()
            .ToDictionary(c => c.GetProperty("read").GetString()!, c => Strings(c, "badges"));
        Assert.Equal(new[] { "Current state, not pinned" }, cells["get_server_summary"]);
        Assert.Equal(new[] { "Current state, not pinned" }, cells["get_collection_health"]);
        var pin = Assert.Single(cells["get_cpu_utilization"]);
        Assert.StartsWith("Pinned: ", pin, StringComparison.Ordinal);
    }
}
