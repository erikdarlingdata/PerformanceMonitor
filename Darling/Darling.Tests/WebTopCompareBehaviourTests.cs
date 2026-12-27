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
/// #6300: the web Compare picker on the Top Queries, Top Procedures and Query Store grids. Runs the shipped
/// <c>pages/top-compare.js</c> under Node (skipped without Node): how each choice shifts the window, how rows match, the deltas,
/// NEW and GONE, the sort, and that an earlier window with no data or a failed read draws the plain grid, never every row NEW.
/// </summary>
public sealed class WebTopCompareBehaviourTests
{
    /* One script run answers every test. */
    private static readonly System.Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness() => RunHarness(null);

    /// <summary>The harness's own run, or with <paramref name="repliesFile"/> the page it draws for each reply in that file (#13305).</summary>
    internal static JsonElement RunHarness(string? repliesFile)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "top-compare-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        if (repliesFile is not null)
        {
            psi.ArgumentList.Add(repliesFile);
        }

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
                Assert.Fail("the top-compare harness did not finish in 20 s");
            }

            Assert.True(proc.ExitCode == 0, "the top-compare harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    [Fact]
    public void EachChoice_ShiftsTheWindowAsTheViewerDoes_AndNamesItAsAsOf()
    {
        var shifts = Run().GetProperty("shifts");

        Assert.Equal(0, shifts.GetProperty("off").GetInt32());
        Assert.Equal(1, shifts.GetProperty("yesterday").GetInt32());
        Assert.Equal(7, shifts.GetProperty("lastweek").GetInt32());
        Assert.Equal(7, shifts.GetProperty("sameday").GetInt32());
        Assert.Equal("2026-10-20T12:00:00.000Z", shifts.GetProperty("yesterdayAsOf").GetString());
        Assert.Equal("2026-10-14T12:00:00.000Z", shifts.GetProperty("lastweekAsOf").GetString());
    }

    [Fact]
    public void Rows_MatchOnDatabaseAndHash_FlagNewAndGone_AndSortNewFirstGoneLast()
    {
        var r = Run();
        var rows = r.GetProperty("queries").EnumerateArray().ToArray();

        // 0xS in database d exists only now (NEW); 0xS in "other" only before (GONE): the database is part of the key.
        Assert.Equal(new[] { "NEW", "NEW", "", "", "GONE", "GONE" }, rows.Select(x => x.GetProperty("status").GetString()).ToArray());
        Assert.Equal(new[] { "select 0xN", "select 0xS" }, rows.Take(2).Select(x => x.GetProperty("name").GetString()).ToArray());
        // Duration delta, biggest first among the rows present in both: +20% before -50%.
        Assert.Equal(new[] { "select 0xA", "select 0xB" }, rows.Skip(2).Take(2).Select(x => x.GetProperty("name").GetString()).ToArray());
        Assert.Equal(20, rows[2].GetProperty("dur").GetDouble(), 6);
        Assert.Equal(-50, rows[2].GetProperty("cpu").GetDouble(), 6);
        Assert.Equal(-50, rows[3].GetProperty("dur").GetDouble(), 6);
        // A NEW row has no baseline, so no delta; it is not coloured.
        Assert.Equal(JsonValueKind.Null, rows[0].GetProperty("dur").ValueKind);
        // Colours follow the Viewer's thresholds: duration and CPU red above +25 and green below -25.
        Assert.Equal(JsonValueKind.Null, rows[2].GetProperty("durSev").ValueKind);
        Assert.Equal("Healthy", rows[2].GetProperty("cpuSev").GetString());
        // No logical reads figure rides on any row (Erik's ruling).
        Assert.True(r.GetProperty("noReads").GetBoolean());
    }

    /* A drawn row's figures as the grid shows them, and its status. */
    private static (string Status, string[] Figures) DrawnRow(string list, string name)
    {
        var cells = Run().GetProperty("lists").GetProperty(list).GetProperty("rows").EnumerateArray()
            .Select(r => r.EnumerateArray().Select(c => c.GetString()!).ToArray())
            .Single(c => c.Any(x => x.Contains(name, System.StringComparison.Ordinal)));
        return (cells[0], cells[3..]);
    }

    /* #13190: columns are executions, duration and CPU, each as now, before, delta. */
    [Theory]
    [InlineData("beforeCut", "Not in top 2 before")]
    [InlineData("beforePart", "No full history before")]
    [InlineData("proceduresCut", "Not in top 1 before")]
    [InlineData("storeCut", "Not in top 1 before")]
    [InlineData("beforeWhole", "NEW")]
    public void ARowMissingFromTheEarlierList_IsNewWithZero_OnlyWhenThatListIsWhole(string list, string status)
    {
        var row = DrawnRow(list, "0xOnly");

        Assert.Equal(status, row.Status);
        Assert.Equal(9, row.Figures.Length);
        foreach (var i in new[] { 0, 3, 6 })
        {
            Assert.NotEqual("—", row.Figures[i]);
            /* #13800: a query that did not run then has 0 executions and no average. */
            Assert.Equal(status != "NEW" || i > 0, row.Figures[i + 1] == "—");
            Assert.Equal("—", row.Figures[i + 2]);
        }

        Assert.Equal("+50.0%", DrawnRow(list, "0xBoth").Figures[5]);

        AssertTheFileHasTheSameDashes(list, row.Figures);
    }

    /* #13800 */
    private static void AssertTheFileHasTheSameDashes(string list, string[] figures)
    {
        var exported = Run().GetProperty("lists").GetProperty(list).GetProperty("csv").EnumerateArray().Select(l => l.GetString()!)
            .Single(l => l.Contains("0xOnly", System.StringComparison.Ordinal)).Split(',')[^9..];
        Assert.Equal(figures.Select(f => f == "—"), exported.Select(f => f == "—"));
    }

    [Theory]
    [InlineData("nowCut", "Not in top 1 now")]
    [InlineData("nowPart", "No full history now")]
    [InlineData("nowWhole", "GONE")]
    public void ARowMissingFromThisWindowsList_IsGoneWithZero_OnlyWhenThatListIsWhole(string list, string status)
    {
        var row = DrawnRow(list, "0xOnly");

        Assert.Equal(status, row.Status);
        foreach (var i in new[] { 0, 3, 6 })
        {
            /* #13800: a query that did not run in this window has 0 executions and no average. */
            Assert.Equal(status != "GONE" || i > 0, row.Figures[i] == "—");
            Assert.NotEqual("—", row.Figures[i + 1]);
            Assert.Equal(status == "GONE" ? "-100.0%" : "—", row.Figures[i + 2]);
        }

        AssertTheFileHasTheSameDashes(list, row.Figures);
    }

    [Fact]
    public void TheLineAboveTheGrid_NamesOnlyTheListThatIsNotWhole_AndRowsWithNoFiguresNeverSortFirst()
    {
        var lists = Run().GetProperty("lists");
        string Note(string list) => lists.GetProperty(list).GetProperty("note").GetString()!;

        Assert.Equal("", Note("beforeWhole"));
        Assert.Contains("the earlier window", Note("beforeCut"));
        Assert.Contains("top 2", Note("beforeCut"));
        Assert.DoesNotContain("this window", Note("beforeCut"));
        Assert.Contains("this window", Note("nowPart"));
        Assert.DoesNotContain("the earlier window", Note("nowPart"));
        Assert.Equal(
            new[] { "0xBoth:", "0xOnly:Not in top 3 before", "0xLeft:Not in top 3 now", "0xZero:GONE" },
            lists.GetProperty("order").EnumerateArray().Select(x => x.GetString()!).ToArray());
    }

    /* A list can be cut and its window held in part: the line says both, as the figures of a row in both lists are then partial too. */
    [Fact]
    public void TheLineAboveTheGrid_SaysBothThatAListIsCutAndThatItsWindowIsHeldInPart()
    {
        var lists = Run().GetProperty("lists");
        string Note(string list) => lists.GetProperty(list).GetProperty("note").GetString()!;
        const string heldPart = "holds only part";

        Assert.Equal("Not in top 1 before", DrawnRow("beforeCutAndPart", "0xOnly").Status);
        Assert.Contains("top 1", Note("beforeCutAndPart"));
        Assert.Contains(heldPart, Note("beforeCutAndPart"));
        Assert.Contains(heldPart, Note("beforePart"));
        Assert.DoesNotContain(heldPart, Note("beforeCut"));

        // True of both windows: said once, not once per window.
        Assert.Equal(2, Note("bothPart").Split(heldPart).Length);

        // The line explains the dash only when a row has one.
        Assert.Contains("—", Note("measuredInPart"));
        Assert.DoesNotContain("—", Note("measured"));
    }

    /* #13236: a row below the other list's cut is measured there: its figures, or 0 when it did not run. Columns as above. */
    [Theory]
    [InlineData("measured", "NEW", "+0.0%", "-50.0%")]
    [InlineData("measuredProcedures", "NEW", "+0.0%", "-50.0%")]
    [InlineData("measuredStore", "NEW", "+0.0%", "-50.0%")]
    /* 12 of the earlier window's 24 hours are held, so its executions per hour are twice as many (#13247). */
    [InlineData("measuredInPart", "No full history before", "-50.0%", "-75.0%")]
    public void ARowBelowTheOtherListsCut_ShowsItsFiguresInBothWindows(string list, string statusOfOneNotFoundBefore, string lateChange, string earlyChange)
    {
        Assert.Equal(("", $"10|10|{lateChange}|300 ms|100 ms|+200.0%"), Short("0xLate"));
        Assert.Equal(("", $"5|10|{earlyChange}|100 ms|200 ms|-50.0%"), Short("0xEarly"));
        Assert.Equal(("GONE", "0|30|-100.0%|—|10 ms|-100.0%"), Short("0xOther"));
        Assert.Equal(statusOfOneNotFoundBefore, Short("0xOnly").Status);

        // One more request for each window, for the keys it lacks, each up to the instant its first read ended at.
        var drawn = Run().GetProperty("lists").GetProperty(list);
        Assert.Equal(4, drawn.GetProperty("requests").GetInt32());
        Assert.Equal(
            new[]
            {
                "2026-10-20T12:00:00.000Z [[\"d\",\"0xLate\",\"0xOnly\"]]",
                "2026-10-21T12:00:00.1234567Z [[null,\"0xEarly\"],[\"d\",\"0xOther\"]]",
            },
            drawn.GetProperty("asked").EnumerateArray().Select(x => x.GetString()!).ToArray());

        (string Status, string Figures) Short(string name) => DrawnRow(list, name) is var row ? (row.Status, string.Join("|", row.Figures[..6])) : default;
    }

    /* #13247: a query with 10 executions an hour shows no change over the held hours, and its counts stay as stored. */
    [Theory]
    [InlineData("heldWhole", "240", "80", "+200.0%", true)]
    [InlineData("heldBefore", "240", "80", "+0.0%", false, "before")]
    [InlineData("heldBeforeStore", "240", "80", "+0.0%", false, "before")]
    [InlineData("heldBeforeProcedures", "240", "80", "+0.0%", false, "before")]
    [InlineData("heldNow", "80", "240", "+0.0%", false, "now")]
    [InlineData("heldBoth", "80", "40", "+0.0%", false, "now", "later")]
    [InlineData("heldMinutes", "240", "1", "+0.0%", false, "minutes")]
    [InlineData("heldNoStart", "240", "80", "—", false)]
    [InlineData("heldNothing", "240", "80", "—", false)]
    public void AWindowHeldInPart_ComparesExecutionsPerHeldHour_AndTheLineNamesItsStart(
        string list, string now, string before, string change, bool coloured, params string[] starts)
    {
        Assert.Equal(new[] { now, before, change }, DrawnRow(list, "0xSteady").Figures[..3]);

        var lists = Run().GetProperty("lists");
        var drawn = lists.GetProperty(list);
        Assert.Equal(coloured, drawn.GetProperty("execsClass")[0].GetString()!.Contains("Critical", System.StringComparison.Ordinal));
        var note = drawn.GetProperty("note").GetString()!;
        Assert.Equal(list == "heldWhole", note.Length == 0);
        Assert.Equal(change == "—", note.Contains('—'));
        foreach (var start in lists.GetProperty("starts").EnumerateObject())
        {
            Assert.Equal(starts.Contains(start.Name), note.Contains(start.Value.GetString()!, System.StringComparison.Ordinal));
        }
    }

    /* #13247: a statement at its full width pushed every figure past the right edge of the page. */
    [Theory]
    [InlineData("queries")]
    [InlineData("querystore")]
    public void ALongStatement_IsAShortLineThatOpensToTheWholeText(string kind)
    {
        var cell = Run().GetProperty("lists").GetProperty("statement").GetProperty(kind);

        Assert.InRange(cell.GetProperty("closed").GetInt32(), 1, 120);
        Assert.True(cell.GetProperty("whole").GetBoolean());
        Assert.True(cell.GetProperty("copied").GetBoolean());
    }

    [Fact]
    public void AFailedSecondRead_KeepsTheDash_AndAListThatIsNotCutAsksForNone()
    {
        var failed = DrawnRow("measureFailed", "0xLate");
        Assert.Equal("Not in top 3 before", failed.Status);
        Assert.Equal(new[] { "10", "—", "—" }, failed.Figures[..3]);

        var lists = Run().GetProperty("lists");
        Assert.Equal(2, lists.GetProperty("nothingCut").GetProperty("requests").GetInt32());

        // Names too long for one request line: those that fit are measured, the rest keep the dash, and the line above the grid allows for both.
        var many = lists.GetProperty("manyKeys");
        var statuses = many.GetProperty("rows").EnumerateArray().Select(r => r[0].GetString()!).ToArray();
        var asked = many.GetProperty("asked").EnumerateArray().Select(x => x.GetString()!).First(x => x.StartsWith("2026-10-20", System.StringComparison.Ordinal));
        var measured = JsonDocument.Parse(asked[asked.IndexOf(' ')..]).RootElement.GetArrayLength();
        Assert.InRange(measured, 1, 99);
        Assert.Equal(measured, statuses.Count(s => s == "NEW"));
        Assert.Equal(100 - measured, statuses.Count(s => s == "Not in top 1 before"));
    }

    /* #13236: 0xLate has a row in the second answer for the earlier window, 0xOnly has none. */
    [Theory]
    [InlineData("secondReachesLess", false)]
    [InlineData("secondReachesMore", false)]
    [InlineData("secondStartsLater", false)]
    [InlineData("secondCut", true)]
    public void ASecondAnswerForOtherHoursIsNotUsed_AndOneThatIsCutSpeaksOnlyForItsRows(string list, bool figures)
    {
        var late = DrawnRow(list, "0xLate");
        Assert.Equal((figures ? "" : "Not in top 3 before", figures ? "10" : "—"), (late.Status, late.Figures[1]));
        var only = DrawnRow(list, "0xOnly");
        Assert.Equal(("Not in top 3 before", "—"), (only.Status, only.Figures[1]));
        // The other window's second answer covers what its first did, and is used.
        Assert.Equal("5", DrawnRow(list, "0xEarly").Figures[0]);
    }

    [Theory]
    [InlineData("never", true, false)]
    [InlineData("aborted", false, false)]
    [InlineData("pickedOff", false, true)]
    public void AGridStoppedDuringItsSecondReads_DrawsNoComparison(string stop, bool compared, bool plain)
    {
        var page = Run().GetProperty("lists").GetProperty("stopped").GetProperty(stop);
        Assert.Equal(2, page.GetProperty("out").GetInt32());
        Assert.Equal((compared, plain), (page.GetProperty("compared").GetBoolean(), page.GetProperty("plain").GetBoolean()));
    }

    /* #13200: the same executions in both windows, in two of the read's plain rows, one of them below the earlier list's cut. */
    [Theory]
    [InlineData("splitQueries")]
    [InlineData("splitStore")]
    public void AQueryWithARowBelowTheCutInOneWindow_ShowsNoChange(string list)
    {
        var row = DrawnRow(list, "0xSplit");

        Assert.Equal("", row.Status);
        Assert.Equal(new[] { "20", "20", "+0.0%" }, row.Figures[..3]);
    }

    [Fact]
    public void ManyRowsOfOneKey_BecomeOneRow_WithExecutionWeightedAverages()
    {
        var merged = Run().GetProperty("merged");

        Assert.Equal(1, merged.GetProperty("count").GetInt32());
        Assert.Equal(40, merged.GetProperty("execs").GetInt32());
        Assert.Equal(175, merged.GetProperty("avg").GetDouble(), 6); // (10*100 + 30*200) / 40
        Assert.Equal("", merged.GetProperty("status").GetString());
    }

    [Fact]
    public void Procedures_MatchOnName_AndQueryStore_OnHashAcrossPlans()
    {
        var r = Run();
        var procs = r.GetProperty("procedures").EnumerateArray().ToArray();
        var qs = r.GetProperty("querystore").EnumerateArray().ToArray();

        Assert.Equal(new[] { "dbo.p", "dbo.gone" }, procs.Select(x => x.GetProperty("name").GetString()).ToArray());
        Assert.Equal("GONE", procs[1].GetProperty("status").GetString());
        Assert.Equal(100, procs[0].GetProperty("dur").GetDouble(), 6);
        // Query Store: the same hash under a different plan id is the same row, not one NEW and one GONE.
        Assert.Single(qs);
        Assert.Equal("", qs[0].GetProperty("status").GetString());
        Assert.Equal(50, qs[0].GetProperty("dur").GetDouble(), 6);
    }

    [Fact]
    public void AnEarlierWindowWithNoData_OrAFailedRead_DrawsThePlainGrid_NeverEveryRowNew()
    {
        var plans = Run().GetProperty("plans");

        Assert.Equal("delta", plans.GetProperty("ok").GetProperty("mode").GetString());
        Assert.Equal(6, plans.GetProperty("ok").GetProperty("rows").GetInt32());
        foreach (var name in new[] { "baselineEmpty", "baselineError", "baselineNoReason", "baselineNoExecutions", "baselineNoRows" })
        {
            var plan = plans.GetProperty(name);
            Assert.Equal("plain", plan.GetProperty("mode").GetString());
            Assert.StartsWith("No data for the comparison window", plan.GetProperty("notice").GetString());
        }

        // #13305: a reply that gives a reason, or a failed read, says it. The others have none, so they share the fixed sentence.
        string Notice(string name) => plans.GetProperty(name).GetProperty("notice").GetString()!;
        Assert.Contains("none", Notice("baselineEmpty"), System.StringComparison.Ordinal);
        Assert.Contains("boom", Notice("baselineError"), System.StringComparison.Ordinal);
        Assert.Single(new[] { Notice("baselineNoReason"), Notice("baselineNoExecutions"), Notice("baselineNoRows") }.Distinct());
        Assert.DoesNotContain(":", Notice("baselineNoReason"), System.StringComparison.Ordinal);

        var pinned = Run().GetProperty("pinnedDetail").GetString()!;
        Assert.Contains("24 hours", pinned, System.StringComparison.Ordinal);
        Assert.DoesNotContain("the last", pinned, System.StringComparison.Ordinal);

        // #6353: this window being the empty or unread one is said by its own card; the comparison notice would blame the wrong window.
        foreach (var name in new[] { "currentError", "currentEmpty", "bothEmpty" })
        {
            var plan = plans.GetProperty(name);
            Assert.Equal("plain", plan.GetProperty("mode").GetString());
            Assert.Equal(JsonValueKind.Null, plan.GetProperty("notice").ValueKind);
        }
    }

    [Fact]
    public void DeltaText_FollowsTheViewer()
    {
        var f = Run().GetProperty("formats");

        Assert.Equal("+12.3%", f.GetProperty("up").GetString());
        Assert.Equal("-4.0%", f.GetProperty("down").GetString());
        Assert.Equal("—", f.GetProperty("none").GetString());
        Assert.Equal(JsonValueKind.Null, f.GetProperty("zeroBase").ValueKind);
    }

    private static string[] Names(JsonElement page, string name) =>
        page.GetProperty(name).EnumerateArray().Select(x => x.GetString()!).ToArray();

    [Fact]
    public void RefreshingOrLeavingThePage_ReleasesTheGridsItDropped()
    {
        var page = Run().GetProperty("page");

        Assert.Equal(new[] { "near4:off", "far0:off", "store4:off" }, Names(page, "shownAfterRefreshes"));
        Assert.Equal(new[] { "far0", "near4", "store4" }, Names(page, "keptAfterRefreshes"));
        Assert.Empty(Names(page, "keptAfterLeaving"));
    }

    [Fact]
    public void APickAfterARefresh_RedrawsEveryGridStillOnThePage_AndOnlyThose()
    {
        var page = Run().GetProperty("page");

        Assert.Equal(new[] { "near4:yesterday", "far0:yesterday", "store4:yesterday" }, Names(page, "shownAfterPick"));
        Assert.Equal(new[] { "far0", "near4", "store4" }, Names(page, "drawnByPick"));
    }

    [Fact]
    public void ADragOnTheTimeSlicerAfterARefresh_RedrawsEveryGridOnThePage_AndAnotherServersSliceRedrawsNone()
    {
        var page = Run().GetProperty("page");

        // far0 is still the card on the page, so the drag reaches it too.
        Assert.Equal(new[] { "near4:off:narrowed", "far0:off:narrowed", "store4:off:narrowed" }, Names(page, "shownAfterDrag"));
        Assert.Equal(new[] { "far0", "near4", "store4" }, Names(page, "drawnByDrag"));
        Assert.Empty(Names(page, "drawnByOtherServer"));
    }

    /* Each line is what the page shows, then every card the drag drew: a card that is gone must not be among them (#13124). */
    [Fact]
    public void ADragDuringARefresh_OrAfterAFailedOne_ReachesTheCardOnThePageAndTheOneWaiting_AndNoOther()
    {
        var slices = Run().GetProperty("slices");
        var steps = slices.EnumerateObject().Select(p => p.Name + ": " + p.Value.GetString()).ToArray();

        Assert.Equal(
            string.Join("\n",
                "dragDuringRefresh: shown ranked0:6h tag0:6h | drawn ranked0:6h ranked1:6h tag0:6h tag1:6h",
                "afterSwap: shown ranked1:6h tag1:6h | drawn ",
                "dragAfterSwap: shown ranked1:12h tag1:12h | drawn ranked1:12h tag1:12h",
                "dragAfterFailedRefresh: shown ranked1:3h tag1:3h | drawn ranked1:3h tag1:3h",
                "overlayAfterFailedRefresh: Overlay: d, select 1 (avg CPU ms)",
                "dragAfterSupersededRefresh: shown ranked5:6h tag5:6h | drawn ranked5:6h ranked7:6h tag5:6h tag7:6h",
                "lastDrag: shown ranked7:12h tag7:12h | drawn ranked7:12h tag7:12h"),
            string.Join("\n", steps));
    }

    /* Each line is the bar on the page: its button, its status line and its rows (#13128). bar7 is the bar of the last refresh. */
    [Fact]
    public void ALiveRead_ShowsInTheBarOnThePageAndInOneWaiting_AndADroppedBarIsReleased()
    {
        var steps = Run().GetProperty("live").EnumerateObject().Select(p => p.Name + ": " + p.Value.GetString()).ToArray();
        const string read = "1 running request read live, kept for about an hour.";

        Assert.Equal(
            string.Join("\n",
                "clickAfterFailedRefresh: button off | Reading the running requests now... | ",
                "readAfterFailedRefresh: button on | " + read + " | select 1",
                "readWhileRefreshWaits: button on | " + read + " | select 2",
                "afterSwap: button on | " + read + " | select 2",
                "gridAfterEachRefresh: ok new, fail same, hold same, hold same, ok new",
                "keptAfterRefreshes: bar7",
                "keptAfterLeaving: "),
            string.Join("\n", steps));
    }

    /* #13633: status, change of executions and change of duration of a query in both windows, one that ran in this window only and one of the earlier window
       only. `says` and `never`: parts of the line above the grid. */
    [Theory]
    [InlineData("whole", "|-50.0%|+0.0%", "NEW|—|—", "GONE|-100.0%|-100.0%", "", "watched")]
    [InlineData("endedEarly", "|+0.0%|+0.0%", "NEW|—|—", "|—|—", "This window: Only a part was watched.;not known to be gone;compares executions per hour", "to be new")]
    [InlineData("endedEarlyBefore", "|-75.0%|+0.0%", "|—|—", "GONE|-100.0%|-100.0%", "The earlier window: Only a part was watched.;not known to be new;compares executions per hour", "to be gone")]
    [InlineData("gapSmall", "|-50.0%|+0.0%", "NEW|—|—", "|—|—", "not known to be gone;does not allow for the part of this window that was not watched", "is blank")]
    [InlineData("gapLarge", "|—|+0.0%", "NEW|—|—", "|—|—", "not known to be gone;Execs Δ is blank.", "per hour")]
    [InlineData("gapLargeBefore", "|—|+0.0%", "|—|—", "GONE|—|-100.0%", "not known to be new;Execs Δ is blank.", "to be gone")]
    [InlineData("unknown", "|-50.0%|+0.0%", "NEW|—|—", "|—|—", "This window: Only a part was watched.;not known to be gone", "Execs Δ")]
    [InlineData("unknownBefore", "|-50.0%|+0.0%", "|—|—", "GONE|-100.0%|-100.0%", "not known to be new", "Execs Δ")]
    [InlineData("lateAndGap", "|—|+0.0%", "NEW|—|—", "No full history now|—|—", "its data starts at;Execs Δ is blank.", "per hour")]
    [InlineData("lateAndEarlyEnd", "|+100.0%|+0.0%", "NEW|—|—", "No full history now|—|—", "its data starts at;compares executions per hour", "is blank")]
    [InlineData("lateAndReadOnly", "|—|+0.0%", "NEW|—|—", "No full history now|—|—", "its data starts at;Execs Δ is blank.", "per hour")]
    public void AWindowThatWasNotWatchedAsAWhole_MarksNoQueryGoneOrNew_AndSaysWhichPart(string name, string both, string onlyNow, string onlyBefore, string says, string never)
    {
        var plan = Run().GetProperty("watched").GetProperty(name);

        Assert.Equal([both, onlyNow, onlyBefore], WatchedRows(plan, "0xBoth", "0xNow", "0xBefore"));
        AssertNote(plan, says, never);
    }

    /* #13633: two databases, "a" writing all the time and "b" stopped in one window. */
    [Theory]
    [InlineData("readOnlyNow", "|—|+0.0%", "NEW|—|—", "|—|—", "In this window, the Query Store of b was READ_ONLY from {at} on;not known to be gone", "of a was")]
    [InlineData("readOnlyBefore", "|—|+0.0%", "|—|—", "GONE|—|-100.0%", "In the earlier window, the Query Store of b was READ_ONLY from {at} on;not known to be new", "of a was")]
    [InlineData("readOnlyShort", "|+0.0%|+0.0%", "NEW|—|—", "|—|—", "from {at} to {until}, so it stored nothing in that time;does not allow for the part of this window", "is blank for")]
    [InlineData("offThenReadOnly", "|—|+0.0%", "NEW|—|—", "|—|—", "In this window, the Query Store of b stored nothing from {at} on", " was ")]
    [InlineData("readOnlyElsewhere", "|+0.0%|+0.0%", "NEW|—|—", "GONE|-100.0%|-100.0%", "", "idle")]
    public void ADatabaseWhoseQueryStoreStoppedInOneWindow_IsNamed_AndTheOtherOneIsComparedAsBefore(string name, string both, string onlyNow, string onlyBefore, string says, string never)
    {
        var watched = Run().GetProperty("watched");
        var plan = watched.GetProperty(name);

        Assert.Equal([both, onlyNow, onlyBefore], WatchedRows(plan, "b 0xBoth", "b 0xNow", "b 0xBefore"));
        Assert.Equal(["|+0.0%|+0.0%", "NEW|—|—", "GONE|-100.0%|-100.0%"], WatchedRows(plan, "a 0xBoth", "a 0xNow", "a 0xBefore"));
        AssertNote(plan, says.Replace("{at}", watched.GetProperty("at").GetString(), System.StringComparison.Ordinal)
            .Replace("{until}", watched.GetProperty("until").GetString(), System.StringComparison.Ordinal), never);
    }

    /* #13633: without a query in both windows there is no change of executions to speak of, and a database without a row is not named. */
    [Theory]
    [InlineData("onlyGone", "not known to be gone", "Execs Δ")]
    [InlineData("onlyNew", "not known to be new", "Execs Δ")]
    [InlineData("readOnlyMany", "the Query Store of a was READ_ONLY all the time;the Query Store of b was READ_ONLY all the time;Execs Δ is blank.", "idle")]
    public void TheLineAboveTheGrid_SpeaksOnlyOfTheRowsItStandsOver(string name, string says, string never) =>
        AssertNote(Run().GetProperty("watched").GetProperty(name), says, never);

    private static string[] WatchedRows(JsonElement plan, params string[] names) =>
        names.Select(name => string.Join("|", plan.GetProperty("rows").GetProperty(name).EnumerateArray().Select(c => c.GetString()))).ToArray();

    private static void AssertNote(JsonElement plan, string says, string never)
    {
        var note = plan.GetProperty("note").GetString()!;
        Assert.All(says.Split(';', System.StringSplitOptions.RemoveEmptyEntries), part => Assert.Contains(part, note, System.StringComparison.Ordinal));
        Assert.DoesNotContain(never, note, System.StringComparison.Ordinal);
    }

    [Fact]
    public void PicksOnAPageThatIsNotRefreshed_KeepOnlyTheLatestDrawOfEachGrid()
    {
        Assert.Equal(new[] { "far0", "near4", "store4" }, Names(Run().GetProperty("page"), "keptAfterPicks"));
    }

    [Fact]
    public void APickInAPanelAfterARefresh_RedrawsThePanelOnThePage()
    {
        var r = Run().GetProperty("pickers");

        var notRedrawn = r.GetProperty("redrawn").EnumerateObject().Where(p => !p.Value.GetBoolean()).Select(p => p.Name).ToArray();
        Assert.True(notRedrawn.Length == 0, "Not redrawn after a pick: " + string.Join(", ", notRedrawn));
        Assert.True(r.GetProperty("errorAfterFailedRefresh").GetBoolean(), "a failed refresh must say so on the page");
        Assert.False(r.GetProperty("errorAfterPick").GetBoolean(), "a pick must take the failed refresh line away");

        // The picked panel's line, a neighbour panel's line, the page-wide line: only the first goes.
        var nested = r.GetProperty("nested").EnumerateObject().Select(p => p.Name + ": " + p.Value.GetString()).ToArray();
        Assert.Equal(4, nested.Length);
        Assert.All(nested, n => Assert.EndsWith(": true,true,true > false,true,true", n));
    }

    [Fact]
    public void AQueryStoreComparison_EndsAtTheLastFinishedInterval_InBothWindows_AndSaysSo()
    {
        var finished = Run().GetProperty("finished");
        string Text(string name) => finished.GetProperty(name).GetString()!;
        string Line(string name) => finished.GetProperty(name).GetProperty("line").GetString()!;
        string[] Cells(string name) => finished.GetProperty(name).GetProperty("cells").EnumerateArray().Select(c => c.GetString()!).ToArray();
        string?[] Shifts(string name) => finished.GetProperty(name).GetProperty("asks").EnumerateArray().Select(a => a[0].GetString()).ToArray();

        Assert.Equal(new[] { "0", "1" }, Shifts("moved"));
        Assert.Contains(Text("beforeStart") + " to " + Text("before"), Line("moved"), System.StringComparison.Ordinal);
        Assert.Contains(Text("end"), Line("moved"), System.StringComparison.Ordinal);
        Assert.Contains("+0.0%", Cells("moved"));
        Assert.DoesNotContain("finished", Line("onBorder"), System.StringComparison.Ordinal);

        Assert.Equal(new[] { "0", "1", "1" }, Shifts("raced"));
        Assert.Equal(Cells("moved"), Cells("raced"));

        Assert.Empty(Cells("none"));
        Assert.Contains("No interval has finished.", finished.GetProperty("none").GetProperty("notice").GetString(), System.StringComparison.Ordinal);
        Assert.Contains(Text("end"), finished.GetProperty("emptyUpToThere").GetProperty("notice").GetString(), System.StringComparison.Ordinal);

        /* A reply that does not prove that nothing ran keeps its own reason, and one that saw nothing names no end. */
        string Notice(string name) => finished.GetProperty(name).GetProperty("notice").GetString()!;
        Assert.Contains(Text("end"), Notice("filteredEmpty"), System.StringComparison.Ordinal);
        Assert.Contains("Nothing ran.", Notice("filteredEmpty"), System.StringComparison.Ordinal);
        Assert.Equal("Nobody watched.", Notice("unavailable"));

        Assert.Equal(Cells("moved"), Cells("leftOut"));
        Assert.Contains("One is left out.", Line("leftOut"), System.StringComparison.Ordinal);
        Assert.Contains("Close, not exact.", Line("leftOut"), System.StringComparison.Ordinal);
        Assert.Contains("One is left out.", Notice("leftOutOnly"), System.StringComparison.Ordinal);
        Assert.Empty(Cells("leftOutOnly"));
        Assert.All(new[] { "noDataBefore", "othersNoDataBefore" }, name =>
        {
            Assert.Equal(Cells("moved"), Cells(name));
            Assert.Contains("One has no data.", Line(name), System.StringComparison.Ordinal);
        });
        Assert.All(new[] { "failedNow", "failedBefore" }, name =>
        {
            Assert.Empty(Cells(name));
            Assert.Contains("timed out.", Notice(name), System.StringComparison.Ordinal);
        });
        Assert.Contains("+0.0%", Cells("began"));
        Assert.Contains("+0.0%", Cells("shorter"));
        Assert.DoesNotContain("+100.0%", Cells("shorter"));
        Assert.Contains(finished.GetProperty("shorterStart").GetString()!, Line("shorter"), System.StringComparison.Ordinal);

        Assert.Equal(new string?[] { null, null }, Shifts("planCache"));
        Assert.DoesNotContain("finished", Line("planCache"), System.StringComparison.Ordinal);
    }
}
