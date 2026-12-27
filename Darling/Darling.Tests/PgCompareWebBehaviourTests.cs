/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>#12810: the period comparison page, run in Node from the shipped scripts.</summary>
public sealed class PgCompareWebBehaviourTests
{
    /// <summary>#13244: the text of each section when the page reads these replies of the service.</summary>
    internal static Dictionary<string, string> RunServed(Dictionary<string, (string Earlier, string Later)> replies, int hours = 1)
    {
        var file = Path.GetTempFileName();
        try
        {
            File.WriteAllText(file, JsonSerializer.Serialize(replies.ToDictionary(r => r.Key, r => new { earlier = r.Value.Earlier, later = r.Value.Later })));
            return Run("served", file, hours).GetProperty("sections").EnumerateArray()
                .ToDictionary(s => s.GetProperty("id").GetString()!, s => s.GetProperty("text").GetString()!);
        }
        finally
        {
            File.Delete(file);
        }
    }

    private static JsonElement Run(string scenario, string? replies = null, int hours = 1)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-pg-compare-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(scenario);
        if (replies is not null)
        {
            psi.ArgumentList.Add(replies);
            psi.ArgumentList.Add(hours.ToString(System.Globalization.CultureInfo.InvariantCulture));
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
                Assert.Fail("the comparison harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the comparison harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    private static string?[] Strings(JsonElement e) => e.EnumerateArray().Select(Cell).ToArray();

    private static string? Cell(JsonElement x)
    {
        if (x.ValueKind != JsonValueKind.Object)
        {
            return x.GetString();
        }

        var change = x.GetProperty("change").GetString();
        return x.GetProperty("v").GetString() + " (was " + x.GetProperty("from").GetString() + (change!.Length > 0 ? ", " + change : "") + ")";
    }

    [Fact]
    public void TheTwoPeriodsHaveOneLength_AndNeverOverlap()
    {
        var r = Run("periods");

        Assert.Equal(new[] { "2026-03-10T00:00", "2026-03-10T06:00", "2026-03-10T06:00", "2026-03-10T12:00" }, Strings(r.GetProperty("previous")));
        Assert.Equal(new[] { "2026-03-09T06:00", "2026-03-09T12:00", "2026-03-10T06:00", "2026-03-10T12:00" }, Strings(r.GetProperty("yesterday")));
        Assert.Equal(new[] { "2026-03-03T06:00", "2026-03-03T12:00", "2026-03-10T06:00", "2026-03-10T12:00" }, Strings(r.GetProperty("lastweek")));
    }

    [Fact]
    public void QueriesAreMatched_NewAndGoneAreMarked_AndZeroHasNoPercent()
    {
        var r = Run("matching");
        var rows = r.GetProperty("rows").EnumerateArray().Select(Strings).ToArray();

        Assert.Equal(3, rows.Length);
        Assert.Equal(new[] { "app: select 1", "", "400 ms (was 100 ms, +300%)", "20 (was 10, +100%)", "20 ms (was 10 ms, +100%)" }, rows[0]);
        Assert.Equal(new[] { "app: select 3", "new", "8 ms (was 0 ms)", "2 (was 0)", "4 ms (was \u2014)" }, rows[1]);
        Assert.Equal(new[] { "app: select 2", "gone", "0 ms (was 5 ms, -100%)", "0 (was 1, -100%)", "\u2014 (was 5 ms)" }, rows[2]);
        Assert.Equal("new", r.GetProperty("zeroThenSome").GetString());
        Assert.Equal(new[] { "same", "about the same", "+8%" }, Strings(r.GetProperty("words")));
    }

    [Fact]
    public void ThePageReads_WithUnitsColumnsAndNothingCutForGood()
    {
        var r = Run("readable");

        var note = Assert.Single(r.GetProperty("plans").EnumerateArray());
        Assert.Equal("No plan was captured in either period.", note.GetProperty("text").GetString());
        Assert.EndsWith(new string('z', 200), note.GetProperty("detail").GetString());

        var activity = r.GetProperty("activity");
        Assert.Equal(new[] { "Measure", "Earlier", "Later", "Change" }, Strings(activity.GetProperty("headers")));
        var rows = activity.GetProperty("rows").EnumerateArray().Select(Strings).ToArray();
        Assert.Contains(rows, x => x.SequenceEqual(new[] { "Transactions", "62,000", "59,000", "-4.8%" }));
        Assert.Contains(rows, x => x.SequenceEqual(new[] { "Temp files written", "1.0 MB", "1.0 MB", "same" }));

        var top = r.GetProperty("top");
        Assert.DoesNotContain("Status", Strings(top.GetProperty("headers")));
        Assert.EndsWith(new string('y', 300), top.GetProperty("more").GetString());
        Assert.Contains("| 1.1 min (was 1.0 min, +8%) |", top.GetProperty("md").GetString());
    }

    [Fact]
    public void APeriodWithNoAnswerIsNamedAndNotCompared_AndAPartlyCollectedOneSaysSo()
    {
        var r = Run("sides");

        Assert.Equal(new[] { "Earlier period: boom" }, Strings(r.GetProperty("failed").GetProperty("notes")));
        Assert.Equal(0, r.GetProperty("failed").GetProperty("rows").GetInt32());
        Assert.Equal(new[] { "Later period: not collected then" }, Strings(r.GetProperty("none").GetProperty("notes")));
        Assert.Contains("only part of the earlier period", Assert.Single(Strings(r.GetProperty("partly").GetProperty("notes"))));
        Assert.Equal(1, r.GetProperty("partly").GetProperty("rows").GetInt32());
    }

    /// <summary>#13250: 6 of 24 hours held in the earlier period, at the later one's rate.</summary>
    [Fact]
    public void ATotalOfAPeriodHeldInPart_IsComparedPerHour_AndAShareOrAPeakAsItIs()
    {
        var r = Run("heldInPart");
        string?[] Row(string section, string state, string label) =>
            r.GetProperty(section).GetProperty(state).GetProperty("rows").EnumerateArray().Select(Strings).Single(x => x[0] == label);
        string Notes(string section, string state) => string.Join("\n", Strings(r.GetProperty(section).GetProperty(state).GetProperty("notes")));

        Assert.Equal(new[] { "Transactions", "600", "2,400", "about the same" }, Row("activity", "part", "Transactions"));
        Assert.Equal("+50%", Row("activity", "part", "Cache hit")[3]);
        Assert.Equal("about the same", Row("writes", "part", "WAL written")[3]);
        Assert.Equal("+50%", Row("vacuum", "part", "Peak workers")[3]);
        Assert.Contains("its data starts at", Notes("activity", "part"));
        Assert.Contains("hourly rates", Notes("activity", "part"));
        Assert.DoesNotContain("hourly rates", Notes("vacuum", "part"));

        Assert.Equal(new[] { "Transactions", "600", "2,400", "\u2014" }, Row("activity", "noStart", "Transactions"));
        Assert.Equal("+50%", Row("activity", "noStart", "Cache hit")[3]);
        Assert.Contains("held hours are not known", Notes("activity", "noStart"));

        Assert.Equal("+300%", Row("activity", "whole", "Transactions")[3]);
        Assert.Equal("", Notes("activity", "whole"));

        string?[] Only(string state, string label) => r.GetProperty(state).GetProperty("rows").EnumerateArray().Select(Strings).Single(x => x[0] == label);
        Assert.Equal("about the same", Only("stopped", "WAL written")[3]);
        Assert.Equal(new[] { "Transactions", "600", "600", "same" }, Only("sameHours", "Transactions"));
        Assert.Equal(new[] { "Deadlocks", "0", "2", "\u2014" }, Only("sameHours", "Deadlocks"));
    }

    /// <summary>#13250: the held part of a period cannot tell whether a row it lacks ran in the rest of it.</summary>
    [Fact]
    public void ARowMissingFromAPeriodHeldInPart_IsNeitherNewNorGone_AndTheOrderFollowsTheHourlyRates()
    {
        var r = Run("heldInPart");
        string?[][] Rows(JsonElement s) => s.GetProperty("rows").EnumerateArray().Select(Strings).ToArray();

        var part = Rows(r.GetProperty("queries").GetProperty("part"));
        Assert.Equal(new[] { "app: select 2", "", "480 ms (was 60 ms, +100%)", "48 (was 6, +100%)", "10 ms (was 10 ms, same)" }, part[0]);
        Assert.Equal(new[] { "app: select 3", "no full history before", "1 ms (was \u2014)", "1 (was \u2014)", "1 ms (was \u2014)" }, part.Single(x => x[0] == "app: select 3"));
        Assert.Equal("gone", part.Single(x => x[0] == "app: select 4")[1]);
        Assert.Equal("app: select 1", part[^1][0]);
        Assert.Equal("6,000 (was 24,000, about the same)", Rows(r.GetProperty("laterPart")).Single(x => x[0] == "app: select 1")[3]);
        Assert.Equal("no full history now", Rows(r.GetProperty("laterPart")).Single(x => x[0] == "app: select 2")[1]);
        Assert.Equal("24,000 (was 6,000, \u2014)", Rows(r.GetProperty("queries").GetProperty("noStart")).Single(x => x[0] == "app: select 1")[3]);

        Assert.Equal(new[] { "\u2014", "1.0 min", "\u2014" }, Rows(r.GetProperty("vacuum").GetProperty("part")).Single(x => x[0]!.EndsWith(".late", StringComparison.Ordinal))[1..]);
        Assert.Contains(Strings(r.GetProperty("plans").GetProperty("part").GetProperty("notes")), n => n!.Contains("may not be new", StringComparison.Ordinal));
    }

    /// <summary>#13575: a gap at the end of a period is compared per hour over the watched time, and one note names both ends of a gap.</summary>
    [Fact]
    public void APeriodThatEndsEarly_IsComparedPerHour_AndItsOneNoteNamesEachGap()
    {
        var r = Run("endGap");
        string Note(string state) => Assert.Single(Strings(r.GetProperty(state).GetProperty("notes")))!;

        foreach (var state in new[] { "end", "start", "both", "cutBoth", "laterEnd" })
        {
            Assert.Equal("about the same", Strings(r.GetProperty(state).GetProperty("rows")[0])[3]);
        }

        Assert.Equal("same", Strings(r.GetProperty("mixed").GetProperty("rows")[0])[3]);

        Assert.Contains("its data ends at ", Note("end"));
        Assert.DoesNotContain("starts at", Note("end"));
        Assert.Contains("its data starts at ", Note("start"));
        Assert.DoesNotContain("ends at", Note("start"));
        foreach (var state in new[] { "both", "cutBoth" })
        {
            Assert.Contains("its data starts at ", Note(state));
            Assert.Contains(" and ends at ", Note(state));
        }

        Assert.Contains("only part of the later period", Note("laterEnd"));
        Assert.Contains("the data of the earlier period starts at ", Note("mixed"));
        Assert.Contains("the data of the later period ends at ", Note("mixed"));
        Assert.Empty(Strings(r.GetProperty("none").GetProperty("notes")));
        /* One sample only, after the period's start: no held hours, and the late start is still named. */
        Assert.Contains("its data starts at ", Note("oneSample"));
        Assert.Contains(" and ends at ", Note("oneSample"));
    }

    [Fact]
    public void TheBiggestDifferencesComeFirst_AndAtMostTwentyRowsShow()
    {
        var r = Run("cap");
        var labels = Strings(r.GetProperty("labels"));

        Assert.Equal(Enumerable.Range(6, 20).Reverse().Select(i => "app: select " + i), labels);
        Assert.Equal(new[] { "20 of 25 rows." }, Strings(r.GetProperty("notes")));
    }

    [Fact]
    public void TheMarkdownHoldsTheReport_WithPipesAndLineBreaksEscaped_AndQueryTextCut()
    {
        var md = Run("markdown").GetProperty("md").GetString()!;
        var lines = md.Split('\n');

        Assert.Equal("# pg\\|one", lines[0]);
        Assert.Contains("Earlier: e1 to e2 (Zone)", lines);
        Assert.Contains("Later: l1 to l2 (Zone)", lines);
        Assert.Contains("## Top queries", lines);
        var row = lines.Single(l => l.StartsWith("| app: select"));
        Assert.StartsWith("| app: select a \\| b from \\<t\\\\ xxx", row);
        Assert.Contains("x... | new |", row);
        Assert.DoesNotContain("+", row);
        Assert.Equal(200 - "select a | b\nfrom <t\\ ".Length, row.Count(c => c == 'x'));
    }

    [Fact]
    public void ARowMissingFromACutList_IsNeitherNewNorGone()
    {
        var r = Run("cut");

        Assert.Equal("new", Strings(r.GetProperty("whole")[0])[1]);
        Assert.Equal(new[] { "app: select 1", "below top 100", "8 ms (was \u2014)", "2 (was \u2014)", "4 ms (was \u2014)" }, Strings(r.GetProperty("cut")[0]));
    }

    [Fact]
    public void AQueryIdInTwoDatabases_IsNotReportedAsAChangedPlan()
    {
        var plans = Run("databases").GetProperty("plans");

        Assert.Equal(0, plans.GetProperty("rows").GetInt32());
        Assert.Contains("Queries in more than one database are left out.", Strings(plans.GetProperty("notes")));
    }

    [Fact]
    public void OnlyAPlanThatRan_CountsAsAChangedPlan_AndACutListIsNoted()
    {
        var r = Run("plans");

        var row = Assert.Single(r.GetProperty("rows").EnumerateArray());
        Assert.Equal(new[] { "q1", "h1", "h2" }, Strings(row));
        Assert.Equal(r.GetProperty("notes").GetInt32() + 1, r.GetProperty("cutNotes").GetInt32());
    }

    [Fact]
    public void ALongestRunMissingFromAFullList_IsUnknown_AndFromAShortList_IsZero()
    {
        var r = Run("runs");

        var earlier = r.GetProperty("cutEarlier");
        Assert.Equal(new[] { "Longest run: app.late", "\u2014", "5.0 min", "\u2014" }, Strings(earlier.GetProperty("row")));
        Assert.Contains("Earlier", Assert.Single(Strings(earlier.GetProperty("notes"))));
        var later = r.GetProperty("cutLater");
        Assert.Equal(new[] { "Longest run: app.late", "5.0 min", "\u2014", "\u2014" }, Strings(later.GetProperty("row")));
        Assert.Contains("Later", Assert.Single(Strings(later.GetProperty("notes"))));
        Assert.Equal("new", Strings(r.GetProperty("whole").GetProperty("row"))[3]);
        Assert.Empty(Strings(r.GetProperty("whole").GetProperty("notes")));
    }

    [Fact]
    public void AFigureThatWasNotMeasured_IsADash_NotZero()
    {
        var r = Run("unmeasured");
        var rows = r.GetProperty("goneUntimed").EnumerateArray().Select(Strings).ToArray();

        /* The earlier period has no read time at all, so neither row can have one there, and no write was counted anywhere. */
        Assert.Equal("7 ms (was \u2014)", rows.Single(x => x[1] == "new")[3]);
        Assert.Equal("\u2014", rows.Single(x => x[1] == "gone")[3]);
        Assert.All(rows, x => Assert.Equal("\u2014", x[4]));
        Assert.Equal("5 ms (was \u2014)", Strings(r.GetProperty("noCalls")).Last());
    }

    [Theory]
    [InlineData("queries")]
    [InlineData("waits")]
    [InlineData("io")]
    [InlineData("plans")]
    [InlineData("activity")]
    public void ACutList_IsNamedWithItsPeriod(string section)
    {
        var notes = Strings(Run("listCuts").GetProperty(section));

        Assert.Contains("Earlier period", notes[0]);
        Assert.DoesNotContain("Later period", notes[0]);
        Assert.Contains("Later period", notes[1]);
        Assert.DoesNotContain("Earlier period", notes[1]);
        Assert.DoesNotContain("period:", notes[2]);
    }

    [Fact]
    public void AStatisticsReset_IsNotedOnItsPeriod()
    {
        var r = Run("reset");

        Assert.Contains("Earlier", Assert.Single(Strings(r.GetProperty("earlier"))));
        Assert.Empty(Strings(r.GetProperty("neither")));
    }

    [Fact]
    public void AWatchedPeriodWithNothingInIt_IsComparedAsZero_AndAPartlyWatchedOneIsNot()
    {
        var r = Run("measuredZero");
        string?[][] Rows(string id) => r.GetProperty(id).EnumerateArray().Select(Strings).ToArray();

        Assert.Contains(Rows("activity"), x => x.SequenceEqual(new[] { "Transactions", "0", "9", "new" }));
        /* The empty reply says nothing about the row counters. */
        Assert.Contains(Rows("activity"), x => x.SequenceEqual(new[] { "Rows inserted", "\u2014", "4", "\u2014" }));
        Assert.Equal(new[] { "b, o, c", "new", "3 (was 0)", "\u2014", "2 (was 0)" }, Assert.Single(Rows("io")));
        Assert.Contains(Rows("vacuum"), x => x.SequenceEqual(new[] { "Peak workers", "0", "2", "new" }));
        Assert.All(r.GetProperty("cut").EnumerateArray(), n => Assert.Equal(0, n.GetInt32()));
        Assert.All(r.GetProperty("cutNotes").EnumerateArray(), n => Assert.True(n.GetInt32() > 0));
    }

    [Theory]
    [InlineData("configCutOne")]
    [InlineData("configNotHeld")]
    [InlineData("configThrough")]
    public void ASpanOfSettingsNobodyWatched_KeepsItsMessage_AndIsNotNoRows(string scenario)
    {
        var text = Config(Run(scenario)).GetProperty("text").GetString();

        Assert.Contains("EMPTY-REPLY", text);
        Assert.DoesNotContain("No rows.", text);
    }

    [Fact]
    public void AnEmptyCutEarlierSettingsRead_IsNamedBesideTheLaterRows_AndAWatchedOneIsQuiet()
    {
        var cut = Config(Run("configCut"));
        Assert.Contains("work_mem", Strings(cut.GetProperty("cells")));
        Assert.Contains("Earlier period", cut.GetProperty("text").GetString());
        Assert.Contains("EMPTY-REPLY", cut.GetProperty("text").GetString());

        var watched = Config(Run("configWatched")).GetProperty("text").GetString();
        Assert.Contains("No setting changed", watched);
        Assert.DoesNotContain("No rows.", watched);
        Assert.DoesNotContain("EMPTY-REPLY", watched);
    }

    [Fact]
    public void AnAuroraCheckpointNote_IsShown_AndTakesTheCheckpointRowsAway_OnlyWhereTheReplyHasIt()
    {
        var r = Run("reasons");

        var aurora = r.GetProperty("aurora");
        Assert.Contains("CLOCK-NOTE", aurora.GetProperty("detail").GetString());
        Assert.Contains("NO-WAL", aurora.GetProperty("detail").GetString());
        Assert.Equal(new[] { "Background writer buffers" }, Strings(aurora.GetProperty("labels")));
        /* #13296: only a server that made restart points has a row for them. */
        Assert.Contains("Restart points", Strings(r.GetProperty("standby").GetProperty("labels")));
        Assert.DoesNotContain("Restart points", Strings(r.GetProperty("stock").GetProperty("labels")));
        /* A reset of the checkpointer's counters touches only rows that are not drawn. */
        var reset = r.GetProperty("auroraReset");
        Assert.Equal(new[] { "Background writer buffers" }, Strings(reset.GetProperty("labels")));
        Assert.Equal(0, reset.GetProperty("warns").GetInt32());
        var stock = r.GetProperty("stock");
        Assert.Contains("Timed checkpoints", Strings(stock.GetProperty("labels")));
        Assert.Contains("Requested checkpoints", Strings(stock.GetProperty("labels")));
        Assert.Equal("", stock.GetProperty("text").GetString());
        Assert.Contains("Later period", r.GetProperty("restarted").GetProperty("text").GetString());
        Assert.Contains("restarted", r.GetProperty("restarted").GetProperty("text").GetString());
    }

    [Fact]
    public void RowCountsThatOnePeriodLacks_AreNamedWithThatPeriod()
    {
        var r = Run("reasons");

        var text = r.GetProperty("uncounted").GetProperty("text").GetString();
        Assert.Contains("Earlier period", text);
        Assert.Contains("row counts", text);
        Assert.DoesNotContain("Later period", text);
        Assert.Equal("", r.GetProperty("counted").GetProperty("text").GetString());
    }

    [Fact]
    public void AutovacuumTurnedOff_IsAWarning_WithThePeriodItIsTrueOf()
    {
        var off = Run("reasons").GetProperty("off");
        string Text(string id) => off.GetProperty(id).GetProperty("text").GetString()!;
        int Warns(string id) => off.GetProperty(id).GetProperty("warns").GetInt32();

        Assert.Contains("Autovacuum was off", Text("both"));
        Assert.Contains("No autovacuum worker ran", Text("both"));
        Assert.DoesNotContain("period: Autovacuum", Text("both"));
        Assert.Equal(1, Warns("both"));
        Assert.Contains("Later period: Autovacuum was off", Text("later"));
        Assert.Equal(1, Warns("later"));
        Assert.Contains("Peak workers", Strings(off.GetProperty("later").GetProperty("labels")));
        Assert.Contains("Earlier period: Autovacuum was off", Text("earlierRows"));
        Assert.DoesNotContain("Autovacuum was off", Text("on"));
        Assert.Equal(0, Warns("on"));
    }

    [Fact]
    public void AMissingReadTime_NamesTheSetting_OnlyWhenTheSettingWasCollected()
    {
        var timing = Run("reasons").GetProperty("timing");

        var guessed = timing.GetProperty("guessed").GetProperty("text").GetString();
        Assert.Contains("read time", guessed);
        Assert.DoesNotContain("track_io_timing", guessed);
        Assert.Contains("track_io_timing", timing.GetProperty("known").GetProperty("text").GetString());
    }

    [Fact]
    public void AQuietSentence_NeedsBothPeriodsWatched_AndIsNoWarning()
    {
        var r = Run("reasons");

        var quiet = r.GetProperty("quiet").EnumerateArray().ToArray();
        Assert.Contains("No reads from storage", quiet[0].GetProperty("text").GetString());
        Assert.Contains("No autovacuum worker ran", quiet[1].GetProperty("text").GetString());
        Assert.All(quiet, q =>
        {
            Assert.Contains("in either period", q.GetProperty("text").GetString());
            Assert.Equal(0, q.GetProperty("warns").GetInt32());
        });

        Assert.Contains("No database activity was recorded in either period", r.GetProperty("settled").GetProperty("text").GetString());
        Assert.All(r.GetProperty("resets").EnumerateArray(), x => Assert.DoesNotContain("No database activity", x.GetProperty("text").GetString()));
        Assert.Contains("No changed plan", r.GetProperty("samePlan").GetProperty("text").GetString());

        var careful = r.GetProperty("careful").EnumerateArray().ToArray();
        Assert.All(careful, c =>
        {
            Assert.DoesNotContain("No reads from storage", c.GetProperty("text").GetString());
            Assert.DoesNotContain("No autovacuum worker ran in either period", c.GetProperty("text").GetString());
            Assert.True(c.GetProperty("warns").GetInt32() > 0);
        });
        /* One period watched and idle beside one that was not: the one without data is named, and only that one warns. */
        Assert.Contains("Later period: The workers were not watched", careful[2].GetProperty("text").GetString());
        Assert.Equal(1, careful[2].GetProperty("warns").GetInt32());
        Assert.Contains("Earlier period: The workers were not watched", careful[5].GetProperty("text").GetString());
    }

    /// <summary>#13244: two periods before the server was added, over the answers the web read makes of the tool's long text.</summary>
    [Fact]
    public async Task PeriodsBeforeTheServerWasAdded_SayThat_AndNotTheSectionsFixedText()
    {
        var added = new DateTime(2026, 3, 11, 0, 0, 0, DateTimeKind.Utc);
        var own = JsonSerializer.Serialize(new { status = "unavailable", message = "Nothing was read. " + new string('x', 200) });
        async Task<(string, string)> Asked(string read) => (
            await WebDataStartNote.AddAsync(null!, read, "pg", 1, "2026-03-10T11:00:00Z", own, null, TestContext.Current.CancellationToken, added),
            await WebDataStartNote.AddAsync(null!, read, "pg", 1, "2026-03-10T12:00:00Z", own, null, TestContext.Current.CancellationToken, added));

        var text = RunServed(new()
        {
            ["get_pg_autovacuum_workers"] = await Asked("get_pg_autovacuum_workers"),
            ["get_pg_server_config_changes"] = await Asked("get_pg_server_config_changes"),
        });

        Assert.DoesNotContain("not watched in full", text["vacuum"]);
        Assert.Contains("Both periods: ", text["vacuum"]);
        Assert.DoesNotContain("not watched in full", text["config"]);
    }

    /// <summary>#13244: every section beside a period without an answer. The server was added between the periods, so the web read answers the
    /// earlier one with that date and hands the later one's rows on.</summary>
    [Fact]
    public async Task EverySection_IsDrawn_WhenEitherPeriodHasNoAnswer()
    {
        var added = new DateTime(2026, 3, 10, 11, 30, 0, DateTimeKind.Utc);
        var own = JsonSerializer.Serialize(new { status = "unavailable", message = "Nothing was read. " + new string('x', 200) });
        Dictionary<string, (string None, string Rows)> replies = [];
        foreach (var read in Strings(Run("reads").GetProperty("reads")))
        {
            var rows = JsonSerializer.Serialize(new Dictionary<string, string?> { ["server"] = "pg", ["status"] = WebDataStartNote.RowStatusByRead[read!] ?? "ok" });
            replies[read!] = (
                await WebDataStartNote.AddAsync(null!, read!, "pg", 1, "2026-03-10T11:00:00Z", own, null, TestContext.Current.CancellationToken, added),
                await WebDataStartNote.AddAsync(null!, read!, "pg", 1, "2026-03-10T12:00:00Z", rows, null, TestContext.Current.CancellationToken, added));
        }

        var earlier = replies.ToDictionary(r => r.Key, r => (r.Value.None, r.Value.Rows));
        var later = replies.ToDictionary(r => r.Key, r => (r.Value.Rows, r.Value.None));
        var both = replies.ToDictionary(r => r.Key, r => (r.Value.None, r.Value.None));
        var earlierMissing = RunServed(earlier);
        var laterMissing = RunServed(later);
        var bothMissing = RunServed(both);
        /* A server without measured waits: the sampled read fills the Waits section. */
        const string NotMeasured = "{\"status\":\"not_collected\",\"message\":\"not this engine\"}";
        var sampled = new[] { earlier, later, both }.SelectMany(r => RunServed(new(r) { ["get_pg_wait_stats"] = (NotMeasured, NotMeasured) }));

        Assert.Equal(replies.Count - 1, earlierMissing.Count);
        Assert.All(earlierMissing.Concat(laterMissing).Concat(bothMissing).Concat(sampled), s => Assert.DoesNotContain("This section failed", s.Value));
        Assert.Contains("Earlier period: This server was added", earlierMissing["writes"]);
        Assert.Contains("Later period: This server was added", laterMissing["writes"]);
        Assert.Contains("Both periods: This server was added", bothMissing["writes"]);
    }

    /// <summary>#13244: the coverage field describes the read, so the custom view editor makes no tile of it.</summary>
    [Fact]
    public void TheCoverageField_IsNoStatTile() => Assert.Equal(new[] { "total" }, Strings(Run("editorKeys").GetProperty("keys")));

    [Fact]
    public void TheEndBox_RedrawsOnLeaveOrEnter_OnlyWithANewValue()
    {
        var r = Run("endBox");

        Assert.False(r.GetProperty("untouched").GetBoolean());
        Assert.False(r.GetProperty("typing").GetBoolean());
        Assert.True(r.GetProperty("blur").GetBoolean());
        Assert.True(r.GetProperty("enter").GetBoolean());
        Assert.False(r.GetProperty("afterLeaving").GetBoolean());
    }

    private static JsonElement Config(JsonElement run) =>
        run.GetProperty("sections").EnumerateArray().Single(s => s.GetProperty("id").GetString() == "config");

    [Fact]
    public void LastWeek_ReadsTheWholeEarlierPeriod_AndListsAChangeInIt()
    {
        var r = Run("lastweek");
        var reads = r.GetProperty("asked").EnumerateArray()
            .Where(a => a.GetProperty("tool").GetString() == "get_pg_server_config_changes")
            .Select(a => (End: a.GetProperty("asOf").GetDateTime(), Hours: int.Parse(a.GetProperty("hours").GetString()!)))
            .Where(a => a.Hours <= 168)
            .ToArray();

        Assert.Contains(reads, a => a.End >= new DateTime(2026, 3, 3, 12, 0, 0, DateTimeKind.Utc)
            && a.End.AddHours(-a.Hours) <= new DateTime(2026, 3, 3, 11, 0, 0, DateTimeKind.Utc));
        /* Five cells a row: newest first, and the change that both answers hold is listed once. */
        var names = Strings(Config(r).GetProperty("cells")).Where((_, i) => i % 5 == 1);
        Assert.Equal(new[] { "work_mem", "at_the_seam", "jit" }, names);
        Assert.Contains("newest 2", Config(r).GetProperty("text").GetString());
    }

    [Fact]
    public void AChangedSetting_ShowsItsUnit()
    {
        var cells = Strings(Config(Run("page")).GetProperty("cells")).ToArray();
        Assert.Equal(new[] { "16384", "32768", "8kB" }, cells[2..5]);
    }

    [Fact]
    public void LastWeek_WhenTheEarlierReadFails_TheOtherRowsShow_AndTheMissingPartIsNamed()
    {
        var config = Config(Run("lastweekFailed"));
        var text = config.GetProperty("text").GetString();

        Assert.Contains("work_mem", Strings(config.GetProperty("cells")));
        Assert.Contains("Earlier period", text);
        Assert.Contains("config read broke", text);
        Assert.DoesNotContain("No rows.", text);
    }

    [Fact]
    public void AServerWithoutMeasuredWaits_ShowsTheSampledTotals()
    {
        var r = Run("sampled");
        var waits = r.GetProperty("sections").EnumerateArray().Single(s => s.GetProperty("id").GetString() == "waits");

        Assert.Equal(new[] { "IO: DataFileRead", "50 mswas 10 ms (+400%)" }, Strings(waits.GetProperty("cells")));
        Assert.Equal(16, r.GetProperty("asked").GetArrayLength());
    }

    [Fact]
    public void TheAddressCarriesTheWholeState()
    {
        var r = Run("address");
        var back = r.GetProperty("back");

        Assert.Equal("a b&c", back.GetProperty("server").GetString());
        Assert.Equal("2026-03-10T12:00:00.000Z", back.GetProperty("end").GetString());
        Assert.Equal(6, back.GetProperty("hours").GetInt32());
        Assert.Equal("lastweek", back.GetProperty("with").GetString());
        var odd = r.GetProperty("odd");
        Assert.Equal(24, odd.GetProperty("hours").GetInt32());
        Assert.Equal("previous", odd.GetProperty("with").GetString());
        Assert.Equal(JsonValueKind.Null, odd.GetProperty("end").ValueKind);
        Assert.Equal(JsonValueKind.Null, r.GetProperty("other").ValueKind);
    }

    [Fact]
    public void ThePageDrawsEverySection_WhenOneReadFails()
    {
        var r = Run("page");
        var sections = r.GetProperty("sections").EnumerateArray().ToArray();
        var asked = r.GetProperty("asked").EnumerateArray().ToArray();

        Assert.Equal(new[] { "activity", "queries", "waits", "io", "writes", "vacuum", "plans", "config" }, sections.Select(s => s.GetProperty("id").GetString()));
        Assert.Contains("Later period: wait read broke", sections[2].GetProperty("text").GetString());
        Assert.Contains("<b>bold</b>", sections[1].GetProperty("cells")[0].GetString());
        Assert.Contains("work_mem", Strings(sections[7].GetProperty("cells")));
        Assert.Equal(15, asked.Length);
        Assert.All(asked, a => Assert.True(a.GetProperty("signal").GetBoolean()));
    }
}
