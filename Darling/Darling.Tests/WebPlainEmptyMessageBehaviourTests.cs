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
/// #7410: a PostgreSQL panel whose read says a setup step is missing shows one plain sentence, and the tool's full text is behind a click.
/// The sentence is built from the reply's structured <c>hints</c>, never from the message. These run the shipped <c>panels.js</c> and
/// <c>util.js</c> under Node (<c>web-plain-empty-harness.mjs</c>); skipped when Node is not installed.
/// </summary>
public sealed class WebPlainEmptyMessageBehaviourTests
{
    private static readonly Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-plain-empty-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped panel script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the plain empty message harness did not finish in 20 s");
            }

            Assert.True(proc.ExitCode == 0, "the plain empty message harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n')[0]);
            return doc.RootElement.Clone();
        }
    }

    [Fact]
    public void AMissingExtension_ShowsOnePlainSentence_AndTheFullTextBehindAClick()
    {
        var r = Run();
        var e = r.GetProperty("extension");
        var shown = e.GetProperty("text").GetString()!;
        Assert.StartsWith("pg_buffercache is not installed on this server, so this panel has nothing to show. Install the extension to fill this panel.", shown, StringComparison.Ordinal);
        Assert.DoesNotContain("restart", shown, StringComparison.Ordinal);
        Assert.Equal(1, e.GetProperty("hasDetails").GetInt32());
        Assert.Equal("More detail", e.GetProperty("summary").GetString());
        Assert.Equal(r.GetProperty("message").GetString(), e.GetProperty("detailBody").GetString());
        Assert.Contains("SQLSTATE 42P01", e.GetProperty("detailBody").GetString()!, StringComparison.Ordinal);

        /* #13734: Performance Insights off and auto_explain not loaded have a short line of their own, and it names no extension. */
        foreach (var (reason, subject) in new[] { ("performance_insights_off", "Performance Insights"), ("auto_explain_not_loaded", "auto_explain") })
        {
            foreach (var key in new[] { reason, reason + "_past" })
            {
                var line = r.GetProperty(key);
                Assert.Contains(subject, line.GetProperty("text").GetString()!, StringComparison.Ordinal);
                Assert.DoesNotContain("extension", line.GetProperty("text").GetString()!.Split("More detail")[0], StringComparison.Ordinal);
                Assert.Equal(1, line.GetProperty("hasDetails").GetInt32());
            }
        }
    }

    private static void AssertShort(JsonElement r, string name, string line, string full)
    {
        var strip = r.GetProperty(name);
        Assert.Equal(line, strip.GetProperty("text").GetString()!.Split("More detail")[0]);
        Assert.Equal(1, strip.GetProperty("hasDetails").GetInt32());
        Assert.Equal(full, strip.GetProperty("detailBody").GetString());
    }

    /// <summary>#13750: a loaded auto_explain logs no plan until its threshold is set, so the panel names both steps.</summary>
    [Fact]
    public void AutoExplainNotLoaded_NamesTheThresholdAsTheSecondStep()
    {
        var shown = Run().GetProperty("auto_explain_not_loaded").GetProperty("text").GetString()!.Split("More detail")[0];
        Assert.Contains("shared_preload_libraries", shown, StringComparison.Ordinal);
        Assert.Contains("auto_explain.log_min_duration", shown, StringComparison.Ordinal);
    }

    /// <summary>#13750: a panel gives the reason the reply knows. That nothing was collected is said only for a range without a run.</summary>
    [Fact]
    public void EachWindowState_HasItsOwnLine_AndOnlyARangeWithoutARunSaysNothingWasCollected()
    {
        var states = Run().GetProperty("states");
        string Line(string name) => states.GetProperty(name).GetProperty("text").GetString()!.Split("More detail")[0];

        var lines = states.EnumerateObject().ToDictionary(s => s.Name, s => Line(s.Name));
        Assert.Equal(["notWatched"], lines.Where(l => l.Value.StartsWith("No data was collected", StringComparison.Ordinal)).Select(l => l.Key));
        Assert.Equal(lines.Count, lines.Values.Distinct(StringComparer.Ordinal).Count());
        Assert.Contains("blocked process threshold is 0", lines["thresholdOff"], StringComparison.Ordinal);
        Assert.DoesNotContain("Collectors", lines["thresholdOff"], StringComparison.Ordinal);
        Assert.Contains("no run succeeded", lines["failed"], StringComparison.Ordinal);
        Assert.Contains("Collectors", lines["failed"], StringComparison.Ordinal);
        Assert.Contains("some can be missing", lines["partlyRead"], StringComparison.Ordinal);
        Assert.Contains("does not cover the whole range", lines["partlyWatched"], StringComparison.Ordinal);
        Assert.Contains("could not be read", lines["unknown"], StringComparison.Ordinal);
        Assert.Contains("No deadlock was recorded", lines["unheardOf"], StringComparison.Ordinal);
        Assert.Contains("no longer stored", lines["trendNotHeld"], StringComparison.Ordinal);
    }

    [Fact]
    public void ALongMessage_IsOneSentenceForItsStatus_AndTheWholeTextIsBehindAClick()
    {
        var r = Run();
        var m = r.GetProperty("longMessages");
        var never = m.GetProperty("never").GetString()!;
        var quiet = m.GetProperty("quiet").GetString()!;
        const string First = "No deadlock was recorded for example-sql-01 in the last 4 hours.";

        AssertShort(r, "longUnavailable", "No data was collected for this range. Check the Collectors panel.", never);
        AssertShort(r, "longEmpty", "No deadlocks in this window.", quiet);
        AssertShort(r, "longEmptyNoText", First, quiet);
        AssertShort(r, "longNotCollected", First, quiet);
        var precondition = r.GetProperty("longPrecondition");
        Assert.Equal(never, precondition.GetProperty("text").GetString());
        Assert.Equal(0, precondition.GetProperty("hasDetails").GetInt32());
    }

    /// <summary>#13185: a range before the server was added says so, and the Collectors sentence stays for a range that should hold data.</summary>
    [Theory]
    [InlineData("rangeLine")]
    [InlineData("rangeLineWins")]
    public void ALongAnswerForARangeOutsideTheData_ShowsTheRangesSentence_AndKeepsTheReadsText(string name)
    {
        var strip = Run().GetProperty(name);
        var shown = strip.GetProperty("text").GetString()!.Split("More detail")[0];
        Assert.StartsWith("This server was added on ", shown, StringComparison.Ordinal);
        Assert.DoesNotContain("Collectors", shown, StringComparison.Ordinal);
        Assert.Contains("No Waiting Tasks collector run has ever been recorded", strip.GetProperty("detailBody").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>#13185: rows that were collected and are gone never send the reader to the Collectors panel.</summary>
    [Theory]
    [InlineData("notHeldNote", "no longer stored", "No Waiting Tasks collector run has ever been recorded")]
    [InlineData("notHeldLongNote", "holds no data", "No Waiting Tasks collector run has ever been recorded")]
    [InlineData("notHeldNoNote", "not stored for this range", "cannot rank by reads")]
    public void ALongAnswerForPurgedRows_SaysTheyAreGone_AndKeepsTheReadsText(string name, string says, string kept)
    {
        var strip = Run().GetProperty(name);
        var shown = strip.GetProperty("text").GetString()!.Split("More detail")[0];
        Assert.Contains(says, shown, StringComparison.Ordinal);
        Assert.DoesNotContain("Collectors", shown, StringComparison.Ordinal);
        Assert.Contains(kept, strip.GetProperty("detailBody").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>#14176: only a counted loss says that events were lost. An uncounted one has its own caveat, and is no all-clear.</summary>
    [Fact]
    public void ALossWithoutACount_HasAnotherCaveatThanACountedOne()
    {
        var r = Run();
        string Shown(string name) => r.GetProperty(name).GetProperty("text").GetString()!.Split("More detail")[0];
        Assert.Equal(Shown("longLossy"), Shown("longDropped"));
        Assert.NotEqual(Shown("longLossy"), Shown("longUncounted"));
        Assert.NotEqual(Shown("longEmpty"), Shown("longUncounted"));
        Assert.Contains("incomplete", Shown("longUncounted"), StringComparison.Ordinal);
    }

    [Fact]
    public void AnAnswerThatLostEventsOrWasCut_NeverBecomesTheCleanSentence()
    {
        var r = Run();
        var m = r.GetProperty("longMessages");
        var lossy = m.GetProperty("lossy").GetString()!;
        const string First = "No deadlock was recorded for example-sql-01 in the last 4 hours.";

        AssertShort(r, "longLossy", First.TrimEnd('.') + ", and events were lost before collection, so this is incomplete.", lossy);
        AssertShort(r, "longLossyWins", First.TrimEnd('.') + ", and events were lost before collection, so this is incomplete.", lossy);
        /* A cut range does not hide the loss. */
        Assert.Contains(lossy, r.GetProperty("longCutLossy").GetRawText());
        const string Watched = "Only 10:00 to 11:00 was watched, and nothing was found in it.";
        AssertShort(r, "longCut", Watched, m.GetProperty("cut").GetString()!);
        AssertShort(r, "longCutPanel", Watched, m.GetProperty("cut").GetString()!);
        AssertShort(r, "longCutNoText", First.TrimEnd('.') + ", and the collected data does not cover the whole range.", m.GetProperty("quiet").GetString()!);
    }

    [Fact]
    public void AnEmptyAnswerOverALateStart_SaysMoreThanWhereTheDataStarts_AndKeepsTheReadsOwnText()
    {
        var r = Run();
        var shown = r.GetProperty("lateStart");
        Assert.Contains("watch-claim", shown.GetProperty("cls").GetString()!, StringComparison.Ordinal);
        Assert.False(shown.GetProperty("text").GetString()!.StartsWith("Data starts", StringComparison.Ordinal));
        Assert.Equal(r.GetProperty("longMessages").GetProperty("quiet").GetString(), shown.GetProperty("detailBody").GetString());
    }

    [Fact]
    public void AnExtensionThatNeedsAPreload_SaysSo()
    {
        var shown = Run().GetProperty("extensionRestart").GetProperty("text").GetString()!;
        Assert.Contains("pg_qualstats", shown);
        Assert.Contains("shared_preload_libraries", shown);
        Assert.Contains("restart", shown);
    }

    [Fact]
    public void APanelsOwnExtensionSentence_IsUsedWhenTheReplyNamesAMissingExtension()
    {
        var p = Run().GetProperty("panelOwnLine");
        Assert.StartsWith("pg_stat_kcache is not installed on this server, so per-query OS CPU is not collected.", p.GetProperty("text").GetString(), StringComparison.Ordinal);
        Assert.Equal(1, p.GetProperty("hasDetails").GetInt32());
    }

    [Fact]
    public void ASourceTheLoginCannotRead_ShowsOneSentence_AndKeepsTheText()
    {
        var p = Run().GetProperty("sourceUnreadable");
        Assert.StartsWith("The monitoring login could not read the source for this panel on this server.", p.GetProperty("text").GetString(), StringComparison.Ordinal);
        Assert.DoesNotContain("named non-fatal skip", p.GetProperty("text").GetString()!.Split("More detail")[0], StringComparison.Ordinal);
        Assert.Equal(1, p.GetProperty("hasDetails").GetInt32());
        Assert.StartsWith("The monitoring login could not read the source for this panel in this range.",
            Run().GetProperty("pastSourceUnreadable").GetProperty("text").GetString(), StringComparison.Ordinal);
        /* #13641: a past range of plan capture has its own sentence, not the present one and not the whole message. */
        foreach (var key in new[] { "PlanNotReady", "PlanNotKnown", "PlanLimit" })
        {
            Assert.NotEqual(Text("present" + key), Text("past" + key));
            Assert.NotEqual(Text("plain" + key), Text("past" + key));
        }

        static string Text(string key) => Run().GetProperty(key).GetProperty("text").GetString()!.Split("More detail")[0];
    }

    [Fact]
    public void PlanCaptureThatIsNotReady_SaysHowManySettings_WithoutTheFacetDump()
    {
        var p = Run().GetProperty("planCapture");
        var shown = p.GetProperty("text").GetString()!;
        Assert.StartsWith("2 settings that plan capture needs are not ready on this server, so no plans are captured.", shown, StringComparison.Ordinal);
        Assert.Equal(1, p.GetProperty("hasDetails").GetInt32());
        Assert.Contains("capture_threshold = -1 | extension_available = false", p.GetProperty("detailBody").GetString()!, StringComparison.Ordinal);
    }

    [Fact]
    public void PlanCaptureThatAuroraCannotAttribute_SaysItIsAnEngineLimit_NotASetting()
    {
        var p = Run().GetProperty("planAttributionLimit");
        var shown = p.GetProperty("text").GetString()!;
        Assert.StartsWith("Plans are not captured on this server, and no setting changes that.", shown, StringComparison.Ordinal);
        Assert.Contains("Aurora PostgreSQL", shown, StringComparison.Ordinal);
        Assert.Equal(1, p.GetProperty("hasDetails").GetInt32());
    }

    [Fact]
    public void AReplyWithNoStructuredReason_StillShowsItsText_WithNothingBehindAClick()
    {
        var r = Run();
        foreach (var name in new[] { "noReason", "unknownReason" })
        {
            var p = r.GetProperty(name);
            Assert.Equal(0, p.GetProperty("hasDetails").GetInt32());
            Assert.Equal("strip empty", p.GetProperty("cls").GetString());
        }

        Assert.Equal("No query statistics in this window.", r.GetProperty("noReason").GetProperty("text").GetString());
        Assert.Equal("Plain text.", r.GetProperty("unknownReason").GetProperty("text").GetString());
        Assert.Equal("No deadlocks.", r.GetProperty("emptyWins").GetProperty("text").GetString());
    }

    /* #7552: the pointer names the panel that says why. */
    private static string SamePointer(string title) => "Empty for the same reason as " + title + ".";

    private static string[] Bodies(JsonElement r, string name)
        => System.Linq.Enumerable.ToArray(System.Linq.Enumerable.Select(r.GetProperty(name).EnumerateArray(), x => x.GetString()!));

    [Fact]
    public void PanelsOverOneEmptyRead_SayTheMessageOnce_AndTheRestPointAtIt()
    {
        var r = Run();
        var message = r.GetProperty("fanoutMessage").GetString()!;
        var bodies = Bodies(r, "fanoutThreeEmpty");
        Assert.Equal(message, bodies[0]);
        Assert.Equal(SamePointer("A"), bodies[1]);
        Assert.Equal(SamePointer("A"), bodies[2]);
        // Panels with span sit side by side, so the first can be to the left: the pointer must not claim a direction.
        Assert.DoesNotContain("above", bodies[1], StringComparison.Ordinal);
    }

    /// <summary>#7724: an offline server's panels over one read each print the collected-through sentence in the viewer's local time, with no pointer to another panel.</summary>
    [Fact]
    public void AnOfflineReadWithCollectedThrough_PrintsOneSentenceInLocalTime_OnEveryPanel()
    {
        var r = Run();
        var local = r.GetProperty("throughLocal").GetString()!;
        var expected = "Nothing was recorded through the last collection at " + local + ". Nothing after that is known.";
        foreach (var body in Bodies(r, "fanoutCollectedThrough"))
        {
            Assert.Equal(expected, body);
        }

        var panel = r.GetProperty("panelCollectedThrough");
        Assert.Equal(expected, panel.GetProperty("text").GetString());
        Assert.Equal(0, panel.GetProperty("hasDetails").GetInt32());
    }

    /// <summary>#13143: an offline server is the reason for every panel of the read. A failed collector is the reason for its own panel only.</summary>
    [Fact]
    public void APanelWithItsOwnCollector_PointsAtTheReasonOnlyWhenTheServerIsOffline()
    {
        var r = Run();
        Assert.Equal(SamePointer("A"), Bodies(r, "fanoutOwnCollectorOffline")[1]);
        Assert.NotEqual(SamePointer("A"), Bodies(r, "fanoutOwnCollectorFailed")[1]);
    }

    /// <summary>#13452: events on screen do not hide a failed read. The reason is one click away, and a note that gives it already is not repeated.</summary>
    [Fact]
    public void AFailedReadIsSaidOverStoredEvents_BesideTheListsOwnNote()
    {
        var cases = Run().GetProperty("eventsFailedOverRows").EnumerateArray().ToList();
        Assert.Equal(4, cases.Count);
        for (var i = 0; i < cases.Count; i++)
        {
            foreach (var panel in cases[i].GetProperty("panels").EnumerateArray())
            {
                var seen = panel.GetProperty("seen").GetString()!;
                Assert.Contains("EVENT-ROW", seen, StringComparison.Ordinal);
                Assert.Contains(cases[i].GetProperty("own").GetString()!, seen, StringComparison.Ordinal);
                Assert.Equal(i < 2, seen.Contains("read failed", StringComparison.OrdinalIgnoreCase));
                Assert.Equal(i < 3, panel.GetProperty("text").GetString()!.Contains("RIGHT-A", StringComparison.Ordinal));
                if (i < 2)
                {
                    Assert.DoesNotContain("RIGHT-A", seen, StringComparison.Ordinal);
                }
            }
        }
    }

    [Fact]
    public void AnAzureServer_KeepsEventsAndSignals_AndHidesTheAwsOnlyPanels_WhateverTheEventsStatus()
    {
        /* #13326: a quiet list whose newest reads failed names the failure on screen, for every provider and in both shapes of the reply. */
        var failed = Run().GetProperty("eventsFailed").EnumerateArray().Select(p => p.GetProperty("seen").GetString()!).ToList();
        Assert.Equal(6, failed.Count);
        Assert.All(failed, seen => Assert.Contains("FAILED-CLASS", seen, StringComparison.Ordinal));

        foreach (var name in new[] { "azureSignals", "azureNoSignals" })
        {
            var panels = Run().GetProperty(name);
            bool Shown(string title) => panels.GetProperty(title).GetProperty("shown").GetBoolean();
            string Text(string title) => panels.GetProperty(title).GetProperty("text").GetString()!;

            Assert.Equal(name == "azureNoSignals", Text("Instance Events").Contains("EVENTS-REASON", StringComparison.Ordinal));
            Assert.True(Shown("Instance Events"));
            Assert.True(Shown("Instance Signals"));
            Assert.Contains(name == "azureSignals" ? "storage_free" : "SIGNALS-REASON", Text("Instance Signals"), StringComparison.Ordinal);
            Assert.False(Shown("Cluster Members"));
            Assert.False(Shown("Pending Maintenance"));
        }
    }

    [Fact]
    public void AClusterNoteOverRows_IsAQuietSentenceWithoutFieldNames_AndARefusalStaysYellow()
    {
        var r = Run();
        foreach (var (name, field) in new[] { ("clusterNote", "cluster_members"), ("pendingNote", "pending_maintenance") })
        {
            var note = r.GetProperty(name);
            Assert.Contains(name == "clusterNote" ? "restart" : "newest snapshot", note.GetProperty("stripText").GetString()!.Split("More detail")[0], StringComparison.Ordinal);
            Assert.DoesNotContain(field, note.GetProperty("stripText").GetString()!.Split("More detail")[0], StringComparison.Ordinal);
            Assert.StartsWith("strip source", note.GetProperty("strip").GetString(), StringComparison.Ordinal);
        }

        /* #13208: a list that was read and is empty is quiet, a refused read is not. */
        var none = r.GetProperty("pendingNone");
        Assert.StartsWith("strip source", none.GetProperty("strip").GetString(), StringComparison.Ordinal);
        Assert.StartsWith("Nothing is queued", none.GetProperty("stripText").GetString(), StringComparison.Ordinal);

        var refused = r.GetProperty("pendingRefused");
        Assert.DoesNotContain("Nothing is queued", refused.GetProperty("stripText").GetString()!, StringComparison.Ordinal);
        Assert.StartsWith("strip notice", refused.GetProperty("strip").GetString(), StringComparison.Ordinal);
        Assert.Contains("Grant the action.", refused.GetProperty("stripText").GetString()!, StringComparison.Ordinal);
        Assert.DoesNotContain("pending_maintenance", refused.GetProperty("stripText").GetString()!, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("pendingNone", "strip source")]
    [InlineData("pendingRefused", "strip notice")]
    [InlineData("pendingNoNote", "strip empty")]
    [InlineData("cloudQueueNone", "strip source")]
    [InlineData("cloudQueueAzure", "strip source")]
    [InlineData("cloudQueueRefused", "strip notice")]
    [InlineData("cloudQueueNoNote", "strip empty")]
    public void AnEmptyMaintenanceList_IsOneStrip_TheNoteWhenThereIsOne(string name, string strip)
    {
        var panel = Run().GetProperty(name);
        Assert.Equal(1, panel.GetProperty("strips").GetInt32());
        Assert.StartsWith(strip, panel.GetProperty("strip").GetString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("dbChangesCut", true)]
    [InlineData("dbChangesWatched", false)]
    public void NoSettingChange_BesideAStatusChange_IsOneStrip_AndNoAllClearOverACutRange(string name, bool saysWhereDataStarts)
    {
        var panel = Run().GetProperty(name);
        Assert.Equal(1, panel.GetProperty("strips").GetInt32());
        Assert.Equal(saysWhereDataStarts, panel.GetProperty("strip").GetString()!.Contains("watch-claim", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("pgSignals", "strip source")]
    [InlineData("cloudMetrics", "strip source")]
    [InlineData("cloudMetricsNone", "strip notice")]
    public void AMetricsNote_IsQuietOverRows_AndYellowWhenItSaysWhyThereAreNone(string name, string strip)
        => Assert.StartsWith(strip, Run().GetProperty(name).GetProperty("strip").GetString(), StringComparison.Ordinal);

    /// <summary>#13303: one reply, four panels. Each shows the start of its own collector's data, and a panel without one shows none.</summary>
    [Fact]
    public void EachCloudPanel_ShowsItsOwnDataStart_AndAnIopsFigureIsPerSecond()
    {
        var r = Run();
        var times = r.GetProperty("startTexts").EnumerateArray().Select(t => t.GetString()!).ToArray();
        string Text(string title) => r.GetProperty("startPanels").GetProperty(title).GetString()!;

        foreach (var titles in new[]
        {
            new[] { "Cloud Instance Events", "Cloud Instance Metrics", "Cloud Instances", "Cloud Maintenance" },
            new[] { "Instance Events", "Instance Signals", "Cluster Members", "Pending Maintenance" },
        })
        {
            for (var panel = 0; panel < titles.Length; panel++)
            {
                for (var start = 0; start < times.Length; start++)
                {
                    Assert.Equal(panel == start, Text(titles[panel]).Contains(times[start], StringComparison.Ordinal));
                }
            }

            Assert.Equal(2, Text(titles[1]).Split("per second").Length);
            Assert.Contains("count", Text(titles[1]), StringComparison.Ordinal);
        }
    }

    [Fact]
    public void AutovacuumWorkers_SayNoneRan_OnlyForAWatchedReadableWindow()
    {
        const string NoneRan = "No autovacuum worker ran in this window.";
        var r = Run();
        string Line(string name) => r.GetProperty(name).GetProperty("text").GetString()!.Split("More detail")[0];

        Assert.Equal(NoneRan, Line("workersWatched"));
        foreach (var name in new[] { "workersUnreadable", "workersCut", "workersUnwatched", "workersEarlier" })
        {
            Assert.DoesNotContain(NoneRan, Line(name), StringComparison.Ordinal);
        }

        Assert.Contains("300 readable samples", Line("workersUnreadable"), StringComparison.Ordinal);
        Assert.Contains("ran earlier", Line("workersEarlier"), StringComparison.Ordinal);
    }

    [Fact]
    public void AutovacuumWorkers_NameTheSettingOff_OnlyForAWatchedReadableWindow()
    {
        const string Off = "Autovacuum is off";
        var r = Run();
        string Line(string name) => r.GetProperty(name).GetProperty("text").GetString()!.Split("More detail")[0];

        Assert.Contains(Off, Line("workersOff"), StringComparison.Ordinal);
        Assert.Contains("More detail", r.GetProperty("workersOff").GetProperty("text").GetString()!, StringComparison.Ordinal);
        Assert.Contains(Off, Line("workersEarlierOff"), StringComparison.Ordinal);
        Assert.Equal(Line("workersWatched"), Line("workersOn"));
        foreach (var name in new[] { "workersOn", "workersOffUnreadable", "workersOffCut", "workersEarlier" })
        {
            Assert.DoesNotContain(Off, Line(name), StringComparison.Ordinal);
        }
    }

    [Fact]
    public void AnEmptySequenceGrid_CountsTheSequencesTheLoginCannotRead()
    {
        var text = Run().GetProperty("sequencesNotReadable").GetProperty("text").GetString()!;
        Assert.Contains("cannot read 2 sequences", text, StringComparison.Ordinal);
        Assert.Contains("GRANT SELECT", text, StringComparison.Ordinal);
    }

    [Fact]
    public void AnEmptyWinsPanel_NeitherSaysTheMessage_NorTakesThePointer()
    {
        var r = Run();
        var message = r.GetProperty("fanoutMessage").GetString()!;

        // Its own sentence first: the next plain panel is the first to say the message, the one after points at it.
        var first = Bodies(r, "fanoutEmptyWinsFirst");
        Assert.Equal("Nothing for A.", first[0]);
        Assert.Equal(message, first[1]);
        Assert.Equal(SamePointer("B"), first[2]);

        // Between two plain panels: it keeps its own sentence and the third still points at the first.
        var between = Bodies(r, "fanoutEmptyWinsBetween");
        Assert.Equal(message, between[0]);
        Assert.Equal("Nothing for B.", between[1]);
        Assert.Equal(SamePointer("A"), between[2]);

        // A reply that is not a true negative never takes the panel's sentence, so the emptyWins panel is the one that says it.
        var notEmpty = Bodies(r, "fanoutNotEmptyStatus");
        Assert.Equal(message, notEmpty[0]);
        Assert.Equal(SamePointer("A"), notEmpty[1]);
    }

    [Fact]
    public void APanelWithEmptyLineTrue_SaysItsOwnSentenceForATrueNegative_AndKeepsTheToolTextBehindAClick()
    {
        var r = Run();
        const string line = "No lock activity was sampled in this window.";
        var yes = r.GetProperty("emptyLineTrue");
        Assert.StartsWith(line, yes.GetProperty("text").GetString(), StringComparison.Ordinal);
        Assert.Equal(1, yes.GetProperty("hasDetails").GetInt32());
        Assert.Equal(r.GetProperty("message").GetString(), yes.GetProperty("detailBody").GetString());

        // A reply that is not a true negative is not an "empty" answer, so the panel's sentence is not used: the line is the reply's own (#13750).
        var no = r.GetProperty("emptyLineUnavailable");
        Assert.StartsWith("The pg_buffer_usage collector is running", no.GetProperty("text").GetString(), StringComparison.Ordinal);
        Assert.EndsWith(" Check the Collectors panel.", no.GetProperty("text").GetString()!.Split("More detail")[0], StringComparison.Ordinal);
        Assert.Equal("The rows of these days have been purged.", r.GetProperty("purgedDays").GetProperty("text").GetString()!.Split("More detail")[0]);
        Assert.Equal(r.GetProperty("message").GetString(), no.GetProperty("detailBody").GetString());
    }

    [Fact]
    public void TheQueryHeatmap_StoppedCollectorReply_IsShownAsTheToolSaidIt_NotAsAnIdleServer()
    {
        var shown = Run().GetProperty("heatmapStopped").GetString()!;
        Assert.Contains("nothing collected in the last 6 hours", shown, StringComparison.Ordinal);
        /* #12805: the first sentence is shown (never the panel's "no activity"), and the whole reply is behind "More detail". */
        Assert.StartsWith("example-pg-01 has query stats from outside this window but nothing collected in", shown, StringComparison.Ordinal);
        Assert.Contains("More detail", shown, StringComparison.Ordinal);
        Assert.Contains("a collector that stopped looks exactly like this", shown, StringComparison.Ordinal);
        Assert.DoesNotContain("idle", shown, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void SnapshotsWithoutAMeasuredDelta_AreAPlainSentenceBuiltFromTheHints_AndTheToolTextIsBehindAClick()
    {
        var r = Run();
        var six = r.GetProperty("noDelta");
        Assert.StartsWith("No query in this range changed enough between snapshots to attribute CPU to it. A range of the last 6 hours or more reaches one that did.", six.GetProperty("text").GetString(), StringComparison.Ordinal);
        Assert.Equal(r.GetProperty("deltaMessage").GetString(), six.GetProperty("detailBody").GetString());
        Assert.Contains("the last 1 hour or more", r.GetProperty("noDeltaOneHour").GetProperty("text").GetString(), StringComparison.Ordinal);
        Assert.Contains("A longer range may.", r.GetProperty("noDeltaNoHours").GetProperty("text").GetString(), StringComparison.Ordinal);
        // Some snapshot did measure a delta, so this is not the sentence for that case: the tool's own text stays.
        var measured = r.GetProperty("deltaMeasured");
        Assert.Equal(0, measured.GetProperty("hasDetails").GetInt32());
        Assert.DoesNotContain("attribute CPU", measured.GetProperty("text").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public void ThePageCutFlag_IsASentenceUnderTheTiles_NotATile()
    {
        var r = Run();
        var cut = r.GetProperty("cut");
        Assert.Equal(new[] { "Databases active" }, System.Linq.Enumerable.ToArray(System.Linq.Enumerable.Select(cut.GetProperty("labels").EnumerateArray(), x => x.GetString()!)));
        Assert.Equal("The window held more databases than the grid below lists.", Assert.Single(cut.GetProperty("notices").EnumerateArray()).GetString());
        Assert.Empty(r.GetProperty("notCut").GetProperty("notices").EnumerateArray());
    }

    [Fact]
    public void TheWaitAndDurationTrends_SayOnePlainSentenceForATrueNegative_AndKeepTheToolTextOtherwise()
    {
        var r = Run();
        var message = r.GetProperty("trendMessage").GetString()!;

        var wait = Bodies(r, "waitTrendEmpty");
        Assert.StartsWith("No waits recorded for this event in this window.", wait[0], StringComparison.Ordinal);
        Assert.Contains(message, wait[0], StringComparison.Ordinal);

        var duration = Bodies(r, "durationTrendEmpty");
        Assert.StartsWith("No statement execution time to chart in this window.", duration[0], StringComparison.Ordinal);
        Assert.Contains(message, duration[0], StringComparison.Ordinal);

        // An answer that is not a true negative never gets the panel's sentence: it says what the tool said, with the whole text behind a click (#13750).
        foreach (var name in new[] { "waitTrendUnavailable", "durationTrendUnavailable" })
        {
            var body = Bodies(r, name)[0];
            Assert.StartsWith("Nothing gained samples on this server in the window", body, StringComparison.Ordinal);
            Assert.Contains(message, body, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void TheQueryStoreMemoryClerk_SaysItsNoteOnce_AndTheOverheadNoteNamesNoCodeConstant()
    {
        var r = Run();
        // No clerk appeared: the note says why, and the panel adds no second empty sentence beneath it.
        var clerk = r.GetProperty("qsClerk");
        Assert.Equal(0, clerk.GetProperty("empties").GetInt32());
        Assert.StartsWith("No Query Store clerk appeared in the window.", clerk.GetProperty("text").GetString(), StringComparison.Ordinal);
        Assert.DoesNotContain("No memory clerk figures", clerk.GetProperty("text").GetString(), StringComparison.Ordinal);

        // The overhead note keeps its short line, and the full text behind "More detail" no longer names the collector's constant.
        var overhead = r.GetProperty("qsOverview").GetProperty("text").GetString()!;
        Assert.Contains("More detail", overhead, StringComparison.Ordinal);
        Assert.DoesNotContain("IgnoredWaitDefaults", overhead, StringComparison.Ordinal);
        Assert.DoesNotContain("SKUs", overhead, StringComparison.Ordinal);
    }

    [Fact]
    public void TheQueryHeatmap_TrueNegative_SaysOnePlainSentence_AndTheToolTextIsBehindAClick()
    {
        var r = Run();
        var heatmap = r.GetProperty("heatmapEmpty");
        var text = heatmap.GetProperty("text").GetString()!;
        Assert.StartsWith("No query ran in this window.", text, StringComparison.Ordinal);
        Assert.Equal(1, heatmap.GetProperty("details").GetInt32());
        Assert.DoesNotContain("database_name", text, StringComparison.Ordinal);
        Assert.DoesNotContain("SECOND", text, StringComparison.Ordinal);
    }

    [Fact]
    public void AnEmptyAlertList_ThatHidDismissedAlerts_SaysSoInWords_AndAnyOtherEmptyReplyKeepsItsText()
    {
        var r = Run();
        var many = r.GetProperty("alertsDismissed");
        Assert.StartsWith("3 alerts in this range were dismissed, so they are hidden. Tick Show dismissed to see them.", many.GetProperty("text").GetString(), StringComparison.Ordinal);
        Assert.Equal(r.GetProperty("alertsToolSaid").GetString(), many.GetProperty("detailBody").GetString());
        Assert.StartsWith("1 alert in this range was dismissed, so it is hidden.", r.GetProperty("alertsDismissedOne").GetProperty("text").GetString(), StringComparison.Ordinal);
        var quiet = r.GetProperty("alertsQuiet");
        Assert.Equal("No alerts found in the specified time range.", quiet.GetProperty("text").GetString());
        Assert.Equal(0, quiet.GetProperty("hasDetails").GetInt32());
    }

    [Fact]
    public void TheAdminSettingsTab_WithNoSavedSettings_SaysSoInWords_AndAnyOtherReplyIsLeftToTheCaller()
    {
        var r = Run();
        var shown = r.GetProperty("settingsUnavailable");
        Assert.StartsWith("No alert settings have been saved yet, so the service is running on its defaults.", shown.GetProperty("text").GetString(), StringComparison.Ordinal);
        Assert.Equal(1, shown.GetProperty("hasDetails").GetInt32());
        Assert.Equal(r.GetProperty("settingsToolSaid").GetString(), shown.GetProperty("detailBody").GetString());
        Assert.True(r.GetProperty("settingsOtherReply").GetBoolean());
    }

    [Fact]
    public void ASmallSizeInMegabytes_IsWrittenInTheUnitThatFitsIt()
    {
        var fit = Run().GetProperty("fit");
        // #7564: 0.14 MB stays in MB. Turned into KB it printed 143.4 KB, digits the rounded input never held.
        Assert.Equal("0.14 MB", fit.GetProperty("small").GetString());
        Assert.Equal("2.0 MB", fit.GetProperty("whole").GetString());
        Assert.Equal("4.0 GB", fit.GetProperty("large").GetString());
        Assert.Equal("0 MB", fit.GetProperty("zero").GetString());
        Assert.Equal("—", fit.GetProperty("none").GetString());
    }

    [Fact]
    public void APagesOwnReadMessage_IsShortenedWhenLong_AndFallsBackWhenThereIsNone()
    {
        var r = Run();
        AssertShort(r, "replyLong", "No alerts were recorded for example-sql-01 in the last 4 hours.", r.GetProperty("replyLongMessage").GetString()!);
        Assert.Equal("No data for this statement.", r.GetProperty("replyNone").GetProperty("text").GetString());
    }

    [Fact]
    public void TheWaitingTasksChart_SaysWhatAGapMeans()
    {
        var chart = Run().GetProperty("waitingChart").GetString()!;
        Assert.Contains("no task was waiting", chart, StringComparison.Ordinal);
        Assert.Contains("nothing was collected", chart, StringComparison.Ordinal);
    }

    [Fact]
    public void MissingEvictionFigures_SayWhy_WhenTheRangeStartsLate()
    {
        Assert.Contains("No eviction figures: the extension's eviction counter was not read in this window.",
            Run().GetProperty("evictionsMissing").GetString()!, StringComparison.Ordinal);
    }

    [Fact]
    public void LongQueryCompletionsOff_SaysWhy_AndWhereToTurnItOn()
    {
        var r = Run();
        var strip = r.GetProperty("longQueryOff");
        Assert.Equal("Off: it adds load on busy servers. Turn it on in Admin, Collector Schedules.", strip.GetProperty("text").GetString()!.Split("More detail")[0]);
        Assert.Contains("It is off by default", strip.GetProperty("detailBody").GetString()!, StringComparison.Ordinal);
    }
}
