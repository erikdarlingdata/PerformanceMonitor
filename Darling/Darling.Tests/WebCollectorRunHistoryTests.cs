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
/// #5227: on the web SQL Server Collection Health tab a click on a Collectors row re-requests the Collection Log for that
/// collector over 7 days, a chip clears the pick, and the pick survives the 60 s rebuild of the tab.
/// </summary>
public sealed class WebCollectorRunHistoryTests
{
    private static readonly System.Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-collector-run-history-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page scripts cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the collector run-history harness did not finish in 30 s");
            }

            Assert.True(proc.ExitCode == 0, "the collector run-history harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    [Fact]
    public void AnUnpickedTab_ReadsTheLogForTheWindow_WithNoCollectorFilter()
    {
        var r = Run();
        var before = r.GetProperty("before");

        Assert.Equal(1, before.GetArrayLength());
        Assert.Equal("24", before[0].GetProperty("hours").GetString());
        Assert.False(before[0].TryGetProperty("collector_name", out _));
        Assert.True(r.GetProperty("clickable").GetBoolean(), "a Collectors row is clickable (pointer cursor and a title)");
    }

    [Fact]
    public void ClickingACollectorRow_ReadsThatCollectorsLog_OverSevenDays_AndShowsTheChip()
    {
        var r = Run();
        var click = r.GetProperty("afterClick");

        Assert.Equal(1, click.GetArrayLength());
        Assert.Equal("query_store", click[0].GetProperty("collector_name").GetString());
        Assert.Equal("168", click[0].GetProperty("hours").GetString());
        Assert.Equal("collector query_store \u00d7", r.GetProperty("chipAfterClick")[0].GetString());
    }

    [Fact]
    public void ThePick_SurvivesARebuildOfTheTab()
    {
        var r = Run();
        var rebuilt = r.GetProperty("afterRebuild");

        Assert.Equal(1, rebuilt.GetArrayLength());
        Assert.Equal("query_store", rebuilt[0].GetProperty("collector_name").GetString());
        Assert.Equal("168", rebuilt[0].GetProperty("hours").GetString());
        Assert.Equal(1, r.GetProperty("rebuildChips").GetInt32());
    }

    [Fact]
    public void TheChip_ClearsThePick_AndTheLogReturnsToTheWindow()
    {
        var cleared = Run().GetProperty("afterClear");

        Assert.Equal(1, cleared.GetArrayLength());
        Assert.False(cleared[0].TryGetProperty("collector_name", out _));
        Assert.Equal("24", cleared[0].GetProperty("hours").GetString());
    }

    [Fact]
    public void ASecondPick_AbortsTheFirstRead_AndTheNewestStaysLive()
    {
        var picks = Run().GetProperty("pickSignals");

        Assert.Equal(2, picks.GetArrayLength());
        Assert.Equal("query_store", picks[0].GetProperty("collector").GetString());
        Assert.True(picks[0].GetProperty("aborted").GetBoolean());
        Assert.Equal("wait_stats", picks[1].GetProperty("collector").GetString());
        Assert.False(picks[1].GetProperty("aborted").GetBoolean());
    }

    [Fact]
    public void ARowsOwnButton_PicksIt_AndASelectionClickOrAnotherButtonDoesNot()
    {
        var r = Run();

        Assert.Equal("query_store", Assert.Single(r.GetProperty("enterPick").EnumerateArray()).GetString());
        var shape = r.GetProperty("rowShape");
        Assert.Equal(JsonValueKind.Null, shape.GetProperty("role").ValueKind);
        Assert.Equal(JsonValueKind.Null, shape.GetProperty("tabindex").ValueKind);
        var button = Assert.Single(shape.GetProperty("buttons").EnumerateArray());
        Assert.Equal("button", button[0].GetString());
        Assert.Equal("query_store", button[1].GetString());
        Assert.Equal(0, r.GetProperty("nestedReads").GetInt32());
        Assert.Equal(0, r.GetProperty("selectionReads").GetInt32());
    }

    [Fact]
    public void TheChip_SpansTheFullRow()
    {
        var chip = Run().GetProperty("chipStyle")[0];

        Assert.Equal("1 / -1", chip[0].GetString());
        Assert.Equal("start", chip[1].GetString());
        Assert.DoesNotContain("span-2", chip[2].GetString());
    }

    /// <summary>#7416 item 28: the status filter is an argument of the log read, so it applies before the 200-row cap. The scripted answer
    /// holds only the stored runs of the status it is asked for, so a page that filtered afterward (and sent none) would be shown the mixed list.</summary>
    [Fact]
    public void TheFailuresButton_SendsTheStatusOnTheRead_AndShowsOnlyWhatThatReadReturned()
    {
        var f = Run().GetProperty("statusFlow");

        var unfiltered = f.GetProperty("unfiltered");
        Assert.False(Assert.Single(unfiltered.GetProperty("reads").EnumerateArray()).TryGetProperty("status", out _));
        Assert.Equal(["SUCCESS", "SUCCESS", "ERROR", "SKIPPED"], unfiltered.GetProperty("shown").EnumerateArray().Select(x => x.GetString()).ToArray());

        var read = Assert.Single(f.GetProperty("failuresReads").EnumerateArray());
        Assert.Equal("ERROR", read.GetProperty("status").GetString());
        Assert.Equal("200", read.GetProperty("limit").GetString());
        Assert.Equal("24", read.GetProperty("hours").GetString());
        Assert.Equal(["ERROR"], f.GetProperty("failuresShown").EnumerateArray().Select(x => x.GetString()).ToArray());
        Assert.Equal("true", f.GetProperty("failuresPressed").GetString());
    }

    [Fact]
    public void TheStatusPick_SurvivesARebuild_TheSelectReachesOtherStatuses_AndAllRunsClearsIt()
    {
        var f = Run().GetProperty("statusFlow");

        Assert.Equal("ERROR", Assert.Single(f.GetProperty("afterStatusRebuild").EnumerateArray()).GetProperty("status").GetString());
        Assert.Equal("SKIPPED", Assert.Single(f.GetProperty("selectReads").EnumerateArray()).GetProperty("status").GetString());
        Assert.Equal(["SKIPPED"], f.GetProperty("selectShown").EnumerateArray().Select(x => x.GetString()).ToArray());
        Assert.False(Assert.Single(f.GetProperty("allReads").EnumerateArray()).TryGetProperty("status", out _));
        Assert.Equal(4, f.GetProperty("allShown").GetArrayLength());
        var options = f.GetProperty("options").EnumerateArray().Select(x => x.GetString()).ToArray();
        Assert.Equal("", options[0]);
        Assert.Contains("ERROR", options);
        Assert.Contains("EXTENSION_MISSING", options);
    }
}
