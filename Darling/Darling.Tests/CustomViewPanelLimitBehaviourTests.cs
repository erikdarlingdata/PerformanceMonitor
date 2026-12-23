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
/// #7257: a saved custom view starts its panel reads three at a time (#9960), sends a read the service refused busy once more, and puts a Retry button on a
/// panel whose read failed. Run as the shipped page scripts under Node against a scripted <c>/api/compose/run</c>
/// (<c>custom-view-panel-limit-harness.mjs</c>). Node is skipped when it is not installed.
/// </summary>
public sealed class CustomViewPanelLimitBehaviourTests
{
    private static readonly Lazy<JsonElement> Result = new(Run);

    private static JsonElement Run()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "custom-view-panel-limit-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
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
                Assert.Fail("the custom view panel limit harness did not finish in 60 s");
            }

            Assert.True(proc.ExitCode == 0, "the custom view panel limit harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    private static string[] Strings(JsonElement e) => e.EnumerateArray().Select(x => x.GetString()!).ToArray();

    private static int[] Ints(JsonElement e) => e.EnumerateArray().Select(x => x.GetInt32()).ToArray();

    [Fact]
    public void SevenPanels_StartThreeReads_AndEachNextReadStartsWhenAnEarlierOneEnds()
    {
        var run = Result.Value;
        var started = run.GetProperty("sevenStarted").EnumerateArray().Select(Strings).ToArray();
        Assert.Equal(new[] { "s1", "s2", "s3" }, started[0]);
        // Each answer frees one slot, and the next panel in order takes it.
        for (var i = 1; i <= 4; i++) Assert.Equal(3 + i, started[i].Length);
        Assert.Equal(new[] { "s1", "s2", "s3", "s4", "s5", "s6", "s7" }, started[^1]);
        Assert.Equal(4, run.GetProperty("sevenWaitingAtStart").GetInt32());
        Assert.Equal(3, run.GetProperty("sevenMaxOpen").GetInt32());
        Assert.Equal(0, run.GetProperty("sevenLoadingAtEnd").GetInt32());
        Assert.Equal(0, run.GetProperty("sevenErrorsAtEnd").GetInt32());
    }

    [Fact]
    public void ABusyRefusalThenAnAnswer_ShowsTheRetryStrip_ThenDraws_WithOneReadMoreSent_AndTheSlotKept()
    {
        var run = Result.Value;
        Assert.Contains(Strings(run.GetProperty("busyOnceStrips")), s => s.StartsWith("The service is running as many long reads as it allows. Retrying in 1 second"));
        // While the first panel waits to retry it keeps its slot, so the fourth panel has not started.
        Assert.Equal(new[] { "s1", "s2", "s3" }, Strings(run.GetProperty("busyOnceCallsWhileWaiting")));
        // #8511: the wait the page armed is the Retry-After the service named, one second.
        Assert.Equal(new[] { 1000 }, Ints(run.GetProperty("busyOnceRetryDelaysMs")));
        Assert.Equal(new[] { "s1", "s2", "s3", "s1" }, Strings(run.GetProperty("busyOnceCallsAfterWait")));
        Assert.Equal(new[] { "s1", "s2", "s3", "s1", "s4" }, Strings(run.GetProperty("busyOnceCallsAtEnd")));
        Assert.Equal(0, run.GetProperty("busyOnceLoadingAtEnd").GetInt32());
        Assert.Equal(0, run.GetProperty("busyOnceErrorsAtEnd").GetInt32());
    }

    [Fact]
    public void TwoBusyRefusals_ShowTheErrorAndARetryButton_AndRetryRunsThatPanelAgainThroughTheLimiter()
    {
        var run = Result.Value;
        Assert.Equal(new[] { 1000 }, Ints(run.GetProperty("busyTwiceRetryDelaysMs")));
        Assert.Equal(new[] { "s1", "s2", "s1" }, Strings(run.GetProperty("busyTwiceCalls")));
        Assert.Contains("Try again in about 48 seconds.", Assert.Single(Strings(run.GetProperty("busyTwiceErrors"))));
        Assert.Equal(1, run.GetProperty("busyTwiceRetryButtons").GetInt32());
        // Retry sends one more read, for that panel only.
        Assert.Equal(new[] { "s1", "s2", "s1", "s1" }, Strings(run.GetProperty("retryCalls")));
        Assert.Equal(0, run.GetProperty("retryLoadingAtEnd").GetInt32());
        Assert.Equal(0, run.GetProperty("retryButtonsAtEnd").GetInt32());
        // A server error has the button too, and a Retry made while three other reads hold all the slots waits for one to end.
        Assert.Equal(1, run.GetProperty("serverErrorRetryButtons").GetInt32());
        Assert.Equal(new[] { "s1", "s2", "s3", "s4" }, Strings(run.GetProperty("serverErrorRetryCallsWhileFull")));
        Assert.Contains("Waiting for the panels above to finish…", Strings(run.GetProperty("serverErrorRetryStrips")));
        Assert.Equal(new[] { "s1", "s2", "s3", "s4", "s1" }, Strings(run.GetProperty("serverErrorRetryCallsAfterOneEnds")));
    }

    [Fact]
    public void AScopeChange_OrACancelledRefresh_NeverStartsThePanelsOfTheOldRenderThatStillWait()
    {
        var run = Result.Value;
        // Four panels: three started under the old scope, and the change drew new panels that started three reads of their own.
        Assert.Equal(new[] { "old:s1", "old:s2", "old:s3", "new:s1", "new:s2", "new:s3" }, Strings(run.GetProperty("scopeCallsAfterChange")));
        // The old scope's slots ending let the old waiting panel ask for a slot, and it starts nothing.
        Assert.Equal(new[] { "old:s1", "old:s2", "old:s3", "new:s1", "new:s2", "new:s3", "new:s4" }, Strings(run.GetProperty("scopeCallsAtEnd")));
        Assert.Equal(0, run.GetProperty("scopeLoadingAtEnd").GetInt32());
        // An in-place refresh that a newer poll cancels: the first poll started three reads, and only the second poll's four reads follow.
        Assert.Equal(new[] { "s1", "s2", "s3" }, Strings(run.GetProperty("pollFirstStarted")));
        Assert.Equal(new[] { "s1", "s2", "s3", "s1", "s2", "s3", "s4" }, Strings(run.GetProperty("pollCallsAtEnd")));
    }

    [Fact]
    public void AReadPanelRefusedBusyThenAnswered_ShowsTheRetryStrip_ThenDraws_WithOneReadMoreSent_AndTheSlotKept()
    {
        var run = Result.Value;
        Assert.Contains(Strings(run.GetProperty("readBusyOnceStrips")), s => s.StartsWith("The service is running as many long reads as it allows. Retrying in 1 second"));
        Assert.Equal(new[] { "r1", "r2", "r3" }, Strings(run.GetProperty("readBusyOnceCallsWhileWaiting")));
        Assert.Equal(new[] { 1000 }, Ints(run.GetProperty("readBusyOnceRetryDelaysMs")));
        Assert.Equal(new[] { "r1", "r2", "r3", "r1" }, Strings(run.GetProperty("readBusyOnceCallsAfterWait")));
        Assert.Equal(new[] { "r1", "r2", "r3", "r1", "r4" }, Strings(run.GetProperty("readBusyOnceCallsAtEnd")));
        Assert.Equal(0, run.GetProperty("readBusyOnceLoadingAtEnd").GetInt32());
        Assert.Equal(0, run.GetProperty("readBusyOnceErrorsAtEnd").GetInt32());
    }

    [Fact]
    public void AReadPanelRefusedBusyTwice_ShowsTheErrorAndARetryButton_AndRetryRunsThatPanelAgain_AnUnknownReadHasNoButton()
    {
        var run = Result.Value;
        Assert.Equal(0, run.GetProperty("readUnknownRetryButtons").GetInt32());
        Assert.Equal(new[] { 1000 }, Ints(run.GetProperty("readBusyTwiceRetryDelaysMs")));
        Assert.Equal(new[] { "r1", "r2", "r1" }, Strings(run.GetProperty("readBusyTwiceCalls")));
        Assert.Contains(Strings(run.GetProperty("readBusyTwiceErrors")), e => e.Contains("Try again in about 48 seconds."));
        Assert.Equal(1, run.GetProperty("readBusyTwiceRetryButtons").GetInt32());
        Assert.Equal(new[] { "r1", "r2", "r1", "r1" }, Strings(run.GetProperty("readRetryCalls")));
        Assert.Equal(0, run.GetProperty("readRetryLoadingAtEnd").GetInt32());
        Assert.Equal(0, run.GetProperty("readRetryButtonsAtEnd").GetInt32());
        // The unknown read's own catalog error is the only error left.
        Assert.Equal(1, run.GetProperty("readRetryErrorsAtEnd").GetInt32());
    }

    [Fact]
    public void ARangeTooLongAnswer_ShowsTheNotice_WithNoRetryButton()
    {
        var run = Result.Value;
        Assert.Contains(Strings(run.GetProperty("rangeNotice")), s => s.Contains("Pick a shorter range."));
        Assert.Equal(0, run.GetProperty("rangeRetryButtons").GetInt32());
    }

    [Fact]
    public void AMarkdownCell_AndAPanelWithAnUnknownSource_TakeNoSlot_AndGetNoRetryButton()
    {
        var run = Result.Value;
        // Two unknown-source panels and a markdown cell come first, and the first three real panels still start at once.
        Assert.Equal(new[] { "s1", "s2", "s3" }, Strings(run.GetProperty("noSlotStarted")));
        var text = run.GetProperty("noSlotText").GetString()!;
        Assert.Contains("Unknown source 'nope'", text);
        Assert.Contains("Unknown source 'nope2'", text);
        Assert.Contains("Notes", text);
        Assert.Equal(1, run.GetProperty("noSlotWaiting").GetInt32());
        Assert.Equal(0, run.GetProperty("noSlotRetryButtons").GetInt32());
        Assert.Equal(new[] { "s1", "s2", "s3", "s4" }, Strings(run.GetProperty("noSlotStartedAfterOne")));
    }

    /// <summary>A saved view whose table reads get_alert_history with its own columns (a view built from a sample read keeps each column's key,
    /// label and format) shows a resolution row's stored zeros as the dash Alert History shows for them, and a measured row's numbers as numbers.</summary>
    [Fact]
    public void ASavedViewsAlertHistoryTable_ShowsTheDashForAResolutionRowsStoredZeros_AndTheNumbersOfAMeasuredRow()
    {
        var run = Result.Value;
        Assert.Empty(run.GetProperty("alertHistoryViewErrors").EnumerateArray());
        var rows = run.GetProperty("alertHistoryViewRows").EnumerateArray().Select(Strings).ToArray();
        Assert.Equal(2, rows.Length);
        Assert.Equal(new[] { "Client Timeouts Cleared", "\u2014", "\u2014" }, rows[0]);
        Assert.Equal(new[] { "High CPU", "90.00", "80.00" }, rows[1]);
    }

    /// <summary>Export CSV on the saved view's alert-history table writes the dash a state-only row's stored zero shows in its cell, as Alert
    /// History's own export does, and a measured row's stored numbers.</summary>
    [Fact]
    public void ExportCsv_OnTheSavedViewsAlertHistoryTable_WritesTheDashForAStateOnlyRowsStoredZeros_AndTheNumbersOfAMeasuredRow()
    {
        var lines = Strings(Result.Value.GetProperty("alertHistoryViewCsv"));
        Assert.Equal(new[] { "Metric,Value,Threshold", "Client Timeouts Cleared,\u2014,\u2014", "High CPU,90,80" }, lines);
    }

    /// <summary>#12989: a saved view's index candidates cell gives each source's reason, as the Storage tab does, and points at no field the page lacks.</summary>
    [Fact]
    public void AnIndexCandidatesCellWithNoCandidate_GivesTheSourcesReason()
    {
        var text = Result.Value.GetProperty("noCandidateCell").GetString()!;
        Assert.Contains("Reason A.", text);
        Assert.DoesNotContain("see sources", text);
    }
}
