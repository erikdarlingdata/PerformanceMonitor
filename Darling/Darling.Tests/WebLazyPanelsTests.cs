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
/// #11848 part D: the Queries tab starts a panel's read when the panel comes within a screen height of the viewport, not on open. The
/// shipped Queries tab (with the real panel renderer, lazy-panels.js and refresh-in-place.js) runs under Node
/// (<c>web-lazy-panels-harness.mjs</c>) on a fake DOM with a layout and an observer the scenario fires, and fetch counts the reads. Skipped
/// when Node is not installed.
/// </summary>
public sealed class WebLazyPanelsTests
{
    private static bool TryRun(string scenario, out JsonElement result)
    {
        result = default;
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-lazy-panels-harness.mjs"));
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
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the lazy panels harness did not finish in 30 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the lazy panels harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            result = doc.RootElement.Clone();
            return true;
        }
    }

    [Fact]
    public void Open_SendsNoReadForAPanelOutsideTheMargin_UntilItEntersIt()
    {
        if (!TryRun("noObserver", out var all) || !TryRun("open", out var r)) return;
        // The margin is one viewport height above and below.
        Assert.Equal("100% 0px", r.GetProperty("margin").GetString());
        Assert.Equal(all.GetProperty("units").GetInt32(), r.GetProperty("units").GetInt32());
        // The panels in the first screens read, the Query Store panel several screens down does not, and fewer reads go out than with every panel at once.
        Assert.True(r.GetProperty("readsOnOpen").GetInt32() > 0);
        Assert.True(r.GetProperty("readsOnOpen").GetInt32() < all.GetProperty("reads").GetInt32());
        Assert.True(r.GetProperty("waitingOnOpen").GetInt32() > 0);
        Assert.Equal(0, r.GetProperty("storeReadsOnOpen").GetInt32());
        // Scrolling brings it within the margin, and it reads once.
        Assert.True(r.GetProperty("readsOnScroll").GetInt32() > 0);
        Assert.Equal(1, r.GetProperty("storeReadsAfterScroll").GetInt32());
    }

    [Fact]
    public void Poll_LeavesALoadedPanelOutsideTheMarginAlone_AndReadsItOnceWhenItComesBack()
    {
        if (!TryRun("poll", out var r)) return;
        // The panels near the viewport read again on the poll, as they did, and no other panel does.
        Assert.True(r.GetProperty("readsOnOpen").GetInt32() > 0);
        Assert.Equal(r.GetProperty("readsOnOpen").GetInt32(), r.GetProperty("readsOnPoll").GetInt32());
        Assert.Equal(0, r.GetProperty("storeReadsOnPoll").GetInt32());
        Assert.True(r.GetProperty("waitingAfterPoll").GetInt32() > 0);
        // The stale panels read once on re-entry, the same ones that read when they first came near, into the panel already on the page.
        Assert.True(r.GetProperty("readsOnFirstEntry").GetInt32() > 0);
        Assert.Equal(r.GetProperty("readsOnFirstEntry").GetInt32(), r.GetProperty("readsOnReentry").GetInt32());
        Assert.Equal(1, r.GetProperty("storeReadsOnReentry").GetInt32());
        Assert.True(r.GetProperty("sameNodeKept").GetBoolean());
        Assert.Equal(0, r.GetProperty("readsOnSecondLook").GetInt32());
    }

    [Fact]
    public void TopQueriesStrip_TakesTheTrendTheChartAnsweredInThisPass_AndAPollReadsAgain()
    {
        if (!TryRun("trendJoin", out var r)) return;
        // The chart read the trend once on open. The Top Queries card comes in after it answered and its strip sends no second read.
        Assert.Equal(1, r.GetProperty("trendAtOpen").GetInt32());
        Assert.Equal(0, r.GetProperty("trendOnScroll").GetInt32());
        // A new pass shares nothing with the last: the strip of a card read again by the poll asks for its own answer.
        Assert.Equal(1, r.GetProperty("trendOnNewPass").GetInt32());
    }

    [Fact]
    public void ACardWhoseFirstChildHasNoBox_IsNotNearWhileFarBelow_SoAPollLeavesItAlone()
    {
        if (!TryRun("hiddenFirstChild", out var r)) return;
        var onOpen = r.GetProperty("madeOnOpen").EnumerateArray().Select(e => e.GetInt32()).ToArray();
        var afterScroll = r.GetProperty("madeAfterScroll").EnumerateArray().Select(e => e.GetInt32()).ToArray();
        var onPoll = r.GetProperty("madeOnPoll").EnumerateArray().Select(e => e.GetInt32()).ToArray();
        var onReentry = r.GetProperty("madeOnReentry").EnumerateArray().Select(e => e.GetInt32()).ToArray();
        // Cards 6 (hidden first child) and 7 (display: contents first child) wait on open, come in when scrolled to, and are 3600 and 4200 px down.
        Assert.Equal(0, onOpen[6]);
        Assert.Equal(0, onOpen[7]);
        Assert.Equal(1, afterScroll[6]);
        Assert.Equal(1, afterScroll[7]);
        // Back at the top, the poll builds the cards near the viewport again and leaves these two (and every other far one) alone.
        Assert.Equal(1, onPoll[0]);
        Assert.Equal(0, onPoll[6]);
        Assert.Equal(0, onPoll[7]);
        // Each reads once when it comes back near.
        Assert.Equal(1, onReentry[6]);
        Assert.Equal(1, onReentry[7]);
    }

    [Fact]
    public void RangeChange_ReadsThePanelsInViewAtOnce_AndLeavesTheRestWaiting()
    {
        if (!TryRun("noObserver", out var all) || !TryRun("rangeChange", out var r)) return;
        Assert.Equal(r.GetProperty("readsOnOpen").GetInt32(), r.GetProperty("readsOnChange").GetInt32());
        Assert.True(r.GetProperty("allOnNewRange").GetBoolean());
        Assert.Equal(0, r.GetProperty("storeReadsOnChange").GetInt32());
        Assert.True(r.GetProperty("waitingAfterChange").GetInt32() > 0);
        Assert.Equal(all.GetProperty("units").GetInt32(), r.GetProperty("unitsAfterChange").GetInt32());
    }

    [Fact]
    public void WithoutAnObserver_EveryPanelReadsAtOnce()
    {
        if (!TryRun("noObserver", out var r)) return;
        Assert.Equal(0, r.GetProperty("waiting").GetInt32());
        Assert.True(r.GetProperty("reads").GetInt32() > 0);
        Assert.Equal(1, r.GetProperty("storeReads").GetInt32());
    }

    [Fact]
    public void Print_ReadsEveryPanelThatIsStillWaiting()
    {
        if (!TryRun("noObserver", out var all) || !TryRun("print", out var r)) return;
        Assert.True(r.GetProperty("waitingOnOpen").GetInt32() > 0);
        Assert.Equal(0, r.GetProperty("waitingAfterPrint").GetInt32());
        // Every panel read, each at least as often as when they all read at once (a read the panels of one build would have joined in flight can go twice).
        Assert.True(r.GetProperty("reads").GetInt32() >= all.GetProperty("reads").GetInt32());
        Assert.Equal(1, r.GetProperty("storeReads").GetInt32());
    }
}
