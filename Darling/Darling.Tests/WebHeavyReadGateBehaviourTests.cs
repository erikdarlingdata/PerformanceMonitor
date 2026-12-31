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
/// #8452: the web read layer under a Queries tab load, run in Node against a recording fetch whose answers land only when the
/// harness says so. The tab's four Query Store reads take seconds each, and sent together they held four of the browser's
/// connections to the origin while the page's own reads (store size, alert badge) and the tab's small reads queued behind them.
/// The page holds at most five gated reads at once (#11999); a read nothing gates is sent at once; a finished read hands its slot to the
/// next gated one waiting, in the order asked; the Query Store reads are not held back for one another (#11970); a read marked
/// <c>options.heavy</c> (the Overview's, #8554) has its own cap of two, and one whose caller left while it waited is never sent;
/// and two callers of one read share one request and one slot. No clock is read on either side. Behavior only; the layer's source is not
/// pinned.
/// </summary>
public sealed class WebHeavyReadGateBehaviourTests
{
    private static readonly string[] Heavy = ["get_query_store_clutter", "get_query_store_regressions", "get_query_heatmap", "get_plan_corrections"];

    private static readonly System.Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-heavy-read-gate-harness.mjs"));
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
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the heavy read gate harness did not finish in 30 s");
            }

            Assert.True(proc.ExitCode == 0, "the heavy read gate harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static string[] Strings(JsonElement e) => e.EnumerateArray().Select(x => x.GetString()!).ToArray();

    private static readonly string[] Overview = ["get_daily_summary_range", "get_overview_baselines", "get_server_trend", "get_memory_trend"];

    [Fact]
    public void TheTabsLoad_SendsEveryPageAndSmallReadAtOnce_AndAllFourQueryStoreReads()
    {
        var load = Run().GetProperty("load");
        /* #11970: the four Query Store reads are one per panel and each panel sends its read when it is in view, so none waits for another
           (they took two rounds under a cap of two). #8681: the Query Store top list and the active-query snapshots go through the gate
           too. #11999: the gate holds five, so the top list goes with the four Query Store reads and the active-query snapshots wait for a slot.
           The reads nothing gates go at once. */
        Assert.Equal(Heavy, Strings(load.GetProperty("heavySent")));
        Assert.Equal(
            new[] { "get_store_host", "get_alert_history", "get_top_queries_by_cpu", "get_long_query_completions", "get_query_store_top" }.OrderBy(x => x, System.StringComparer.Ordinal),
            Strings(load.GetProperty("otherSent")).OrderBy(x => x, System.StringComparer.Ordinal));
        Assert.All(Strings(load.GetProperty("kinds")), kind => Assert.Equal("data", kind));
    }

    [Fact]
    public void AFinishedRead_HandsItsSlotToTheNextGatedReadWaiting_InTheOrderAsked()
    {
        var root = Run();
        Assert.DoesNotContain("get_active_queries", Strings(root.GetProperty("load").GetProperty("sent")));
        var afterFirst = Strings(root.GetProperty("afterFirstLands").GetProperty("sent"));
        Assert.Contains("get_active_queries", afterFirst);
    }

    [Fact]
    public void AReadMarkedHeavyWhoseCallerLeftWhileItWaited_IsNeverSent_AndTheNextOneTakesTheSlot()
    {
        var leaver = Run().GetProperty("leaver");
        Assert.Equal(new[] { Overview[0], Overview[1] }, Strings(leaver.GetProperty("sentBeforeAnyLands")));
        Assert.Equal("aborted", leaver.GetProperty("leftKind").GetString());
        var afterFirst = Strings(leaver.GetProperty("sentAfterFirstLands"));
        Assert.DoesNotContain(Overview[2], afterFirst);
        Assert.Contains(Overview[3], afterFirst);
    }

    [Fact]
    public void TwoCallersOfOneQueryStoreRead_ShareOneRequest()
    {
        var joined = Run().GetProperty("joined");
        Assert.Equal(new[] { Heavy[0], Heavy[1], Heavy[2] }, Strings(joined.GetProperty("sent")));
    }

    [Fact]
    public void TheFiveLongQueryStoreReads_AreAllSentTogether_WhenAskedInOneTick()
    {
        // #11999: the plan corrections read waited for a slot under a cap of four.
        var five = Run().GetProperty("five");
        Assert.Equal(new[] { "get_query_store_top" }.Concat(Heavy), Strings(five.GetProperty("sent")));
    }

    [Fact]
    public void TheQueryStoreReads_OfPanelsInView_AreAllSentWhileEarlierOnesAreStillOut()
    {
        // #11970: the heatmap and plan corrections reads started only when clutter and regressions ended.
        var held = Run().GetProperty("held");
        Assert.Equal(Heavy, Strings(held.GetProperty("sent")));
    }
}
