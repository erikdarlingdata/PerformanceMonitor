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
/// #11998: a Store Health first open behind a front door with three stores, run in Node against a stand-in browser with six connections to the
/// origin (HTTP/1.1), a fixed answer time per read and a virtual clock. The page sends three reads of its own and the shell sends one fleet
/// read per store, the slowest of them far longer than the page's reads. The alert badge, the store size and the ping started only when the
/// slowest fleet read ended, and the page was not settled until they ended too. Behavior only: the shipped util.js and the shell's sidebar
/// refresh are what run.
/// </summary>
public sealed class WebStoreHealthFleetWaitBehaviourTests
{
    private static readonly System.Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-store-health-fleet-wait-harness.mjs"));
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
                Assert.Fail("the Store Health fleet wait harness did not finish in 30 s");
            }

            Assert.True(proc.ExitCode == 0, "the Store Health fleet wait harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    [Fact]
    public void TheBadgeSizeAndPing_StartWithThePagesOwnReads_WhileTheFleetReadsAreStillOut()
    {
        var r = Run();
        foreach (var name in new[] { "tablesStartMs", "indexesStartMs", "badgeStartMs", "storeSizeStartMs", "pingStartMs" })
        {
            Assert.True(r.GetProperty(name).GetInt32() < 500, name + " was " + r.GetProperty(name).GetInt32());
        }

        var slowestFleetEnd = r.GetProperty("fleetEndMs").EnumerateArray().Max(x => x.GetInt32());
        Assert.True(r.GetProperty("badgeStartMs").GetInt32() < slowestFleetEnd);
    }

    [Fact]
    public void ThePage_SettlesWhenItsOwnReadsEnd_NotWhenTheSlowestFleetReadDoes()
    {
        var r = Run();
        var slowestFleetEnd = r.GetProperty("fleetEndMs").EnumerateArray().Max(x => x.GetInt32());
        var settles = r.GetProperty("pageSettlesMs").GetInt32();
        Assert.True(settles < slowestFleetEnd, "the page settled at " + settles + " ms, the slowest fleet read ended at " + slowestFleetEnd + " ms");
    }

    [Fact]
    public void TheSidebarsFleetReads_LeaveAConnectionFree_ForTheBadgeSizeAndPing()
    {
        // The page's three reads, at most two fleet reads and one free connection of the six a browser opens.
        var r = Run();
        Assert.True(r.GetProperty("maxFleetOpen").GetInt32() <= 2, "fleet reads open at once: " + r.GetProperty("maxFleetOpen").GetInt32());
    }

    [Fact]
    public void AFleetRead_TheSidebarHoldsForASlot_IsSentAtOnceWhenThePageAsksForIt_AsOneRequest()
    {
        // Three stores, two sidebar reads out and the third waiting. The page then asks for the third store's roll-up: it must not wait behind
        // two other stores' reads, it joins the sidebar's request (one fetch for that store), and the next sidebar refresh still holds two.
        var join = Run().GetProperty("join");
        Assert.Equal(new[] { "store-a", "store-b" }, join.GetProperty("sentBeforePage").EnumerateArray().Select(x => x.GetString()).ToArray());
        Assert.Equal(1, join.GetProperty("waitingStoreRequests").GetInt32());
        Assert.Equal(0, join.GetProperty("waitingStoreStartedAfterMs").GetInt32());
        Assert.True(join.GetProperty("nextRefreshMaxFleetOpen").GetInt32() <= 2, "fleet reads open at once: " + join.GetProperty("nextRefreshMaxFleetOpen").GetInt32());
    }

    [Fact]
    public void TheCurrentStoresFleetRead_IsAskedFirst_SoItIsNeverTheOneThatWaits()
    {
        var current = Run().GetProperty("current");
        Assert.Equal(0, current.GetProperty("startedAfterMs").GetInt32());
        Assert.True(current.GetProperty("maxFleetOpen").GetInt32() <= 2);
    }
}
