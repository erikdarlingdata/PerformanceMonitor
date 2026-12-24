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
/// What the web shell's status bar draws, from the shipped <c>app.js</c> status-bar code run under Node
/// (<c>status-bar-harness.mjs</c>): the seat label from the session probe, the store size from
/// <c>get_store_host</c> read at most once per five minutes, a collection state only when <c>/api/ping</c> is not
/// ok, and a bar that survives any of those reads failing. Node is skipped when it is not installed.
/// </summary>
public sealed class StatusBarBehaviourTests
{
    private static bool TryRun(string scenario, out JsonElement result)
    {
        result = default;
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "status-bar-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "app.js"));
        psi.ArgumentList.Add(scenario);

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped status-bar code cannot be run.");
            return false;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the status-bar harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the status-bar harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            result = doc.RootElement.Clone();
            return true;
        }
    }

    private static string[] Items(JsonElement r) =>
        r.GetProperty("items").EnumerateArray().Where(e => e.ValueKind == JsonValueKind.String).Select(e => e.GetString()!).ToArray();

    [Theory]
    [InlineData("seatWrite", "Access: read-write")]
    [InlineData("seatRead", "Access: read-only")]
    [InlineData("seatProbeFailed", "Access: not connected")]
    public void TheSeatLabel_FollowsTheSessionProbe_InTheViewersWording(string scenario, string expected)
    {
        if (!TryRun(scenario, out var r)) return;
        Assert.Contains(expected, Items(r));
    }

    /// <summary>#7416: the access entry says on hover what the word means, which is what this browser's token may change.</summary>
    [Theory]
    [InlineData("seatWrite", "Read-write: it can change the monitoring store")]
    [InlineData("seatRead", "Read-only: it can read everything but change nothing")]
    public void TheAccessEntry_ExplainsItselfOnHover(string scenario, string expected)
    {
        if (!TryRun(scenario, out var r)) return;
        var title = r.GetProperty("accessTitle").GetString();
        Assert.Contains("what this browser's token may change", title, System.StringComparison.OrdinalIgnoreCase);
        Assert.Contains(expected, title, System.StringComparison.Ordinal);
    }

    [Fact]
    public void TheCollectorsFooter_ShowsTheWarningCount_AndDoesNotCountWarningsAsHealthy()
    {
        if (!TryRun("warnings", out var r)) return;
        Assert.Contains("44 collectors healthy · 3 warning · 1 failing", Items(r));
    }

    /// <summary>#6828: the footer shows the not-collected count last, only when there is one.</summary>
    [Fact]
    public void TheCollectorsFooter_ShowsTheNotCollectedCount_LastAndOnlyWhenAboveZero()
    {
        if (!TryRun("notCollected", out var r)) return;
        Assert.Contains(Items(r), item => item.Contains("44 collectors") && item.Contains("3 warning") && item.Contains("1 failing") && item.EndsWith("3 not collected"));
    }

    [Theory]
    [InlineData("storeSize", "Database: 5.0 GB")]
    [InlineData("storeSizeMb", "Database: 300 MB")]
    public void TheStoreSize_ComesFromTheStoreHostRead_InTheViewersUnits(string scenario, string expected)
    {
        if (!TryRun(scenario, out var r)) return;
        Assert.Contains(expected, Items(r));
    }

    [Fact]
    public void TheStoreSize_IsReadOncePerFiveMinutes_NotOnEveryPoll()
    {
        if (!TryRun("cached", out var r)) return;
        Assert.Equal(1, r.GetProperty("reads").GetInt32());
        Assert.Contains("Database: 5.0 GB", Items(r));

        if (!TryRun("refetched", out var later)) return;
        Assert.Equal(2, later.GetProperty("reads").GetInt32());
        Assert.Contains("Database: 6.0 GB", Items(later));
    }

    [Theory]
    [InlineData("ping_starting", "Collection: Starting")]
    [InlineData("ping_degraded", "Collection: Degraded")]
    [InlineData("ping_stopped", "Collection: Stopped")]
    public void ANonOkPingStatus_IsShown(string scenario, string expected)
    {
        if (!TryRun(scenario, out var r)) return;
        Assert.Contains(expected, Items(r));
    }

    [Fact]
    public void AnOkPing_AddsNothing()
    {
        if (!TryRun("ping_ok", out var r)) return;
        Assert.DoesNotContain(Items(r), i => i.StartsWith("Collection", StringComparison.Ordinal));
    }

    /// <summary>M1 (#6230): a paused service collects and alerts on nothing while the runtime state still reads ok, so the fleet
    /// roll-up carries the flag and the bar says paused, naming who and when when the store still holds them.</summary>
    [Fact]
    public void APausedCollection_IsShown_WithWhoAndWhenWhenTheStoreHasThem()
    {
        if (!TryRun("paused", out var r)) return;
        Assert.Contains("Collection: PAUSED by erik (viewer) since 2026-10-20T10:00:00", Items(r));

        if (!TryRun("pausedUnknownWho", out var unknown)) return;
        Assert.Contains("Collection: PAUSED", Items(unknown));

        if (!TryRun("notPaused", out var running)) return;
        Assert.DoesNotContain(Items(running), i => i.StartsWith("Collection", StringComparison.Ordinal));
    }

    [Fact]
    public void AFailedStoreSizeRead_NeverBreaksTheBar()
    {
        if (!TryRun("storeFails", out var r)) return;
        Assert.True(r.GetProperty("hasBar").GetBoolean());
        Assert.DoesNotContain(Items(r), i => i.StartsWith("Database", StringComparison.Ordinal));
        Assert.Contains("Access: read-write", Items(r));

        if (!TryRun("storeFailsAfterGood", out var stale)) return;
        Assert.Contains("Database: 5.0 GB (stale)", Items(stale));
    }

    /// <summary>
    /// W3/W10 of the morning walk: the footer's "Updated" time stayed at the first load on the server, FinOps and
    /// Job History pages, with auto-refresh on or after "Reload this page now", because it came only from the
    /// shell's fleet read. It now follows the page's own latest load, and a later fleet poll does not pull it back.
    /// </summary>
    [Fact]
    public void TheUpdatedTime_FollowsThePagesOwnLatestLoad()
    {
        if (!TryRun("pageUpdated", out var r)) return;
        var stamp = r.GetProperty("stamp").GetString()!;
        string[] Strings(string name) => r.GetProperty(name).EnumerateArray().Where(e => e.ValueKind == JsonValueKind.String).Select(e => e.GetString()!).ToArray();

        Assert.Contains("Updated T", Strings("before"));
        Assert.Contains("Updated " + stamp, Strings("afterPage"));
        Assert.Contains("Updated " + stamp, Strings("afterNextFleetPoll"));
        Assert.DoesNotContain("Updated T", Strings("afterNextFleetPoll"));
    }

    /// <summary>#9203: the bar names the build the service reports, last, and only when it reports one.</summary>
    [Fact]
    public void TheBar_NamesTheBuildTheSessionReports_AsItsLastItem()
    {
        if (!TryRun("build", out var r)) return;
        var items = Items(r);
        Assert.Equal("Version 3.13.0 (commit abcdef123)", items[^1]);
        Assert.Contains("Access: read-write", items);
    }

    [Fact]
    public void TheBar_ShowsNoBuildItem_WhenTheSessionNamesNone()
    {
        if (!TryRun("buildAbsent", out var r)) return;
        Assert.DoesNotContain(Items(r), t => t.StartsWith("Version", StringComparison.Ordinal));
    }

    [Fact]
    public void WhenTheFleetReadFails_TheBuildStaysBesideTheNotice()
    {
        if (!TryRun("buildFleetDown", out var r)) return;
        Assert.Equal(["Fleet unavailable", "Version 3.13.0 (commit abcdef123)"], Items(r));
    }

    [Theory]
    [InlineData("pingFails")]
    [InlineData("sessionFails")]
    public void AFailedPingOrSessionRead_LeavesTheRestOfTheBar(string scenario)
    {
        if (!TryRun(scenario, out var r)) return;
        Assert.Contains("Database: 5.0 GB", Items(r));
        Assert.Contains("1 server", Items(r));
    }
}
