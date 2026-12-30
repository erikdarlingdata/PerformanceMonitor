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
/// #9960: a saved view or notebook does not hold its panels for the fleet roll-up (<c>/api/fleet</c>, the store's widest read) unless
/// its scope is worked out from the roll-up's server names. A fleet view's panels run while the roll-up is held, each under the whole
/// fleet, and the scope picker fills when it lands; a view with a saved server variable or panels all filtered to one server still waits,
/// because the names decide the scope it opens on. Run as the shipped page scripts under Node against a scripted service that holds
/// <c>/api/fleet</c> until the harness releases it (<c>view-panels-fleet-wait-harness.mjs</c>), for a saved dashboard and a saved
/// notebook. Node is skipped when it is not installed.
/// </summary>
public sealed class ViewPanelsStartWithoutFleetBehaviourTests
{
    private static readonly Lazy<JsonElement> Result = new(Run);

    private static JsonElement Run()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "view-panels-fleet-wait-harness.mjs"));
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
                Assert.Fail("the view panels fleet wait harness did not finish in 60 s");
            }

            Assert.True(proc.ExitCode == 0, "the view panels fleet wait harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    private static JsonElement Scenario(string name) => Result.Value.GetProperty(name);

    /// <summary>A server scope as the run body carried it: "All", or the names joined by a comma.</summary>
    private static string Scope(JsonElement server) =>
        server.ValueKind == JsonValueKind.Array ? string.Join(",", server.EnumerateArray().Select(e => e.GetString())) : server.GetString()!;

    /// <summary>The compose runs a page had sent at a point, in order, as "source@scope".</summary>
    private static string[] Runs(JsonElement runs) =>
        runs.EnumerateArray().Select(c => c.GetProperty("source").GetString() + "@" + Scope(c.GetProperty("server"))).ToArray();

    private static string[] Rows(JsonElement e) => e.EnumerateArray().Select(x => x.GetString()!).ToArray();

    private const string AllRow = "All servers (fleet)";

    [Theory]
    [InlineData("fleetView", new[] { "s1@All", "s2@All", "s3@All" })]
    [InlineData("notebookFleet", new[] { "s1@All", "s2@All" })]
    public void AFleetView_StartsEveryPanelWhileTheRollUpIsHeld_UnderTheWholeFleet(string name, string[] expected)
    {
        var r = Scenario(name);
        var before = r.GetProperty("before");
        Assert.Equal(expected, Runs(before.GetProperty("calls")));
        // the page is drawn and settled, not waiting, and the picker has no servers yet beyond "All"
        Assert.Equal(JsonValueKind.True, before.GetProperty("settled").ValueKind);
        Assert.Equal(new[] { AllRow }, Rows(before.GetProperty("rows")));
        Assert.Equal(1, before.GetProperty("fleetFetches").GetInt32());
    }

    [Theory]
    [InlineData("fleetView")]
    [InlineData("notebookFleet")]
    public void AFleetViews_RollUpLanding_FillsThePicker_WithoutRunningAnythingAgain(string name)
    {
        var r = Scenario(name);
        var before = Runs(r.GetProperty("before").GetProperty("calls"));
        var after = r.GetProperty("after");
        Assert.Equal(new[] { AllRow, "Server A", "Server B" }, Rows(after.GetProperty("rows")));
        Assert.Equal(new[] { AllRow }, Rows(after.GetProperty("checked")));
        Assert.Equal(before, Runs(after.GetProperty("calls")));
        Assert.Equal(1, after.GetProperty("fleetFetches").GetInt32());
    }

    [Fact]
    public void APickMadeAfterTheRollUpLanded_RunsEveryPanelAgainUnderThatServer_WithoutAnotherRollUpRead()
    {
        var r = Scenario("fleetView");
        Assert.Equal(new[] { "s1@a", "s2@a", "s3@a" }, Runs(r.GetProperty("pick")));
        Assert.Equal(1, r.GetProperty("fetchesAfterPick").GetInt32());
        Assert.Equal(new[] { "s1@a", "s2@a" }, Runs(Scenario("notebookFleet").GetProperty("pickRuns")));
    }

    [Fact]
    public void AScopeChangeMadeWhileTheRollUpIsHeld_RunsUnderTheNewValue_AndTheReleaseRunsNothingMore()
    {
        var r = Scenario("changeWhileHeld");
        var before = r.GetProperty("before");
        var held = before.GetProperty("afterWhileHeld").EnumerateArray().Select(c => c.GetProperty("source").GetString() + ":" + c.GetProperty("values").GetProperty("db").GetString()).ToArray();
        Assert.Equal(new[] { "s1:x", "s2:x", "s1:y", "s2:y" }, held);
        Assert.Equal(held.Length, r.GetProperty("after").GetProperty("calls").GetArrayLength());
        Assert.Equal(new[] { AllRow, "Server A", "Server B" }, Rows(r.GetProperty("after").GetProperty("rows")));
    }

    [Fact]
    public void ARememberedScope_IsTheScopeTheViewOpensOn_WithoutTheRollUp_AndThePickerShowsItOnceItLands()
    {
        var r = Scenario("remembered");
        Assert.Equal(new[] { "s1@b", "s2@b" }, Runs(r.GetProperty("before").GetProperty("calls")));
        Assert.Equal(new[] { AllRow }, Rows(r.GetProperty("before").GetProperty("rows")));
        Assert.Equal(new[] { "Server B" }, Rows(r.GetProperty("after").GetProperty("checked")));

        // a remembered scope also beats a saved server variable, so that view needs no roll-up on its second open
        var saved = Scenario("savedServerRemembered");
        Assert.Equal(new[] { "s1@b,a", "s2@b,a" }, Runs(saved.GetProperty("before").GetProperty("calls")));
        Assert.Equal(new[] { "Server A", "Server B" }, Rows(saved.GetProperty("after").GetProperty("checked")).OrderBy(x => x).ToArray());
    }

    [Theory]
    [InlineData("savedServerByLabel", new[] { "s1@b", "s2@b" })]
    [InlineData("savedServerByName", new[] { "s1@a,b", "s2@a,b" })]
    [InlineData("savedServerUnknown", new[] { "s1@All", "s2@All" })]
    [InlineData("panelServer", new[] { "s1@a", "s2@a" })]
    [InlineData("panelServerUnknown", new[] { "s1@All", "s2@All" })]
    [InlineData("notebookSaved", new[] { "s1@b", "s2@b" })]
    [InlineData("notebookPanelServer", new[] { "s1@a", "s2@a" })]
    public void AScopeWorkedOutFromTheFleetsServerNames_WaitsForTheRollUp_ThenRunsUnderTheSameScopeAsBefore(string name, string[] expected)
    {
        var r = Scenario(name);
        var before = r.GetProperty("before");
        Assert.Empty(before.GetProperty("calls").EnumerateArray());
        Assert.NotEqual(JsonValueKind.True, before.GetProperty("settled").ValueKind);
        Assert.Equal(expected, Runs(r.GetProperty("after").GetProperty("calls")));
        Assert.Equal(new[] { AllRow, "Server A", "Server B" }, Rows(r.GetProperty("after").GetProperty("rows")));
        Assert.Equal(1, r.GetProperty("after").GetProperty("fleetFetches").GetInt32());
    }

    [Fact]
    public void APanelServerThatTheFleetResolves_KeepsEachPanelsFilter_AndTheNote()
    {
        var after = Scenario("panelServer").GetProperty("after");
        Assert.All(after.GetProperty("calls").EnumerateArray(), c => Assert.Equal(1, c.GetProperty("filters").GetInt32()));
        Assert.Contains("every panel is set to Server A", after.GetProperty("note").GetString());
        Assert.Equal(new[] { "Server A" }, Rows(after.GetProperty("checked")));
        // a name the fleet does not list runs the panels as saved, under the whole fleet, with no note
        var unknown = Scenario("panelServerUnknown").GetProperty("after");
        Assert.All(unknown.GetProperty("calls").EnumerateArray(), c => Assert.Equal(1, c.GetProperty("filters").GetInt32()));
        Assert.Equal(JsonValueKind.Null, unknown.GetProperty("note").ValueKind);
    }

    [Theory]
    [InlineData("savedServerAll")]
    [InlineData("panelServerMixed")]
    public void AViewWhoseScopeNamesNoServerTheFleetCouldChange_DoesNotWait(string name)
    {
        var r = Scenario(name);
        Assert.Equal(2, r.GetProperty("before").GetProperty("calls").GetArrayLength());
        Assert.All(Runs(r.GetProperty("before").GetProperty("calls")), run => Assert.EndsWith("@All", run));
        Assert.Equal(JsonValueKind.True, r.GetProperty("before").GetProperty("settled").ValueKind);
    }

    [Theory]
    [InlineData("failedFleetView", new[] { "s1@All", "s2@All" })]
    [InlineData("notebookFailed", new[] { "s1@All", "s2@All" })]
    public void AFailedRollUp_StillRunsAFleetViewsPanels_AndLeavesThePickerWithAllOnly(string name, string[] expected)
    {
        var r = Scenario(name);
        Assert.Equal(expected, Runs(r.GetProperty("before").GetProperty("calls")));
        Assert.Equal(expected, Runs(r.GetProperty("after").GetProperty("calls")));
        Assert.Equal(new[] { AllRow }, Rows(r.GetProperty("after").GetProperty("rows")));
        Assert.Equal(JsonValueKind.True, r.GetProperty("after").GetProperty("settled").ValueKind);
    }

    [Fact]
    public void AFailedRollUp_ForAViewThatWaitsForTheNames_ReadsTheWholeFleet()
    {
        var r = Scenario("failedFleetSaved");
        Assert.Empty(r.GetProperty("before").GetProperty("calls").EnumerateArray());
        Assert.Equal(new[] { "s1@All" }, Runs(r.GetProperty("after").GetProperty("calls")));
        Assert.Equal(new[] { AllRow }, Rows(r.GetProperty("after").GetProperty("rows")));
    }

    [Theory]
    [InlineData("leftWhileWaiting")]
    [InlineData("notebookLeft")]
    public void AReaderWhoLeavesWhileAWaitingViewHoldsItsPanels_StartsNothingWhenTheRollUpLands(string name)
    {
        var r = Scenario(name);
        Assert.Empty(r.GetProperty("before").GetProperty("calls").EnumerateArray());
        Assert.Empty(r.GetProperty("after").GetProperty("calls").EnumerateArray());
        Assert.Equal(JsonValueKind.True, r.GetProperty("after").GetProperty("settled").ValueKind);
    }

    /// <summary>#14104: a view saved for a display name that two servers share opens on both, not on the whole fleet.</summary>
    [Fact]
    public void AViewSavedForANameThatTwoServersShare_OpensOnBoth()
    {
        Assert.Equal(2, Rows(Scenario("savedSharedName").GetProperty("after").GetProperty("checked")).Length);
        Assert.NotEqual(new[] { AllRow }, Rows(Scenario("panelSharedName").GetProperty("after").GetProperty("checked")));
    }

    [Fact]
    public void AViewWithNoPanels_DoesNotWaitForTheRollUp()
    {
        var r = Scenario("noPanels");
        Assert.Equal(JsonValueKind.True, r.GetProperty("before").GetProperty("settled").ValueKind);
    }

    [Fact]
    public void APollOverAFleetView_AsksForTheRollUpOnce_StartsItsPanelsWithoutIt_AndKeepsThePickersServers()
    {
        var r = Scenario("poll");
        Assert.Equal(new[] { "s1@All", "s2@All" }, Runs(r.GetProperty("before").GetProperty("calls")));
        Assert.Equal(1, r.GetProperty("after").GetProperty("fleetFetches").GetInt32());
        // the picker the poll draws keeps the servers the reader saw while the roll-up is still held, and has them once it lands
        Assert.Equal(new[] { AllRow, "Server A", "Server B" }, Rows(r.GetProperty("before").GetProperty("rows")));
        Assert.Equal(new[] { AllRow, "Server A", "Server B" }, Rows(r.GetProperty("after").GetProperty("rows")));
    }
}
