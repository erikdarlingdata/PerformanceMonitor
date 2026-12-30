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
/// The Admin "Server actions" tab's switch buttons (#6310) and the Agent changes tab's Kind words, run under Node
/// (<c>web-server-actions-harness.mjs</c>) on a fake DOM and a scripted fetch. Node is skipped when it is not installed.
/// </summary>
public sealed class WebServerActionsBehaviourTests
{
    private static JsonElement Run(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-server-actions-harness.mjs"));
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
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the server actions harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the server actions harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static readonly string[] SharedLabels = ["Sales Reporting (sql-a.example.com)", "Sales Reporting (sql-b.example.com)", "Billing"];

    private static string?[] Texts(JsonElement list) => list.EnumerateArray().Select(static t => t.GetString()).ToArray();

    /// <summary>#14157: a name two servers share carries the address in every list, confirm step and outcome. A name one server has stays as it is.</summary>
    [Theory]
    [InlineData("sharedServerActions", 1)]
    [InlineData("sharedAgentChanges", 2)]
    [InlineData("sharedAgentIdentities", 5)]
    public void ASharedServerName_CarriesItsAddress(string scenario, int tables)
    {
        var page = Run(scenario);
        var shown = page.GetProperty("shown").EnumerateObject().ToArray();
        Assert.Equal(tables, shown.Length);
        Assert.All(shown, static t => Assert.Equal(SharedLabels, Texts(t.Value)));
        foreach (var text in new[] { "confirm", "outcome" })
        {
            if (page.TryGetProperty(text, out var said))
                Assert.Contains("sql-b.example.com", said.GetString(), StringComparison.Ordinal);
        }

        if (page.TryGetProperty("putUrl", out var put))
            Assert.Equal("/api/servers/2/actions/a", put.GetString());
    }

    /// <summary>#14157: the labels come from the sidebar's fleet answer, or from one fleet read when the sidebar has none yet.</summary>
    [Fact]
    public void TheNamesForRows_AreTheSame_WithAndWithoutASidebarRead()
    {
        var names = Run("namesForRows");
        Assert.Equal(SharedLabels, Texts(names.GetProperty("beforeSidebar")));
        Assert.Equal(SharedLabels, Texts(names.GetProperty("afterSidebar")));
        Assert.Equal((1, 1), (names.GetProperty("readsBefore").GetInt32(), names.GetProperty("fleetReads").GetInt32()));
    }

    /// <summary>#14040: the Agent Identities tab tells a missing capture and an unread scope apart from holding nothing, says what is cut, and reads the picked server.</summary>
    [Fact]
    public void TheAgentIdentitiesTab_ShowsWhatIsUnknown_AndReadsThePickedServer()
    {
        var page = Run("agentIdentities");
        var serverTexts = page.GetProperty("serverTexts").EnumerateArray().Select(static t => t.GetString()!).ToArray();
        Assert.Contains("sql-a", serverTexts[1], StringComparison.Ordinal);
        Assert.Contains("sql-b", serverTexts[2], StringComparison.Ordinal);
        var identities = page.GetProperty("drawn").GetProperty("identities");
        Assert.Equal("server permissions (earlier grants shown), hr (never read)", identities[0].GetProperty("unread").GetString());
        Assert.Equal("database role db_owner in database app", identities[0].GetProperty("administrative").GetString());
        Assert.Equal("User without login", identities[0].GetProperty("kind").GetString());
        Assert.Equal(["Identities", "Current Grants", "Changes in the Last 30 Days", "Alerts in the Last 30 Days, Without Dismissed Ones", "Activity in the Last 7 Days"],
            page.GetProperty("headings").EnumerateArray().Select(static h => h.GetString()!));
        Assert.Equal("No capture yet", identities[1].GetProperty("state").GetString());
        Assert.Equal(JsonValueKind.Null, identities[1].GetProperty("grants").ValueKind);
        Assert.Equal("Appeared", page.GetProperty("drawn").GetProperty("changes")[0].GetProperty("change").GetString());
        Assert.Equal("Sent", page.GetProperty("drawn").GetProperty("alerts")[0].GetProperty("delivery").GetString());
        foreach (var list in new[] { "identities", "grants", "changes" })
            Assert.Equal(41, page.GetProperty("drawn").GetProperty(list)[0].GetProperty("identity_id").GetInt32());
        Assert.Contains("An identity with no capture yet is not covered", page.GetProperty("covered").GetProperty("changes").GetString(), StringComparison.Ordinal);
        Assert.Contains("not counting dismissed ones", page.GetProperty("covered").GetProperty("alerts").GetString(), StringComparison.Ordinal);
        Assert.Equal("No capture is stored yet, so changes are unknown.", page.GetProperty("uncaptured").GetString());
        Assert.Contains("only part of the grants", page.GetProperty("cut").GetString(), StringComparison.Ordinal);
        Assert.Equal(["/api/agent-identities", "/api/agent-identities?server_id=7"], page.GetProperty("urls").EnumerateArray().Select(static u => u.GetString()!));
        Assert.Equal((5, 0, 5), (page.GetProperty("tablesBefore").GetInt32(), page.GetProperty("tablesWhileWaiting").GetInt32(), page.GetProperty("tablesAfter").GetInt32()));
        Assert.Equal("7", Assert.Single(page.GetProperty("pickedWhileWaiting").EnumerateArray()).GetString());
        Assert.Equal("No grant is stored.", page.GetProperty("covered").GetProperty("grants").GetString());
        Assert.Equal("No grant is stored for the identities shown.", page.GetProperty("cutGrants").GetString());
        Assert.EndsWith("only the identities shown were checked for one.", page.GetProperty("cutChanges").GetString(), StringComparison.Ordinal);
        Assert.Contains("only part of the login and user rows", page.GetProperty("cutRows").GetString(), StringComparison.Ordinal);
    }

    /// <summary>#14135: the page says how to mark an agent, names the picked server that has no mark, and keeps the service's reason for no activity.</summary>
    [Fact]
    public void AServerWithoutAMark_IsNamed_AndItsActivitySaysTheCaptureIsOff()
    {
        var page = Run("agentIdentityNoMark");
        Assert.Contains("An operator marks one through Darling's MCP server", page.GetProperty("caption").GetString(), StringComparison.Ordinal);
        foreach (var list in new[] { "identities", "changes" })
        {
            Assert.Equal("No agent identity is marked.", page.GetProperty("all").GetProperty(list).GetString());
            Assert.Equal("No agent identity is marked on SRV1.", page.GetProperty("picked").GetProperty(list).GetString());
        }

        Assert.Equal("No agent identity is marked on SRV1, so its capture is off. No agent activity is stored.",
            page.GetProperty("picked").GetProperty("activity").GetString());
    }

    /// <summary>#14086: the Activity section adds the next page under the rows it has, reads one identity, and shows the answer's own words when it is empty.</summary>
    [Fact]
    public void TheActivitySection_PagesWithTheCursor_AndReadsThePickedIdentity()
    {
        var page = Run("agentIdentities");
        Assert.Equal(["SELECT 3", "SELECT 2", "SELECT 1"], page.GetProperty("activityPaged").EnumerateArray().Select(static r => r.GetProperty("text").GetString()!));
        Assert.Equal("42", page.GetProperty("activityPaged")[0].GetProperty("request_tag").GetString());
        Assert.Equal(0, page.GetProperty("moreAfterLastPage").GetInt32());
        Assert.Equal("No agent activity is stored for identity 41.", page.GetProperty("activityEmpty").GetString());
        Assert.Equal(["/api/agent-activity", "/api/agent-activity?before=T%2F2&as_of=W", "/api/agent-activity?identity_id=41"],
            page.GetProperty("activityUrls").EnumerateArray().Select(static u => u.GetString()!));
    }

    /// <summary>#14086: a refresh whose cut list lacks the picked identity still reads that identity. A server without it clears the pick.</summary>
    [Fact]
    public void TheActivitySection_KeepsThePickedIdentity_WhenACutListLeavesItOut()
    {
        var page = Run("agentIdentityKept");
        Assert.Equal("41", page.GetProperty("kept").GetString());
        Assert.Equal("agent (41)", page.GetProperty("keptText").GetString());
        Assert.Equal("", page.GetProperty("otherServer").GetString());
        Assert.Equal(["/api/agent-activity", "/api/agent-activity?identity_id=41", "/api/agent-activity?identity_id=41", "/api/agent-activity?server_id=7"],
            page.GetProperty("activityUrls").EnumerateArray().Select(static u => u.GetString()!));
    }

    /// <summary>
    /// A click on a switch while another change was in flight hit <c>if (busy) return;</c> and vanished with no message (4 of 5 back-to-back
    /// cycles in a live check). The switches now lock and a Saving line shows until the answer is in, so no click is taken and dropped.
    /// </summary>
    [Fact]
    public void WhileASwitchChangeIsInFlight_TheSwitchesAreLockedAndSavingShows_AndTheyFreeUpAfterTheAnswer()
    {
        var r = Run("clickWhileSaving");

        Assert.Equal(1, r.GetProperty("putsAfterFirst").GetInt32());
        Assert.True(r.GetProperty("disabledWhileSaving").GetBoolean());
        Assert.True(r.GetProperty("savingLine").GetBoolean());
        // A click on a locked switch never reaches the page, so nothing is silently dropped.
        Assert.False(r.GetProperty("secondClickDelivered").GetBoolean());
        Assert.Equal(1, r.GetProperty("putsAfterSecond").GetInt32());
        Assert.True(r.GetProperty("enabledAfter").GetBoolean());
        Assert.False(r.GetProperty("savingLineAfter").GetBoolean());
        Assert.True(r.GetProperty("answerShown").GetBoolean());
        Assert.Equal(2, r.GetProperty("putsAfterRetry").GetInt32());
    }

    [Fact]
    public void TheTurnOnConfirmPanel_IsLockedToo_WhileAnotherChangeIsInFlight()
    {
        var r = Run("confirmWhileSaving");

        Assert.True(r.GetProperty("confirmShown").GetBoolean());
        Assert.True(r.GetProperty("turnItOnPresent").GetBoolean());
        Assert.Equal(1, r.GetProperty("putsAfterOff").GetInt32());
        Assert.False(r.GetProperty("turnItOnDelivered").GetBoolean());
        Assert.Equal(1, r.GetProperty("putsAfterConfirm").GetInt32());
    }

    /// <summary>#6310: the kill row read the raw <c>session_kill</c>; the Viewer says "kill session".</summary>
    [Fact]
    public void TheAgentChangesKindColumn_WordsASessionKillAsTheViewerDoes()
    {
        var kinds = Run("agentKinds").GetProperty("kinds").EnumerateArray().Select(e => e.GetString()).ToArray();

        Assert.Equal(new[] { "force plan", "unforce plan", "evict plan", "kill session", "something_new" }, kinds);
    }
}
