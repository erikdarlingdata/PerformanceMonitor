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
/// The fleet page's Silence / Unsilence control, from the shipped <c>fleet.js</c> run under Node
/// (<c>web-fleet-silence-harness.mjs</c>) against a fake DOM and fetch. Skipped when Node is not installed.
/// </summary>
public sealed class FleetSilenceBehaviourTests
{
    private static bool TryRun(string scenario, out JsonElement result)
    {
        result = default;
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-fleet-silence-harness.mjs"));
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
                Assert.Fail("the fleet silence harness did not finish in 30 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the fleet silence harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            result = doc.RootElement.Clone();
            return true;
        }
    }

    private static string[] Labels(JsonElement node, string name) =>
        node.GetProperty(name).EnumerateArray().Select(e => e.GetString()!).ToArray();

    [Fact]
    public void ASeatThatCannotEdit_SeesNoSilenceButton()
    {
        if (!TryRun("gate", out var r)) return;
        Assert.Equal(0, r.GetProperty("buttons").GetInt32());
    }

    [Fact]
    public void Silence_ConfirmsThenPostsTheServerSilenceRule_AndTheRebuiltCardKeepsItsAnswer()
    {
        if (!TryRun("silence", out var r)) return;

        Assert.Equal(new[] { "Silence" }, Labels(r, "before"));
        Assert.Equal(new[] { "Unsilence" }, Labels(r, "afterClick"));
        Assert.Equal(new[] { "Unsilence" }, Labels(r, "afterRebuild"));
        Assert.Equal(1, r.GetProperty("bell").GetInt32());
        Assert.Single(r.GetProperty("confirms").EnumerateArray());
        var write = Assert.Single(r.GetProperty("writes").EnumerateArray());
        Assert.Equal("POST", write.GetProperty("method").GetString());
        Assert.Equal("/api/mute-rules", write.GetProperty("url").GetString());
        Assert.Equal("{\"server_id\":10,\"server_name\":\"srv-a\",\"reason\":\"Silenced from server list\"}", write.GetProperty("body").GetRawText());
    }

    [Fact]
    public void ADeclinedConfirm_WritesNothing()
    {
        if (!TryRun("declined", out var r)) return;
        Assert.Equal(0, r.GetProperty("writes").GetInt32());
        Assert.Equal(1, r.GetProperty("confirms").GetInt32());
    }

    [Fact]
    public void AWriteInFlightAcrossARebuild_DoesNotFireTwice_AndTheRebuiltButtonIsDisabled()
    {
        if (!TryRun("pending", out var r)) return;
        Assert.True(r.GetProperty("disabled").GetBoolean());
        Assert.Equal(1, r.GetProperty("posts").GetInt32());
        Assert.Equal("Unsilence", r.GetProperty("label").GetString());
    }

    [Fact]
    public void Unsilence_DeletesEveryWholeServerRuleForTheServer_AndNothingNarrower()
    {
        if (!TryRun("unsilence", out var r)) return;

        /* The harness also holds a rule limited to one external source (#5654): it is left alone, like "narrow". */
        Assert.Equal(new[] { "Unsilence" }, Labels(r, "before"));
        var urls = r.GetProperty("writes").EnumerateArray().Select(w => w.GetProperty("method").GetString() + " " + w.GetProperty("url").GetString()).ToArray();
        Assert.Equal(new[] { "DELETE /api/mute-rules/own-1", "DELETE /api/mute-rules/hand-built" }, urls);
        Assert.Equal(new[] { "Silence" }, Labels(r, "after"));
    }

    /// <summary>#13667: the CPU figure of a card marked <c>master_figures</c> says on hover whose it is.</summary>
    [Fact]
    public void ACardsCpuFigure_SaysOnHoverThatItIsMasters_OnlyWhenTheCardIsMarked()
    {
        if (!TryRun("masterFigures", out var r)) return;
        Assert.Equal("WHOLE", r.GetProperty("marked").GetString());
        Assert.Equal(JsonValueKind.Null, r.GetProperty("plain").ValueKind);
    }

    /// <summary>#13439: a digest rule survives the click, and with a repeating mute open the page neither deletes it nor claims
    /// the server is unsilenced. The card marks the repeating mute.</summary>
    [Fact]
    public void Unsilence_KeepsDigestAndRepeatingRules_AndSaysARepeatingMuteIsStillActive()
    {
        if (!TryRun("unsilenceRepeating", out var r)) return;
        Assert.Equal(new[] { "DELETE /api/mute-rules/own-1" }, Labels(r, "writes"));
        Assert.DoesNotContain("Unsilenced", Labels(r, "notice").Single(), StringComparison.Ordinal);
        Assert.Equal(1, r.GetProperty("repeatingMarks").GetInt32());
    }

    [Fact]
    public void ForEveryServerThePageShowsAsSilenced_UnsilenceRemovesTheRule_OrNamesTheOneItCannot()
    {
        if (!TryRun("unsilenceAgrees", out var r)) return;
        var per = r.GetProperty("perServer");
        Assert.Equal(new[] { "DELETE /api/mute-rules/r-marker" }, per.GetProperty("20").EnumerateArray().Select(e => e.GetString()!).ToArray());
        Assert.Equal(new[] { "DELETE /api/mute-rules/r-edited" }, per.GetProperty("21").EnumerateArray().Select(e => e.GetString()!).ToArray());
        Assert.Equal(new[] { "DELETE /api/mute-rules/r-noreason" }, per.GetProperty("22").EnumerateArray().Select(e => e.GetString()!).ToArray());
        Assert.Empty(per.GetProperty("24").EnumerateArray());
        Assert.Contains("Mute Rules page", Labels(r, "notices").Single());
    }

    [Fact]
    public void ANameOnlyRule_IsLeftForTheMuteRulesPage_AndOnlyThatCaseSaysSo()
    {
        if (!TryRun("unsilenceNameOnly", out var r)) return;
        Assert.Equal(0, r.GetProperty("writes").GetInt32());
        Assert.Contains("Mute Rules page", Labels(r, "notice").Single());
    }

    [Fact]
    public void TheSuccessNotice_ClearsOnTheNextRebuild()
    {
        if (!TryRun("noticeClears", out var r)) return;
        Assert.Equal(1, r.GetProperty("shown").GetInt32());
        Assert.Equal(0, r.GetProperty("afterRebuild").GetInt32());
    }

    [Fact]
    public void AWriteThatNeverReturns_GivesTheButtonBack_WithAMessage()
    {
        if (!TryRun("hung", out var r)) return;
        Assert.False(r.GetProperty("disabled").GetBoolean());
        Assert.Contains("did not answer", Labels(r, "notice").Single());
    }

    /// <summary>#14632: a planned window silences nothing yet, so the click deletes only the silence in force and names no other rule.</summary>
    [Fact]
    public void Unsilence_KeepsPlannedWindows()
    {
        if (!TryRun("unsilencePlanned", out var r)) return;
        Assert.Equal(new[] { "DELETE /api/mute-rules/own-1" }, Labels(r, "writes"));
        Assert.Contains("Unsilenced", Labels(r, "notice").Single(), StringComparison.Ordinal);
    }
}
