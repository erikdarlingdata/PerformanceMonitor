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

/// <summary>#12342: the Availability Groups page's "Distributed availability groups" section, run as the shipped <c>ag.js</c> under Node
/// (<c>web-dag-12342-harness.mjs</c>). Skipped when Node is not installed.</summary>
public sealed class WebDagSectionTests
{
    private static readonly System.Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-dag-12342-harness.mjs"));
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
                Assert.Fail("the distributed AG harness did not finish in 60 s");
            }

            Assert.True(proc.ExitCode == 0, "the distributed AG harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    [Fact]
    public void NoDistributedAgs_DrawNoSection()
    {
        var run = Run();
        Assert.Equal(0, run.GetProperty("noneRows").GetInt32());
        Assert.Equal(0, run.GetProperty("missingRows").GetInt32());
        Assert.True(run.GetProperty("noneSection").GetBoolean());
    }

    [Fact]
    public void ALinkRow_NamesTheDagBothGroupsTheLinkStateAndTheWorstLag()
    {
        var run = Run();
        var rows = run.GetProperty("rows").EnumerateArray().ToList();
        Assert.Equal(2, rows.Count);
        Assert.Equal("DAG1", rows[0].GetProperty("dag").GetString());
        Assert.Equal("AG_EAST", rows[0].GetProperty("local").GetString());
        Assert.Equal("AG_WEST", rows[0].GetProperty("remote").GetString());
        Assert.Equal("CONNECTED", rows[0].GetProperty("connected").GetString());
        Assert.Equal(90, rows[0].GetProperty("lag").GetInt32());
        Assert.Equal("East SQL", rows[0].GetProperty("by").GetString());
        Assert.Equal("Critical", rows[1].GetProperty("sev").GetString());
        Assert.Equal(System.Text.Json.JsonValueKind.Null, rows[1].GetProperty("lag").ValueKind);
    }

    [Fact]
    public void AReportingServerWithASharedName_CarriesItsAddress_OnTheLinkAndOnTheCard()
    {
        var run = Run();
        Assert.Equal(["Sales Reporting (sql-a.example.com)", "Sales Reporting (sql-b.example.com)", "Billing"],
            run.GetProperty("sharedLinks").EnumerateArray().Select(e => e.GetString()!));
        var cards = run.GetProperty("sharedCards").EnumerateArray().Select(e => e.GetString()!).ToList();
        Assert.Contains("sql-a.example.com", cards[0], System.StringComparison.Ordinal);
        Assert.Contains("sql-b.example.com", cards[1], System.StringComparison.Ordinal);
        Assert.DoesNotContain("example.com", cards[2], System.StringComparison.Ordinal);
    }

    [Fact]
    public void AForwarderRowWithNoRemoteGroup_ShowsTheDagAndLocalGroupOnly_AndALagOfZeroOnADownLinkSaysSo()
    {
        var text = Run().GetProperty("fwdText").EnumerateArray().Select(e => e.GetString()!).ToList();
        Assert.Contains("DAG3", text);
        Assert.Contains("AG_WEST", text);
        Assert.DoesNotContain(text, t => t.Contains("null", System.StringComparison.OrdinalIgnoreCase) || t.Contains("unknown", System.StringComparison.OrdinalIgnoreCase) || t.Contains("error 0", System.StringComparison.OrdinalIgnoreCase));
        Assert.Contains("0 s (link down)", text);
    }

    [Fact]
    public void TheSection_HasItsHeadingAndTheColumnsAndCells()
    {
        var run = Run();
        Assert.Equal("Distributed availability groups", Assert.Single(run.GetProperty("heading").EnumerateArray()).GetString());
        var text = run.GetProperty("text").EnumerateArray().Select(e => e.GetString()).ToList();
        foreach (var expected in new[] { "Distributed AG", "Local group", "Remote group", "Connected", "Sync health", "Worst database lag", "Last commit", "DAG2", "DISCONNECTED", "90 s" })
        {
            Assert.Contains(text, t => t!.Contains(expected, System.StringComparison.Ordinal));
        }

        Assert.Contains(run.GetProperty("truncated").EnumerateArray(), t => t.GetString()!.Contains("(7 in scope)", System.StringComparison.Ordinal));
    }
}
