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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The per-query web page (#12273), from the shipped <c>pg-query-link.js</c> and <c>pg-query-parts.js</c> run under Node
/// (<c>web-pg-query-harness.mjs</c>). Node is skipped when it is not installed.
/// </summary>
public sealed class PgQueryPageBehaviourTests
{
    private const string BigId = "-8126435036642491494";

    private static JsonElement Run(string scenario, string? input = null)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-pg-query-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(scenario);
        if (input is not null)
        {
            psi.ArgumentList.Add(input);
        }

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
                Assert.Fail("the pg query page harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the pg query page harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    private static string Str(JsonElement r, string name) => r.GetProperty(name).GetString()!;

    [Fact]
    public void ANineteenDigitNegativeQueryId_SurvivesTheRouteAndTheRead_AsAString()
    {
        // A JS number rounds an id past 2^53, and a query id is a signed 64-bit integer: the id is text from the address to the read.
        var r = Run("route");
        Assert.Equal("pgQuery", Str(r, "name"));
        Assert.Equal(BigId, Str(r, "queryid"));
        Assert.Equal("string", Str(r, "queryidType"));
        Assert.Equal("string", Str(r, "paramQueryidType"));
        Assert.Equal(BigId, Str(r, "paramQueryid"));
        Assert.Contains("queryid=" + BigId + "&", Str(r, "query"));
        Assert.Equal("pg one", Str(r, "server"));
        Assert.Equal("app db", Str(r, "database"));
        Assert.True(r.GetProperty("otherHash").GetBoolean());
    }

    [Fact]
    public void EveryPartThatIsNotOk_ShowsItsMessage_AndDrawsNoGridChartOrPlanCell()
    {
        var r = Run("parts");
        foreach (var status in new[] { "empty", "not_collected", "precondition", "unavailable", "unreadable" })
        {
            var one = r.GetProperty("byStatus").GetProperty(status);
            Assert.Equal(0, one.GetProperty("charts").GetInt32());
            Assert.Equal(0, one.GetProperty("plans").GetInt32());
            var rows = one.GetProperty("rows").EnumerateArray().ToList();
            Assert.Equal(8, rows.Count);
            foreach (var row in rows)
            {
                var part = Str(row, "part");
                Assert.Equal(0, row.GetProperty("tables").GetInt32());
                Assert.Equal(1, row.GetProperty("strips").GetInt32());
                Assert.Contains("(" + status + ")", Str(row, "text"));
                Assert.Contains("message for ", Str(row, "text"));
                Assert.True(part.Length > 0);
            }
        }

        // The same page with every part ok draws them, so the check above is not an empty page passing.
        var ok = Run("allOk");
        Assert.Equal(8, ok.GetProperty("sections").GetInt32());
        Assert.True(ok.GetProperty("charts").GetInt32() >= 2);
        Assert.Equal(1, ok.GetProperty("plans").GetInt32());
        Assert.Equal(0, ok.GetProperty("strips").GetInt32());
        Assert.All(ok.GetProperty("tables").EnumerateArray().Skip(1), t => Assert.Equal(1, t.GetInt32()));
    }

    /// <summary>#12903: an answer with no statement statistics still holds the statement's waits, plans and findings, and the whole page draws them.</summary>
    [Fact]
    public void AStatementWithNoStatisticsInTheWindow_StillShowsItsOtherParts()
    {
        var r = Run("noStatistics");
        foreach (var name in new[] { "empty", "unreadable", "neverCollected" })
        {
            var page = r.GetProperty(name);
            Assert.Contains("No statistics.", Str(page, "head"));
            var parts = page.GetProperty("parts");
            Assert.Equal(0, parts.GetProperty("Duration and calls").GetInt32());
            Assert.All(new[] { "Waits", "Plans", "Predicates", "Findings" }, part => Assert.Equal(1, parts.GetProperty(part).GetInt32()));
            Assert.True(page.GetProperty("readPlans").GetBoolean());
        }

        // #12897: the card says where the statistics start, unless the collector never succeeded in the window.
        Assert.Contains("Statistics start late.", Str(r.GetProperty("empty"), "head"));
        Assert.DoesNotContain("Statistics start late.", Str(r.GetProperty("neverCollected"), "text"));

        var none = r.GetProperty("notCollected");
        Assert.Equal("This engine has no such statistics.", Str(none, "text"));
        Assert.Empty(none.GetProperty("parts").EnumerateObject());
    }

    /// <summary>#12897: the note is about the statement statistics, so only the card that shows them carries it.</summary>
    [Fact]
    public void AStatementWhoseStatisticsStartInsideTheWindow_SaysSoInItsCard()
    {
        var r = Run("lateStart");
        string[] Texts(string name) => [.. r.GetProperty(name).EnumerateArray().Select(t => t.GetString()!)];

        Assert.Contains("pg-query-head", Assert.Single(Texts("withNote")));
        Assert.True(r.GetProperty("children").GetInt32() > 1);
        Assert.Equal(0, r.GetProperty("coveredWithNote").GetInt32());
    }

    [Fact]
    public void AnEstimatedShapeWithNoDurations_ShowsNoZeroMilliseconds()
    {
        var cells = Run("estimatedShape").GetProperty("rows").EnumerateArray()
            .SelectMany(r => r.EnumerateArray().Select(c => c.GetString() ?? "")).ToList();

        Assert.Contains("Estimated", cells);
        Assert.Contains("G1", cells);
        Assert.DoesNotContain(cells, c => c.Contains("0 ms", StringComparison.Ordinal) || c == "0");
        Assert.Equal(2, cells.Count(c => c == "—"));
    }

    /// <summary>#12494: the page is fed the reply the service writes, so a statement with every sample in one event reads 100.0 under "% of samples".</summary>
    [Fact]
    public void TheWaitsTable_OfAStatementWithOneWaitEvent_ReadsOneHundredPercentOfSamples()
    {
        var waits = new PgQueryDetailWaits(4, [new DarlingPgWaitSamplingReader.StatementWait("IO", "DataFileRead", 4)]);
        var reply = DarlingMcpPgStatementTools.BuildQueryDetailJson("pg one", 24, PgStatementWaitsShareScaleTests.DetailWith(waits));

        var rows = Run("waitsShare", reply).GetProperty("rows").EnumerateArray()
            .Select(r => r.EnumerateArray().Select(c => c.GetString() ?? "").ToList()).ToList();

        var row = Assert.Single(rows);
        Assert.Equal("DataFileRead", row[1]);
        // fmtNum writes the decimal separator of the host's locale.
        Assert.Equal("100.0", row[3].Replace(',', '.'));
    }

    [Fact]
    public void TheQueryIdLink_EncodesAServerNameWithSpacesAndAnAmpersand()
    {
        var r = Run("link");
        Assert.Equal("a", Str(r, "tag"));
        Assert.Equal("#/pg-query?server=prod%20%26%20co&queryid=" + BigId + "&database=my%20db", Str(r, "href"));
        Assert.Equal(BigId, Str(r, "text"));
        Assert.Equal("prod & co", Str(r, "serverBack"));
        Assert.Equal("my db", Str(r, "databaseBack"));
        Assert.Equal(BigId, Str(r, "queryidBack"));
        Assert.Equal("#text", Str(r, "zeroTag"));
        Assert.Equal("no statement", Str(r, "zeroText"));
        Assert.Equal("#text", Str(r, "nullTag"));
        Assert.True(r.GetProperty("linkedColumn").GetBoolean());
        Assert.True(r.GetProperty("otherColumn").GetBoolean());
        Assert.Equal("#/pg-query?server=prod%20%26%20co&queryid=" + BigId + "&database=d%201", Str(r, "rowHref"));
        Assert.Equal("#/pg-query?server=prod%20%26%20co&queryid=" + BigId, Str(r, "labelHref"));
        Assert.Equal("#/pg-query?server=prod%20%26%20co&queryid=" + BigId + "&database=database%205", Str(r, "lookalikeHref"));
        Assert.Equal(BigId, Str(r, "badActor"));
        Assert.Equal(JsonValueKind.Null, r.GetProperty("badActorOther").ValueKind);
    }
}
