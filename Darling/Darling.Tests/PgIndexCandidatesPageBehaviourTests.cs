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
/// The Index candidates section of the PostgreSQL Storage tab (#12277), from the shipped <c>pg-index-candidates.js</c> run under Node
/// (<c>web-pg-index-candidates-harness.mjs</c>). The web lists the ranked candidates and never starts the planner check, which runs SQL on the
/// monitored server and stays in the Viewer. Node is skipped when it is not installed.
/// </summary>
public sealed class PgIndexCandidatesPageBehaviourTests
{
    private static JsonElement Run(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-pg-index-candidates-harness.mjs"));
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
                Assert.Fail("the index candidates page harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the index candidates page harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    private static string? Str(JsonElement e, string name) => e.GetProperty(name).GetString();

    [Fact]
    public void ACandidateRow_CarriesTheStatementTheServedQueriesTheSourceAndTheFiguresTheReadReturned()
    {
        var rows = Run("rows").GetProperty("rows").EnumerateArray().ToArray();
        var r = rows[0];
        Assert.Equal(1, r.GetProperty("rank").GetInt32());
        Assert.Equal("app.public.orders", Str(r, "table"));
        Assert.Equal("customer_id, created_at", Str(r, "columns"));
        Assert.Equal("CREATE INDEX ON public.orders (customer_id, created_at);", Str(r, "create_statement"));
        Assert.Equal("-8126435036642491494 (1,500 sampled), 42 (7 sampled), and 10 more", Str(r, "served"));
        Assert.Equal("Sampled predicates (pg_qualstats) and Foreign keys without an index", Str(r, "sources"));
        Assert.Equal(90000, r.GetProperty("rows_filtered").GetInt64());
        Assert.Equal(99.5, r.GetProperty("filtered_pct").GetDouble());
        Assert.Equal(0.5, r.GetProperty("sample_rate").GetDouble());
        Assert.Equal(1048576, r.GetProperty("table_bytes").GetInt64());
        Assert.Equal("orders_customer_fk", Str(r, "constraint"));
        Assert.Equal("An existing index already covers it: orders_cust_idx", Str(r, "overlap"));
        Assert.Equal(0.25, r.GetProperty("hot_update_share").GetDouble());
    }

    [Fact]
    public void AMissingFigure_IsBlankAndNeverZero_WhileAMeasuredZeroStaysZero()
    {
        var rows = Run("rows").GetProperty("rows").EnumerateArray().ToArray();

        // The first candidate's table took no writes in the sample: that is a measured 0.
        Assert.Equal(0, rows[0].GetProperty("writes_per_day").GetDouble());

        // The second has no predicate, no write counters and no served statement: every such figure is null, so the grid draws a dash.
        var bare = rows[1];
        foreach (var name in new[] { "rows_filtered", "filtered_pct", "sample_rate", "writes_per_day", "hot_update_share", "served" })
            Assert.Equal(JsonValueKind.Null, bare.GetProperty(name).ValueKind);
        Assert.Equal(2048, bare.GetProperty("table_bytes").GetInt64());
        Assert.Equal("Foreign keys without an index", Str(bare, "sources"));
        // Unknown overlap is not "no overlap": the store held no index row for the table.
        Assert.StartsWith("Not known", Str(bare, "overlap"));
    }

    [Fact]
    public void EachSourceState_HasItsOwnWords_AndAUsedSourceSaysNothing()
    {
        var r = Run("notes");
        Assert.Equal(JsonValueKind.Null, r.GetProperty("used").ValueKind);
        Assert.Equal(JsonValueKind.Null, r.GetProperty("none").ValueKind);
        Assert.Equal("Sampled predicates (pg_qualstats) was read clean and found nothing. reason for empty", Str(r, "empty"));
        Assert.Equal("Sampled predicates (pg_qualstats) could not be read, so this is not an all-clear. reason for unavailable", Str(r, "unavailable"));
        Assert.Equal("Sampled predicates (pg_qualstats) is not collected on this server. reason for not_collected", Str(r, "not_collected"));
        Assert.Equal("Sampled predicates (pg_qualstats) is waiting on a setup step on the monitored server. reason for precondition", Str(r, "precondition"));
        Assert.Equal("Sampled predicates (pg_qualstats) could not be read, so this is not an all-clear.", Str(r, "noReason"));
        Assert.Equal("Sampled predicates (pg_qualstats) could not be read, so this is not an all-clear. Nothing was collected for it in this window. Check the Collectors panel.", Str(r, "noSamples"));
        Assert.Equal("The predicate read was cut.", Str(r, "warned"));
    }

    /// <summary>#12934: an engine reason on one source must not replace the note, which names that source.</summary>
    [Fact]
    public void AnEngineReasonOnOneSource_KeepsTheNoteNamingThatSource()
    {
        var r = Run("notes");
        Assert.StartsWith("Sampled predicates (pg_qualstats)", Str(r, "engine"), StringComparison.Ordinal);
        Assert.DoesNotContain("permanent engine", Str(r, "engine"), StringComparison.Ordinal);
    }

    [Fact]
    public void TheGrid_IsDrawnByTheTableDrawer_WithTheViewerNoteUnderItAndNothingToClick()
    {
        var r = Run("render");
        Assert.Equal(1, r.GetProperty("tableCalls").GetInt32());
        Assert.Equal(1, r.GetProperty("tablesInside").GetInt32());
        Assert.Equal("To check whether the planner would use these indexes, select them in the Viewer's Index candidates panel and choose Check selected.", Str(r, "text"));
        Assert.Equal(0, r.GetProperty("controls").GetInt32());
        Assert.DoesNotContain("select", r.GetProperty("columns").EnumerateArray().Select(c => c.GetString()));
    }

    /// <summary>#12912: an ok answer with candidates also carries a message, and the page still gets its rows.</summary>
    [Fact]
    public void AnOkAnswerThatCarriesAMessage_GivesThePageItsCandidates()
    {
        var r = Run("answer");
        Assert.Equal("data", Str(r, "kind"));
        Assert.Equal(1, r.GetProperty("rows").GetInt32());
    }
}
