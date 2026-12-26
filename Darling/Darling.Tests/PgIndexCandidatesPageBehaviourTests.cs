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
    private static readonly ScenarioRuns Harness = new(RunHarness);

    private static JsonElement Run(string scenario) => Harness.Get(scenario);

    private static JsonElement RunHarness(string scenario)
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
        // A source that ran and found nothing has nothing to say over a list of candidates.
        Assert.Equal(JsonValueKind.Null, r.GetProperty("empty").ValueKind);
        Assert.Equal("Sampled predicates (pg_qualstats) gave no answer for this range, so this is not an all-clear. reason for unavailable.", Str(r, "unavailable"));
        Assert.Equal("Sampled predicates (pg_qualstats) is not collected on this server. reason for not_collected.", Str(r, "not_collected"));
        Assert.Equal("Sampled predicates (pg_qualstats) is waiting on a setup step on the monitored server. reason for precondition.", Str(r, "precondition"));
        Assert.Equal("Sampled predicates (pg_qualstats) gave no answer for this range, so this is not an all-clear.", Str(r, "noReason"));
        Assert.Equal("Sampled predicates (pg_qualstats) gave no answer for this range, so this is not an all-clear. Nothing was collected for it in this window. Check the Collectors panel.", Str(r, "noSamples"));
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

    private static int Count(string? text, string part) => text!.Split(part).Length - 1;

    /// <summary>#12989: the page has no <c>sources</c> to look at, so an answer with no candidate names each source and gives its reason itself.</summary>
    [Fact]
    public void AnAnswerWithNoCandidate_NamesEachSourceAndItsReasonOnce_AndPointsAtNothing()
    {
        var r = Run("panels");
        foreach (var name in new[] { "engine", "managed", "otherGap", "bothEmpty", "shortRange", "longRange", "readFailed", "precondition", "notCollected" })
        {
            Assert.Equal(1, Count(Str(r, name), "Sampled predicates (pg_qualstats)"));
            Assert.Equal(1, Count(Str(r, name), "Foreign keys without an index"));
            Assert.DoesNotContain("see sources", Str(r, name), StringComparison.Ordinal);
            Assert.True(Count(Str(r, name)!.ToLowerInvariant(), "all-clear") <= 1, name);
        }

        Assert.Equal(1, Count(Str(r, "precondition"), "The extension is not installed."));
        Assert.EndsWith("The stored read failed: 57014: timeout.", Str(r, "readFailed"), StringComparison.Ordinal);
        // A source read clean says so and no more: the service's "stored nothing" can be untrue of rows the read filtered out.
        Assert.DoesNotContain("stored nothing", Str(r, "bothEmpty"), StringComparison.Ordinal);
        Assert.Equal(1, Count(Str(r, "notCollected"), "Reason B."));
    }

    /// <summary>#12989: an engine gap says what the engine lacks, from the sentences the service ships.</summary>
    [Fact]
    public void AnEngineGapWithNoCandidate_SaysWhatTheEngineLacksOnce()
    {
        var r = Run("panels");
        foreach (var name in new[] { "engine", "managed", "notCollected" })
        {
            Assert.Equal(1, Count(Str(r, name), "does not offer the pg_qualstats extension"));
            Assert.Equal(1, Count(Str(r, name), "no setup step"));
        }

        Assert.Equal(1, Count(Str(r, "notLoadable"), "cannot load the pg_qualstats extension"));
        Assert.Equal(1, Count(Str(r, "notLoadable"), "no setup step adds it"));
        Assert.Equal(1, Count(Str(r, "otherGap"), "needs a newer version"));
    }

    /// <summary>#13022: with candidates from the other source in the list, the note still says what the engine lacks, and a warning that says it too adds no second line.</summary>
    [Fact]
    public void AnEngineGapBesideCandidates_SaysWhatTheEngineLacksOnce()
    {
        var r = Run("panels");
        Assert.Equal(1, Count(Str(r, "withCandidates"), "does not offer the pg_qualstats extension"));
        Assert.Equal(1, Count(Str(r, "withCandidatesOtherGap"), "needs a newer version"));
    }

    /// <summary>#12989: a short range usually holds no daily capture, which is not a failed read. The schedule is named only where it explains the gap.</summary>
    [Fact]
    public void ASourceWithNoCaptureInTheRange_IsNotCalledAFailedRead()
    {
        var r = Run("panels");
        Assert.DoesNotContain("could not be read", Str(r, "shortRange"), StringComparison.Ordinal);
        // The same with candidates from the other source in the list (#13022).
        foreach (var beside in new[] { "", "Beside" })
        {
            Assert.Equal(1, Count(Str(r, "shortRange" + beside), "once a day"));
            Assert.DoesNotContain("once a day", Str(r, "longRange" + beside), StringComparison.Ordinal);
            Assert.DoesNotContain("once a day", Str(r, "readFailed" + beside), StringComparison.Ordinal);
        }
    }

    /// <summary>#12989: an answer that names no source, one with candidates, and another panel that composes a note all draw what they drew.</summary>
    [Fact]
    public void OnlyAnAnswerWithNoCandidateThatNamesItsSources_IsWordedByThePanel()
    {
        var r = Run("panels");
        Assert.Equal("The read gave no detail.", Str(r, "noSources"));
        Assert.Equal("Nothing was written.", Str(r, "other"));
        Assert.StartsWith("Sampled predicates (pg_qualstats) is not collected on this server.", Str(r, "withCandidates"), StringComparison.Ordinal);
        Assert.Contains("public.items", Str(r, "withCandidates"), StringComparison.Ordinal);
        Assert.DoesNotContain("No index candidate", Str(r, "withCandidates"), StringComparison.Ordinal);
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
