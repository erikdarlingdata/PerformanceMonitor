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
using System.Text.RegularExpressions;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #7548: on a healthy PostgreSQL server the Deadlocks, Deadlock Graphs, Column Statistics and Index Bloat (only indexes with a figure) panels say one line a
/// person can act on, and the text the MCP tool sends sits behind "More detail". These run the shipped <c>server-tabs.js</c> under Node
/// (<c>web-pg-panel-text-harness.mjs</c>) against replies that carry the tool's real text; skipped when Node is not installed.
/// </summary>
public sealed class WebPgPanelTextBehaviourTests
{
    private static readonly Regex IssueNumber = new(@"#\d", RegexOptions.Compiled);

    private static readonly Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-pg-panel-text-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped panel script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the panel text harness did not finish in 30 s");
            }

            Assert.True(proc.ExitCode == 0, "the panel text harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n')[0]);
            return doc.RootElement.Clone();
        }
    }

    private static void AssertPlainLine(string line)
    {
        Assert.DoesNotMatch(IssueNumber, line);
        foreach (var internalWord in new[] { "facet", "message_locale", "log_line_prefix_readable", "lc_messages", "collector judges" })
        {
            Assert.DoesNotContain(internalWord, line, StringComparison.Ordinal);
        }
    }

    [Theory]
    [InlineData("deadlocks")]
    [InlineData("graphs")]
    public void ADeadlockPanelOnAHealthyServer_SaysOneLine_AndNamesThePanelThatHoldsTheAnswer(string panel)
    {
        var p = Run().GetProperty(panel);
        var line = p.GetProperty("line").GetString()!;
        Assert.Contains("If you expected one, Plan Capture Readiness above shows whether the server log can be read.", line, StringComparison.Ordinal);
        Assert.True(line.Length < 160, "the line should be one short sentence pair, not the tool's paragraph: " + line);
        AssertPlainLine(line);
        Assert.DoesNotContain("the Activity tab", line, StringComparison.Ordinal);

        // The tool's own text is kept, one click away, and no issue number reaches it either.
        Assert.Equal(1, p.GetProperty("hasDetails").GetInt32());
        Assert.Equal("More detail", p.GetProperty("summary").GetString());
        var detail = p.GetProperty("detail").GetString()!;
        Assert.Contains("healthy answer", detail, StringComparison.Ordinal);
        Assert.DoesNotMatch(IssueNumber, detail);
    }

    [Fact]
    public void ThePanelsOfAnEmptyRange_SpeakOfTheRangeAndNotOfTheServer()
    {
        var d = Run();
        Assert.Contains("hours=24", d.GetProperty("graphAsked").GetString()!, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_buffercache", d.GetProperty("bufferNoRows").GetProperty("line").GetString()!, StringComparison.Ordinal);
        Assert.DoesNotContain("this server", d.GetProperty("bloatNoRows").GetProperty("line").GetString()!, StringComparison.Ordinal);
        Assert.DoesNotContain("this server", d.GetProperty("graphs").GetProperty("line").GetString()!, StringComparison.Ordinal);
    }

    [Fact]
    public void ColumnStatisticsWithoutPgStatsAccess_SaysOneSentenceAndTheGrant_AndKeepsTheRestBehindMoreDetail()
    {
        var p = Run().GetProperty("columns");
        var line = p.GetProperty("line").GetString()!;
        Assert.Contains("the monitoring login cannot read pg_stats", line, StringComparison.Ordinal);
        Assert.Contains("GRANT pg_read_all_data TO <login> on PostgreSQL 14 and above, or GRANT SELECT on the tables on 13.", line, StringComparison.Ordinal);
        Assert.DoesNotContain("CAUSE:", line, StringComparison.Ordinal);
        Assert.DoesNotContain("Remedy:", line, StringComparison.Ordinal);
        Assert.Equal(1, p.GetProperty("hasDetails").GetInt32());
        Assert.Contains("CAUSE: the privilege filter", p.GetProperty("detail").GetString()!, StringComparison.Ordinal);
    }

    [Fact]
    public void ColumnStatisticsEmptyForAnotherCause_KeepsTheToolsText()
    {
        var p = Run().GetProperty("columnsFloor");
        Assert.Contains("CAUSE: the size floor", p.GetProperty("line").GetString()!, StringComparison.Ordinal);
        Assert.Equal(0, p.GetProperty("hasDetails").GetInt32());
    }

    [Fact]
    public void IndexBloatRankingWithoutPgStatsAccess_SaysOneSentenceAndTheGrant_AndKeepsTheRestBehindMoreDetail()
    {
        var p = Run().GetProperty("bloat");
        var line = p.GetProperty("line").GetString()!;
        Assert.Contains("the monitoring login cannot read pg_stats", line, StringComparison.Ordinal);
        Assert.Contains("GRANT pg_read_all_data TO <login>", line, StringComparison.Ordinal);
        foreach (var shouted in new[] { "NOT ONE", "NO COVERAGE AT ALL", "index(es)" })
        {
            Assert.DoesNotContain(shouted, line, StringComparison.Ordinal);
        }

        Assert.Equal(1, p.GetProperty("hasDetails").GetInt32());
        Assert.Contains("NOT ONE", p.GetProperty("detail").GetString()!, StringComparison.Ordinal);
    }

    [Fact]
    public void BothIndexBloatPanelsEmptyForOneReason_TheSecondPointsAtTheFirst()
    {
        var r = Run();
        var first = r.GetProperty("bloatEmptyFirst").GetProperty("line").GetString()!;
        var second = r.GetProperty("bloatEmptySecond").GetProperty("line").GetString()!;
        Assert.Contains("not measured", first);
        Assert.Contains("Index Bloat (estimated)", second);
    }

    [Fact]
    public void IndexBloatRankingEmptyForAnotherCause_PointsAtTheTableThatListsTheReasons()
    {
        var p = Run().GetProperty("bloatOther");
        var line = p.GetProperty("line").GetString()!;
        Assert.Contains("Index Bloat (estimated)", line, StringComparison.Ordinal);
        // The table above lists at most 25 indexes, so the line names the column that holds each reason and does not promise a reason for every index.
        Assert.Contains("Not Measured", line, StringComparison.Ordinal);
        Assert.DoesNotContain("each one", line, StringComparison.Ordinal);
        Assert.DoesNotContain("GRANT", line, StringComparison.Ordinal);
        Assert.DoesNotContain("NOT ONE", line, StringComparison.Ordinal);
        Assert.Equal(1, p.GetProperty("hasDetails").GetInt32());
    }

    [Fact]
    public void IndexBloatRankingWithATrustedIndexInTheCoverageRead_NeverSaysNoIndexHasAnEstimate()
    {
        var p = Run().GetProperty("bloatSomeTrusted");
        var line = p.GetProperty("line").GetString()!;
        Assert.Equal("No index in this range has a bloat estimate, but 1 index has one over a longer range. Choose a longer range to see it.", line);
        Assert.DoesNotContain("NOT ONE", line, StringComparison.Ordinal);
        Assert.DoesNotContain("The Not Measured column", line, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("bloatGrantFirst")]
    [InlineData("bloatGrantSecond")]
    public void IndexBloatRankingWithMixedReasons_NamesTheGrantAsOneFix_NotAsTheCauseOfEveryIndex(string key)
    {
        // The reasons are sorted by bytes, so the pg_stats bucket can be first or second. Either way the other indexes keep their own cause.
        var p = Run().GetProperty(key);
        var line = p.GetProperty("line").GetString()!;
        Assert.StartsWith("Some indexes have no bloat estimate because the monitoring login cannot read pg_stats.", line, StringComparison.Ordinal);
        Assert.Contains("GRANT pg_read_all_data TO <login>", line, StringComparison.Ordinal);
        Assert.Contains("Not Measured", line, StringComparison.Ordinal);
        Assert.DoesNotContain("No index has", line, StringComparison.Ordinal);
        Assert.Equal(1, p.GetProperty("hasDetails").GetInt32());
    }

    [Fact]
    public void AParenthesizedIssueReference_IsDroppedFromTextThePageShows()
    {
        var refs = Run().GetProperty("refs").EnumerateArray();
        var said = System.Linq.Enumerable.ToArray(System.Linq.Enumerable.Select(refs, x => x.GetString()!));
        Assert.Equal("The read went on without them. The next sentence stays.", said[0]);
        Assert.Equal("Older ones were not collected.", said[1]);
        Assert.Equal("It reads the facet (the setting of the Activity tab). It stays.", said[2]);
        // A hex colour is not an issue reference.
        Assert.Equal("A real color #416FA6 and a count of 3 stay.", said[3]);
    }

    [Fact]
    public void TheStoredWithheldMarker_ReadsAsPlainWordsInAStatementCell_AndNoOtherTextIsTouched()
    {
        var w = Run().GetProperty("withheld");
        Assert.Equal("Statement text withheld by the statement filter.", w.GetProperty("marker").GetString());
        Assert.Equal("Statement text withheld by the statement filter.", w.GetProperty("padded").GetString());
        // A statement that merely holds the marker, and a SQL comment that holds issue references, show exactly as stored.
        Assert.Equal("SELECT 1 /* see -- statement text withheld (#4348) */", w.GetProperty("containing").GetString());
        Assert.Equal("SELECT 1 -- fixed in (#123), then (#4046, #6866)", w.GetProperty("comment").GetString());
    }

    private const string StatementWords = "Statement text withheld by the statement filter.";
    private const string Containing = "SELECT 1 /* see -- statement text withheld (#4348) */";

    [Fact]
    public void TheStoredWithheldMarker_ReadsAsPlainWordsInAGridCell_AndAStatementThatHoldsItIsLeftAlone()
    {
        var g = Run().GetProperty("withheld").GetProperty("grid");
        Assert.Equal(StatementWords, Assert.Single(g.GetProperty("marker").EnumerateArray()).GetString());
        Assert.Equal(StatementWords, Assert.Single(g.GetProperty("padded").EnumerateArray()).GetString());
        Assert.Equal(Containing, Assert.Single(g.GetProperty("containing").EnumerateArray()).GetString());
    }

    [Fact]
    public void TheStoredWithheldMarker_ReadsAsPlainWordsInABlockChainNode_AndAStatementThatHoldsItIsLeftAlone()
    {
        var c = Run().GetProperty("withheld").GetProperty("chain");
        Assert.Equal(StatementWords, c.GetProperty("marker").GetString());
        Assert.Equal(Containing, c.GetProperty("containing").GetString());
    }

    [Fact]
    public void TheStoredWithheldMarker_ReadsAsPlainWordsOnADeadlockGraphCardAndItsSidePanel_AndAStatementThatHoldsItIsLeftAlone()
    {
        var d = Run().GetProperty("withheld").GetProperty("deadlock");
        var marker = d.GetProperty("marker");
        // The card clips the preview to fit, so it carries the start of the words and never the stored marker.
        var card = Assert.Single(marker.GetProperty("card").EnumerateArray()).GetString()!;
        Assert.StartsWith("Statement text withheld", card, StringComparison.Ordinal);
        Assert.DoesNotContain("#4348", card, StringComparison.Ordinal);
        Assert.Equal(StatementWords, marker.GetProperty("side").GetString());

        var containing = d.GetProperty("containing");
        Assert.StartsWith("SELECT 1 /* see -- statement text", Assert.Single(containing.GetProperty("card").EnumerateArray()).GetString()!, StringComparison.Ordinal);
        Assert.Equal(Containing, containing.GetProperty("side").GetString());
    }

    [Fact]
    public void AWithheldPostgresPlan_ReadsAsPlainWordsInThePlanPanel_AndARealPlanIsStillShown()
    {
        var p = Run().GetProperty("withheld").GetProperty("pgPlan");
        var marker = p.GetProperty("marker").GetString()!;
        Assert.Contains("This plan was withheld by the statement filter.", marker, StringComparison.Ordinal);
        Assert.DoesNotContain("#4348", marker, StringComparison.Ordinal);
        Assert.DoesNotContain("Copy", marker, StringComparison.Ordinal);
        var real = p.GetProperty("real").GetString()!;
        Assert.Contains("Seq Scan", real, StringComparison.Ordinal);
        Assert.DoesNotContain("withheld", real, StringComparison.Ordinal);
    }

    [Fact]
    public void AWithheldPlan_ReadsAsPlainWords_AndARealPlanIsStillAPlan()
    {
        var w = Run().GetProperty("withheld");
        Assert.Equal("none", w.GetProperty("plan").GetProperty("kind").GetString());
        Assert.Equal("This plan was withheld by the statement filter.", w.GetProperty("plan").GetProperty("message").GetString());
        Assert.Equal("plan", w.GetProperty("realPlan").GetProperty("kind").GetString());
    }
}
