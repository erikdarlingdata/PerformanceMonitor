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
/// The small web details of #7702, run from the shipped page scripts under Node (<c>web-details-7702-harness.mjs</c>): the FinOps
/// Wait Stats Summary prints its wait figures as durations, the version store chart's ticks carry only the decimals the step needs, the
/// Database Scoped Configuration subtitle says when the snapshot was taken in words, the Configuration Audit groups a whole-number figure,
/// Buffer Pool Residency prints the relation kind in words, Admin prints the engine in words, an Index Bloat row with no estimate has no
/// basis, the Alert Settings headings share one style and keep sp_server_diagnostics as a name, the notify severity carries its word, an
/// event-count trend draws the buckets the read left out at 0, through the chart the panel draws with, and a DMV snapshot trend is drawn
/// as it came. Node is skipped when it is not installed.
/// </summary>
public sealed class WebDetails7702BehaviourTests
{
    private static readonly Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-details-7702-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page scripts cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the web details 7702 harness did not finish in 20 s");
            }

            Assert.True(proc.ExitCode == 0, "the web details 7702 harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static string[] Strings(JsonElement array) => array.EnumerateArray().Select(e => e.ValueKind == JsonValueKind.Null ? null! : e.GetString()!).ToArray();

    [Fact]
    public void TheFinOpsWaitStatsSummary_PrintsItsWaitFiguresAsDurations_AndItsLabelsCarryNoUnit()
    {
        var run = Run();
        var cells = run.GetProperty("waitCells");
        Assert.Equal("6.7 min", cells.GetProperty("Total wait").GetString());
        Assert.Equal("2.2 min", cells.GetProperty("Top wait").GetString());
        Assert.DoesNotContain(Strings(run.GetProperty("waitLabels")), l => l.Contains("(ms)", StringComparison.Ordinal));
    }

    [Fact]
    public void TheVersionStoreChart_PrintsAWholeNumberTickWithoutDecimals_AndATooltipWithTwo()
    {
        Assert.Equal(new[] { "20", "0", "0.5", "12.35" }, Strings(Run().GetProperty("pvsTicks")));
    }

    [Fact]
    public void TheConfigurationAudit_GroupsAWholeNumberFigure_AndLeavesAnyOtherValueAlone()
    {
        var run = Run();
        Assert.Equal(new[] { "92,160", "2,147,483,647", "ON", "1.5", "—", "57,344" }, Strings(run.GetProperty("auditFigures")));
        var cells = run.GetProperty("auditCells");
        Assert.Equal("92,160", cells.GetProperty("Current").GetString());
        Assert.Equal("57,344", cells.GetProperty("Suggested").GetString());
    }

    [Fact]
    public void TheDatabaseScopedConfigurationSubtitle_SaysWhenTheSnapshotWasTaken_NotTheSystemView()
    {
        var heading = Run().GetProperty("scopedHeading").GetString()!;
        Assert.Contains("Latest snapshot, taken when the service connected", heading, StringComparison.Ordinal);
        Assert.DoesNotContain("sys.", heading, StringComparison.Ordinal);
    }

    [Fact]
    public void BufferPoolResidency_PrintsTheRelationKindInWords()
    {
        var run = Run();
        Assert.Equal(new[] { "Table", "Index", "TOAST", "Materialized view", "x", "—" }, Strings(run.GetProperty("kindWords")));
        Assert.Equal("Table", run.GetProperty("kindCell").GetString());
    }

    [Fact]
    public void TheCheckpointsAndWalTab_ShowsAnAuroraRepliesCheckpointNote_AndNothingForAReplyWithout()
    {
        var notes = Strings(Run().GetProperty("writeStatsNotes"));
        Assert.Equal("Aurora checkpoint note.", notes[0]);
        Assert.Null(notes[1]);
        /* A restart's own blank-tile reason keeps its place beside the note. */
        Assert.StartsWith("Aurora checkpoint note.", notes[2], StringComparison.Ordinal);
        Assert.True(notes[2].Length > notes[0].Length);

        /* #12169: after the note, an Aurora reply's restart sentence is not the stock one. The stock sentence's reason (the shutdown checkpoint) is cut from the stock text. */
        var stockReasonStart = notes[3].IndexOf(": ", StringComparison.Ordinal);
        Assert.True(stockReasonStart > 0, notes[3]);
        var auroraRestartSentence = notes[2][notes[0].Length..].TrimStart();
        Assert.NotEqual(notes[3], auroraRestartSentence);
        Assert.DoesNotContain(notes[3][(stockReasonStart + 2)..], auroraRestartSentence, StringComparison.Ordinal);
    }

    private static int Occurrences(string text, string part)
    {
        var count = 0;
        for (var at = text.IndexOf(part, StringComparison.Ordinal); at >= 0; at = text.IndexOf(part, at + part.Length, StringComparison.Ordinal))
        {
            count++;
        }

        return count;
    }

    [Fact]
    public void TheCheckpointsAndWalTab_SaysWhyTheWalTilesAreBlank_AfterTheAuroraNote_AndNothingForAReplyWithWalValues()
    {
        var notes = Strings(Run().GetProperty("writeStatsWalNotes"));
        const string checkpointNote = "Aurora checkpoint note.";
        const string reason = "Aurora does not implement pg_stat_wal";

        /* #12393: a reply whose wal_availability is not_collected adds its reason after the Aurora note. */
        Assert.StartsWith(checkpointNote, notes[0], StringComparison.Ordinal);
        Assert.Equal(1, Occurrences(notes[0], reason));
        Assert.True(notes[0].IndexOf(reason, StringComparison.Ordinal) > checkpointNote.Length, notes[0]);

        /* A reply with WAL values has no WAL sentence. */
        Assert.Equal(checkpointNote, notes[1]);
    }

    [Fact]
    public void TheCheckpointsAndWalTab_KeepsTheRestartSentenceBeforeTheWalSentence_AndTheBuffersSentenceAfterIt()
    {
        var run = Run();
        var restartOnly = Strings(run.GetProperty("writeStatsNotes"))[2];
        var notes = Strings(run.GetProperty("writeStatsWalNotes"));
        const string checkpointNote = "Aurora checkpoint note.";
        const string reason = "Aurora does not implement pg_stat_wal";
        var restartSentence = restartOnly[checkpointNote.Length..].Trim();

        /* Aurora note, restart sentence once, WAL sentence once, in that order. */
        Assert.StartsWith(restartOnly, notes[2], StringComparison.Ordinal);
        Assert.Equal(1, Occurrences(notes[2], restartSentence));
        Assert.Equal(1, Occurrences(notes[2], reason));
        Assert.True(notes[2].IndexOf(reason, StringComparison.Ordinal) > restartOnly.Length, notes[2]);

        /* The buffers sentence stays last: the note is the restart-and-buffers note with the WAL sentence between. */
        Assert.StartsWith(restartOnly, notes[5], StringComparison.Ordinal);
        var buffersSentence = notes[5][restartOnly.Length..];
        Assert.EndsWith(buffersSentence, notes[4], StringComparison.Ordinal);
        Assert.StartsWith(restartOnly, notes[4], StringComparison.Ordinal);
        var between = notes[4][restartOnly.Length..^buffersSentence.Length];
        Assert.Equal(1, Occurrences(between, reason));
    }

    [Fact]
    public void TheCheckpointsAndWalTab_TakesTheWalReasonFromTheReply_NotFromTheTab()
    {
        var notes = Strings(Run().GetProperty("writeStatsWalNotes"));

        /* A reason other than Aurora's is the one printed, up to its first clause, without the detail after it. */
        Assert.Contains("the pg_stat_wal view is missing here", notes[3], StringComparison.Ordinal);
        Assert.DoesNotContain("Aurora", notes[3], StringComparison.Ordinal);
        Assert.DoesNotContain("so nothing is collected", notes[3], StringComparison.Ordinal);
        Assert.DoesNotContain("read the other tool", notes[3], StringComparison.Ordinal);

        /* A not_collected status with no reason still says the WAL tiles are blank. */
        Assert.NotNull(notes[6]);

        /* The below-14 reason (#12416) is cut at its first clause: the major stays, the detail after the comma does not. */
        Assert.Contains("this server runs 12", notes[7], StringComparison.Ordinal);
        Assert.DoesNotContain("cluster-wide", notes[7], StringComparison.Ordinal);
    }

    [Fact]
    public void Admin_PrintsTheEngineInWords_OnTheServersAndServerActionsTabs()
    {
        var run = Run();
        Assert.Equal(new[] { "SQL Server", "PostgreSQL", "PostgreSQL", "other", "—" }, Strings(run.GetProperty("engineWords")));
        Assert.Equal(new[] { "SQL Server", "PostgreSQL" }, Strings(run.GetProperty("serverEngineCells")));
        Assert.Equal(new[] { "SQL Server", "PostgreSQL" }, Strings(run.GetProperty("actionEngineCells")));
    }

    [Fact]
    public void AnIndexBloatRowTheReadSkipped_HasNoBasis()
    {
        Assert.Equal(new[] { "—", "Estimated", "Measured" }, Strings(Run().GetProperty("basisCells")));
    }

    [Fact]
    public void TheAlertSettingsHeadings_CapitalizeEachWord()
    {
        Assert.Equal(
            new[] { "Alert Thresholds", "Long-Running Query Filters", "Health Bands", "Global Alert Filters", "Automated Analysis", "Fleet Sweep Reports", "Daily Health Report" },
            Strings(Run().GetProperty("sectionTitles")));
    }

    [Fact]
    public void TheLongRunningQueryFilter_KeepsTheProcedureName()
    {
        Assert.Equal("Long-running query: exclude sp_server_diagnostics", Run().GetProperty("spServerDiagnosticsLabel").GetString());
    }

    /// <summary>#12805: a row names its group only where the heading does not, and a blank report zone or title says what applies.</summary>
    [Fact]
    public void ASettingRow_NamesItsGroupOnlyWhereTheHeadingDoesNot()
    {
        Assert.Equal(
            new[]
            {
                "Deadlocks: enabled = yes", "Exclude change data capture (CDC) = yes", "Deadlocks warn at (per hour) = 1",
                "Enabled = no", "Time zone = Service host's time zone", "Title = Daily Health Report",
            },
            Strings(Run().GetProperty("settingRows")));
    }

    [Fact]
    public void TheNotifySeverity_CarriesTheWordTheFindingsPageGivesTheScore()
    {
        var run = Run();
        Assert.Equal(new[] { "Critical (1.5)", "Warning (0.75)", "Info (0.2)", "Critical (1.5)", "—" }, Strings(run.GetProperty("notifySeverity")));
        Assert.Equal(new[] { "Automated Analysis: lowest severity to notify = Critical (1.5)" }, Strings(run.GetProperty("notifySeverityRow")));
    }

    /// <summary>#13397: the Identity Capacity line shows the counts of the whole scan from the answer's <c>summary</c>, not of the listed rows.</summary>
    [Fact]
    public void TheIdentityCapacityLine_CountsTheWholeScan()
    {
        var lines = Run().GetProperty("identitySummary").EnumerateArray().Select(l => l.GetString()!).ToArray();
        Assert.Equal(2, lines.Length);
        // The "10" is the column threshold the line names.
        Assert.Equal(new[] { "3", "12", "4", "10", "240", "5", "2", "1" }, System.Text.RegularExpressions.Regex.Matches(lines[0], "[0-9]+").Select(m => m.Value));
    }
}
