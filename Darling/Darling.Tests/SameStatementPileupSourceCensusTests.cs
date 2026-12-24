/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitor.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3467: the same-statement-pileup finding's statement identity, the latest-batch carve-out both SKUs' finding
/// stores share, and the order of the dedup stamp after the durable write.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class SameStatementPileupSourceCensusTests
{
    /// <summary>
    /// The statement identity — the fingerprint's seed, and therefore the folding key across episodes
    /// — is the DMV's own <c>query_hash</c> off the snapshot row, with a text surrogate. Pinned
    /// structurally because this is the single field a well-meaning change would most plausibly
    /// "improve" by resolving through Query Store, which would move the finding's identity onto the
    /// dependency the whole rung exists to avoid.
    /// </summary>
    [Fact]
    public void TheStatementIdentity_ComesFromTheSnapshotRow()
    {
        var row = new SameStatementPileupDetector.SnapshotRow(
            CollectionTime: new DateTime(2026, 9, 15, 20, 10, 31, DateTimeKind.Utc),
            SessionId: 649,
            QueryHash: "0xABCDEF0123456789",
            QueryText: "select 1",
            DatabaseName: "db",
            Status: "running",
            WaitType: "PAGEIOLATCH_SH",
            WaitTimeMs: 5,
            ElapsedMs: 29_124,
            CpuTimeMs: 1_351,
            LogicalReads: 287_049,
            PhysicalReads: 29_505,
            PreviewText: "select 1");

        Assert.Equal("0xabcdef0123456789", SameStatementPileupDetector.StatementIdentity(row));

        /* The fingerprint is a pure function of (server, database, statement identity) — no store
           read, no plan id, nothing a disabled Query Store could withhold. */
        var fingerprint = SameStatementPileupDetector.ComputeIncidentId("srv", "db", "0xabcdef0123456789");
        Assert.Equal(fingerprint, SameStatementPileupDetector.ComputeIncidentId("srv", "db", "0xabcdef0123456789"));
        Assert.Equal(16, fingerprint.Length);
    }

    /// <summary>
    /// The latest-batch carve-out is the SAME shape in both finding stores (#3467's read-side
    /// change). Both must keep pileup rows from DEFINING the newest batch — #2448's contract is that
    /// the MAX(analysis_time) set is one complete analysis pass, and a per-sweep row claiming it
    /// would make a server read healthier mid-incident — and both must overlay the rows newer than
    /// it. Pinned as a pair because the two SQL texts are maintained separately, which is exactly
    /// the divergence the Lite/Darling twins have historically accumulated.
    /// </summary>
    [Fact]
    public void BothFindingStores_CarveThePileupRowsOutOfTheLatestBatch_Identically()
    {
        /* The exclusion (a pileup row cannot BE the batch) and the overlay (it is visible while
           newer than the batch), in the fragments that carry both. */
        const string exclusion =
            "SELECT MAX(analysis_time) FROM analysis_findings WHERE server_id = $1 AND root_fact_key <> 'SAME_STATEMENT_PILEUP'";
        const string overlay = "root_fact_key = 'SAME_STATEMENT_PILEUP' AND analysis_time > COALESCE((";

        foreach (var file in new[]
        {
            "Darling/PerformanceMonitor.Darling.Analysis/PgFindingStore.cs",
            "Lite/Analysis/FindingStore.cs",
        })
        {
            var sql = Normalize(Read(file));

            Assert.Contains(exclusion, sql, StringComparison.Ordinal);
            Assert.Contains(overlay, sql, StringComparison.Ordinal);
            Assert.Contains("TIMESTAMP '1970-01-01'", sql, StringComparison.Ordinal);
        }

        /* And the key they carve on is the detector's constant, not a drifting copy. */
        Assert.Equal("SAME_STATEMENT_PILEUP", SameStatementPileupDetector.RootFactKey);
    }

    /// <summary>
    /// #3467's follow-up review: the per-instant dedup stamp — the one piece of cross-sweep state —
    /// advances only after the instant's outcome is durable, in BOTH call sites. Not a Query Store
    /// question, but the same two files and the same from-source discipline: stamped before
    /// InsertFindingsAsync, a transient store fault marks a firing instant "done" and loses its
    /// finding for good if the episode clears before the next collector write. The safe ordering is
    /// re-derivable by construction — occurrence folding absorbs a re-persist, the incident-keyed
    /// cooldown absorbs a re-notify — so nothing downstream needs the early stamp, and this pin keeps
    /// a refactor from quietly restoring it.
    /// </summary>
    [Fact]
    public void TheDedupStamp_AdvancesOnlyAfterTheInstantsOutcomeIsDurable()
    {
        foreach (var (file, stamp) in new (string File, string Stamp)[]
        {
            ("Darling/PerformanceMonitor.Darling.Service/DarlingWorker.cs",
                "server.LastPileupSnapshotEvaluated = latest"),
            ("Lite/Services/CollectionBackgroundService.cs",
                "_lastPileupSnapshotEvaluated[serverId] = latest"),
        })
        {
            var lines = CSharpSourceWalker.StripCommentsAndStrings(Read(file)).Replace("\r\n", "\n").Split('\n');

            var evaluateAt = Array.FindIndex(lines,
                l => l.Contains("SameStatementPileupDetector.Evaluate(", StringComparison.Ordinal));
            Assert.True(evaluateAt >= 0, $"#3467: {file} evaluates the detector");

            var insertAt = Array.FindIndex(lines, evaluateAt,
                l => l.Contains("InsertFindingsAsync(", StringComparison.Ordinal));
            Assert.True(insertAt > evaluateAt, $"#3467: {file} persists the pileup findings after evaluating");

            var stampLines = Enumerable.Range(0, lines.Length)
                .Where(i => lines[i].Contains(stamp, StringComparison.Ordinal))
                .ToList();

            Assert.True(stampLines.Count > 0, $"#3467: {file} still stamps the evaluated instant");
            Assert.True(stampLines.Min() > evaluateAt,
                $"#3467: {file} advances the pileup dedup stamp BEFORE the detector's verdict exists — the "
                + "stamp must record an outcome (clean, muted, or persisted), not an attempt.");
            Assert.True(stampLines.Max() > insertAt,
                $"#3467: {file} no longer stamps after a successful InsertFindingsAsync — a transient persist "
                + "fault would permanently lose the instant's finding if the episode clears before the next "
                + "collector write. Folding absorbs the re-persist and the cooldown the re-notify, so the "
                + "stamp belongs after the persist.");
        }
    }

    /* ---------------- helpers ---------------- */

    /// <summary>Whitespace-collapsed source, so a SQL fragment compares the same across the two
    /// stores' independent formatting.</summary>
    private static string Normalize(string raw) =>
        Regex.Replace(raw.Replace("\r\n", "\n"), @"\s+", " ");

    private static string Read(string relative) =>
        RepoFile.ReadRepoFile(relative.Split('/'));
}
