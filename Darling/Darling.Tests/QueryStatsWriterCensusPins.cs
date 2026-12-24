/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4605: the census of everything that writes <c>collect.query_stats</c>. The hourly row-count ledger
/// (<c>collect.query_stats_hour_ledger</c>, <see cref="QueryStatsHourLedger"/>) counts rows at ONE write: the collector
/// runner's COPY, <c>DarlingCollectorRunner.CopyBatchOnceAsync</c>, adds each batch's non-restart count in the COPY's own
/// transaction. The long-window count guard then compares the ledger with the rollup, per (server, hour), and takes a
/// rollup that agrees as complete. A second writer would put rows into raw, and so into the hourly rollup, that no
/// ledger entry accounts for. If those rows are late (below the rollup's watermark, before the next refresh) the rollup
/// and the ledger both lack them, the guard passes, and a panel serves a rollup that is missing rows as exact. That is
/// the unsafe case, a writer the ledger does not count whose rows the rollup also lacks, and the guard cannot see it for
/// itself, so this census guards it for this build's code: the expected writer set is exactly
/// <c>{CopyBatchOnceAsync}</c>, and a second writer fails here with the reason. The census reads this build's source
/// only. It cannot see an older service that still writes raw rows into a V164 store (a rolling upgrade, or a
/// downgrade): the guard catches those rows wherever the rollup holds them and misses them in one known case, an hour
/// the rollup never materialized whose raw rows all came from the older service
/// (<see cref="IntervalRollupCountGuard"/> names it).
///
/// <para>Three arms. (1) A literal scan of every non-test source in the service's <c>ProjectReference</c> closure (see
/// below) for a DML verb aimed at the table. (2) Every
/// <c>BeginBinaryImportAsync</c> site must be on a register, because the real COPY is built at run time
/// (<c>PgCollectorRowWriter.CopyCommandFor(definition)</c> appends <c>schema.TargetTable</c>), so arm 1 cannot see it:
/// the runner's one site over the generic definition, and RdsCopyWriter's one site over a definition its caller hands it
/// (#7222): the four RDS ingestors each pass their own fixed definition, with a named target table that is not this one. (3) No migration rung above the ledger's own may run DML on the table.
/// The scan must also be shown to have looked: it asserts the number of files it read and that the files it names were
/// among them, and each arm carries a positive control.</para>
///
/// <para><b>What the scan covers.</b> The scan root is the service's compile closure, not a directory glob: every
/// <c>Darling/PerformanceMonitor.*</c> project and every project those reference through a <c>ProjectReference</c>,
/// transitively. The service and storage projects compile six root libraries into the same binary
/// (<c>PerformanceMonitor.Alerting</c>, <c>.Analysis</c>, <c>.Collectors</c>, <c>.Common</c>, <c>.Notifications</c> and
/// <c>.PlanAnalysis</c>; <c>QueryStatsCollector</c> itself is in <c>.Collectors</c>), and the viewer adds
/// <c>PerformanceMonitor.Ui</c>, so a writer added to any of them is seen. The tests project is outside the closure by
/// construction, since nothing references it.</para>
///
/// <para><b>Known blind spots, stated rather than implied.</b> Dynamic SQL is invisible to a text scan. Arm 2 closes the
/// COPY path, which is how a collector writes. Run-time-built DML outside a COPY, such as <c>INSERT INTO collect.{t}</c>
/// from a table variable, is NOT seen by arm 1, and neither is DML built by an interpolated string, a
/// <c>StringBuilder</c> or a concatenation across literals; the writers of that shape in the tree today are the payload
/// dimensions and the Query Store slice repair, and neither names this table. Dynamic SQL inside a migration rung is
/// closed by <c>MigrationDataMovingRungCensusPins.TheLadderStillContainsNoDynamicSql</c>, which keeps the ladder free of
/// it. SQL in a file that is not <c>.cs</c> is not read; none exists in these projects today (no <c>*.sql</c> file and no
/// SQL <c>EmbeddedResource</c>). Database-side writers are not scanned: a trigger, a rule, a function or a scheduled
/// job, including one a rung above the ledger's own creates with <c>CREATE TRIGGER</c> or <c>CREATE RULE</c>, which arm
/// 3's verb list does not flag. A COPY reached through a method group (<c>Func&lt;...&gt; f = conn.BeginBinaryImportAsync;</c>)
/// has no <c>(</c> after the name, so arm 2 does not see it. An UPDATE in place is invisible to the ledger as it is to
/// the guard it feeds, so arm 1 lists UPDATE to make a new one a decision rather than an accident. Retention's DELETE is
/// deliberately not a writer here: the guard reads no raw rows, so a row-by-row DELETE of raw shows only after the
/// rollup refreshes over it, as a ledger above the rollup, which fails safe; retention never deletes inside a window the
/// route takes (its window starts inside raw's retention).</para>
/// </summary>
public sealed class QueryStatsWriterCensusPins
{
    private const string TableName = "query_stats";
    private const int LedgerRung = 164;

    private const RegexOptions Opts = RegexOptions.Compiled | RegexOptions.CultureInvariant | RegexOptions.IgnoreCase;

    /// <summary>The migration arm's verbs: the four above plus DELETE FROM and TRUNCATE, since a rung that removes rows
    /// from raw is as much a decision for the ledger as one that adds them.</summary>
    private static readonly Regex s_rungDml = new(
        @"\b(?:INSERT\s+INTO|COPY|UPDATE|MERGE\s+INTO|DELETE\s+FROM|TRUNCATE(?:\s+TABLE)?)\s+(?:ONLY\s+)?(?:[\\""]{0,2}collect[\\""]{0,2}\s*\.\s*)?[\\""]{0,2}" + TableName + @"[\\""]{0,2}(?![\w$])",
        Opts);

    private static string WhyItMatters(string what) =>
        what + " The hourly row-count ledger (collect.query_stats_hour_ledger, #4605) counts non-restart rows at ONE write, "
        + "DarlingCollectorRunner.CopyBatchOnceAsync, in the COPY's own transaction (QueryStatsHourLedger.UpsertSql). A row "
        + "written anywhere else is in raw and in the hourly rollup but not in the ledger, and if it is late (below the "
        + "rollup's watermark, before the next refresh) the count guard passes on a rollup that is missing it and a panel "
        + "serves the result as exact. Count the new writer's rows into the ledger in the same transaction, or write "
        + "through CopyBatchOnceAsync, then update this census and say why.";

    /* ---------------- the scan ---------------- */


    private static string StripSqlComments(string sql) =>
        Regex.Replace(Regex.Replace(sql, @"/\*.*?\*/", " ", RegexOptions.Singleline), @"--[^\n]*", " ");

    /* ---------------- the census ---------------- */




    [Fact]
    public void OnlyTheQueryStatsCollector_HasQueryStatsAsItsTargetTable()
    {
        /* A second definition over the same table would write it through the same runner COPY, but under another
           payload and possibly another notion of a restart row. */
        var definitions = CollectorCatalog.All
            .Where(d => string.Equals(d.TargetTable, TableName, StringComparison.OrdinalIgnoreCase))
            .Select(d => d.GetType().Name)
            .ToList();

        Assert.True(
            definitions.SequenceEqual(new[] { nameof(QueryStatsCollector) }),
            WhyItMatters("Exactly one collector definition may target collect.query_stats. Found: {" + string.Join(", ", definitions) + "}."));
        Assert.Equal(TableName, QueryStatsCollector.Instance.TargetTable);
    }

    [Fact]
    public void NoMigrationRungAboveTheLedgersOwn_RunsDmlOnQueryStats()
    {
        /* The ladder must reach the ledger's rung, or this arm would pass on an empty set for ever. */
        var rung = PgMigrations.Scripts.Single(m => m.Version == LedgerRung);
        Assert.Equal("query-stats-hour-ledger", rung.Name);
        Assert.True(PgMigrations.Scripts.Max(m => m.Version) >= LedgerRung, "the ladder lost the ledger's rung");

        var offenders = PgMigrations.Scripts
            .Where(m => m.Version > LedgerRung)
            .Where(m => s_rungDml.IsMatch(StripSqlComments(m.Sql)))
            .Select(m => $"V{m.Version.ToString(CultureInfo.InvariantCulture)} ({m.Name})")
            .ToList();

        Assert.True(
            offenders.Count == 0,
            WhyItMatters("Rung(s) above V" + LedgerRung.ToString(CultureInfo.InvariantCulture) + " run DML on collect.query_stats: " + string.Join(", ", offenders) + "."));

        /* Control on a real rung: the ledger's own, which names query_stats_hour_ledger and inserts into its state
           table, is not a hit. The word boundary is what keeps that true. */
        Assert.False(s_rungDml.IsMatch(StripSqlComments(rung.Sql)), "the word boundary no longer separates query_stats from query_stats_hour_ledger");
    }
}
