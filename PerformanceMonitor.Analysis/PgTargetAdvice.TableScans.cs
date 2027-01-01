/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Text;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The <c>PG_TABLE_SCANS</c> card (#14430). The counters prove the reads and nothing else, so the card says what it cannot know
/// (the statement, whether an index helps), how to find out, and never writes index DDL.
/// </summary>
public static partial class PgTargetAdvice
{
    private const string TableScansUnknowns =
        "These are the table's own counters, so they prove the reads but not their cause. They do not name the statement, and they " +
        "do not say whether an index would help: a report that needs every row is right to read the whole table. ";

    private const string TableScansFindStatement =
        "To find the statement, look in get_pg_top_queries for one that reads many rows or buffers per call, and run EXPLAIN on it " +
        "to see whether it does a Seq Scan on this table. With auto_explain loaded, Darling captures the slow plans and can name " +
        "the statement itself. ";

    private const string TableScansRemediation =
        "If the statement keeps only a few of the rows it reads, an index on the column it filters by lets it skip the rest. The " +
        "index costs disk space and extra work on every write, so test it first. If the statement needs most of the table, an " +
        "index does not help: run it less often, or read from a summary table instead.";

    private static readonly AdviceBlock s_tableScansStatic = new(
        Headline: "A large table is read whole again and again",
        Investigation:
            $"Sequential scans read a table of at least {FmtBytes(PgTargetScorer.SeqScanLargeRelationBytes)} from start to end at least " +
            $"{Fmt(PgTargetScorer.TableScansConcerningPerHour)} times an hour. Full reads are the rows its scans read divided by its live rows, from " +
            "hourly samples. The line is chosen, not measured. " + TableScansUnknowns + TableScansFindStatement.TrimEnd(),
        Remediation: TableScansRemediation);

    private static AdviceBlock ComposeTableScans(Fact fact, IReadOnlyDictionary<string, Fact> facts)
    {
        var m = fact.Metadata;
        /* A fact with no reading (a hand-built or older stored one) has nothing to state but the general text. */
        if (string.IsNullOrEmpty(fact.ObjectName) || !m.TryGetValue(PgTargetScorer.TableScansReadsPerHourKey, out var perHour))
            return s_tableScansStatic;

        var db = string.IsNullOrEmpty(fact.DatabaseName) ? string.Empty : $" in {fact.DatabaseName}";
        var heap = m.GetValueOrDefault(PgTargetScorer.TableScansHeapBytesKey);
        var reads = m.GetValueOrDefault(PgTargetScorer.TableScansReadsKey);
        var hours = m.GetValueOrDefault(PgTargetScorer.TableScansObservedHoursKey);

        var headline = $"{fact.ObjectName}{db} ({FmtBytes(heap)}) was read whole about {FmtReads(reads)} times in {FmtHours(hours)}, {FmtReads(perHour)} times an hour";

        var inv = new StringBuilder();
        inv.Append($"Sequential scans read about {FmtReads(reads)} times the table's {Fmt(m.GetValueOrDefault(PgTargetScorer.TableScansLiveRowsKey))} live rows across {Fmt(m.GetValueOrDefault(PgTargetScorer.TableScansSamplesKey))} samples. ");
        if (m.TryGetValue(PgTargetScorer.TableScansIndexScansKey, out var indexScans) && indexScans > 0)
            inv.Append($"Its indexes were also used {Fmt(indexScans)} times, which does not make these scans cheaper. ");
        inv.Append("The row count is the planner's estimate, and a statistics reset between two samples is counted as no reads. ");

        inv.Append(perHour >= PgTargetScorer.TableScansConcerningPerHour
            ? $"The line is {Fmt(PgTargetScorer.TableScansConcerningPerHour)} full reads an hour for a table of at least {FmtBytes(PgTargetScorer.SeqScanLargeRelationBytes)}. It is chosen, not measured. "
            : $"That is under the line of {Fmt(PgTargetScorer.TableScansConcerningPerHour)} full reads an hour, so this is context and not a finding. ");

        if (facts.TryGetValue(PgTargetFactKeys.SeqScanAdvisory, out var advisory) && advisory.BaseSeverity > 0
            && PgTargetScorer.SeqScanAdvisoryNamesTheTable(advisory, fact))
            inv.Append("PG_SEQ_SCAN_ADVISORY names the statement that scans this table. Work that finding. ");

        var others = fact.Ranked.Skip(1)
            .Where(r => r.Value >= PgTargetScorer.TableScansConcerningPerHour)
            .Select(r => $"{r.ObjectName}{(string.IsNullOrEmpty(r.DatabaseName) ? string.Empty : $" in {r.DatabaseName}")} ({FmtBytes(r.Figures?.GetValueOrDefault(PgTargetScorer.TableScansHeapBytesKey) ?? 0)}, {FmtReads(r.Value)} times an hour)")
            .ToList();
        if (others.Count > 0)
            inv.Append($"{Fmt(m.GetValueOrDefault(PgTargetScorer.TableScansTablesClearingKey))} tables are over the line, this one and: {string.Join(", ", others)}. ");

        inv.Append(TableScansUnknowns).Append(TableScansFindStatement);

        return new AdviceBlock(headline, inv.ToString().TrimEnd(), TableScansRemediation);
    }

    private static string FmtReads(double value) => value >= 10 ? Fmt(value) : value.ToString("0.#", System.Globalization.CultureInfo.InvariantCulture);
}
