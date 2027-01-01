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
        "do not say whether an index would help: a report that needs every row is right to read the whole table. " +
        "The reads can come from memory, so they cost CPU even when nothing is read from disk. ";

    private const string TableScansFindStatement =
        "To find the statement, look in get_pg_top_queries for one that reads many rows or buffers per call, and run EXPLAIN on it " +
        "to see whether it does a Seq Scan on this table. With auto_explain loaded, Darling captures the slow plans and can name " +
        "the statement itself. ";

    private const string TableScansRemediation =
        "If the statement keeps only a few of the rows it reads, an index on the column it filters by lets it skip the rest. The " +
        "index costs disk space and extra work on every write, so test it first. If the statement needs most of the table, an " +
        "index does not help: run it less often, or read from a summary table instead.";

    private static string TableScansLine =>
        $"{FmtBytes(PgTargetScorer.TableScansConcerningBytesPerHour)} an hour and {Fmt(PgTargetScorer.TableScansMinReadsPerHour)} full reads an hour";

    private static readonly AdviceBlock s_tableScansStatic = new(
        Headline: "A large table is read whole again and again",
        Investigation:
            $"Sequential scans read a table of at least {FmtBytes(PgTargetScorer.SeqScanLargeRelationBytes)} from start to end again and again, at least " +
            $"{TableScansLine}. Full reads are the rows its scans read divided by its live rows, from " +
            "hourly samples. Both bars are chosen, not measured. " + TableScansUnknowns + TableScansFindStatement.TrimEnd(),
        Remediation: TableScansRemediation);

    private static AdviceBlock ComposeTableScans(Fact fact)
    {
        var m = fact.Metadata;
        /* A fact with no reading (a hand-built or older stored one) has nothing to state but the general text. */
        if (string.IsNullOrEmpty(fact.ObjectName) || !m.TryGetValue(PgTargetScorer.TableScansReadsPerHourKey, out var perHour))
            return s_tableScansStatic;

        var db = string.IsNullOrEmpty(fact.DatabaseName) ? string.Empty : $" in {fact.DatabaseName}";
        var heap = m.GetValueOrDefault(PgTargetScorer.TableScansHeapBytesKey);
        var reads = m.GetValueOrDefault(PgTargetScorer.TableScansReadsKey);
        var hours = m.GetValueOrDefault(PgTargetScorer.TableScansObservedHoursKey);

        var bytesPerHour = FmtBytes(m.GetValueOrDefault(PgTargetScorer.TableScansBytesPerHourKey));
        var liveRows = m.GetValueOrDefault(PgTargetScorer.TableScansLiveRowsKey);
        var rowsRead = m.GetValueOrDefault(PgTargetScorer.TableScansRowsReadKey);
        var capped = TableScansAreCapped(m);

        var headline = capped
            ? $"{fact.ObjectName}{db} ({FmtBytes(heap)}) was scanned {FmtReads(reads)} times in {FmtHours(hours)}, {FmtReads(perHour)} times and up to {bytesPerHour} an hour"
            : $"{fact.ObjectName}{db} ({FmtBytes(heap)}) was read whole about {FmtReads(reads)} times in {FmtHours(hours)}, {FmtReads(perHour)} times and {bytesPerHour} an hour";

        var inv = new StringBuilder();
        var samples = Fmt(m.GetValueOrDefault(PgTargetScorer.TableScansSamplesKey));
        inv.Append(capped
            ? $"{FmtReads(reads)} sequential scans ran across {samples} samples and read {Fmt(rowsRead)} rows. The planner's estimate of {Fmt(liveRows)} live rows is too low to tell how much of the table each one read. "
            : $"Sequential scans read about {FmtReads(reads)} times the table's {Fmt(liveRows)} live rows across {samples} samples. ");
        if (m.TryGetValue(PgTargetScorer.TableScansIndexScansKey, out var indexScans) && indexScans > 0)
            inv.Append($"Its indexes were also used {Fmt(indexScans)} times, which does not make these scans cheaper. ");
        inv.Append("The row count is the planner's estimate, and a statistics reset between two samples is counted as no reads. ");

        inv.Append(PgTargetScorer.TableScansOverTheBars(m)
            ? $"A finding needs at least {TableScansLine}, for a table of at least {FmtBytes(PgTargetScorer.SeqScanLargeRelationBytes)}. Both bars are chosen, not measured. "
            : $"A finding needs at least {TableScansLine}, so this is context and not a finding. ");

        var others = fact.Ranked.Skip(1)
            .Where(r => PgTargetScorer.TableScansOverTheBars(r.Figures))
            .Select(r => $"{r.ObjectName}{(string.IsNullOrEmpty(r.DatabaseName) ? string.Empty : $" in {r.DatabaseName}")} ({FmtBytes(r.Figures!.GetValueOrDefault(PgTargetScorer.TableScansHeapBytesKey))}, {FmtReads(r.Figures!.GetValueOrDefault(PgTargetScorer.TableScansReadsPerHourKey))} times and {(TableScansAreCapped(r.Figures!) ? "up to " : string.Empty)}{FmtBytes(r.Value)} an hour)")
            .ToList();
        if (others.Count > 0)
            inv.Append($"{Fmt(m.GetValueOrDefault(PgTargetScorer.TableScansTablesClearingKey))} tables are over both bars. The largest after this one: {string.Join(", ", others)}. ");

        inv.Append(TableScansUnknowns).Append(TableScansFindStatement);

        return new AdviceBlock(headline, inv.ToString().TrimEnd(), TableScansRemediation);
    }

    /// <summary>The read caps the full reads at the scans that ran. Then the figure is a scan count and an upper limit, not a measured share.</summary>
    private static bool TableScansAreCapped(IReadOnlyDictionary<string, double> figures)
    {
        var liveRows = figures.GetValueOrDefault(PgTargetScorer.TableScansLiveRowsKey);
        return liveRows > 0 && figures.GetValueOrDefault(PgTargetScorer.TableScansRowsReadKey) / liveRows > figures.GetValueOrDefault(PgTargetScorer.TableScansReadsKey);
    }

    private static string FmtReads(double value) => value >= 10 ? Fmt(value) : value.ToString("0.#", System.Globalization.CultureInfo.InvariantCulture);
}
