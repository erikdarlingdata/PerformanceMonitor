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

namespace PerformanceMonitor.Analysis;

/// <summary>
/// <c>PG_TABLE_SCANS</c> (#14430): large tables read whole again and again, from the hourly scan counters. The bars are
/// chosen, not measured, so the fact carries <c>threshold_lineage = 0</c>. The tables ride on <see cref="Fact.Ranked"/>.
/// </summary>
public static partial class PgTargetScorer
{
    /// <summary>
    /// Bytes an hour (full reads x heap size) at which the finding starts (0.5). unmeasured: chosen, not measured. Calibrate against
    /// rows read by scans / live rows x <c>heap_bytes</c> per hour over <c>pg_table_bloat_stats</c>.
    /// </summary>
    public const double TableScansConcerningBytesPerHour = 20.0 * 1024 * 1024 * 1024;

    /// <summary>Bytes an hour at which the grade stops rising. unmeasured: chosen, not measured, the same read calibrates it.</summary>
    public const double TableScansTopBytesPerHour = 200.0 * 1024 * 1024 * 1024;

    /// <summary>Full reads an hour a table needs as well: a report that reads a large table once or twice is not again and again.
    /// unmeasured: chosen.</summary>
    public const double TableScansMinReadsPerHour = 2.0;

    /// <summary>The grade at the two bars. unmeasured: chosen. The top stays under 0.8, which a shape must not reach alone.</summary>
    public const double TableScansBase = 0.5;
    public const double TableScansTop = 0.65;

    /// <summary>How many tables one fact carries.</summary>
    public const int TableScansCarriedTables = FactRanked.MaxObjects;

    /* Metadata and ranked-figure keys the collector writes and the scorer and advice read. */
    public const string TableScansTablesClearingKey = "tables_clearing";
    public const string TableScansReadsPerHourKey = "full_reads_per_hour";
    public const string TableScansBytesPerHourKey = "scan_bytes_per_hour";
    public const string TableScansReadsKey = "full_reads";
    public const string TableScansHeapBytesKey = "heap_bytes";
    public const string TableScansLiveRowsKey = "live_rows";
    public const string TableScansRowsReadKey = "rows_read";
    public const string TableScansIndexScansKey = "index_scans";
    public const string TableScansObservedHoursKey = "observed_hours";
    public const string TableScansSamplesKey = "samples";

    /// <summary>
    /// Whether a table is over every bar: large, read whole often enough, and enough bytes an hour. Takes the fact's metadata or a
    /// ranked table's figures. The collector's SQL gets the same constants as parameters.
    /// </summary>
    public static bool TableScansOverTheBars(IReadOnlyDictionary<string, double>? figures) =>
        figures is not null
        && figures.GetValueOrDefault(TableScansHeapBytesKey) >= SeqScanLargeRelationBytes
        && figures.GetValueOrDefault(TableScansReadsPerHourKey) >= TableScansMinReadsPerHour
        && figures.GetValueOrDefault(TableScansBytesPerHourKey) >= TableScansConcerningBytesPerHour;

    private static double ScoreTableScans(Fact fact)
    {
        /* unmeasured: every bar and both grades above. */
        fact.Metadata["threshold_lineage"] = 0;

        if (!TableScansOverTheBars(fact.Metadata))
            return 0.0;

        var bytesPerHour = fact.Metadata.GetValueOrDefault(TableScansBytesPerHourKey);
        var share = Math.Min(1.0, (bytesPerHour - TableScansConcerningBytesPerHour) / (TableScansTopBytesPerHour - TableScansConcerningBytesPerHour));
        return TableScansBase + share * (TableScansTop - TableScansBase);
    }

    /// <summary>
    /// The plan finding names the statement behind its table's scans, so when it fires on this fact's table the fact moves to the next
    /// carried table over the bars, and is graded 0 when there is none. The plan finding can fire on a lower pair alone, but its subject
    /// is pair 1, so that pair has to clear. Call it after both facts have their base severity.
    /// </summary>
    internal static void LeaveTheTableToThePlanFinding(Fact tableScans, IEnumerable<Fact> facts)
    {
        var advisory = facts.FirstOrDefault(f => f.Key == PgTargetFactKeys.SeqScanAdvisory && f.BaseSeverity > 0 && SeqScanPairClearsEveryGate(f, 1));
        if (advisory is null || !NamesTheTable(advisory, tableScans.Relation, tableScans.DatabaseName))
            return;

        var left = tableScans.Ranked.Where(r => !NamesTheTable(advisory, r.Relation, r.DatabaseName)).ToList();
        var next = left.FindIndex(r => TableScansOverTheBars(r.Figures));
        if (next < 0)
        {
            tableScans.BaseSeverity = 0;
            return;
        }

        var subject = left[next];
        var removed = tableScans.Ranked.Count(r => TableScansOverTheBars(r.Figures)) - left.Count(r => TableScansOverTheBars(r.Figures));
        tableScans.ObjectName = subject.ObjectName;
        tableScans.DatabaseName = subject.DatabaseName;
        tableScans.Relation = subject.Relation;
        tableScans.Value = subject.Value;
        tableScans.Ranked = left.GetRange(next, left.Count - next);
        tableScans.Metadata[TableScansTablesClearingKey] = tableScans.Metadata.GetValueOrDefault(TableScansTablesClearingKey) - removed;
        /* The one figure a table can lack. */
        tableScans.Metadata.Remove(TableScansIndexScansKey);
        foreach (var (key, value) in subject.Figures!)
            tableScans.Metadata[key] = value;

        tableScans.BaseSeverity = ScoreTableScans(tableScans);
    }

    /// <summary>A part the plan finding does not know (a plan node has no schema or database of its own) does not tell two tables apart.</summary>
    private static bool NamesTheTable(Fact advisory, PgRelationName? table, string? databaseName) =>
        advisory.Relation is { } scanned && table is not null
        && string.Equals(scanned.Name, table.Name, StringComparison.Ordinal)
        && (string.IsNullOrEmpty(scanned.Schema) || string.Equals(scanned.Schema, table.Schema, StringComparison.Ordinal))
        && (string.IsNullOrEmpty(advisory.DatabaseName) || string.Equals(advisory.DatabaseName, databaseName, StringComparison.Ordinal));
}
