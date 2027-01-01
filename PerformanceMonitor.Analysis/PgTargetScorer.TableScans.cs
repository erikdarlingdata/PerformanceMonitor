/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// <c>PG_TABLE_SCANS</c> (#14430): large tables read whole again and again, from the hourly scan counters. Both rate bars are
/// chosen, not measured, so the fact carries <c>threshold_lineage = 0</c>. The tables ride on <see cref="Fact.Ranked"/>.
/// </summary>
public static partial class PgTargetScorer
{
    /// <summary>
    /// Full reads of a table in one hour at which the finding starts (0.5). unmeasured: chosen, not measured. Calibrate against
    /// rows read by scans / live rows per hour over <c>pg_table_bloat_stats</c> for tables of <see cref="SeqScanLargeRelationBytes"/>.
    /// </summary>
    public const double TableScansConcerningPerHour = 12.0;

    /// <summary>Full reads in one hour at which the grade stops rising. unmeasured: chosen, not measured, the same read calibrates it.</summary>
    public const double TableScansTopPerHour = 120.0;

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
    public const string TableScansIndexScansKey = "index_scans";
    public const string TableScansObservedHoursKey = "observed_hours";
    public const string TableScansSamplesKey = "samples";

    private static double ScoreTableScans(Fact fact)
    {
        if (fact.Metadata.GetValueOrDefault(TableScansHeapBytesKey) < SeqScanLargeRelationBytes)
            return 0.0;

        /* unmeasured: both rate bars and both grades above. */
        fact.Metadata["threshold_lineage"] = 0;

        var perHour = fact.Metadata.GetValueOrDefault(TableScansReadsPerHourKey);
        if (perHour < TableScansConcerningPerHour)
            return 0.0;

        var share = Math.Min(1.0, (perHour - TableScansConcerningPerHour) / (TableScansTopPerHour - TableScansConcerningPerHour));
        return TableScansBase + share * (TableScansTop - TableScansBase);
    }

    /// <summary>
    /// Whether the plan finding names the table the counter finding is about. A part the plan finding does not know (a plan
    /// node has no schema or database of its own) does not tell the two apart.
    /// </summary>
    public static bool SeqScanAdvisoryNamesTheTable(Fact advisory, Fact tableScans)
    {
        ArgumentNullException.ThrowIfNull(advisory);
        ArgumentNullException.ThrowIfNull(tableScans);
        if (advisory.Relation is not { } scanned || tableScans.Relation is not { } table)
            return false;

        return string.Equals(scanned.Name, table.Name, StringComparison.Ordinal)
            && (string.IsNullOrEmpty(scanned.Schema) || string.Equals(scanned.Schema, table.Schema, StringComparison.Ordinal))
            && (string.IsNullOrEmpty(advisory.DatabaseName) || string.Equals(advisory.DatabaseName, tableScans.DatabaseName, StringComparison.Ordinal));
    }
}
