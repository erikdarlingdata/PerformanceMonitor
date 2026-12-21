/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The pure half of the #1912 slice repair: which columns form the dedup key, and how each non-key column combines when two slices of
/// one interval collapse into one row.
/// <para>A partial class so <c>tools/SliceRepairRepro</c> can link this file instead of copying it (#2748). It needs nothing but the BCL.
/// Existing callers and tests keep naming <c>QueryStoreSliceRepairService</c>.</para>
/// </summary>
public sealed partial class QueryStoreSliceRepairService
{
    /// <summary>
    /// The dedup key at its FULLEST: the read side's partition plus the two columns every stored row carries. <c>collection_time</c>
    /// makes it the pre-fix signature rather than merely "the same interval", since the collector emits at most one SLICE per interval
    /// per cycle (#1907), so no correctly-collected row can join such a group as a slice.
    /// <para>Copies are not slices (#9352). A batch written twice stores an EXACT COPY of a row, equal in every column but
    /// <c>collection_id</c>. It joins the group but must be dropped, not summed. <see cref="BuildDistinctSliceSource"/> reduces each set
    /// of copies to one row before any sum, which keeps a re-run safe, since summing copies doubled the counts.</para>
    /// </summary>
    private static readonly string[] FullKeyColumns =
    [
        "server_id",
        "database_name",
        "query_id",
        "plan_id",
        "runtime_stats_interval_id",
        "first_execution_time",
        "execution_type_desc",
        "replica_role",
        "collection_time",
    ];

    /// <summary>
    /// The key columns that actually exist in <paramref name="available"/>. Archive files are written per month and the SCHEMA CHANGED
    /// underneath them: <c>runtime_stats_interval_id</c> arrived with #1841 tier 2 and <c>replica_role</c> with #1844/#1872, so an older
    /// file has neither. That is why the archive views read with <c>union_by_name</c>. Naming a missing column fails the rewrite, and
    /// assuming the newest schema would group on a key that is not the era's dedup key and combine rows that are not slices of one interval.
    /// </summary>
    internal static IReadOnlyList<string> KeyColumnsFor(IEnumerable<string> available)
    {
        ArgumentNullException.ThrowIfNull(available);

        var present = new HashSet<string>(available, StringComparer.OrdinalIgnoreCase);
        return FullKeyColumns.Where(present.Contains).ToList();
    }

    /// <summary>
    /// How one column combines, mirroring <c>QueryStoreCollector.BuildPayloadBody</c> and Darling's <c>QueryStoreSliceRepair</c>: the
    /// additive counter sums, every <c>avg_</c> takes the count-WEIGHTED mean, <c>min_</c>/<c>max_</c> take the extreme,
    /// <c>last_execution_time</c> is the interval's span end. Query Store stores an average and a count but never a total, so
    /// <c>avg * count</c> recovers a slice's total, and a plain average would weight a small sliver like a large flush.
    /// </summary>
    internal static string CombineExpression(string column)
    {
        ArgumentNullException.ThrowIfNull(column);

        if (string.Equals(column, "execution_count", StringComparison.OrdinalIgnoreCase))
        {
            return "SUM(execution_count)";
        }

        if (string.Equals(column, "last_execution_time", StringComparison.OrdinalIgnoreCase))
        {
            return "MAX(last_execution_time)";
        }

        if (column.StartsWith("avg_", StringComparison.OrdinalIgnoreCase))
        {
            return $"CAST(SUM(CAST({column} AS DOUBLE) * execution_count) / NULLIF(SUM(execution_count), 0) AS BIGINT)";
        }

        if (column.StartsWith("min_", StringComparison.OrdinalIgnoreCase))
        {
            return $"MIN({column})";
        }

        if (column.StartsWith("max_", StringComparison.OrdinalIgnoreCase))
        {
            return $"MAX({column})";
        }

        /* Attributes of the interval rather than measurements of it — query text, hashes, the forced-plan
           flags. Every slice carries the same value, so ANY_VALUE is correct; DuckDB has it, which is why this
           does not need Postgres' bool_or special case. */
        return $"ANY_VALUE({column})";
    }

    /// <summary>
    /// Whether a column is a MEASUREMENT of the interval, which has to be recombined when two slices merge, as opposed to an ATTRIBUTE,
    /// which every slice of one interval carries identically. Derived from <see cref="CombineExpression"/> instead of a second list,
    /// since <c>ANY_VALUE</c> is the fallback it reaches for a column that is none of those. A parallel list would drift and leave a
    /// measurement uncombined, the #1912 defect.
    /// </summary>
    internal static bool IsMeasurement(string column)
    {
        ArgumentNullException.ThrowIfNull(column);
        return !CombineExpression(column).StartsWith(AnyValuePrefix, StringComparison.Ordinal);
    }

    private const string AnyValuePrefix = "ANY_VALUE(";

    /// <summary>
    /// The columns that tell two rows of one key group apart: the key and every measurement. Rows equal in all of them are copies of one
    /// row (#9352), since attribute columns are identical across the rows of one interval. Attributes are left out because they include
    /// the wide text columns (#2771), and comparing those would put the payload back into the narrow aggregate.
    /// </summary>
    internal static IReadOnlyList<string> DistinctSliceColumns(IReadOnlyList<string> columns, IReadOnlyList<string> key)
    {
        ArgumentNullException.ThrowIfNull(columns);
        ArgumentNullException.ThrowIfNull(key);

        var keySet = new HashSet<string>(key, StringComparer.OrdinalIgnoreCase);
        return columns.Where(c => keySet.Contains(c) || IsMeasurement(c)).ToList();
    }

    /// <summary>
    /// The FROM source of the collapse: one row per DISTINCT slice of each key group (#9352), carrying the lowest row identity of the
    /// copies it stands for (<c>pm_row</c>) and how many rows that was (<c>pm_copies</c>). Rows equal in the key and every measurement
    /// reduce to one before the outer aggregate sums them, so a group of pure copies keeps its <c>execution_count</c> and a mixed group
    /// sums only its distinct slices. <c>SUM(pm_copies)</c> is still the group's row count, which decides whether it has anything to remove.
    /// <paramref name="rowColumn"/> is the source's row identity (<c>rowid</c> against a table, <c>file_row_number</c> against a parquet file).
    /// </summary>
    internal static string BuildDistinctSliceSource(
        IReadOnlyList<string> columns, IReadOnlyList<string> key, string rowColumn, string fromSource)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(rowColumn);
        ArgumentException.ThrowIfNullOrWhiteSpace(fromSource);

        var distinct = string.Join(", ", DistinctSliceColumns(columns, key));
        return $"(SELECT {distinct}, MIN({rowColumn}) AS pm_row, COUNT(*) AS pm_copies FROM {fromSource} GROUP BY {distinct})";
    }

    /// <summary>
    /// The NARROW staging projection (#2771): the key, a surviving row's identity, and the recombined measurements, and no attribute column.
    /// <para>The full projection materializes every column of every collapsed group, and <c>query_plan_text</c> holds full showplan XML. On
    /// a large store that aggregate does not fit in Lite's 1 GB <c>memory_limit</c> and DuckDB raises <c>Out of Memory Error</c> (on
    /// Windows x64 the same pressure fast-fails the process natively, so the catch never ran). Attributes are identical across the slices
    /// of one interval, so they stay on the surviving row and only the numbers move.</para>
    /// <para><paramref name="rowIdentity"/> names the surviving row (<c>MIN(rowid)</c> against a table). Which row survives is arbitrary,
    /// but it must be ONE row that the delete and the update agree on.</para>
    /// </summary>
    internal static string BuildMeasurementProjection(
        IReadOnlyList<string> columns, IReadOnlyList<string> key, string rowIdentity, string keepAlias)
    {
        ArgumentNullException.ThrowIfNull(columns);
        ArgumentNullException.ThrowIfNull(key);
        ArgumentException.ThrowIfNullOrWhiteSpace(rowIdentity);
        ArgumentException.ThrowIfNullOrWhiteSpace(keepAlias);

        var keySet = new HashSet<string>(key, StringComparer.OrdinalIgnoreCase);
        var parts = new List<string>(key.Count + 1);
        parts.AddRange(columns.Where(keySet.Contains));
        parts.Add($"{rowIdentity} AS {keepAlias}");
        parts.AddRange(
            columns.Where(c => !keySet.Contains(c) && IsMeasurement(c))
                   .Select(c => $"{CombineExpression(c)} AS {c}"));
        return string.Join(", ", parts);
    }

    /// <summary>
    /// The <c>SET</c> list that copies the staged measurements back onto the surviving row, with exactly
    /// <see cref="BuildMeasurementProjection"/>'s column set.
    /// </summary>
    internal static string BuildMeasurementAssignments(
        IReadOnlyList<string> columns, IReadOnlyList<string> key, string stagingAlias)
    {
        ArgumentNullException.ThrowIfNull(columns);
        ArgumentNullException.ThrowIfNull(key);
        ArgumentException.ThrowIfNullOrWhiteSpace(stagingAlias);

        var keySet = new HashSet<string>(key, StringComparer.OrdinalIgnoreCase);
        return string.Join(
            ", ",
            columns.Where(c => !keySet.Contains(c) && IsMeasurement(c))
                   .Select(c => $"{c} = {stagingAlias}.{c}"));
    }
}
