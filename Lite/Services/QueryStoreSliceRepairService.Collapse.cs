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
    /// The dedup key at its fullest. <c>collection_time</c> limits a group to one collection cycle, which holds at most one
    /// slice per interval (#1907).
    /// <para>Exact copies (a batch written twice) join the group but must be dropped, not summed, or counts double (#9352):
    /// see <see cref="BuildDistinctSliceSource"/>.</para>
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
    /// The collapse's FROM source: one row per DISTINCT slice of each key group (#9352), so copies are not summed.
    /// <c>pm_row</c> is the copies' lowest <paramref name="rowColumn"/>, <c>pm_copies</c> their number.
    /// <c>SUM(pm_copies)</c> is still the group's row count, which decides whether it has anything to remove.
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
    /// The NARROW staging projection (#2771): key, surviving row's identity and recombined measurements, no attribute column.
    /// <para>Materializing <c>query_plan_text</c> exceeds Lite's DuckDB memory limit on a large store, which on Windows x64
    /// can kill the process. Attributes match across slices, so they stay on the surviving row.</para>
    /// <para>Which row <paramref name="rowIdentity"/> picks is arbitrary, but delete and update must agree on it.</para>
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
