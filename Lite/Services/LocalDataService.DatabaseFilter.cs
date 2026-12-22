/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Text;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// The positional DuckDB predicate for the global database filter (#1319): <c>" AND {column} IN ($k, $k+1, ...)"</c>, or <c>""</c>
    /// with empty <paramref name="values"/> when nothing is selected. Bind <paramref name="values"/> as DuckDBParameters IMMEDIATELY AFTER
    /// the fixed parameters. The clause may be spliced into several WHEREs, but add the values only once.
    /// </summary>
    /// <param name="databases">Selected databases, or null/empty for "All".</param>
    /// <param name="column">The database-name column (e.g. "database_name").</param>
    /// <param name="firstParamIndex">1-based index of the first database parameter.</param>
    /// <param name="values">Receives the values to bind, in order.</param>
    internal static string BuildDbInClause(
        IReadOnlyList<string>? databases,
        string column,
        int firstParamIndex,
        out List<object> values)
    {
        values = new List<object>();
        if (databases == null || databases.Count == 0)
        {
            return "";
        }

        var sb = new StringBuilder();
        sb.Append(" AND ").Append(column).Append(" IN (");
        for (int i = 0; i < databases.Count; i++)
        {
            if (i > 0)
            {
                sb.Append(", ");
            }
            sb.Append('$').Append(firstParamIndex + i);
            values.Add(databases[i]);
        }
        sb.Append(')');
        return sb.ToString();
    }

    /// <summary>
    /// #5633: the exclusion twin of <see cref="BuildDbInClause"/>: <c>AND (column IS NULL OR column NOT IN ($k, ...))</c> for the databases a
    /// read must leave out (the dropped ones), or <c>""</c> when there are none. NULL-safe: a row with no database name is not a dropped
    /// database, so it stays. Values bind from <paramref name="firstParamIndex"/> as for <see cref="BuildDbInClause"/>.
    /// </summary>
    internal static string BuildDbExcludeClause(
        IReadOnlyList<string>? excluded,
        string column,
        int firstParamIndex,
        out List<object> values)
    {
        values = new List<object>();
        if (excluded == null || excluded.Count == 0)
        {
            return "";
        }

        var sb = new StringBuilder();
        sb.Append(" AND (").Append(column).Append(" IS NULL OR ").Append(column).Append(" NOT IN (");
        for (int i = 0; i < excluded.Count; i++)
        {
            if (i > 0)
            {
                sb.Append(", ");
            }
            sb.Append('$').Append(firstParamIndex + i);
            values.Add(excluded[i]);
        }

        sb.Append("))");
        return sb.ToString();
    }

    /// <summary>
    /// The aggregate-side form of a <see cref="BuildDbInClause"/> clause (#5414 M1): the same predicate without its leading <c>AND</c>, for a
    /// <c>FILTER (WHERE ...)</c> inside a trend read's per-collection aggregates, or <c>""</c> when there is no filter. It belongs there and not
    /// in the WHERE: a collection where the chosen database had no rows must stay in the bucket as zero work over its real seconds, not vanish
    /// from the denominator and read the rate high.
    /// </summary>
    internal static string DbInPredicate(string dbClause) =>
        dbClause.Length == 0 ? "" : dbClause[" AND ".Length..];

    /// <summary>
    /// <c>SUM(expr)</c>, or with a database filter <c>COALESCE(SUM(expr) FILTER (WHERE predicate), 0)</c> — a
    /// collection the chosen databases had no rows in is zero work, a measurement (#5414 M1).
    /// </summary>
    internal static string FilteredSum(string expr, string dbClause) =>
        dbClause.Length == 0
            ? $"SUM({expr})"
            : $"COALESCE(SUM({expr}) FILTER (WHERE {DbInPredicate(dbClause)}), 0)";
}
