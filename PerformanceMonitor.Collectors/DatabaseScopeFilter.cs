/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The parameterized per-collector database-scope fragment (#3477), the allow-list twin of <see cref="DatabaseExclusionFilter"/>.
/// Names are <see cref="CollectorParameterType.NVarChar128"/> parameters compared with <c>IN</c>, so they match as excluded names
/// do (SQL Server folds case under default collations, PostgreSQL compares bytes).
/// <para>A non-empty scope means ONLY those databases, so a new one stays out until named. An empty scope gives no clause.</para>
/// </summary>
public static class DatabaseScopeFilter
{
    /// <summary>
    /// The vendor-controlled database names (#1565, #6889): every login can enter <c>rdsadmin</c> on RDS, so a list without this
    /// screen collects Amazon's database. One definition for every default screen, from
    /// <see cref="PerformanceMonitor.Common.VendorControlledDatabase"/> (#11071). A const because const SQL texts splice it, so a
    /// name added to <see cref="PerformanceMonitor.Common.VendorControlledDatabase.Names"/> is added here too.
    /// </summary>
    public const string VendorControlledDatabaseNames =
        "N'" + PerformanceMonitor.Common.VendorControlledDatabase.RdsAdmin + "', N'" + PerformanceMonitor.Common.VendorControlledDatabase.CloudSqlAdmin + "'";

    /// <summary>The screen for a list that keeps its own system-database choice (tempdb, master, msdb) but leaves out the vendor names.</summary>
    public const string VendorControlledDatabaseScreen = "AND   d.name NOT IN (" + VendorControlledDatabaseNames + ")";

    /// <param name="scopeDatabaseNames">The resolved allow-list; null/empty = unscoped (no clause).</param>
    /// <param name="columnExpression">SQL column to filter, e.g. "d.name".</param>
    public static (string Clause, List<CollectorParameter> Parameters) Build(
        IReadOnlyList<string>? scopeDatabaseNames, string columnExpression)
    {
        if (scopeDatabaseNames is null || scopeDatabaseNames.Count == 0)
        {
            return (string.Empty, new List<CollectorParameter>());
        }

        var paramNames = new List<string>(scopeDatabaseNames.Count);
        var parameters = new List<CollectorParameter>(scopeDatabaseNames.Count);
        for (int i = 0; i < scopeDatabaseNames.Count; i++)
        {
            /* @scope_db_N beside the exclusion's @excl_db_N — distinct prefixes so the two fragments
               can ride one statement without a parameter-name collision. */
            string p = $"@scope_db_{i}";
            paramNames.Add(p);
            parameters.Add(new CollectorParameter(p, scopeDatabaseNames[i], CollectorParameterType.NVarChar128));
        }

        return ($"AND {columnExpression} IN ({string.Join(", ", paramNames)})", parameters);
    }

    /// <summary>
    /// The enumeration predicate every fan-out splices: <c>IN (scope) AND NOT IN (excluded)</c> (#3477). A database in both
    /// stays OUT, so <c>excludedDatabases</c> wins.
    /// </summary>
    /// <summary>
    /// The collector whose scope <paramref name="collectorName"/> runs under: itself, except <c>object_inventory</c> and
    /// <c>object_dependencies</c> (#8784) use <c>index_object_stats</c>'s, since <c>get_object_usage</c> reads list and counters
    /// together. A scope set on <c>object_inventory</c> has no effect.
    /// </summary>
    public static string ScopeOwner(string collectorName) =>
        string.Equals(collectorName, "object_inventory", System.StringComparison.OrdinalIgnoreCase)
        || string.Equals(collectorName, "object_dependencies", System.StringComparison.OrdinalIgnoreCase)
            ? "index_object_stats"
            : collectorName;

    public static (string Clause, List<CollectorParameter> Parameters) BuildEnumerationPredicate(
        CollectorContext context, string columnExpression)
    {
        var (scopeClause, parameters) = Build(context.DatabaseScope, columnExpression);
        var (exclusionClause, exclusionParameters) = DatabaseExclusionFilter.Build(context.ExcludedDatabases, columnExpression);

        parameters.AddRange(exclusionParameters);

        var clause = (scopeClause, exclusionClause) switch
        {
            ("", "") => string.Empty,
            ("", _) => exclusionClause,
            (_, "") => scopeClause,
            _ => scopeClause + " " + exclusionClause,
        };

        return (clause, parameters);
    }
}
