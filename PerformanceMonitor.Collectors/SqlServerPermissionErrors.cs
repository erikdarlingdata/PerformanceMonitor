/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The SQL Server error numbers that mean the monitoring login lacks a grant, in one place for both runners and
/// <c>ITargetProvider.Classify</c>.
/// Callers choose what to do, not what counts.
///
/// <para>262 is included (#2512), or a database-scoped DMV denial would be ERROR every cycle.</para>
///
/// <para>Not here: 208 (<see cref="CollectorTargetFault.ObjectMissing"/>, needs install or upgrade) and 1222 (a lock-timeout yield). 297
/// can also mean the XE session is gone, but the worker raises its own exception type for that before
/// classification.</para>
/// </summary>
public static class SqlServerPermissionErrors
{
    /// <summary>
    /// True when <paramref name="sqlErrorNumber"/> is a permission denial rather than a fault.
    /// <para>15247 is CREATE or ALTER EVENT SESSION without ALTER ANY EVENT SESSION (#5378):
    /// https://learn.microsoft.com/sql/relational-databases/errors-events/database-engine-events-and-errors-15000-to-15999
    /// 300 on Azure SQL Database is a service-objective limit (<c>AzureDmvPermissionHint</c>). 8189 is sys.traces without ALTER TRACE
    /// (#1823).</para>
    /// <para>Left out: 1088 (object missing) and 15151 (not found or no permission, so the Darling XE read classifies it by
    /// message).</para>
    /// </summary>
    public static bool IsPermissionDenied(int sqlErrorNumber)
        => sqlErrorNumber is 229 or 262 or 297 or 300 or 916 or 8189 or 15247;
}
