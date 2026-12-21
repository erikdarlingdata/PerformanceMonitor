/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The SQL Server error numbers that mean "the monitoring login lacks a grant this collector needs", in ONE place. Both runners
/// and <c>ITargetProvider.Classify</c> ask this rather than carrying their own copy, because separate lists had drifted apart. What
/// each caller DOES with the answer is its own business (collector catches record PERMISSIONS instead of ERROR, failed-jobs reads
/// return an empty list, the XE catch marks the capture unavailable). What counts as a denial is not.
///
/// <para>262 (#2512): "%ls permission denied in database '%.*ls'" is what a database-scoped DMV read raises when the login lacks
/// the permission IN that database (#2150: "VIEW DATABASE PERFORMANCE STATE ... 'tempdb'" on an Azure SQL Database elastic pool).
/// Unclassified it was ERROR every cycle, which pollutes collection health with an operator-actionable state.</para>
///
/// <para>Not here: 208 (invalid object name) is <see cref="CollectorTargetFault.ObjectMissing"/> because the remedy is install or
/// upgrade, and 1222 is a lock-timeout yield. 297 is here although it can ALSO mean "the Extended Events session is gone": the
/// worker raises its own exception type for that before any classification runs.</para>
/// </summary>
public static class SqlServerPermissionErrors
{
    /// <summary>
    /// True when <paramref name="sqlErrorNumber"/> is a permission denial rather than a fault.
    /// <list type="bullet">
    /// <item>229: EXECUTE/SELECT permission denied on an object.</item>
    /// <item>262: permission denied IN a database (the #2150/#2512 tempdb DMV case).</item>
    /// <item>297: the user does not have permission to perform this action.</item>
    /// <item>15247: what CREATE or ALTER EVENT SESSION raises for a login without ALTER ANY EVENT SESSION (#5378):
    /// https://learn.microsoft.com/sql/relational-databases/errors-events/database-engine-events-and-errors-15000-to-15999
    /// Left out: 1088 (object missing, not a denial) and 15151 (cannot find the object OR no permission, ambiguous, so the Darling
    /// XE read classifies it by message).</item>
    /// <item>300: VIEW SERVER STATE denied. On Azure SQL Database a service-objective limit rather than a missing grant, which is
    /// what <c>AzureDmvPermissionHint</c> says.</item>
    /// <item>916: the principal cannot access the database under the current security context.</item>
    /// <item>8189: sys.traces' own denial (ALTER TRACE missing), a legitimate least-privilege choice (#1823).</item>
    /// </list>
    /// </summary>
    public static bool IsPermissionDenied(int sqlErrorNumber)
        => sqlErrorNumber is 229 or 262 or 297 or 300 or 916 or 8189 or 15247;
}
