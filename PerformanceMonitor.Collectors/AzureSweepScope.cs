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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Which databases one Azure SQL DB registration's per-database sweep covers (#2220), shared by both hosts.
/// <para>A registration naming a database covers only that one. One naming none or <c>master</c> is the logical SERVER and
/// enumerates. Otherwise N registrations would each sweep all N and store siblings' rows under their own <c>server_id</c>
/// (#857, #1836).</para>
/// </summary>
public static class AzureSweepScope
{
    /// <summary>
    /// The listed databases without the ones monitored as their own servers, for a collector whose read skips them
    /// (<see cref="ICollectorDefinition{TRow}.SkipsSeparatelyMonitoredDatabases"/>). Returns the list itself when nothing is skipped.
    /// </summary>
    public static List<string> WithoutSeparatelyMonitored(List<string> databases, IReadOnlyCollection<string> separatelyMonitored)
    {
        if (separatelyMonitored.Count == 0)
        {
            return databases;
        }

        var skip = new HashSet<string>(separatelyMonitored, StringComparer.OrdinalIgnoreCase);
        return databases.FindAll(database => !skip.Contains(database));
    }

    /// <summary>
    /// The listed databases without <c>master</c>, for a collector that reads a database-scoped Extended Events session
    /// (<see cref="ICollectorDefinition{TRow}.SkipsMasterDatabase"/>). An Azure SQL Database master cannot host one, so reading
    /// it always counted as a failed database (#6312). Returns the list itself when master is not in it.
    /// </summary>
    public static List<string> WithoutMaster(List<string> databases) =>
        databases.Exists(IsMaster) ? databases.FindAll(database => !IsMaster(database)) : databases;

    /// <summary>True for the Azure SQL Database <c>master</c> (any case).</summary>
    public static bool IsMaster(string database) =>
        string.Equals(database, "master", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The failure a per-database fan-out keeps as its first error (#6312): the first CONNECTION failure when any, else the
    /// first failure, so a firewall outage (40615) is not reported as another database's XE-missing answer.
    /// </summary>
    /// <param name="kept">The error kept so far, or null when nothing has failed yet.</param>
    /// <param name="candidate">The error of the database that just failed.</param>
    /// <param name="errorNumbersOf">Reads the SQL error numbers off an exception. Each app supplies it: no SqlClient here.</param>
    public static Exception PreferConnectionFailure(
        Exception? kept, Exception candidate, Func<Exception, IEnumerable<int>> errorNumbersOf)
    {
        if (kept is null)
        {
            return candidate;
        }

        return !IsConnectionFailure(kept, errorNumbersOf) && IsConnectionFailure(candidate, errorNumbersOf)
            ? candidate
            : kept;
    }

    private static bool IsConnectionFailure(Exception ex, Func<Exception, IEnumerable<int>> errorNumbersOf) =>
        errorNumbersOf(ex).Any(SqlErrorClassification.IsConnectionFailure);

    /// <summary>
    /// The single database this registration names, or an EMPTY list when it names none. Empty means the registration is of the
    /// logical server and the caller must enumerate. <c>master</c> counts as naming none: a connection string with no
    /// <c>Initial Catalog</c> lands there on Azure SQL DB.
    /// </summary>
    public static List<string> OwnDatabaseOrEmpty(string? initialCatalog)
    {
        if (string.IsNullOrEmpty(initialCatalog)
            || string.Equals(initialCatalog, "master", StringComparison.OrdinalIgnoreCase))
        {
            return new List<string>();
        }

        return new List<string> { initialCatalog };
    }

    /// <summary>
    /// True for an Azure SQL Database registration of the logical SERVER (no catalog, or <c>master</c>), the shape
    /// <see cref="OwnDatabaseOrEmpty"/> answers with an empty list. The deadlocks collector's ring-buffer loss accounting (#8146)
    /// is skipped for these in Lite and Darling alike: the <c>master</c> item reads Azure's file-backed telemetry blob, so an
    /// eviction there is not a lost deadlock (#2641). False for every non-Azure target.
    /// </summary>
    public static bool IsLogicalServerRegistration(CollectorTargetInfo target, string? initialCatalog) =>
        target.IsAzureSqlDb && OwnDatabaseOrEmpty(initialCatalog).Count == 0;
}
