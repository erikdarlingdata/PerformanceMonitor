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
/// Which databases one Azure SQL DB registration's per-database sweep covers (#2220).
///
/// <para><b>The defect this decides.</b> A database-scoped collector on Azure SQL DB used to enumerate
/// <c>master</c> unconditionally and sweep EVERY online database on the logical server, storing all of it
/// under the one <c>server_id</c> of whichever registration ran the sweep. On a logical server holding N
/// separately-registered databases that is N registrations × N databases: N² collection, and every
/// registration's stored history contaminated with its siblings'. The field report is byte-identical
/// deadlock graphs and the same top query appearing under six unrelated identities, which is exactly what
/// reading one database's rows six times looks like.</para>
///
/// <para><b>Why it happened rather than being an oversight.</b> Two parts of the product hold incompatible
/// ideas of what an Azure SQL DB registration IS, and both are deliberate. The enumeration assumes one
/// registration = one LOGICAL SERVER, which is the shape #857 was written for. Identity assumes one
/// registration = one DATABASE: <c>server_id</c> is the hash of <c>host[:database][:RO]</c>, so registering
/// two databases on one server is the supported way to get two identities — and the Azure query_store path
/// (#1836) needs a per-database connection anyway. Nothing reconciled the two, so the second shape silently
/// behaved like the first, N times over.</para>
///
/// <para><b>The rule.</b> A registration that NAMES a database is a registration OF that database, and its
/// sweep covers exactly that one. Only a registration that names none — or names <c>master</c>, which on
/// Azure SQL DB is where a catalog-less connection lands — is a registration of the logical SERVER, and only
/// that one enumerates.</para>
///
/// <para>Shared rather than duplicated per host on purpose: both runners had their own private copy of this
/// predicate, and a scoping rule that disagrees between Lite and Darling is the same class of bug as the one
/// being fixed. One implementation, pinned by both test suites.</para>
/// </summary>
public static class AzureSweepScope
{
    /// <summary>
    /// The listed databases without the ones monitored as their own servers, for a collector whose read skips them
    /// (<see cref="ICollectorDefinition{TRow}.SkipsSeparatelyMonitoredDatabases"/>). Returns the list itself when
    /// there is nothing to skip.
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
    /// The listed databases without <c>master</c>, for a collector whose read is of a database-scoped Extended Events
    /// session (<see cref="ICollectorDefinition{TRow}.SkipsMasterDatabase"/>). An Azure SQL Database master cannot host
    /// such a session, so reading it always answers "XE session is not running" and counted as a failed database on
    /// every sweep (#6312). Returns the list itself when master is not in it.
    /// </summary>
    public static List<string> WithoutMaster(List<string> databases) =>
        databases.Exists(IsMaster) ? databases.FindAll(database => !IsMaster(database)) : databases;

    /// <summary>True for the Azure SQL Database <c>master</c> (any case).</summary>
    public static bool IsMaster(string database) =>
        string.Equals(database, "master", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The failure a per-database fan-out keeps as its first error (#6312): the first CONNECTION failure when any
    /// database failed to connect, otherwise the first failure. The kept error becomes the row's message when every
    /// database failed, and the note's "first error" when some did, so a firewall outage (40615 on every user
    /// database) must not be reported as the XE-missing answer one other database happened to give first.
    /// </summary>
    /// <param name="kept">The error kept so far, or null when nothing has failed yet.</param>
    /// <param name="candidate">The error of the database that just failed.</param>
    /// <param name="errorNumbersOf">Reads the SQL error numbers off an exception; each app supplies its own, because
    /// this project has no SqlClient.</param>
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
    /// The single database this registration names, or an EMPTY list when it names none.
    ///
    /// <para>Empty is not "no databases" — it means "this registration is of the logical server, so the
    /// caller must enumerate". The two are told apart by the count, which is why this returns a list rather
    /// than a nullable string: the caller's next step is a list either way.</para>
    ///
    /// <para><c>master</c> counts as naming none. A connection string with no <c>Initial Catalog</c> lands in
    /// <c>master</c> on Azure SQL DB, so treating it as a named database would scope every catalog-less
    /// registration to a database that holds none of the user's data.</para>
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
    /// <see cref="OwnDatabaseOrEmpty"/> answers with an empty list. One predicate for both runners, so the deadlocks
    /// collector's ring-buffer loss accounting (#8146) is skipped for the same registrations in Lite and Darling: a
    /// logical-server registration's <c>master</c> item reads Azure's file-backed telemetry blob, which holds every deadlock a
    /// ring buffer can evict (#2641), so an eviction there is not a lost deadlock and a loss note would be false. False for
    /// every non-Azure target.
    /// </summary>
    public static bool IsLogicalServerRegistration(CollectorTargetInfo target, string? initialCatalog) =>
        target.IsAzureSqlDb && OwnDatabaseOrEmpty(initialCatalog).Count == 0;
}
