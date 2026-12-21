/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Everything engine-specific about executing a collector: opening a connection, building a command with the
/// collector's parameters, and naming a driver exception. One implementation per <see cref="CollectorTargetEngine"/>.
/// <para>It lives in the dependency-free collector library and speaks only <see cref="System.Data.Common"/>, so that
/// library keeps zero PackageReferences. The implementations live where the drivers are (the Darling service
/// references both Microsoft.Data.SqlClient and Npgsql).</para>
/// </summary>
public interface ITargetProvider
{
    /// <summary>Which engine this provider talks to.</summary>
    CollectorTargetEngine Engine { get; }

    /// <summary>
    /// Opens nothing — just constructs the connection. The caller owns it and is responsible for
    /// <c>OpenAsync</c> and disposal, matching how the runner already works.
    /// </summary>
    DbConnection CreateConnection(string connectionString);

    /// <summary>
    /// Builds a command for one collector query, mapping each <see cref="CollectorParameter"/> to the provider's own
    /// parameter type. A provider must throw on a parameter type it cannot map, because a wrong type is a wrong result set.
    /// </summary>
    DbCommand CreateCommand(CollectorQuery query, DbConnection connection, int commandTimeoutSeconds);

    /// <summary>
    /// Names a driver exception in engine-neutral terms. Returns <see cref="CollectorTargetFault.Unclassified"/> for
    /// anything not recognized, so an unexpected failure stays loud.
    /// <para><paramref name="yieldsOnLockTimeout"/> is passed in because whether a lock timeout is a yield or an error is
    /// a property of the collector, not the engine: only a definition that sets a short lock timeout may treat one as a
    /// yield.</para>
    /// </summary>
    CollectorTargetFault Classify(Exception exception, bool yieldsOnLockTimeout);

    /// <summary>
    /// Rewrites <paramref name="connectionString"/> to point at a different database on the same server, leaving every
    /// other setting alone.
    /// <para>PostgreSQL has no cross-database query and a connection is bound to one database, so switching the
    /// connection's catalog is the one fan-out shape both engines support. SQL Server could also prefix the query
    /// (<c>EXECUTE [db].sys.sp_executesql</c>).</para>
    /// </summary>
    string WithDatabase(string connectionString, string databaseName);

    /// <summary>
    /// Where to ask for the fan-out database list, and what to ask: the connection string the enumeration runs on plus
    /// the query, coupled because SQL Server reads <c>sys.databases</c> from <c>master</c> while PostgreSQL reads the shared
    /// catalog <c>pg_database</c> from whichever database is connected.
    /// <para>What to do when enumeration fails stays with the runner: on Azure SQL DB an inaccessible master has a
    /// fallback (the one connected database), but on PostgreSQL a login that cannot read <c>pg_database</c> cannot monitor
    /// the server at all.</para>
    /// <para><paramref name="databaseScope"/> is the per-collector allow-list (#3477), applied inside the enumeration
    /// query beside the exclusion so both match names under the engine's own comparison, never client-side. Null or empty
    /// is unscoped, and the exclusion still wins (scoped-in AND NOT excluded).</para>
    /// </summary>
    (string ConnectionString, CollectorQuery Query) BuildDatabaseListPlan(
        string connectionString, IReadOnlyList<string>? excludedDatabases, IReadOnlyList<string>? databaseScope);
}
