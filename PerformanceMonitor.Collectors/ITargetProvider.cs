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
/// The engine-specific part of executing a collector, one implementation per <see cref="CollectorTargetEngine"/>.
/// It speaks only <see cref="System.Data.Common"/> so this library keeps zero PackageReferences.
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
    /// Names a driver exception in engine-neutral terms. Anything unrecognized is
    /// <see cref="CollectorTargetFault.Unclassified"/>, so it stays loud.
    /// <para><paramref name="yieldsOnLockTimeout"/> is a property of the collector: only a definition that sets a short
    /// lock timeout may treat one as a yield.</para>
    /// </summary>
    CollectorTargetFault Classify(Exception exception, bool yieldsOnLockTimeout);

    /// <summary>
    /// Points <paramref name="connectionString"/> at another database on the same server, changing nothing else.
    /// <para>PostgreSQL has no cross-database query, so switching the catalog is the fan-out shape both engines support.</para>
    /// </summary>
    string WithDatabase(string connectionString, string databaseName);

    /// <summary>The same connection string without the driver's own retry of a failed open (#13722). Unchanged for a driver that has none.</summary>
    string WithoutOpenRetry(string connectionString) => connectionString;

    /// <summary>
    /// The connection string and query that list the fan-out databases: SQL Server reads <c>sys.databases</c> from
    /// <c>master</c>, PostgreSQL reads <c>pg_database</c> from any database.
    /// <para>Failure handling is the runner's: Azure SQL DB falls back to the connected database when master is
    /// inaccessible, but a PostgreSQL login that cannot read <c>pg_database</c> cannot monitor the server.</para>
    /// <para><paramref name="databaseScope"/> is the per-collector allow-list (#3477), applied in the query so names
    /// match under the engine's own comparison. Null or empty is unscoped, and the exclusion still wins.</para>
    /// </summary>
    (string ConnectionString, CollectorQuery Query) BuildDatabaseListPlan(
        string connectionString, IReadOnlyList<string>? excludedDatabases, IReadOnlyList<string>? databaseScope);
}
