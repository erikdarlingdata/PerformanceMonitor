/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

public partial class RemoteCollectorService
{
    /// <summary>
    /// Builds the query snapshots SQL with or without live query plan support from the shared <see cref="QuerySnapshotsCollector"/>
    /// templates, so the live snapshot button (ServerTab) and the scheduled collector build identical SQL (#857).
    /// </summary>
    internal static string BuildQuerySnapshotsQuery(bool supportsLiveQueryPlan, bool isAzureSqlDatabase)
        => QuerySnapshotsCollector.BuildSnapshotQuery(supportsLiveQueryPlan, isAzureSqlDatabase);

    /// <summary>
    /// The live snapshot of an Azure SQL Database server: the statement in every database the scheduled run would ask, inside
    /// <paramref name="limit"/> (#13661). <paramref name="readRows"/> gets a database's reader and name.
    /// </summary>
    internal Task<AzureLiveRead.Answer<TRow>> ReadLiveSnapshotPerDatabaseAsync<TRow>(
        ServerConnection server, TimeSpan limit, Func<DbDataReader, string, Task<List<TRow>>> readRows, CancellationToken cancellationToken)
    {
        var plan = new CollectorQuery(BuildQuerySnapshotsQuery(supportsLiveQueryPlan: false, isAzureSqlDatabase: true));
        return AzureLiveRead.ReadAsync(
            token => AzureDatabaseListOverrideForTests is { } listOverride ? listOverride(server, token) : GetAzureDatabaseListAsync(server, token),
            async (database, token) =>
            {
                using var read = await OpenAzureDatabaseReadAsync(server, database, plan, (int)limit.TotalSeconds, token);
                return await readRows(read.Reader, database);
            },
            limit,
            PassBudgetClockForTests,
            cancellationToken);
    }

    /// <summary>
    /// Collects currently running queries via the shared <see cref="QuerySnapshotsCollector"/> definition.
    /// </summary>
    private Task<int> CollectQuerySnapshotsAsync(ServerConnection server, CancellationToken cancellationToken)
        => RunCollectorDefinitionAsync(QuerySnapshotsCollector.Instance, server, cancellationToken);
}
