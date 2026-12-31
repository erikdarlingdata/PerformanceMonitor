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

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #12298, #12551: the one rule for "this managed PostgreSQL service does not offer the extension". Dispatch
/// (<see cref="CollectorCatalog.AppliesTo(ICollectorSchemaInfo, CollectorTargetInfo)"/>), the reads
/// (<see cref="CollectorEngineCapability.NotCollectedMessage"/>) and the service's fault sentence all ask here.
/// </summary>
public static class ManagedPostgresExtensions
{
    private static readonly IReadOnlySet<string> s_none = new HashSet<string>(StringComparer.Ordinal);

    /// <summary>The extensions Google Cloud SQL does not offer (#13195). It offers pg_qualstats and pg_wait_sampling.</summary>
    private static readonly IReadOnlySet<string> s_unofferedOnCloudSql = new HashSet<string>(StringComparer.Ordinal)
    {
        "system_stats",
        "pg_stat_kcache",
    };

    /// <summary>
    /// The same for AlloyDB, plus pg_qualstats: CREATE EXTENSION works, but no database flag loads the module at server start,
    /// and without that it sees its own session only (#13213).
    /// </summary>
    private static readonly IReadOnlySet<string> s_unofferedOnAlloyDb = new HashSet<string>(s_unofferedOnCloudSql, StringComparer.Ordinal)
    {
        "pg_qualstats",
    };

    /// <summary>
    /// The extensions Azure Database for PostgreSQL, Amazon RDS for PostgreSQL and Aurora PostgreSQL do not offer. Their
    /// allowed-extension lists omit them and CREATE EXTENSION answers 'is not available' (#12286 Azure, #12271 RDS and Aurora).
    /// </summary>
    private static readonly IReadOnlySet<string> s_unofferedOnAzureAndAws = new HashSet<string>(StringComparer.Ordinal)
    {
        "system_stats",
        "pg_stat_kcache",
        "pg_qualstats",
        "pg_wait_sampling",
    };

    /// <summary>
    /// The extensions the platform does not offer: empty for a self-hosted or an unknown one. RDS for PostgreSQL has the plain
    /// <c>postgres</c> kind, so <paramref name="isAwsRds"/> says it.
    /// </summary>
    public static IReadOnlySet<string> UnofferedOn(string? engineKind, bool isAwsRds) =>
        MonitoredEngineKind.IsAlloyDb(engineKind) ? s_unofferedOnAlloyDb
        : MonitoredEngineKind.IsCloudSqlPostgres(engineKind) ? s_unofferedOnCloudSql
        : MonitoredEngineKind.IsAzurePostgres(engineKind) || MonitoredEngineKind.IsAurora(engineKind)
            || (isAwsRds && MonitoredEngineKind.IsPostgres(engineKind)) ? s_unofferedOnAzureAndAws
        : s_none;

    /// <summary>The names in <see cref="UnofferedOn"/> that <paramref name="definition"/> declares it reads, or an empty list.</summary>
    public static List<string> UnofferedBy(ICollectorSchemaInfo? definition, string? engineKind, bool isAwsRds)
    {
        if (definition is null)
        {
            return new List<string>();
        }

        var unoffered = UnofferedOn(engineKind, isAwsRds);
        return definition.RequiredPgExtensions.Where(r => unoffered.Contains(r.ExtensionName)).Select(r => r.ExtensionName).ToList();
    }

    /// <summary>
    /// True when <paramref name="definition"/> has no source at all on the platform. <c>pg_wait_sampling</c> declares its
    /// extension but is not one of these: without the extension it reads the service's own sampler (#3604, #12055).
    /// </summary>
    public static bool HasNoSourceOn(ICollectorSchemaInfo definition, string? engineKind, bool isAwsRds) =>
        !string.Equals(definition.Name, PgWaitSamplingCollector.Instance.Name, StringComparison.Ordinal)
        && UnofferedBy(definition, engineKind, isAwsRds).Count > 0;
}
