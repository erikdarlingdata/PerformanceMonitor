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
    /// <summary>
    /// The extensions Azure Database for PostgreSQL, Amazon RDS for PostgreSQL and Aurora PostgreSQL do not offer. Their
    /// allowed-extension lists omit them and CREATE EXTENSION answers 'is not available' (#12286 Azure, #12271 RDS and Aurora).
    /// </summary>
    public static readonly IReadOnlySet<string> Unoffered = new HashSet<string>(StringComparer.Ordinal)
    {
        "system_stats",
        "pg_stat_kcache",
        "pg_qualstats",
        "pg_wait_sampling",
    };

    /// <summary>The names in <see cref="Unoffered"/> that <paramref name="definition"/> declares it reads, or an empty list.</summary>
    public static List<string> UnofferedBy(ICollectorSchemaInfo? definition) =>
        definition is null
            ? new List<string>()
            : definition.RequiredPgExtensions.Where(r => Unoffered.Contains(r.ExtensionName)).Select(r => r.ExtensionName).ToList();

    /// <summary>
    /// True when <paramref name="definition"/> has no source at all on a managed service. <c>pg_wait_sampling</c> declares its
    /// extension but is not one of these: without the extension it reads the service's own sampler (#3604, #12055).
    /// </summary>
    public static bool HasNoSourceOnManaged(ICollectorSchemaInfo definition) =>
        !string.Equals(definition.Name, PgWaitSamplingCollector.Instance.Name, StringComparison.Ordinal)
        && UnofferedBy(definition).Count > 0;

    /// <summary>True for an Aurora, Azure or Amazon RDS PostgreSQL target.</summary>
    public static bool IsManaged(CollectorTargetInfo target) => target.IsAurora || target.IsAzurePostgres || target.IsAwsRds;
}
