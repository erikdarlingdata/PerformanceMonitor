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
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The optional addresses stored for one server in <c>config_monitored_servers</c>, and the collectors that run only when theirs is set (#12875).
/// A null instance means the addresses were not read, which makes no claim. A null or blank address means none is set.
/// </summary>
public sealed record CollectorAddresses(string? PatroniUrls)
{
    private static readonly (string Label, Func<CollectorAddresses, string?> Value, string[] Collectors)[] s_needs =
    [
        ("Patroni", a => a.PatroniUrls, [DarlingPgPatroniReader.ClusterCollector, DarlingPgPatroniReader.HistoryCollector]),
    ];

    /// <summary>The collectors that a PostgreSQL server with these addresses does not run.</summary>
    public static IEnumerable<string> Missing(string? engineKind, CollectorAddresses? addresses) =>
        addresses is null || !MonitoredEngineKind.IsPostgres(engineKind)
            ? []
            : s_needs.Where(n => string.IsNullOrWhiteSpace(n.Value(addresses))).SelectMany(n => n.Collectors);

    /// <summary>The sentence for a collector that <see cref="Missing"/> names, or null for any other.</summary>
    public static string? MissingMessage(string serverName, string? engineKind, string collectorName, CollectorAddresses? addresses) =>
        Missing(engineKind, addresses).Contains(collectorName, StringComparer.Ordinal)
            ? $"No {s_needs.First(n => n.Collectors.Contains(collectorName, StringComparer.Ordinal)).Label} address is set for {serverName}."
            : null;
}
