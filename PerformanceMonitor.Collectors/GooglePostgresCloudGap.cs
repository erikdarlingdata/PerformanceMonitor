/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>The not-collected sentence for the collectors of a cloud provider's own service that have no Google source, on Google Cloud SQL and AlloyDB (#13195).</summary>
public static class GooglePostgresCloudGap
{
    /// <summary>Where Google keeps what <paramref name="collectorName"/> reads elsewhere, or null for another engine kind or collector.</summary>
    public static string? Message(string serverName, string? engineKind, string collectorName)
    {
        if (!MonitoredEngineKind.IsGooglePostgres(engineKind))
        {
            return null;
        }

        var where = collectorName switch
        {
            "pg_instance_cluster" => "its instances and maintenance from the Google Cloud console",
            "pg_wait_insights" => "its statement load and waits from Google Cloud Query Insights",
            _ => null,
        };

        return where is null
            ? null
            : $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, and Darling does not read {where}. "
              + $"No grant, extension or collector setting changes that. The collector is {collectorName}.";
    }
}
