/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>The not-collected sentence for the collectors that read a cloud provider's own service, on Google Cloud SQL and AlloyDB (#13195).</summary>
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
            "pg_cpu_utilization" => "Its CPU and memory figures are in Google Cloud Monitoring",
            "pg_instance_metrics" => "Its storage, I/O and connection figures are in Google Cloud Monitoring",
            "pg_instance_events" => "Its restarts, failovers and changes are in the Google Cloud operations list",
            "pg_instance_cluster" => "Its instances and maintenance are in the Google Cloud console",
            "pg_wait_insights" => "Its statement load and waits are in Google Cloud Query Insights",
            _ => null,
        };

        return where is null
            ? null
            : $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}. {where}, and Darling does not read them there. "
              + $"No grant, extension or collector setting changes that. The collector is {collectorName}.";
    }
}
