/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>The Aurora and RDS cost checks as the two FinOps tools answer them.</summary>
internal static class DarlingMcpPgAwsCost
{
    /// <summary>The checks for an AWS PostgreSQL target, or null for every other target (which keeps its own answer).</summary>
    internal static async Task<(PgAwsCostAnswer Answer, decimal Monthly)?> ReadIfAwsAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken)
    {
        var (_, engineKind, _, _) = await DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, cancellationToken);
        if (!MonitoredEngineKind.IsPostgres(engineKind) || MonitoredEngineKind.IsAzurePostgres(engineKind))
        {
            return null;
        }

        /* Whether a postgres target is on RDS is not stored, so a recent run of the RDS-only collector says so. */
        var now = DateTime.UtcNow;
        if (await DarlingEngineCapability.NotCollectedStatusAsync(postgres, serverId, serverName, "pg_instance_metrics", cancellationToken) is not null
            || await DarlingPgRdsOnlyStatus.GapMessageAsync(postgres, serverId, serverName, now, "pg_instance_cluster", cancellationToken) is not null)
        {
            return null;
        }

        var monthly = await FinOpsUtilizationFigures.GetMonthlyCostUsdAsync(postgres, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken);
        var answer = await DarlingPgAwsCostReader.ReadAsync(
            postgres, serverId, MonitoredEngineKind.IsAurora(engineKind), monthly, now,
            await PreconditionAsync(postgres, serverId, serverName, cancellationToken), McpCommandDeadlines.ReadSeconds, cancellationToken);
        return (answer, monthly);
    }

    /// <summary>The message the CPU collector's last run stored (Performance Insights off, a refused call), or null.</summary>
    private static async Task<string?> PreconditionAsync(NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken)
    {
        var status = await DarlingRuntimePrecondition.StatusAsync(postgres, serverId, serverName, "pg_cpu_utilization", cancellationToken);
        if (status is null)
        {
            return null;
        }

        using var document = System.Text.Json.JsonDocument.Parse(status);
        return document.RootElement.TryGetProperty("message", out var message) ? message.GetString() : null;
    }

    internal static object[] Checks(PgAwsCostAnswer answer) => answer.Checks.Select(c => (object)new
    {
        check = c.Check,
        status = c.Status,
        message = c.Message,
        window_days = c.WindowDays,
        coverage_percent = c.CoveragePercent,
    }).ToArray();

    /// <summary>The <c>aws_cost</c> section's status: a check without enough data never reads as empty.</summary>
    internal static string SectionStatus(PgAwsCostAnswer answer) =>
        answer.Recommendations.Count > 0 ? "ok"
        : answer.Checks.Any(c => c.Status is PgAwsCostFigures.Unavailable or PgAwsCostFigures.Precondition) ? "unavailable"
        : answer.Checks.Any(c => c.Status == PgAwsCostFigures.Info) ? "ok"
        : "empty";
}
