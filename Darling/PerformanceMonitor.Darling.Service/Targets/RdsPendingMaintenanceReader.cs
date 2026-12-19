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
using System.Threading;
using System.Threading.Tasks;
using Amazon.RDS;
using Amazon.RDS.Model;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>One maintenance action AWS has queued for an instance or cluster (#12056), as <c>DescribePendingMaintenanceActions</c> reports it.</summary>
public sealed record RdsPendingMaintenance(
    string SourceId,
    string Action,
    string Description,
    DateTime? CurrentApplyDateUtc,
    DateTime? AutoAppliedAfterDateUtc,
    string? OptInStatus);

/// <summary>
/// Reads the maintenance actions AWS has queued for one instance or cluster with <c>DescribePendingMaintenanceActions</c> (#12056): a system
/// update or a patch that will restart the instance, with the date it applies and the date after which AWS applies it unasked.
///
/// <para><b>A refused call is reported, not thrown as a failure.</b> <c>rds:DescribePendingMaintenanceActions</c> is its own IAM action, so a role
/// can hold the events grant and lack this one. AWS then answers 403 or an access-denied code, and this reader raises
/// <see cref="RdsControlPlaneUnavailableException"/> with its authorization flag set and the exact action named, which the worker records as
/// a precondition under the cluster collector's own name. Every other fault keeps its own message.</para>
///
/// <para>The filter is <c>db-cluster-id</c> for a cluster writer endpoint and <c>db-instance-id</c> for an instance. The identifier the caller
/// asked for is what the rows carry, not the ARN AWS reports the action under.</para>
/// </summary>
public static class RdsPendingMaintenanceReader
{
    /// <summary>The action <c>DescribePendingMaintenanceActions</c> needs.</summary>
    public const string DescribePendingMaintenanceActionsAction = "rds:DescribePendingMaintenanceActions";

    /// <summary>The pages one read follows. A page holds up to 100 resources, and one cluster or instance queues a handful of actions.</summary>
    internal const int MaxPages = 5;

    private static readonly IReadOnlyList<string> s_requiredActions =
        RdsControlPlaneUnavailableException.Actions(DescribePendingMaintenanceActionsAction);

    /// <summary>The IAM actions this read needs, for the sentence a refusal stores.</summary>
    public static IReadOnlyList<string> RequiredActions => s_requiredActions;

    /// <param name="rds">A client for the target's region and role.</param>
    /// <param name="isCluster">True for an Aurora cluster identifier, false for an instance identifier.</param>
    /// <param name="sourceId">The instance or cluster identifier.</param>
    /// <param name="memberInstanceIds">The instances of an Aurora cluster (#12056). A <c>db-cluster-id</c> filter returns the cluster's own actions only, so each member is asked by <c>db-instance-id</c>.</param>
    public static async Task<IReadOnlyList<RdsPendingMaintenance>> ReadAsync(
        IAmazonRDS rds, bool isCluster, string sourceId, CancellationToken cancellationToken,
        IReadOnlyList<string>? memberInstanceIds = null)
    {
        ArgumentNullException.ThrowIfNull(rds);
        ArgumentException.ThrowIfNullOrEmpty(sourceId);

        var found = new List<RdsPendingMaintenance>();

        var sources = new List<(string Id, bool Cluster)> { (sourceId, isCluster) };

        if (isCluster)
        {
            sources.AddRange((memberInstanceIds ?? []).Where(id => !string.IsNullOrEmpty(id)).Distinct(StringComparer.Ordinal).Select(id => (id, false)));
        }

        try
        {
            foreach (var (id, cluster) in sources)
            {
                string? marker = null;

                for (var page = 0; page < MaxPages; page++)
                {
                    var response = await rds.DescribePendingMaintenanceActionsAsync(
                        new DescribePendingMaintenanceActionsRequest
                        {
                            Filters = [new Filter { Name = cluster ? "db-cluster-id" : "db-instance-id", Values = [id] }],
                            Marker = marker,
                        },
                        cancellationToken);

                    foreach (var resource in response.PendingMaintenanceActions ?? [])
                    {
                        foreach (var detail in resource.PendingMaintenanceActionDetails ?? [])
                        {
                            found.Add(new RdsPendingMaintenance(
                                id,
                                detail.Action ?? string.Empty,
                                detail.Description ?? string.Empty,
                                Utc(detail.CurrentApplyDate),
                                Utc(detail.AutoAppliedAfterDate),
                                detail.OptInStatus));
                        }
                    }

                    marker = response.Marker;

                    if (string.IsNullOrEmpty(marker))
                    {
                        break;
                    }
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var refused = RdsControlPlaneUnavailableException.IsRefusal(ex);

            throw new RdsControlPlaneUnavailableException(
                refused ? ex.Message : $"RDS DescribePendingMaintenanceActions failed: {ex.Message}", refused, s_requiredActions, ex);
        }

        return found.OrderBy(m => m.SourceId, StringComparer.Ordinal).ThenBy(m => m.Action, StringComparer.Ordinal).ToList();
    }

    private static DateTime? Utc(DateTime? value) => value is { } at ? DateTime.SpecifyKind(at, DateTimeKind.Utc) : null;
}
