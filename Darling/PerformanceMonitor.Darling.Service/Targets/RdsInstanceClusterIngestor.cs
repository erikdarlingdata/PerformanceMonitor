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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Stores the cluster shape and the pending maintenance of an Aurora or RDS PostgreSQL target (#12056): the instances that belong to it,
/// each one's role and its parameter group status, and the maintenance actions AWS has queued. The members are what the endpoint ownership check already received from <c>DescribeDBClusters</c> or
/// <c>DescribeDBInstances</c>, read back with <see cref="RdsEndpointVerifier.ShapeOf"/>, so this makes no new AWS call for them.
///
/// <para><b>A whole snapshot per run.</b> Every row of one run shares the run's collection time (<see cref="RdsCopyWriter"/> stamps it once), and
/// the read takes the newest collection time of the server. A member that left the cluster, or a status that changed, is gone from the
/// next read, which appending only the new rows could not do. Each member row carries <c>observed_time</c>, the time AWS was asked, because the
/// shape is as old as the verifier's cached answer (up to an hour).</para>
///
/// <para><b>Pending maintenance</b> is the one new call: <see cref="RdsPendingMaintenanceReader"/>, written in the same snapshot as
/// <c>maintenance</c> rows. A refusal of its IAM action is raised after the members are stored.</para>
///
/// <para><b>The ownership check precedes it</b>, wrapped as the signals ingestor wraps it: a refused describe call is a
/// <see cref="RdsControlPlaneUnavailableException"/> naming the describe actions, which the worker stores as PERMISSIONS.</para>
/// </summary>
public sealed class RdsInstanceClusterIngestor
{
    private static readonly IReadOnlyList<string> s_endpointCheckActions = RdsControlPlaneUnavailableException.Actions(
        "rds:DescribeDBInstances", "rds:DescribeDBClusters");

    private readonly NpgsqlDataSource _postgres;
    private readonly Func<string, AwsRoleKey?, IAmazonRDS> _rdsClientFactory;
    private readonly ILogger? _logger;
    private readonly RdsEndpointVerifier _verifier;

    /// <summary>The tick source for the store time reported on <see cref="RdsIngestOutcome.StoreMs"/>. Null is the process stopwatch.</summary>
    internal Func<long>? StoreClock { get; init; }

    public RdsInstanceClusterIngestor(
        NpgsqlDataSource postgres,
        Func<string, IAmazonRDS>? rdsClientFactory = null,
        ILogger? logger = null,
        RdsEndpointVerifier? verifier = null,
        AwsRoleCredentialCache? roles = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _verifier = verifier ?? new RdsEndpointVerifier();
        _rdsClientFactory = AwsRoleClients.Rds(rdsClientFactory, roles);
        _logger = logger;
    }

    /// <param name="host">The target's connection host. A non-RDS host means AWS was never asked, and the outcome says so.</param>
    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId,
        string storageName,
        string host,
        string? loginConnectionString = null,
        AwsRoleKey? role = null,
        CancellationToken cancellationToken = default)
    {
        var endpoint = RdsEndpoint.TryParse(host);

        if (endpoint is null)
        {
            return RdsIngestOutcome.NotReached;
        }

        var parsed = endpoint.Value;

        if (parsed.Kind is RdsEndpointKind.ClusterReader or RdsEndpointKind.ClusterCustom)
        {
            /* Same refusal as the events, signals, log and Performance Insights readers: a round-robin endpoint does not name one cluster's shape. */
            throw new InvalidOperationException(
                $"'{host}' is an Aurora {(parsed.Kind == RdsEndpointKind.ClusterReader ? "reader" : "custom")} "
                + "endpoint, which does not resolve to a stable instance. Point the target at the cluster writer endpoint or at a "
                + "specific instance so the cluster shape belongs to a server that can be named.");
        }

        var store = new RdsStorePhase(StoreClock);
        var scope = AwsRoleKey.ScopeOf(role);
        IReadOnlyList<RdsPendingMaintenance> maintenance = [];
        RdsControlPlaneUnavailableException? maintenanceFailure = null;

        try
        {
            using var rds = _rdsClientFactory(parsed.Region, role);

            try
            {
                await _verifier.EnsureAsync(rds, parsed, host, serverId, cancellationToken, loginConnectionString, scope);
            }
            catch (Exception ex) when (ex is not (RdsEndpointMismatchException or RdsControlPlaneUnavailableException or OperationCanceledException)
                && AwsRoleAssumeException.Find(ex) is null)
            {
                /* The ownership check failed for a reason of its own (a refused describe call, a throttle): its own actions are named. */
                throw new RdsControlPlaneUnavailableException(
                    ex.Message, RdsControlPlaneUnavailableException.IsRefusal(ex), s_endpointCheckActions, ex);
            }

            try
            {
                maintenance = await RdsPendingMaintenanceReader.ReadAsync(
                    rds, parsed.Kind == RdsEndpointKind.ClusterWriter, parsed.Identifier, cancellationToken);
            }
            catch (RdsControlPlaneUnavailableException ex)
            {
                /* The members are already in hand and cost no call, so a refusal of rds:DescribePendingMaintenanceActions (its own IAM action)
                   does not cost the shape: the members are stored below and the refusal is raised after them, so the worker records PERMISSIONS
                   naming the action under this collector's own name. */
                maintenanceFailure = ex;
            }
        }
        catch (Exception ex) when (ex is RdsEndpointMismatchException or RdsControlPlaneUnavailableException or OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex) when (AwsRoleAssumeException.Find(ex) is { } assume)
        {
            /* The server's AWS role could not be used: the worker's role arm records it. */
            throw assume;
        }

        var rows = MemberRows(_verifier.ShapeOf(parsed, host, serverId, scope));
        rows.AddRange(MaintenanceRows(parsed.Identifier, maintenance));

        var written = 0;

        if (rows.Count > 0)
        {
            written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
                PgInstanceClusterCollector.Instance, _postgres, _logger, serverId, storageName, rows,
                "cluster shape and pending maintenance row(s)", "RDS DescribeDBClusters and DescribePendingMaintenanceActions", cancellationToken));
        }

        if (maintenanceFailure is not null)
        {
            _logger?.LogWarning(
                "Pending maintenance unavailable for {Server}: {Message} - the cluster shape was stored, the maintenance list was not read this cycle.",
                storageName, maintenanceFailure.Message);

            throw maintenanceFailure;
        }

        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs };
    }

    /// <summary>One <c>maintenance</c> row per queued action, carrying the identifier the read was asked for rather than the ARN AWS reports.</summary>
    internal static List<PgInstanceClusterCollector.Row> MaintenanceRows(string requestedId, IEnumerable<RdsPendingMaintenance> actions)
        => actions
            .Select(a => new PgInstanceClusterCollector.Row(
                PgInstanceClusterCollector.MaintenanceKind, requestedId, null, null, null,
                a.Action, a.Description, a.CurrentApplyDateUtc, a.AutoAppliedAfterDateUtc, a.OptInStatus))
            .ToList();

    /// <summary>One <c>member</c> row per instance the describe call reported. A target with no shape (the check is off) stores none.</summary>
    internal static List<PgInstanceClusterCollector.Row> MemberRows(RdsEndpointShape? shape)
        => (shape?.Members ?? [])
            .Select(member => new PgInstanceClusterCollector.Row(
                PgInstanceClusterCollector.MemberKind, member.MemberId, member.Role, member.ParameterGroupStatus, shape!.ObservedUtc,
                null, null, null, null, null))
            .ToList();
}
