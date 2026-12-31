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
/// Stores an Aurora or RDS PostgreSQL target's cluster shape and pending maintenance (#12056). Members come from the
/// ownership check's describe answers (<see cref="RdsEndpointVerifier.ShapeOf"/>), so this ingestor adds no AWS call.
/// <para>A run's rows share one collection time (<see cref="RdsCopyWriter"/>) and the read takes the newest, so departed
/// members disappear. <c>observed_time</c> shows the cached verdict's age.</para>
/// <para>A refused <see cref="RdsPendingMaintenanceReader"/> call is raised after the members are stored. A refused
/// describe is a <see cref="RdsControlPlaneUnavailableException"/>, stored as PERMISSIONS.</para>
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
    /// <param name="into">The collector whose table takes the rows. A SQL Server one (#13242) also stores the status and the availability, asked anew each run.</param>
    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId,
        string storageName,
        string host,
        string? loginConnectionString = null,
        AwsRoleKey? role = null,
        CollectorDefinitionBase<PgInstanceClusterCollector.Row>? into = null,
        RdsStorePhase? store = null,
        CancellationToken cancellationToken = default)
    {
        into ??= PgInstanceClusterCollector.Instance;
        var isSqlServer = into.TargetEngine == CollectorTargetEngine.SqlServer;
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

        store ??= new RdsStorePhase(StoreClock);
        var scope = AwsRoleKey.ScopeOf(role);
        IReadOnlyList<RdsPendingMaintenance> maintenance = [];
        RdsControlPlaneUnavailableException? maintenanceFailure = null;

        try
        {
            using var rds = _rdsClientFactory(parsed.Region, role);

            try
            {
                await _verifier.EnsureAsync(rds, parsed, host, serverId, cancellationToken, loginConnectionString, scope);

                if (isSqlServer)
                {
                    await _verifier.RefreshShapeAsync(rds, parsed, host, serverId, TimeSpan.FromMinutes(5), cancellationToken, scope);
                }
            }
            catch (Exception ex) when (ex is not (RdsEndpointMismatchException or RdsControlPlaneUnavailableException or OperationCanceledException)
                && AwsRoleAssumeException.Find(ex) is null)
            {
                /* The ownership check failed for a reason of its own (a refused describe call, a throttle): its own actions are named. */
                throw new RdsControlPlaneUnavailableException(
                    RdsControlPlaneUnavailableException.TextOf(ex), RdsControlPlaneUnavailableException.IsRefusal(ex), s_endpointCheckActions, ex);
            }

            try
            {
                var isCluster = parsed.Kind == RdsEndpointKind.ClusterWriter;

                /* The members are what the ownership check already received (#12056): a cluster writer endpoint also asks for each instance's own
                   queued maintenance, which a db-cluster-id filter does not return. */
                IReadOnlyList<string> members = isCluster
                    ? (_verifier.ShapeOf(parsed, host, serverId, scope)?.Members ?? []).Select(m => m.MemberId).ToList()
                    : [];

                maintenance = await RdsPendingMaintenanceReader.ReadAsync(rds, isCluster, parsed.Identifier, cancellationToken, members);
            }
            catch (RdsControlPlaneUnavailableException ex) when (AwsRoleAssumeException.Find(ex) is null)
            {
                /* The members are already in hand and cost no call, so a refusal of rds:DescribePendingMaintenanceActions (its own IAM action)
                   does not cost the shape: the members are stored below and the refusal is raised after them, so the worker records PERMISSIONS
                   naming the action under this collector's own name. */
                maintenanceFailure = ex;
            }
        }
        catch (Exception ex) when (AwsRoleAssumeException.Find(ex) is { } assume)
        {
            /* The server's AWS role could not be used: the worker's role arm records it. First, because a credential refresh that fails inside
               an AWS call comes back wrapped as RdsControlPlaneUnavailableException and would read as a missing grant (#12056). */
            throw assume;
        }
        catch (Exception ex) when (ex is RdsEndpointMismatchException or RdsControlPlaneUnavailableException or OperationCanceledException)
        {
            throw;
        }

        var rows = MemberRows(_verifier.ShapeOf(parsed, host, serverId, scope), isSqlServer);
        rows.AddRange(MaintenanceRows(maintenance));

        var written = 0;

        if (rows.Count > 0)
        {
            written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
                into, _postgres, _logger, serverId, storageName, rows,
                "cluster shape and pending maintenance row(s)", "RDS DescribeDBClusters and DescribePendingMaintenanceActions", cancellationToken));
        }

        if (maintenanceFailure is not null)
        {
            /* A refusal is in the run log on every run, so it is no warning here (#13302). */
            if (!maintenanceFailure.IsAuthorizationFailure)
            {
                _logger?.LogWarning(
                    "Pending maintenance unavailable for {Server}: {Message} - the cluster shape was stored, the maintenance list was not read this cycle.",
                    storageName, maintenanceFailure.Message);
            }

            maintenanceFailure.RowsStored = written;
            throw maintenanceFailure;
        }

        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs };
    }

    /// <summary>One <c>maintenance</c> row per queued action, carrying the identifier the read was asked for (the cluster or the member instance) rather than the ARN AWS reports.</summary>
    internal static List<PgInstanceClusterCollector.Row> MaintenanceRows(IEnumerable<RdsPendingMaintenance> actions)
        => actions
            .Select(a => new PgInstanceClusterCollector.Row(
                PgInstanceClusterCollector.MaintenanceKind, a.SourceId, null, null, null,
                a.Action, a.Description, a.CurrentApplyDateUtc, a.AutoAppliedAfterDateUtc, a.OptInStatus))
            .ToList();

    /// <summary>One <c>member</c> row per instance the describe call reported. A target with no shape (the check is off) stores none.</summary>
    internal static List<PgInstanceClusterCollector.Row> MemberRows(RdsEndpointShape? shape, bool withStatus = false)
        => (shape?.Members ?? [])
            .Select(member => new PgInstanceClusterCollector.Row(
                PgInstanceClusterCollector.MemberKind, member.MemberId, member.Role, member.ParameterGroupStatus, shape!.ObservedUtc,
                null, null, null, null, null,
                member.InstanceClass, member.StorageType, member.MinAcu, member.MaxAcu,
                withStatus ? member.Status : null,
                withStatus && member.MultiAz is { } multiAz ? multiAz ? "Multi-AZ" : "Single-AZ" : null))
            .ToList();
}
