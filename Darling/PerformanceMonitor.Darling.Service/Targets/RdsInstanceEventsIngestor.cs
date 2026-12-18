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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Stores the control-plane events of an Aurora or RDS PostgreSQL target (#12056): the watermark read, <see cref="RdsEventsReader"/>
/// and the COPY into <c>collect.pg_instance_events</c>, the third "reach the target a different way" ingest beside the log and
/// Performance Insights ones.
///
/// <para><b>Resumes from the newest stored event.</b> Each run asks only for what is newer than the watermark, and the reader drops
/// what is at or before it, so two runs over the same events store each one once.</para>
///
/// <para><b>A refused call is not a failure.</b> The reader raises <see cref="RdsControlPlaneUnavailableException"/> with its
/// authorization flag set, and the worker stores PERMISSIONS naming the IAM action. A failure of the endpoint check that precedes
/// the read is wrapped the same way, so the worker has one arm.</para>
/// </summary>
public sealed class RdsInstanceEventsIngestor
{
    private static readonly IReadOnlyList<string> s_endpointCheckActions = RdsControlPlaneUnavailableException.Actions(
        RdsEventsReader.DescribeEventsAction, "rds:DescribeDBInstances", "rds:DescribeDBClusters");

    private readonly NpgsqlDataSource _postgres;
    private readonly Func<string, AwsRoleKey?, IAmazonRDS> _rdsClientFactory;
    private readonly ILogger? _logger;
    private readonly RdsEndpointVerifier _verifier;

    /// <summary>The tick source for the store time reported on <see cref="RdsIngestOutcome.StoreMs"/>. Null is the process stopwatch.</summary>
    internal Func<long>? StoreClock { get; init; }

    /// <summary>The clock the read's window ends at. Null is the process clock. A test sets it so a window is a stated time.</summary>
    internal Func<DateTime>? UtcNow { get; init; }

    public RdsInstanceEventsIngestor(
        NpgsqlDataSource postgres,
        Func<string, IAmazonRDS>? rdsClientFactory = null,
        ILogger? logger = null,
        RdsEndpointVerifier? verifier = null,
        AwsRoleCredentialCache? roles = null,
        Func<string, AwsRoleKey?, IAmazonRDS>? roleRdsClientFactory = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _verifier = verifier ?? new RdsEndpointVerifier();
        _rdsClientFactory = roleRdsClientFactory ?? AwsRoleClients.Rds(rdsClientFactory, roles);
        _logger = logger;
    }

    /// <param name="host">The target's connection host. A non-RDS host means the control plane was never asked, and the outcome says so.</param>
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
            /* Same refusal as the log and Performance Insights readers: a round-robin endpoint does not name one instance. */
            throw new InvalidOperationException(
                $"'{host}' is an Aurora {(parsed.Kind == RdsEndpointKind.ClusterReader ? "reader" : "custom")} "
                + "endpoint, which does not resolve to a stable instance. Point the target at the cluster writer endpoint or at a "
                + "specific instance so events belong to a server that can be named.");
        }

        var store = new RdsStorePhase(StoreClock);
        IReadOnlyList<RdsInstanceEvent> events;

        try
        {
            using var rds = _rdsClientFactory(parsed.Region, role);

            await _verifier.EnsureAsync(
                rds, parsed, host, serverId, cancellationToken, loginConnectionString, AwsRoleKey.ScopeOf(role));

            var watermark = await store.TimeAsync(() => GetWatermarkAsync(serverId, cancellationToken));

            events = await RdsEventsReader.ReadAsync(
                rds, parsed.Kind == RdsEndpointKind.ClusterWriter, parsed.Identifier, watermark, (UtcNow ?? (() => DateTime.UtcNow))(),
                cancellationToken);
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
        catch (Exception ex)
        {
            _logger?.LogWarning(
                "RDS events unavailable for {Server}: {Message} - event capture is skipped for this target this cycle, every other collector is unaffected.",
                storageName, ex.Message);

            throw new RdsControlPlaneUnavailableException(
                ex.Message, RdsControlPlaneUnavailableException.IsRefusal(ex), s_endpointCheckActions, ex);
        }

        if (events.Count == 0)
        {
            return RdsIngestOutcome.Read(0) with { StoreMs = store.ElapsedMs };
        }

        var rows = events
            .Select(e => new PgInstanceEventsCollector.Row(e.EventTimeUtc, e.SourceType, e.SourceId, KindName(e.Kind), e.Categories, e.Message))
            .ToList();

        var written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            PgInstanceEventsCollector.Instance, _postgres, _logger, serverId, storageName, rows, "instance event(s)", "RDS DescribeEvents",
            cancellationToken));

        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs };
    }

    /// <summary>The stored spelling of an event kind. Stable text, so a stored row stays readable if the enum is reordered.</summary>
    internal static string KindName(RdsEventKind kind) => kind switch
    {
        RdsEventKind.Failover => "failover",
        RdsEventKind.Restart => "restart",
        RdsEventKind.ParameterChange => "parameter_change",
        RdsEventKind.Maintenance => "maintenance",
        RdsEventKind.LowStorage => "low_storage",
        _ => "other",
    };

    private async Task<DateTime?> GetWatermarkAsync(int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand(
            "SELECT MAX(event_time) FROM collect.pg_instance_events WHERE server_id = $1", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);

        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is DateTime dt ? DateTime.SpecifyKind(dt, DateTimeKind.Utc) : null;
    }
}
