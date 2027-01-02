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
/// Stores an Aurora or RDS PostgreSQL target's control-plane events (#12056) into <c>collect.pg_instance_events</c> via
/// <see cref="RdsEventsReader"/>.
/// <para>A run asks from the watermark less a day (<see cref="RdsEventsReader.StartFor"/>, #12119) and skips events
/// already stored by event time, source id and message: the table has no unique key and AWS can publish late or stamp
/// two in one millisecond. An Aurora cluster writer also reads its member instances' events.</para>
/// <para>A refused call raises <see cref="RdsControlPlaneUnavailableException"/> with its authorization flag set, and
/// the worker stores PERMISSIONS naming the IAM action. An endpoint check failure is wrapped the same way.</para>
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
    /// <param name="into">The collector whose table takes the rows: the PostgreSQL one, or its SQL Server twin (#13242).</param>
    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId,
        string storageName,
        string host,
        string? loginConnectionString = null,
        AwsRoleKey? role = null,
        CollectorDefinitionBase<PgInstanceEventsCollector.Row>? into = null,
        RdsStorePhase? store = null,
        CancellationToken cancellationToken = default)
    {
        into ??= PgInstanceEventsCollector.Instance;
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

        store ??= new RdsStorePhase(StoreClock);
        IReadOnlyList<RdsInstanceEvent> events;
        string? cutNote = null;

        try
        {
            using var rds = _rdsClientFactory(parsed.Region, role);

            await _verifier.EnsureAsync(
                rds, parsed, host, serverId, cancellationToken, loginConnectionString, AwsRoleKey.ScopeOf(role));

            var watermark = await store.TimeAsync(() => GetWatermarkAsync(into, serverId, cancellationToken));
            var isCluster = parsed.Kind == RdsEndpointKind.ClusterWriter;

            /* The members are what the ownership check already received, so they cost no AWS call (#12056). */
            IReadOnlyList<string> members = isCluster
                ? (_verifier.ShapeOf(parsed, host, serverId, AwsRoleKey.ScopeOf(role))?.Members ?? []).Select(m => m.MemberId).ToList()
                : [];

            var now = (UtcNow ?? (() => DateTime.UtcNow))();

            /* With nothing stored, the read takes all that AWS keeps: runs before it can have been refused for days (#13242, #13314). */
            var firstLookback = CollectorWatchRules.MaxCatchup(into.Name, azureSqlDatabase: false);

            events = await RdsEventsReader.ReadAsync(rds, isCluster, parsed.Identifier, watermark, now, cancellationToken, members, firstLookback, note => cutNote = CollectorWatchRules.PartReadNote(note));

            if (events.Count > 0)
            {
                var stored = await store.TimeAsync(() => GetStoredKeysAsync(_postgres, into, serverId, RdsEventsReader.StartFor(watermark, now, firstLookback), cancellationToken));
                events = events.Where(e => !stored.Contains((e.EventTimeUtc, e.SourceId, e.Message))).ToList();
            }
        }
        catch (Exception ex) when (AwsRoleAssumeException.Find(ex) is { } assume)
        {
            /* The server's AWS role could not be used: the worker's role arm records it. This runs first, because a credential refresh
               that fails inside an AWS call comes back wrapped as RdsControlPlaneUnavailableException and would read as a missing grant (#12056). */
            throw assume;
        }
        catch (Exception ex) when (ex is RdsEndpointMismatchException or RdsControlPlaneUnavailableException or NpgsqlException or OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            var refused = RdsControlPlaneUnavailableException.IsRefusal(ex);

            /* A refusal is in the run log on every run, so it is no warning here (#13302). */
            if (!refused)
            {
                _logger?.LogWarning(
                    "RDS events unavailable for {Server}: {Message} - event capture is skipped for this target this cycle, every other collector is unaffected.",
                    storageName, RdsControlPlaneUnavailableException.TextOf(ex));
            }

            throw new RdsControlPlaneUnavailableException(
                refused ? ex.Message : RdsControlPlaneUnavailableException.FailureMessage("RDS DescribeEvents", ex), refused, s_endpointCheckActions, ex);
        }

        if (events.Count == 0)
        {
            return RdsIngestOutcome.Read(0) with { StoreMs = store.ElapsedMs, ReadGapNote = cutNote };
        }

        var rows = events
            .Select(e => new PgInstanceEventsCollector.Row(e.EventTimeUtc, e.SourceType, e.SourceId, KindName(e.Kind), e.Categories, e.Message))
            .ToList();

        var written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            into, _postgres, _logger, serverId, storageName, rows, "instance event(s)", "RDS DescribeEvents",
            cancellationToken));

        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs, ReadGapNote = cutNote };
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

    /// <summary>The identity of every stored event of this server from <paramref name="fromUtc"/> on, for the overlap the read repeats.</summary>
    internal static async Task<HashSet<(DateTime EventTimeUtc, string SourceId, string Message)>> GetStoredKeysAsync(
        NpgsqlDataSource postgres, ICollectorSchemaInfo collector, int serverId, DateTime fromUtc, CancellationToken cancellationToken)
    {
        var keys = new HashSet<(DateTime, string, string)>();

        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand(
            $"SELECT event_time, source_id, message FROM collect.{collector.TargetTable} WHERE server_id = $1 AND event_time >= $2", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        /* event_time is a naive UTC timestamp: bound naive, so the compare never goes through the session's TimeZone. */
        command.Parameters.Add(new NpgsqlParameter { Value = DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified), NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            keys.Add((DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), reader.IsDBNull(1) ? string.Empty : reader.GetString(1),
                reader.IsDBNull(2) ? string.Empty : reader.GetString(2)));
        }

        return keys;
    }

    /// <summary>The newest stored event time of this server, or null.</summary>
    private async Task<DateTime?> GetWatermarkAsync(CollectorDefinitionBase<PgInstanceEventsCollector.Row> collector, int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand(
            $"SELECT MAX(event_time) FROM collect.{collector.TargetTable} WHERE server_id = $1", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);

        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is DateTime dt ? DateTime.SpecifyKind(dt, DateTimeKind.Utc) : null;
    }
}
