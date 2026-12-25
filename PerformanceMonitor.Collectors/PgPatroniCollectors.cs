/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// A Patroni cluster and its members (#12875), read from Patroni's REST API, so <see cref="BuildQuery"/> and
/// <see cref="ReadAsync"/> never run. Each run writes one <c>cluster</c> row and one row per member at one collection time.
/// </summary>
public sealed class PgPatroniClusterCollector : PostgresCollectorDefinitionBase<PgPatroniClusterCollector.Row>
{
    public const string ClusterKind = "cluster";

    public const string MemberKind = "member";

    public static PgPatroniClusterCollector Instance { get; } = new();

    private PgPatroniClusterCollector()
    {
    }

    public readonly record struct Row(
        string? Scope,
        string? SystemIdentifier,
        string RowKind,
        string? PatroniVersion,
        bool? Paused,
        string? MemberName = null,
        string? Role = null,
        string? State = null,
        long? Timeline = null,
        long? LagBytes = null,
        long? ReceiveLagBytes = null,
        long? ReplayLagBytes = null);

    public override string Name => "pg_patroni_cluster";

    public override string TargetTable => "pg_patroni_cluster";

    public override string? WatermarkColumn => null;

    /* A row per member per minute with a time index, and a hypertable would move the refresh grid. */
    public override bool StaysPlainTable => true;

    public override bool IsDarlingOnly => true;

    public override bool AppliesTo(CollectorTargetInfo target) => PatroniApplies(target);

    internal static bool PatroniApplies(CollectorTargetInfo target) =>
        !target.IsAurora && !target.IsAwsRds && !target.IsAzurePostgres && !target.IsGooglePostgres && !string.IsNullOrWhiteSpace(target.PatroniUrls);

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("scope", CollectorColumnType.Varchar),
        new CollectorColumn("system_identifier", CollectorColumnType.Varchar),
        new CollectorColumn("row_kind", CollectorColumnType.Varchar),
        new CollectorColumn("patroni_version", CollectorColumnType.Varchar),
        new CollectorColumn("paused", CollectorColumnType.Boolean),
        new CollectorColumn("member_name", CollectorColumnType.Varchar),
        new CollectorColumn("role", CollectorColumnType.Varchar),
        new CollectorColumn("state", CollectorColumnType.Varchar),
        new CollectorColumn("timeline", CollectorColumnType.BigInt),
        new CollectorColumn("lag_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("receive_lag_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("replay_lag_bytes", CollectorColumnType.BigInt),
    };

    public override CollectorQuery BuildQuery(CollectorContext context) =>
        throw new NotSupportedException($"{Name} has no SQL route. It is read from the Patroni REST API.");

    public override ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken) =>
        throw new NotSupportedException($"{Name} has no SQL route. See {nameof(BuildQuery)}.");

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.Scope)
            .Value(row.SystemIdentifier)
            .Value(row.RowKind)
            .Value(row.PatroniVersion)
            .Value(row.Paused)
            .Value(row.MemberName)
            .Value(row.Role)
            .Value(row.State)
            .Value(row.Timeline)
            .Value(row.LagBytes)
            .Value(row.ReceiveLagBytes)
            .Value(row.ReplayLagBytes);
    }
}

/// <summary>
/// The timeline history of a Patroni cluster (#12875), one row per ended timeline. Only rows whose
/// (system identifier, timeline, LSN) is not stored for the server are written.
/// </summary>
public sealed class PgPatroniHistoryCollector : PostgresCollectorDefinitionBase<PgPatroniHistoryCollector.Row>
{
    public static PgPatroniHistoryCollector Instance { get; } = new();

    private PgPatroniHistoryCollector()
    {
    }

    public readonly record struct Row(
        string? Scope,
        string SystemIdentifier,
        long Timeline,
        long Lsn,
        string? Reason,
        DateTime? EventTime,
        string? NewLeader);

    public override string Name => "pg_patroni_history";

    public override string TargetTable => "pg_patroni_history";

    public override string? WatermarkColumn => null;

    public override bool StaysPlainTable => true;

    public override bool IsDarlingOnly => true;

    public override bool AppliesTo(CollectorTargetInfo target) => PgPatroniClusterCollector.PatroniApplies(target);

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("scope", CollectorColumnType.Varchar),
        new CollectorColumn("system_identifier", CollectorColumnType.Varchar),
        new CollectorColumn("timeline", CollectorColumnType.BigInt),
        new CollectorColumn("lsn", CollectorColumnType.BigInt),
        new CollectorColumn("reason", CollectorColumnType.Varchar),
        new CollectorColumn("event_time", CollectorColumnType.Timestamp),
        new CollectorColumn("new_leader", CollectorColumnType.Varchar),
    };

    public override CollectorQuery BuildQuery(CollectorContext context) =>
        throw new NotSupportedException($"{Name} has no SQL route. It is read from the Patroni REST API.");

    public override ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken) =>
        throw new NotSupportedException($"{Name} has no SQL route. See {nameof(BuildQuery)}.");

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.Scope)
            .Value(row.SystemIdentifier)
            .Value(row.Timeline)
            .Value(row.Lsn)
            .Value(row.Reason)
            .Value(row.EventTime is { } at ? DateTime.SpecifyKind(at, DateTimeKind.Unspecified) : (DateTime?)null)
            .Value(row.NewLeader);
    }
}
