/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Control-plane events of an Aurora, RDS or Azure flexible PostgreSQL server: failover, restart, parameter change, maintenance, low storage
/// (#12056). Twins: a SQL Server target's service starts and Availability Group failovers.
/// <para>There is no SQL, as a connection cannot see a failover or restart: the source is RDS <c>DescribeEvents</c>, under the
/// log and Performance Insights readers' role, or the Azure Activity Log. The worker dispatches to
/// <c>DarlingCollectorRunner.IngestPgInstanceEventsAsync</c>, so <see cref="BuildQuery"/> and <see cref="ReadAsync"/> never run.
/// They satisfy the interface and let <see cref="PgSchemaGenerator"/> emit the table.</para>
/// <para>Stock PostgreSQL has no control plane, so <see cref="AppliesTo"/> is false there and the read reports not collected,
/// never an empty timeline. One row per event, watermarked by the newest <c>event_time</c>.</para>
/// </summary>
public sealed class PgInstanceEventsCollector : PostgresCollectorDefinitionBase<PgInstanceEventsCollector.Row>
{
    public static PgInstanceEventsCollector Instance { get; } = new();

    private PgInstanceEventsCollector()
    {
    }

    /// <param name="EventTime">The time the cloud provider stamped the event, UTC.</param>
    /// <param name="SourceType">The source type, <c>db-instance</c> or <c>db-cluster</c> on AWS and <c>flexible-server</c> or <c>horizondb-cluster</c> on Azure,
    /// <c>cloudsql-instance</c>, <c>alloydb-instance</c> or <c>alloydb-cluster</c> on Google.</param>
    /// <param name="SourceId">The instance or cluster identifier the event belongs to.</param>
    /// <param name="EventKind">failover, restart, parameter_change, maintenance, low_storage or other.</param>
    /// <param name="Categories">AWS's own category names, comma separated, or the Azure operation.</param>
    /// <param name="Message">AWS's event text, or this service's own sentence for an Azure operation.</param>
    public readonly record struct Row(
        System.DateTime EventTime,
        string SourceType,
        string SourceId,
        string EventKind,
        string Categories,
        string Message);

    /// <summary>The closed vocabulary of <c>event_kind</c>, which the read validates a filter against. The ingestor writes these names.</summary>
    public static readonly IReadOnlyList<string> Kinds = new[]
    {
        "failover", "restart", "parameter_change", "maintenance", "low_storage", "other",
    };

    public override string Name => "pg_instance_events";

    public override string TargetTable => "pg_instance_events";

    public override string? WatermarkColumn => "event_time";

    public override bool StaysPlainTable => true;

    public override bool IsDarlingOnly => true;

    /// <summary>Aurora and RDS PostgreSQL, and an Azure flexible server with a resource id. <c>IsAurora</c> is probed from the engine and <c>IsAwsRds</c> is derived from the endpoint host
    /// for a PostgreSQL target (<c>DarlingServerConnector</c>), so a stock PostgreSQL server is neither.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        target.IsAurora || target.IsAwsRds || (target.IsAzurePostgres && !string.IsNullOrEmpty(target.AzureResourceId))
        || (target.IsGooglePostgres && !string.IsNullOrEmpty(target.GoogleResourceName));

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("event_time", CollectorColumnType.Timestamp),
        new CollectorColumn("source_type", CollectorColumnType.Varchar),
        new CollectorColumn("source_id", CollectorColumnType.Varchar),
        new CollectorColumn("event_kind", CollectorColumnType.Varchar),
        new CollectorColumn("categories", CollectorColumnType.Varchar),
        new CollectorColumn("message", CollectorColumnType.Varchar),
    };

    public override CollectorQuery BuildQuery(CollectorContext context) =>
        throw new System.NotSupportedException(
            $"{Name} has no SQL route. It is always dispatched through the cloud control-plane readers "
            + "(DarlingCollectorRunner.IngestPgInstanceEventsAsync). This method exists only to satisfy "
            + "ICollectorDefinition<TRow> and PgSchemaGenerator's DDL generation.");

    public override ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken) =>
        throw new System.NotSupportedException($"{Name} has no SQL route. See {nameof(BuildQuery)}.");

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            /* Naive UTC, per the store contract: Npgsql refuses a Kind=Utc DateTime against a `timestamp` column. */
            .Value(System.DateTime.SpecifyKind(row.EventTime, System.DateTimeKind.Unspecified))
            .Value(row.SourceType)
            .Value(row.SourceId)
            .Value(row.EventKind)
            .Value(row.Categories)
            .Value(row.Message);
    }
}
