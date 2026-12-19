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
/// The CloudWatch instance signals of an Aurora or RDS PostgreSQL instance (#12056): free local storage, free storage space, serverless
/// capacity, replica lag and the billed volume I/O. The first is the twin of tempdb filling up: sorts and temp files live on the instance,
/// and running out fails statements, which a database connection sees only after it has happened.
///
/// <para><b>There is no SQL for this collector.</b> The only source is CloudWatch <c>GetMetricData</c>, reached with the same credential
/// chain and per-server role as the RDS events reader. The worker dispatches this collector's name straight to
/// <c>DarlingCollectorRunner.IngestPgInstanceMetricsAsync</c>, so <see cref="BuildQuery"/> and <see cref="ReadAsync"/> never run.</para>
///
/// <para><b>Its own collector, not columns on <c>pg_instance_events</c>.</b> An event is a row that happened once and is read as a list. A
/// signal is the newest datapoint of a metric, read as one value per metric. Sharing the table would put signal rows into the events'
/// count, kind filter and watermark. Sharing the collector would let a CloudWatch refusal hide in the events collector's status, so a role
/// with <c>rds:DescribeEvents</c> but no <c>cloudwatch:GetMetricData</c> would store one PERMISSIONS run for two sources. Two collectors give
/// each source its own status, and both tables are created by the same migration rung.</para>
///
/// <para><b>Stock PostgreSQL has no CloudWatch.</b> <see cref="AppliesTo"/> is false there.</para>
/// </summary>
public sealed class PgInstanceMetricsCollector : PostgresCollectorDefinitionBase<PgInstanceMetricsCollector.Row>
{
    public static PgInstanceMetricsCollector Instance { get; } = new();

    private PgInstanceMetricsCollector()
    {
    }

    /// <param name="MetricTime">The time CloudWatch stamped the datapoint, UTC.</param>
    /// <param name="SourceId">The instance or cluster identifier the metric was asked for.</param>
    /// <param name="MetricName">The CloudWatch metric name, for example <c>FreeLocalStorage</c>.</param>
    /// <param name="MetricValue">The datapoint's average over its period.</param>
    /// <param name="Unit">The unit this product reads the metric in (bytes, count, milliseconds, seconds, ACUs).</param>
    public readonly record struct Row(
        System.DateTime MetricTime,
        string SourceId,
        string MetricName,
        double MetricValue,
        string Unit);

    public override string Name => "pg_instance_metrics";

    public override string TargetTable => "pg_instance_metrics";

    public override string? WatermarkColumn => "metric_time";

    public override bool StaysPlainTable => true;

    public override bool IsDarlingOnly => true;

    /// <summary>Aurora and RDS PostgreSQL, the same gate as <see cref="PgInstanceEventsCollector"/>.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => target.IsAurora || target.IsAwsRds;

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("metric_time", CollectorColumnType.Timestamp),
        new CollectorColumn("source_id", CollectorColumnType.Varchar),
        new CollectorColumn("metric_name", CollectorColumnType.Varchar),
        new CollectorColumn("metric_value", CollectorColumnType.Double),
        new CollectorColumn("unit", CollectorColumnType.Varchar),
    };

    public override CollectorQuery BuildQuery(CollectorContext context) =>
        throw new System.NotSupportedException(
            $"{Name} has no SQL route. It is always dispatched through the CloudWatch reader "
            + "(DarlingCollectorRunner.IngestPgInstanceMetricsAsync). This method exists only to satisfy "
            + "ICollectorDefinition<TRow> and PgSchemaGenerator's DDL generation.");

    public override ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken) =>
        throw new System.NotSupportedException($"{Name} has no SQL route. See {nameof(BuildQuery)}.");

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            /* Naive UTC, per the store contract: Npgsql refuses a Kind=Utc DateTime against a `timestamp` column. */
            .Value(System.DateTime.SpecifyKind(row.MetricTime, System.DateTimeKind.Unspecified))
            .Value(row.SourceId)
            .Value(row.MetricName)
            .Value(row.MetricValue)
            .Value(row.Unit);
    }
}
