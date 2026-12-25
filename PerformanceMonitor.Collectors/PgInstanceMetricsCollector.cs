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
/// The instance signals of an Aurora or RDS PostgreSQL instance from CloudWatch (#12056), and of an Azure flexible server from Azure Monitor. Free local storage is the twin of tempdb
/// filling up: sorts and temp files live on the instance, and running out fails statements.
/// <para>No SQL: the worker dispatches this name to <c>DarlingCollectorRunner.IngestPgInstanceMetricsAsync</c>, so
/// <see cref="BuildQuery"/> and <see cref="ReadAsync"/> never run.</para>
/// <para>Separate from <c>pg_instance_events</c>: signal rows would enter its count, kind filter and watermark, and a
/// <c>cloudwatch:GetMetricData</c> refusal would hide in the events status. <see cref="AppliesTo"/> is false on stock PostgreSQL.</para>
/// </summary>
public sealed class PgInstanceMetricsCollector : PostgresCollectorDefinitionBase<PgInstanceMetricsCollector.Row>
{
    public static PgInstanceMetricsCollector Instance { get; } = new();

    private PgInstanceMetricsCollector()
    {
    }

    /// <param name="MetricTime">The time the cloud provider stamped the datapoint, UTC.</param>
    /// <param name="SourceId">The instance, cluster or Azure server name the metric was asked for.</param>
    /// <param name="MetricName">The provider's own metric name, for example <c>FreeLocalStorage</c> or <c>storage_free</c>.</param>
    /// <param name="MetricValue">The datapoint's average over its period.</param>
    /// <param name="Unit">The unit this product reads the metric in (bytes, percent, count, milliseconds, seconds, ACUs).</param>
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

    /// <summary>Aurora and RDS PostgreSQL, and an Azure flexible server with a resource id: the same gate as <see cref="PgCpuUtilizationCollector"/>.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        target.IsAurora || target.IsAwsRds || (target.IsAzurePostgres && !string.IsNullOrEmpty(target.AzureResourceId))
        || (target.IsGooglePostgres && !string.IsNullOrEmpty(target.GoogleResourceName));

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
            $"{Name} has no SQL route. It is always dispatched through the cloud metrics readers "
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
