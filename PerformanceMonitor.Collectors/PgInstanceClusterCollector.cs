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
/// The cluster shape and the pending maintenance of an Aurora or RDS PostgreSQL target (#12056): which instances belong to the cluster
/// and in which role, whether each one has a parameter change waiting for a reboot, and the maintenance actions AWS has queued.
///
/// <para><b>There is no SQL for this collector.</b> The members and parameter group status come from the <c>DescribeDBClusters</c> or
/// <c>DescribeDBInstances</c> answer the endpoint ownership check already holds, so they cost no new call. The maintenance actions come
/// from <c>DescribePendingMaintenanceActions</c>. The worker dispatches this collector's name straight to
/// <c>DarlingCollectorRunner.IngestPgInstanceClusterAsync</c>, so <see cref="BuildQuery"/> and <see cref="ReadAsync"/> never run.</para>
///
/// <para><b>One table, two kinds of row, written as a whole snapshot.</b> A <c>member</c> row is one instance of the cluster. A
/// <c>maintenance</c> row is one queued action. Every row of one run shares the run's collection time and the read takes the newest
/// collection time of the server, so an action AWS has finished disappears from the read. An append of only the new rows could not do
/// that.</para>
///
/// <para><b>Its own collector.</b> <c>rds:DescribePendingMaintenanceActions</c> is a separate IAM action. A refusal of it stored under the
/// events or signals collector would hide in a status that names another source. Its own name gives it its own PERMISSIONS status.</para>
///
/// <para><b>Stock PostgreSQL has no control plane.</b> <see cref="AppliesTo"/> is false there.</para>
/// </summary>
public sealed class PgInstanceClusterCollector : PostgresCollectorDefinitionBase<PgInstanceClusterCollector.Row>
{
    /// <summary><c>row_kind</c> of an instance of the cluster.</summary>
    public const string MemberKind = "member";

    /// <summary><c>row_kind</c> of a queued maintenance action.</summary>
    public const string MaintenanceKind = "maintenance";

    public static PgInstanceClusterCollector Instance { get; } = new();

    private PgInstanceClusterCollector()
    {
    }

    /// <param name="RowKind"><see cref="MemberKind"/> or <see cref="MaintenanceKind"/>.</param>
    /// <param name="ItemId">The member instance identifier, or the identifier the maintenance was asked for (never an ARN).</param>
    /// <param name="Role">A member's role: writer, reader, instance or replica. Null on a maintenance row.</param>
    /// <param name="ParameterGroupStatus">AWS's text for a member, for example <c>in-sync</c> or <c>pending-reboot</c>. Null on a maintenance row.</param>
    /// <param name="ObservedTime">A member row: when AWS was asked, UTC. The shape is up to an hour old, so the read reports its age. Null on a maintenance row.</param>
    /// <param name="Action">A maintenance row: AWS's action name, for example <c>system-update</c>.</param>
    /// <param name="Description">A maintenance row: AWS's description of the action.</param>
    /// <param name="CurrentApplyDate">A maintenance row: when the action applies now, UTC.</param>
    /// <param name="AutoAppliedAfterDate">A maintenance row: the date after which AWS applies the action without being asked, UTC.</param>
    /// <param name="OptInStatus">A maintenance row: AWS's opt-in status, for example <c>next-maintenance</c>.</param>
    public readonly record struct Row(
        string RowKind,
        string ItemId,
        string? Role,
        string? ParameterGroupStatus,
        System.DateTime? ObservedTime,
        string? Action,
        string? Description,
        System.DateTime? CurrentApplyDate,
        System.DateTime? AutoAppliedAfterDate,
        string? OptInStatus);

    public override string Name => "pg_instance_cluster";

    public override string TargetTable => "pg_instance_cluster";

    public override string? WatermarkColumn => null;

    public override bool StaysPlainTable => true;

    public override bool IsDarlingOnly => true;

    /// <summary>Aurora and RDS PostgreSQL, the same gate as <see cref="PgInstanceEventsCollector"/>.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => target.IsAurora || target.IsAwsRds;

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("row_kind", CollectorColumnType.Varchar),
        new CollectorColumn("item_id", CollectorColumnType.Varchar),
        new CollectorColumn("role", CollectorColumnType.Varchar),
        new CollectorColumn("parameter_group_status", CollectorColumnType.Varchar),
        new CollectorColumn("observed_time", CollectorColumnType.Timestamp),
        new CollectorColumn("action", CollectorColumnType.Varchar),
        new CollectorColumn("description", CollectorColumnType.Varchar),
        new CollectorColumn("current_apply_date", CollectorColumnType.Timestamp),
        new CollectorColumn("auto_applied_after_date", CollectorColumnType.Timestamp),
        new CollectorColumn("opt_in_status", CollectorColumnType.Varchar),
    };

    public override CollectorQuery BuildQuery(CollectorContext context) =>
        throw new System.NotSupportedException(
            $"{Name} has no SQL route. It is always dispatched through the RDS control-plane reader "
            + "(DarlingCollectorRunner.IngestPgInstanceClusterAsync). This method exists only to satisfy "
            + "ICollectorDefinition<TRow> and PgSchemaGenerator's DDL generation.");

    public override ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken) =>
        throw new System.NotSupportedException($"{Name} has no SQL route. See {nameof(BuildQuery)}.");

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* Naive UTC, per the store contract: Npgsql refuses a Kind=Utc DateTime against a `timestamp` column. */
        writer
            .Value(row.RowKind)
            .Value(row.ItemId)
            .Value(row.Role)
            .Value(row.ParameterGroupStatus)
            .Value(Naive(row.ObservedTime))
            .Value(row.Action)
            .Value(row.Description)
            .Value(Naive(row.CurrentApplyDate))
            .Value(Naive(row.AutoAppliedAfterDate))
            .Value(row.OptInStatus);
    }

    private static System.DateTime? Naive(System.DateTime? value) =>
        value is null ? null : System.DateTime.SpecifyKind(value.Value, System.DateTimeKind.Unspecified);
}
