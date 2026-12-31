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
/// The cluster shape and pending maintenance of an Aurora or RDS PostgreSQL target (#12056): instances and roles, parameter
/// changes waiting for a reboot, and queued maintenance actions. Google's lists give the same for Cloud SQL and AlloyDB (#13239).
/// <para>There is no SQL: members and parameter group status come from the <c>DescribeDBClusters</c> or <c>DescribeDBInstances</c>
/// answer the endpoint ownership check holds, actions from <c>DescribePendingMaintenanceActions</c>. The worker dispatches this
/// name to <c>DarlingCollectorRunner.IngestPgInstanceClusterAsync</c>, so <see cref="BuildQuery"/> and <see cref="ReadAsync"/> never
/// run.</para>
/// <para>One table of <c>member</c> and <c>maintenance</c> rows, written as a whole snapshot per collection time. The read takes the
/// newest, so a finished action disappears, which appending only new rows could not do.</para>
/// <para>Its own collector because <c>rds:DescribePendingMaintenanceActions</c> is a separate IAM action, whose refusal would hide
/// under another source's status. Stock PostgreSQL has no control plane, so <see cref="AppliesTo"/> is false there.</para>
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
    /// <param name="ObservedTime">A member row: when AWS was asked, UTC. The shape can be up to an hour old, so the read reports its age. Null on a maintenance row.</param>
    /// <param name="Action">A maintenance row: AWS's action name, for example <c>system-update</c>.</param>
    /// <param name="Description">A maintenance row: AWS's description of the action.</param>
    /// <param name="CurrentApplyDate">A maintenance row: when the action applies now, UTC.</param>
    /// <param name="AutoAppliedAfterDate">A maintenance row: the date after which AWS applies the action without being asked, UTC.</param>
    /// <param name="OptInStatus">A maintenance row: AWS's opt-in status, for example <c>next-maintenance</c>.</param>
    /// <param name="InstanceClass">A member row: the instance class, for example <c>db.r6g.large</c>. NULL means unknown.</param>
    /// <param name="StorageType">A member row: the storage type, <c>aurora</c> or <c>aurora-iopt1</c> for Aurora. NULL means unknown, never "standard".</param>
    /// <param name="MinAcu">A member row: the Serverless v2 minimum capacity in ACUs. NULL means unknown or not Serverless v2.</param>
    /// <param name="MaxAcu">A member row: the Serverless v2 maximum capacity in ACUs. NULL means unknown or not Serverless v2.</param>
    /// <param name="State">A member row: Google's state text, for example <c>RUNNABLE</c>. NULL on AWS.</param>
    /// <param name="Availability">A member row: Google's availability type, for example <c>REGIONAL</c>. NULL on AWS.</param>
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
        string? OptInStatus,
        string? InstanceClass = null,
        string? StorageType = null,
        double? MinAcu = null,
        double? MaxAcu = null,
        string? State = null,
        string? Availability = null);

    public override string Name => "pg_instance_cluster";

    public override string TargetTable => "pg_instance_cluster";

    public override string? WatermarkColumn => null;

    public override bool StaysPlainTable => true;

    public override bool IsDarlingOnly => true;

    /// <summary>Aurora and RDS PostgreSQL, and a Google server with a resource name. An Azure flexible server has events but no cluster answer.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        target.IsAurora || target.IsAwsRds || (target.IsGooglePostgres && !string.IsNullOrEmpty(target.GoogleResourceName));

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
        /* V405. NULL in any of these means unknown, never "standard". */
        new CollectorColumn("instance_class", CollectorColumnType.Varchar),
        new CollectorColumn("storage_type", CollectorColumnType.Varchar),
        new CollectorColumn("min_acu", CollectorColumnType.Double),
        new CollectorColumn("max_acu", CollectorColumnType.Double),
        /* V414 */
        new CollectorColumn("state", CollectorColumnType.Varchar),
        new CollectorColumn("availability", CollectorColumnType.Varchar),
    };

    public override CollectorQuery BuildQuery(CollectorContext context) =>
        throw new System.NotSupportedException(
            $"{Name} has no SQL route. It is always dispatched through the cloud control-plane readers "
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
            .Value(row.OptInStatus)
            .Value(row.InstanceClass)
            .Value(row.StorageType)
            .Value(row.MinAcu)
            .Value(row.MaxAcu)
            .Value(row.State)
            .Value(row.Availability);
    }

    private static System.DateTime? Naive(System.DateTime? value) =>
        value is null ? null : System.DateTime.SpecifyKind(value.Value, System.DateTimeKind.Unspecified);
}
