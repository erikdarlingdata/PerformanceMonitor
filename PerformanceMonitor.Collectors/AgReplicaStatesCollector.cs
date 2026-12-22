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
/// Availability Group REPLICA health: one row per replica per AG, from sys.availability_replicas joined to
/// sys.availability_groups and sys.dm_hadr_availability_replica_states (#991). <see cref="AgDatabaseReplicaStatesCollector"/>
/// carries the database grain.
///
/// <para>Metric surface follows Hannah Vernon's SqlServerAgMonitor (MIT),
/// https://github.com/HannahVernon/SqlServerAgMonitor.</para>
///
/// <para>Point-in-time snapshot of current state strings, so no counters or delta framework. Zero rows is normal with no
/// Availability Groups: the DMV and catalog views exist on every non-Azure-SQL-DB instance, so the query returns an
/// empty set and the host records SUCCESS/0 rows.</para>
///
/// <para><c>is_local</c> (#1696) marks the replica this collector is connected to. Every node sees every replica, so
/// the alert path uses it to pick ONE node's view and report a failover once. It comes from the DMV because matching
/// the monitored server name against <c>replica_server_name</c> fails on instance names, aliases and listeners.</para>
///
/// <para><c>WHERE COALESCE(ag.is_distributed, 0) = 0</c> keeps distributed-AG container rows out. Drilling into a
/// DAG's remote members (<c>sys.fn_hadr_distributed_ag_replica</c>) needs a connection per member and is out of scope.</para>
///
/// <para>Every column can read NULL under WSFC quorum loss: sys.availability_replicas then returns only locally cached
/// metadata, and <c>endpoint_url</c> is documented NULL. So the reads are null-tolerant throughout.</para>
///
/// <para>Each AG source (both catalog views and both dm_hadr_* DMVs) is read once into a #temp table, and the final
/// select joins the temps (#8889). Joined directly, the plan re-evaluates the DMV functions and catalog views per outer
/// row in nested loops, so cost grows with replicas times groups (98 groups ran for minutes and failed for memory).
/// The key and flag columns go through CONVERT because SELECT ... INTO copies a declared NOT NULL, and a NULL under
/// quorum loss would fail the insert.</para>
///
/// <para>PERMISSIONS: the two catalog views require VIEW ANY DEFINITION, while only the dm_hadr_* DMV is covered by the
/// VIEW SERVER STATE the product asks for
/// (learn.microsoft.com/en-us/sql/database-engine/availability-groups/windows/monitor-availability-groups-transact-sql).
/// Catalog views HIDE ROWS rather than raise an error, so a login without the grant gets zero rows on a configured AG
/// cluster, the same as an AG-less server. Both READMEs call out the grant. Fingerprint: the DMV returns rows while
/// sys.availability_replicas returns none. SERVERPROPERTY('IsHadrEnabled') is readable by every login.</para>
/// </summary>
public sealed class AgReplicaStatesCollector : CollectorDefinitionBase<AgReplicaStatesCollector.Row>
{
    public static AgReplicaStatesCollector Instance { get; } = new();

    private AgReplicaStatesCollector()
    {
    }

    public readonly record struct Row(
        string? AgName,
        string? ReplicaServerName,
        string? RoleDesc,
        string? OperationalStateDesc,
        string? ConnectedStateDesc,
        string? RecoveryHealthDesc,
        string? SynchronizationHealthDesc,
        string? AvailabilityModeDesc,
        string? FailoverModeDesc,
        string? EndpointUrl,
        bool? IsLocal,
        string? GroupId,
        string? PrimaryReplica = null);

    /* #9539: the four staging statements carry no OPTION(RECOMPILE), the one exception the rule in CONTRIBUTING.md
       allows. Each reads one view with no parameters, and its row count follows the availability group layout,
       which does not swing between runs the way a catch-up window does. Measured on SQL Server 2022 and 2025 against
       the hinted batch: 81 to 85% less CPU per run with no groups and 53 to 63% less with 20 groups. The plan
       compiled with no groups, reused with 20, still cost less than the hinted batch, and the rows matched. The
       final SELECT joins the staged rows and keeps its hint. */
    private const string QueryText = @"
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

/* An unparameterised batch runs at session scope, so a #temp table left on this connection is dropped first (#12725). */
DROP TABLE IF EXISTS #pm_ag_replica_states;
DROP TABLE IF EXISTS #pm_ag_group_states;
DROP TABLE IF EXISTS #pm_ag_replicas;
DROP TABLE IF EXISTS #pm_ag_groups;

SELECT /* PerformanceMonitorLite */
    replica_id = CONVERT(uniqueidentifier, ars.replica_id),
    ars.role_desc,
    ars.operational_state_desc,
    ars.connected_state_desc,
    ars.recovery_health_desc,
    ars.synchronization_health_desc,
    is_local = CONVERT(bit, ars.is_local)
INTO #pm_ag_replica_states
FROM sys.dm_hadr_availability_replica_states AS ars;

SELECT /* PerformanceMonitorLite */
    group_id = CONVERT(uniqueidentifier, ags.group_id),
    ags.primary_replica
INTO #pm_ag_group_states
FROM sys.dm_hadr_availability_group_states AS ags;

SELECT /* PerformanceMonitorLite */
    replica_id = CONVERT(uniqueidentifier, ar.replica_id),
    group_id = CONVERT(uniqueidentifier, ar.group_id),
    ar.replica_server_name,
    ar.availability_mode_desc,
    ar.failover_mode_desc,
    ar.endpoint_url
INTO #pm_ag_replicas
FROM sys.availability_replicas AS ar;

SELECT /* PerformanceMonitorLite */
    group_id = CONVERT(uniqueidentifier, ag.group_id),
    ag.name,
    ag.is_distributed
INTO #pm_ag_groups
FROM sys.availability_groups AS ag;

SELECT /* PerformanceMonitorLite */
    ag_name = ag.name,
    replica_server_name = ar.replica_server_name,
    role_desc = ars.role_desc,
    operational_state_desc = ars.operational_state_desc,
    connected_state_desc = ars.connected_state_desc,
    recovery_health_desc = ars.recovery_health_desc,
    synchronization_health_desc = ars.synchronization_health_desc,
    availability_mode_desc = ar.availability_mode_desc,
    failover_mode_desc = ar.failover_mode_desc,
    endpoint_url = ar.endpoint_url,
    is_local = ars.is_local,
    group_id = CONVERT(nvarchar(36), ag.group_id),
    primary_replica = ags.primary_replica
FROM #pm_ag_replicas AS ar
JOIN #pm_ag_groups AS ag
  ON ar.group_id = ag.group_id
JOIN #pm_ag_replica_states AS ars
  ON ar.replica_id = ars.replica_id
LEFT JOIN #pm_ag_group_states AS ags
  ON ag.group_id = ags.group_id
WHERE COALESCE(ag.is_distributed, 0) = 0
ORDER BY
    ag.name,
    ar.replica_server_name
OPTION(RECOMPILE);

DROP TABLE IF EXISTS #pm_ag_groups;
DROP TABLE IF EXISTS #pm_ag_replicas;
DROP TABLE IF EXISTS #pm_ag_group_states;
DROP TABLE IF EXISTS #pm_ag_replica_states;";

    public override string Name => "ag_replica_states";

    public override string TargetTable => "ag_replica_states";

    public override string? WatermarkColumn => null;

    /// <summary>
    /// Off for Azure SQL Database, which has no sys.availability_groups or sys.availability_replicas (the same
    /// <c>!target.IsAzureSqlDb</c> gate server_config and trace_flags use). Managed Instance and RDS keep it.
    /// </summary>
    // #9099: also off below the supported version floor: is_distributed does not exist before SQL Server 2016.
    public override bool AppliesTo(CollectorTargetInfo target) =>
        !target.IsAzureSqlDb
        && target.MeetsMinimumVersion(CollectorTargetInfo.SupportedFloorMajorVersion, unknownIsNewest: true);

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("ag_name", CollectorColumnType.Varchar),
        new CollectorColumn("replica_server_name", CollectorColumnType.Varchar),
        new CollectorColumn("role_desc", CollectorColumnType.Varchar),
        new CollectorColumn("operational_state_desc", CollectorColumnType.Varchar),
        new CollectorColumn("connected_state_desc", CollectorColumnType.Varchar),
        new CollectorColumn("recovery_health_desc", CollectorColumnType.Varchar),
        new CollectorColumn("synchronization_health_desc", CollectorColumnType.Varchar),
        new CollectorColumn("availability_mode_desc", CollectorColumnType.Varchar),
        new CollectorColumn("failover_mode_desc", CollectorColumnType.Varchar),
        new CollectorColumn("endpoint_url", CollectorColumnType.Varchar),
        new CollectorColumn("is_local", CollectorColumnType.Boolean),
        /* Appended LAST (#4475's group-count fallback rung): sys.availability_groups.group_id, the SAME
           GUID on every replica of one AG, stored as text (36 chars) rather than a uniqueidentifier — the
           collector vocabulary has no uuid/GUID type, and every consumer treats it as an opaque identity
           string rather than doing arithmetic on it, same reasoning as last_hardened_lsn/last_commit_lsn on
           the sibling collector. */
        new CollectorColumn("group_id", CollectorColumnType.Varchar),
        /* Appended LAST (#6159): sys.dm_hadr_availability_group_states.primary_replica, the name of the replica that is the
           primary right now. A secondary can read it, which is how a card built from a secondary's own view can name the
           primary that its replica list does not show. NULL while no primary is known (a resolving group, a lost quorum),
           and NULL on every row stored before this column existed. */
        new CollectorColumn("primary_replica", CollectorColumnType.Varchar),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                AgName: reader.IsDBNull(0) ? null : reader.GetString(0),
                ReplicaServerName: reader.IsDBNull(1) ? null : reader.GetString(1),
                RoleDesc: reader.IsDBNull(2) ? null : reader.GetString(2),
                OperationalStateDesc: reader.IsDBNull(3) ? null : reader.GetString(3),
                ConnectedStateDesc: reader.IsDBNull(4) ? null : reader.GetString(4),
                RecoveryHealthDesc: reader.IsDBNull(5) ? null : reader.GetString(5),
                SynchronizationHealthDesc: reader.IsDBNull(6) ? null : reader.GetString(6),
                AvailabilityModeDesc: reader.IsDBNull(7) ? null : reader.GetString(7),
                FailoverModeDesc: reader.IsDBNull(8) ? null : reader.GetString(8),
                EndpointUrl: reader.IsDBNull(9) ? null : reader.GetString(9),
                IsLocal: reader.IsDBNull(10) ? null : reader.GetBoolean(10),
                GroupId: reader.IsDBNull(11) ? null : reader.GetString(11),
                PrimaryReplica: !reader.IsDBNull(12) ? reader.GetString(12) : null));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.AgName)                     /* ag_name VARCHAR */
            .Value(row.ReplicaServerName)          /* replica_server_name VARCHAR */
            .Value(row.RoleDesc)                   /* role_desc VARCHAR */
            .Value(row.OperationalStateDesc)       /* operational_state_desc VARCHAR */
            .Value(row.ConnectedStateDesc)         /* connected_state_desc VARCHAR */
            .Value(row.RecoveryHealthDesc)         /* recovery_health_desc VARCHAR */
            .Value(row.SynchronizationHealthDesc)  /* synchronization_health_desc VARCHAR */
            .Value(row.AvailabilityModeDesc)       /* availability_mode_desc VARCHAR */
            .Value(row.FailoverModeDesc)           /* failover_mode_desc VARCHAR */
            .Value(row.EndpointUrl)                /* endpoint_url VARCHAR */
            .Value(row.IsLocal)                    /* is_local BOOLEAN */
            .Value(row.GroupId)                    /* group_id VARCHAR (uuid text, #4475) */
            .Value(row.PrimaryReplica);            /* primary_replica VARCHAR (#6159) */
    }
}
