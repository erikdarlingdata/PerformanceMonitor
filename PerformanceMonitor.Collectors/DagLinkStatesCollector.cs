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
/// Distributed availability group (DAG) LINK state (#12342): one row per distributed AG and member AG, as this server sees it.
/// A DAG is a container whose two "replicas" are whole availability groups, so on a DAG's row of
/// <c>sys.availability_replicas</c> the <c>replica_server_name</c> is the MEMBER AG's name, not a server's. The global primary
/// carries a row for the forwarder (and itself), and the forwarder carries its own side of the link, each with the connected
/// state, the synchronization health and the last connection error from <c>sys.dm_hadr_availability_replica_states</c>.
/// Against a real DAG (#12342) the global primary's row for the forwarder's group has a NULL operational state, and the forwarder reads
/// ONE row, its own side, fully populated: the other member's catalog row has no DMV row on the forwarder, so the inner join drops it.
/// A forwarder whose own mirroring endpoint is stopped reads its own row DISCONNECTED with the health still HEALTHY and a last
/// connection error number of 0 (not NULL).
///
/// <para>This is a separate collector and table from <see cref="AgReplicaStatesCollector"/> on purpose: that one filters
/// <c>COALESCE(ag.is_distributed, 0) = 0</c> so every ordinary-group reader, view and alert keeps its answer, and this one is
/// the other half of the same catalog (<c>= 1</c>). Remote replicas of the member groups
/// (<c>sys.fn_hadr_distributed_ag_replica</c>) need a connection per member and are not read: each member server monitored on its
/// own already reports its own group.</para>
///
/// <para>A point-in-time snapshot of current states, no counter and no delta. Zero rows is the NORMAL result on a server with no
/// distributed availability group (and on one with no Availability Groups at all), and the host records SUCCESS/0 rows.
/// <c>is_local</c> marks the row describing the replica this collector is connected to, for the same cross-node de-duplication
/// the ordinary AG alerts use (#1696).</para>
///
/// <para>Under WSFC quorum loss the catalog views return only locally cached metadata and the DMV columns can read NULL, so every
/// column here is read null-tolerantly. Each source is staged into a #temp table first and the final select joins the staged
/// rows, for the reason <see cref="AgReplicaStatesCollector"/> gives (#8889). The key and flag columns go through CONVERT because
/// SELECT ... INTO copies a declared NOT NULL, and a NULL arriving there would otherwise fail the insert.</para>
///
/// <para>Every column exists on SQL Server 2016 and later, which is the version floor (#9099) and the first version with
/// <c>is_distributed</c>. Azure SQL Database has no Availability Group surface and the collector does not apply there.
/// The catalog views need VIEW ANY DEFINITION and hide rows without it, the trap
/// <see cref="AgReplicaStatesCollector"/> describes.</para>
/// </summary>
public sealed class DagLinkStatesCollector : CollectorDefinitionBase<DagLinkStatesCollector.Row>
{
    public static DagLinkStatesCollector Instance { get; } = new();

    private DagLinkStatesCollector()
    {
    }

    public readonly record struct Row(
        string? DagName,
        string? MemberAgName,
        string? RoleDesc,
        string? OperationalStateDesc,
        string? ConnectedStateDesc,
        string? SynchronizationHealthDesc,
        string? AvailabilityModeDesc,
        string? FailoverModeDesc,
        string? SeedingModeDesc,
        string? EndpointUrl,
        bool? IsLocal,
        int? LastConnectErrorNumber,
        string? LastConnectErrorDescription,
        DateTime? LastConnectErrorTime,
        string? GroupId);

    /* The staging statements carry no OPTION(RECOMPILE), for the reason AgReplicaStatesCollector gives (#9539): each reads one
       view with no parameters and a row count that follows the availability group layout. The final select keeps its hint. */
    private const string QueryText = @"
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

/* An unparameterised batch runs at session scope, so a #temp table left on this connection is dropped first (#12725). */
DROP TABLE IF EXISTS #pm_dag_replica_states;
DROP TABLE IF EXISTS #pm_dag_replicas;
DROP TABLE IF EXISTS #pm_dag_groups;

SELECT /* PerformanceMonitorLite */
    replica_id = CONVERT(uniqueidentifier, ars.replica_id),
    ars.role_desc,
    ars.operational_state_desc,
    ars.connected_state_desc,
    ars.synchronization_health_desc,
    is_local = CONVERT(bit, ars.is_local),
    last_connect_error_number = CONVERT(integer, ars.last_connect_error_number),
    ars.last_connect_error_description,
    last_connect_error_timestamp = CONVERT(datetime, ars.last_connect_error_timestamp)
INTO #pm_dag_replica_states
FROM sys.dm_hadr_availability_replica_states AS ars;

SELECT /* PerformanceMonitorLite */
    replica_id = CONVERT(uniqueidentifier, ar.replica_id),
    group_id = CONVERT(uniqueidentifier, ar.group_id),
    ar.replica_server_name,
    ar.availability_mode_desc,
    ar.failover_mode_desc,
    ar.seeding_mode_desc,
    ar.endpoint_url
INTO #pm_dag_replicas
FROM sys.availability_replicas AS ar;

SELECT /* PerformanceMonitorLite */
    group_id = CONVERT(uniqueidentifier, ag.group_id),
    ag.name,
    ag.is_distributed
INTO #pm_dag_groups
FROM sys.availability_groups AS ag;

SELECT /* PerformanceMonitorLite */
    dag_name = ag.name,
    member_ag_name = ar.replica_server_name,
    role_desc = ars.role_desc,
    operational_state_desc = ars.operational_state_desc,
    connected_state_desc = ars.connected_state_desc,
    synchronization_health_desc = ars.synchronization_health_desc,
    availability_mode_desc = ar.availability_mode_desc,
    failover_mode_desc = ar.failover_mode_desc,
    seeding_mode_desc = ar.seeding_mode_desc,
    endpoint_url = ar.endpoint_url,
    is_local = ars.is_local,
    last_connect_error_number = ars.last_connect_error_number,
    last_connect_error_description = ars.last_connect_error_description,
    last_connect_error_time = ars.last_connect_error_timestamp,
    group_id = CONVERT(nvarchar(36), ag.group_id)
FROM #pm_dag_replicas AS ar
JOIN #pm_dag_groups AS ag
  ON ar.group_id = ag.group_id
JOIN #pm_dag_replica_states AS ars
  ON ar.replica_id = ars.replica_id
WHERE COALESCE(ag.is_distributed, 0) = 1
ORDER BY
    ag.name,
    ar.replica_server_name
OPTION(RECOMPILE);

DROP TABLE IF EXISTS #pm_dag_groups;
DROP TABLE IF EXISTS #pm_dag_replicas;
DROP TABLE IF EXISTS #pm_dag_replica_states;";

    public override string Name => "dag_link_states";

    public override string TargetTable => "dag_link_states";

    public override string? WatermarkColumn => null;

    /// <summary>
    /// Off for Azure SQL Database, which has no Availability Group objects, and below the supported version floor, because
    /// is_distributed does not exist before SQL Server 2016 (#9099). Managed Instance and RDS keep it: on an instance without a
    /// distributed group the query is a zero-row read.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        !target.IsAzureSqlDb
        && target.MeetsMinimumVersion(CollectorTargetInfo.SupportedFloorMajorVersion, unknownIsNewest: true);

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("dag_name", CollectorColumnType.Varchar),
        new CollectorColumn("member_ag_name", CollectorColumnType.Varchar),
        new CollectorColumn("role_desc", CollectorColumnType.Varchar),
        new CollectorColumn("operational_state_desc", CollectorColumnType.Varchar),
        new CollectorColumn("connected_state_desc", CollectorColumnType.Varchar),
        new CollectorColumn("synchronization_health_desc", CollectorColumnType.Varchar),
        new CollectorColumn("availability_mode_desc", CollectorColumnType.Varchar),
        new CollectorColumn("failover_mode_desc", CollectorColumnType.Varchar),
        new CollectorColumn("seeding_mode_desc", CollectorColumnType.Varchar),
        new CollectorColumn("endpoint_url", CollectorColumnType.Varchar),
        new CollectorColumn("is_local", CollectorColumnType.Boolean),
        new CollectorColumn("last_connect_error_number", CollectorColumnType.Integer),
        new CollectorColumn("last_connect_error_description", CollectorColumnType.Varchar),
        new CollectorColumn("last_connect_error_time", CollectorColumnType.Timestamp),
        /* The distributed AG's own group_id, as text (36 chars) like the ordinary AG tables store theirs. */
        new CollectorColumn("group_id", CollectorColumnType.Varchar),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                DagName: reader.IsDBNull(0) ? null : reader.GetString(0),
                MemberAgName: reader.IsDBNull(1) ? null : reader.GetString(1),
                RoleDesc: reader.IsDBNull(2) ? null : reader.GetString(2),
                OperationalStateDesc: reader.IsDBNull(3) ? null : reader.GetString(3),
                ConnectedStateDesc: reader.IsDBNull(4) ? null : reader.GetString(4),
                SynchronizationHealthDesc: reader.IsDBNull(5) ? null : reader.GetString(5),
                AvailabilityModeDesc: reader.IsDBNull(6) ? null : reader.GetString(6),
                FailoverModeDesc: reader.IsDBNull(7) ? null : reader.GetString(7),
                SeedingModeDesc: reader.IsDBNull(8) ? null : reader.GetString(8),
                EndpointUrl: reader.IsDBNull(9) ? null : reader.GetString(9),
                IsLocal: reader.IsDBNull(10) ? null : reader.GetBoolean(10),
                LastConnectErrorNumber: reader.IsDBNull(11) ? null : reader.GetInt32(11),
                LastConnectErrorDescription: reader.IsDBNull(12) ? null : reader.GetString(12),
                LastConnectErrorTime: reader.IsDBNull(13) ? null : reader.GetDateTime(13),
                GroupId: reader.IsDBNull(14) ? null : reader.GetString(14)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.DagName)
            .Value(row.MemberAgName)
            .Value(row.RoleDesc)
            .Value(row.OperationalStateDesc)
            .Value(row.ConnectedStateDesc)
            .Value(row.SynchronizationHealthDesc)
            .Value(row.AvailabilityModeDesc)
            .Value(row.FailoverModeDesc)
            .Value(row.SeedingModeDesc)
            .Value(row.EndpointUrl)
            .Value(row.IsLocal)
            .Value(row.LastConnectErrorNumber)
            .Value(row.LastConnectErrorDescription)
            .Value(row.LastConnectErrorTime)
            .Value(row.GroupId);
    }
}
