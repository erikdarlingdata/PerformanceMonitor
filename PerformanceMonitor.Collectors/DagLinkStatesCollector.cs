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
/// Distributed AG link state (#12342): one row per distributed AG and member AG as this server sees it. On a DAG's
/// <c>sys.availability_replicas</c> row, <c>replica_server_name</c> is the MEMBER AG's name. The global primary sees itself and
/// the forwarder (with a NULL operational state), the forwarder only itself: the other member has no DMV row there, so the
/// inner join drops it. A forwarder with a stopped endpoint reads DISCONNECTED, health still HEALTHY, last error 0 (not NULL).
/// <para>Separate from <see cref="AgReplicaStatesCollector"/>, which filters out distributed AGs so ordinary readers keep their
/// answers. Member groups' remote replicas are not read: each member monitored on its own reports its group.</para>
/// <para>A snapshot, no delta. Zero rows is normal. <c>is_local</c> drives the cross-node de-duplication (#1696).</para>
/// <para>Under WSFC quorum loss DMV columns can read NULL, so every column is read null-tolerantly. Sources are staged into
/// #temp tables first (#8889), and key and flag columns go through CONVERT because SELECT INTO copies NOT NULL.</para>
/// <para>Every column exists from SQL Server 2016 (#9099). Not on Azure SQL Database. Without VIEW ANY DEFINITION the catalog
/// views hide rows.</para>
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
" + AlwaysOnGate.ReturnWhenOff + @"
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
