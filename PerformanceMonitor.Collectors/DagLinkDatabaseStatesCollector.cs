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
/// Distributed availability group (DAG) link DATABASE state (#12342): one row per distributed AG, member AG and database, from
/// <c>sys.dm_hadr_database_replica_states</c> for the DAG's own group_id. The database-grain half of the DAG link, beside
/// <see cref="DagLinkStatesCollector"/>. On the global primary the rows describe the forwarder's copy of each database (log send
/// queue, redo queue, secondary lag). The forwarder reads ZERO rows here: against a real DAG its
/// <c>sys.dm_hadr_database_replica_states</c> carries rows for its own ordinary group only, none for the DAG's group_id (#12342).
///
/// <para>A separate collector and table from <see cref="AgDatabaseReplicaStatesCollector"/>, which keeps its
/// <c>COALESCE(ag.is_distributed, 0) = 0</c> filter so no ordinary-group reader changes its answer (#12342).</para>
///
/// <para>The queue sizes and rates are instantaneous gauges, not counters, so there is no delta. Every suspended-database rule
/// in <see cref="AgDatabaseReplicaStatesCollector"/> holds here too, because it is the same DMV: while a database is suspended a
/// reading may raise an alarm and may never clear one, <c>log_send_queue_size</c> reads NULL, <c>redo_queue_size</c> and the
/// *_time columns freeze, and <c>secondary_lag_seconds</c> measures staleness rather than the volume at risk. <c>is_suspended</c>
/// is stored beside them so a reader can tell. Zero rows is the NORMAL result on a server with no distributed availability group.</para>
///
/// <para>The DMV and the two catalog views are staged into #temp tables before the join (#8889), and every column reads
/// null-tolerantly because the catalog returns only cached metadata under WSFC quorum loss. Version floor and the Azure SQL Database
/// gate are those of <see cref="DagLinkStatesCollector"/>. On a forwarder the DAG has no database rows at all, so the link's database
/// figures need the global primary monitored. While the link is down the global primary's row reads NOT SYNCHRONIZING and NOT_HEALTHY
/// with <c>log_send_queue_size</c> NULL, and <c>secondary_lag_seconds</c> keeps growing as staleness once writes are pending.</para>
/// </summary>
public sealed class DagLinkDatabaseStatesCollector : CollectorDefinitionBase<DagLinkDatabaseStatesCollector.Row>
{
    public static DagLinkDatabaseStatesCollector Instance { get; } = new();

    private DagLinkDatabaseStatesCollector()
    {
    }

    public readonly record struct Row(
        string? DagName,
        string? MemberAgName,
        string? DatabaseName,
        bool? IsLocal,
        string? SynchronizationStateDesc,
        string? SynchronizationHealthDesc,
        bool? IsSuspended,
        string? SuspendReasonDesc,
        long? LogSendQueueSize,
        long? LogSendRate,
        long? RedoQueueSize,
        long? RedoRate,
        long? SecondaryLagSeconds,
        DateTime? LastCommitTime,
        DateTime? LastHardenedTime,
        string? GroupId);

    /* No OPTION(RECOMPILE) on the staging statements, for the reason AgDatabaseReplicaStatesCollector gives (#9539). */
    private const string QueryText = @"
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

/* An unparameterised batch runs at session scope, so a #temp table left on this connection is dropped first (#12725). */
DROP TABLE IF EXISTS #pm_dag_database_replica_states;
DROP TABLE IF EXISTS #pm_dag_replicas;
DROP TABLE IF EXISTS #pm_dag_groups;

SELECT /* PerformanceMonitorLite */
    database_id = CONVERT(integer, hdrs.database_id),
    group_id = CONVERT(uniqueidentifier, hdrs.group_id),
    replica_id = CONVERT(uniqueidentifier, hdrs.replica_id),
    is_local = CONVERT(bit, hdrs.is_local),
    hdrs.synchronization_state_desc,
    hdrs.synchronization_health_desc,
    is_suspended = CONVERT(bit, hdrs.is_suspended),
    hdrs.suspend_reason_desc,
    hdrs.log_send_queue_size,
    hdrs.log_send_rate,
    hdrs.redo_queue_size,
    hdrs.redo_rate,
    hdrs.secondary_lag_seconds,
    hdrs.last_commit_time,
    hdrs.last_hardened_time
INTO #pm_dag_database_replica_states
FROM sys.dm_hadr_database_replica_states AS hdrs;

SELECT /* PerformanceMonitorLite */
    replica_id = CONVERT(uniqueidentifier, ar.replica_id),
    group_id = CONVERT(uniqueidentifier, ar.group_id),
    ar.replica_server_name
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
    database_name = d.name,
    is_local = hdrs.is_local,
    synchronization_state_desc = hdrs.synchronization_state_desc,
    synchronization_health_desc = hdrs.synchronization_health_desc,
    is_suspended = hdrs.is_suspended,
    suspend_reason_desc = hdrs.suspend_reason_desc,
    log_send_queue_size = hdrs.log_send_queue_size,
    log_send_rate = hdrs.log_send_rate,
    redo_queue_size = hdrs.redo_queue_size,
    redo_rate = hdrs.redo_rate,
    secondary_lag_seconds = hdrs.secondary_lag_seconds,
    last_commit_time = hdrs.last_commit_time,
    last_hardened_time = hdrs.last_hardened_time,
    group_id = CONVERT(nvarchar(36), ag.group_id)
FROM #pm_dag_database_replica_states AS hdrs
JOIN #pm_dag_replicas AS ar
  ON  hdrs.replica_id = ar.replica_id
  AND hdrs.group_id = ar.group_id
JOIN #pm_dag_groups AS ag
  ON hdrs.group_id = ag.group_id
JOIN sys.databases AS d
  ON hdrs.database_id = d.database_id
WHERE COALESCE(ag.is_distributed, 0) = 1
ORDER BY
    ag.name,
    ar.replica_server_name,
    d.name
OPTION(RECOMPILE);

DROP TABLE IF EXISTS #pm_dag_groups;
DROP TABLE IF EXISTS #pm_dag_replicas;
DROP TABLE IF EXISTS #pm_dag_database_replica_states;";

    public override string Name => "dag_link_db_states";

    public override string TargetTable => "dag_link_db_states";

    public override string? WatermarkColumn => null;

    /// <summary>The gate of <see cref="DagLinkStatesCollector"/>: off for Azure SQL Database and below the version floor (#9099).</summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        !target.IsAzureSqlDb
        && target.MeetsMinimumVersion(CollectorTargetInfo.SupportedFloorMajorVersion, unknownIsNewest: true);

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("dag_name", CollectorColumnType.Varchar),
        new CollectorColumn("member_ag_name", CollectorColumnType.Varchar),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("is_local", CollectorColumnType.Boolean),
        new CollectorColumn("synchronization_state_desc", CollectorColumnType.Varchar),
        new CollectorColumn("synchronization_health_desc", CollectorColumnType.Varchar),
        new CollectorColumn("is_suspended", CollectorColumnType.Boolean),
        new CollectorColumn("suspend_reason_desc", CollectorColumnType.Varchar),
        new CollectorColumn("log_send_queue_size", CollectorColumnType.BigInt),
        new CollectorColumn("log_send_rate", CollectorColumnType.BigInt),
        new CollectorColumn("redo_queue_size", CollectorColumnType.BigInt),
        new CollectorColumn("redo_rate", CollectorColumnType.BigInt),
        new CollectorColumn("secondary_lag_seconds", CollectorColumnType.BigInt),
        new CollectorColumn("last_commit_time", CollectorColumnType.Timestamp),
        new CollectorColumn("last_hardened_time", CollectorColumnType.Timestamp),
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
                DatabaseName: reader.IsDBNull(2) ? null : reader.GetString(2),
                IsLocal: reader.IsDBNull(3) ? null : reader.GetBoolean(3),
                SynchronizationStateDesc: reader.IsDBNull(4) ? null : reader.GetString(4),
                SynchronizationHealthDesc: reader.IsDBNull(5) ? null : reader.GetString(5),
                IsSuspended: reader.IsDBNull(6) ? null : reader.GetBoolean(6),
                SuspendReasonDesc: reader.IsDBNull(7) ? null : reader.GetString(7),
                LogSendQueueSize: reader.IsDBNull(8) ? null : reader.GetInt64(8),
                LogSendRate: reader.IsDBNull(9) ? null : reader.GetInt64(9),
                RedoQueueSize: reader.IsDBNull(10) ? null : reader.GetInt64(10),
                RedoRate: reader.IsDBNull(11) ? null : reader.GetInt64(11),
                SecondaryLagSeconds: reader.IsDBNull(12) ? null : reader.GetInt64(12),
                LastCommitTime: reader.IsDBNull(13) ? null : reader.GetDateTime(13),
                LastHardenedTime: reader.IsDBNull(14) ? null : reader.GetDateTime(14),
                GroupId: reader.IsDBNull(15) ? null : reader.GetString(15)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.DagName)
            .Value(row.MemberAgName)
            .Value(row.DatabaseName)
            .Value(row.IsLocal)
            .Value(row.SynchronizationStateDesc)
            .Value(row.SynchronizationHealthDesc)
            .Value(row.IsSuspended)
            .Value(row.SuspendReasonDesc)
            .Value(row.LogSendQueueSize)
            .Value(row.LogSendRate)
            .Value(row.RedoQueueSize)
            .Value(row.RedoRate)
            .Value(row.SecondaryLagSeconds)
            .Value(row.LastCommitTime)
            .Value(row.LastHardenedTime)
            .Value(row.GroupId);
    }
}
