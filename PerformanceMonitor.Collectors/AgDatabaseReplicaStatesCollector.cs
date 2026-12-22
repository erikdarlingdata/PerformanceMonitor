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
/// Availability Group DATABASE health: one row per database per replica, from sys.dm_hadr_database_replica_states joined
/// to sys.availability_replicas, sys.availability_groups and sys.databases (#991). <see cref="AgReplicaStatesCollector"/>
/// carries the replica grain.
///
/// <para>Metric surface follows Hannah Vernon's SqlServerAgMonitor (MIT),
/// https://github.com/HannahVernon/SqlServerAgMonitor.</para>
///
/// <para>Queue sizes and rates are instantaneous gauges, not cumulative counters, so there is no delta framework
/// (unlike <see cref="WaitStatsCollector"/>). Zero rows is normal on a server with no Availability Groups.</para>
///
/// <para>last_hardened_lsn / last_commit_lsn are <c>numeric(25, 0)</c>, wider than BIGINT, so they are converted to
/// strings server-side. last_hardened_lsn is a padded log-block id, so neither is safe for arithmetic.</para>
///
/// <para>Rule for every column here: while a replica is SUSPENDED, a reading may raise an alarm but may never clear one.
/// MS Learn and measurement disagree on the suspended behavior, and this rule holds under both.</para>
///
/// <para>secondary_lag_seconds (2016+, the repo floor, so no version branch): MS Learn documents it reading 0 while
/// SUSPENDED. Measurement contradicts that: it reads 0 while ACTIVE and caught up, and accrues once suspended. It is
/// roughly how stale the secondary's last hardened log is (<c>now - last_hardened_time</c>), not time since suspension.
/// It can read 0 for the first sample or two after suspension, and on an IDLE group it can start at thousands of seconds.
/// The magnitude is staleness, not volume at risk (log_send_queue_size is NULL while suspended). Evidence:
/// tools/ag-fixture/VALIDATION.md.</para>
///
/// <para>The rest of the suspended surface reads STALE, NOT CURRENT: log_send_queue_size goes NULL, redo_queue_size and
/// all four *_time columns FREEZE. A cross-replica commit-time delta therefore stops growing exactly when replication
/// has stopped. Never average or cross-check it against secondary_lag_seconds without reading is_suspended first.</para>
///
/// <para>The drain estimates inherit the freeze: est_redo_completion_time_min is queue / rate with both frozen, so it
/// holds a small reassuring value when the honest answer is "never". est_send_drain_time_min reads NULL because its
/// queue does. Thresholding the redo estimate alone lets a suspended replica look healthy.</para>
///
/// <para>last_received_time read NULL in every fixture sample, so treat it as optional. last_commit_time and
/// last_redone_time sit still on an IDLE database, so <c>now - last_commit_time</c> is not a lag measure.</para>
///
/// <para>GRAIN: on a SECONDARY the DMV carries only the LOCAL replica's rows, so the INNER JOIN narrows to a one-row
/// self-view even though sys.availability_replicas holds every replica. A complete picture needs the PRIMARY.</para>
///
/// <para>synchronization_state_desc values are space-separated (<c>NOT SYNCHRONIZING</c>), unlike the replica grain's
/// underscored synchronization_health_desc. Both are stored verbatim.</para>
///
/// <para>The four *_time columns are what the primary-vs-secondary commit-time lag math needs, and they are comparable
/// across replicas. The est_*_time_min columns are server-side estimates: queue / rate / 60. <c>* 1.0</c> stops BIGINT
/// integer division and <c>NULLIF(rate, 0)</c> stops divide-by-zero. NULL means "no drain rate" and is never coerced to
/// 0, which would read as "drains instantly".</para>
///
/// <para>The DMV and both AG catalog views are staged into #temp tables before the join, as
/// <see cref="AgReplicaStatesCollector"/> explains (#8889). sys.databases stays in the join. The catalog views need
/// VIEW ANY DEFINITION and hide rows without it, with the trap and fingerprint described on that collector.</para>
/// </summary>
public sealed class AgDatabaseReplicaStatesCollector : CollectorDefinitionBase<AgDatabaseReplicaStatesCollector.Row>
{
    public static AgDatabaseReplicaStatesCollector Instance { get; } = new();

    private AgDatabaseReplicaStatesCollector()
    {
    }

    public readonly record struct Row(
        string? AgName,
        string? DatabaseName,
        string? ReplicaServerName,
        bool? IsLocal,
        string? SynchronizationStateDesc,
        string? LastHardenedLsn,
        string? LastCommitLsn,
        long? LogSendQueueSize,
        long? RedoQueueSize,
        long? LogSendRate,
        long? RedoRate,
        bool? IsSuspended,
        string? SuspendReasonDesc,
        string? AvailabilityModeDesc,
        long? SecondaryLagSeconds,
        DateTime? LastCommitTime,
        DateTime? LastHardenedTime,
        DateTime? LastRedoneTime,
        DateTime? LastReceivedTime,
        double? EstRedoCompletionTimeMin,
        double? EstSendDrainTimeMin,
        string? GroupId);

    /* #9539: the three staging statements carry no OPTION(RECOMPILE), the one exception the rule in CONTRIBUTING.md
       allows. Each reads one view with no parameters, and its row count follows the availability group layout,
       which does not swing between runs the way a catch-up window does. Measured on SQL Server 2022 and 2025 against
       the hinted batch: 31 to 35% less CPU per run with no groups and 25 to 27% less with 20 groups. The plan
       compiled with no groups, reused with 20, still cost less than the hinted batch, and the rows matched. The
       final SELECT joins the staged rows and sys.databases and keeps its hint. */
    private const string QueryText = @"
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

/* An unparameterised batch runs at session scope, so a #temp table left on this connection is dropped first (#12725). */
DROP TABLE IF EXISTS #pm_ag_database_replica_states;
DROP TABLE IF EXISTS #pm_ag_replicas;
DROP TABLE IF EXISTS #pm_ag_groups;

SELECT /* PerformanceMonitorLite */
    database_id = CONVERT(integer, hdrs.database_id),
    group_id = CONVERT(uniqueidentifier, hdrs.group_id),
    replica_id = CONVERT(uniqueidentifier, hdrs.replica_id),
    is_local = CONVERT(bit, hdrs.is_local),
    hdrs.synchronization_state_desc,
    hdrs.last_hardened_lsn,
    hdrs.last_commit_lsn,
    hdrs.log_send_queue_size,
    hdrs.redo_queue_size,
    hdrs.log_send_rate,
    hdrs.redo_rate,
    is_suspended = CONVERT(bit, hdrs.is_suspended),
    hdrs.suspend_reason_desc,
    hdrs.secondary_lag_seconds,
    hdrs.last_commit_time,
    hdrs.last_hardened_time,
    hdrs.last_redone_time,
    hdrs.last_received_time
INTO #pm_ag_database_replica_states
FROM sys.dm_hadr_database_replica_states AS hdrs;

SELECT /* PerformanceMonitorLite */
    replica_id = CONVERT(uniqueidentifier, ar.replica_id),
    group_id = CONVERT(uniqueidentifier, ar.group_id),
    ar.replica_server_name,
    ar.availability_mode_desc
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
    database_name = d.name,
    replica_server_name = ar.replica_server_name,
    is_local = hdrs.is_local,
    synchronization_state_desc = hdrs.synchronization_state_desc,
    last_hardened_lsn = CONVERT(nvarchar(40), hdrs.last_hardened_lsn),
    last_commit_lsn = CONVERT(nvarchar(40), hdrs.last_commit_lsn),
    log_send_queue_size = hdrs.log_send_queue_size,
    redo_queue_size = hdrs.redo_queue_size,
    log_send_rate = hdrs.log_send_rate,
    redo_rate = hdrs.redo_rate,
    is_suspended = hdrs.is_suspended,
    suspend_reason_desc = hdrs.suspend_reason_desc,
    availability_mode_desc = ar.availability_mode_desc,
    secondary_lag_seconds = hdrs.secondary_lag_seconds,
    last_commit_time = hdrs.last_commit_time,
    last_hardened_time = hdrs.last_hardened_time,
    last_redone_time = hdrs.last_redone_time,
    last_received_time = hdrs.last_received_time,
    est_redo_completion_time_min = CONVERT(float, (hdrs.redo_queue_size * 1.0 / NULLIF(hdrs.redo_rate, 0)) / 60.0),
    est_send_drain_time_min = CONVERT(float, (hdrs.log_send_queue_size * 1.0 / NULLIF(hdrs.log_send_rate, 0)) / 60.0),
    group_id = CONVERT(nvarchar(36), ag.group_id)
FROM #pm_ag_database_replica_states AS hdrs
JOIN #pm_ag_replicas AS ar
  ON  hdrs.replica_id = ar.replica_id
  AND hdrs.group_id = ar.group_id
JOIN #pm_ag_groups AS ag
  ON hdrs.group_id = ag.group_id
JOIN sys.databases AS d
  ON hdrs.database_id = d.database_id
WHERE COALESCE(ag.is_distributed, 0) = 0
ORDER BY
    ag.name,
    ar.replica_server_name,
    d.name
OPTION(RECOMPILE);

DROP TABLE IF EXISTS #pm_ag_groups;
DROP TABLE IF EXISTS #pm_ag_replicas;
DROP TABLE IF EXISTS #pm_ag_database_replica_states;";

    public override string Name => "ag_database_replica_states";

    public override string TargetTable => "ag_database_replica_states";

    public override string? WatermarkColumn => null;

    /// <summary>Off for Azure SQL Database, as <see cref="AgReplicaStatesCollector"/> explains.</summary>
    // #9099: also off below the supported version floor: is_distributed and secondary_lag_seconds do not exist before SQL Server 2016.
    public override bool AppliesTo(CollectorTargetInfo target) =>
        !target.IsAzureSqlDb
        && target.MeetsMinimumVersion(CollectorTargetInfo.SupportedFloorMajorVersion, unknownIsNewest: true);

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("ag_name", CollectorColumnType.Varchar),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("replica_server_name", CollectorColumnType.Varchar),
        new CollectorColumn("is_local", CollectorColumnType.Boolean),
        new CollectorColumn("synchronization_state_desc", CollectorColumnType.Varchar),
        new CollectorColumn("last_hardened_lsn", CollectorColumnType.Varchar),
        new CollectorColumn("last_commit_lsn", CollectorColumnType.Varchar),
        new CollectorColumn("log_send_queue_size", CollectorColumnType.BigInt),
        new CollectorColumn("redo_queue_size", CollectorColumnType.BigInt),
        new CollectorColumn("log_send_rate", CollectorColumnType.BigInt),
        new CollectorColumn("redo_rate", CollectorColumnType.BigInt),
        new CollectorColumn("is_suspended", CollectorColumnType.Boolean),
        new CollectorColumn("suspend_reason_desc", CollectorColumnType.Varchar),
        new CollectorColumn("availability_mode_desc", CollectorColumnType.Varchar),
        new CollectorColumn("secondary_lag_seconds", CollectorColumnType.BigInt),
        /* Appended, never inserted (#991 addendum): an upgraded store gets these via ALTER TABLE ADD
           COLUMN, which appends physically, so a fresh store's generated shape only matches if they
           are last here too. */
        new CollectorColumn("last_commit_time", CollectorColumnType.Timestamp),
        new CollectorColumn("last_hardened_time", CollectorColumnType.Timestamp),
        new CollectorColumn("last_redone_time", CollectorColumnType.Timestamp),
        new CollectorColumn("last_received_time", CollectorColumnType.Timestamp),
        new CollectorColumn("est_redo_completion_time_min", CollectorColumnType.Double),
        new CollectorColumn("est_send_drain_time_min", CollectorColumnType.Double),
        /* Appended LAST (#4475's group-count fallback rung), same shape and reasoning as the replica-grain
           twin in AgReplicaStatesCollector: sys.availability_groups.group_id, stored as text. */
        new CollectorColumn("group_id", CollectorColumnType.Varchar),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                AgName: reader.IsDBNull(0) ? null : reader.GetString(0),
                DatabaseName: reader.IsDBNull(1) ? null : reader.GetString(1),
                ReplicaServerName: reader.IsDBNull(2) ? null : reader.GetString(2),
                IsLocal: reader.IsDBNull(3) ? null : reader.GetBoolean(3),
                SynchronizationStateDesc: reader.IsDBNull(4) ? null : reader.GetString(4),
                LastHardenedLsn: reader.IsDBNull(5) ? null : reader.GetString(5),
                LastCommitLsn: reader.IsDBNull(6) ? null : reader.GetString(6),
                LogSendQueueSize: reader.IsDBNull(7) ? null : reader.GetInt64(7),
                RedoQueueSize: reader.IsDBNull(8) ? null : reader.GetInt64(8),
                LogSendRate: reader.IsDBNull(9) ? null : reader.GetInt64(9),
                RedoRate: reader.IsDBNull(10) ? null : reader.GetInt64(10),
                IsSuspended: reader.IsDBNull(11) ? null : reader.GetBoolean(11),
                SuspendReasonDesc: reader.IsDBNull(12) ? null : reader.GetString(12),
                AvailabilityModeDesc: reader.IsDBNull(13) ? null : reader.GetString(13),
                SecondaryLagSeconds: reader.IsDBNull(14) ? null : reader.GetInt64(14),
                LastCommitTime: reader.IsDBNull(15) ? null : reader.GetDateTime(15),
                LastHardenedTime: reader.IsDBNull(16) ? null : reader.GetDateTime(16),
                LastRedoneTime: reader.IsDBNull(17) ? null : reader.GetDateTime(17),
                LastReceivedTime: reader.IsDBNull(18) ? null : reader.GetDateTime(18),
                EstRedoCompletionTimeMin: reader.IsDBNull(19) ? null : reader.GetDouble(19),
                EstSendDrainTimeMin: reader.IsDBNull(20) ? null : reader.GetDouble(20),
                GroupId: reader.IsDBNull(21) ? null : reader.GetString(21)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.AgName)                    /* ag_name VARCHAR */
            .Value(row.DatabaseName)              /* database_name VARCHAR */
            .Value(row.ReplicaServerName)         /* replica_server_name VARCHAR */
            .Value(row.IsLocal)                   /* is_local BOOLEAN */
            .Value(row.SynchronizationStateDesc)  /* synchronization_state_desc VARCHAR */
            .Value(row.LastHardenedLsn)           /* last_hardened_lsn VARCHAR */
            .Value(row.LastCommitLsn)             /* last_commit_lsn VARCHAR */
            .Value(row.LogSendQueueSize)          /* log_send_queue_size BIGINT (KB) */
            .Value(row.RedoQueueSize)             /* redo_queue_size BIGINT (KB) */
            .Value(row.LogSendRate)               /* log_send_rate BIGINT (KB/s) */
            .Value(row.RedoRate)                  /* redo_rate BIGINT (KB/s) */
            .Value(row.IsSuspended)               /* is_suspended BOOLEAN */
            .Value(row.SuspendReasonDesc)         /* suspend_reason_desc VARCHAR */
            .Value(row.AvailabilityModeDesc)      /* availability_mode_desc VARCHAR */
            .Value(row.SecondaryLagSeconds)       /* secondary_lag_seconds BIGINT (s) */
            .Value(row.LastCommitTime)            /* last_commit_time TIMESTAMP */
            .Value(row.LastHardenedTime)          /* last_hardened_time TIMESTAMP */
            .Value(row.LastRedoneTime)            /* last_redone_time TIMESTAMP */
            .Value(row.LastReceivedTime)          /* last_received_time TIMESTAMP */
            .Value(row.EstRedoCompletionTimeMin)  /* est_redo_completion_time_min DOUBLE (min) */
            .Value(row.EstSendDrainTimeMin)       /* est_send_drain_time_min DOUBLE (min) */
            .Value(row.GroupId);                  /* group_id VARCHAR (uuid text, #4475) */
    }
}
