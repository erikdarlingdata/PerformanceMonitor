/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The distributed AG link read for Lite's AG tab (#12342). The projection is <see cref="DagLinkTopology"/>,
/// shared with Darling's viewer, so the two grids cannot disagree.
///
/// <para>Reads each table's own newest MAX(collection_time) per server, not each key's newest row, so a dropped
/// DAG does not linger. A later successful run without rows ends the snapshot (#14354). The two collectors have separate schedules. Archival moves only rows over a week old, so
/// hot tables suffice and an empty one reads as no link. With no link rows the database read is skipped.</para>
/// </summary>
public partial class LocalDataService
{
    /// <summary>Every link row at each server's newest <c>dag_link_states</c> snapshot, unless a later run found no distributed group.</summary>
    public const string DagLinkStatesSql = @"
SELECT
    server_id,
    server_name,
    collection_time,
    dag_name,
    member_ag_name,
    role_desc,
    operational_state_desc,
    connected_state_desc,
    synchronization_health_desc,
    availability_mode_desc,
    is_local,
    last_connect_error_number,
    last_connect_error_description,
    last_connect_error_time
FROM dag_link_states AS r
WHERE r.collection_time = (SELECT MAX(x.collection_time) FROM dag_link_states AS x WHERE x.server_id = r.server_id)
AND   NOT EXISTS (
    SELECT 1
    FROM collection_log AS g
    WHERE g.server_id = r.server_id
    AND   g.collection_time > r.collection_time
    AND   g.collector_name = 'dag_link_states'
    AND   " + DistributedGroupRole.EmptyRunSql + @")
ORDER BY r.server_name, r.dag_name, r.member_ag_name";

    /// <summary>Every database row at each server's newest <c>dag_link_db_states</c> snapshot, unless a later run of either link collector
    /// found none.</summary>
    public const string DagLinkDatabaseStatesSql = @"
SELECT
    server_id,
    server_name,
    collection_time,
    dag_name,
    member_ag_name,
    database_name,
    is_local,
    synchronization_state_desc,
    synchronization_health_desc,
    is_suspended,
    suspend_reason_desc,
    log_send_queue_size,
    log_send_rate,
    redo_queue_size,
    redo_rate,
    secondary_lag_seconds,
    last_commit_time,
    last_hardened_time
FROM dag_link_db_states AS d
WHERE d.collection_time = (SELECT MAX(x.collection_time) FROM dag_link_db_states AS x WHERE x.server_id = d.server_id)
AND   NOT EXISTS (
    SELECT 1
    FROM collection_log AS g
    WHERE g.server_id = d.server_id
    AND   g.collection_time > d.collection_time
    AND   g.collector_name = 'dag_link_db_states'
    AND   " + DistributedGroupRole.EmptyRunSql + @")
AND   NOT EXISTS (
    SELECT 1
    FROM collection_log AS g
    WHERE g.server_id = d.server_id
    AND   g.collection_time > d.collection_time
    AND   g.collector_name = 'dag_link_states'
    AND   " + DistributedGroupRole.EmptyRunSql + @")
ORDER BY d.server_name, d.dag_name, d.member_ag_name, d.database_name";

    /// <summary>The distributed AG links as grid rows, worst first. Empty when no server has reported a distributed AG.</summary>
    public async Task<List<DagLinkView>> GetDagLinksAsync()
    {
        var links = await ReadDagLinkRowsAsync();
        if (links.Count == 0)
        {
            return new List<DagLinkView>();
        }

        return DagLinkTopology.BuildLinks(links, await ReadDagLinkDatabaseRowsAsync(), DateTime.UtcNow);
    }

    private async Task<List<DagLinkRow>> ReadDagLinkRowsAsync()
    {
        var rows = new List<DagLinkRow>();

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = DagLinkStatesSql;

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            rows.Add(new DagLinkRow
            {
                ServerId = (int)ToInt64(reader.GetValue(0)),
                ServerName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                CollectionTime = DagTime(reader, 2) ?? default,
                DagName = AgText(reader, 3),
                MemberAgName = AgText(reader, 4),
                RoleDesc = AgText(reader, 5),
                OperationalStateDesc = AgText(reader, 6),
                ConnectedStateDesc = AgText(reader, 7),
                SynchronizationHealthDesc = AgText(reader, 8),
                AvailabilityModeDesc = AgText(reader, 9),
                IsLocal = AgFlag(reader, 10),
                LastConnectErrorNumber = reader.IsDBNull(11) ? null : (int)ToInt64(reader.GetValue(11)),
                LastConnectErrorDescription = AgText(reader, 12),
                LastConnectErrorTime = DagTime(reader, 13),
            });
        }

        return rows;
    }

    private async Task<List<DagLinkDatabaseRow>> ReadDagLinkDatabaseRowsAsync()
    {
        var rows = new List<DagLinkDatabaseRow>();

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();
        command.CommandText = DagLinkDatabaseStatesSql;

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            rows.Add(new DagLinkDatabaseRow
            {
                ServerId = (int)ToInt64(reader.GetValue(0)),
                ServerName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                CollectionTime = DagTime(reader, 2) ?? default,
                DagName = AgText(reader, 3),
                MemberAgName = AgText(reader, 4),
                DatabaseName = AgText(reader, 5),
                IsLocal = AgFlag(reader, 6),
                SynchronizationStateDesc = AgText(reader, 7),
                SynchronizationHealthDesc = AgText(reader, 8),
                IsSuspended = AgFlag(reader, 9),
                SuspendReasonDesc = AgText(reader, 10),
                LogSendQueueKb = AgCount(reader, 11),
                LogSendRateKbPerSec = AgCount(reader, 12),
                RedoQueueKb = AgCount(reader, 13),
                RedoRateKbPerSec = AgCount(reader, 14),
                SecondaryLagSeconds = AgCount(reader, 15),
                LastCommitTime = DagTime(reader, 16),
                LastHardenedTime = DagTime(reader, 17),
            });
        }

        return rows;
    }

    /// <summary>A stored timestamp as UTC, null when NULL.</summary>
    private static DateTime? DagTime(System.Data.Common.DbDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : DateTime.SpecifyKind(reader.GetDateTime(ordinal), DateTimeKind.Utc);
}
