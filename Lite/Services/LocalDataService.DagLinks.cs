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
/// The distributed availability group link read for Lite's AG tab (#12342), the DuckDB half. The projection is
/// <see cref="DagLinkTopology"/> (PerformanceMonitor.Common), shared with Darling's viewer, so the two grids cannot disagree about a link.
///
/// <para>Each server's NEWEST snapshot of <c>dag_link_states</c> and of <c>dag_link_db_states</c>: the rows at that table's own
/// MAX(collection_time) for the server, not each key's newest row, so a DAG dropped since an earlier sweep does not linger. The two tables
/// are windowed independently, because their collectors have separate schedules. These read the hot tables, as the ordinary AG reads do:
/// archival moves only rows older than a week, so a server's newest snapshot is hot, and an empty hot table reads as no link. Zero rows is
/// the normal result on a server with no distributed AG, and then the database read is skipped.</para>
/// </summary>
public partial class LocalDataService
{
    /// <summary>Every link row at each server's newest <c>dag_link_states</c> snapshot.</summary>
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
ORDER BY r.server_name, r.dag_name, r.member_ag_name";

    /// <summary>Every database row at each server's newest <c>dag_link_db_states</c> snapshot.</summary>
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
