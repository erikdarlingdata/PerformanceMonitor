/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Whether an empty blocked process answer says that the reports are off (#9518). The MCP tools and the Viewer call it, each on its own
/// data source and deadline. Lite's twin is <c>LocalDataService.ReportsOffWithSnapshotCoverAsync</c>.
/// </summary>
public static class BlockedProcessReportsOffReader
{
    /// <summary>
    /// #9518: for one window ($2, $3], the report collector's newest successful run's note and whether the DMV snapshot
    /// collector had one. The newest run decides (<see cref="BlockedProcessThresholdOffNote"/>). Run only when no event is found.
    /// <para>$1 server_id, $2/$3 window, $4 report collector name, $5 snapshot collector name.</para>
    /// </summary>
    public const string ReportsOffInWindowSql = """
        SELECT
            (
                SELECT r.error_message
                FROM v_collection_log AS r
                WHERE r.server_id = $1
                AND   r.collector_name = $4
                AND   r.collection_time > $2
                AND   r.collection_time <= $3
                AND   r.status = 'SUCCESS'
                ORDER BY r.collection_time DESC
                LIMIT 1
            ) AS newest_report_run_note,
            EXISTS
            (
                SELECT 1
                FROM v_collection_log AS s
                WHERE s.server_id = $1
                AND   s.collector_name = $5
                AND   s.collection_time > $2
                AND   s.collection_time <= $3
                AND   s.status = 'SUCCESS'
            ) AS snapshot_ran
        """;

    /// <summary>
    /// Runs <see cref="ReportsOffInWindowSql"/>: true when the report collector's newest successful run in the window found
    /// <c>blocked process threshold (s)</c> at 0 and the DMV snapshot collector ran in the window. Both are needed because the
    /// sentence says that snapshots still answer.
    /// </summary>
    public static async Task<bool> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int timeoutSeconds, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(ReportsOffInWindowSql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = BlockedProcessReportCollector.Instance.Name });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DmvBlockingSnapshotCollector.Instance.Name });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            && !reader.IsDBNull(0)
            && BlockedProcessThresholdOffNote.TryParse(reader.GetString(0))
            && reader.GetBoolean(1);
    }
}
