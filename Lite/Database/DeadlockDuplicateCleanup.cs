/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// Removal of exact duplicate rows in the hot <c>deadlocks</c> table: an Azure SQL Database registered at master could store one
/// deadlock twice, from the database's own session and from the server's telemetry. The write path drops the second copy as it
/// arrives. This removes copies already stored. It runs on every start and deletes nothing when there are no duplicates.
///
/// <para>This is a DELETE path, so the identity is narrow. A row goes only when an earlier row on the same server has the same
/// <c>deadlock_time</c> and the byte-for-byte same <c>deadlock_graph_xml</c>. The earliest <c>collection_time</c> stays, the
/// lowest <c>deadlock_id</c> breaking a tie. A row with a NULL <c>deadlock_time</c>, or a NULL or empty graph, is never touched.</para>
///
/// <para>A graph the statement filter withheld whole (#4348) is the marker text, the same for every such graph, so its identity
/// adds the victim process id and the database. A marker row with no victim process id is never touched.</para>
///
/// <para>Only the hot table: rows already in archived Parquet behind <c>v_deadlocks</c> stay until the archive ages out.</para>
/// </summary>
internal static class DeadlockDuplicateCleanup
{
    /* #4348: a graph the statement filter withheld WHOLE is the marker text, the same for every such graph, so the
       text cannot tell two deadlocks at one time apart. A marker row's identity adds its victim process id and
       database (the two PARTITION BY CASEs, NULL for a real graph, so a real graph's identity is unchanged), and a
       marker row with no victim process id is never touched, like a NULL or empty graph. */
    private const string DeleteSql = @"
DELETE FROM deadlocks
WHERE deadlock_id IN (
    SELECT deadlock_id FROM (
        SELECT deadlock_id,
               row_number() OVER (PARTITION BY server_id, deadlock_time, deadlock_graph_xml,
                                  CASE WHEN deadlock_graph_xml = '" + SensitiveStatements.PlaceholderText + @"' THEN victim_process_id END,
                                  CASE WHEN deadlock_graph_xml = '" + SensitiveStatements.PlaceholderText + @"' THEN COALESCE(database_name, '') END
                                  ORDER BY collection_time, deadlock_id) AS rn
        FROM deadlocks
        WHERE deadlock_time IS NOT NULL
        AND   deadlock_graph_xml IS NOT NULL AND deadlock_graph_xml <> ''
        AND   (deadlock_graph_xml <> '" + SensitiveStatements.PlaceholderText + @"'
               OR (victim_process_id IS NOT NULL AND victim_process_id <> ''))
    )
    WHERE rn > 1
)";

    /// <summary>
    /// Deletes the duplicates and returns how many rows went. Never throws: a failure is logged as a warning and
    /// reported as 0, because an initialisation that fails over a cleanup would stop the app starting.
    /// </summary>
    internal static async Task<int> RemoveAsync(DuckDBConnection connection, ILogger? logger)
    {
        try
        {
            using var command = connection.CreateCommand();
            command.CommandText = DeleteSql;
            var removed = await command.ExecuteNonQueryAsync();
            if (removed > 0)
            {
                logger?.LogInformation("Removed {Removed} exact duplicate deadlock row(s) from the hot deadlocks table, keeping the earliest of each", removed);
            }

            return removed;
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex, "Could not remove exact duplicate deadlock rows; the next start retries");
            return 0;
        }
    }
}
