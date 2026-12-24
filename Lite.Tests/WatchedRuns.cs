/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Good runs of one collector in <c>collection_log</c>. An empty answer is an all-clear only over a range that somebody watched (#12948),
/// so a test whose subject is a true zero stores the runs that read it.
/// </summary>
internal static class WatchedRuns
{
    /// <summary>A run every five minutes over the last <paramref name="hours"/> hours, and one more before them.</summary>
    internal static async Task SeedAsync(DuckDbInitializer duckDb, int serverId, string serverName, string collector, int hours)
    {
        using var writeLock = duckDb.AcquireWriteLock();
        using var connection = duckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT (SELECT COALESCE(MIN(log_id), 0) FROM collection_log WHERE log_id < 0) - 1 - m.range, {serverId}, '{serverName}', '{collector}',
       TIMESTAMP '{DateTime.UtcNow:yyyy-MM-dd HH:mm:ss}' - to_minutes(CAST(m.range AS BIGINT)), 100, 'SUCCESS', 0
FROM range(0, {hours * 60 + 6}, 5) AS m";
        await cmd.ExecuteNonQueryAsync();
    }
}
