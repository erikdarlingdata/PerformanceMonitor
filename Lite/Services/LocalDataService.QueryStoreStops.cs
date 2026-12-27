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
using DuckDB.NET.Data;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// #13665: the databases whose Query Store stored nothing for a part of the period, by the hourly health captures, or null when they could not be
    /// read. A state holds until the next capture. The day before the period gives the state at its start. Twin of <c>QueryStoreStopReader</c>.
    /// </summary>
    internal async Task<IReadOnlyList<QueryStoreStop>?> GetQueryStoreStopsAsync(int serverId, DateTime start, DateTime end, IReadOnlyList<string> databases)
    {
        try
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = @"
WITH captures AS
(
    SELECT
        database_name, capture_time, UPPER(TRIM(actual_state)) AS state,
        LEAD(capture_time) OVER by_time AS next_time,
        COALESCE(LAG(UPPER(TRIM(actual_state))) OVER by_time, '') AS previous_state
    FROM v_query_store_health
    WHERE server_id = $1
    AND   capture_time > $4
    AND   capture_time < $3" + BuildDbInClause(databases, "database_name", 5, out var dbValues) + @"
    WINDOW by_time AS (PARTITION BY database_name ORDER BY capture_time)
),
stopped AS
(
    SELECT
        database_name, state, previous_state, capture_time <= $2 AS from_start,
        GREATEST(capture_time, $2) AS from_time, COALESCE(next_time, $3) AS until_time
    FROM captures
    WHERE state IN ('READ_ONLY', 'OFF', 'ERROR')
    AND   COALESCE(next_time, $3) > $2
)
SELECT
    database_name, CASE WHEN COUNT(DISTINCT state) = 1 THEN MIN(state) END, MIN(from_time), MAX(until_time), CAST(SUM(EPOCH_MS(until_time) - EPOCH_MS(from_time)) AS BIGINT),
    COUNT(*) FILTER (WHERE from_start OR previous_state NOT IN ('READ_ONLY', 'OFF', 'ERROR'))
FROM stopped
GROUP BY database_name
ORDER BY database_name";
            foreach (var value in new object[] { serverId, start, end, start.AddDays(-1) })
            {
                command.Parameters.Add(new DuckDBParameter { Value = value });
            }

            foreach (var db in dbValues)
            {
                command.Parameters.Add(new DuckDBParameter { Value = db });
            }

            using var reader = await command.ExecuteReaderAsync();
            var stops = new List<QueryStoreStop>();
            while (await reader.ReadAsync())
            {
                stops.Add(QueryStoreStop.Of(
                    reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetDateTime(2), reader.GetDateTime(3),
                    TimeSpan.FromMilliseconds((double)reader.GetInt64(4)), reader.GetInt64(5), (start, end)));
            }

            return stops;
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !ReadScope.IsCancelled)
        {
            AppLogger.Warn("LocalDataService", $"The Query Store states of a compared period could not be read: {ex.Message}");
            return null;
        }
    }
}
