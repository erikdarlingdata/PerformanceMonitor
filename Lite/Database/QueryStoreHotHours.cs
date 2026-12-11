/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// The hot table's own shape per hour of <c>first_execution_time</c> (#9994): how many rows each hour holds and the newest
/// <c>collection_id</c> in it. The plan regression buckets compare it with what they were built from, to tell which kept buckets a
/// collection or a backfill since the build has made stale. Only the hot table can change after a build (archival moves rows older than
/// a week and the archive's own files are signed by name, length and last write), so the read is of the hot table on purpose.
/// </summary>
internal static class QueryStoreHotHours
{
    /// <summary>
    /// The rows and the newest collection id of each hour (the key, in hours since the epoch) from <paramref name="firstHour"/> to
    /// <paramref name="lastHour"/> (both included): a hold reads only the hours it checks or stamps, so no hold scans every hot hour of
    /// the server. An hour with no row is absent from the result.
    /// </summary>
    internal static async Task<Dictionary<long, (long Count, long MaxId)>> ReadRangeAsync(
        DuckDBConnection connection, int serverId, long firstHour, long lastHour, CancellationToken token)
    {
        var hours = new Dictionary<long, (long Count, long MaxId)>();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"SELECT CAST(floor(epoch(first_execution_time) / 3600.0) AS BIGINT) AS b, count(*)::BIGINT, max(collection_id)::BIGINT
FROM query_store_stats
WHERE server_id = $1 AND first_execution_time >= $2 AND first_execution_time < $3
GROUP BY b";
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        var epoch = new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);
        cmd.Parameters.Add(new DuckDBParameter { Value = epoch.AddHours(firstHour) });
        cmd.Parameters.Add(new DuckDBParameter { Value = epoch.AddHours(lastHour + 1) });
        using var reader = await cmd.ExecuteReaderAsync(token);
        while (await reader.ReadAsync(token))
        {
            hours[Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture)] =
                (Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture), Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture));
        }

        return hours;
    }
}
