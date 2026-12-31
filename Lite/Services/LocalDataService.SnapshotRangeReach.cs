/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// What the query snapshot runs of the range did not read of the <paramref name="picked"/> databases, empty for every database
    /// (#13720). A log row carries its run's start, so the range's own bounds select its runs. Darling's twin is <c>SnapshotRunNotes.ReadRangeAsync</c>.
    /// </summary>
    public Task<SnapshotRangeReach> GetSnapshotRangeReachAsync(int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string> picked)
    {
        return ReadWindowSkippingEmptyArchiveAsync("collection_log", "collection_time", startUtc, ReadAsync, CancellationToken.None);

        async Task<SnapshotRangeReach> ReadAsync(string relation)
        {
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = $@"
SELECT error_message, COUNT(*)
FROM {relation}
WHERE server_id = $1
AND   collector_name = 'query_snapshots'
AND   collection_time > $2
AND   collection_time <= $3
AND   {CollectorWatchRules.GoodRunPredicateSql}
GROUP BY error_message";
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = startUtc });
            command.Parameters.Add(new DuckDBParameter { Value = endUtc });

            var notes = new List<(string? Note, long Runs)>();
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                notes.Add((reader.IsDBNull(0) ? null : reader.GetString(0), reader.GetInt64(1)));
            return SnapshotRangeReach.Of(notes, picked);
        }
    }
}
