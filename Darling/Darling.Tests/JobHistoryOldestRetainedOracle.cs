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
using PerformanceMonitor.Darling.Viewer;

namespace Darling.Tests;

/// <summary>
/// #10112: the "Data starts" read as it was before it was made cheaper, so a live test can hold the new read to the same answer: the
/// scope's oldest collection, then the oldest runs from the ordered one-row reads (exact on any store, the rollup or not), then the
/// clocks, one statement after another. The collection statements live here, the run statements are the ones the read still carries as constants.
/// </summary>
internal static class JobHistoryOldestRetainedOracle
{
    private const string OldestCollectionServerSql =
        "SELECT collection_time FROM job_history WHERE server_id = $1 ORDER BY collection_time ASC LIMIT 1";

    private const string OldestCollectionFleetSql =
        "SELECT collection_time FROM job_history ORDER BY collection_time ASC LIMIT 1";

    public static async Task<DateTime?> ExpectedAsync(NpgsqlConnection connection, ViewerDataService viewer, int? serverId, CancellationToken ct)
    {
        DateTime? oldest = null;
        await using (var collection = new NpgsqlCommand(serverId is null ? OldestCollectionFleetSql : OldestCollectionServerSql, connection) { CommandTimeout = 300 })
        {
            if (serverId is int id)
            {
                collection.Parameters.AddWithValue(id);
            }

            if (await collection.ExecuteScalarAsync(ct) is DateTime collected)
            {
                oldest = DateTime.SpecifyKind(collected, DateTimeKind.Utc);
            }
        }

        var clocks = await viewer.GetServerClocksAsync(serverId, ct);
        await using var runs = new NpgsqlCommand(serverId is null ? ViewerDataService.JobHistoryOldestRunsFleetSql : ViewerDataService.JobHistoryOldestRunServerSql, connection) { CommandTimeout = 300 };
        if (serverId is int one)
        {
            runs.Parameters.AddWithValue(one);
        }

        await using var reader = await runs.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (reader.IsDBNull(1))
            {
                continue;
            }

            var runUtc = DateTime.SpecifyKind(
                ViewerTimeHelper.ClockForServerOrMachine(clocks, reader.GetInt32(0), TimeZoneInfo.Local, DateTime.UtcNow).ToUtc(reader.GetDateTime(1)), DateTimeKind.Utc);
            if (oldest is null || runUtc < oldest.Value)
            {
                oldest = runUtc;
            }
        }

        return oldest;
    }
}
