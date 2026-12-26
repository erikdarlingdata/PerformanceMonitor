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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

public sealed partial class LocalDataService
{
    /// <summary>
    /// #13342: the window of finished intervals a Query Store comparison of a picked range covers (<see cref="QueryStoreFinishedIntervals.Resolve"/>).
    /// The newest collection comes from the hot table, and from the archive only for a server with no hot row.
    /// </summary>
    public async Task<QueryStoreFinishedIntervals.Window> ResolveFinishedQueryStoreWindowAsync(
        int serverId, DateTime start, DateTime end, IReadOnlyList<string>? databaseNames = null)
    {
        using var _q = TimeQuery("ResolveFinishedQueryStoreWindowAsync", "v_query_store_stats newest collection");
        using var connection = await OpenConnectionAsync();

        var (newest, samples) = await ReadNewestIntervalsAsync(connection, serverId, databaseNames, LiteTextDimensions.HotSource("query_store_stats"));
        if (newest is null)
        {
            (newest, samples) = await ReadNewestIntervalsAsync(connection, serverId, databaseNames, "v_query_store_stats");
        }

        if (newest is null || newest < end)
        {
            var run = await ReadNewestQueryStoreRunAsync(connection, serverId, QueryStoreFinishedIntervals.RunFloor(start, newest));
            newest = run > newest || newest is null ? run : newest;
        }

        var lengths = new Dictionary<string, long>(StringComparer.Ordinal);
        using var command = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 3, out var dbValues);
        command.CommandText = @"
SELECT database_name, interval_length_minutes
FROM v_query_store_health
WHERE server_id = $1
AND   capture_time = (SELECT MAX(capture_time) FROM v_query_store_health WHERE server_id = $1 AND capture_time <= $2)
AND   interval_length_minutes > 0
AND   database_name IS NOT NULL
AND   COALESCE(actual_state, '') NOT IN ('OFF', 'READ_ONLY')" + dbClause;
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = end.AddDays(1) });
        foreach (var db in dbValues)
        {
            command.Parameters.Add(new DuckDBParameter { Value = db });
        }

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            lengths[reader.GetString(0)] = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
        }

        return QueryStoreFinishedIntervals.Resolve(start, end, newest, lengths, samples);
    }

    /// <summary>
    /// When the newest good Query Store run after <paramref name="floor"/> began, which is the time Lite logs. A run that found nothing new stores no row,
    /// and still shows that every interval that ended before it is whole.
    /// </summary>
    private static async Task<DateTime?> ReadNewestQueryStoreRunAsync(LockedConnection connection, int serverId, DateTime floor)
    {
        foreach (var relation in NewestFirstRelations("collection_log"))
        {
            using var command = connection.CreateCommand();
            command.CommandText = $@"
SELECT MAX(collection_time)
FROM {relation}
WHERE server_id = $1
AND   collector_name = 'query_store'
AND   collection_time > $2
AND   {CollectorWatchRules.GoodRunPredicateSql}";
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = floor });
            if (await command.ExecuteScalarAsync() is DateTime run)
            {
                return run;
            }
        }

        return null;
    }

    /// <summary>The server's newest collection time, and per compared database of that collection its newest interval start and longest interval.</summary>
    private static async Task<(DateTime? Newest, List<QueryStoreFinishedIntervals.Sample> Samples)> ReadNewestIntervalsAsync(
        LockedConnection connection, int serverId, IReadOnlyList<string>? databaseNames, string relation)
    {
        DateTime? newest;
        using (var command = connection.CreateCommand())
        {
            command.CommandText = SwapArchiveView("SELECT MAX(collection_time) FROM v_query_store_stats WHERE server_id = $1", "query_store_stats", relation);
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            newest = await command.ExecuteScalarAsync() as DateTime?;
        }

        var samples = new List<QueryStoreFinishedIntervals.Sample>();
        if (newest is not { } collected)
        {
            return (null, samples);
        }

        using var sampled = connection.CreateCommand();
        var dbClause = BuildDbInClause(databaseNames, "database_name", 3, out var dbValues);
        sampled.CommandText = SwapArchiveView(@"
SELECT database_name, MAX(interval_start_time_utc), MAX(date_diff('minute', interval_start_time_utc, interval_end_time_utc))
FROM v_query_store_stats
WHERE server_id = $1
AND   collection_time = $2" + dbClause + @"
GROUP BY database_name", "query_store_stats", relation);
        sampled.Parameters.Add(new DuckDBParameter { Value = serverId });
        sampled.Parameters.Add(new DuckDBParameter { Value = collected });
        foreach (var db in dbValues)
        {
            sampled.Parameters.Add(new DuckDBParameter { Value = db });
        }

        using var reader = await sampled.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            samples.Add(new(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                reader.IsDBNull(2) ? null : TimeSpan.FromMinutes(Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture))));
        }

        return (newest, samples);
    }
}
