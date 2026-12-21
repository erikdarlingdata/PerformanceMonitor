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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// #11757: what a kept Query Store by Duration answer is compared with. Each field is read at one moment, so two probes that agree
/// mean the rows the read ranks and their labels are the ones the kept answer came from.
/// </summary>
/// <param name="Generation">The archive view generation: it rises when an archive pass moves rows out of the hot table, retention removes a file or a view is rebuilt.</param>
/// <param name="HotNewestId">The server's newest hot row, by collection id.</param>
/// <param name="HotNewestTime">The server's newest hot row, by collection time.</param>
/// <param name="HotRows">How many hot rows the server has: a delete that leaves the newest row alone lowers it.</param>
/// <param name="TagRulesVersion">The query tag state's rules version: every tag, assignment and rule write raises it.</param>
/// <param name="TagBuiltVersion">The version the tag map was built at: the labels change when it catches up.</param>
/// <param name="TagMapRows">How many tag map rows the server has.</param>
/// <param name="TagMapNewest">When the newest tag map row of the server was built.</param>
/// <param name="Files">The archive files the read picks at its collection floor, with their length and last write.</param>
internal sealed record QueryStoreGridProbe(
    long Generation,
    long? HotNewestId,
    DateTime? HotNewestTime,
    long HotRows,
    long? TagRulesVersion,
    long? TagBuiltVersion,
    long TagMapRows,
    DateTime? TagMapNewest,
    List<ArchiveFileStamp> Files)
{
    /// <summary>True when every probe agrees: the same generation, the same newest hot row and hot row count, the same tag state and the same picked files by name, length and last write.</summary>
    internal bool SameAs(QueryStoreGridProbe other) =>
        Generation == other.Generation
        && HotNewestId == other.HotNewestId
        && HotNewestTime == other.HotNewestTime
        && HotRows == other.HotRows
        && TagRulesVersion == other.TagRulesVersion
        && TagBuiltVersion == other.TagBuiltVersion
        && TagMapRows == other.TagMapRows
        && TagMapNewest == other.TagMapNewest
        && Files.Count == other.Files.Count
        && Files.Zip(other.Files).All(pair =>
            string.Equals(pair.First.Name, pair.Second.Name, StringComparison.Ordinal)
            && pair.First.Length == pair.Second.Length
            && pair.First.LastWriteTicks == pair.Second.LastWriteTicks);
}

public sealed partial class LocalDataService
{
    /// <summary>The archive view generation now (#11757): the counter a kept answer was read at.</summary>
    internal long QueryStoreArchiveViewGeneration => _duckDb.ArchiveViewGeneration;

    /// <summary>
    /// #11757: the probes a kept Query Store by Duration answer is compared with, in about the cost of one small statement over the hot table.
    /// The generation is sampled first, so an archive pass that lands mid-probe leaves a probe no later one equals. Null when the files
    /// at <paramref name="collectionFloor"/> cannot be cut, which sends the read to the archive view and keeps nothing.
    /// </summary>
    internal async Task<QueryStoreGridProbe?> ProbeQueryStoreGridAsync(int serverId, DateTime collectionFloor, CancellationToken ct = default)
    {
        var generation = _duckDb.ArchiveViewGeneration;
        long? newestId = null;
        DateTime? newestTime = null;
        long hotRows = 0;
        long? rulesVersion = null;
        long? builtVersion = null;
        long tagMapRows = 0;
        DateTime? tagMapNewest = null;

        using (var connection = await OpenConnectionAsync(timer: null, ct))
        {
            using (var command = connection.CreateCommand())
            {
                command.CommandText = "SELECT MAX(collection_id), MAX(collection_time), COUNT(*) FROM query_store_stats WHERE server_id = $1";
                command.Parameters.Add(new DuckDBParameter { Value = serverId });
                using var reader = await command.ExecuteReaderAsync(ct);
                if (await reader.ReadAsync(ct))
                {
                    newestId = reader.IsDBNull(0) ? null : Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture);
                    newestTime = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
                    hotRows = reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture);
                }
            }

            using (var command = connection.CreateCommand())
            {
                command.CommandText = "SELECT rules_version, built_version FROM query_tag_state WHERE id = 1";
                using var reader = await command.ExecuteReaderAsync(ct);
                if (await reader.ReadAsync(ct))
                {
                    rulesVersion = reader.IsDBNull(0) ? null : Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture);
                    builtVersion = reader.IsDBNull(1) ? null : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
                }
            }

            using (var command = connection.CreateCommand())
            {
                command.CommandText = "SELECT COUNT(*), MAX(built_at) FROM query_tag_map WHERE server_id = $1";
                command.Parameters.Add(new DuckDBParameter { Value = serverId });
                using var reader = await command.ExecuteReaderAsync(ct);
                if (await reader.ReadAsync(ct))
                {
                    tagMapRows = reader.IsDBNull(0) ? 0 : Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture);
                    tagMapNewest = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
                }
            }
        }

        var files = _duckDb.ArchiveFilesPickedAt("query_store_stats", collectionFloor);
        return files is null
            ? null
            : new QueryStoreGridProbe(generation, newestId, newestTime, hotRows, rulesVersion, builtVersion, tagMapRows, tagMapNewest, files);
    }

    /// <summary>
    /// #11757: the distinct interval starts (<c>COALESCE(interval_start_time_utc, collection_time)</c>, what the top read places a row by) of
    /// the server's rows collected at or after <paramref name="collectionFloor"/>, over the hot table and <paramref name="files"/>, ascending.
    /// A sliding window moves its edges across some of these values and no others. The upper collection bound is the read's own.
    /// </summary>
    internal async Task<DateTime[]> ReadQueryStoreIntervalStartsAsync(
        int serverId, DateTime collectionFloor, DateTime windowEnd, List<ArchiveFileStamp> files, CancellationToken ct = default)
    {
        var relation = DuckDbInitializer.HotWithArchiveFilesSql("query_store_stats", files);
        using var connection = await OpenConnectionAsync(timer: null, ct);
        using var command = connection.CreateCommand();
        command.CommandText = @"
SELECT DISTINCT COALESCE(interval_start_time_utc, collection_time) AS interval_start
FROM " + relation + @"
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3 + INTERVAL '30 days'
ORDER BY interval_start";
        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = collectionFloor });
        command.Parameters.Add(new DuckDBParameter { Value = windowEnd });

        var starts = new List<DateTime>();
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (!reader.IsDBNull(0))
            {
                starts.Add(reader.GetDateTime(0));
            }
        }

        return starts.ToArray();
    }
}
