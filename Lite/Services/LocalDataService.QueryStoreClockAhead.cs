/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// #10959: a monitored server whose clock runs ahead of the store's writes Query Store intervals that start after the moment they were
/// collected. <see cref="GetQueryStoreTopQueriesAsync"/> places a row by its interval start and bounds the read with
/// <c>collection_time &gt;= start - 1 day</c> (#7776), so a server more than a day ahead has its newest rows dropped by that bound without a word.
/// The read probes the server's newest collected rows first. When their interval starts run more than <see cref="QueryStoreClockAheadSlack"/> past
/// their collection time, the read moves the lower collection-time bound down by that skew, so it stays bounded and keeps the server's rows, and the
/// answer carries <see cref="QueryStoreClockAheadNote"/>.
/// </summary>
public sealed partial class LocalDataService
{
    /// <summary>How far an interval's start may sit after its collection time before the top read's one-day collection floor misses it. The floor's own day.</summary>
    internal static readonly TimeSpan QueryStoreClockAheadSlack = TimeSpan.FromDays(1);

    /// <summary>
    /// How far the server's clock runs ahead of the store's, or null when it does not by more than <see cref="QueryStoreClockAheadSlack"/>, or the
    /// server has no row. Both arguments come from the server's newest collected rows.
    /// </summary>
    internal static TimeSpan? QueryStoreClockAhead(DateTime? newestCollection, DateTime? newestIntervalStart) =>
        newestCollection is { } collected && newestIntervalStart is { } started && started - collected > QueryStoreClockAheadSlack
            ? started - collected
            : null;

    /// <summary>The note a Query Store top answer carries when the server's clock runs ahead and its read's collection-time floor moved down by the skew (#10959).
    /// The first sentence is the one Darling's <c>get_query_store_top</c> gives. Lite has no summary route, so the second says what Lite did.</summary>
    internal static string QueryStoreClockAheadNote(string serverName, TimeSpan ahead)
    {
        var hours = Math.Round(ahead.TotalHours, 1).ToString(CultureInfo.InvariantCulture);
        return $"The clock of {serverName} runs about {hours} hours ahead of the store's: its newest Query Store interval starts that long after it was collected. "
            + "Its part of this window was read with the collection-time bound moved down by that long, which keeps those rows. The usual one-day bound would have dropped them.";
    }

    /// <summary>
    /// The collection-time floor of a Query Store read that places a row by its interval's start (#7776, #10959): the window's start less the
    /// one-day slack, less how far this server's clock runs ahead of ours (<see cref="ReadQueryStoreClockAheadAsync"/>). The top read, the strip,
    /// the item overlay and the duration trend all take their floor here, so a server whose clock runs ahead keeps its rows in each of them.
    /// </summary>
    internal async Task<DateTime> QueryStoreCollectionFloorAsync(int serverId, DateTime startTime, CancellationToken ct = default) =>
        startTime.AddDays(-1) - (await ReadQueryStoreClockAheadAsync(serverId, ct) ?? TimeSpan.Zero);

    /// <summary>
    /// The probe (#10959): the server's newest collected rows, from the hot table first. That is where the newest rows are, and it never opens an
    /// archive file. A server with no hot row (everything archived since its last collection) is probed in the view, which holds the archive:
    /// bounded by THIS server's newest archived row, since the archive's newest row of any server can be later than this server's last one, and a
    /// bound at that time would find none of this server's rows. Null: no row found, or the server's clock is not ahead.
    /// </summary>
    internal async Task<TimeSpan?> ReadQueryStoreClockAheadAsync(int serverId, CancellationToken ct = default)
    {
        var archiveNewest = (await GetArchiveSpanAsync("query_store_stats", "collection_time", ct))?.Newest;
        using var connection = await OpenConnectionAsync(timer: null, ct);

        var newest = await ReadNewestCollectedAsync(connection, serverId, LiteTextDimensions.HotSource("query_store_stats"), ct);
        if (newest.Collection is null && archiveNewest is not null)
        {
            newest = await ReadNewestCollectedAsync(connection, serverId, "v_query_store_stats", ct);
        }

        return QueryStoreClockAhead(newest.Collection, newest.IntervalStart);
    }

    /// <summary>One server's newest collection time, and the newest interval start among the rows collected within an hour of it. The hour is the
    /// read's own cycle: a collection pass stamps its rows within it, so no row of the newest pass is missed. The hour's lower bound is a scalar
    /// subquery, the same shape as the Darling raw probe (#10959). A server with no row gets one row of NULLs, which reads as no row found.</summary>
    private static async Task<(DateTime? Collection, DateTime? IntervalStart)> ReadNewestCollectedAsync(
        LockedConnection connection, int serverId, string relation, CancellationToken ct)
    {
        using var command = connection.CreateCommand();
        command.CommandText = SwapArchiveView(@"
SELECT MAX(s.collection_time), MAX(s.interval_start_time_utc)
FROM v_query_store_stats AS s
WHERE s.server_id = $1
AND   s.collection_time >=
      (
          SELECT MAX(n.collection_time)
          FROM v_query_store_stats AS n
          WHERE n.server_id = $1
      ) - INTERVAL '1 hour'", "query_store_stats", relation);
        command.Parameters.Add(new DuckDBParameter { Value = serverId });

        using var reader = await command.ExecuteProfiledReaderAsync("query-store-top-clock-ahead", ct);
        if (!await reader.ReadAsync(ct))
        {
            return (null, null);
        }

        return (reader.IsDBNull(0) ? null : reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1));
    }
}
