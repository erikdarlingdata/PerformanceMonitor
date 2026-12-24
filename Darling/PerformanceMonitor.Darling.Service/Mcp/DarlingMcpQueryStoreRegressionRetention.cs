/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #6829: the cause sentence of get_query_store_regressions' no-baseline answers when retention removed the baseline: the collector ran before the
/// baseline window began and the Query Store data starts after it. The floor is the oldest surviving row, so the sentences report where data starts
/// and never a retention figure. Both checks allow <see cref="DurationTrendRouting.TruncationSlack"/> (90 minutes).
/// </summary>
internal static class RetentionCause
{
    /// <summary>The server-wide answer. Null (keep the stock causes) unless the collector ran before the baseline window began and
    /// the data starts at or after the baseline window's end (less the slack), so the whole baseline window is older than what is kept.</summary>
    internal static async Task<string?> ForServerAsync(
        NpgsqlDataSource postgres, int serverId, DateTime baselineStart, DateTime baselineEnd, DateTime? floor, bool fromTables,
        CancellationToken cancellationToken)
    {
        if (floor is not { } kept || floor.Value + DurationTrendRouting.TruncationSlack < baselineEnd)
        {
            return null;
        }

        if (!await CollectedBeforeAsync(postgres, serverId, baselineStart, registrationStandsIn: false, cancellationToken))
        {
            return null;
        }

        /* A smaller hours_back moves the baseline window's END later (it ends where the recent window starts), so the end can pass the
           data's start. The baseline is then the partial span from there, never the whole 7 days, which the kept data cannot hold. */
        return $"The baseline window ({Date(baselineStart)} to {Date(baselineEnd)}) is older than this server's {DataKind(fromTables)}, which starts {Date(kept)}, "
            + $"so there is no baseline to compare against. An hours_back shorter than the span from {Date(kept)} to the window's end moves the baseline's end past that date, and the read then compares against the partial baseline from {Date(kept)} to that end.";
    }

    /// <summary>#6877: the answer for a window that ENDS before the kept data starts, which an <c>as_of</c> replay can ask for. Null unless the data
    /// starts at or after the window's end (less the slack). For a server monitored before the window began the sentence says the window's data
    /// may have been dropped by retention, never that it was. For any other it makes no such claim (#13018).</summary>
    internal static async Task<(string Message, DateTime Floor, bool MonitoredBefore)?> ForWindowAsync(
        NpgsqlDataSource postgres, int serverId, DateTime windowStart, DateTime windowEnd, DateTime? floor, bool fromTables,
        CancellationToken cancellationToken)
    {
        /* On the raw path the window-floor probe is no help for a window that ends before the data starts: with no row at or before
           the window's end it answers the server's registration date, which is older than the data, or nothing (#12963). So the server's oldest
           stored row is read here and stands for where the data starts. The table path's floor is the arms' own start, a real row. */
        if (!fromTables)
        {
            floor = await OldestRawAsync(postgres, serverId, cancellationToken);
        }

        if (floor is not { } kept || kept + DurationTrendRouting.TruncationSlack < windowEnd)
        {
            return null;
        }

        if (!await CollectedBeforeAsync(postgres, serverId, windowStart, registrationStandsIn: true, cancellationToken))
        {
            return (CollectorRuntimePrecondition.QueryStoreRangeBeforeHistoryMessage(windowStart, windowEnd, kept, DataKind(fromTables)), kept, false);
        }

        return ($"This window ({Date(windowStart)} to {Date(windowEnd)}) is older than this server's {DataKind(fromTables)}, which starts {Date(kept)}, "
            + "so there is nothing to compare. This server was already being monitored before this window began, so the window's data may have been dropped by retention. "
            + "get_collection_health shows whether the collector was running then.", kept, true);
    }

    private static async Task<DateTime?> OldestRawAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        await using var oldest = postgres.CreateCommand("SELECT min(collection_time) FROM collect.query_store_stats WHERE server_id = $1");
        oldest.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(oldest, serverId);
        return await oldest.ExecuteScalarAsync(cancellationToken) is DateTime first ? first : null;
    }

    /// <summary>
    /// #13018: the message of a plain Query Store read that found nothing, for a server with history outside the range, or null when the store holds
    /// none. <paramref name="tierFloor"/>: where the tier that answered starts. With <paramref name="fromRaw"/> the oldest raw row stands for it.
    /// </summary>
    internal static async Task<string?> OutsideHistoryAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime start, DateTime end, DateTime? tierFloor, bool fromRaw, WatchVerdict watched,
        CancellationToken cancellationToken)
    {
        if (!await DarlingTrendReader.HasAnyQueryStoreHistoryAsync(postgres, serverId, cancellationToken))
        {
            return null;
        }

        var historyStart = fromRaw ? await OldestRawAsync(postgres, serverId, cancellationToken) : tierFloor;
        return CollectorRuntimePrecondition.QueryStoreOutsideHistoryMessage(serverName, start, end, historyStart, DataKind(!fromRaw), watched.Sentence);
    }

    /// <summary>The answer for a database filter, reached only when the server has a baseline. The kept data starts inside the baseline
    /// window, so a database's older baseline may have been dropped, and the sentence says it may be that rather than that it is. Null
    /// unless the collector ran before the baseline window began and the data starts after its start.</summary>
    internal static async Task<string?> ForDatabaseAsync(
        NpgsqlDataSource postgres, int serverId, DateTime baselineStart, DateTime baselineEnd, DateTime? floor, bool fromTables,
        bool singleDatabase, CancellationToken cancellationToken)
    {
        if (!RawWindowFloor.IsTruncated(floor, baselineStart, QueryStoreRegressionRules.WindowFloorSlack) || floor is not { } kept)
        {
            return null;
        }

        if (!await CollectedBeforeAsync(postgres, serverId, baselineStart, registrationStandsIn: false, cancellationToken))
        {
            return null;
        }

        return $"This server's {DataKind(fromTables)} starts {Date(kept)} and the baseline window ({Date(baselineStart)} to {Date(baselineEnd)}) reaches back past that, "
            + $"so either {(singleDatabase ? "that database's" : "those databases'")} older baseline was dropped by retention or {(singleDatabase ? "it has" : "they have")} none older than what is kept.";
    }

    /// <summary>What the floor is the start of: "raw Query Store data" on the raw path, "Query Store history" where the per-interval tables served.</summary>
    private static string DataKind(bool fromTables) => fromTables ? "Query Store history" : "raw Query Store data";

    private static string Date(DateTime value) => value.ToString("MMM d", CultureInfo.InvariantCulture);

    /// <summary>True when the collection log holds a successful query_store run that collected rows at or before the baseline window's start plus
    /// the slack. Registration is not enough, because Query Store can be turned on weeks after a server is registered. The log keeps 60 days
    /// (<see cref="DarlingRetentionHorizons.CollectionLogRetentionDays"/>).
    /// <para>#6877: <paramref name="registrationStandsIn"/> is true only for <see cref="ForWindowAsync"/>, whose sentence claims no more than
    /// "monitored before the window". The other two say retention dropped the baseline, which registration does not support.</para></summary>
    private static async Task<bool> CollectedBeforeAsync(NpgsqlDataSource postgres, int serverId, DateTime baselineStart, bool registrationStandsIn, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(CollectedBeforeSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddText(command, "query_store");
        var cutoff = DateTime.SpecifyKind(baselineStart.Add(DurationTrendRouting.TruncationSlack), DateTimeKind.Unspecified);
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = cutoff });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DarlingRetentionHorizons.CollectionLogHorizon(DateTime.UtcNow) });
        DarlingMcpReadParameters.AddBoolean(command, registrationStandsIn);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>$1 server_id, $2 collector_name, $3 the latest run time that counts (naive UTC), $4 the collection log's horizon (naive UTC),
    /// $5 whether the registration date may stand in. #6877: for the window answer only, a window older than the log's horizon (60 days) cannot be answered by the log, whose rows aged out, so the server's oldest
    /// stored evidence stands in: the day it was added to monitoring (servers.created_date). That is weaker than a productive run, and
    /// is used only where the log cannot say, so a window the log still covers is never decided by it.</summary>
    internal const string CollectedBeforeSql = """
        SELECT EXISTS
        (
            SELECT 1
            FROM v_collection_log
            WHERE server_id = $1
            AND   collector_name = $2
            AND   status = 'SUCCESS'
            AND   rows_collected > 0
            AND   collection_time <= $3
        )
        OR
        (
            $5
            AND $3 < $4
            AND EXISTS
            (
                SELECT 1
                FROM servers
                WHERE server_id = $1
                AND   created_date <= $3
            )
        )
        """;
}
