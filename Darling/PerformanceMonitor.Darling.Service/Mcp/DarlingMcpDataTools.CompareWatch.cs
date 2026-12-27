/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpDataTools
{
    /// <summary>What a half of the web's Compare says about how much of its window was collected (<see cref="WithCompareWatchAsync"/>).</summary>
    internal const string CompareWatchKey = "compare_watch";

    /// <summary>
    /// #13633: the databases whose Query Store stored nothing for a part of ($2, $3], by the hourly health captures. A state holds until the next
    /// capture. The day before the window gives the state at its start. $1 server_id, $4 database names or NULL.
    /// </summary>
    internal const string QueryStoreStoppedSql = """
        WITH captures AS
        (
            SELECT
                database_name, capture_time, UPPER(BTRIM(actual_state)) AS state,
                LEAD(capture_time) OVER by_time AS next_time,
                COALESCE(LAG(UPPER(BTRIM(actual_state))) OVER by_time, '') AS previous_state
            FROM collect.query_store_health
            WHERE server_id = $1
            AND   capture_time > $2 - INTERVAL '1 day'
            AND   capture_time < $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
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
            database_name, (ARRAY_AGG(state ORDER BY from_time DESC))[1], MIN(from_time), MAX(until_time), SUM(until_time - from_time),
            COUNT(*) FILTER (WHERE from_start OR previous_state NOT IN ('READ_ONLY', 'OFF', 'ERROR'))
        FROM stopped
        GROUP BY database_name
        ORDER BY database_name
        """;

    /// <summary>
    /// #13633: <paramref name="answer"/>, one half of the web's Compare, with <see cref="CompareWatchKey"/>: the shared rule (<see cref="ComparisonWatch"/>)
    /// over the window the answer names. A window that the store holds only from a later start on is judged from there, because the answer names that
    /// start itself. An answer without rows or without a named window is unchanged.
    /// </summary>
    internal static async Task<string> WithCompareWatchAsync(
        Task<string> answer, NpgsqlDataSource postgres, string? serverName, string collector, int hoursBack, DatabaseFilter databases, CancellationToken cancellationToken)
    {
        var text = await answer;
        if (JsonNode.Parse(text) is not JsonObject reply || (reply["queries"] ?? reply["procedures"]) is not JsonArray || ReplyTime(reply, WindowEndKey) is not { } end)
        {
            return text;
        }

        var start = end.AddHours(-((int?)reply["compared_hours"] ?? hoursBack));
        var heldInPart = (bool?)reply["window_truncated"] == true;
        if ((ReplyTime(reply, "counted_from") ?? (heldInPart ? ReplyTime(reply, "effective_start") : null)) is { } held && held > start && held < end)
        {
            start = held;
        }

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, serverName, cancellationToken);
        if (error != null)
        {
            return text;
        }

        var rolledUp = (string?)reply["tier_used"] == "hourly" || (string?)reply["history_source"] == "interval_table";
        var judging = CollectorWatchReader.JudgeAsync(
            postgres, resolved.ServerId, null, collector, start, end, overRows: true, heldElsewhere: rolledUp,
            spokenName: ComparisonWatch.SpokenCollector(collector), cancellationToken: cancellationToken);
        var stopped = collector == "query_store" ? await StoppedDatabasesAsync(postgres, resolved.ServerId, start, end, databases, cancellationToken) : new JsonArray();
        var verdict = await judging;
        /* The log can name the first run some seconds after the rows it stored. */
        var from = heldInPart && verdict.FromUtc is { } first && first > start && first - start < TimeSpan.FromMinutes(5) ? first : start;
        var watch = ComparisonWatch.Of(verdict, collector, (from, end));
        var said = stopped is null ? string.Join(" ", new[] { verdict.Sentence, "Whether each Query Store was writing could not be read." }.OfType<string>()) : verdict.Sentence;
        reply[CompareWatchKey] = new JsonObject
        {
            ["whole"] = verdict.IsAllClear && stopped is not null,
            ["sentence"] = said,
            ["executions"] = watch.Executions switch
            {
                ComparedExecutions.Whole => "whole",
                ComparedExecutions.PerHour => "per_hour",
                ComparedExecutions.Counts => "counts",
                ComparedExecutions.Blank => "blank",
                _ => "not_judged",
            },
            ["hours"] = watch.Hours,
            ["stopped_databases"] = stopped ?? new JsonArray(),
        };
        return reply.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary><see cref="QueryStoreStoppedSql"/> as the reply names it, or null when it could not be read. <c>from</c> and <c>until</c> are null at
    /// the window's own ends.</summary>
    private static async Task<JsonArray?> StoppedDatabasesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, DatabaseFilter databases, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand(QueryStoreStoppedSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, databases.Names is { Count: > 0 } names ? names.ToArray() : DBNull.Value);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            var stopped = new JsonArray();
            while (await reader.ReadAsync(cancellationToken))
            {
                var (from, until) = (reader.GetDateTime(2), reader.GetDateTime(3));
                stopped.Add(new JsonObject
                {
                    ["database_name"] = reader.GetString(0),
                    ["state"] = reader.GetString(1),
                    ["from"] = from > start ? WindowEndText(from) : null,
                    ["until"] = until < end ? WindowEndText(until) : null,
                    ["times"] = reader.GetInt64(5),
                    ["counts_compare"] = ComparisonWatch.StillCounts(reader.GetTimeSpan(4), (start, end)),
                });
            }

            return stopped;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            return null;
        }
    }
}
