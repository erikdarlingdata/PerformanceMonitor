/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Which servers' blocking and deadlock collectors watched a range to its end (#12948), in one read for every fleet card. A zero
/// count on a card is a measurement only for a pair in the answer.
/// </summary>
public static class CardWatchReader
{
    private sealed record WatchLayer(int? ServerId, string CollectorName, int? FrequencyMinutes, int? RunAtMinute) : IScheduleFrequencyOverride;

    private static readonly string[] s_cardCollectors = ["blocked_process_report", "dmv_blocking_snapshot", "deadlocks", "pg_database_stats"];

    private const string CardSchedulesSql = """
        SELECT server_id, collector_name, frequency_minutes
        FROM config.config_collector_schedules
        WHERE LOWER(collector_name) = ANY($1)
        """;

    /// <summary><see cref="CollectorWatchReader.WatchSql"/> once per server and collector: $1 server ids, $2 collectors, $3 start,
    /// $4 end, $5 gaps in minutes.</summary>
    private static readonly string s_cardWatchSql = $"""
        SELECT p.server_id, p.collector_name, w.*
        FROM unnest($1::integer[], $2::text[], $5::integer[]) AS p(server_id, collector_name, gap)
        CROSS JOIN LATERAL (
        {CollectorWatchReader.WatchSql
            .Replace("$1", "p.server_id", StringComparison.Ordinal)
            .Replace("$2", "p.collector_name", StringComparison.Ordinal)
            .Replace("$5", "p.gap", StringComparison.Ordinal)}
        ) AS w(ok_runs, other_runs, lost_runs, first_ok, last_ok, next_ok, rows_stored, hole_count, hole_from, hole_to, typical_minutes, last_other_status, last_other)
        """;

    /// <summary>The (server, collector) pairs that watched the range to its end. A failed read throws.</summary>
    public static async Task<IReadOnlySet<(int ServerId, string Collector)>> ReadAsync(
        NpgsqlDataSource postgres, IReadOnlyList<int> serverIds, DateTime startUtc, DateTime endUtc, int commandTimeoutSeconds,
        CancellationToken cancellationToken = default)
    {
        var watched = new HashSet<(int ServerId, string Collector)>();
        if (serverIds.Count == 0)
        {
            return watched;
        }

        var start = DateTime.SpecifyKind(startUtc, DateTimeKind.Utc);
        var end = DateTime.SpecifyKind(endUtc, DateTimeKind.Utc);
        var layers = new List<WatchLayer>();
        await using (var command = postgres.CreateCommand(CardSchedulesSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = s_cardCollectors });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                layers.Add(new WatchLayer(
                    reader.IsDBNull(0) ? null : reader.GetInt32(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetInt32(2), null));
            }
        }

        var asked = new Dictionary<(int ServerId, string Collector), int>();
        foreach (var serverId in serverIds.Distinct())
        {
            foreach (var collector in s_cardCollectors)
            {
                if (CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes(collector, serverId, layers) is int interval)
                {
                    asked[(serverId, collector)] = interval;
                }
            }
        }

        await using var watch = postgres.CreateCommand(s_cardWatchSql);
        watch.CommandTimeout = commandTimeoutSeconds;
        watch.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = asked.Keys.Select(k => k.ServerId).ToArray() });
        watch.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = asked.Keys.Select(k => k.Collector).ToArray() });
        AddTimestamp(watch, start);
        AddTimestamp(watch, end);
        watch.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = asked.Values.Select(i => (int)WatchedRange.Gap(start, end, i).TotalMinutes).ToArray() });
        await using var runs = await watch.ExecuteReaderAsync(cancellationToken);
        DateTime? At(int ordinal) => runs.IsDBNull(ordinal) ? null : DateTime.SpecifyKind(runs.GetDateTime(ordinal), DateTimeKind.Utc);
        while (await runs.ReadAsync(cancellationToken))
        {
            var key = (runs.GetInt32(0), runs.GetString(1));
            /* The purge check of a range past 24 hours is deadlock_source's, so the rows count as held from the start here (#12948). */
            var range = new WatchedRange(
                key.Item2, start, end, asked[key], CollectorWatchRules.CatchesUp(key.Item2),
                FirstOkUtc: At(5), LastOkUtc: At(6), NextOkUtc: At(7),
                OkRuns: runs.GetInt64(2), OtherRuns: runs.GetInt64(3), LostRuns: runs.GetInt64(4),
                HoleCount: runs.GetInt64(9), HoleFromUtc: At(10), HoleToUtc: At(11),
                TypicalMinutes: runs.IsDBNull(12) ? null : runs.GetDouble(12), HeldFromUtc: start);
            if (range.Judge().IsAllClear)
            {
                watched.Add(key);
            }
        }
        return watched;
    }

    /// <summary>Whether either blocking collector watched the range for the server.</summary>
    public static bool BlockingWatched(IReadOnlySet<(int ServerId, string Collector)> watched, int serverId) =>
        watched.Contains((serverId, "blocked_process_report")) || watched.Contains((serverId, "dmv_blocking_snapshot"));

    /// <summary>Whether the engine's deadlock collector watched the range for the server.</summary>
    public static bool DeadlocksWatched(IReadOnlySet<(int ServerId, string Collector)> watched, int serverId, bool isPostgres) =>
        watched.Contains((serverId, isPostgres ? "pg_database_stats" : "deadlocks"));

    private static void AddTimestamp(NpgsqlCommand command, DateTime utc) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(utc, DateTimeKind.Unspecified) });
}
