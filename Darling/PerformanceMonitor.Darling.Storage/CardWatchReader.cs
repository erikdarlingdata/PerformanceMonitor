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

    private static readonly string[] s_cardCollectors = ["blocked_process_report", "dmv_blocking_snapshot", "deadlocks", "pg_blocking", "pg_database_stats"];

    private const string CardSchedulesSql = """
        SELECT server_id, collector_name, frequency_minutes
        FROM config.config_collector_schedules
        WHERE LOWER(collector_name) = ANY($1)
        """;

    private const string AddedSql = "SELECT server_id, created_date FROM collect.servers WHERE server_id = ANY($1) AND created_date IS NOT NULL";

    /// <summary><see cref="CollectorWatchReader.WatchSql"/> once per server and collector: $1 server ids, $2 collectors, $3 starts,
    /// $4 end, $5 gaps in minutes.</summary>
    private static readonly string s_cardWatchSql = $"""
        SELECT p.server_id, p.collector_name, w.*
        FROM unnest($1::integer[], $2::text[], $3::timestamp[], $5::integer[]) AS p(server_id, collector_name, start_at, gap)
        CROSS JOIN LATERAL (
        {CollectorWatchReader.WatchSql
            .Replace("$1", "p.server_id", StringComparison.Ordinal)
            .Replace("$2", "p.collector_name", StringComparison.Ordinal)
            .Replace("$3", "p.start_at", StringComparison.Ordinal)
            .Replace("$5", "p.gap", StringComparison.Ordinal)}
        ) AS w(ok_runs, other_runs, lost_runs, first_ok, last_ok, next_ok, rows_stored, hole_count, hole_from, hole_to, typical_minutes, last_other_status, last_other)
        """;

    /// <summary><see cref="CollectorWatchReader.PriorRunSql"/> once per server and collector: $1 server ids, $2 collectors, $3 starts,
    /// $4 the runs that can have caught up.</summary>
    private static readonly string s_cardPriorRunSql = $"""
        SELECT p.server_id, p.collector_name, w.prior_ok
        FROM unnest($1::integer[], $2::text[], $3::timestamp[], $4::timestamp[]) AS p(server_id, collector_name, start_at, caught_up_at)
        CROSS JOIN LATERAL (
        {CollectorWatchReader.PriorRunSql
            .Replace("$1", "p.server_id", StringComparison.Ordinal)
            .Replace("$2", "p.collector_name", StringComparison.Ordinal)
            .Replace("$3", "p.start_at", StringComparison.Ordinal)
            .Replace("$4", "p.caught_up_at", StringComparison.Ordinal)}
        ) AS w(prior_ok, lost)
        WHERE NOT w.lost
        """;

    /// <summary>The (server, collector) pairs that watched the range to its end. <paramref name="postgresIds"/> names the PostgreSQL
    /// servers among <paramref name="serverIds"/>: a server is asked only for its own engine's collectors. A failed read throws.</summary>
    public static async Task<IReadOnlySet<(int ServerId, string Collector)>> ReadAsync(
        NpgsqlDataSource postgres, IReadOnlyList<int> serverIds, IReadOnlySet<int> postgresIds, DateTime startUtc, DateTime endUtc, int commandTimeoutSeconds,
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

        /* A server added inside the card's range is judged from then on (#12948). */
        var starts = serverIds.Distinct().ToDictionary(id => id, _ => start);
        await using (var command = postgres.CreateCommand(AddedSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = starts.Keys.ToArray() });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var added = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
                if (added > start)
                {
                    starts[reader.GetInt32(0)] = added;
                }
            }
        }

        var asked = new Dictionary<(int ServerId, string Collector), int>();
        foreach (var serverId in starts.Keys)
        {
            foreach (var collector in s_cardCollectors.Where(c => c.StartsWith("pg_", StringComparison.Ordinal) == postgresIds.Contains(serverId)))
            {
                if (CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes(collector, serverId, layers) is int interval)
                {
                    asked[(serverId, collector)] = interval;
                }
            }
        }

        var ranges = new Dictionary<(int ServerId, string Collector), WatchedRange>();
        await using (var watch = postgres.CreateCommand(s_cardWatchSql))
        {
            watch.CommandTimeout = commandTimeoutSeconds;
            AddPairs(watch, asked.Keys);
            AddTimestamps(watch, asked.Keys.Select(k => starts[k.ServerId]));
            AddTimestamp(watch, end);
            watch.Parameters.Add(new NpgsqlParameter<int[]>
            {
                TypedValue = asked.Select(a => (int)WatchedRange.Gap(starts[a.Key.ServerId], end, a.Value).TotalMinutes).ToArray(),
            });
            await using var runs = await watch.ExecuteReaderAsync(cancellationToken);
            DateTime? At(int ordinal) => runs.IsDBNull(ordinal) ? null : DateTime.SpecifyKind(runs.GetDateTime(ordinal), DateTimeKind.Utc);
            while (await runs.ReadAsync(cancellationToken))
            {
                var key = (runs.GetInt32(0), runs.GetString(1));
                /* The purge check of a range past 24 hours is deadlock_source's, so the rows count as held from the start here (#12948). */
                ranges[key] = new WatchedRange(
                    key.Item2, starts[key.Item1], end, asked[key], CollectorWatchRules.CatchesUp(key.Item2),
                    FirstOkUtc: At(5), LastOkUtc: At(6), NextOkUtc: At(7),
                    OkRuns: runs.GetInt64(2), OtherRuns: runs.GetInt64(3), LostRuns: runs.GetInt64(4),
                    HoleCount: runs.GetInt64(9), HoleFromUtc: At(10), HoleToUtc: At(11),
                    TypicalMinutes: runs.IsDBNull(12) ? null : runs.GetDouble(12), HeldFromUtc: starts[key.Item1],
                    MaxCatchup: CollectorWatchRules.MaxCatchup(key.Item2));
            }
        }

        var late = ranges.Where(r => r.Value.NeedsPriorRun).ToList();
        if (late.Count > 0)
        {
            await using var prior = postgres.CreateCommand(s_cardPriorRunSql);
            prior.CommandTimeout = commandTimeoutSeconds;
            AddPairs(prior, late.Select(r => r.Key));
            AddTimestamps(prior, late.Select(r => r.Value.StartUtc));
            AddTimestamps(prior, late.Select(r => r.Value.FirstCatchUpUtc!.Value));
            await using var reader = await prior.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var key = (reader.GetInt32(0), reader.GetString(1));
                ranges[key] = ranges[key] with { PriorOkUtc = DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc) };
            }
        }

        watched.UnionWith(ranges.Where(r => r.Value.Judge().IsAllClear).Select(r => r.Key));
        return watched;
    }

    /// <summary>Whether one of the engine's blocking collectors watched the range for the server.</summary>
    public static bool BlockingWatched(IReadOnlySet<(int ServerId, string Collector)> watched, int serverId, bool isPostgres) =>
        isPostgres
            ? watched.Contains((serverId, "pg_blocking"))
            : watched.Contains((serverId, "blocked_process_report")) || watched.Contains((serverId, "dmv_blocking_snapshot"));

    /// <summary>Whether the engine's deadlock collector watched the range for the server.</summary>
    public static bool DeadlocksWatched(IReadOnlySet<(int ServerId, string Collector)> watched, int serverId, bool isPostgres) =>
        watched.Contains((serverId, isPostgres ? "pg_database_stats" : "deadlocks"));

    private static void AddPairs(NpgsqlCommand command, IEnumerable<(int ServerId, string Collector)> pairs)
    {
        var keys = pairs.ToList();
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = keys.Select(k => k.ServerId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = keys.Select(k => k.Collector).ToArray() });
    }

    private static void AddTimestamps(NpgsqlCommand command, IEnumerable<DateTime> utc) =>
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp,
            Value = utc.Select(t => DateTime.SpecifyKind(t, DateTimeKind.Unspecified)).ToArray(),
        });

    private static void AddTimestamp(NpgsqlCommand command, DateTime utc) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(utc, DateTimeKind.Unspecified) });
}
