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

    private const string RunTimesSql = """
        SELECT server_id, collector_name, run_at_minute
        FROM config.config_collector_run_times
        WHERE LOWER(collector_name) = ANY($1)
        """;

    private const string AddedSql = "SELECT server_id, created_date FROM collect.servers WHERE server_id = ANY($1)";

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
        ) AS w(ok_runs, other_runs, lost_runs, first_ok, last_ok, next_ok, rows_stored, hole_count, hole_from, hole_to, typical_minutes, last_other_status, last_other,
               first_ok_fresh, next_ok_fresh, fresh_hole_count, fresh_hole_from, fresh_hole_to)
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

        var pairs = serverIds.Distinct().SelectMany(id => s_cardCollectors
            .Where(c => c.StartsWith("pg_", StringComparison.Ordinal) == postgresIds.Contains(id)).Select(c => (id, c))).ToList();
        var ranges = await ReadRangesAsync(postgres, pairs, startUtc, endUtc, startWhenAdded: true, commandTimeoutSeconds, cancellationToken);
        watched.UnionWith(ranges.Where(r => r.Value.Judge().IsAllClear).Select(r => r.Key));
        return watched;
    }

    /// <summary>
    /// The facts <see cref="CollectorWatchReader.ReadAsync"/> gives for one pair, for many in one read (#12948). A pair nobody knows is not in
    /// the answer. <paramref name="startWhenAdded"/> judges a server added inside the range from then on and takes its rows as held.
    /// Without it the range keeps its start and <c>HeldFromUtc</c> stays unasked.
    /// </summary>
    public static async Task<IReadOnlyDictionary<(int ServerId, string Collector), WatchedRange>> ReadRangesAsync(
        NpgsqlDataSource postgres, IReadOnlyCollection<(int ServerId, string Collector)> pairs, DateTime startUtc, DateTime endUtc,
        bool startWhenAdded, int commandTimeoutSeconds, CancellationToken cancellationToken = default)
    {
        var ranges = new Dictionary<(int ServerId, string Collector), WatchedRange>();
        if (pairs.Count == 0)
        {
            return ranges;
        }

        var now = DateTime.UtcNow;
        var start = DateTime.SpecifyKind(startUtc, DateTimeKind.Utc);
        var end = DateTime.SpecifyKind(endUtc, DateTimeKind.Utc);
        if (!startWhenAdded)
        {
            end = WatchedRange.ClipEnd(end, now);
        }

        var collectors = pairs.Select(p => p.Collector).Distinct().ToArray();
        var layers = new List<WatchLayer>();
        await using (var command = postgres.CreateCommand(CardSchedulesSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = collectors });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                layers.Add(new WatchLayer(
                    reader.IsDBNull(0) ? null : reader.GetInt32(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetInt32(2), null));
            }
        }

        try
        {
            await using var command = postgres.CreateCommand(RunTimesSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = collectors });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                int? serverId = reader.IsDBNull(0) ? null : reader.GetInt32(0);
                var name = reader.GetString(1);
                int? minute = reader.IsDBNull(2) ? null : Convert.ToInt32(reader.GetValue(2), System.Globalization.CultureInfo.InvariantCulture);
                var at = layers.FindIndex(l => l.ServerId == serverId && string.Equals(l.CollectorName, name, StringComparison.OrdinalIgnoreCase));
                if (at >= 0)
                {
                    layers[at] = layers[at] with { RunAtMinute = minute };
                }
                else
                {
                    layers.Add(new WatchLayer(serverId, name, null, minute));
                }
            }
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InsufficientPrivilege)
        {
            /* A store the service has not migrated yet has no run times. */
        }

        /* A server added inside the card's range is judged from then on (#12948). */
        var starts = pairs.Select(p => p.ServerId).Distinct().ToDictionary(id => id, _ => start);
        var addedAt = new Dictionary<int, DateTime?>();
        await using (var command = postgres.CreateCommand(AddedSql))
        {
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = starts.Keys.ToArray() });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                DateTime? added = reader.IsDBNull(1) ? null : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
                addedAt[reader.GetInt32(0)] = added;
                if (startWhenAdded && added > start)
                {
                    starts[reader.GetInt32(0)] = added.Value;
                }
            }
        }

        var asked = new Dictionary<(int ServerId, string Collector), int>();
        foreach (var (serverId, collector) in pairs)
        {
            if ((startWhenAdded || addedAt.ContainsKey(serverId))
                && CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes(collector, serverId, layers) is int interval)
            {
                asked[(serverId, collector)] = interval;
            }
        }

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
                    TypicalMinutes: runs.IsDBNull(12) ? null : runs.GetDouble(12), HeldFromUtc: startWhenAdded ? starts[key.Item1] : null,
                    MaxCatchup: CollectorWatchRules.MaxCatchup(key.Item2),
                    FirstOkFresh: runs.GetBoolean(15), NextOkFresh: runs.GetBoolean(16),
                    FreshHoleCount: runs.GetInt64(17), FreshHoleFromUtc: At(18), FreshHoleToUtc: At(19));
                if (!startWhenAdded)
                {
                    ranges[key] = ranges[key] with
                    {
                        LogFromUtc = now.AddDays(-DarlingRetentionHorizons.CollectionLogRetentionDays),
                        ServerAddedUtc = addedAt[key.Item1],
                        RowsStored = runs.IsDBNull(8) ? null : runs.GetInt64(8),
                        LastOtherStatus = runs.IsDBNull(13) ? null : runs.GetString(13),
                        LastOtherUtc = At(14),
                    };
                }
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

        return ranges;
    }

    /// <summary>
    /// <see cref="CollectorWatchReader.JudgeAsync"/> for many pairs in one read (#12948). A pair <paramref name="heldElsewhere"/> names is served
    /// by a rollup or an interval table, so its runs alone decide. Only a pair whose runs stored rows is asked where those rows start, four at
    /// a time, so a fleet read does not take the whole connection pool. A failed read gives no pair a verdict.
    /// </summary>
    public static async Task<IReadOnlyDictionary<(int ServerId, string Collector), WatchVerdict>> JudgePairsAsync(
        NpgsqlDataSource postgres, IReadOnlyCollection<(int ServerId, string Collector)> pairs, Func<int, string, bool> heldElsewhere,
        DateTime startUtc, DateTime endUtc, int commandTimeoutSeconds, Func<DateTime, string>? formatTime = null,
        Action<Exception>? onFailure = null, bool overRows = false, CancellationToken cancellationToken = default)
    {
        var verdicts = new Dictionary<(int ServerId, string Collector), WatchVerdict>();
        try
        {
            var ranges = await ReadRangesAsync(postgres, pairs, startUtc, endUtc, startWhenAdded: false, commandTimeoutSeconds, cancellationToken);
            var stored = new List<(int ServerId, string Collector)>();
            foreach (var (key, range) in ranges)
            {
                if (heldElsewhere(key.ServerId, key.Collector))
                {
                    verdicts[key] = (range with { HeldFromUtc = range.StartUtc }).Judge(formatTime, overRows);
                }
                else if (range is { RowsStored: 0 } || (range.LastOkUtc ?? range.PriorOkUtc) is null)
                {
                    verdicts[key] = range.Judge(formatTime, overRows);
                }
                else
                {
                    stored.Add(key);
                }
            }

            foreach (var part in stored.Chunk(4))
            {
                var judged = await Task.WhenAll(part.Select(k => CollectorWatchReader.JudgeAsync(
                    postgres, k.ServerId, null, k.Collector, startUtc, endUtc, formatTime, overRows, onFailure: onFailure, cancellationToken: cancellationToken)));
                for (var i = 0; i < part.Length; i++)
                {
                    verdicts[part[i]] = judged[i];
                }
            }
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            onFailure?.Invoke(ex);
        }

        return verdicts;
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
