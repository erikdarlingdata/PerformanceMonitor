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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>#12948: what an empty screen may claim, from the runs of the collector behind it.</summary>
public sealed partial class ViewerDataService
{
    private const string EmptyClaimTimeFormat = "yyyy-MM-dd HH:mm:ss";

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

    /// <summary>
    /// Stamps whether the Overview's window was watched to its end, from one read for every card. A failed read stamps "not
    /// watched": it shows nothing about the window.
    /// </summary>
    public async Task<Action<ServerSummaryItem>> ReadCardsWatchedAsync(IReadOnlyList<int> serverIds, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var watched = new HashSet<(int ServerId, string Collector)>();
        try
        {
            await ReadCardsWatchedIntoAsync(watched, serverIds.Distinct().ToList(), nowUtc, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            watched.Clear();
            ViewerLogger.Warn("Overview", $"watched window read failed, zero blocking and deadlock counts show as --: {ex.Message}");
        }

        return card =>
        {
            bool Has(string collector) => watched.Contains((card.ServerId, collector));
            card.BlockingWatched = Has("blocked_process_report") || Has("dmv_blocking_snapshot");
            card.DeadlocksWatched = Has(card.IsPostgres ? "pg_database_stats" : "deadlocks");
        };
    }

    private async Task ReadCardsWatchedIntoAsync(
        HashSet<(int ServerId, string Collector)> watched, List<int> serverIds, DateTime nowUtc, CancellationToken cancellationToken)
    {
        if (serverIds.Count == 0)
        {
            return;
        }

        var end = DateTime.SpecifyKind(nowUtc, DateTimeKind.Utc);
        var start = end - ServerHealthThresholds.DeadlockRateMinimumWindow;
        var layers = new List<WatchLayer>();
        await using (var command = _dataSource.CreateCommand(CardSchedulesSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = s_cardCollectors });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                layers.Add(new WatchLayer(
                    reader.IsDBNull(0) ? null : reader.GetInt32(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetInt32(2), null));
            }
        }

        var asked = new Dictionary<(int ServerId, string Collector), int>();
        foreach (var serverId in serverIds)
        {
            foreach (var collector in s_cardCollectors)
            {
                if (CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes(collector, serverId, layers) is int interval)
                {
                    asked[(serverId, collector)] = interval;
                }
            }
        }

        await using var watch = _dataSource.CreateCommand(s_cardWatchSql);
        watch.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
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
            /* The window is one hour, far inside every retention setting, so its rows are held from the start. */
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
    }

    /// <summary>The Job History sentence for a range not watched to its end, or null. At All Servers it names the first such server.</summary>
    internal async Task<string?> JobHistoryEmptyClaimAsync(
        int? pickedServerId, JobHistoryServers? servers, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        bool HasNoCollector(int id) => servers is not null
            && (servers.AzureSqlDatabaseIds.Contains(id) || servers.EngineGapNotes?.ContainsKey(id) == true);

        if (pickedServerId is int picked)
        {
            return HasNoCollector(picked) ? null : (await JudgeJobHistoryAsync(picked, startUtc, endUtc, cancellationToken)).Sentence;
        }

        foreach (var server in servers?.Choices ?? [])
        {
            if (!HasNoCollector(server.ServerId)
                && (await JudgeJobHistoryAsync(server.ServerId, startUtc, endUtc, cancellationToken)).Sentence is { } sentence)
            {
                return $"{server.ServerName}: {sentence}";
            }
        }

        return null;
    }

    /// <summary>The tab lists several servers, so its sentence takes the clock a fleet-wide row takes.</summary>
    private Task<WatchVerdict> JudgeJobHistoryAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken) =>
        CollectorWatchReader.JudgeAsync(
            _dataSource, serverId, null, "job_history", startUtc, endUtc,
            at => ViewerTimeHelper.FormatFleetWide(at, EmptyClaimTimeFormat),
            onFailure: ex => ViewerLogger.Warn("Job History", $"watched range read failed: {ex.Message}"), cancellationToken: cancellationToken);

    /// <summary>
    /// The sentence for a range in which no run of <paramref name="collectorName"/> succeeded, or null. The relations behind these
    /// screens can lose raw rows the run history still lists (#12963), so no other verdict is shown here.
    /// </summary>
    internal async Task<string?> NoGoodRunClaimAsync(
        int serverId, string collectorName, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var verdict = await CollectorWatchReader.JudgeAsync(
            _dataSource, serverId, null, collectorName, startUtc, endUtc,
            at => ViewerTimeHelper.FormatForDisplay(at, EmptyClaimTimeFormat),
            onFailure: ex => ViewerLogger.Warn("Viewer", $"{collectorName} watched range read failed: {ex.Message}"), cancellationToken: cancellationToken);
        return verdict.Kind is WatchKind.EveryRunFailed or WatchKind.NotWatched ? verdict.Sentence : null;
    }

    private const string TraceFlagRunFactsSql = """
        SELECT COUNT(*) OVER (), collection_time, COALESCE(rows_collected, 0)::bigint
        FROM collect.collection_log
        WHERE server_id = $1
        AND   collector_name = 'trace_flags'
        AND   status = 'SUCCESS'
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>The Trace Flags grid's sentence when no successful run shows that no flag is enabled, or null when one does.</summary>
    internal async Task<string?> TraceFlagsEmptyClaimAsync(int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(TraceFlagRunFactsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var facts = await reader.ReadAsync(cancellationToken)
            ? new CollectorRunFacts(reader.GetInt64(0), null, DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc), reader.GetInt64(2))
            : CollectorRunFacts.None;
        var (status, message) = facts.TraceFlagsEmpty();
        return status == "empty" ? null : message;
    }
}
