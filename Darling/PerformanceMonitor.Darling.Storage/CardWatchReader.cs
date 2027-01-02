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

    private static readonly string[] s_dayCollectors = ["blocked_process_report", "dmv_blocking_snapshot", "deadlocks"];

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

    private const string ServersSql = "SELECT server_id, created_date, sql_engine_edition FROM collect.servers WHERE server_id = ANY($1)";

    /// <summary>One range one collector is asked about.</summary>
    private readonly record struct Span(int ServerId, string Collector, DateTime StartUtc, DateTime EndUtc);

    /// <summary><see cref="CollectorWatchReader.WatchSql"/> once per span, its position last: $1 server ids, $2 collectors, $3 starts,
    /// $4 ends, $5 gaps in minutes. $6 and $7 bound the runs of every span: the planner does not know a span's own range, so without them it
    /// opens every chunk (#13080).</summary>
    private static readonly string s_cardWatchSql = $"""
        SELECT w.*, p.at
        FROM unnest($1::integer[], $2::text[], $3::timestamp[], $4::timestamp[], $5::integer[]) WITH ORDINALITY
            AS p(server_id, collector_name, start_at, end_at, gap, at)
        CROSS JOIN LATERAL (
        {CollectorWatchReader.WatchSql
            .Replace("WHERE server_id = $1", "WHERE collection_time > $6 AND collection_time <= $7 AND server_id = $1", StringComparison.Ordinal)
            .Replace("$1", "p.server_id", StringComparison.Ordinal)
            .Replace("$2", "p.collector_name", StringComparison.Ordinal)
            .Replace("$3", "p.start_at", StringComparison.Ordinal)
            .Replace("$4", "p.end_at", StringComparison.Ordinal)
            .Replace("$5", "p.gap", StringComparison.Ordinal)}
        ) AS w(ok_runs, other_runs, lost_runs, first_ok, last_ok, next_ok, rows_stored, hole_count, hole_from, hole_to, typical_minutes, last_other_status, last_other,
               first_ok_fresh, next_ok_fresh, fresh_hole_count, fresh_hole_from, fresh_hole_to, refused_rows_stored,
               hole_total, fresh_hole_total)
        """;

    /// <summary>The answer of <see cref="s_cardWatchSql"/> with the runs of all spans read once: the read per span takes a collector's scattered
    /// pages one after the other, and this one asks for many ahead (#14243). $1 to $7 are the same, $8 the distinct collectors.</summary>
    private static readonly string s_cardWatchOneReadSql = $"""
        WITH spans AS (
            SELECT *
            FROM unnest($1::integer[], $2::text[], $3::timestamp[], $4::timestamp[], $5::integer[]) WITH ORDINALITY
                AS p(server_id, collector_name, start_at, end_at, gap, at)
        ), l AS MATERIALIZED (
            SELECT server_id, collector_name, collection_time AS t, status AS s, rows_collected AS n, {CollectorWatchRules.GoodRunPredicateSql} AS ok,
                   {CollectorWatchRules.LostRunPredicateSql} AS lost,
                   {CollectorWatchRules.RestartedRunPredicateSql} AS fresh
            FROM collect.collection_log
            WHERE collection_time > $6
            AND   collection_time <= $7
            AND   server_id = ANY($1::integer[])
            AND   collector_name = ANY($8::text[])
        ), ok AS (
            SELECT p.at, p.start_at, p.end_at, p.gap, l.t, CASE WHEN NOT l.ok THEN l.s END AS s, l.n, l.ok, l.lost, l.fresh,
                   l.t > p.start_at AND l.t <= p.end_at AS i
            FROM spans AS p
            LEFT JOIN l
              ON  l.server_id = p.server_id
              AND l.collector_name = p.collector_name
              AND l.t > p.start_at - make_interval(mins => p.gap)
              AND l.t <= p.end_at + make_interval(mins => p.gap)

        {CollectorWatchReader.WatchSumsSql
            .Replace("OVER (ORDER BY", "OVER (PARTITION BY at ORDER BY", StringComparison.Ordinal)
            .Replace("OVER ()", "OVER (PARTITION BY at)", StringComparison.Ordinal)
            .Replace("FROM g", ", at FROM g GROUP BY at", StringComparison.Ordinal)
            .Replace("$3", "start_at", StringComparison.Ordinal)
            .Replace("$4", "end_at", StringComparison.Ordinal)
            .Replace("$5", "gap", StringComparison.Ordinal)}
        """;

    /// <summary><see cref="CollectorWatchReader.PriorRunSql"/> once per span, its position first: $1 server ids, $2 collectors, $3 starts,
    /// $4 the runs that can have caught up, $5 and $6 the bounds of every span's runs (#13080).</summary>
    private static readonly string s_cardPriorRunSql = $"""
        SELECT p.at, w.prior_ok
        FROM unnest($1::integer[], $2::text[], $3::timestamp[], $4::timestamp[]) WITH ORDINALITY
            AS p(server_id, collector_name, start_at, caught_up_at, at)
        CROSS JOIN LATERAL (
        {CollectorWatchReader.PriorRunSql
            .Replace("WHERE server_id = $1", "WHERE collection_time >= $5 AND collection_time <= $6 AND server_id = $1", StringComparison.Ordinal)
            .Replace("$1", "p.server_id", StringComparison.Ordinal)
            .Replace("$2", "p.collector_name", StringComparison.Ordinal)
            .Replace("$3", "p.start_at", StringComparison.Ordinal)
            .Replace("$4", "p.caught_up_at", StringComparison.Ordinal)}
        ) AS w(prior_ok, lost)
        WHERE NOT w.lost
        """;

    /// <summary><see cref="CollectorWatchReader.LaterRunSql"/> once per span, its position first: $1 server ids, $2 collectors, $3 ends,
    /// $4 how far to look, $5 and $6 the bounds of every span's runs (#13645).</summary>
    private static readonly string s_cardLaterRunSql = $"""
        SELECT p.at, w.next_ok, w.fresh
        FROM unnest($1::integer[], $2::text[], $3::timestamp[], $4::timestamp[]) WITH ORDINALITY
            AS p(server_id, collector_name, end_at, until_at, at)
        CROSS JOIN LATERAL (
        {CollectorWatchReader.LaterRunSql
            .Replace("WHERE server_id = $1", "WHERE collection_time > $5 AND collection_time <= $6 AND server_id = $1", StringComparison.Ordinal)
            .Replace("$1", "p.server_id", StringComparison.Ordinal)
            .Replace("$2", "p.collector_name", StringComparison.Ordinal)
            .Replace("$3", "p.end_at", StringComparison.Ordinal)
            .Replace("$4", "p.until_at", StringComparison.Ordinal)}
        ) AS w(next_ok, fresh, lost)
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
        var now = DateTime.UtcNow;
        var start = DateTime.SpecifyKind(startUtc, DateTimeKind.Utc);
        var end = DateTime.SpecifyKind(endUtc, DateTimeKind.Utc);
        if (!startWhenAdded)
        {
            end = WatchedRange.ClipEnd(end, now);
        }

        var ranges = await ReadSpansAsync(
            postgres, [.. pairs.Select(p => new Span(p.ServerId, p.Collector, start, end))], now, startWhenAdded, oneRead: true, commandTimeoutSeconds,
            cancellationToken);
        return ranges.ToDictionary(r => (r.Key.ServerId, r.Key.Collector), r => r.Value);
    }

    /// <summary>
    /// The UTC days of [<paramref name="fromDate"/>, <paramref name="toDate"/>) that a read of the range can return with their rows still held:
    /// from the retention horizon's day to the day of <paramref name="referenceUtc"/>. They are known before the range is read (#14294).
    /// </summary>
    public static IReadOnlyList<DateTime> DaysToJudge(DateTime fromDate, DateTime toDate, DateTime retentionHorizon, DateTime referenceUtc)
    {
        var days = new List<DateTime>();
        for (var day = fromDate.Date > retentionHorizon.Date ? fromDate.Date : retentionHorizon.Date; day < toDate.Date && day <= referenceUtc.Date; day = day.AddDays(1))
        {
            days.Add(day);
        }

        return days;
    }

    /// <summary>
    /// Runs <paramref name="judgeDays"/> beside <paramref name="readRange"/> (#14294). When the range read fails, the other one is cancelled and
    /// has ended before the range read's exception comes out. The range read starts first, so on a small pool it is first in line for a connection.
    /// </summary>
    public static async Task<(TRange Range, IReadOnlyDictionary<DateTime, DailySummaryWatch> Watches)> JudgeBesideAsync<TRange>(
        Func<Task<TRange>> readRange, Func<CancellationToken, Task<IReadOnlyDictionary<DateTime, DailySummaryWatch>>> judgeDays,
        CancellationToken cancellationToken)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var reading = readRange();
        var judging = judgeDays(stop.Token);
        try
        {
            var range = await reading;
            return (range, await judging);
        }
        catch
        {
            await stop.CancelAsync();
            await ((Task)judging).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ContinueOnCapturedContext);
            throw;
        }
    }

    /// <summary>
    /// What the blocking and deadlock collectors watched of each UTC day, in one read for all days (#13018). The runs alone decide: the
    /// caller asks only for days inside the retention horizon, whose rows are held. A day that starts after now or
    /// <paramref name="referenceUtc"/> is not in the answer, and a failed read gives no day one.
    /// </summary>
    public static async Task<IReadOnlyDictionary<DateTime, DailySummaryWatch>> JudgeDaysAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<DateTime> days, DateTime referenceUtc, int commandTimeoutSeconds,
        Func<DateTime, string>? formatTime = null, Action<Exception>? onFailure = null, CancellationToken cancellationToken = default)
    {
        var watches = new Dictionary<DateTime, DailySummaryWatch>();
        try
        {
            var now = DateTime.UtcNow;
            var last = WatchedRange.ClipEnd(DateTime.SpecifyKind(referenceUtc, DateTimeKind.Utc), now);
            var asked = days.Select(d => DateTime.SpecifyKind(d.Date, DateTimeKind.Utc)).Distinct().Where(d => d < last).ToList();
            if (asked.Count == 0)
            {
                return watches;
            }

            var gatedRead = FleetEngineGatedCollectors.ReadAsync(postgres, commandTimeoutSeconds, cancellationToken);
            var rangesRead = ReadSpansAsync(
                postgres,
                [.. asked.SelectMany(day => s_dayCollectors.Select(c => new Span(serverId, c, day, WatchedRange.ClipEnd(day.AddDays(1), last))))],
                now, startWhenAdded: false, oneRead: false, commandTimeoutSeconds, cancellationToken);
            await Task.WhenAll(gatedRead, rangesRead);
            var verdicts = (await rangesRead).ToDictionary(
                r => (r.Key.StartUtc, r.Key.Collector), r => (r.Value with { HeldFromUtc = r.Value.StartUtc }).Judge(formatTime, overRows: true));
            var gated = (await gatedRead).GetValueOrDefault(serverId);
            WatchVerdict? Verdict(DateTime day, string collector)
            {
                var verdict = verdicts.GetValueOrDefault((day, collector));
                return gated?.Contains(collector) == true && verdict is not { IsAllClear: true } ? WatchVerdict.NotRunByEngine(collector) : verdict;
            }

            /* Either keeps its first argument on a tie, so a collector somebody can fix goes before one the engine does not run (#13018). */
            var (first, second) = gated?.Contains("blocked_process_report") == true
                ? ("dmv_blocking_snapshot", "blocked_process_report")
                : ("blocked_process_report", "dmv_blocking_snapshot");
            foreach (var day in asked)
            {
                var a = Verdict(day, first);
                var b = Verdict(day, second);
                watches[day] = new DailySummaryWatch(
                    a is not null && b is not null ? WatchVerdict.Either(a, b) : a ?? b,
                    Verdict(day, "deadlocks"))
                {
                    BlockingReports = Verdict(day, "blocked_process_report"),
                    BlockingSnapshots = Verdict(day, "dmv_blocking_snapshot"),
                };
            }
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            onFailure?.Invoke(ex);
        }

        return watches;
    }

    private static async Task<List<WatchLayer>> ReadSchedulesAsync(
        NpgsqlDataSource postgres, string[] collectors, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var layers = new List<WatchLayer>();
        await using var command = postgres.CreateCommand(CardSchedulesSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = collectors });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            layers.Add(new WatchLayer(
                reader.IsDBNull(0) ? null : reader.GetInt32(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetInt32(2), null));
        }

        return layers;
    }

    private static async Task<List<(int? ServerId, string Collector, int? Minute)>> ReadRunTimesAsync(
        NpgsqlDataSource postgres, string[] collectors, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var runTimes = new List<(int? ServerId, string Collector, int? Minute)>();
        try
        {
            await using var command = postgres.CreateCommand(RunTimesSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = collectors });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                runTimes.Add((
                    reader.IsDBNull(0) ? null : reader.GetInt32(0), reader.GetString(1),
                    reader.IsDBNull(2) ? null : Convert.ToInt32(reader.GetValue(2), System.Globalization.CultureInfo.InvariantCulture)));
            }
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InsufficientPrivilege)
        {
            /* A store the service has not migrated yet has no run times. */
        }

        return runTimes;
    }

    private static async Task<Dictionary<int, (DateTime? AddedUtc, bool AzureSqlDatabase)>> ReadServersAsync(
        NpgsqlDataSource postgres, int[] serverIds, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var servers = new Dictionary<int, (DateTime? AddedUtc, bool AzureSqlDatabase)>();
        await using var command = postgres.CreateCommand(ServersSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = serverIds });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            servers[reader.GetInt32(0)] = (
                reader.IsDBNull(1) ? null : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
                !reader.IsDBNull(2) && reader.GetInt32(2) == CollectorEngineCapability.AzureSqlDatabaseEngineEdition);
        }

        return servers;
    }

    /// <summary>The facts for every span, in one read for all. A span of a server or collector nobody knows is not in the answer.</summary>
    private static async Task<Dictionary<Span, WatchedRange>> ReadSpansAsync(
        NpgsqlDataSource postgres, IReadOnlyCollection<Span> spans, DateTime now, bool startWhenAdded, bool oneRead, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var ranges = new Dictionary<Span, WatchedRange>();
        if (spans.Count == 0)
        {
            return ranges;
        }

        var collectors = spans.Select(p => p.Collector).Distinct().ToArray();
        var schedulesRead = ReadSchedulesAsync(postgres, collectors, commandTimeoutSeconds, cancellationToken);
        var runTimesRead = ReadRunTimesAsync(postgres, collectors, commandTimeoutSeconds, cancellationToken);
        var serversRead = ReadServersAsync(postgres, spans.Select(s => s.ServerId).Distinct().ToArray(), commandTimeoutSeconds, cancellationToken);
        await Task.WhenAll(schedulesRead, runTimesRead, serversRead);

        var layers = await schedulesRead;
        foreach (var (serverId, name, minute) in await runTimesRead)
        {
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

        /* A server added inside the card's range is judged from then on (#12948). */
        DateTime StartOf(Span span, DateTime? added) => startWhenAdded && added > span.StartUtc ? added.Value : span.StartUtc;
        var servers = await serversRead;

        var asked = new List<(Span Span, DateTime Start, int Interval)>();
        foreach (var span in spans.Distinct())
        {
            if ((startWhenAdded || servers.ContainsKey(span.ServerId))
                && CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes(span.Collector, span.ServerId, layers) is int interval)
            {
                asked.Add((span, StartOf(span, servers.GetValueOrDefault(span.ServerId).AddedUtc), interval));
            }
        }

        if (asked.Count == 0)
        {
            return ranges;
        }

        var gaps = asked.Select(a => (int)WatchedRange.Gap(a.Start, a.Span.EndUtc, a.Interval).TotalMinutes).ToArray();
        await using (var watch = postgres.CreateCommand(oneRead ? s_cardWatchOneReadSql : s_cardWatchSql))
        {
            watch.CommandTimeout = commandTimeoutSeconds;
            AddPairs(watch, asked.Select(a => a.Span));
            AddTimestamps(watch, asked.Select(a => a.Start));
            AddTimestamps(watch, asked.Select(a => a.Span.EndUtc));
            watch.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = gaps });
            AddTimestamp(watch, asked.Min(a => a.Start).AddMinutes(-gaps.Max()));
            AddTimestamp(watch, asked.Max(a => a.Span.EndUtc).AddMinutes(gaps.Max()));
            if (oneRead)
            {
                watch.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = asked.Select(a => a.Span.Collector).Distinct().ToArray() });
            }

            await using var runs = await watch.ExecuteReaderAsync(cancellationToken);
            DateTime? At(int ordinal) => runs.IsDBNull(ordinal) ? null : DateTime.SpecifyKind(runs.GetDateTime(ordinal), DateTimeKind.Utc);
            while (await runs.ReadAsync(cancellationToken))
            {
                var (key, start, interval) = asked[(int)runs.GetInt64(21) - 1];
                /* The purge check of a range past 24 hours is deadlock_source's, so the rows count as held from the start here (#12948). */
                ranges[key] = new WatchedRange(
                    key.Collector, start, key.EndUtc, interval, CollectorWatchRules.CatchesUp(key.Collector),
                    FirstOkUtc: At(3), LastOkUtc: At(4), NextOkUtc: At(5),
                    OkRuns: runs.GetInt64(0), OtherRuns: runs.GetInt64(1), LostRuns: runs.GetInt64(2),
                    HoleCount: runs.GetInt64(7), HoleFromUtc: At(8), HoleToUtc: At(9),
                    TypicalMinutes: runs.IsDBNull(10) ? null : runs.GetDouble(10), HeldFromUtc: startWhenAdded ? start : null,
                    MaxCatchup: CollectorWatchRules.MaxCatchup(key.Collector, servers.GetValueOrDefault(key.ServerId).AzureSqlDatabase),
                    FirstOkFresh: runs.GetBoolean(13), NextOkFresh: runs.GetBoolean(14),
                    FreshHoleCount: runs.GetInt64(15), FreshHoleFromUtc: At(16), FreshHoleToUtc: At(17),
                    HoleTotal: runs.GetTimeSpan(19), FreshHoleTotal: runs.GetTimeSpan(20));
                if (!startWhenAdded)
                {
                    ranges[key] = ranges[key] with
                    {
                        LogFromUtc = now.AddDays(-DarlingRetentionHorizons.CollectionLogRetentionDays),
                        ServerAddedUtc = servers[key.ServerId].AddedUtc,
                        RowsStored = runs.IsDBNull(6) ? null : runs.GetInt64(6),
                        LastOtherStatus = runs.IsDBNull(11) ? null : runs.GetString(11),
                        LastOtherUtc = At(12),
                        RefusedRowsStored = runs.GetInt64(18),
                    };
                }
            }
        }

        var open = ranges.Select(r => (r.Key, r.Value.EndUtc, Until: r.Value.LaterRunUntil(now))).Where(r => r.Until is not null).ToList();
        if (open.Count > 0)
        {
            await using var later = postgres.CreateCommand(s_cardLaterRunSql);
            later.CommandTimeout = commandTimeoutSeconds;
            AddPairs(later, open.Select(r => r.Key));
            AddTimestamps(later, open.Select(r => r.EndUtc));
            AddTimestamps(later, open.Select(r => r.Until!.Value));
            AddTimestamp(later, open.Min(r => r.EndUtc));
            AddTimestamp(later, open.Max(r => r.Until!.Value));
            await using var reader = await later.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var key = open[(int)reader.GetInt64(0) - 1].Key;
                ranges[key] = ranges[key] with { NextOkUtc = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc), NextOkFresh = reader.GetBoolean(2) };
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
            AddTimestamp(prior, late.Min(r => r.Value.StartUtc).AddDays(-1));
            AddTimestamp(prior, late.Max(r => r.Value.FirstCatchUpUtc!.Value > r.Value.StartUtc ? r.Value.FirstCatchUpUtc.Value : r.Value.StartUtc));
            await using var reader = await prior.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var key = late[(int)reader.GetInt64(0) - 1].Key;
                ranges[key] = ranges[key] with { PriorOkUtc = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc) };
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
                else if (!range.CanHaveLostRows)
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

    private static void AddPairs(NpgsqlCommand command, IEnumerable<Span> spans)
    {
        var keys = spans.ToList();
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
