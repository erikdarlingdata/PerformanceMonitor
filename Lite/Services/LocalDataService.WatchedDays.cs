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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>The marker in <see cref="WatchedDaysSql"/> that the asked (k, c, a, z, gap) rows replace: key, collector, start, end, gap in minutes.</summary>
    private const string WatchedDaysAskedMarker = "/*asked*/";

    private static readonly string[] s_dayWatchCollectors = ["blocked_process_report", "dmv_blocking_snapshot", "deadlocks"];

    /// <summary>
    /// <see cref="CollectorWatchSql"/> for many ranges in one statement (#13018): the same columns in the same order, then the key, the last
    /// good run at most a day before the start and the lost runs after it (<see cref="CollectorPriorRunSql"/>), and the first good run after
    /// the end with the lost runs before it (<see cref="CollectorLaterRunSql"/>). $1 server_id, $2 and $3
    /// bound the log rows any range can reach.
    /// </summary>
    internal const string WatchedDaysSql = @"
WITH asked(k, c, a, z, gap) AS (
    VALUES " + WatchedDaysAskedMarker + @"
), logged AS MATERIALIZED (
    SELECT collector_name AS c, collection_time AS t, status AS s, rows_collected AS n, " + CollectorWatchRules.GoodRunPredicateSql + @" AS good,
           " + CollectorWatchRules.LostRunPredicateSql + @" AS lost,
           " + CollectorWatchRules.RestartedRunPredicateSql + @" AS fresh
    FROM v_collection_log
    WHERE server_id = $1
    AND   collector_name IN (SELECT c FROM asked)
    AND   collection_time >= $2
    AND   collection_time <= $3
), runs AS MATERIALIZED (
    SELECT asked.k, asked.a, asked.z, asked.gap, l.t, l.s, l.n, l.good, l.lost, l.fresh,
           l.t > asked.a AND l.t <= asked.z AS i,
           l.t > asked.a - to_minutes(asked.gap) AS near
    FROM logged AS l
    JOIN asked
      ON  l.c = asked.c
      AND l.t >= asked.a - to_minutes(GREATEST(asked.gap, 1440))
      AND l.t <= asked.z + to_minutes(asked.gap)
), r AS (
    SELECT runs.*, MAX(CASE WHEN good THEN t END) OVER (PARTITION BY k ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS p
    FROM runs
    WHERE near
), g AS (
    SELECT r.*, CASE WHEN p IS NOT NULL THEN date_diff('microsecond', GREATEST(p, a), t) END AS hole,
           date_diff('microsecond', p, t) AS pace,
           MAX(CASE WHEN good AND t <= a THEN t END) OVER (PARTITION BY k) AS ok_before,
           MIN(CASE WHEN good AND t > z THEN t END) OVER (PARTITION BY k) AS ok_after
    FROM r
), h AS (
    SELECT g.*, MAX(CASE WHEN good AND i THEN hole END) OVER (PARTITION BY k) AS top_hole,
           MAX(CASE WHEN good AND fresh AND i THEN hole END) OVER (PARTITION BY k) AS top_fresh_hole
    FROM g
), facts AS (
    SELECT k,
           COUNT(*) FILTER (WHERE good AND i) AS ok_runs,
           COUNT(*) FILTER (WHERE NOT good AND i) AS other_runs,
           COUNT(*) FILTER (WHERE lost AND t > COALESCE(ok_before, a) AND (i OR t <= a OR t < ok_after)) AS lost_runs,
           MIN(t) FILTER (WHERE good AND t <= z) AS first_ok,
           MAX(t) FILTER (WHERE good AND t <= z) AS last_ok,
           MIN(t) FILTER (WHERE good AND t > z) AS next_ok,
           CAST(SUM(n) FILTER (WHERE good AND i) AS BIGINT) AS rows_stored,
           COUNT(*) FILTER (WHERE good AND i AND hole > gap * 60000000) AS holes,
           CAST(MAX(top_hole) AS BIGINT) AS hole,
           MIN(t) FILTER (WHERE good AND i AND hole = top_hole) AS hole_to,
           CAST(quantile_disc(pace, 0.5) FILTER (WHERE good AND p IS NOT NULL) AS BIGINT) AS typical,
           arg_max(s, t) FILTER (WHERE NOT good AND i) AS other_status,
           MAX(t) FILTER (WHERE NOT good AND i) AS other_at,
           COALESCE(arg_min(fresh, t) FILTER (WHERE good AND t <= z), false) AS first_fresh,
           COALESCE(arg_min(fresh, t) FILTER (WHERE good AND t > z), false) AS next_fresh,
           COUNT(*) FILTER (WHERE good AND fresh AND i AND hole > gap * 60000000) AS fresh_holes,
           CAST(MAX(top_fresh_hole) AS BIGINT) AS fresh_hole,
           MIN(t) FILTER (WHERE good AND fresh AND i AND hole = top_fresh_hole) AS fresh_hole_to,
           CAST(SUM(hole) FILTER (WHERE good AND i AND hole > gap * 60000000) AS BIGINT) AS hole_total,
           CAST(SUM(hole) FILTER (WHERE good AND fresh AND i AND hole > gap * 60000000) AS BIGINT) AS fresh_hole_total
    FROM h
    GROUP BY k
), prior AS (
    SELECT k, MAX(t) AS t
    FROM runs
    WHERE good AND t <= a AND t >= a - INTERVAL 1 DAY
    GROUP BY k
), later AS (
    SELECT asked.k, asked.c, asked.z, l.t, l.fresh
    FROM asked
    ASOF JOIN (SELECT c, t, fresh FROM logged WHERE good) AS l
      ON  asked.c = l.c
      AND asked.z < l.t
), later_lost AS (
    SELECT later.k, COUNT(*) AS n
    FROM later
    JOIN logged AS l
      ON  l.c = later.c
      AND l.t > later.z
      AND l.t < later.t
    WHERE l.lost
    GROUP BY later.k
), prior_lost AS (
    SELECT runs.k, COUNT(*) AS n
    FROM runs
    JOIN prior ON prior.k = runs.k
    LEFT JOIN facts ON facts.k = runs.k
    LEFT JOIN later ON later.k = runs.k
    WHERE runs.lost AND runs.t > prior.t AND runs.t < COALESCE(facts.first_ok, facts.next_ok, later.t)
    GROUP BY runs.k
)
SELECT f.ok_runs, f.other_runs, f.lost_runs, f.first_ok, f.last_ok, f.next_ok, f.rows_stored, f.holes, f.hole, f.hole_to, f.typical,
       f.other_status, f.other_at, (SELECT MIN(collection_time) FROM v_collection_log), COALESCE(f.first_fresh, false), COALESCE(f.next_fresh, false),
       f.fresh_holes, f.fresh_hole, f.fresh_hole_to, f.hole_total, f.fresh_hole_total,
       asked.k, prior.t, COALESCE(prior_lost.n, 0), later.t, COALESCE(later.fresh, false), COALESCE(later_lost.n, 0)
FROM asked
LEFT JOIN facts AS f ON f.k = asked.k
LEFT JOIN prior ON prior.k = asked.k
LEFT JOIN prior_lost ON prior_lost.k = asked.k
LEFT JOIN later ON later.k = asked.k
LEFT JOIN later_lost ON later_lost.k = asked.k";

    /// <summary>
    /// What the blocking and deadlock collectors watched of each UTC day (#13018), from one read for all days. A day that has not started at
    /// <paramref name="referenceUtc"/> is left out. A failed read is logged and gives no day, so every band stays as it was counted.
    /// </summary>
    internal async Task<IReadOnlyDictionary<DateTime, DailySummaryWatch>> JudgeWatchedDaysAsync(
        int serverId, IReadOnlyCollection<DateTime> days, DateTime referenceUtc, Func<DateTime, string>? formatTime = null)
    {
        try
        {
            var verdicts = (await GetWatchedDaysAsync(serverId, days, referenceUtc))
                .ToDictionary(r => (r.StartUtc, r.CollectorName), r => r.Judge(formatTime, overRows: true));
            var gated = s_dayWatchCollectors.Where(c => EngineGatedLookup?.Invoke(serverId, c) == true).ToHashSet(StringComparer.Ordinal);
            WatchVerdict Verdict(DateTime day, string collector)
            {
                var verdict = verdicts[(day, collector)];
                return gated.Contains(collector) && !verdict.IsAllClear ? WatchVerdict.NotRunByEngine(collector) : verdict;
            }

            /* Either keeps its first argument on a tie, so a collector somebody can fix goes before one the engine does not run (#13018). */
            var (first, second) = gated.Contains(s_dayWatchCollectors[0])
                ? (s_dayWatchCollectors[1], s_dayWatchCollectors[0])
                : (s_dayWatchCollectors[0], s_dayWatchCollectors[1]);
            return verdicts.Keys.Select(key => key.StartUtc).Distinct().ToDictionary(day => day, day => new DailySummaryWatch(
                WatchVerdict.Either(Verdict(day, first), Verdict(day, second)),
                Verdict(day, s_dayWatchCollectors[2]))
            {
                BlockingReports = Verdict(day, s_dayWatchCollectors[0]),
                BlockingSnapshots = Verdict(day, s_dayWatchCollectors[1]),
            });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            AppLogger.Warn("LocalDataService", $"The watched part of the daily summary's days could not be read: {ex.Message}");
            return new Dictionary<DateTime, DailySummaryWatch>();
        }
    }

    /// <summary>The facts behind <see cref="JudgeWatchedDaysAsync"/>, one range per day and collector. Rows count as held from the day's
    /// start, because the summary's retention horizon covers purged ones.</summary>
    internal async Task<List<WatchedRange>> GetWatchedDaysAsync(int serverId, IReadOnlyCollection<DateTime> days, DateTime referenceUtc)
    {
        var now = DateTime.UtcNow;
        var clock = DateTime.SpecifyKind(referenceUtc < now ? referenceUtc : now, DateTimeKind.Utc);
        var added = RegisteredAtUtcLookup?.Invoke(serverId);
        var ranges = (
            from collector in s_dayWatchCollectors
            let interval = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
                CollectorScheduleDefaults.ResolveFrequencyMinutes(collector, CollectorFrequencyMinutes?.Invoke(serverId, collector), fleetOverride: null))
            from day in days.Select(d => DateTime.SpecifyKind(d.Date, DateTimeKind.Utc)).Distinct()
            where day < clock
            select new WatchedRange(
                collector, day, WatchedRange.ClipEnd(day.AddDays(1), clock), interval, CollectorWatchRules.CatchesUp(collector),
                HeldFromUtc: day, ServerAddedUtc: added, MaxCatchup: CollectorWatchRules.MaxCatchup(collector, azureSqlDatabase: false))).ToList();
        if (ranges.Count == 0)
        {
            return ranges;
        }

        var gaps = ranges.ConvertAll(r => WatchedRange.Gap(r.StartUtc, r.EndUtc, r.IntervalMinutes));
        var widest = gaps.Max();
        var from = ranges.Min(r => r.StartUtc) - (widest > TimeSpan.FromDays(1) ? widest : TimeSpan.FromDays(1));
        /* The run that read an outage back can come long after its day (#13645). */
        var last = ranges.Max(r => r.EndUtc) + widest;
        var to = last > clock ? last : clock;
        static string Literal(DateTime at) => "TIMESTAMP '" + at.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'";
        var asked = string.Join(", ", ranges.Select((r, k) => string.Create(CultureInfo.InvariantCulture,
            $"({k}, '{r.CollectorName}', {Literal(r.StartUtc)}, {Literal(r.EndUtc)}, CAST({(long)gaps[k].TotalMinutes} AS BIGINT))")));
        var sql = WatchedDaysSql.Replace(WatchedDaysAskedMarker, asked, StringComparison.Ordinal);

        /* The archive is left out, and a rebuild of its views is met, as in GetWatchedRangeAsync. */
        var generation = _duckDb.ArchiveViewGeneration;
        var archive = await GetArchiveSpanAsync("collection_log", "collection_time", CancellationToken.None);
        var read = await ReadAsync(WatchSqlOver(sql, hotRuns: ArchiveHoldsNothingFrom(archive, from), hotLogStart: archive is not null));
        if (archive is not null && _duckDb.ArchiveViewGeneration != generation)
        {
            archive = null;
            read = await ReadAsync(sql);
        }

        return archive?.Oldest is { } archivedFrom
            ? read.ConvertAll(r => r.LogFromUtc <= archivedFrom ? r : r with { LogFromUtc = DateTime.SpecifyKind(archivedFrom, DateTimeKind.Utc) })
            : read;

        async Task<List<WatchedRange>> ReadAsync(string text)
        {
            var filled = new List<WatchedRange>(ranges.Count);
            using var connection = await OpenConnectionAsync();
            using var command = connection.CreateCommand();
            command.CommandText = text;
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(from, DateTimeKind.Unspecified) });
            command.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(to, DateTimeKind.Unspecified) });
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var range = WithRuns(ranges[Convert.ToInt32(reader.GetValue(21), CultureInfo.InvariantCulture)], reader);
                if (range.LaterRunUntil(clock) is { } until && !reader.IsDBNull(24) && Convert.ToInt64(reader.GetValue(26), CultureInfo.InvariantCulture) == 0
                    && DateTime.SpecifyKind(reader.GetDateTime(24), DateTimeKind.Utc) is var next && next <= until)
                {
                    range = range with { NextOkUtc = next, NextOkFresh = reader.GetBoolean(25) };
                }

                filled.Add(range.NeedsPriorRun && !reader.IsDBNull(22) && Convert.ToInt64(reader.GetValue(23), CultureInfo.InvariantCulture) == 0
                    ? range with { PriorOkUtc = DateTime.SpecifyKind(reader.GetDateTime(22), DateTimeKind.Utc) }
                    : range);
            }

            return filled;
        }
    }
}
