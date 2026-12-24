/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>
/// One UTC hour of one server's query stats (#10534), raw or io hourly rollup. A figure is null where the hour holds no row, never 0.
/// <list type="bullet">
/// <item><see cref="QueryCpuSeconds"/>: summed worker time in seconds.</item>
/// <item><see cref="Executions"/>: summed executions.</item>
/// <item><see cref="CollectedMinutes"/>: minutes the collections cover, at most 60. Raw: each collection time's interval once,
/// null if none has one. Rollup: per successful run in <c>collect.collection_log</c>, the time since the previous one, 0 past
/// the gap limit or two hours, so null only with no run.</item>
/// <item><see cref="CoveredFromUtc"/>: the earliest collection time less its interval, so it can precede the hour. A raw
/// collection with no interval gives 0001-01-01. Null with no collection.</item>
/// </list>
/// A negative raw delta, or a rollup group with a negative minimum, is left out of that sum. An hour of only those is null.
/// </summary>
public sealed record QueryStatsHour(DateTime HourUtc, double? QueryCpuSeconds, double? Executions, double? CollectedMinutes, DateTime? CoveredFromUtc = null);

/// <summary>
/// What the PerfCast resize reads for one server (#10534).
/// <list type="bullet">
/// <item><see cref="QueryHours"/>: every UTC hour meeting (as_of minus lookback, as_of], oldest first.</item>
/// <item><see cref="CpuCounts"/> and <see cref="CpuCountSource"/>: CPU count samples from <see cref="DarlingHeadroomReader"/>'s
/// count read, over the projection's window [as_of minus lookback, as_of).</item>
/// <item><see cref="QuerySource"/>: "raw" or "stitched" (io hourly whole hours with raw below and above).</item>
/// </list>
/// </summary>
public sealed record PerfCastResizeRead(
    IReadOnlyList<QueryStatsHour> QueryHours,
    IReadOnlyList<CpuCountSample> CpuCounts,
    string? CpuCountSource,
    string QuerySource);

/// <summary>
/// The store read behind the PerfCast resize (#10534): query hours and CPU count samples in one call under one deadline.
/// Raw and io hourly split as <see cref="PerfCastConsumerReader.PlanHourly"/> does. Where coverage is not measured, the
/// rollup span is the io hourly's own first and last buckets in the window. Lookback is clamped like the projection's.
/// </summary>
public static class DarlingPerfCastResizeReader
{
    private const string RawBelowRollup = "collection_time > $2 AND collection_time < $4";
    private const string RawAboveRollup = "collection_time >= $5 AND collection_time <= $3";
    private const string RawWindow = "collection_time > $2 AND collection_time <= $3";
    private const string RollupStitched = "f.bucket >= $4 AND f.bucket < $5";

    /* #12860: the server-hour rollup's hours end this far behind the clock, so an hour the parent refreshes late reads from the io hourly. */
    private const int ServerHourlySettleHours = 3;

    private const string RollupFromPlaceholder = "$ROLLUP$";
    private static readonly string IoHourly = $"collect.{TimescaleSupport.QueryStatsIoHourlyView} AS f";

    /* Each collection's interval counts once, however many query rows it wrote, so a half-covered hour reports 30 minutes. */
    private static string RawArm(string time) => $@"
SELECT date_trunc('hour', c.collection_time) AS hour_utc, sum(c.worker) AS worker_us, sum(c.execs) AS execs, sum(c.interval_s) AS covered_s,
       {CoveredFrom("c")} AS covered_from
FROM (
    SELECT collection_time,
           sum(delta_worker_time) FILTER (WHERE delta_worker_time >= 0) AS worker,
           sum(delta_execution_count) FILTER (WHERE delta_execution_count >= 0) AS execs,
           max(sample_interval_seconds) AS interval_s
    FROM collect.query_stats
    WHERE server_id = $1 AND {time}
    AND sample_interval_seconds IS DISTINCT FROM 0
    GROUP BY collection_time
) AS c
GROUP BY 1";

    /* A delta covers the time since the collection before it, so a collection's covered time starts its interval before it. A collection
       with no interval may cover any earlier time, so it reads 0001-01-01. */
    private static string CoveredFrom(string alias) =>
        $"min(CASE WHEN {alias}.interval_s IS NULL THEN timestamp '0001-01-01' ELSE {alias}.collection_time - {alias}.interval_s * interval '1 second' END)";

    /* A rollup group sums its rows' intervals, so a query with two plan rows counts each collection twice and a query missing from some
       collections counts fewer: the rollup's hours take their minutes from the collection log (RunsSql) instead. */
    private static string RollupArm(string buckets) => $@"
SELECT f.bucket AS hour_utc,
       sum(f.worker_time_sum) FILTER (WHERE f.worker_time_min >= 0) AS worker_us,
       sum(f.execution_count_sum) FILTER (WHERE f.execution_count_min >= 0) AS execs,
       NULL::numeric AS covered_s,
       NULL::timestamp AS covered_from
FROM {RollupFromPlaceholder}
WHERE f.server_id = $1 AND {buckets}
GROUP BY 1";

    /* Collected minutes are capped at 60 with a CASE, not least(): least() skips a NULL, so an hour with no interval would read 60. */
    private static string Hourly(string arms) => $@"
SELECT hour_utc,
       sum(worker_us)::double precision / 1000000.0 AS cpu_seconds,
       sum(execs)::double precision AS executions,
       CASE WHEN sum(covered_s) >= 3600 THEN 60.0::double precision ELSE sum(covered_s)::double precision / 60.0 END AS collected_minutes,
       min(covered_from) AS covered_from
FROM ({arms}
) AS arms
GROUP BY hour_utc
ORDER BY hour_utc";

    /// <summary>The raw rows alone, collection_time in ($2, $3].</summary>
    public static readonly string RawSql = Hourly(RawArm(RawWindow));

    /// <summary>The raw rows in ($2, $4), the rollup's whole hours in [$4, $5) over <see cref="RollupFromPlaceholder"/> and the raw rows in
    /// [$5, $3]: <see cref="PerfCastConsumerReader"/>'s stitched split.</summary>
    internal static readonly string StitchedSql = Hourly(RawArm(RawBelowRollup) + "\nUNION ALL" + RollupArm(RollupStitched) + "\nUNION ALL" + RawArm(RawAboveRollup));

    /* #12860: the most ranges one hours statement reads the rollup over. */
    private const int MaxGapRanges = 8;

    /// <summary>#12860: <see cref="StitchedSql"/> with one rollup arm per hour range the server-hour rollup holds no row for, range i
    /// being [$(6 + 2i), $(7 + 2i)). Each arm is <see cref="StitchedSql"/>'s own shape, so a long range plans as it does there.</summary>
    internal static string GapStitchedSql(string relation, int ranges)
    {
        var arms = RawArm(RawBelowRollup);
        for (var i = 0; i < ranges; i++)
        {
            arms += "\nUNION ALL" + RollupArm(string.Create(CultureInfo.InvariantCulture, $"f.bucket >= ${6 + (2 * i)} AND f.bucket < ${7 + (2 * i)}"));
        }

        return Hourly(arms + "\nUNION ALL" + RawArm(RawAboveRollup)).Replace(RollupFromPlaceholder, relation, StringComparison.Ordinal);
    }

    /// <summary>#12860: $1 server_id, [$2, $3) the hours: the server-hour rollup's settled rows, in <see cref="Hourly"/>'s columns.</summary>
    internal static readonly string ServerHourlySql = $@"
SELECT f.bucket AS hour_utc,
       f.worker_time_sum::double precision / 1000000.0 AS cpu_seconds,
       f.execution_count_sum::double precision AS executions,
       NULL::double precision AS collected_minutes,
       NULL::timestamp AS covered_from
FROM collect.{ServerHourlyRollup.View} AS f
WHERE f.server_id = $1
AND   f.bucket >= $2
AND   f.bucket < $3
AND   f.bucket < date_trunc('hour', now() AT TIME ZONE 'UTC') - interval '{ServerHourlySettleHours} hours'";

    /// <summary><see cref="StitchedSql"/> over the plan's relation.</summary>
    internal static string StitchedSqlOver(string relation) => StitchedSql.Replace(RollupFromPlaceholder, relation, StringComparison.Ordinal);

    /// <summary>$1 server_id, $2/$3 the window: the io hourly's first and last bucket for the server among the whole hours inside it.</summary>
    internal static readonly string IoSpanSql = $@"
SELECT min(f.bucket), max(f.bucket)
FROM {IoHourly}
WHERE f.server_id = $1
AND   f.bucket >= $2
AND   f.bucket <= $3 - interval '1 hour'";

    /// <summary>
    /// $1 server_id, $2/$3 the rollup hours [$2, $3): per hour, the minutes the successful query_stats runs cover, at most 60.
    /// Each run counts its time since the previous one, read from two hours below $2 so the first has one. A run more than
    /// <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/> after the previous one, or with no previous one in reach, counts 0: the collector
    /// stores a zero delta with no interval there, as the raw arm reads it (#10836, #10866). The log is kept
    /// <see cref="DarlingRetentionHorizons.CollectionLogRetentionDays"/> days, past the longest lookback.
    /// </summary>
    internal static readonly string RunsSql = $@"
SELECT date_trunc('hour', r.collection_time) AS hour_utc,
       CASE WHEN sum(r.interval_s) >= 3600 THEN 60.0::double precision ELSE sum(r.interval_s) / 60.0 END AS collected_minutes,
       min(r.collection_time - r.interval_s * interval '1 second') AS covered_from
FROM (
    SELECT g.collection_time,
           CASE WHEN g.lag_s IS NULL OR g.lag_s > {CollectorDeltaCalculator.DefaultMaxGapSeconds} THEN 0.0::double precision ELSE g.lag_s END AS interval_s
    FROM (
        SELECT l.collection_time,
               extract(epoch FROM l.collection_time - lag(l.collection_time) OVER (ORDER BY l.collection_time))::double precision AS lag_s
        FROM collect.collection_log AS l
        WHERE l.server_id = $1
        AND   l.collector_name = 'query_stats'
        AND   l.status = 'SUCCESS'
        AND   l.collection_time >= $2 - interval '2 hours'
        AND   l.collection_time < $3
    ) AS g
) AS r
WHERE r.collection_time >= $2
GROUP BY 1";

    /// <summary>Reads one server's query hours over (<paramref name="asOfUtc"/> minus <paramref name="lookback"/>, <paramref name="asOfUtc"/>]
    /// and its CPU count samples, every query under <paramref name="deadline"/>. The hours route on the store's cached rollup coverage.</summary>
    public static Task<PerfCastResizeRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, TimeSpan lookback, TimeSpan deadline, CancellationToken cancellationToken = default) =>
        ReadAsync(postgres, serverId, asOfUtc, lookback, deadline,
            async (p, ct) => (await ComposeStoreAvailability.GetRollupsAsync(p, ct)).Coverage, cancellationToken);

    /// <summary>The query hours of <see cref="ReadAsync(NpgsqlDataSource, int, DateTime, TimeSpan, TimeSpan, CancellationToken)"/> with no
    /// CPU count read: <see cref="PerfCastResizeRead.CpuCounts"/> is empty and <see cref="PerfCastResizeRead.CpuCountSource"/> null. For a
    /// caller that places the hours on counts it already holds, as the live resize section does on the projection request's.</summary>
    public static Task<PerfCastResizeRead> ReadQueryHoursAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, TimeSpan lookback, TimeSpan deadline, CancellationToken cancellationToken = default) =>
        ReadAsync(postgres, serverId, asOfUtc, lookback, deadline,
            async (p, ct) => (await ComposeStoreAvailability.GetRollupsAsync(p, ct)).Coverage, cancellationToken, readCpuCounts: false);

    /// <summary><see cref="ReadAsync(NpgsqlDataSource, int, DateTime, TimeSpan, TimeSpan, CancellationToken)"/> over the coverage
    /// <paramref name="coverageOf"/> answers, with the CPU count read only when <paramref name="readCpuCounts"/>.</summary>
    internal static async Task<PerfCastResizeRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, TimeSpan lookback, TimeSpan deadline,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf, CancellationToken cancellationToken, bool readCpuCounts = true,
        Func<string, Task>? beforeStatement = null)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(coverageOf);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(lookback, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(deadline, TimeSpan.Zero);
        var maxLookback = TimeSpan.FromDays(CpuHeadroomEngine.MaxLookbackDays);
        if (lookback > maxLookback)
        {
            lookback = maxLookback;
        }

        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(deadline);
        var ct = budget.Token;
        var timeout = Math.Max(1, (int)Math.Ceiling(deadline.TotalSeconds));
        /* #11016: each end cut to the microsecond on its own, as the SQL reads them, so the hour axis below and the SQL take the same
           window: an as_of under 1 us past an hour adds no hour the SQL cannot read. */
        var asOf = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified);
        var end = PerfCastRawCpu.ToMicrosecond(asOf);
        var start = PerfCastRawCpu.ToMicrosecond(asOf - lookback);

        var coverage = await coverageOf(postgres, ct);
        var (measured, plan) = PerfCastConsumerReader.PlanHourly(coverage, TimescaleSupport.QueryStatsHourlyView, start, end);
        string? relation = null;
        (DateTime From, DateTime To)? rollup = null;
        if (plan is not null)
        {
            relation = plan.Relation;
            rollup = (DateTime.SpecifyKind(plan.From, DateTimeKind.Unspecified), DateTime.SpecifyKind(plan.To, DateTimeKind.Unspecified));
        }
        else if (!measured && await IoSpanAsync(postgres, serverId, start, end, timeout, ct) is { } span)
        {
            (relation, rollup) = (IoHourly, span);
        }

        string source = relation is null ? "raw" : "stitched";
        var rows = new Dictionary<DateTime, QueryStatsHour>();

        /* #12860: the run minutes read its own connection beside the hours, and both finish before either's failure is thrown. */
        var runs = rollup is { } covered
            ? ReadRunMinutesAsync(postgres, serverId, covered.From, covered.To, timeout, beforeStatement, ct)
            : null;
        var hourly = ReadHoursAsync();
        try
        {
            await (runs is null ? hourly : Task.WhenAll(hourly, runs));
        }
        catch (Exception first) when (runs is { IsFaulted: true } && hourly.IsFaulted && first != runs.Exception!.InnerException)
        {
            first.Data["run_minutes_failure"] = runs.Exception!.InnerException!.ToString();
            throw;
        }

        if (runs is not null)
        {
            ApplyRunMinutes(rollup!.Value.From, rollup.Value.To, await runs, rows);
        }

        async Task ReadHoursAsync()
        {
            if (beforeStatement is not null)
            {
                await beforeStatement("hours");
            }

            List<(DateTime From, DateTime To)>? gaps = null;
            /* The rollup stands for the io hourly, so it starts an hour above that rollup's floor: a stitched hour below it may
               come from the legacy hourly. */
            var ioFloor = measured ? coverage.FloorOf(TimescaleSupport.QueryStatsIoHourlyView) : rollup?.From;
            if (rollup is { } window && ioFloor is { } floor && await HasServerHourlyAsync(postgres, timeout, ct))
            {
                var from = measured && floor.AddHours(1) > window.From ? DateTime.SpecifyKind(floor.AddHours(1), DateTimeKind.Unspecified) : window.From;
                await ReadRowsAsync(postgres, ServerHourlySql, timeout, rows, ct, serverId, from, window.To);
                gaps = Gaps(window.From, window.To, rows);
            }

            if (relation is null)
            {
                await ReadRowsAsync(postgres, RawSql, timeout, rows, ct, serverId, start, end);
            }
            else if (gaps is null)
            {
                await ReadRowsAsync(postgres, StitchedSqlOver(relation), timeout, rows, ct, serverId, start, end, rollup!.Value.From, rollup.Value.To);
            }
            else
            {
                var parameters = new List<object> { serverId, start, end, rollup!.Value.From, rollup.Value.To };
                foreach (var (gapFrom, gapTo) in gaps)
                {
                    parameters.Add(gapFrom);
                    parameters.Add(gapTo);
                }

                await ReadRowsAsync(postgres, GapStitchedSql(relation, gaps.Count), timeout, rows, ct, parameters.ToArray());
            }
        }

        /* Every hour that meets (start, end]: from start's hour to below end, plus end's own hour when a row was collected at end exactly. */
        var hours = new List<QueryStatsHour>();
        var startUtc = DateTime.SpecifyKind(start, DateTimeKind.Utc);
        var endUtc = DateTime.SpecifyKind(end, DateTimeKind.Utc);
        for (var h = new DateTime(startUtc.Year, startUtc.Month, startUtc.Day, startUtc.Hour, 0, 0, DateTimeKind.Utc); h < endUtc; h = h.AddHours(1))
        {
            ct.ThrowIfCancellationRequested();
            hours.Add(rows.Remove(h, out var row) ? row : new QueryStatsHour(h, null, null, null));
        }

        hours.AddRange(rows.Values);
        hours.Sort((a, b) => a.HourUtc.CompareTo(b.HourUtc));

        if (!readCpuCounts)
        {
            return new PerfCastResizeRead(hours, Array.Empty<CpuCountSample>(), null, source);
        }

        var (counts, countSource, _, _) = await DarlingHeadroomReader.ReadCpuCountsAsync(postgres, serverId, start, end, timeout, ct);
        return new PerfCastResizeRead(hours, counts, countSource, source);
    }

    /// <summary>The io hourly's whole hours for the server inside [<paramref name="start"/>, <paramref name="end"/>), from its first bucket
    /// to the hour after its last, or null where the store has no io hourly or it holds no such bucket for the server.</summary>
    private static async Task<(DateTime From, DateTime To)?> IoSpanAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int timeout, CancellationToken ct)
    {
        await using (var probe = postgres.CreateCommand("SELECT to_regclass($1) IS NOT NULL"))
        {
            probe.CommandTimeout = timeout;
            probe.Parameters.AddWithValue("collect." + TimescaleSupport.QueryStatsIoHourlyView);
            if (await probe.ExecuteScalarAsync(ct) is not true)
            {
                return null;
            }
        }

        await using var command = postgres.CreateCommand(IoSpanSql);
        command.CommandTimeout = timeout;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
        await using var reader = await command.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct) || reader.IsDBNull(0) || reader.IsDBNull(1))
        {
            return null;
        }

        return (DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Unspecified),
            DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Unspecified).AddHours(1));
    }

    private static async Task<bool> HasServerHourlyAsync(NpgsqlDataSource postgres, int timeout, CancellationToken ct)
    {
        await using var probe = postgres.CreateCommand("SELECT to_regclass($1) IS NOT NULL");
        probe.CommandTimeout = timeout;
        probe.Parameters.AddWithValue("collect." + ServerHourlyRollup.View);
        return await probe.ExecuteScalarAsync(ct) is true;
    }

    /// <summary>The hours of [<paramref name="from"/>, <paramref name="to"/>) with no entry in <paramref name="held"/>, as ranges.</summary>
    internal static List<(DateTime From, DateTime To)> Gaps(DateTime from, DateTime to, Dictionary<DateTime, QueryStatsHour> held)
    {
        var gaps = new List<(DateTime From, DateTime To)>();
        for (var h = from; h < to; h = h.AddHours(1))
        {
            if (held.ContainsKey(DateTime.SpecifyKind(h, DateTimeKind.Utc)))
            {
                continue;
            }

            if (gaps.Count > 0 && gaps[^1].To == h)
            {
                gaps[^1] = (gaps[^1].From, h.AddHours(1));
            }
            else
            {
                gaps.Add((h, h.AddHours(1)));
            }
        }

        /* A range that spans held hours reads them from the io hourly too, which gives the same sums. */
        while (gaps.Count > MaxGapRanges)
        {
            var nearest = 1;
            for (var i = 2; i < gaps.Count; i++)
            {
                if (gaps[i].From - gaps[i - 1].To < gaps[nearest].From - gaps[nearest - 1].To)
                {
                    nearest = i;
                }
            }

            gaps[nearest - 1] = (gaps[nearest - 1].From, gaps[nearest].To);
            gaps.RemoveAt(nearest);
        }

        return gaps;
    }

    /// <summary>Adds the hours <paramref name="sql"/> returns over <paramref name="parameters"/>, in <see cref="Hourly"/>'s columns.</summary>
    private static async Task ReadRowsAsync(
        NpgsqlDataSource postgres, string sql, int timeout, Dictionary<DateTime, QueryStatsHour> rows, CancellationToken ct, params object[] parameters)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = timeout;
        foreach (var value in parameters)
        {
            switch (value)
            {
                case DateTime time:
                    command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, time);
                    break;
                default:
                    command.Parameters.AddWithValue(value);
                    break;
            }
        }

        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var hour = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
            rows[hour] = new QueryStatsHour(
                hour,
                reader.IsDBNull(1) ? null : reader.GetDouble(1),
                reader.IsDBNull(2) ? null : reader.GetDouble(2),
                reader.IsDBNull(3) ? null : reader.GetDouble(3),
                reader.IsDBNull(4) ? null : DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc));
        }
    }

    /// <summary><see cref="RunsSql"/> over [<paramref name="from"/>, <paramref name="to"/>), by hour.</summary>
    private static async Task<Dictionary<DateTime, (double? Minutes, DateTime? From)>> ReadRunMinutesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime from, DateTime to, int timeout, Func<string, Task>? beforeStatement, CancellationToken ct)
    {
        if (beforeStatement is not null)
        {
            await beforeStatement("runs");
        }

        var minutes = new Dictionary<DateTime, (double? Minutes, DateTime? From)>();
        await using var command = postgres.CreateCommand(RunsSql);
        command.CommandTimeout = timeout;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, from);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, to);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            minutes[DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc)] = (
                reader.IsDBNull(1) ? null : reader.GetDouble(1),
                reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc));
        }

        return minutes;
    }

    /// <summary>Sets the collected minutes and covered start of every rollup hour in [<paramref name="from"/>, <paramref name="to"/>), both
    /// null where the hour has no run.</summary>
    private static void ApplyRunMinutes(
        DateTime from, DateTime to, Dictionary<DateTime, (double? Minutes, DateTime? From)> minutes, Dictionary<DateTime, QueryStatsHour> rows)
    {
        var fromUtc = DateTime.SpecifyKind(from, DateTimeKind.Utc);
        var toUtc = DateTime.SpecifyKind(to, DateTimeKind.Utc);
        foreach (var hour in new List<DateTime>(rows.Keys))
        {
            if (hour >= fromUtc && hour < toUtc)
            {
                var run = minutes.GetValueOrDefault(hour);
                rows[hour] = rows[hour] with { CollectedMinutes = run.Minutes, CoveredFromUtc = run.From };
            }
        }
    }
}
