/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>
/// One UTC hour of one server's query stats (#10534), from <c>collect.query_stats</c> (raw) or its io hourly rollup
/// (<c>query_stats_io_hourly</c>). Every figure is null where the hour holds no row, never 0.
/// <list type="bullet">
/// <item><see cref="QueryCpuSeconds"/>: the summed worker time in seconds (raw <c>delta_worker_time</c>, rollup <c>worker_time_sum</c>).</item>
/// <item><see cref="Executions"/>: the summed executions (raw <c>delta_execution_count</c>, rollup <c>execution_count_sum</c>).</item>
/// <item><see cref="CollectedMinutes"/>: the minutes of the hour the collections cover, at most 60. Raw: each collection's
/// <c>sample_interval_seconds</c> counted once per collection time, null where no collection of the hour carries an interval. Rollup:
/// each successful query_stats run in <c>collect.collection_log</c> in the hour, counted once with the time since the server's previous
/// successful run, and 0 when that run is past the collector's gap limit or more than two hours earlier, so null only where the hour
/// has no run in the log.</item>
/// <item><see cref="CoveredFromUtc"/>: the earliest start of the hour's collections, each collection's time less its interval, so before
/// the hour when a delta collected in it covers time before it. A raw collection with no interval may cover any earlier time, so it gives
/// 0001-01-01. A rollup run always carries an interval. Null where the hour holds no collection (a rollup hour with no run in the log).</item>
/// </list>
/// A negative delta is not collected: a raw row whose worker time or executions is negative is left out of that sum, and a rollup group
/// whose <c>worker_time_min</c> or <c>execution_count_min</c> is negative is left out of that sum. An hour with only such rows gives null.
/// </summary>
public sealed record QueryStatsHour(DateTime HourUtc, double? QueryCpuSeconds, double? Executions, double? CollectedMinutes, DateTime? CoveredFromUtc = null);

/// <summary>
/// What the PerfCast resize reads for one server (#10534).
/// <list type="bullet">
/// <item><see cref="QueryHours"/>: every UTC hour that meets (as_of minus lookback, as_of], oldest first, from the query stats.</item>
/// <item><see cref="CpuCounts"/> and <see cref="CpuCountSource"/>: the CPU count samples with their sample times, read and ruled by
/// <see cref="DarlingHeadroomReader"/>'s own count read for the projection, over the projection's window [as_of minus lookback, as_of).</item>
/// <item><see cref="QuerySource"/>: "raw" or "stitched" (the io hourly's whole hours with raw below and above them), how the query hours
/// were read.</item>
/// </list>
/// </summary>
public sealed record PerfCastResizeRead(
    IReadOnlyList<QueryStatsHour> QueryHours,
    IReadOnlyList<CpuCountSample> CpuCounts,
    string? CpuCountSource,
    string QuerySource);

/// <summary>
/// The store read behind the PerfCast resize (#10534): per UTC hour, query CPU seconds, executions and collected minutes summed over one
/// server, and the CPU count samples the projection reads, in one call under one deadline. Query hours split over raw and the io hourly
/// as <see cref="PerfCastConsumerReader"/> splits them (<see cref="PerfCastConsumerReader.PlanHourly"/>): the rollup's whole hours in
/// [from, to) and the raw rows in (start, from) and [to, end]. Where the coverage is not measured, from and to are the io hourly's own
/// first and last buckets for the server inside the window. The lookback is clamped to <see cref="CpuHeadroomEngine.MaxLookbackDays"/>,
/// as the projection clamps its own.
/// </summary>
public static class DarlingPerfCastResizeReader
{
    private const string RawBelowRollup = "collection_time > $2 AND collection_time < $4";
    private const string RawAboveRollup = "collection_time >= $5 AND collection_time <= $3";
    private const string RawWindow = "collection_time > $2 AND collection_time <= $3";
    private const string RollupStitched = "f.bucket >= $4 AND f.bucket < $5";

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
    /// $1 server_id, $2/$3 the rollup's hours [$2, $3): per hour, the minutes the server's successful query_stats runs cover. Each run in
    /// <c>collect.collection_log</c> counts once with the time since the previous successful run, read from two hours below $2 so the
    /// first run of the span has one. Capped at 60 as the query hours are. The log is kept
    /// <see cref="DarlingRetentionHorizons.CollectionLogRetentionDays"/> days, past the 28-day lookback. The covered start is each run's
    /// time less its interval. A run more than <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/> after the run before it, or
    /// with no previous run in the two-hour reach (so its previous run, if any, is past that gap too), counts with interval 0, for its
    /// minutes and its covered start: past that gap the collector discards its baselines and stores a zero delta with no interval, so the
    /// run covers nothing before itself, as the raw arm reads it (#10836, #10866). Every run so carries an interval, and an hour whose
    /// runs all count 0 reads 0 minutes.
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
        Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf, CancellationToken cancellationToken, bool readCpuCounts = true)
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

        var (measured, plan) = PerfCastConsumerReader.PlanHourly(await coverageOf(postgres, ct), TimescaleSupport.QueryStatsHourlyView, start, end);
        string sql = RawSql;
        string source = "raw";
        (DateTime From, DateTime To)? rollup = null;
        if (plan is not null)
        {
            (sql, source) = (StitchedSqlOver(plan.Relation), "stitched");
            rollup = (DateTime.SpecifyKind(plan.From, DateTimeKind.Unspecified), DateTime.SpecifyKind(plan.To, DateTimeKind.Unspecified));
        }
        else if (!measured && await IoSpanAsync(postgres, serverId, start, end, timeout, ct) is { } span)
        {
            (sql, source, rollup) = (StitchedSqlOver(IoHourly), "stitched", span);
        }

        var rows = new Dictionary<DateTime, QueryStatsHour>();
        await using (var command = postgres.CreateCommand(sql))
        {
            command.CommandTimeout = timeout;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            if (rollup is { } r)
            {
                command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, r.From);
                command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, r.To);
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

        if (rollup is { } covered)
        {
            await ApplyRunMinutesAsync(postgres, serverId, covered.From, covered.To, timeout, rows, ct);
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

    /// <summary>Sets the collected minutes and covered start of every rollup hour in [<paramref name="from"/>, <paramref name="to"/>) from
    /// <see cref="RunsSql"/>, both null where the hour has no run.</summary>
    private static async Task ApplyRunMinutesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime from, DateTime to, int timeout, Dictionary<DateTime, QueryStatsHour> rows, CancellationToken ct)
    {
        var minutes = new Dictionary<DateTime, (double? Minutes, DateTime? From)>();
        await using (var command = postgres.CreateCommand(RunsSql))
        {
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
        }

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
