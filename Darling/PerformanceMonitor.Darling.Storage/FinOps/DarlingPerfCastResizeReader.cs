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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage.FinOps;

/// <summary>
/// One UTC hour of one server's query stats (#10534), from <c>collect.query_stats</c> (raw) or its io hourly rollup
/// (<c>query_stats_io_hourly</c>). Every figure is null where the hour holds no row, never 0.
/// <list type="bullet">
/// <item><see cref="QueryCpuSeconds"/>: the summed worker time in seconds (raw <c>delta_worker_time</c>, rollup <c>worker_time_sum</c>).</item>
/// <item><see cref="Executions"/>: the summed executions (raw <c>delta_execution_count</c>, rollup <c>execution_count_sum</c>).</item>
/// <item><see cref="CollectedMinutes"/>: the minutes of the hour the collections cover, at most 60. Raw: each collection's
/// <c>sample_interval_seconds</c> counted once per collection time. Rollup: the largest <c>sample_interval_seconds_sum</c> of one query
/// group in the hour, the coverage of a query present in every collection. Null where no row of the hour carries an interval.</item>
/// </list>
/// A negative delta is not collected: a raw row whose worker time or executions is negative is left out of that sum, and a rollup group
/// whose <c>worker_time_min</c> or <c>execution_count_min</c> is negative is left out of that sum. An hour with only such rows gives null.
/// </summary>
public sealed record QueryStatsHour(DateTime HourUtc, double? QueryCpuSeconds, double? Executions, double? CollectedMinutes);

/// <summary>
/// What the PerfCast resize reads for one server (#10534).
/// <list type="bullet">
/// <item><see cref="QueryHours"/>: every UTC hour that meets (as_of minus lookback, as_of], oldest first, from the query stats.</item>
/// <item><see cref="CpuCounts"/> and <see cref="CpuCountSource"/>: the CPU count samples with their sample times, read and ruled as
/// <see cref="DarlingHeadroomReader"/> reads them for the projection, over the projection's window [as_of minus lookback, as_of).</item>
/// <item><see cref="QuerySource"/>: "raw", "rollup" or "stitched", how the query hours were read.</item>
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
/// [from, to) and the raw rows in (start, from) and [to, end].
/// </summary>
public static class DarlingPerfCastResizeReader
{
    private const string RawBelowRollup = "collection_time > $2 AND collection_time < $4";
    private const string RawAboveRollup = "collection_time >= $5 AND collection_time <= $3";
    private const string RawWindow = "collection_time > $2 AND collection_time <= $3";
    private const string RollupStitched = "f.bucket >= $4 AND f.bucket < $5";
    /* A bucket holds its whole hour, so the rollup alone reads only the hours wholly inside the window: a partial first or last hour is
       left out (null) rather than read past as_of. */
    private const string RollupWindow = "f.bucket >= $2 AND f.bucket <= $3 - interval '1 hour'";

    /* The rollup arm's FROM item and its coverage expression. The io hourly carries sample_interval_seconds_sum. A stitched relation
       (RollupCoverage.StitchedRelationSql) selects the registered stitch columns only, which carry no interval, so its hours have no
       collected minutes. */
    private const string RollupFromPlaceholder = "$ROLLUP$";
    private const string RollupCoveredPlaceholder = "$COVERED$";
    private static readonly string IoHourly = $"collect.{TimescaleSupport.QueryStatsIoHourlyView} AS f";
    private const string IoCovered = "max(f.sample_interval_seconds_sum)";
    private const string NotCovered = "NULL::numeric";

    /* Each collection's interval counts once, however many query rows it wrote, so a half-covered hour reports 30 minutes. */
    private static string RawArm(string time) => $@"
SELECT date_trunc('hour', c.collection_time) AS hour_utc, sum(c.worker) AS worker_us, sum(c.execs) AS execs, sum(c.interval_s) AS covered_s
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

    private static string RollupArm(string buckets) => $@"
SELECT f.bucket AS hour_utc,
       sum(f.worker_time_sum) FILTER (WHERE f.worker_time_min >= 0) AS worker_us,
       sum(f.execution_count_sum) FILTER (WHERE f.execution_count_min >= 0) AS execs,
       {RollupCoveredPlaceholder} AS covered_s
FROM {RollupFromPlaceholder}
WHERE f.server_id = $1 AND {buckets}
GROUP BY 1";

    private static string Over(string sql, string relation, string covered) =>
        sql.Replace(RollupFromPlaceholder, relation, StringComparison.Ordinal).Replace(RollupCoveredPlaceholder, covered, StringComparison.Ordinal);

    /* Collected minutes are capped at 60 with a CASE, not least(): least() skips a NULL, so an hour with no interval would read 60. */
    private static string Hourly(string arms) => $@"
SELECT hour_utc,
       sum(worker_us)::double precision / 1000000.0 AS cpu_seconds,
       sum(execs)::double precision AS executions,
       CASE WHEN sum(covered_s) >= 3600 THEN 60.0::double precision ELSE sum(covered_s)::double precision / 60.0 END AS collected_minutes
FROM ({arms}
) AS arms
GROUP BY hour_utc
ORDER BY hour_utc";

    /// <summary>The raw rows alone, collection_time in ($2, $3].</summary>
    public static readonly string RawSql = Hourly(RawArm(RawWindow));

    /// <summary>The io hourly alone, the buckets wholly inside the window (from $2 to $3 minus an hour), where the store holds it and its
    /// coverage is not measured.</summary>
    public static readonly string RollupSql = Over(Hourly(RollupArm(RollupWindow)), IoHourly, IoCovered);

    /// <summary>The raw rows in ($2, $4), the rollup's whole hours in [$4, $5) over <see cref="RollupFromPlaceholder"/> and the raw rows in
    /// [$5, $3]: <see cref="PerfCastConsumerReader"/>'s stitched split.</summary>
    internal static readonly string StitchedSql = Hourly(RawArm(RawBelowRollup) + "\nUNION ALL" + RollupArm(RollupStitched) + "\nUNION ALL" + RawArm(RawAboveRollup));

    /// <summary><see cref="StitchedSql"/> over the plan's relation: the io hourly alone gives its collected minutes, any other stitched
    /// relation gives none for its hours.</summary>
    internal static string StitchedSqlOver(string relation) =>
        Over(StitchedSql, relation, string.Equals(relation, IoHourly, StringComparison.Ordinal) ? IoCovered : NotCovered);

    /// <summary>Reads one server's query hours over (<paramref name="asOfUtc"/> minus <paramref name="lookback"/>, <paramref name="asOfUtc"/>]
    /// and its CPU count samples, every query under <paramref name="deadline"/>. The hours route on the store's cached rollup coverage.</summary>
    public static Task<PerfCastResizeRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, TimeSpan lookback, TimeSpan deadline, CancellationToken cancellationToken = default) =>
        ReadAsync(postgres, serverId, asOfUtc, lookback, deadline,
            async (p, ct) => (await ComposeStoreAvailability.GetRollupsAsync(p, ct)).Coverage, cancellationToken);

    /// <summary><see cref="ReadAsync(NpgsqlDataSource, int, DateTime, TimeSpan, TimeSpan, CancellationToken)"/> over the coverage
    /// <paramref name="coverageOf"/> answers.</summary>
    internal static async Task<PerfCastResizeRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, TimeSpan lookback, TimeSpan deadline,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(coverageOf);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(lookback, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(deadline, TimeSpan.Zero);
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(deadline);
        var ct = budget.Token;
        var timeout = Math.Max(1, (int)Math.Ceiling(deadline.TotalSeconds));
        var end = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified);
        var start = end - lookback;

        var (measured, plan) = PerfCastConsumerReader.PlanHourly(await coverageOf(postgres, ct), TimescaleSupport.QueryStatsHourlyView, start, end);
        string sql;
        string source;
        if (plan is not null)
        {
            (sql, source) = (StitchedSqlOver(plan.Relation), "stitched");
        }
        else if (measured)
        {
            (sql, source) = (RawSql, "raw");
        }
        else
        {
            await using var probe = postgres.CreateCommand("SELECT to_regclass($1) IS NOT NULL");
            probe.CommandTimeout = timeout;
            probe.Parameters.AddWithValue("collect." + TimescaleSupport.QueryStatsIoHourlyView);
            (sql, source) = await probe.ExecuteScalarAsync(ct) is true ? (RollupSql, "rollup") : (RawSql, "raw");
        }

        var rows = new Dictionary<DateTime, QueryStatsHour>();
        await using (var command = postgres.CreateCommand(sql))
        {
            command.CommandTimeout = timeout;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            if (plan is not null)
            {
                command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(plan.From, DateTimeKind.Unspecified));
                command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(plan.To, DateTimeKind.Unspecified));
            }

            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var hour = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
                rows[hour] = new QueryStatsHour(
                    hour,
                    reader.IsDBNull(1) ? null : reader.GetDouble(1),
                    reader.IsDBNull(2) ? null : reader.GetDouble(2),
                    reader.IsDBNull(3) ? null : reader.GetDouble(3));
            }
        }

        /* Every hour that meets (start, end]: from start's hour to below end, plus end's own hour when a row was collected at end exactly. */
        var hours = new List<QueryStatsHour>();
        var startUtc = DateTime.SpecifyKind(start, DateTimeKind.Utc);
        var endUtc = DateTime.SpecifyKind(end, DateTimeKind.Utc);
        for (var h = new DateTime(startUtc.Year, startUtc.Month, startUtc.Day, startUtc.Hour, 0, 0, DateTimeKind.Utc); h < endUtc; h = h.AddHours(1))
        {
            hours.Add(rows.Remove(h, out var row) ? row : new QueryStatsHour(h, null, null, null));
        }

        hours.AddRange(rows.Values);
        hours.Sort((a, b) => a.HourUtc.CompareTo(b.HourUtc));

        var (counts, countSource) = await ReadCpuCountsAsync(postgres, serverId, start, end, timeout, ct);
        return new PerfCastResizeRead(hours, counts, countSource, source);
    }

    /// <summary>The CPU count samples over [<paramref name="start"/>, <paramref name="end"/>), read and ruled as
    /// <see cref="DarlingHeadroomReader.ReadAsync"/> reads them: the cpu_scheduler_stats counts (the newest before start carried only when
    /// the window holds one), the properties series, and <see cref="DarlingHeadroomReader.ApplyCountRule"/>.</summary>
    private static async Task<(IReadOnlyList<CpuCountSample> Counts, string? Source)> ReadCpuCountsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int timeout, CancellationToken ct)
    {
        var samples = new List<(DateTime At, int Count)>();
        await using (var command = Command(postgres, DarlingHeadroomReader.CpuCountsSql, serverId, start, end, timeout))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                samples.Add((DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), reader.GetInt32(1)));
            }
        }

        if (!samples.Exists(s => s.At >= DateTime.SpecifyKind(start, DateTimeKind.Utc)))
        {
            samples.Clear();
        }

        int? engineEdition = null;
        await using (var command = postgres.CreateCommand(DarlingHeadroomReader.PropertiesSql))
        {
            command.CommandTimeout = timeout;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            await using var reader = await command.ExecuteReaderAsync(ct);
            if (await reader.ReadAsync(ct))
            {
                engineEdition = reader.IsDBNull(0) ? null : reader.GetInt32(0);
            }
        }

        var vcores = new List<(DateTime At, int? Vcores)>();
        var propertyCounts = new List<(DateTime At, int? CpuCount)>();
        var hosted = ServerHardwareScope.HardwareIsTheHosts(engineEdition);
        await using (var command = Command(postgres, DarlingHeadroomReader.PropertiesSeriesSql, serverId, start, end, timeout))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var at = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
                if (hosted)
                {
                    vcores.Add((at, reader.IsDBNull(1) ? null : reader.GetInt32(1)));
                }

                propertyCounts.Add((at, reader.IsDBNull(2) ? null : reader.GetInt32(2)));
            }
        }

        return DarlingHeadroomReader.ApplyCountRule(samples, engineEdition, vcores, propertyCounts);
    }

    private static NpgsqlCommand Command(NpgsqlDataSource postgres, string sql, int serverId, DateTime start, DateTime end, int timeout)
    {
        var command = postgres.CreateCommand(sql);
        command.CommandTimeout = timeout;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
        return command;
    }
}
