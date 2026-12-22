/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// CPU utilization for charting. <c>sample_time</c> is server local time, not UTC. WPF charts ask for
    /// <see cref="CpuTimeFrame.Utc"/> and plot <c>SampleTimeUtc</c>.
    ///
    /// <para>A row with <c>sample_time_utc</c> is windowed on it, one without on <c>sample_time</c> against server-local bounds,
    /// so a window across a DST change selects both (#3653, #4766). Known limit: an old row in the repeated autumn hour names
    /// two instants, so a bound there compares wall time only.</para>
    ///
    /// <para><paramref name="frame"/> (#4766) picks the bucket clock. ServerLocal merges a repeated hour's two readings into one
    /// point, Utc keeps two, and never merges a row lacking <c>sample_time_utc</c> with rows that have it. Points return in
    /// instant order. MCP <c>get_cpu_utilization</c> reads this window through <c>GetCpuBucketsAsync</c>.</para>
    /// </summary>
    /// <param name="serverClock">
    /// <paramref name="serverId"/>'s own clock. <c>null</c> uses the selected tab's, right only for that WPF tab. Any caller
    /// that picks its own server (every MCP tool) must pass it, or the window comes back shifted or empty with no error.
    /// </param>
    /// <param name="frame">The clock the points are bucketed on (#4766).</param>
    public async Task<List<CpuUtilizationRow>> GetCpuUtilizationAsync(int serverId, int hoursBack = 4, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null, ServerClock? serverClock = null, CpuTimeFrame frame = CpuTimeFrame.ServerLocal)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        /* sample_time is in server local time, not UTC. Both windows are asked for: the UTC bounds, the same
           instants taken from the one anchor so a preset window is exact (a custom range arrives as UTC and
           passes through GetTimeRange unchanged, #4766), and the server-local bounds this read always computed. A row with a sample_time_utc is
           compared on it against the UTC bounds; a row without one (collected before v63) is compared on its
           server-local sample_time against the server-local bounds, so neither arm applies one offset to the
           whole window and both are exact on each side of a daylight saving change. */
        var clock = serverClock ?? ServerTimeHelper.ActiveServerClock;
        var anchor = asOfUtc ?? DateTime.UtcNow;
        var (startUtc, endUtc) = GetTimeRange(hoursBack, fromDate, toDate, anchor);
        var (startTime, endTime) = GetTimeRangeServerLocal(hoursBack, fromDate, toDate, anchor, clock);

        /* #4234: bucketed to TrendBudget.Chart's point budget so the Overview lane and this same read's CPU
           tab chart stop shipping one point per collection over a multi-day window. seriesCount is always 1 —
           SqlServerCpu/OtherProcessCpu ride the SAME row/bucket, not separate series. The bucket width comes
           from the window's real length, not its wall-clock span, which a daylight saving change moves by an hour. */
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((endUtc - startUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        var utcFrame = frame == CpuTimeFrame.Utc;
        command.CommandText = CpuUtilizationTrendSqlFor(frame);

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });
        command.Parameters.Add(new DuckDBParameter { Value = startTime });
        command.Parameters.Add(new DuckDBParameter { Value = endTime });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });

        /* BucketIsServerLocal says which clock BucketStart and FirstSampleTime are in. The server-local frame cuts
           every bucket on sample_time, so it is always true and the statement does not return it; the UTC frame
           returns it as a sixth column, false for a bucket of rows that had a sample_time_utc. */
        var rows = new List<(DateTime BucketStart, int SqlCpu, int? OtherCpu, int? TotalCpu, DateTime FirstSampleTime, long SampleCount, bool BucketIsServerLocal)>();
        var everyBucketSingleton = true;

        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var sampleCount = reader.GetInt64(4);
            if (sampleCount != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.GetDateTime(0),
                reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetInt32(2),
                reader.IsDBNull(utcFrame ? 6 : 5) ? null : reader.GetInt32(utcFrame ? 6 : 5),
                reader.GetDateTime(3),
                sampleCount,
                !utcFrame || reader.GetBoolean(5)));
        }

        /* Every bucket in this call held exactly one physical sample: stamp each point at that sample's OWN
           clock instead of the bucket grid line, so a window narrow enough to never merge two collections
           renders byte-identical to the pre-#4234 per-collection read. */
        var items = new List<CpuUtilizationRow>(rows.Count);
        var serverZone = clock.AsTimeZone();
        foreach (var row in rows)
        {
            var stamp = everyBucketSingleton ? row.FirstSampleTime : row.BucketStart;
            var item = new CpuUtilizationRow
            {
                SqlServerCpu = row.SqlCpu,
                OtherProcessCpu = row.OtherCpu,
                TotalCpu = row.TotalCpu
            };

            if (utcFrame)
            {
                /* A bucket of post-rung rows was cut on the instant already; one of pre-rung rows was cut on the
                   wall time, and the clock says which instant that names. The wall clock shown beside it is the
                   server's at that instant, so two readings of a repeated hour read the same wall time. The
                   point says when that wall time names two instants, because a chart can only word such a point
                   as a wall time; a wall time that happens once converted exactly and needs no such word. */
                var instant = row.BucketIsServerLocal ? clock.ToUtc(stamp) : stamp;
                item.SampleTimeUtc = instant;
                item.SampleTime = clock.ToServerLocal(instant);
                item.SampleTimeNamesTwoInstants = row.BucketIsServerLocal
                    && serverZone.IsAmbiguousTime(DateTime.SpecifyKind(stamp, DateTimeKind.Unspecified));
            }
            else
            {
                item.SampleTime = stamp;
                item.SampleTimeUtc = clock.ToUtc(stamp);
                item.SampleTimeNamesTwoInstants = serverZone.IsAmbiguousTime(DateTime.SpecifyKind(stamp, DateTimeKind.Unspecified));
            }

            items.Add(item);
        }

        /* The statement can only order a bucket within the clock it was cut on, so the pre-rung buckets come
           back apart from the post-rung ones; the stable sort puts them in one line by instant. */
        return utcFrame ? items.OrderBy(i => i.SampleTimeUtc).ToList() : items;
    }

    /// <summary>
    /// The bucketed CPU trend statement text (#4234) in the server-local frame,
    /// <see cref="CpuUtilizationTrendSqlFor"/>'s <see cref="CpuTimeFrame.ServerLocal"/> statement.
    /// </summary>
    internal static string CpuUtilizationTrendSql => CpuUtilizationTrendSqlFor(CpuTimeFrame.ServerLocal);

    /// <summary>
    /// The bucketed CPU trend SQL (#4234), separate so its shape is testable without DuckDB. $1 server_id, $2/$3 UTC window,
    /// $4/$5 server-local window (for rows with no <c>sample_time_utc</c>; $4 also clamps the first bucket to the window),
    /// $6 bucket minutes. A NULL reading counts as 0.
    ///
    /// <para>The frame (#4766) never changes the WHERE. Under <see cref="CpuTimeFrame.Utc"/>, rows with <c>sample_time_utc</c>
    /// bucket on it, others on <c>sample_time</c>, and <c>bucket_is_server_local</c> says which. A window over the collector
    /// upgrade can split a bucket in two.</para>
    /// </summary>
    internal static string CpuUtilizationTrendSqlFor(CpuTimeFrame frame)
    {
        var utc = frame == CpuTimeFrame.Utc;

        var serverLocalBucket = $"GREATEST(time_bucket(to_minutes(CAST($6 AS INTEGER)), sample_time, {TrendBuckets.OriginSql}), $4)";
        var utcBucket = $"GREATEST(time_bucket(to_minutes(CAST($6 AS INTEGER)), sample_time_utc, {TrendBuckets.OriginSql}), $2)";

        /* The fragments are inline (no line breaks) so the server-local statement keeps its exact text. */
        var rawUtcColumn = utc ? " sample_time_utc," : string.Empty;
        var bucket = utc
            ? $"CASE WHEN sample_time_utc IS NULL THEN {serverLocalBucket} ELSE {utcBucket} END"
            : serverLocalBucket;
        var firstSample = utc ? "MIN(COALESCE(sample_time_utc, sample_time))" : "MIN(sample_time)";
        var bucketIsServerLocal = utc ? ", (sample_time_utc IS NULL) AS bucket_is_server_local" : string.Empty;
        var groupBy = utc ? "1, 6" : "1";

        return $@"
WITH raw AS
(
    SELECT
        sample_time,{rawUtcColumn}
        sqlserver_cpu_utilization,
        other_process_cpu_utilization
    FROM v_cpu_utilization_stats
    WHERE server_id = $1
    AND   (
              (sample_time_utc IS NOT NULL AND sample_time_utc > $2 AND sample_time_utc <= $3)
           OR (sample_time_utc IS NULL AND sample_time > $4 AND sample_time <= $5)
          )
)
SELECT
    {bucket} AS bucket_start,
    CAST(ROUND(AVG(COALESCE(sqlserver_cpu_utilization, 0))) AS INTEGER) AS sql_server_cpu,
    CAST(ROUND(AVG(other_process_cpu_utilization)) AS INTEGER) AS other_process_cpu,
    {firstSample} AS first_sample_time,
    COUNT(*) AS sample_count{bucketIsServerLocal},
    CAST(ROUND(AVG(CASE WHEN other_process_cpu_utilization IS NOT NULL THEN COALESCE(sqlserver_cpu_utilization, 0) + other_process_cpu_utilization END)) AS INTEGER) AS total_cpu
FROM raw
GROUP BY {groupBy}
ORDER BY {groupBy}";
    }

    /// <summary>
    /// The attributed-CPU denominator's pieces (#2320): sample count, coverage bounds and average SQL CPU% over the window.
    /// Windowed on collection_time (UTC), the same bounds the top-queries and top-procedures rankings use, so numerator and denominator
    /// share collection gaps. Takes the window explicitly so the caller hands identical bounds to CpuAttribution.Compute.
    /// </summary>
    public async Task<CpuWindowAggregateRow> GetCpuWindowAggregateAsync(int serverId, DateTime startUtc, DateTime endUtc)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT
    COUNT(*),
    MIN(collection_time),
    MAX(collection_time),
    AVG(CAST(sqlserver_cpu_utilization AS DOUBLE))
FROM v_cpu_utilization_stats
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3";

        command.Parameters.Add(new DuckDBParameter { Value = serverId });
        command.Parameters.Add(new DuckDBParameter { Value = startUtc });
        command.Parameters.Add(new DuckDBParameter { Value = endUtc });

        using var reader = await command.ExecuteReaderAsync();
        if (!await reader.ReadAsync())
        {
            return new CpuWindowAggregateRow(0, null, null, null);
        }

        return new CpuWindowAggregateRow(
            reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0)),
            reader.IsDBNull(1) ? null : reader.GetDateTime(1),
            reader.IsDBNull(2) ? null : reader.GetDateTime(2),
            reader.IsDBNull(3) ? null : reader.GetDouble(3));
    }
}

public sealed record CpuWindowAggregateRow(int SampleCount, DateTime? FirstSample, DateTime? LastSample, double? AvgSqlCpuPercent);

/// <summary>
/// The clock <see cref="LocalDataService.GetCpuUtilizationAsync"/> cuts its buckets on (#4766). Every point carries both
/// <see cref="CpuUtilizationRow.SampleTime"/> and <see cref="CpuUtilizationRow.SampleTimeUtc"/> in either frame.
/// </summary>
public enum CpuTimeFrame
{
    /// <summary>The server's wall clock, the default: rows are bucketed on <c>sample_time</c>. The two readings of a repeated autumn hour
    /// share a bucket and are one point, whose <see cref="CpuUtilizationRow.SampleTimeUtc"/> is the first of the two instants.</summary>
    ServerLocal = 0,

    /// <summary>The instant: a row with <c>sample_time_utc</c> is bucketed on it, so the two readings of a repeated hour are two points.
    /// A row without it is bucketed on its wall time, its bucket start taken through the server's clock (the first instant where the wall time
    /// names two), and <see cref="CpuUtilizationRow.SampleTimeNamesTwoInstants"/> says so. Points are in instant order and
    /// <see cref="CpuUtilizationRow.SampleTime"/> is the server's wall clock at <see cref="CpuUtilizationRow.SampleTimeUtc"/>.</summary>
    Utc = 1,
}

/// <summary>
/// One CPU point: a bucket's averages, or a single collection's own reading when no bucket merged two. The frame
/// the read was asked for (<see cref="CpuTimeFrame"/>) says how the point was cut; the two stamps are always set.
/// </summary>
public class CpuUtilizationRow
{
    /// <summary>The point's stamp on the server's wall clock. ServerLocal frame: the stamp the point was cut on, so a repeated hour is one point.
    /// Utc frame: the server's clock at <see cref="SampleTimeUtc"/>, so the two points share it.</summary>
    public DateTime SampleTime { get; set; }

    /// <summary>The point's instant in UTC, naive (Kind Unspecified). Utc frame: the bucket the point was cut on (its start, or the collection's
    /// own instant when no bucket merged two). ServerLocal frame: <see cref="SampleTime"/> taken through the server's clock. Never unset.</summary>
    public DateTime SampleTimeUtc { get; set; }

    /// <summary>
    /// True when the bucket was cut on the stored wall clock AND that wall time happens twice there (#4766), the repeated autumn hour.
    /// <see cref="SampleTimeUtc"/> is then only the first of the two instants. Covers ServerLocal points, and Utc-frame buckets of rows
    /// without a UTC stamp whose wall time falls in that hour. False for a wall time that happens once, for a bucket cut on the stored
    /// instant, and on a fixed-offset or UTC server.
    /// </summary>
    public bool SampleTimeNamesTwoInstants { get; set; }

    public int SqlServerCpu { get; set; }

    /// <summary>
    /// Other-process CPU, null for a bucket whose samples all lack it (SQL Server on Linux before 2025 CU1 cannot
    /// report host CPU, #1048, #7682). A missing figure is not zero: reading it as 0 drew the host as idle.
    /// </summary>
    public int? OtherProcessCpu { get; set; }

    /// <summary>
    /// Total non-idle CPU, null when the host's share is unknown. A bucket that mixes samples with and without
    /// other-process CPU averages only the samples that have it (#7682).
    /// </summary>
    public int? TotalCpu { get; set; }

    public int? IdleCpu => TotalCpu.HasValue ? Math.Max(0, 100 - TotalCpu.Value) : null;
}
