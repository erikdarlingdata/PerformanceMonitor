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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

public partial class LocalDataService
{
    /// <summary>
    /// CPU utilization for charting. <c>sample_time</c> is server local time, not UTC. WPF charts ask for
    /// <see cref="CpuTimeFrame.Utc"/> and plot <c>SampleTimeUtc</c>.
    ///
    /// <para>Each sample is windowed on the time it was measured (<see cref="CpuSamplesSql"/>, #13535), whatever the server's clock says.</para>
    ///
    /// <para><paramref name="frame"/> (#4766) picks the bucket clock. ServerLocal merges a repeated hour's two readings into one
    /// point, Utc keeps two. Points return in time order. MCP <c>get_cpu_utilization</c> reads the same samples through
    /// <c>GetCpuBucketsAsync</c>.</para>
    /// </summary>
    /// <param name="serverClock">
    /// <paramref name="serverId"/>'s own clock. <c>null</c> uses the selected tab's, right only for that WPF tab. Any caller
    /// that picks its own server (every MCP tool) must pass it, or the window comes back shifted or empty with no error.
    /// </param>
    /// <param name="frame">The clock the points are bucketed on (#4766).</param>
    public async Task<List<CpuUtilizationRow>> GetCpuUtilizationAsync(int serverId, int hoursBack = 4, DateTime? fromDate = null, DateTime? toDate = null, DateTime? asOfUtc = null, ServerClock? serverClock = null, CpuTimeFrame frame = CpuTimeFrame.ServerLocal)
    {
        var clock = serverClock ?? ServerTimeHelper.ActiveServerClock;
        var anchor = asOfUtc ?? DateTime.UtcNow;
        var (startUtc, endUtc) = GetTimeRange(hoursBack, fromDate, toDate, anchor);
        var stampsArePlatformUtc = await CpuStampsArePlatformUtcAsync(serverId);

        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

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
        command.Parameters.Add(new DuckDBParameter { Value = stampsArePlatformUtc });
        command.Parameters.Add(new DuckDBParameter { Value = bucketMinutes });
        if (!utcFrame)
        {
            command.Parameters.Add(new DuckDBParameter { Value = GetTimeRangeServerLocal(hoursBack, fromDate, toDate, anchor, clock).startTime });
        }

        /* BucketStart and FirstSampleTime are in UTC in the UTC frame and on the server's clock in the other. */
        var rows = new List<(DateTime BucketStart, int SqlCpu, int? OtherCpu, int? TotalCpu, DateTime FirstSampleTime)>();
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
                reader.IsDBNull(5) ? null : reader.GetInt32(5),
                reader.GetDateTime(3)));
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
                /* Two readings of a repeated hour are two instants that read the same wall time. */
                item.SampleTimeUtc = stamp;
                item.SampleTime = clock.ToServerLocal(stamp);
            }
            else
            {
                item.SampleTime = stamp;
                item.SampleTimeUtc = clock.ToUtc(stamp);
                item.SampleTimeNamesTwoInstants = serverZone.IsAmbiguousTime(DateTime.SpecifyKind(stamp, DateTimeKind.Unspecified));
            }

            items.Add(item);
        }

        return items;
    }

    /// <summary>
    /// The bucketed CPU trend statement text (#4234) in the server-local frame,
    /// <see cref="CpuUtilizationTrendSqlFor"/>'s <see cref="CpuTimeFrame.ServerLocal"/> statement.
    /// </summary>
    internal static string CpuUtilizationTrendSql => CpuUtilizationTrendSqlFor(CpuTimeFrame.ServerLocal);

    /// <summary>How long after a window's end a collection can still store samples of that window (#13535). After an outage the collector
    /// stores up to 256 one-minute ring buffer records, or the hour <c>sys.dm_db_resource_stats</c> keeps.</summary>
    private const int CpuLongestCatchupHours = 5;

    /// <summary>How far a collection's newest sample may be from <c>collection_time</c> and still be a right clock's (#13535).
    /// A stamp can be this far after its own <c>collection_time</c>, so the read starts this long before the window.</summary>
    internal const int CpuNewestSampleToleranceSeconds = 120;

    /// <summary>
    /// The CPU samples measured in a window, each at the time it was measured (#13535): <c>measured_utc</c>, the server's own
    /// <c>sample_time</c> and the two CPU columns. $1 server_id, $2/$3 UTC window, $4 true when the stamps are the platform's own UTC.
    /// <para>The server's clock is not trusted. A collection's newest sample is at most about a minute old, so the distance from it to
    /// <c>collection_time</c> is the clock's error plus its UTC offset. A distance close to a whole quarter hour is taken out as that quarter
    /// hour, which keeps a right clock's stamps exact. Any other is taken out whole. Darling twin: <c>CpuSampleTimeSql</c>.</para>
    /// </summary>
    internal static readonly string CpuSamplesSql = CpuSamplesSqlFor("$2", "$3", "$4");

    /// <summary><see cref="CpuSamplesSql"/> over another statement's placeholders: the window is (start, end].</summary>
    internal static string CpuSamplesSqlFor(string start, string end, string stampsArePlatformUtc) => $@"
    SELECT measured_utc, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization
    FROM
    (
        SELECT
            stamp - to_microseconds(CAST(1000000 * (CASE
                WHEN {stampsArePlatformUtc} THEN 0
                WHEN ABS(ahead - 900 * ROUND(ahead / 900)) <= {CpuNewestSampleToleranceSeconds} THEN 900 * ROUND(ahead / 900)
                ELSE ahead
            END) AS BIGINT)) AS measured_utc,
            sample_time,
            sqlserver_cpu_utilization,
            other_process_cpu_utilization
        FROM
        (
            SELECT
                COALESCE(sample_time_utc, sample_time) AS stamp,
                epoch(CASE WHEN sample_time_utc IS NULL
                           THEN MAX(sample_time) OVER (PARTITION BY collection_time)
                           ELSE MAX(sample_time_utc) OVER (PARTITION BY collection_time) END - collection_time) AS ahead,
                sample_time,
                sqlserver_cpu_utilization,
                other_process_cpu_utilization
            FROM v_cpu_utilization_stats
            WHERE server_id = $1
            AND   collection_time > {start} - INTERVAL {CpuNewestSampleToleranceSeconds} SECOND
            AND   collection_time <= {end} + INTERVAL {CpuLongestCatchupHours} HOUR
        ) AS stamped
    ) AS placed
    WHERE measured_utc > {start}
    AND   measured_utc <= {end}";

    /// <summary>
    /// Whether the server's CPU stamps are the platform's own UTC (#13535): an Azure SQL Database, whose <c>end_time</c> needs no
    /// correction and whose newest row can be late. A server with no stored edition is judged by <see cref="LiveEngineEditionLookup"/>.
    /// </summary>
    internal async Task<bool> CpuStampsArePlatformUtcAsync(int serverId)
    {
        var edition = await GetSqlEngineEditionAsync(serverId);
        if (edition == CollectorEngineCapability.UnknownEngineEdition)
        {
            edition = LiveEngineEditionLookup?.Invoke(serverId) ?? CollectorEngineCapability.UnknownEngineEdition;
        }

        return edition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition;
    }

    /// <summary>The engine edition the connection check read, by storage server id (#13645). It stands in for a stored edition that is
    /// missing because the server properties collector never ran.</summary>
    internal Func<int, int>? LiveEngineEditionLookup { get; init; }

    /// <summary>
    /// The bucketed CPU trend SQL (#4234) over <see cref="CpuSamplesSql"/>, separate so its shape is testable without DuckDB. $1 to $4 as
    /// there, $5 bucket minutes, $6 the window start on the server's clock (the server-local frame only, clamps its first bucket).
    /// A NULL reading counts as 0. The frame (#4766) never changes which samples are read.
    /// </summary>
    internal static string CpuUtilizationTrendSqlFor(CpuTimeFrame frame)
    {
        var (stamp, start) = frame == CpuTimeFrame.Utc ? ("measured_utc", "$2") : ("sample_time", "$6");

        return $@"
WITH raw AS
({CpuSamplesSql}
)
SELECT
    GREATEST(time_bucket(to_minutes(CAST($5 AS INTEGER)), {stamp}, {TrendBuckets.OriginSql}), {start}) AS bucket_start,
    CAST(ROUND(AVG(COALESCE(sqlserver_cpu_utilization, 0))) AS INTEGER) AS sql_server_cpu,
    CAST(ROUND(AVG(other_process_cpu_utilization)) AS INTEGER) AS other_process_cpu,
    MIN({stamp}) AS first_sample_time,
    COUNT(*) AS sample_count,
    CAST(ROUND(AVG(CASE WHEN other_process_cpu_utilization IS NOT NULL THEN COALESCE(sqlserver_cpu_utilization, 0) + other_process_cpu_utilization END)) AS INTEGER) AS total_cpu
FROM raw
GROUP BY 1
ORDER BY 1";
    }

    /// <summary>
    /// The attributed-CPU denominator's pieces (#2320): sample count, coverage bounds and average SQL CPU% over the window.
    /// A catch-up collection stores hours of samples under one collection_time, so the window and the coverage use each sample's own
    /// instant, and collection_time only bounds the scan (#14261). Takes the window explicitly so the caller hands identical bounds to CpuAttribution.Compute.
    /// </summary>
    public async Task<CpuWindowAggregateRow> GetCpuWindowAggregateAsync(int serverId, DateTime startUtc, DateTime endUtc)
    {
        using var connection = await OpenConnectionAsync();
        using var command = connection.CreateCommand();

        command.CommandText = @"
SELECT
    COUNT(*),
    MIN(COALESCE(sample_time_utc, collection_time)),
    MAX(COALESCE(sample_time_utc, collection_time)),
    AVG(CAST(sqlserver_cpu_utilization AS DOUBLE))
FROM v_cpu_utilization_stats
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   COALESCE(sample_time_utc, collection_time) > $2
AND   COALESCE(sample_time_utc, collection_time) <= $3";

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

    /// <summary>The instant the sample was measured, so the two readings of a repeated hour are two points. Points are in instant order and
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
    /// <see cref="SampleTimeUtc"/> is then only the first of the two instants. Always false in the Utc frame, which is cut on the instant.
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
