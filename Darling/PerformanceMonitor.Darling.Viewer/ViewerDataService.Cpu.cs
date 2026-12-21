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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One bucketed CPU point (#4234): SQL Server and other-process CPU percentages averaged over the bucket. Both fields are
/// <c>double</c> because the store's integer columns average to fractions. <c>SampleTime</c> is naive UTC: <c>sample_time_utc</c>
/// where the row has one (V134, #3653), else the server-local <c>sample_time</c> de-skewed by the read (#1262).
/// </summary>
public sealed record CpuUtilizationSample(DateTime SampleTime, double SqlServerCpu, double? OtherProcessCpu, double? TotalCpu)
{
    /// <summary>A sample whose total is the SQL figure plus the other-process figure, null with the latter.</summary>
    public CpuUtilizationSample(DateTime sampleTime, double sqlServerCpu, double? otherProcessCpu)
        : this(sampleTime, sqlServerCpu, otherProcessCpu, otherProcessCpu is null ? null : sqlServerCpu + otherProcessCpu)
    {
    }
}

public sealed partial class ViewerDataService
{
    /// <summary>
    /// Raw per-sample CPU read since <paramref name="sinceUtc"/>, bucketed to <see cref="TrendBuckets.AutoMinutes"/>'s width
    /// (#4234). $1 server_id, $2 window start (naive UTC), $3 bucket width in minutes. The window filters on
    /// <c>collection_time</c>, the naive-UTC clock every read windows on.
    ///
    /// <para>#1262: <c>sample_time</c> is the monitored server's LOCAL clock, not UTC. All rows of one collection share a
    /// <c>collection_time</c> and the newest sample is under a minute older, so <c>MAX(sample_time) OVER (batch) -
    /// collection_time</c> rounded to 15 minutes recovers the UTC offset. A DST change inside one batch places the samples
    /// on the far side of it an hour wrong.</para>
    ///
    /// <para>#3653: <c>COALESCE(sample_time_utc, de-skew)</c> prefers the stored UTC instant and falls back to the de-skew
    /// for rows written before V134. The window stays on <c>collection_time</c>, the partition column. The output alias stays
    /// <c>sample_time</c> so <c>ORDER BY</c> sorts the projected UTC value.</para>
    ///
    /// <para>Both CPU columns are gauges. A NULL <c>other_process_cpu_utilization</c> (SQL on Linux, #1048) is not 0 (#7682):
    /// a bucket whose rows all lack it returns null for other and total, and a mixed bucket averages the rows that have it.
    /// <c>first_sample_time</c> and <c>sample_count</c> let the reader stamp a one-sample bucket at its raw time.</para>
    /// </summary>
    public static readonly string CpuUtilizationSql = $"""
        WITH raw AS
        (
            SELECT
                /* Prefer the stored UTC instant (V134, #3653 item 13); fall back to de-skewing sample_time (the
                   monitored server's LOCAL wall clock) to naive UTC by subtracting the per-batch UTC offset =
                   round(MAX(sample_time) over the batch - collection_time) to the nearest 15 minutes.
                   collection_time (shared by every row of a collection) is the batch key; collection_id is
                   assigned per row (a distinct value per sample). A UTC server yields offset 0. See the C#
                   summary above for the full derivation (#1262) and for why the fallback stays. */
                COALESCE(
                    sample_time_utc,
                    sample_time
                        - INTERVAL '15 minutes'
                          * ROUND(EXTRACT(EPOCH FROM (
                                MAX(sample_time) OVER (PARTITION BY server_id, collection_time) - collection_time
                            )) / 900.0)::double precision) AS sample_time,
                sqlserver_cpu_utilization,
                other_process_cpu_utilization
            FROM cpu_utilization_stats
            WHERE server_id = $1
            AND   collection_time >= $2
        )
        SELECT
            GREATEST(date_bin(CAST($3 AS integer) * INTERVAL '1 minute', sample_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            AVG(COALESCE(sqlserver_cpu_utilization, 0)) AS sqlserver_cpu_utilization,
            /* NULL other-process CPU (SQL on Linux before 2025 CU1, #7682) is not 0: AVG skips it, so a bucket whose rows
               all lack it is NULL, and a mixed bucket averages the rows that have it. The total follows the same rule. */
            AVG(other_process_cpu_utilization) AS other_process_cpu_utilization,
            MIN(sample_time) AS first_sample_time,
            COUNT(*) AS sample_count,
            AVG(CASE WHEN other_process_cpu_utilization IS NOT NULL THEN COALESCE(sqlserver_cpu_utilization, 0) + other_process_cpu_utilization END) AS total_cpu
        FROM raw
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>
    /// Bucketed CPU samples since <paramref name="sinceUtc"/>, time-ordered (#4234). <paramref name="endUtc"/> only sizes the
    /// bucket width: the SQL stays start-only so a "now" window cannot clip the freshest sample. Points are stamped at the
    /// bucket start, or at their raw <c>first_sample_time</c> when every bucket holds one sample, as
    /// <see cref="GetTotalWaitTrendAsync"/> does.
    /// </summary>
    public async Task<List<CpuUtilizationSample>> GetCpuUtilizationAsync(
        int serverId, DateTime sinceUtc, DateTime? endUtc = null, CancellationToken cancellationToken = default)
    {
        var effectiveEnd = endUtc ?? DateTime.UtcNow;
        var windowMinutes = Math.Max(1, (int)Math.Ceiling((effectiveEnd - sinceUtc).TotalMinutes));
        var bucketMinutes = TrendBuckets.AutoMinutes(windowMinutes, 1, TrendBudget.Chart.AutoPoints);

        await using var command = _dataSource.CreateCommand(CpuUtilizationSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = bucketMinutes });

        var rows = new List<(DateTime BucketStart, DateTime FirstSampleTime, double SqlCpu, double? OtherCpu, double? TotalCpu)>();
        var everyBucketSingleton = true;

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.GetInt64(4) != 1)
            {
                everyBucketSingleton = false;
            }

            rows.Add((
                reader.GetDateTime(0),
                reader.GetDateTime(3),
                reader.GetDouble(1),
                reader.IsDBNull(2) ? null : reader.GetDouble(2),
                reader.IsDBNull(5) ? null : reader.GetDouble(5)));
        }

        var samples = new List<CpuUtilizationSample>(rows.Count);
        foreach (var row in rows)
        {
            samples.Add(new CpuUtilizationSample(
                everyBucketSingleton ? row.FirstSampleTime : row.BucketStart,
                row.SqlCpu,
                row.OtherCpu,
                row.TotalCpu));
        }

        return samples;
    }
}
