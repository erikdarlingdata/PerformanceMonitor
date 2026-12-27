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
/// One bucketed CPU point (#4234): SQL Server and other-process CPU percentages averaged over the bucket, <c>double</c> because the store's integer
/// columns average to fractions. <c>SampleTime</c> is naive UTC: <c>sample_time_utc</c> where the row has one (V134, #3653), else the server-local
/// <c>sample_time</c> de-skewed by the read (#1262).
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
    /// CPU samples of a window, bucketed to <see cref="TrendBuckets.AutoMinutes"/> (#4234), each at the time it was measured
    /// (<see cref="CpuSampleTimeSql"/>, #13535). $1 server_id, $2 window start (naive UTC), $3 bucket minutes, $4 window end.
    /// <para>A NULL <c>other_process_cpu_utilization</c> (Linux, #1048) is not 0 (#7682): an all-NULL bucket returns null
    /// for other and total. <c>first_sample_time</c> and <c>sample_count</c> stamp a one-sample bucket at its raw time.</para>
    /// </summary>
    public static readonly string CpuUtilizationSql = $"""
        WITH raw AS
        (
        {CpuSampleTimeSql.Samples("$2", "$4")}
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
    /// Bucketed CPU samples from <paramref name="sinceUtc"/> to <paramref name="endUtc"/> (now when null), time-ordered (#4234). Points are
    /// stamped at the bucket start, or at their raw <c>first_sample_time</c> when every bucket holds one sample, as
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
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(effectiveEnd, DateTimeKind.Unspecified),
        });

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
