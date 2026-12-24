/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12860: <c>collect.query_stats_server_hourly</c>, one row per server and hour over the io hourly rollup, holding the PerfCast resize's
/// CPU and execution sums with the groups that have a negative minimum left out. Materialized only, <c>WITH NO DATA</c>, off the phase grid;
/// the refresh policy builds it newest first in batches. None without TimescaleDB.
/// </summary>
public static class ServerHourlyRollup
{
    /// <summary>The aggregate's name in the <c>collect</c> schema.</summary>
    public const string View = "query_stats_server_hourly";

    /// <summary>The hours one refresh batch builds, each batch its own transaction.</summary>
    public const int BucketsPerBatch = 24;

    /// <summary>The aggregate's CREATE.</summary>
    public const string CreateSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_server_hourly
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT
    server_id,
    time_bucket('1 hour', bucket) AS bucket,
    sum(worker_time_sum) FILTER (WHERE worker_time_min >= 0) AS worker_time_sum,
    sum(execution_count_sum) FILTER (WHERE execution_count_min >= 0) AS execution_count_sum
FROM collect.query_stats_io_hourly
GROUP BY server_id, time_bucket('1 hour', bucket)
WITH NO DATA";

    /// <summary>The refresh policy: the whole hourly horizon, so the policy builds the history after an upgrade.</summary>
    public static string AddRefreshPolicySql()
        => TimescaleSupport.AddContinuousAggregatePolicySql(
            View,
            TimescaleSupport.HourlyRetentionInterval,
            TimescaleSupport.HourlyRefreshScheduleInterval,
            TimescaleSupport.HourlyRefreshScheduleInterval,
            phaseMinutes: null,
            bucketsPerBatch: BucketsPerBatch);
}
