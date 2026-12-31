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

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Collector-cost reads for MCP and web (#2674) over the hourly <c>collect.collector_cost</c> aggregate. sql_ms is a duration,
/// not CPU, and on the enumerated path includes the store's plan/text probe and write-back (#3192).
/// <c>get_collection_log</c>'s <c>sql_store_ms</c> holds attribution.
/// </summary>
internal static class DarlingCollectorCostReader
{
    /// <summary>Ranked per collector over the window ($1 = since, naive UTC), most expensive first.</summary>
    public const string TopSql = @"
SELECT
    collector_name,
    sum(run_count)         AS run_count,
    sum(total_sql_ms)      AS total_sql_ms,
    max(max_sql_ms)        AS max_sql_ms,
    sum(total_storage_ms)  AS total_storage_ms,
    sum(total_rows)        AS total_rows,
    count(DISTINCT server_id) AS server_count
FROM collect.collector_cost
WHERE metric_time >= $1
GROUP BY collector_name
ORDER BY sum(total_sql_ms) DESC";

    /// <summary>One collector's daily series ($1 = collector_name, $2 = since): the summed cost and the
    /// day's worst single execution, so a regression is visible against the collector's own history.</summary>
    public const string TrendSql = @"
SELECT
    date_trunc('day', metric_time) AS day,
    sum(run_count)    AS run_count,
    sum(total_sql_ms) AS total_sql_ms,
    max(max_sql_ms)   AS max_sql_ms
FROM collect.collector_cost
WHERE collector_name = $1
AND   metric_time >= $2
GROUP BY date_trunc('day', metric_time)
ORDER BY day";

    public sealed record CollectorCostSummaryRow(
        string CollectorName,
        long RunCount,
        long TotalSqlMs,
        long MaxSqlMs,
        long TotalStorageMs,
        long TotalRows,
        int ServerCount)
    {
        /// <summary>Average duration per run, over the window. Zero when nothing ran. NOT purely target-side
        /// on the plan/text-fetching collectors — see this class's remarks (#3192).</summary>
        public long AvgSqlMs => RunCount > 0 ? TotalSqlMs / RunCount : 0;
    }

    public sealed record CollectorCostDailyPoint(
        DateTime Day,
        long RunCount,
        long TotalSqlMs,
        long MaxSqlMs);

    public static async Task<List<CollectorCostSummaryRow>> GetTopAsync(
        NpgsqlDataSource postgres, DateTime sinceUtc, CancellationToken cancellationToken = default)
    {
        var rows = new List<CollectorCostSummaryRow>();
        await using var command = postgres.CreateCommand(TopSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(sinceUtc);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new CollectorCostSummaryRow(
                reader.GetString(0),
                reader.GetInt64(1),
                reader.GetInt64(2),
                reader.GetInt64(3),
                reader.GetInt64(4),
                reader.GetInt64(5),
                reader.GetInt32(6)));
        }

        return rows;
    }

    public static async Task<List<CollectorCostDailyPoint>> GetTrendAsync(
        NpgsqlDataSource postgres, string collectorName, DateTime sinceUtc, CancellationToken cancellationToken = default)
    {
        var rows = new List<CollectorCostDailyPoint>();
        await using var command = postgres.CreateCommand(TrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(collectorName);
        command.Parameters.AddWithValue(sinceUtc);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new CollectorCostDailyPoint(
                reader.GetDateTime(0),
                reader.GetInt64(1),
                reader.GetInt64(2),
                reader.GetInt64(3)));
        }

        return rows;
    }
    /// <summary>The self-alert's query: a collector whose latest day's cost per run regressed against its baseline (#2674).
    /// $1 = baseline start (naive UTC), $2 = baseline floor ms, $3 = factor (mean AND p95), $4 = minimum added ms per day.
    ///
    /// <para>Per run, not day totals (#2846), which cannot tell costlier runs from more runs. The baseline is run-weighted. No
    /// minimum run count on the latest day: <c>index_object_stats</c> runs once a day.</para>
    ///
    /// <para>The latest day must also clear the factor on the baseline's p95 per run over DAYS (#3440). With a short window p95 is
    /// the maximum, so the window constant in <c>DarlingSelfAlertEvaluator</c> matters. DISC not CONT, since interpolating gives a
    /// figure no day cost (#2460). <c>CollectorCostRegressionDispersionTests</c> pins both.</para>
    ///
    /// <para><c>latest_metric_time</c> (#2707) tells a worse regression from a flush that has not landed a new row (#2704). Days
    /// with no sql time are left out of the baseline (#9523), held in <c>baseline_cost_days</c>.</para></summary>
    public const string RegressionSql = @"
WITH daily AS
(
    SELECT cc.server_id, cc.collector_name, date_trunc('day', cc.metric_time) AS day,
           sum(cc.total_sql_ms) AS sql_ms, sum(cc.run_count) AS runs,
           max(cc.metric_time) AS latest_metric_time_in_day,
           min(cc.metric_time) AS first_metric_time_in_day
    FROM collect.collector_cost AS cc
    WHERE cc.metric_time >= $1
    GROUP BY cc.server_id, cc.collector_name, date_trunc('day', cc.metric_time)
),
ranked AS
(
    SELECT server_id, collector_name, day, sql_ms, runs, latest_metric_time_in_day, first_metric_time_in_day,
           sql_ms::double precision / nullif(runs, 0) AS ms_per_run,
           max(day) OVER (PARTITION BY server_id, collector_name) AS latest_day
    FROM daily
),
agg AS
(
    SELECT server_id, collector_name,
           max(sql_ms)                     FILTER (WHERE day = latest_day) AS latest_ms,
           max(runs)                       FILTER (WHERE day = latest_day) AS latest_runs,
           avg(sql_ms)                     FILTER (WHERE day < latest_day) AS baseline_ms,
           sum(sql_ms)                     FILTER (WHERE day < latest_day) AS baseline_total_ms,
           sum(runs)                       FILTER (WHERE day < latest_day) AS baseline_total_runs,
           count(*)                        FILTER (WHERE day < latest_day) AS baseline_days,
           count(*)                        FILTER (WHERE day < latest_day AND sql_ms > 0) AS baseline_cost_days,
           percentile_disc(0.95) WITHIN GROUP (ORDER BY ms_per_run)
               FILTER (WHERE day < latest_day)                      AS baseline_p95_ms_per_run,
           max(latest_metric_time_in_day)  FILTER (WHERE day = latest_day) AS latest_metric_time,
           max(latest_metric_time_in_day) - min(first_metric_time_in_day)  AS observed_span
    FROM ranked
    GROUP BY server_id, collector_name
),
scored AS
(
    SELECT a.server_id, a.collector_name, a.latest_ms, a.latest_runs, a.baseline_ms,
           a.baseline_days, a.baseline_cost_days, a.latest_metric_time, a.baseline_p95_ms_per_run,
           a.observed_span,
           a.latest_ms::double precision
               / nullif(a.latest_runs, 0)          AS latest_ms_per_run,
           a.baseline_total_ms::double precision
               / nullif(a.baseline_total_runs, 0)  AS baseline_ms_per_run
    FROM agg AS a
)
SELECT sc.server_id, COALESCE(s.display_name, s.server_name) AS server_name, sc.collector_name,
       sc.latest_ms, sc.baseline_ms, sc.latest_metric_time,
       sc.latest_runs, sc.latest_ms_per_run, sc.baseline_ms_per_run, sc.baseline_p95_ms_per_run
FROM scored AS sc
JOIN collect.servers AS s ON s.server_id = sc.server_id
WHERE sc.baseline_days >= 3
AND   sc.baseline_cost_days >= 3
AND   sc.observed_span >= interval '3 days'
AND   sc.baseline_ms >= $2
AND   sc.latest_ms_per_run IS NOT NULL
AND   sc.baseline_ms_per_run IS NOT NULL
AND   sc.baseline_p95_ms_per_run IS NOT NULL
AND   sc.latest_ms_per_run > sc.baseline_ms_per_run * $3
AND   sc.latest_ms_per_run > sc.baseline_p95_ms_per_run * $3
AND   (sc.latest_ms_per_run - sc.baseline_ms_per_run) * sc.latest_runs >= $4
ORDER BY (sc.latest_ms_per_run - sc.baseline_ms_per_run) DESC";

    /// <summary>#2846: the predicate compares <see cref="LatestMsPerRun"/> and <see cref="BaselineMsPerRun"/>. The daily totals
    /// and run count are carried so the alert text shows the volume behind the ratio. Positional and required so the compiler
    /// finds every construction site.</summary>
    public sealed record CostRegression(
        int ServerId,
        string ServerName,
        string CollectorName,
        long LatestMs,
        double BaselineMs,
        DateTime LatestMetricTime,
        long LatestRuns,
        double LatestMsPerRun,
        double BaselineMsPerRun,
        double BaselineP95MsPerRun)
    {
        /// <summary>#3440: the per-run figure the latest day must clear, the factor on the higher of the two baselines. Derived,
        /// not carried, so it cannot disagree with the query's predicate. <see cref="Math.Max"/> also means an incoherent
        /// <see cref="BaselineP95MsPerRun"/> below <see cref="BaselineMsPerRun"/> can never loosen the bound.</summary>
        public double ThresholdMsPerRun(double factor) =>
            Math.Max(BaselineMsPerRun, BaselineP95MsPerRun) * factor;

        /// <summary>#3316: the per-run rise times the volume it is paid on, in ms per day. Derived, so it cannot disagree with the
        /// query's gate. A per-run doubling on a collector costing 305 ms per day is not a reason to alert.</summary>
        public double AddedMsPerDay => (LatestMsPerRun - BaselineMsPerRun) * LatestRuns;
    }

    public static async Task<List<CostRegression>> GetCostRegressionsAsync(
        NpgsqlDataSource postgres, DateTime baselineSinceUtc, long baselineFloorMs, double factor,
        long addedMsFloor, CancellationToken cancellationToken = default)
    {
        var rows = new List<CostRegression>();
        await using var command = postgres.CreateCommand(RegressionSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(baselineSinceUtc);
        command.Parameters.AddWithValue(baselineFloorMs);
        command.Parameters.AddWithValue(factor);
        command.Parameters.AddWithValue(addedMsFloor);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new CostRegression(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetInt64(3),
                reader.GetDouble(4),
                reader.GetDateTime(5),
                reader.GetInt64(6),
                reader.GetDouble(7),
                reader.GetDouble(8),
                reader.GetDouble(9)));
        }

        return rows;
    }

    /// <summary>The run count of each pair's latest UTC day (#14256). $1 = window start (naive UTC), the same as <see cref="RegressionSql"/>.</summary>
    public const string LatestDayRunsSql = @"
SELECT DISTINCT ON (cc.server_id, cc.collector_name)
       cc.server_id, cc.collector_name, sum(cc.run_count)::bigint AS runs
FROM collect.collector_cost AS cc
JOIN collect.servers AS s ON s.server_id = cc.server_id
WHERE cc.metric_time >= $1
GROUP BY cc.server_id, cc.collector_name, date_trunc('day', cc.metric_time)
ORDER BY cc.server_id, cc.collector_name, date_trunc('day', cc.metric_time) DESC";

    public static async Task<List<(int ServerId, string CollectorName, long Runs)>> GetLatestDayRunsAsync(
        NpgsqlDataSource postgres, DateTime sinceUtc, CancellationToken cancellationToken = default)
    {
        var rows = new List<(int ServerId, string CollectorName, long Runs)>();
        await using var command = postgres.CreateCommand(LatestDayRunsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(sinceUtc);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add((reader.GetInt32(0), reader.GetString(1), reader.GetInt64(2)));
        }

        return rows;
    }

    /// <summary>
    /// The digest read (#3443): every (server, collector) pair whose per-run cost moved materially either way, ranked by
    /// collection time added or removed per day. It ranks instead of deciding: no factor or dispersion bound, so it sees
    /// cheaper collectors that <see cref="RegressionSql"/> never does.
    /// <para>The <c>abs(...)</c> materiality floor (#3462) is eligibility and the row cap is only presentation. Floor, ranking and
    /// <see cref="CostMover.AddedMsPerDay"/> share one expression. <c>eligible_pairs</c> counts material movers.</para>
    /// <para>The p95 and worst day are carried, not gated. Pairs also need the baseline days and observed span of
    /// <see cref="RegressionSql"/> (#6215). Prior days with no sql time are excluded (#9523), the latest day is not.</para>
    /// <para>$1 = baseline window start (naive UTC), $2 = minimum absolute added ms per day, $3 = row cap.</para>
    /// </summary>
    public const string MoverSql = @"
WITH daily AS
(
    SELECT cc.server_id, cc.collector_name, date_trunc('day', cc.metric_time) AS day,
           sum(cc.total_sql_ms) AS sql_ms, sum(cc.run_count) AS runs,
           max(cc.max_sql_ms) AS worst_ms,
           min(cc.metric_time) AS first_metric_time_in_day, max(cc.metric_time) AS last_metric_time_in_day
    FROM collect.collector_cost AS cc
    WHERE cc.metric_time >= $1
    GROUP BY cc.server_id, cc.collector_name, date_trunc('day', cc.metric_time)
    HAVING sum(cc.run_count) > 0
),
ranked AS
(
    SELECT server_id, collector_name, day, sql_ms, runs, worst_ms,
           first_metric_time_in_day, last_metric_time_in_day,
           sql_ms::double precision / runs AS day_ms_per_run,
           max(day) OVER (PARTITION BY server_id, collector_name) AS latest_day
    FROM daily
),
agg AS
(
    SELECT server_id, collector_name,
           max(runs)     FILTER (WHERE day = latest_day) AS latest_runs,
           max(worst_ms) FILTER (WHERE day = latest_day) AS latest_worst_ms,
           max(day_ms_per_run) FILTER (WHERE day = latest_day) AS latest_ms_per_run,
           sum(sql_ms)   FILTER (WHERE day < latest_day AND sql_ms > 0) AS baseline_total_ms,
           sum(runs)     FILTER (WHERE day < latest_day AND sql_ms > 0) AS baseline_total_runs,
           count(*)      FILTER (WHERE day < latest_day AND sql_ms > 0) AS baseline_days,
           max(last_metric_time_in_day) - min(first_metric_time_in_day) AS observed_span,
           max(day_ms_per_run) FILTER (WHERE day < latest_day AND sql_ms > 0) AS baseline_worst_day_ms_per_run,
           percentile_disc(0.95) WITHIN GROUP (ORDER BY day_ms_per_run)
               FILTER (WHERE day < latest_day AND sql_ms > 0) AS baseline_p95_ms_per_run
    FROM ranked
    GROUP BY server_id, collector_name
),
eligible AS
(
    SELECT a.server_id, a.collector_name, a.latest_runs, a.latest_worst_ms, a.latest_ms_per_run,
           a.baseline_days, a.baseline_worst_day_ms_per_run, a.baseline_p95_ms_per_run,
           a.baseline_total_ms::double precision
               / nullif(a.baseline_total_runs, 0) AS baseline_ms_per_run
    FROM agg AS a
    WHERE a.baseline_days >= 3
    AND   a.observed_span >= interval '3 days'
    AND   a.latest_ms_per_run IS NOT NULL
    AND   a.baseline_total_runs > 0
)
SELECT e.server_id, COALESCE(s.display_name, s.server_name) AS server_name, e.collector_name,
       e.latest_runs, e.latest_worst_ms, e.latest_ms_per_run, e.baseline_ms_per_run,
       e.baseline_p95_ms_per_run, e.baseline_worst_day_ms_per_run, e.baseline_days,
       count(*) OVER () AS eligible_pairs
FROM eligible AS e
JOIN collect.servers AS s ON s.server_id = e.server_id
WHERE abs((e.latest_ms_per_run - e.baseline_ms_per_run) * e.latest_runs) >= $2
ORDER BY abs((e.latest_ms_per_run - e.baseline_ms_per_run) * e.latest_runs) DESC,
         e.server_id, e.collector_name
LIMIT $3";

    /// <summary>One line of the collector-cost digest (#3443): a pair whose per-run cost moved against its own baseline.
    /// Positional and required so the compiler finds every construction site. <see cref="EligiblePairs"/> is the same on every
    /// row of one read (<c>count(*) OVER ()</c>), so a digest's "20 of 177" comes from one answer.</summary>
    public sealed record CostMover(
        int ServerId,
        string ServerName,
        string CollectorName,
        long LatestRuns,
        long LatestWorstMs,
        double LatestMsPerRun,
        double BaselineMsPerRun,
        double BaselineP95MsPerRun,
        double BaselineWorstDayMsPerRun,
        int BaselineDays,
        long EligiblePairs)
    {
        /// <summary>The per-run move times its volume, in ms per day. Signed: negative is a collector that got cheaper. Derived for
        /// <see cref="CostRegression.AddedMsPerDay"/>'s reason, and <see cref="MoverSql"/> ranks and floors (#3462) on its absolute value.</summary>
        public double AddedMsPerDay => (LatestMsPerRun - BaselineMsPerRun) * LatestRuns;

        /// <summary>Latest per-run cost as a multiple of the run-weighted baseline. 0 when the baseline is
        /// zero, matching how the regression alert computes the ratio it reports.</summary>
        public double Ratio => BaselineMsPerRun > 0 ? LatestMsPerRun / BaselineMsPerRun : 0;
    }

    public static async Task<List<CostMover>> GetCostMoversAsync(
        NpgsqlDataSource postgres, DateTime baselineSinceUtc, long addedMsFloor, int maxRows,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<CostMover>();
        await using var command = postgres.CreateCommand(MoverSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(baselineSinceUtc);
        command.Parameters.AddWithValue(addedMsFloor);
        command.Parameters.AddWithValue(maxRows);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new CostMover(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetInt64(3),
                reader.GetInt64(4),
                reader.GetDouble(5),
                reader.GetDouble(6),
                reader.IsDBNull(7) ? 0 : reader.GetDouble(7),
                reader.IsDBNull(8) ? 0 : reader.GetDouble(8),
                (int)reader.GetInt64(9),
                reader.GetInt64(10)));
        }

        return rows;
    }
}
