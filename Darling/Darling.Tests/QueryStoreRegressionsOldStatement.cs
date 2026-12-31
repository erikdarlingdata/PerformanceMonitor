/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Storage;
using static PerformanceMonitor.Darling.Storage.QueryStoreRegressionBaseline;

namespace Darling.Tests;

/// <summary>
/// #11220: the forms of the regressions statement (the interval table's and the raw fallback's) as they were on dev at origin/dev bd9eac233 (the commit before
/// the baseline's arms summed before their UNION), copied from
/// <c>git show bd9eac233:Darling/PerformanceMonitor.Darling.Storage/QueryStoreRegressionBaseline.cs</c> (the arms, the
/// aggregates and the suffix, with their doc comments dropped). The behaviour test runs this text and the product's side by side
/// and expects the same rows. Delete it after the next release.
/// </summary>
internal static class QueryStoreRegressionsOldStatement
{
    private const string RecentNotInTotalsSql =
        "NOT (CAST(last_execution_time AS date) = ANY(@@RDAYS)"
        + " AND (CAST(last_execution_time AS date) IS DISTINCT FROM CAST(@@RTHRU AS date) OR first_execution_time < @@RTHRU))";

    private static string RecentFromDailyCte => $$"""
        deduped_recent AS MATERIALIZED (
            SELECT database_name, query_id, plan_id, query_text, CAST(execution_count AS numeric) AS execs,
                   CAST(avg_cpu_time_us AS numeric) * execution_count AS cpu_us, CAST(avg_duration_us AS numeric) * execution_count AS dur_us, last_execution_time
            FROM {{QueryStoreIntervalLatest.TableName}}
            WHERE server_id = $1
            AND   collection_time >= @@B
            AND   collection_time <= $3
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time < @@RLOW
            AND   last_execution_time >= $2
            AND   {{RecentNotInTotalsSql}}
            AND   ($4::text[] IS NULL OR database_name = ANY($4))

            UNION ALL

            SELECT database_name, query_id, plan_id, query_text, CAST(execution_count AS numeric) AS execs,
                   CAST(avg_cpu_time_us AS numeric) * execution_count AS cpu_us, CAST(avg_duration_us AS numeric) * execution_count AS dur_us, last_execution_time
            FROM {{QueryStoreIntervalLatest.TableName}}
            WHERE server_id = $1
            AND   collection_time >= @@B
            AND   collection_time <= $3
            AND   first_execution_time >= @@RHIGH
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   last_execution_time >= $2
            AND   {{RecentNotInTotalsSql}}
            AND   ($4::text[] IS NULL OR database_name = ANY($4))

            UNION ALL

            SELECT d.database_name, d.query_id, d.plan_id, CAST(NULL AS text) AS query_text, d.execs, d.cpu_us_sum AS cpu_us, d.dur_us_sum AS dur_us, d.last_exec AS last_execution_time
            FROM plan_regression_daily AS d
            WHERE d.server_id = $1
            AND   d.day = ANY(@@RDAYS)
            AND   ($4::text[] IS NULL OR d.database_name = ANY($4))
        ),
        """;

    private static string TableArms(bool regularFromLatest, bool recentFromDaily = false)
    {
        var regular = regularFromLatest ? QueryStoreIntervalLatest.TableName : QueryStoreIntervalWide.TableName;
        /* Latest holds Regular rows only, so its arms carry no outcome filter. */
        var onlyRegular = regularFromLatest ? "" : "\n    AND   execution_type_desc = 'Regular'";
        /* On latest the recent arm is MATERIALIZED (#5506, measured on a production store). Inlined, its narrower rows made the
           planner feed recent_performance's GROUP BY from the (server_id, database_name, query_id, first_execution_time) index
           in key order, one random heap read per row: a cold 168-hour read took 60.6 s. Materialized, it scans the
           (server_id, first_execution_time) range and sorts, the wide table's plan shape: 10.9 s. The wide text is unchanged. */
        var recentCte = regularFromLatest ? "deduped_recent AS MATERIALIZED (" : "deduped_recent AS (";
        /* #6750: the low live arm reads [@@B, @@LOW). When the run starts at the cost start (the first day from the daily totals)
           that range is empty, but the first_execution_time range below @@B still scanned latest's day before it: 16 MB and about
           0.2 s cold on the large production store, for no row. "@@LOW > @@B" compares two parameters, so the planner folds it
           into a one-time filter and that scan never runs. It holds for every row the arm could keep, so the answer is unchanged. */
        var arms = $$"""
        WITH deduped_baseline AS (
            SELECT database_name, query_id, plan_id, execution_count, avg_duration_us, avg_cpu_time_us, 1 AS rn
            FROM {{regular}}
            WHERE server_id = $1{{onlyRegular}}
            AND   first_execution_time >= @@B - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time < @@LOW
            AND   @@LOW > @@B
            AND   last_execution_time >= @@B
            AND   last_execution_time < $2
            AND   NOT (CAST(last_execution_time AS date) = ANY(@@DAYS))
            AND   ($4::text[] IS NULL OR database_name = ANY($4))

            UNION ALL

            SELECT database_name, query_id, plan_id, execution_count, avg_duration_us, avg_cpu_time_us, 1 AS rn
            FROM {{regular}}
            WHERE server_id = $1{{onlyRegular}}
            AND   first_execution_time >= @@HIGH
            AND   first_execution_time < $2
            AND   last_execution_time >= @@B
            AND   last_execution_time < $2
            AND   NOT (CAST(last_execution_time AS date) = ANY(@@DAYS))
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
        ),
        {{recentCte}}
            SELECT database_name, query_id, plan_id, query_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time, 1 AS rn
            FROM {{regular}}
            WHERE server_id = $1{{onlyRegular}}
            AND   collection_time >= @@B
            AND   collection_time <= $3
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   last_execution_time >= $2
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
        ),
        nonregular_rows AS (
            /* #5506: the Aborted and Exception rows of the baseline and the recent window, read live in one scan. The predicate
               is the partial background index's own (NonRegularPredicate), so on a store that has built it the scan reads only
               those rows; on one that has not, it reads what the Regular arms read, just slower. The daily totals hold no
               such row. is_recent splits at the window start by last_execution_time, as the Regular arms do. */
            SELECT database_name, query_id, plan_id, execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time,
                   (last_execution_time >= $2) AS is_recent
            FROM query_store_interval_wide
            WHERE server_id = $1
            AND   {{NonRegularPredicate}}
            AND   first_execution_time >= @@BF - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   last_execution_time >= @@BF
            AND   (last_execution_time < $2 OR collection_time <= $3)
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
        ),
        """;
        if (!recentFromDaily)
        {
            return arms;
        }

        /* The recent-days form swaps the recent arm whole; the baseline arms and nonregular_rows are the latest text's. */
        var from = arms.IndexOf(recentCte, StringComparison.Ordinal);
        var to = arms.IndexOf("nonregular_rows AS (", StringComparison.Ordinal);
        if (from < 0 || to < from)
        {
            throw new InvalidOperationException("#5506: the recent arm of the latest text was not found");
        }

        return arms[..from] + RecentFromDailyCte + "\n" + arms[to..];
    }

    private const string DailyPartSql = """
            SELECT
                d.database_name,
                d.query_id,
                d.plan_id,
                d.execs AS execs,
                d.cpu_us_sum AS cpu_us,
                d.dur_us_sum AS dur_us
            FROM plan_regression_daily AS d
            WHERE d.server_id = $1
            AND   d.day = ANY(@@DAYS)
            AND   ($4::text[] IS NULL OR d.database_name = ANY($4))

            UNION ALL

""";

    private const string LivePartSql = """
            SELECT
                b.database_name,
                b.query_id,
                b.plan_id,
                CAST(b.execution_count AS numeric) AS execs,
                CAST(b.avg_cpu_time_us AS numeric) * b.execution_count AS cpu_us,
                CAST(b.avg_duration_us AS numeric) * b.execution_count AS dur_us
            FROM deduped_baseline AS b
            WHERE b.rn = 1
""";

    public static string AggregatesSql(bool useDailyTotals, bool recentPreWeighted = false) =>
        "        baseline_parts AS (\n" + (useDailyTotals ? DailyPartSql : "") + LivePartSql + "        ),\n"
        + (recentPreWeighted ? s_aggregatesTailPreWeightedSql : AggregatesTailSql);

    private const string RecentPerformanceSql = """
        recent_performance AS (
            /* #9148: per plan first, then per query, as baseline_performance is. */
            SELECT
                database_name,
                query_id,
                MAX(query_text_sample) AS query_text_sample,
                CAST(SUM(dur_us) AS double precision) / NULLIF(SUM(execs), 0) / 1000.0 AS avg_duration_ms,
                CAST(SUM(cpu_us) AS double precision) / NULLIF(SUM(execs), 0) / 1000.0 AS avg_cpu_time_ms,
                CAST(SUM(execs) AS bigint) AS exec_count,
                CAST(COUNT(plan_id) AS integer) AS plan_count,
                MAX(last_execution_time) AS last_execution_time,
                MAX(ARRAY[CAST(EXTRACT(EPOCH FROM last_execution_time) * 1000000 AS bigint), plan_id]) FILTER (WHERE plan_id IS NOT NULL AND last_execution_time IS NOT NULL) AS last_plan
            FROM
            (
                SELECT
                    database_name,
                    query_id,
                    plan_id,
                    MAX(query_text) AS query_text_sample,
                    SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us,
                    SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us,
                    SUM(execution_count) AS execs,
                    MAX(last_execution_time) AS last_execution_time
                FROM deduped_recent
                WHERE rn = 1
                GROUP BY database_name, query_id, plan_id
            ) AS recent_plans
            GROUP BY database_name, query_id
        ),
        """;

    private const string RecentPerformancePreWeightedSql = """
        recent_performance AS (
            /* #9148: per plan first, then per query, as baseline_performance is. */
            SELECT
                database_name,
                query_id,
                MAX(query_text_sample) AS query_text_sample,
                CAST(SUM(dur_us) AS double precision) / NULLIF(SUM(execs), 0) / 1000.0 AS avg_duration_ms,
                CAST(SUM(cpu_us) AS double precision) / NULLIF(SUM(execs), 0) / 1000.0 AS avg_cpu_time_ms,
                CAST(SUM(execs) AS bigint) AS exec_count,
                CAST(COUNT(plan_id) AS integer) AS plan_count,
                MAX(last_execution_time) AS last_execution_time,
                MAX(ARRAY[CAST(EXTRACT(EPOCH FROM last_execution_time) * 1000000 AS bigint), plan_id]) FILTER (WHERE plan_id IS NOT NULL AND last_execution_time IS NOT NULL) AS last_plan
            FROM
            (
                SELECT
                    database_name,
                    query_id,
                    plan_id,
                    MAX(query_text) AS query_text_sample,
                    SUM(dur_us) AS dur_us,
                    SUM(cpu_us) AS cpu_us,
                    SUM(execs) AS execs,
                    MAX(last_execution_time) AS last_execution_time
                FROM deduped_recent
                GROUP BY database_name, query_id, plan_id
            ) AS recent_plans
            GROUP BY database_name, query_id
        ),
        """;

    private static readonly string s_aggregatesTailPreWeightedSql = PreWeightedTail();

    private static string PreWeightedTail()
    {
        if (!AggregatesTailSql.Contains(RecentPerformanceSql, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("#5506: recent_performance was not found in the aggregates");
        }

        return AggregatesTailSql.Replace(RecentPerformanceSql, RecentPerformancePreWeightedSql, StringComparison.Ordinal);
    }

    private const string AggregatesTailSql = """
        baseline_performance AS (
            /* #9148: summed per plan first, then per query. COUNT(DISTINCT plan_id) over the parts forced a sort of every part
               row (315,000 on a measured store, about 1.3 s of the read); the per-plan step hashes them to one row per plan and
               the second step counts those rows. The sums are exact numeric sums, so they add up to the same totals, and a NULL
               plan_id is one group that COUNT(plan_id) skips, as COUNT(DISTINCT) did. */
            SELECT
                database_name,
                query_id,
                CAST(SUM(dur_us) AS double precision) / NULLIF(SUM(execs), 0) / 1000.0 AS avg_duration_ms,
                CAST(SUM(cpu_us) AS double precision) / NULLIF(SUM(execs), 0) / 1000.0 AS avg_cpu_time_ms,
                CAST(SUM(execs) AS bigint) AS exec_count,
                CAST(COUNT(plan_id) AS integer) AS plan_count
            FROM
            (
                SELECT database_name, query_id, plan_id, SUM(execs) AS execs, SUM(cpu_us) AS cpu_us, SUM(dur_us) AS dur_us
                FROM baseline_parts
                GROUP BY database_name, query_id, plan_id
            ) AS baseline_plans
            GROUP BY database_name, query_id
        ),
        recent_performance AS (
            /* #9148: per plan first, then per query, as baseline_performance is. */
            SELECT
                database_name,
                query_id,
                MAX(query_text_sample) AS query_text_sample,
                CAST(SUM(dur_us) AS double precision) / NULLIF(SUM(execs), 0) / 1000.0 AS avg_duration_ms,
                CAST(SUM(cpu_us) AS double precision) / NULLIF(SUM(execs), 0) / 1000.0 AS avg_cpu_time_ms,
                CAST(SUM(execs) AS bigint) AS exec_count,
                CAST(COUNT(plan_id) AS integer) AS plan_count,
                MAX(last_execution_time) AS last_execution_time,
                MAX(ARRAY[CAST(EXTRACT(EPOCH FROM last_execution_time) * 1000000 AS bigint), plan_id]) FILTER (WHERE plan_id IS NOT NULL AND last_execution_time IS NOT NULL) AS last_plan
            FROM
            (
                SELECT
                    database_name,
                    query_id,
                    plan_id,
                    MAX(query_text) AS query_text_sample,
                    SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us,
                    SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us,
                    SUM(execution_count) AS execs,
                    MAX(last_execution_time) AS last_execution_time
                FROM deduped_recent
                WHERE rn = 1
                GROUP BY database_name, query_id, plan_id
            ) AS recent_plans
            GROUP BY database_name, query_id
        ),
        failure_performance AS (
            /* #5506: Aborted (timeouts, cancels) and Exception (errors) per query, baseline and recent side by side: the run
               count, and the summed cost the per-execution figures divide (weighted by execution count). */
            SELECT
                database_name,
                query_id,
                CAST(COALESCE(SUM(execution_count) FILTER (WHERE NOT is_recent AND execution_type_desc = 'Aborted'), 0) AS bigint) AS base_aborted_execs,
                CAST(SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) FILTER (WHERE NOT is_recent AND execution_type_desc = 'Aborted') AS double precision) AS base_aborted_cpu_us,
                CAST(SUM(CAST(avg_duration_us AS numeric) * execution_count) FILTER (WHERE NOT is_recent AND execution_type_desc = 'Aborted') AS double precision) AS base_aborted_dur_us,
                CAST(COALESCE(SUM(execution_count) FILTER (WHERE is_recent AND execution_type_desc = 'Aborted'), 0) AS bigint) AS recent_aborted_execs,
                CAST(SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) FILTER (WHERE is_recent AND execution_type_desc = 'Aborted') AS double precision) AS recent_aborted_cpu_us,
                CAST(SUM(CAST(avg_duration_us AS numeric) * execution_count) FILTER (WHERE is_recent AND execution_type_desc = 'Aborted') AS double precision) AS recent_aborted_dur_us,
                CAST(COALESCE(SUM(execution_count) FILTER (WHERE NOT is_recent AND execution_type_desc = 'Exception'), 0) AS bigint) AS base_exception_execs,
                CAST(SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) FILTER (WHERE NOT is_recent AND execution_type_desc = 'Exception') AS double precision) AS base_exception_cpu_us,
                CAST(SUM(CAST(avg_duration_us AS numeric) * execution_count) FILTER (WHERE NOT is_recent AND execution_type_desc = 'Exception') AS double precision) AS base_exception_dur_us,
                CAST(COALESCE(SUM(execution_count) FILTER (WHERE is_recent AND execution_type_desc = 'Exception'), 0) AS bigint) AS recent_exception_execs,
                CAST(SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) FILTER (WHERE is_recent AND execution_type_desc = 'Exception') AS double precision) AS recent_exception_cpu_us,
                CAST(SUM(CAST(avg_duration_us AS numeric) * execution_count) FILTER (WHERE is_recent AND execution_type_desc = 'Exception') AS double precision) AS recent_exception_dur_us,
                MAX(last_execution_time) FILTER (WHERE is_recent) AS recent_last_time,
                MAX(ARRAY[CAST(EXTRACT(EPOCH FROM last_execution_time) * 1000000 AS bigint), plan_id]) FILTER (WHERE is_recent AND plan_id IS NOT NULL AND last_execution_time IS NOT NULL) AS last_plan
            FROM nonregular_rows
            GROUP BY database_name, query_id
        )
        """;

    private const string SelfTestOpen = "/* self-test: */ (";

    private const string SelfTestClose = ") /* :self-test */";

    private static string RecentDaysTextProbe(string alias) =>
        $"(SELECT MAX(l.query_text) FROM {QueryStoreIntervalLatest.TableName} AS l WHERE l.server_id = $1 AND l.database_name = {alias}.database_name AND l.query_id = {alias}.query_id"
        + $" AND l.first_execution_time >= $2 - {QueryStoreIntervalWide.PurgeEdgeMarginSql} AND l.first_execution_time <= $3 + {QueryStoreIntervalWide.FirstExecUpperSlackSql}"
        + " AND CAST(l.last_execution_time AS date) = ANY(@@RDAYS) AND l.last_execution_time >= $2"
        + " AND l.collection_time >= @@B AND l.collection_time <= $3)";

    private static string Suffix(string flaggedSample, string rankedSample) => $$"""
        ,
        windows AS (
            SELECT
                GREATEST(CAST(EXTRACT(EPOCH FROM (CAST($2 AS timestamp) - CAST(@@HELD AS timestamp))) / 3600.0 AS double precision), 0) AS base_hours,
                CAST(EXTRACT(EPOCH FROM (CAST($3 AS timestamp) - GREATEST(CAST($2 AS timestamp), CAST(@@HELD AS timestamp)))) / 3600.0 AS double precision) AS recent_hours,
                GREATEST(CAST(EXTRACT(EPOCH FROM (CAST($2 AS timestamp) - CAST(@@HELDF AS timestamp))) / 3600.0 AS double precision), 0) AS base_fail_hours,
                CAST(EXTRACT(EPOCH FROM (CAST($3 AS timestamp) - GREATEST(CAST($2 AS timestamp), CAST(@@HELDF AS timestamp)))) / 3600.0 AS double precision) AS recent_fail_hours
        ),
        candidate_keys AS (
            SELECT database_name, query_id FROM recent_performance
            UNION
            SELECT database_name, query_id FROM failure_performance
            WHERE recent_aborted_execs >= {{FailureMinRecentRuns}} OR recent_exception_execs >= {{FailureMinRecentRuns}}
        ),
        joined AS (
            SELECT
                k.database_name,
                k.query_id,
                b.avg_duration_ms AS base_dur_ms,
                r.avg_duration_ms AS recent_dur_ms,
                b.avg_cpu_time_ms AS base_cpu_ms,
                r.avg_cpu_time_ms AS recent_cpu_ms,
                COALESCE(b.exec_count, 0) AS base_execs,
                COALESCE(r.exec_count, 0) AS recent_execs,
                COALESCE(b.plan_count, 0) AS base_plans,
                COALESCE(r.plan_count, 0) AS recent_plans,
                r.query_text_sample,
                COALESCE(r.last_execution_time, f.recent_last_time) AS last_execution_time,
                GREATEST(r.last_plan, f.last_plan) AS last_plan,
                COALESCE(f.base_aborted_execs, 0) AS base_aborted_execs,
                COALESCE(f.recent_aborted_execs, 0) AS recent_aborted_execs,
                f.base_aborted_cpu_us,
                f.recent_aborted_cpu_us,
                f.base_aborted_dur_us,
                f.recent_aborted_dur_us,
                COALESCE(f.base_exception_execs, 0) AS base_exception_execs,
                COALESCE(f.recent_exception_execs, 0) AS recent_exception_execs,
                f.base_exception_cpu_us,
                f.recent_exception_cpu_us,
                f.base_exception_dur_us,
                f.recent_exception_dur_us,
                w.base_hours,
                w.recent_hours,
                w.base_fail_hours,
                w.recent_fail_hours
            FROM candidate_keys AS k
            LEFT JOIN recent_performance AS r ON r.database_name = k.database_name AND r.query_id = k.query_id
            LEFT JOIN baseline_performance AS b ON b.database_name = k.database_name AND b.query_id = k.query_id
            LEFT JOIN failure_performance AS f ON f.database_name = k.database_name AND f.query_id = k.query_id
            CROSS JOIN windows AS w
        ),
        flagged AS (
            SELECT
                j.*,
                (j.recent_dur_ms - j.base_dur_ms) * 100.0 / NULLIF(j.base_dur_ms, 0) AS duration_regression_percent,
                (j.recent_cpu_ms - j.base_cpu_ms) * 100.0 / NULLIF(j.base_cpu_ms, 0) AS cpu_regression_percent,
                /* #6781: CPU per run up more than the gate AND at least CostMinAddedCpuMs of added CPU over the window. */
                {{PerformanceMonitor.Common.QueryStoreRegressionRules.CostTestSql("j")}} AS is_cost,
                COALESCE(j.recent_aborted_execs >= {{FailureMinRecentRuns}}
                    AND (j.base_aborted_execs = 0 OR j.base_fail_hours = 0
                         OR (j.recent_aborted_execs / NULLIF(j.recent_fail_hours, 0)) >= {{FailureRateMultiple}} * (j.base_aborted_execs / NULLIF(j.base_fail_hours, 0))), false) AS is_timeouts,
                COALESCE(j.recent_exception_execs >= {{FailureMinRecentRuns}}
                    AND (j.base_exception_execs = 0 OR j.base_fail_hours = 0
                         OR (j.recent_exception_execs / NULLIF(j.recent_fail_hours, 0)) >= {{FailureRateMultiple}} * (j.base_exception_execs / NULLIF(j.base_fail_hours, 0))), false) AS is_errors
            FROM joined AS j
        ),
        qualified AS (
            SELECT
                f.*,
                CASE
                    WHEN NOT f.is_cost THEN 0
                    /* #7592: a cost row that added under a minute of duration over the window and under a second per run is LOW, whatever its percent. */
                    WHEN {{PerformanceMonitor.Common.QueryStoreRegressionRules.GradeFloorSql("f")}} THEN 1
                    WHEN f.duration_regression_percent > 100 THEN 4
                    WHEN f.duration_regression_percent > 50 THEN 3
                    WHEN f.duration_regression_percent > 25 THEN 2
                    ELSE 1
                END AS cost_rank,
                GREATEST(
                    CASE WHEN NOT f.is_timeouts THEN 0
                         WHEN f.base_aborted_execs = 0 OR f.base_fail_hours = 0
                              OR (f.recent_aborted_execs / NULLIF(f.recent_fail_hours, 0)) >= {{FailureHighMultiple}} * (f.base_aborted_execs / NULLIF(f.base_fail_hours, 0)) THEN 3
                         ELSE 2 END,
                    CASE WHEN NOT f.is_errors THEN 0
                         WHEN f.base_exception_execs = 0 OR f.base_fail_hours = 0
                              OR (f.recent_exception_execs / NULLIF(f.recent_fail_hours, 0)) >= {{FailureHighMultiple}} * (f.base_exception_execs / NULLIF(f.base_fail_hours, 0)) THEN 3
                         ELSE 2 END) AS failure_rank,
                (f.recent_dur_ms - f.base_dur_ms) * f.recent_execs AS additional_duration_ms
            FROM flagged AS f
            WHERE (f.is_cost OR f.is_timeouts OR f.is_errors)
            /* #6654: a dropped database's queries are left out here, before the rank and the cap, so they cannot fill the page. */
           {{DatabaseFilter.ExcludeClause("f.database_name", ExcludeToken)}}
            /* #6654: the monitor's own statement is left out before the cap too. The collector's drop of it never fires on Darling
               (the text arrives separately, so the row it tests is empty), so the stored statement is found by the shared read-side
               predicate: the marker against the text in query_store_text, with the MAX(query_text) sample as its fallback.
               #5506: the text test is a primary-key probe per row, and it reads only recent-side columns, so written as a plain
               AND the planner ran it below the baseline join on every candidate key (37.8k probes, 12 s cold on a measured store)
               while the flags below keep about 3k. The CASE puts the flags in front of it and reads the baseline-side columns the
               flags come from, so the probe runs only on rows that already pass them. The result is the same: a row the flags
               drop was dropped by the WHERE above anyway. */
            AND   CASE WHEN (f.is_cost OR f.is_timeouts OR f.is_errors)
                       THEN {{SelfTestOpen}}{{QueryStoreSelfStatement.NotSelfOfKeyedText("$1", "f.database_name", "f.query_id", flaggedSample)}}{{SelfTestClose}}
                       ELSE false END
        ),
        ranked AS (
            SELECT
                q.*,
                ROW_NUMBER() OVER
                (
                    PARTITION BY q.is_cost
                    ORDER BY CASE WHEN q.is_cost THEN COALESCE(q.additional_duration_ms, 0) ELSE q.recent_aborted_execs + q.recent_exception_execs END DESC,
                             q.database_name, q.query_id
                ) AS class_rn,
                COUNT(*) FILTER (WHERE q.is_cost) OVER () AS cost_total,
                COUNT(*) FILTER (WHERE NOT q.is_cost) OVER () AS failure_total,
                COUNT(*) OVER () AS total_count
            FROM qualified AS q
        ),
        slots AS (
            /* Failure-only rows: their share of the cap, or more when the cost rows leave slots free. Cost rows take the rest. */
            SELECT
                GREATEST(LEAST(MAX(failure_total), CAST(@@LIMIT AS integer) / {{FailureShareDivisor}}),
                         LEAST(MAX(failure_total), CAST(@@LIMIT AS integer) - MAX(cost_total))) AS failure_slots
            FROM ranked
        )
        SELECT
            r.database_name,
            r.query_id,
            r.base_dur_ms AS baseline_duration_ms,
            r.recent_dur_ms AS recent_duration_ms,
            r.duration_regression_percent,
            r.base_cpu_ms AS baseline_cpu_ms,
            r.recent_cpu_ms AS recent_cpu_ms,
            r.cpu_regression_percent,
            COALESCE(r.additional_duration_ms, 0) AS additional_duration_ms,
            r.base_execs AS baseline_exec_count,
            r.recent_execs AS recent_exec_count,
            r.base_plans AS baseline_plan_count,
            r.recent_plans AS recent_plan_count,
            CASE GREATEST(r.cost_rank, r.failure_rank)
                WHEN 4 THEN 'CRITICAL'
                WHEN 3 THEN 'HIGH'
                WHEN 2 THEN 'MEDIUM'
                ELSE 'LOW'
            END AS severity,
            /* #2150: text comes from collect.query_store_text now, and this projection's grain is exactly
               that table's key, so it resolves here as a keyed lookup per output row, not inside the aggregate.
               #5506: it is a scalar subquery, not a join. The planner expected about 3M rows in ranked where
               the real count is 3 to 4 thousand, so a join hashed the server's whole text table to label 30
               rows. The primary key is (server_id, database_name, query_id), so the subquery returns one row
               or NULL, as the join did.
               The MAX(query_text) sample stays as the fallback: it is where text lived before the
               cutover, and it is what keeps the regression rows readable for existing history. */
            COALESCE((SELECT x.query_sql_text
                      FROM query_store_text AS x
                      WHERE x.server_id = $1
                      AND   x.database_name = r.database_name
                      AND   x.query_id = r.query_id), {{rankedSample}}) AS query_text_sample,
            r.last_execution_time,
            /* #5506: why the row is here: cost, timeouts, errors, or a combination in that order, comma separated. */
            array_to_string(ARRAY_REMOVE(ARRAY[
                CASE WHEN r.is_cost THEN 'cost' END,
                CASE WHEN r.is_timeouts THEN 'timeouts' END,
                CASE WHEN r.is_errors THEN 'errors' END], NULL), ',') AS regression_reason,
            r.base_aborted_execs AS base_aborted_count,
            r.recent_aborted_execs AS recent_aborted_count,
            r.base_aborted_cpu_us / NULLIF(r.base_aborted_execs, 0) / 1000.0 AS base_aborted_cpu_ms,
            r.recent_aborted_cpu_us / NULLIF(r.recent_aborted_execs, 0) / 1000.0 AS recent_aborted_cpu_ms,
            r.base_aborted_dur_us / NULLIF(r.base_aborted_execs, 0) / 1000.0 AS base_aborted_dur_ms,
            r.recent_aborted_dur_us / NULLIF(r.recent_aborted_execs, 0) / 1000.0 AS recent_aborted_dur_ms,
            r.base_exception_execs AS base_exception_count,
            r.recent_exception_execs AS recent_exception_count,
            r.base_exception_cpu_us / NULLIF(r.base_exception_execs, 0) / 1000.0 AS base_exception_cpu_ms,
            r.recent_exception_cpu_us / NULLIF(r.recent_exception_execs, 0) / 1000.0 AS recent_exception_cpu_ms,
            r.base_exception_dur_us / NULLIF(r.base_exception_execs, 0) / 1000.0 AS base_exception_dur_ms,
            r.recent_exception_dur_us / NULLIF(r.recent_exception_execs, 0) / 1000.0 AS recent_exception_dur_ms,
            /* Executions per hour, so the baseline (7 days) and the recent window (hours_back) compare in one unit. */
            r.base_execs / NULLIF(r.base_hours, 0) AS baseline_regular_per_hour,
            r.recent_execs / NULLIF(r.recent_hours, 0) AS recent_regular_per_hour,
            /* #6750: the failure rates divide by the hours the failure arm's own table holds (base_fail_hours, recent_fail_hours). */
            r.base_aborted_execs / NULLIF(r.base_fail_hours, 0) AS baseline_aborted_per_hour,
            r.recent_aborted_execs / NULLIF(r.recent_fail_hours, 0) AS recent_aborted_per_hour,
            r.base_exception_execs / NULLIF(r.base_fail_hours, 0) AS baseline_exception_per_hour,
            r.recent_exception_execs / NULLIF(r.recent_fail_hours, 0) AS recent_exception_per_hour,
            /* #6128: the rows that passed the flags, before the cap. */
            r.total_count,
            r.last_plan[2] AS recent_plan_id
        FROM ranked AS r
        CROSS JOIN slots AS s
        WHERE (r.is_cost AND r.class_rn <= CAST(@@LIMIT AS integer) - s.failure_slots)
        OR    (NOT r.is_cost AND r.class_rn <= s.failure_slots)
        ORDER BY r.is_cost DESC,
                 CASE WHEN r.is_cost THEN COALESCE(r.additional_duration_ms, 0) END DESC,
                 r.recent_aborted_execs + r.recent_exception_execs DESC,
                 r.database_name,
                 r.query_id
        LIMIT @@LIMIT
        """;

    private static readonly string s_oldSuffixSql = Suffix("f.query_text_sample", "r.query_text_sample");

    private static readonly string s_oldRecentDaysSuffixSql =
        Suffix($"GREATEST(f.query_text_sample, {RecentDaysTextProbe("f")})", $"GREATEST(r.query_text_sample, {RecentDaysTextProbe("r")})");

    /// <summary>The raw fallback's arms, over <c>query_store_stats</c>, as dev had them (the dedupe CTE, the two Regular arms and the
    /// Aborted and Exception rows).</summary>
    private const string RawArmsSql = """
        WITH latest AS (
            /* LOAD-BEARING (correctness, not just perf) - #1841. The rows are CUMULATIVE per-interval snapshots and the
               collector re-fetches the OPEN interval every cycle, so the SAME interval is stored repeatedly with a growing
               execution_count. Keep the LATEST snapshot per interval, once, over the whole span, so an interval that crosses
               the window start is the latest snapshot's alone. Every outcome is deduped here (#5506); the Regular cost arms
               below keep Regular only, because the daily totals hold no other kind, and the Aborted and Exception rows
               are their own arm (nonregular_rows). */
            SELECT
                database_name,
                query_id,
                plan_id,
                execution_type_desc,
                query_text,
                execution_count,
                avg_duration_us,
                avg_cpu_time_us,
                last_execution_time,
                ROW_NUMBER() OVER
                (
                    PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                    ORDER BY collection_time DESC, execution_count DESC
                ) AS rn
            FROM query_store_stats
            WHERE server_id = $1
            AND   collection_time >= @@B
            AND   collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
        ),
        deduped_baseline AS (
            SELECT database_name, query_id, plan_id, execution_count, avg_duration_us, avg_cpu_time_us, 1 AS rn
            FROM latest
            WHERE rn = 1
            AND   execution_type_desc = 'Regular'
            AND   last_execution_time >= @@B
            AND   last_execution_time < $2
            AND   NOT (CAST(last_execution_time AS date) = ANY(@@DAYS))
        ),
        deduped_recent AS (
            SELECT database_name, query_id, plan_id, query_text, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time, 1 AS rn
            FROM latest
            WHERE rn = 1
            AND   execution_type_desc = 'Regular'
            AND   last_execution_time >= $2
        ),
        nonregular_rows AS (
            /* #5506: the Aborted and Exception rows, the same dedupe, both sides in one set. is_recent splits them at the
               window start by the interval's last_execution_time, the line the Regular arms use. */
            SELECT database_name, query_id, plan_id, execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time,
                   (last_execution_time >= $2) AS is_recent
            FROM latest
            WHERE rn = 1
            AND   execution_type_desc <> 'Regular'
            AND   last_execution_time >= @@BF
        ),
        """;

    /// <summary>The old <c>Statement(wide: false, ...)</c> before <see cref="QueryStoreRegressionBaseline.Bind"/>.</summary>
    public static string RawStatement(bool useDailyTotals) =>
        RawArmsSql + "\n" + "        baseline_parts AS (\n" + (useDailyTotals ? DailyPartSql : "") + LivePartSql + "        ),\n"
        + AggregatesTailSql + "\n" + s_oldSuffixSql;

    /// <summary>The old <c>Statement(wide: true, ...)</c> before <see cref="QueryStoreRegressionBaseline.Bind"/>.</summary>
    public static string Statement(bool useDailyTotals, bool regularFromLatest, bool recentFromDaily)
    {
        var recent = regularFromLatest && recentFromDaily;
        return TableArms(regularFromLatest, recent)
            + "\n" + "        baseline_parts AS (\n" + (useDailyTotals ? DailyPartSql : "") + LivePartSql + "        ),\n"
            + (recent ? s_aggregatesTailPreWeightedSql : AggregatesTailSql)
            + "\n" + (recent ? s_oldRecentDaysSuffixSql : s_oldSuffixSql);
    }
}
