/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

public static partial class TimescaleSupport
{
    /// <summary>The query_stats hourly rollup as #1849-era stores built it — SUPERSEDED for the hourly-tier READ by
    /// <see cref="QueryStatsIntervalHourlyView"/> (#3653, Q12), and still REGISTERED: see
    /// <see cref="SupersededHourlyRollups"/> for why this trio stays on the ensure sweep and the phase grid where
    /// #3698's baseline pair left both.</summary>
    public const string QueryStatsHourlyView = "query_stats_hourly";

    /// <summary><see cref="QueryStatsHourlyView"/>'s procedure_stats sibling — superseded for the read by
    /// <see cref="ProcedureStatsIntervalHourlyView"/>, registered for the daily tier that hangs off it.</summary>
    public const string ProcedureStatsHourlyView = "procedure_stats_hourly";

    /// <summary>
    /// The interval-honest hourly rollups over the two SQL Server delta families (#3653, Q12), successors of
    /// <see cref="QueryStatsHourlyView"/>, <see cref="ProcedureStatsHourlyView"/> and <see cref="QueryStatsDbHourlyView"/>. Each
    /// carries the collector's knowability verdict (<c>sample_interval_seconds IS DISTINCT FROM 0</c>) in its <c>WHERE</c> and the
    /// measured interval as a per-bucket SUM. "interval" names that column and is unrelated to the Query Store
    /// <c>runtime_stats_interval</c> behind <see cref="QueryStoreStatsIntervalHourlyView"/>.
    /// </summary>
    public const string QueryStatsIntervalHourlyView = "query_stats_interval_hourly";

    /// <summary><see cref="QueryStatsIntervalHourlyView"/>'s procedure_stats sibling.</summary>
    public const string ProcedureStatsIntervalHourlyView = "procedure_stats_interval_hourly";

    /// <summary><see cref="QueryStatsIntervalHourlyView"/>'s database-grain sibling — the successor of
    /// <see cref="QueryStatsDbHourlyView"/>, carrying the same I/O sums FinOps reads.</summary>
    public const string QueryStatsDbIntervalHourlyView = "query_stats_db_interval_hourly";

    /// <summary>The per-query hourly rollup that CARRIES LOGICAL READS (#5329): <see cref="QueryStatsIntervalHourlyView"/>'s
    /// text, every column, plus the three I/O sums the database-grain rollup carries. Named "io" for them. Its daily is
    /// <see cref="QueryStatsIoDailyView"/>, which holds the frozen interval daily's band hour (#10226); see
    /// <see cref="CreateQueryStatsIoHourlySql"/>.</summary>
    public const string QueryStatsIoHourlyView = "query_stats_io_hourly";

    /// <summary><see cref="QueryStatsIoHourlyView"/>'s procedure_stats sibling (#5329).</summary>
    public const string ProcedureStatsIoHourlyView = "procedure_stats_io_hourly";

    /// <summary>#10226: the daily built from <see cref="QueryStatsIoHourlyView"/>, <see cref="QueryStatsIntervalDailyView"/>'s columns plus the three
    /// I/O sums. A <see cref="DailyAggregates"/> member in the interval daily's place, so it holds that daily's compression band hour and
    /// its <c>query_hash, bucket DESC</c> order (<see cref="AggregateCompressionOrderByFor"/>). A daily reader names it in place of the interval daily where
    /// it reaches as far back (<see cref="RollupCoverage.IoDailyFor"/>).</summary>
    public const string QueryStatsIoDailyView = "query_stats_io_daily";

    /// <summary><see cref="QueryStatsIoDailyView"/>'s procedure_stats sibling, built from <see cref="ProcedureStatsIoHourlyView"/>, in the procedure interval
    /// daily's place on <see cref="DailyAggregates"/> and its band hour, in the bucket order.</summary>
    public const string ProcedureStatsIoDailyView = "procedure_stats_io_daily";

    /// <summary>The INTERVAL-HONEST successor DAILY of <see cref="QueryStatsDailyView"/> (#3653, A6) —
    /// hierarchical from <see cref="QueryStatsIntervalHourlyView"/>, not from the legacy hourly its sibling
    /// reads. Named distinctly from <see cref="QueryStoreStatsIntervalDailyView"/> ("query_store_..." vs
    /// "query_stats_...") — the two differ only in the "store_" segment, so tests must not confuse them.</summary>
    public const string QueryStatsIntervalDailyView = "query_stats_interval_daily";

    /// <summary><see cref="QueryStatsIntervalDailyView"/>'s procedure_stats sibling — the successor DAILY of
    /// <see cref="ProcedureStatsDailyView"/>.</summary>
    public const string ProcedureStatsIntervalDailyView = "procedure_stats_interval_daily";

    /// <summary><see cref="QueryStatsIntervalDailyView"/>'s database-grain sibling — the successor DAILY of
    /// <see cref="QueryStatsDbDailyView"/>.</summary>
    public const string QueryStatsDbIntervalDailyView = "query_stats_db_interval_daily";

    /// <summary>The query_store_stats hourly continuous aggregate. Built now, ahead of any writable-Query-Store
    /// primary — on a read-only replica QS surfaces nothing new to harvest, so this sits empty until one is added,
    /// but the rollup path exists the moment data starts flowing. Weaker cardinality reduction than the delta
    /// tables (QS's own top-N sampling already surfaces a broad, shifting query/plan set), still worth having.</summary>
    public const string QueryStoreStatsHourlyView = "query_store_stats_hourly";

    /// <summary>The DAILY tier: hierarchical continuous aggregates sourced from the hourly CAGGs, NOT raw — 2.28.1
    /// supports a continuous aggregate built directly on another. Kept indefinitely (no retention policy) as the
    /// "coarsened but never fully lost" tier for anything past the hourly CAGG's own horizon.</summary>
    public const string QueryStatsDailyView = "query_stats_daily";

    /// <summary>The per-database query_stats rollup carrying the I/O sums FinOps needs (#1661). Superseded for the
    /// hourly-tier read by <see cref="QueryStatsDbIntervalHourlyView"/> (#3653), registered for
    /// <see cref="QueryStatsDbDailyView"/>, which is hierarchical from it.</summary>
    public const string QueryStatsDbHourlyView = "query_stats_db_hourly";

    /// <summary>The daily sibling of <see cref="QueryStatsDbHourlyView"/> — kept indefinitely.</summary>
    public const string QueryStatsDbDailyView = "query_stats_db_daily";

    /// <summary><see cref="QueryStatsDailyView"/>'s procedure_stats sibling (sourced from procedure_stats_hourly).</summary>
    public const string ProcedureStatsDailyView = "procedure_stats_daily";

    /// <summary>The Query Store DAILY continuous aggregate — hierarchical from <see cref="QueryStoreStatsHourlyView"/>,
    /// same composer dims (module_name / query_hash) + weighted sums. Kept indefinitely; a QS window past the
    /// hourly's horizon routes here.</summary>
    public const string QueryStoreStatsDailyView = "query_store_stats_daily";

    /// <summary>
    /// L1 of the corrected Query Store rollups (#1849): the interval-grain dedup layer. Query Store rows are cumulative per-interval
    /// snapshots re-fetched every cycle, so <see cref="QueryStoreStatsHourlyView"/>'s <c>sum(execution_count)</c> counts one interval's
    /// work once per collection. Not a read target: it gives <see cref="QueryStoreStatsCorrectedHourlyView"/> and
    /// <see cref="QueryStoreStatsCorrectedDailyView"/> a source where each interval appears once.
    /// </summary>
    public const string QueryStoreStatsIntervalHourlyView = "query_store_stats_interval_hourly";

    /// <summary>The CORRECTED composer-grain HOURLY rollup (#1849) — <see cref="QueryStoreStatsHourlyView"/>'s
    /// replacement for windows the corrected tier covers, carrying the IDENTICAL column names so
    /// <c>ComposeCaggValueMapper</c> reads it unchanged.</summary>
    public const string QueryStoreStatsCorrectedHourlyView = "query_store_stats_corrected_hourly";

    /// <summary>The CORRECTED composer-grain DAILY rollup (#1849). A SIBLING of
    /// <see cref="QueryStoreStatsCorrectedHourlyView"/>, not its child (see that view's identity-width leaf constraint).
    /// Superseded at the daily grain by <see cref="QueryStoreStatsDayGrainDailyView"/> (#1869) and kept for the history
    /// the newer level starts empty of.</summary>
    public const string QueryStoreStatsCorrectedDailyView = "query_store_stats_corrected_daily";

    /// <summary>
    /// L2 of the corrected Query Store rollups (#1869): the interval-grain daily dedup layer, one row per interval identity per day
    /// holding its last snapshot of the day. Not a read target: it gives <see cref="QueryStoreStatsDayGrainDailyView"/> a source where
    /// each interval appears once per day, removing the hour-straddle residual #1849 left.
    /// </summary>
    public const string QueryStoreStatsIntervalDailyView = "query_store_stats_interval_daily";

    /// <summary>The composer-grain DAILY rollup deduped at the DAY grain (#1869), replacing
    /// <see cref="QueryStoreStatsCorrectedDailyView"/> for windows it covers, with the IDENTICAL column names so
    /// <c>ComposeCaggValueMapper</c> reads it unchanged. Named for its dedup GRAIN, not exactness: an interval straddling
    /// MIDNIGHT is still counted once per collection DAY (see <see cref="CreateQueryStoreStatsDayGrainDailySql"/>).</summary>
    public const string QueryStoreStatsDayGrainDailyView = "query_store_stats_daygrain_daily";

    /// <summary>
    /// The query_stats hourly continuous aggregate: 1-hour buckets on the dimensions the composer's <c>MeasureCatalog</c> uses, so a
    /// panel needs no remapping. SUM/MIN/MAX of each per-interval delta column (never a pre-divided average, which would not
    /// re-aggregate) plus <c>sample_count</c>. WITH NO DATA because a full historical refresh is heavy I/O and runs as an off-hours
    /// operator op (<c>--backfill-rollups</c>). One statement: a CAGG CREATE cannot run inside a transaction.
    /// <para>Materialized-only on purpose (#1759): TimescaleDB 2.13+ defaults it to true, and real-time aggregation would not help,
    /// because the watermark is a hard partition (materialized below <c>UNION ALL</c> raw at or above), so history below it that was
    /// never materialized is served by neither branch.</para>
    /// <para>Do not add <c>materialized_only = false</c>: <see cref="RollupColdFloorSql"/> and <see cref="RetentionArmSafetySql"/> read
    /// <c>min(bucket)</c> as the oldest materialized bucket, and with the raw branch unioned in an empty materialization would report
    /// raw's oldest row and arm a purge over history nothing else holds. TimescaleContinuousAggregateTests pins the absence.</para>
    /// </summary>
    public const string CreateQueryStatsHourlySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_hourly
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    query_hash,
    sql_handle,
    time_bucket('1 hour', collection_time) AS bucket,
    sum(delta_worker_time) AS worker_time_sum,
    min(delta_worker_time) AS worker_time_min,
    max(delta_worker_time) AS worker_time_max,
    sum(delta_elapsed_time) AS elapsed_time_sum,
    min(delta_elapsed_time) AS elapsed_time_min,
    max(delta_elapsed_time) AS elapsed_time_max,
    sum(delta_execution_count) AS execution_count_sum,
    min(delta_execution_count) AS execution_count_min,
    max(delta_execution_count) AS execution_count_max,
    count(*) AS sample_count
FROM collect.query_stats
GROUP BY server_id, server_name, database_name, query_hash, sql_handle, bucket
WITH NO DATA";

    /// <summary>
    /// The interval-honest query_stats hourly rollup (#3653, Q12): <see cref="CreateQueryStatsHourlySql"/>'s successor, with the same
    /// dimensions and shared columns.
    /// <para>The <c>WHERE</c> is the collector's verdict. <c>CollectorDeltaCalculator</c> stores <c>sample_interval_seconds = 0</c> and
    /// zero deltas on rows whose delta was not knowable (first sighting, counter reset, a gap past the policy), which the legacy
    /// <c>count(*)</c> counted as a sample and <c>min(delta_*)</c> read as a real minimum. NULL interval (pre-column rows) passes:
    /// 0 unknowable, NULL never recorded, n measured (the #3698 rule).</para>
    /// <para>The interval is a SUM (<c>sample_interval_seconds_sum</c>): the measured seconds the bucket spans, which a per-second
    /// reader divides by (measurement contract rule 6) and a hierarchical daily can <c>sum()</c> again. <c>max()</c> fits one row per
    /// collection, but this groups an hour of them. NULL intervals add nothing, so a bucket of pre-column rows sums to NULL, not a
    /// rate over an invented width.</para>
    /// <para>A new aggregate, because a continuous aggregate's query cannot be altered and DROP + recreate forfeits the 90-day hourly
    /// tier and cascades <see cref="QueryStatsDailyView"/>. As in #3698 it is <c>WITH NO DATA</c>, backfilled by
    /// <c>--backfill-rollups</c> and read in preference once it reaches as far as the legacy (<see cref="PrefersSuccessor"/>). The
    /// legacy's fate: <see cref="SupersededHourlyRollups"/>. <c>materialized_only</c> as the legacy (#1759).</para>
    /// </summary>
    public const string CreateQueryStatsIntervalHourlySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_interval_hourly
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    query_hash,
    sql_handle,
    time_bucket('1 hour', collection_time) AS bucket,
    sum(delta_worker_time) AS worker_time_sum,
    min(delta_worker_time) AS worker_time_min,
    max(delta_worker_time) AS worker_time_max,
    sum(delta_elapsed_time) AS elapsed_time_sum,
    min(delta_elapsed_time) AS elapsed_time_min,
    max(delta_elapsed_time) AS elapsed_time_max,
    sum(delta_execution_count) AS execution_count_sum,
    min(delta_execution_count) AS execution_count_min,
    max(delta_execution_count) AS execution_count_max,
    sum(sample_interval_seconds) AS sample_interval_seconds_sum,
    count(*) AS sample_count
FROM collect.query_stats
WHERE sample_interval_seconds IS DISTINCT FROM 0
GROUP BY server_id, server_name, database_name, query_hash, sql_handle, bucket
WITH NO DATA";

    /// <summary>The procedure_stats hourly aggregate, <see cref="CreateQueryStatsHourlySql"/>'s sibling grouped by <c>schema_name</c>
    /// + <c>object_name</c> (grouping by schema_name alone re-aggregates over its objects). Superseded for the hourly-tier read by
    /// <see cref="CreateProcedureStatsIntervalHourlySql"/> (#3653) and registered because <see cref="ProcedureStatsDailyView"/> is
    /// hierarchical from it.</summary>
    public const string CreateProcedureStatsHourlySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.procedure_stats_hourly
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    schema_name,
    object_name,
    time_bucket('1 hour', collection_time) AS bucket,
    sum(delta_worker_time) AS worker_time_sum,
    min(delta_worker_time) AS worker_time_min,
    max(delta_worker_time) AS worker_time_max,
    sum(delta_elapsed_time) AS elapsed_time_sum,
    min(delta_elapsed_time) AS elapsed_time_min,
    max(delta_elapsed_time) AS elapsed_time_max,
    sum(delta_execution_count) AS execution_count_sum,
    min(delta_execution_count) AS execution_count_min,
    max(delta_execution_count) AS execution_count_max,
    count(*) AS sample_count
FROM collect.procedure_stats
GROUP BY server_id, server_name, database_name, schema_name, object_name, bucket
WITH NO DATA";

    /// <summary>The INTERVAL-HONEST procedure_stats hourly rollup (#3653, Q12),
    /// <see cref="CreateQueryStatsIntervalHourlySql"/>'s sibling over <c>procedure_stats</c> (which has carried
    /// <c>sample_interval_seconds</c> since V128). The WHERE and carried interval sum are that constant's. Grouped as
    /// <see cref="CreateProcedureStatsHourlySql"/> is, so a reader swaps the relation name only.</summary>
    public const string CreateProcedureStatsIntervalHourlySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.procedure_stats_interval_hourly
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    schema_name,
    object_name,
    time_bucket('1 hour', collection_time) AS bucket,
    sum(delta_worker_time) AS worker_time_sum,
    min(delta_worker_time) AS worker_time_min,
    max(delta_worker_time) AS worker_time_max,
    sum(delta_elapsed_time) AS elapsed_time_sum,
    min(delta_elapsed_time) AS elapsed_time_min,
    max(delta_elapsed_time) AS elapsed_time_max,
    sum(delta_execution_count) AS execution_count_sum,
    min(delta_execution_count) AS execution_count_min,
    max(delta_execution_count) AS execution_count_max,
    sum(sample_interval_seconds) AS sample_interval_seconds_sum,
    count(*) AS sample_count
FROM collect.procedure_stats
WHERE sample_interval_seconds IS DISTINCT FROM 0
GROUP BY server_id, server_name, database_name, schema_name, object_name, bucket
WITH NO DATA";

    /// <summary>
    /// The per-query hourly rollup that keeps logical reads (#5329): <see cref="CreateQueryStatsIntervalHourlySql"/>'s text plus
    /// <c>logical_reads_sum</c>, <c>physical_reads_sum</c> and <c>logical_writes_sum</c>, named as
    /// <see cref="CreateQueryStatsDbIntervalHourlySql"/> names them.
    /// <para>A new aggregate, not a new column: a continuous aggregate's query cannot take a column (#1661) and DROP + recreate would
    /// destroy the 90-day hourly. A sibling <c>WITH NO DATA</c> created by the ensure sweep (existence is the gate, no PgMigrations
    /// rung). A reads ranking reads it once it reaches the window's start, raw before that. Hourly only (see
    /// <see cref="QueryStatsIoHourlyView"/>).</para>
    /// </summary>
    public const string CreateQueryStatsIoHourlySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_io_hourly
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    query_hash,
    sql_handle,
    time_bucket('1 hour', collection_time) AS bucket,
    sum(delta_worker_time) AS worker_time_sum,
    min(delta_worker_time) AS worker_time_min,
    max(delta_worker_time) AS worker_time_max,
    sum(delta_elapsed_time) AS elapsed_time_sum,
    min(delta_elapsed_time) AS elapsed_time_min,
    max(delta_elapsed_time) AS elapsed_time_max,
    sum(delta_execution_count) AS execution_count_sum,
    min(delta_execution_count) AS execution_count_min,
    max(delta_execution_count) AS execution_count_max,
    sum(sample_interval_seconds) AS sample_interval_seconds_sum,
    count(*) AS sample_count,
    sum(delta_logical_reads) AS logical_reads_sum,
    sum(delta_physical_reads) AS physical_reads_sum,
    sum(delta_logical_writes) AS logical_writes_sum
FROM collect.query_stats
WHERE sample_interval_seconds IS DISTINCT FROM 0
GROUP BY server_id, server_name, database_name, query_hash, sql_handle, bucket
WITH NO DATA";

    /// <summary><see cref="CreateQueryStatsIoHourlySql"/>'s procedure_stats sibling (#5329):
    /// <see cref="CreateProcedureStatsIntervalHourlySql"/>'s text plus the three I/O sums. No per-statement
    /// column, so it is deployment-bounded (the sub-3 s refresh class).</summary>
    public const string CreateProcedureStatsIoHourlySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.procedure_stats_io_hourly
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    schema_name,
    object_name,
    time_bucket('1 hour', collection_time) AS bucket,
    sum(delta_worker_time) AS worker_time_sum,
    min(delta_worker_time) AS worker_time_min,
    max(delta_worker_time) AS worker_time_max,
    sum(delta_elapsed_time) AS elapsed_time_sum,
    min(delta_elapsed_time) AS elapsed_time_min,
    max(delta_elapsed_time) AS elapsed_time_max,
    sum(delta_execution_count) AS execution_count_sum,
    min(delta_execution_count) AS execution_count_min,
    max(delta_execution_count) AS execution_count_max,
    sum(sample_interval_seconds) AS sample_interval_seconds_sum,
    count(*) AS sample_count,
    sum(delta_logical_reads) AS logical_reads_sum,
    sum(delta_physical_reads) AS physical_reads_sum,
    sum(delta_logical_writes) AS logical_writes_sum
FROM collect.procedure_stats
WHERE sample_interval_seconds IS DISTINCT FROM 0
GROUP BY server_id, server_name, database_name, schema_name, object_name, bucket
WITH NO DATA";

    /// <summary>
    /// The query_store_stats hourly aggregate, grouped by the composer's Query Store dimensions (server, database_name, module_name,
    /// query_hash), not Query Store's query_id/plan_id. Carries execution-weighted sums (<c>sum(avg_* * execution_count)</c>) so the
    /// weighted mean composes as <c>duration_us_weighted_sum / execution_count_sum</c> across any window, never an avg-of-avgs.
    /// </summary>
    public const string CreateQueryStoreStatsHourlySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_store_stats_hourly
WITH (timescaledb.continuous, timescaledb.create_group_indexes = false) AS
SELECT
    server_id,
    server_name,
    database_name,
    module_name,
    query_hash,
    time_bucket('1 hour', collection_time) AS bucket,
    sum(execution_count) AS execution_count_sum,
    sum(avg_duration_us::double precision * execution_count) AS duration_us_weighted_sum,
    sum(avg_cpu_time_us::double precision * execution_count) AS cpu_us_weighted_sum,
    max(max_duration_us) AS max_duration_us_max,
    max(max_cpu_time_us) AS max_cpu_time_us_max,
    count(*) AS sample_count
FROM collect.query_store_stats
GROUP BY server_id, server_name, database_name, module_name, query_hash, bucket
WITH NO DATA";

    /// <summary>
    /// The per-database query_stats rollup (#1661). A new aggregate rather than a widened <see cref="CreateQueryStatsHourlySql"/>: a
    /// continuous aggregate cannot gain columns, and DROP + recreate would destroy the retained hourly and daily history.
    /// <para>Carries the I/O sums no other rollup has (FinOps' database-grain workload view sums <c>delta_logical_reads</c>,
    /// <c>delta_physical_reads</c>, <c>delta_logical_writes</c>). Grouped by database_name only, so far smaller than the query-grain
    /// aggregate.</para>
    /// </summary>
    public const string CreateQueryStatsDbHourlySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_db_hourly
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    time_bucket('1 hour', collection_time) AS bucket,
    sum(delta_worker_time) AS worker_time_sum,
    sum(delta_logical_reads) AS logical_reads_sum,
    sum(delta_physical_reads) AS physical_reads_sum,
    sum(delta_logical_writes) AS logical_writes_sum,
    sum(delta_execution_count) AS execution_count_sum,
    max(last_execution_time) AS last_execution_time_max,
    count(*) AS sample_count
FROM collect.query_stats
WHERE delta_worker_time IS NOT NULL
GROUP BY server_id, server_name, database_name, bucket
WITH NO DATA";

    /// <summary>The interval-honest per-database query_stats rollup (#3653, Q12), <see cref="CreateQueryStatsDbHourlySql"/>'s
    /// successor. Keeps <c>delta_worker_time IS NOT NULL</c> and adds the interval verdict: "was a delta written" and "was the delta
    /// knowable" differ, and a restart row passes the first (deltas written as 0) and fails the second, which fixes the legacy
    /// <c>count(*) AS sample_count</c>. The interval sum is as in <see cref="CreateQueryStatsIntervalHourlySql"/>.</summary>
    public const string CreateQueryStatsDbIntervalHourlySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_db_interval_hourly
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    time_bucket('1 hour', collection_time) AS bucket,
    sum(delta_worker_time) AS worker_time_sum,
    sum(delta_logical_reads) AS logical_reads_sum,
    sum(delta_physical_reads) AS physical_reads_sum,
    sum(delta_logical_writes) AS logical_writes_sum,
    sum(delta_execution_count) AS execution_count_sum,
    max(last_execution_time) AS last_execution_time_max,
    sum(sample_interval_seconds) AS sample_interval_seconds_sum,
    count(*) AS sample_count
FROM collect.query_stats
WHERE delta_worker_time IS NOT NULL
AND   sample_interval_seconds IS DISTINCT FROM 0
GROUP BY server_id, server_name, database_name, bucket
WITH NO DATA";

    /// <summary>The DAILY sibling of <see cref="CreateQueryStatsDbHourlySql"/> — hierarchical (sourced from the
    /// hourly one, not raw), kept indefinitely like the other daily rollups.</summary>
    public const string CreateQueryStatsDbDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_db_daily
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    time_bucket('1 day', bucket) AS bucket,
    sum(worker_time_sum) AS worker_time_sum,
    sum(logical_reads_sum) AS logical_reads_sum,
    sum(physical_reads_sum) AS physical_reads_sum,
    sum(logical_writes_sum) AS logical_writes_sum,
    sum(execution_count_sum) AS execution_count_sum,
    max(last_execution_time_max) AS last_execution_time_max,
    sum(sample_count) AS sample_count
FROM collect.query_stats_db_hourly
GROUP BY server_id, server_name, database_name, time_bucket('1 day', bucket)
WITH NO DATA";

    /* ═══════════ the INTERVAL-HONEST successor DAILIES (#3653, A6) ═══════════

       Hierarchical from the interval-honest hourly successors (#3653, Q12), NOT from the legacy trio their
       daily siblings above read — that is the whole point: a daily sourced from the legacy would inherit its
       restart-row contamination at the day grain exactly as the legacy dailies already do, and this trio
       exists so the daily tier eventually stops inheriting it. Each carries its legacy sibling's columns
       (SUM/MIN/MAX re-aggregate correctly across the coarser bucket, same as every other hierarchical daily
       here) plus sum(sample_interval_seconds_sum), the successor hourly's own interval sum re-summed — a
       hierarchical SUM of a SUM composes exactly, the same reasoning CreateQueryStatsIntervalHourlySql gives
       for summing the per-collection interval into the hourly bucket.

       WITH NO DATA: these start empty and are filled by --backfill-rollups (see
       docs/runbooks/a6-successor-daily-backfill.md) or by their own refresh policy reaching forward from
       creation. Compression-registered like any other member of DailyAggregates since #3653 A6 lane LC's
       freeze retired the legacy trio's own daily-band membership and freed the three slots these take in
       AggregateCompressionTargets (see that list's own note). Registered in DailyAggregates, RollupViews and
       the availability probe so the ensure sweep creates them, the backfill verb and coverage probe see them,
       and SupersededDailyRollups records which legacy daily each replaced. */

    /// <summary>The INTERVAL-HONEST successor of <see cref="CreateQueryStatsDailySql"/> (#3653), hierarchical from
    /// <see cref="CreateQueryStatsIntervalHourlySql"/>, not from the legacy <see cref="QueryStatsHourlyView"/>. Same dims
    /// and re-aggregated columns as the legacy daily plus <c>sum(sample_interval_seconds_sum)</c>. <c>WITH NO DATA</c>,
    /// compression-registered like any <see cref="DailyAggregates"/> member (<see cref="AggregateCompressionTargets"/>).</summary>
    public const string CreateQueryStatsIntervalDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_interval_daily
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    query_hash,
    sql_handle,
    time_bucket('1 day', bucket) AS bucket,
    sum(worker_time_sum) AS worker_time_sum,
    min(worker_time_min) AS worker_time_min,
    max(worker_time_max) AS worker_time_max,
    sum(elapsed_time_sum) AS elapsed_time_sum,
    min(elapsed_time_min) AS elapsed_time_min,
    max(elapsed_time_max) AS elapsed_time_max,
    sum(execution_count_sum) AS execution_count_sum,
    min(execution_count_min) AS execution_count_min,
    max(execution_count_max) AS execution_count_max,
    sum(sample_interval_seconds_sum) AS sample_interval_seconds_sum,
    sum(sample_count) AS sample_count
FROM collect.query_stats_interval_hourly
GROUP BY server_id, server_name, database_name, query_hash, sql_handle, time_bucket('1 day', bucket)
WITH NO DATA";

    /// <summary>The INTERVAL-HONEST successor of <see cref="CreateProcedureStatsDailySql"/> (#3653, A6) —
    /// <see cref="CreateQueryStatsIntervalDailySql"/>'s procedure_stats sibling, hierarchical from
    /// <see cref="CreateProcedureStatsIntervalHourlySql"/>.</summary>
    public const string CreateProcedureStatsIntervalDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.procedure_stats_interval_daily
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    schema_name,
    object_name,
    time_bucket('1 day', bucket) AS bucket,
    sum(worker_time_sum) AS worker_time_sum,
    min(worker_time_min) AS worker_time_min,
    max(worker_time_max) AS worker_time_max,
    sum(elapsed_time_sum) AS elapsed_time_sum,
    min(elapsed_time_min) AS elapsed_time_min,
    max(elapsed_time_max) AS elapsed_time_max,
    sum(execution_count_sum) AS execution_count_sum,
    min(execution_count_min) AS execution_count_min,
    max(execution_count_max) AS execution_count_max,
    sum(sample_interval_seconds_sum) AS sample_interval_seconds_sum,
    sum(sample_count) AS sample_count
FROM collect.procedure_stats_interval_hourly
GROUP BY server_id, server_name, database_name, schema_name, object_name, time_bucket('1 day', bucket)
WITH NO DATA";

    /// <summary>#10226: <see cref="CreateQueryStatsIntervalDailySql"/>'s text built from <see cref="QueryStatsIoHourlyView"/>, plus the io hourly's three I/O
    /// sums re-summed. The io hourly holds the interval hourly's rows under the same <c>WHERE</c>, so each day holds the interval daily's rows.
    /// <c>WITH NO DATA</c>; created by the ensure sweep after its parent (<see cref="OffGridAggregates"/>).</summary>
    public const string CreateQueryStatsIoDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_io_daily
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    query_hash,
    sql_handle,
    time_bucket('1 day', bucket) AS bucket,
    sum(worker_time_sum) AS worker_time_sum,
    min(worker_time_min) AS worker_time_min,
    max(worker_time_max) AS worker_time_max,
    sum(elapsed_time_sum) AS elapsed_time_sum,
    min(elapsed_time_min) AS elapsed_time_min,
    max(elapsed_time_max) AS elapsed_time_max,
    sum(execution_count_sum) AS execution_count_sum,
    min(execution_count_min) AS execution_count_min,
    max(execution_count_max) AS execution_count_max,
    sum(sample_interval_seconds_sum) AS sample_interval_seconds_sum,
    sum(sample_count) AS sample_count,
    sum(logical_reads_sum) AS logical_reads_sum,
    sum(physical_reads_sum) AS physical_reads_sum,
    sum(logical_writes_sum) AS logical_writes_sum
FROM collect.query_stats_io_hourly
GROUP BY server_id, server_name, database_name, query_hash, sql_handle, time_bucket('1 day', bucket)
WITH NO DATA";

    /// <summary>#10226: <see cref="CreateQueryStatsIoDailySql"/>'s procedure_stats sibling, built from <see cref="ProcedureStatsIoHourlyView"/>.</summary>
    public const string CreateProcedureStatsIoDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.procedure_stats_io_daily
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    schema_name,
    object_name,
    time_bucket('1 day', bucket) AS bucket,
    sum(worker_time_sum) AS worker_time_sum,
    min(worker_time_min) AS worker_time_min,
    max(worker_time_max) AS worker_time_max,
    sum(elapsed_time_sum) AS elapsed_time_sum,
    min(elapsed_time_min) AS elapsed_time_min,
    max(elapsed_time_max) AS elapsed_time_max,
    sum(execution_count_sum) AS execution_count_sum,
    min(execution_count_min) AS execution_count_min,
    max(execution_count_max) AS execution_count_max,
    sum(sample_interval_seconds_sum) AS sample_interval_seconds_sum,
    sum(sample_count) AS sample_count,
    sum(logical_reads_sum) AS logical_reads_sum,
    sum(physical_reads_sum) AS physical_reads_sum,
    sum(logical_writes_sum) AS logical_writes_sum
FROM collect.procedure_stats_io_hourly
GROUP BY server_id, server_name, database_name, schema_name, object_name, time_bucket('1 day', bucket)
WITH NO DATA";

    /// <summary>The INTERVAL-HONEST successor of <see cref="CreateQueryStatsDbDailySql"/> (#3653, A6) —
    /// <see cref="CreateQueryStatsIntervalDailySql"/>'s database-grain sibling, hierarchical from
    /// <see cref="CreateQueryStatsDbIntervalHourlySql"/>, carrying the same I/O sums FinOps reads.</summary>
    public const string CreateQueryStatsDbIntervalDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_db_interval_daily
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    time_bucket('1 day', bucket) AS bucket,
    sum(worker_time_sum) AS worker_time_sum,
    sum(logical_reads_sum) AS logical_reads_sum,
    sum(physical_reads_sum) AS physical_reads_sum,
    sum(logical_writes_sum) AS logical_writes_sum,
    sum(execution_count_sum) AS execution_count_sum,
    max(last_execution_time_max) AS last_execution_time_max,
    sum(sample_interval_seconds_sum) AS sample_interval_seconds_sum,
    sum(sample_count) AS sample_count
FROM collect.query_stats_db_interval_hourly
GROUP BY server_id, server_name, database_name, time_bucket('1 day', bucket)
WITH NO DATA";

    /// <summary>
    /// The query_stats daily aggregate, hierarchical from <see cref="QueryStatsHourlyView"/> (not raw): SUM of the hourly sums, MIN of
    /// the mins, MAX of the maxes, SUM of the sample_counts. The GROUP BY uses <c>time_bucket('1 day', bucket)</c>, not the bare
    /// <c>bucket</c> alias: an unqualified <c>bucket</c> binds to the source column (input-column-wins) and would group by hour. The
    /// hourly aggregate must exist first.
    /// </summary>
    public const string CreateQueryStatsDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_daily
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    query_hash,
    sql_handle,
    time_bucket('1 day', bucket) AS bucket,
    sum(worker_time_sum) AS worker_time_sum,
    min(worker_time_min) AS worker_time_min,
    max(worker_time_max) AS worker_time_max,
    sum(elapsed_time_sum) AS elapsed_time_sum,
    min(elapsed_time_min) AS elapsed_time_min,
    max(elapsed_time_max) AS elapsed_time_max,
    sum(execution_count_sum) AS execution_count_sum,
    min(execution_count_min) AS execution_count_min,
    max(execution_count_max) AS execution_count_max,
    sum(sample_count) AS sample_count
FROM collect.query_stats_hourly
GROUP BY server_id, server_name, database_name, query_hash, sql_handle, time_bucket('1 day', bucket)
WITH NO DATA";

    /// <summary>The procedure_stats DAILY continuous aggregate — <see cref="CreateQueryStatsDailySql"/>'s sibling,
    /// sourced from <see cref="ProcedureStatsHourlyView"/> and grouped by <c>schema_name</c> + <c>object_name</c>.
    /// Same hierarchical re-aggregation and same explicit-<c>time_bucket</c> GROUP BY discipline.</summary>
    public const string CreateProcedureStatsDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.procedure_stats_daily
WITH (timescaledb.continuous) AS
SELECT
    server_id,
    server_name,
    database_name,
    schema_name,
    object_name,
    time_bucket('1 day', bucket) AS bucket,
    sum(worker_time_sum) AS worker_time_sum,
    min(worker_time_min) AS worker_time_min,
    max(worker_time_max) AS worker_time_max,
    sum(elapsed_time_sum) AS elapsed_time_sum,
    min(elapsed_time_min) AS elapsed_time_min,
    max(elapsed_time_max) AS elapsed_time_max,
    sum(execution_count_sum) AS execution_count_sum,
    min(execution_count_min) AS execution_count_min,
    max(execution_count_max) AS execution_count_max,
    sum(sample_count) AS sample_count
FROM collect.procedure_stats_hourly
GROUP BY server_id, server_name, database_name, schema_name, object_name, time_bucket('1 day', bucket)
WITH NO DATA";

    /// <summary>The Query Store DAILY continuous aggregate, <see cref="CreateQueryStatsDailySql"/>'s sibling, hierarchical
    /// from <see cref="QueryStoreStatsHourlyView"/> and grouped by the composer's QS dims (module_name / query_hash). SUM
    /// re-aggregates the hourly weighted sums, MAX the peaks. Same column NAMES as the hourly so
    /// <c>ComposeCaggValueMapper</c> reads both. Explicit-<c>time_bucket</c> GROUP BY.</summary>
    public const string CreateQueryStoreStatsDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_store_stats_daily
WITH (timescaledb.continuous, timescaledb.create_group_indexes = false) AS
SELECT
    server_id,
    server_name,
    database_name,
    module_name,
    query_hash,
    time_bucket('1 day', bucket) AS bucket,
    sum(execution_count_sum) AS execution_count_sum,
    sum(duration_us_weighted_sum) AS duration_us_weighted_sum,
    sum(cpu_us_weighted_sum) AS cpu_us_weighted_sum,
    max(max_duration_us_max) AS max_duration_us_max,
    max(max_cpu_time_us_max) AS max_cpu_time_us_max,
    sum(sample_count) AS sample_count
FROM collect.query_store_stats_hourly
GROUP BY server_id, server_name, database_name, module_name, query_hash, time_bucket('1 day', bucket)
WITH NO DATA";

    /* ═══════════ the CORRECTED Query Store rollups (#1849) ═══════════

       WHY THREE NEW OBJECTS INSTEAD OF FIXING THE TWO ABOVE. A continuous aggregate's columns cannot be
       ALTERed, so reshaping means DROP + recreate — and with retention active the rebuild re-materializes
       from 4 days of raw and PERMANENTLY DESTROYS the retained hourly and indefinite daily history (the same
       reason CreateQueryStatsDbHourlySql was added rather than folded in). Per #1759/#1793 materialized
       history is never destroyed, so the corrected rollups are NEW objects alongside; the old pair keeps its
       identity, data, retention and jobs, and still answers windows the corrected tier has not reached.

       THE SHAPE IS FORCED BY WHAT TIMESCALEDB ACCEPTS, all five results live-probed on PG 18.4 /
       TimescaleDB 2.28.1 (#1849 carries the tier-2 probes; the ones below were re-probed here):

         - A CAGG on query_store_stats CANNOT bucket on interval_start_time_utc:
           "time bucket function must reference the primary hypertable dimension column". So dedup cannot
           happen at the interval's own clock — it must bucket on collection_time and dedup at the interval
           GRAIN, which is what makes L1 a separate level rather than a WHERE clause.
         - Window functions inside a CAGG are rejected and the hint names an EXPERIMENTAL GUC
           (timescaledb.enable_cagg_window_functions). Shipping correctness on a server-side experimental
           toggle an operator's own PostgreSQL may not have set is not a trade worth making; last() needs no
           flag.
         - AN IDENTITY-WIDTH HIERARCHICAL CAGG IS A LEAF. This is the constraint that shapes the daily, and
           it is not in #1849 because it was found here: a child whose bucket equals its parent's width
           (CorrectedHourly is time_bucket('1 hour', bucket) over L1's 1-hour bucket) CREATES fine and
           refreshes fine, but nothing can be built ON it — a further CAGG fails with the same
           primary-dimension error. Verified it is the identity width and NOT the depth: a plain
           1h -> 1d -> 7d three-level chain is ACCEPTED. So CorrectedDaily is a SIBLING of CorrectedHourly
           sourced from L1 at a 1-day bucket, never its child. That is also the better shape: each corrected
           rollup is one hop from the deduped L1, so the daily does not compound the hourly's straddle
           residual.

       THE RESIDUAL, STATED PLAINLY. An interval whose snapshots straddle an hour boundary produces two L1
       rows, each holding a CUMULATIVE value, so the composer-grain sum counts it once per collection HOUR
       (~2) instead of once per COLLECTION (up to 496). That is a ~250x correction, not exactness. At the
       hourly grain the residual is irreducible — an interval genuinely collected in two hours has to appear
       in both, and CreateQueryStoreStatsCorrectedHourlySql still carries it.

       AT THE DAILY GRAIN IT IS REMOVED, by #1869: an interval-grain re-dedup level (L2,
       CreateQueryStoreStatsIntervalDailySql) sits between L1 and a second composer-grain collapse
       (CreateQueryStoreStatsDayGrainDailySql), so the interval is deduped across the WHOLE DAY before it is
       summed. That makes the stack three levels deep, which is legal only because L2 WIDENS 1h -> 1d: the
       leaf rule above forbids building on an identity-width child, not on a depth. The old corrected daily
       stays exactly where it is, for the same reason the original pair does — it holds history the day-grain
       level starts empty of, and reads prefer whichever actually covers the window. */

    /// <summary>
    /// L1 of the corrected Query Store rollups (#1849): one row per interval identity per collection hour, projecting each interval's
    /// last snapshot. This level removes the double-count.
    /// <para><c>last(x, collection_time)</c> because the runtime-stats columns are cumulative within an interval, so its contribution
    /// is its final snapshot. <c>last()</c> is accepted inside a continuous aggregate, a <c>row_number()</c> formulation is rejected.</para>
    /// <para>Both interval keys are in the GROUP BY, not COALESCEd (#1853). <c>runtime_stats_interval_id</c> is the real identity but is
    /// NULL on pre-V41 rows nothing can backfill, and <c>first_execution_time</c> is tier 1's proxy, present on both. A post-V41 row
    /// keys on its real id, a legacy row on the proxy alone, and the two never collide, so legacy rows are included. Excluding them
    /// would drop every pre-upgrade hour. A COALESCE would fuse two identity domains into one column.</para>
    /// <para>Cardinality is near-raw, so this rollup has deliberately short retention (<see cref="IntervalRetentionInterval"/>).
    /// Nothing reads it, so it only has to outlive raw for the arming gate and its consumers' refresh windows
    /// (<see cref="HourlyRefreshStartOffset"/>, <see cref="DailyRefreshStartOffset"/>).</para>
    /// <para><c>create_group_indexes = false</c> (#3597): nothing reads this relation by a group column. Its consumers
    /// (<see cref="CreateQueryStoreStatsCorrectedHourlySql"/>, <see cref="CreateQueryStoreStatsCorrectedDailySql"/>,
    /// <see cref="CreateQueryStoreStatsIntervalDailySql"/>) refresh by <c>bucket</c> range, the probes read <c>min(bucket)</c>, and
    /// retention drops whole chunks, so the default indexes only taxed every DELETE + INSERT refresh (#3597).
    /// <see cref="EnsureIntervalDedupMaterializationIndexesAsync"/> brings an existing store to the same shape, because the option
    /// applies only at CREATE. Scoped to this aggregate: the composer-grain rollups are read by <c>server_id</c> and <c>query_hash</c>
    /// through those indexes.</para>
    /// </summary>
    public const string CreateQueryStoreStatsIntervalHourlySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_store_stats_interval_hourly
WITH (timescaledb.continuous, timescaledb.create_group_indexes = false) AS
SELECT
    server_id,
    server_name,
    database_name,
    module_name,
    query_hash,
    query_id,
    plan_id,
    execution_type_desc,
    replica_role,
    runtime_stats_interval_id,
    first_execution_time,
    time_bucket('1 hour', collection_time) AS bucket,
    last(execution_count, collection_time) AS execution_count,
    last(avg_duration_us, collection_time) AS avg_duration_us,
    last(avg_cpu_time_us, collection_time) AS avg_cpu_time_us,
    last(interval_start_time_utc, collection_time) AS interval_start_time_utc,
    max(max_duration_us) AS max_duration_us,
    max(max_cpu_time_us) AS max_cpu_time_us,
    count(*) AS sample_count
FROM collect.query_store_stats
GROUP BY server_id, server_name, database_name, module_name, query_hash, query_id, plan_id,
         execution_type_desc, replica_role, runtime_stats_interval_id, first_execution_time,
         time_bucket('1 hour', collection_time)
WITH NO DATA";

    /// <summary>
    /// The corrected composer-grain hourly rollup (#1849): <see cref="CreateQueryStoreStatsHourlySql"/>'s column set to the byte,
    /// computed from the deduped L1 instead of raw, so <c>ComposeCaggValueMapper</c> and every composed panel read it unchanged.
    /// <para>The weighted sums are rebuilt from L1's per-interval <c>last()</c> values (<c>avg_* * execution_count</c> is that
    /// interval's total), so the weighted mean composes, never an avg-of-avgs. <c>sample_count</c> carries L1's
    /// <c>sum(sample_count)</c>, the raw snapshots behind the bucket, matching the old view's <c>count(*)</c>.</para>
    /// <para>An identity-width hierarchical CAGG is a leaf: its bucket equals L1's, so nothing can be built on it. That is why
    /// <see cref="CreateQueryStoreStatsCorrectedDailySql"/> reads L1.</para>
    /// </summary>
    public const string CreateQueryStoreStatsCorrectedHourlySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_store_stats_corrected_hourly
WITH (timescaledb.continuous, timescaledb.create_group_indexes = false) AS
SELECT
    server_id,
    server_name,
    database_name,
    module_name,
    query_hash,
    time_bucket('1 hour', bucket) AS bucket,
    sum(execution_count) AS execution_count_sum,
    sum(avg_duration_us::double precision * execution_count) AS duration_us_weighted_sum,
    sum(avg_cpu_time_us::double precision * execution_count) AS cpu_us_weighted_sum,
    max(max_duration_us) AS max_duration_us_max,
    max(max_cpu_time_us) AS max_cpu_time_us_max,
    sum(sample_count) AS sample_count
FROM collect.query_store_stats_interval_hourly
GROUP BY server_id, server_name, database_name, module_name, query_hash, time_bucket('1 hour', bucket)
WITH NO DATA";

    /// <summary>The name of the (query_hash, bucket DESC) index on <see cref="QueryStoreStatsCorrectedHourlyView"/>'s materialization (#7609, V246).</summary>
    public const string QueryStoreCorrectedHourlyHashIndexName = "ix_qs_corrected_hourly_hash_bucket";

    /// <summary>The name of the covering (server_id, bucket DESC) index on <see cref="QueryStoreStatsCorrectedHourlyView"/>'s materialization (#9215, V291).</summary>
    public const string QueryStoreCorrectedHourlyServerCoveringIndexName = "ix_qs_corrected_hourly_server_bucket";

    /// <summary>The columns the rollup arm of <see cref="QueryStoreTrendRouting.BuildRollupTrendSql"/> reads besides the server and the bucket.</summary>
    private const string QueryStoreTrendIncludeColumns = "database_name, execution_count_sum, duration_us_weighted_sum";

    /// <summary>The name of the covering (query_hash, bucket DESC) index on <see cref="QueryStatsIntervalHourlyView"/>'s materialization (#9149, V284).</summary>
    public const string QueryStatsIntervalHourlyHashCoveringIndexName = "ix_query_stats_interval_hourly_hash_cov";

    /// <summary>The name of the covering (query_hash, bucket DESC) index on <see cref="QueryStatsHourlyView"/>'s materialization (#9149, V284).</summary>
    public const string QueryStatsHourlyHashCoveringIndexName = "ix_query_stats_hourly_hash_cov";

    /// <summary>The name of the covering (query_hash, bucket DESC) index on <see cref="QueryStatsIoHourlyView"/>'s materialization (#10226, V331). The procedure io hourly has no
    /// query_hash column and no hash-filtered read, so it has no such index.</summary>
    public const string QueryStatsIoHourlyHashCoveringIndexName = "ix_query_stats_io_hourly_hash_cov";

    /// <summary>The columns <c>get_query_fleet_summary</c>'s plan cache arms read besides the hash and the bucket: the pair's keys and the three sums.</summary>
    private const string PlanCacheFleetSummaryIncludeColumns = "server_id, database_name, execution_count_sum, worker_time_sum, elapsed_time_sum";

    /// <summary>The columns the Query Store arm of <c>get_query_fleet_summary</c> reads besides the hash and the bucket.</summary>
    private const string QueryStoreFleetSummaryIncludeColumns = "server_id, database_name, execution_count_sum, cpu_us_weighted_sum, duration_us_weighted_sum";

    /// <summary>
    /// #9149 (V284): one <c>DO</c> block that gives <paramref name="view"/>'s materialization the covering index
    /// <c>(query_hash, bucket DESC) INCLUDE (<paramref name="includeColumns"/>)</c> under <paramref name="indexName"/>. The fleet
    /// summary filters on the hash alone across every server, so a plain index costs one heap page per matching hourly row. When the
    /// covering index is there (more attributes than key attributes, found by name) the block is a catalog read with no lock. With no
    /// index of that name it builds the covering one. With a narrow one of that name (V246's) it builds the covering one under a
    /// temporary name, drops the narrow one and renames, so readers keep an index and the DROP's exclusive lock lasts only to the
    /// commit. Builds go against the aggregate's view, which TimescaleDB routes to the materialization, so the database owner needs no
    /// privilege on <c>_timescaledb_internal</c> (#9691). A store without TimescaleDB or the view returns before touching anything.
    /// <paramref name="keyColumns"/> defaults to the hash and bucket, and #11206 passes a key that leads with the server.
    /// </summary>
    private static string FleetSummaryCoveringIndexBlock(string view, string indexName, string includeColumns, string keyColumns = "query_hash, bucket DESC") => $@"
DO $$
DECLARE
    v_mat_oid regclass;
    v_old regclass;
    v_new regclass;
BEGIN
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NULL THEN
        RETURN;
    END IF;

    EXECUTE 'SELECT format(''%I.%I'', materialization_hypertable_schema, materialization_hypertable_name)::regclass
             FROM timescaledb_information.continuous_aggregates
             WHERE view_schema = ''collect'' AND view_name = ''{view}'''
    INTO v_mat_oid;

    IF v_mat_oid IS NULL THEN
        RETURN;
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        WHERE i.indrelid = v_mat_oid
        AND   c.relname = '{indexName}'
        AND   i.indnatts > i.indnkeyatts
    ) THEN
        RETURN;
    END IF;

    SELECT i.indexrelid::regclass INTO v_old
    FROM pg_index i
    JOIN pg_class c ON c.oid = i.indexrelid
    WHERE i.indrelid = v_mat_oid AND c.relname = '{indexName}';

    IF v_old IS NULL THEN
        EXECUTE format('CREATE INDEX IF NOT EXISTS {indexName} ON %I.%I ({keyColumns}) INCLUDE ({includeColumns})', 'collect', '{view}');
        RETURN;
    END IF;

    EXECUTE format('CREATE INDEX IF NOT EXISTS {indexName}_new ON %I.%I ({keyColumns}) INCLUDE ({includeColumns})', 'collect', '{view}');
    EXECUTE format('DROP INDEX %s', v_old);

    SELECT i.indexrelid::regclass INTO v_new
    FROM pg_index i
    JOIN pg_class c ON c.oid = i.indexrelid
    WHERE i.indrelid = v_mat_oid AND c.relname = '{indexName}_new';

    IF v_new IS NOT NULL THEN
        EXECUTE format('ALTER INDEX %s RENAME TO {indexName}', v_new);
    END IF;
END $$;";

    /// <summary>The name of the covering (query_hash, bucket DESC) index on <see cref="QueryStoreStatsCorrectedDailyView"/>'s materialization (#9223, V292).</summary>
    public const string QueryStoreCorrectedDailyHashIndexName = "ix_qs_corrected_daily_hash_bucket";

    /// <summary>The name of the covering (server_id, query_hash, bucket DESC) index on <see cref="QueryStatsIoHourlyView"/>'s materialization (#11206).
    /// <see cref="QueryStatsIoHourlyHashCoveringIndexName"/> stays: it serves the fleet summary, which filters on the hash alone.</summary>
    public const string QueryStatsIoHourlyHashBucketCoveringIndexName = "ix_query_stats_io_hourly_hash_bucket_cov";

    /// <summary><see cref="QueryStatsIoHourlyHashBucketCoveringIndexName"/>'s twin on <see cref="QueryStatsIoDailyView"/>'s materialization (#11206).</summary>
    public const string QueryStatsIoDailyHashBucketCoveringIndexName = "ix_query_stats_io_daily_hash_bucket_cov";

    /// <summary>The key of the io rollups' plan_risk rank index (#11206): one server, then each hash's rows newest first.</summary>
    private const string IoHashBucketKeyColumns = "server_id, query_hash, bucket DESC";

    /// <summary>The columns the plan_risk rank reads besides the key (#11206): the database and the CPU sum it ranks on.</summary>
    private const string IoHashBucketIncludeColumns = "database_name, worker_time_sum";

    /// <summary>
    /// The corrected composer-grain daily rollup (#1849): the columns of <see cref="CreateQueryStoreStatsCorrectedHourlySql"/> at a
    /// 1-day bucket, sourced from L1 directly.
    /// <para>A sibling of the corrected hourly, not its child: an identity-width hierarchical CAGG is a leaf and a daily built on it is
    /// rejected. Reading L1 also keeps the daily one hop from the dedup, so it does not inherit the hourly's straddle residual. Kept
    /// indefinitely (no retention policy), like the other dailies.</para>
    /// </summary>
    public const string CreateQueryStoreStatsCorrectedDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_store_stats_corrected_daily
WITH (timescaledb.continuous, timescaledb.create_group_indexes = false) AS
SELECT
    server_id,
    server_name,
    database_name,
    module_name,
    query_hash,
    time_bucket('1 day', bucket) AS bucket,
    sum(execution_count) AS execution_count_sum,
    sum(avg_duration_us::double precision * execution_count) AS duration_us_weighted_sum,
    sum(avg_cpu_time_us::double precision * execution_count) AS cpu_us_weighted_sum,
    max(max_duration_us) AS max_duration_us_max,
    max(max_cpu_time_us) AS max_cpu_time_us_max,
    sum(sample_count) AS sample_count
FROM collect.query_store_stats_interval_hourly
GROUP BY server_id, server_name, database_name, module_name, query_hash, time_bucket('1 day', bucket)
WITH NO DATA";

    /// <summary>
    /// L2 of the corrected Query Store rollups (#1869): L1 re-deduped at the day grain, one row per interval identity per day
    /// projecting that interval's last snapshot of the day.
    /// <para>L1 keys on the collection hour, so an interval collected across an hour boundary leaves two cumulative rows and
    /// <see cref="CreateQueryStoreStatsCorrectedDailySql"/>'s <c>sum</c> counts it twice. <c>last(execution_count, bucket)</c> over the
    /// day collapses them first.</para>
    /// <para>Legal only because it widens: a hierarchical CAGG whose bucket equals its parent's is a leaf, so L2 could not exist at 1
    /// hour. The <c>1h -> 1d -> 1d</c> chain is accepted by TimescaleDB with its refresh and retention policies.</para>
    /// <para>An interval whose snapshots straddle midnight still produces two rows and is counted twice: <c>QueryStoreCollector</c>
    /// fetches an interval while its <c>last_execution_time</c> advances, so a 60-minute interval crosses an hour boundary almost
    /// always but a day boundary about once per 24 intervals. Pinned by a live test, and a fifth near-raw level is #1879.</para>
    /// <para>Keyed on interval identity, so near-raw cardinality, but the smaller of the two at a day bucket, with a short horizon too
    /// (<see cref="IntervalDailyRetentionInterval"/>).</para>
    /// </summary>
    public const string CreateQueryStoreStatsIntervalDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_store_stats_interval_daily
WITH (timescaledb.continuous, timescaledb.create_group_indexes = false) AS
SELECT
    server_id,
    server_name,
    database_name,
    module_name,
    query_hash,
    query_id,
    plan_id,
    execution_type_desc,
    replica_role,
    runtime_stats_interval_id,
    first_execution_time,
    time_bucket('1 day', bucket) AS bucket,
    last(execution_count, bucket) AS execution_count,
    last(avg_duration_us, bucket) AS avg_duration_us,
    last(avg_cpu_time_us, bucket) AS avg_cpu_time_us,
    last(interval_start_time_utc, bucket) AS interval_start_time_utc,
    max(max_duration_us) AS max_duration_us,
    max(max_cpu_time_us) AS max_cpu_time_us,
    sum(sample_count) AS sample_count
FROM collect.query_store_stats_interval_hourly
GROUP BY server_id, server_name, database_name, module_name, query_hash, query_id, plan_id,
         execution_type_desc, replica_role, runtime_stats_interval_id, first_execution_time,
         time_bucket('1 day', bucket)
WITH NO DATA";

    /// <summary>
    /// The composer-grain daily rollup from the day-grain dedup (#1869): <see cref="CreateQueryStoreStatsCorrectedDailySql"/>'s column
    /// set to the byte, sourced from L2 so an hour-straddling interval is counted once. <c>ComposeCaggValueMapper</c> and every composed
    /// panel read it unchanged. <c>sample_count</c> still carries the raw snapshots behind the bucket.
    /// <para>An identity-width hierarchical CAGG is a leaf, fine at the end of the chain (not at L2). Kept indefinitely (no retention
    /// policy), like every other daily.</para>
    /// </summary>
    public const string CreateQueryStoreStatsDayGrainDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_store_stats_daygrain_daily
WITH (timescaledb.continuous, timescaledb.create_group_indexes = false) AS
SELECT
    server_id,
    server_name,
    database_name,
    module_name,
    query_hash,
    time_bucket('1 day', bucket) AS bucket,
    sum(execution_count) AS execution_count_sum,
    sum(avg_duration_us::double precision * execution_count) AS duration_us_weighted_sum,
    sum(avg_cpu_time_us::double precision * execution_count) AS cpu_us_weighted_sum,
    max(max_duration_us) AS max_duration_us_max,
    max(max_cpu_time_us) AS max_cpu_time_us_max,
    sum(sample_count) AS sample_count
FROM collect.query_store_stats_interval_daily
GROUP BY server_id, server_name, database_name, module_name, query_hash, time_bucket('1 day', bucket)
WITH NO DATA";

    /* ─────────────── continuous-aggregate compression (#3581) ─────────────── */

    /// <summary>The INTERVAL literal of <see cref="HourlyAggregateCompressAfterSpan"/> — rendered from the span
    /// rather than kept as a second constant, so the statement and the arithmetic cannot disagree.</summary>
    public static string HourlyAggregateCompressAfter => WholeDaysInterval(HourlyAggregateCompressAfterSpan);

    /// <summary>The INTERVAL literal of <see cref="DailyAggregateCompressAfterSpan"/>.</summary>
    public static string DailyAggregateCompressAfter => WholeDaysInterval(DailyAggregateCompressAfterSpan);

    /// <summary>
    /// Renders a whole-day span as the interval literal the policy statements interpolate, and refuses anything else: a
    /// <c>compress_after</c> that is not whole days means one of its two inputs changed shape.
    /// </summary>
    internal static string WholeDaysInterval(TimeSpan span)
    {
        if (span <= TimeSpan.Zero || span.Ticks % TimeSpan.TicksPerDay != 0)
        {
            throw new ArgumentOutOfRangeException(nameof(span), span, "an aggregate compress_after must be a positive whole number of days");
        }

        return $"{((long)span.TotalDays).ToString(CultureInfo.InvariantCulture)} days";
    }

    /// <summary>
    /// The aggregate compression policies' cadence: once a day, not <see cref="CompressScheduleInterval"/>'s hour.
    ///
    /// <para>The raw hypertables tick hourly because their newest closed chunk waited up to half a day for a tick (#1778). An aggregate
    /// chunk becomes eligible once, at a UTC midnight, a whole <see cref="AggregateCompressMarginSpan"/> after its refresh last touched
    /// it, so a daily run is as good. An hourly cadence would put twenty more jobs on the hourly phase grid, which
    /// <see cref="AggregateCompressionBandMinute"/> exists to avoid.</para>
    /// </summary>
    public const string AggregateCompressionScheduleInterval = "1 day";

    /// <summary>
    /// The <c>segmentby</c> column for every aggregate, the same <c>server_id</c> as the raw hypertables
    /// (<see cref="EnableCompressionSql(string)"/>). Every read filters <c>server_id</c> first (the viewer's trend reads are
    /// <c>WHERE server_id = $1 AND bucket BETWEEN</c>), so a compressed read touches only its server's segment. Measured on
    /// <see cref="QueryStoreStatsCorrectedHourlyView"/>'s trend read: 15,179 shared buffers before compression and 3,522 after for a
    /// 30-day window.
    ///
    /// <para>Every registered aggregate groups by it, asserted per definition from the shipped CREATE text through
    /// <see cref="RefreshGroupingTermsFor"/>.</para>
    /// </summary>
    public const string AggregateCompressionSegmentBy = "server_id";

    /// <summary>
    /// Is <paramref name="view"/> one of the continuous aggregates whose compression this product owns? Accepts a bare or
    /// <c>collect.</c>-qualified name, like <see cref="TryCompressionPhaseMinutesFor"/>.
    ///
    /// <para><see cref="ConvergeCompressionScheduleAsync(NpgsqlConnection, ILogger, CancellationToken)"/> excludes on this predicate.
    /// An aggregate's compression job reports its USER VIEW as the hypertable (measured on 2.28.1, as
    /// <see cref="ContinuousAggregateRefreshStateSql"/> documents), so it lands in the raw converge's unscoped
    /// <c>proc_name LIKE '%compression%'</c> read, where a cadence other than <see cref="CompressScheduleInterval"/> is the staleness
    /// test (#1778). Without the exclusion every once-a-day job would be retuned to hourly and land on the hourly phase grid (#3581).</para>
    /// </summary>
    public static bool IsAggregateCompressionTarget(string? view)
    {
        if (string.IsNullOrEmpty(view))
        {
            return false;
        }

        var dot = view.LastIndexOf('.');
        var bare = dot >= 0 ? view[(dot + 1)..] : view;

        foreach (var target in AggregateCompressionTargets)
        {
            if (string.Equals(target.View, bare, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Looks up a registered aggregate by view name. Throws for an unregistered one, like <see cref="RefreshPhaseMinutesFor(string)"/>,
    /// since a defaulted tier would give the aggregate a <c>compress_after</c> nobody derived.
    /// </summary>
    private static (string CreateSql, string View, bool Hourly) AggregateCompressionTargetFor(string view)
    {
        foreach (var target in AggregateCompressionTargets)
        {
            if (string.Equals(target.View, view, StringComparison.Ordinal))
            {
                return target;
            }
        }

        throw new ArgumentOutOfRangeException(
            nameof(view),
            view,
            "not a registered continuous aggregate — it is in none of HourlyAggregates, DailyAggregates or BaselineAggregates, so it has no compression tier");
    }

    /// <summary>Which <c>compress_after</c> <paramref name="view"/> takes, by its refresh tier: the hourly one for every hourly-refreshed
    /// aggregate (including the baselines), the daily one for the daily tier. A daily-parented daily's refresh window is a bucket wider
    /// (#6070), so its <c>compress_after</c> is a bucket longer.
    ///
    /// <para><see cref="QueryStatsIoHourlyView"/> is held to the daily window (#8570): <see cref="QueryStatsIoDailyView"/> re-reads it
    /// for its whole <see cref="DailyRefreshStartSpan"/> and the fleet summary's plan-cache mid route reads the same days (#10226).
    /// At the hourly tier's window those reads decompress whole chunks. Only this view moves.</para></summary>
    public static TimeSpan AggregateCompressAfterSpanFor(string view)
        => string.Equals(view, QueryStatsIoHourlyView, StringComparison.Ordinal)
            ? DailyAggregateCompressAfterSpan
            : AggregateCompressionTargetFor(view).Hourly
                ? HourlyAggregateCompressAfterSpan
                : DailyRefreshStartSpanFor(view) + AggregateCompressMarginSpan;

    /// <summary>The INTERVAL literal of <see cref="AggregateCompressAfterSpanFor"/>.</summary>
    public static string AggregateCompressAfterFor(string view)
        => WholeDaysInterval(AggregateCompressAfterSpanFor(view));

    /// <summary>
    /// The bucket column of one aggregate, the alias its CREATE gives <c>time_bucket(...)</c>, recovered from the shipped text because
    /// it is the materialization hypertable's time dimension and so the <c>orderby</c> compression needs.
    ///
    /// <para>Parsed at parenthesis depth, not by a regex over <c>AS bucket</c>. Every shipped definition aliases it <c>bucket</c> and a
    /// test asserts that per definition, so the assertion is about the registry and not about this method agreeing with itself.</para>
    /// </summary>
    internal static string AggregateBucketColumnFor(string createSql)
    {
        if (createSql is null)
        {
            throw new ArgumentNullException(nameof(createSql));
        }

        const string TimeBucket = "time_bucket(";
        var start = createSql.IndexOf(TimeBucket, StringComparison.OrdinalIgnoreCase);
        if (start < 0)
        {
            throw new ArgumentException("the CREATE has no time_bucket(...) projection, so its bucket column cannot be recovered", nameof(createSql));
        }

        var depth = 0;
        var index = start + TimeBucket.Length - 1;
        for (; index < createSql.Length; index++)
        {
            if (createSql[index] == '(')
            {
                depth++;
            }
            else if (createSql[index] == ')' && --depth == 0)
            {
                break;
            }
        }

        var rest = createSql[(index + 1)..].TrimStart();
        if (!rest.StartsWith("AS ", StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException("the CREATE's time_bucket(...) projection carries no alias, so its bucket column cannot be recovered", nameof(createSql));
        }

        var alias = rest[3..].TrimStart();
        var end = 0;
        while (end < alias.Length && (char.IsLetterOrDigit(alias[end]) || alias[end] == '_'))
        {
            end++;
        }

        if (end == 0)
        {
            throw new ArgumentException("the CREATE's time_bucket(...) alias is empty", nameof(createSql));
        }

        return alias[..end];
    }

    /// <summary>
    /// The daily band's minute (#3581): the last minute of the heaviest refresh's window, derived as a method so the next reader can
    /// re-derive it.
    ///
    /// <para><see cref="RefreshPhaseMinutesFor(string)"/> tiles the hour with three bands: light refreshes on <c>:00</c> through
    /// <c>:11</c>, the heaviest refresh at <see cref="HeaviestRefreshStartMinute"/>, and the raw compression band from
    /// <see cref="CompressionPhaseMinutes"/> to the end of the hour. The tail of the heaviest refresh's window carries no START. A
    /// once-a-day job takes that tail's last minute, which gives 1,200 s after the heaviest refresh starts against the first minute past
    /// <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> at 900 s against an 896 s ceiling. A test asserts the minute is past the
    /// ceiling, so a grown ceiling goes red. It is derived from geometry (start plus width), so re-taking the ceiling (#3182, #3188)
    /// moves no job.</para>
    ///
    /// <para>Neighbors: the next minute starts the raw compression policies. They lock raw chunks and this family locks materialization
    /// chunks, so they cannot queue on each other. <c>compress_chunk</c> on 2.28.1 holds <c>AccessShareLock</c> on the materialization
    /// hypertable and escalates only on the chunk it rewrites, while the refresh writes the newest chunk, which
    /// <see cref="AggregateCompressMarginSpan"/> keeps out of the eligible set. A run can hold up only a reader of the chunk being swapped.</para>
    ///
    /// <para>Not #3174's compression band: its width derives from <see cref="HypertableCount"/> over
    /// <see cref="CompressionPhaseMaxPerMinute"/> and comes out of <see cref="HeaviestRefreshWindowMinutes"/>. Twenty more members would
    /// shrink the window to 840 s against the 896 s ceiling, the envelope TimescaleSupportTests holds red (#3185).</para>
    ///
    /// <para>:35 is also the minute monitoring reads run (#3781), so a 7-day scan at <c>:35:00</c> can race one aggregate's compression
    /// start. The loser is a retried read (#3851), and moving the minute would put a daily rewrite back into the heaviest refresh's tail.
    /// Reopen it on more than two losing hours in a day after the staged first lifts end, or any alert-read kill attributed to an
    /// aggregate-compression run.</para>
    /// </summary>
    public static int AggregateCompressionBandMinute =>
        HeaviestRefreshStartMinute + HeaviestRefreshWindowMinutes - 1;

    /// <summary>
    /// The hour of the day (UTC) the first registered aggregate compresses at, with each later one the next hour
    /// (<see cref="AggregateCompressionBandHourFor"/>).
    ///
    /// <para>It is the hour AFTER the one carrying the raw tier's shared daily rewrite. <see cref="CompressAfterDays"/> is 1 day on every
    /// table (#4211) and TimescaleDB epoch-aligns every chunk width, so every raw table's newest closed chunk becomes eligible at the same
    /// UTC midnight, and the <c>00:</c> hour's compression band is shared by every raw table (#3112: <c>query_store_stats</c> ran 552 s).
    /// The aggregates' chunks become eligible at that midnight too, so the next hour is the earliest that sees the new eligibility and
    /// is clear of that rewrite.</para>
    /// </summary>
    public const int AggregateCompressionBandFirstHour = 1;

    /// <summary>The hours in a day, named so the band's fit is an identity against the cadence it tiles rather
    /// than a literal 24.</summary>
    public static int HoursInDailyCadence => (int)AggregateCompressionScheduleSpan.TotalHours;

    /// <summary>
    /// Which hour of the day (UTC) <paramref name="view"/>'s compression policy runs at: one aggregate per hour, in
    /// <see cref="AggregateCompressionTargets"/> order from <see cref="AggregateCompressionBandFirstHour"/>.
    ///
    /// <para>An hour apart because distinct STARTS do not prevent overlap (#3185): a run longer than a minutes-wide step overlaps its
    /// successor, and a day's chunk of the largest aggregate runs about as long as the raw table's 552 s (#3112). The hour has only six
    /// minutes past every refresh ceiling and off the hourly grid (<see cref="AggregateCompressionBandMinute"/>). One per hour makes "no two
    /// aggregates decompress and recompress at once" hold by construction, since a run would have to exceed an hour to meet the next
    /// (the stuck-job check, <see cref="StuckRunningBound"/>, is 48 hours). At most one of these jobs runs at a time, so the <c>+ 2</c>
    /// over <see cref="HypertableCount"/> in the background-worker headroom stands.</para>
    ///
    /// <para>Keyed on the VIEW's registry position, never on a job id or a store measurement, for the reason
    /// <see cref="HourlyRefreshPhaseOrder"/> gives: the same configuration reproduces on every store. First runs are staged by measured
    /// size (<see cref="StageAggregateCompressionNights"/>).</para>
    ///
    /// <para>Throws for an unregistered view (see <see cref="RefreshPhaseMinutesFor(string)"/>) and for a registry too long for the
    /// day: a twenty-fourth member would land on the midnight hour <see cref="AggregateCompressionBandFirstHour"/> avoids. The ensure
    /// builds each statement inside its per-aggregate try, so a throw costs one aggregate and names it.</para>
    /// </summary>
    public static int AggregateCompressionBandHourFor(string view)
    {
        for (var index = 0; index < AggregateCompressionTargets.Count; index++)
        {
            if (!string.Equals(AggregateCompressionTargets[index].View, view, StringComparison.Ordinal))
            {
                continue;
            }

            var hour = AggregateCompressionBandFirstHour + index;
            if (hour >= HoursInDailyCadence)
            {
                throw new InvalidOperationException(
                    $"the aggregate compression band has {AggregateCompressionTargets.Count} members from hour {AggregateCompressionBandFirstHour}, which runs past the day — {view} would land on hour {hour}. Re-derive the band (two per hour, or a second minute) rather than wrapping onto the midnight hour");
            }

            return hour;
        }

        throw new ArgumentOutOfRangeException(
            nameof(view),
            view,
            "not a registered continuous aggregate — register it in HourlyAggregates, DailyAggregates or BaselineAggregates before giving it a compression policy");
    }

    /// <summary>
    /// One aggregate's compression enablement: the same <c>server_id</c> segmentation as the raw tier, ordered as
    /// <see cref="AggregateCompressionOrderByFor(string)"/> gives.
    ///
    /// <para><c>ALTER MATERIALIZED VIEW</c>, not <c>ALTER TABLE</c> on the materialization: TimescaleDB resolves the settings onto the
    /// materialization hypertable. The statement is idempotent (on a compressed view it restates the settings with a NOTICE, measured on
    /// 2.28.1), and the ensure still gates it on <c>continuous_aggregates.compression_enabled</c> so a settled store runs no ALTER. Same
    /// pre-2.18 vocabulary as <see cref="EnableCompressionSql(string)"/>.</para>
    /// </summary>
    public static string EnableAggregateCompressionSql(string view) =>
        $"ALTER MATERIALIZED VIEW collect.{view} SET (timescaledb.compress, timescaledb.compress_segmentby = '{AggregateCompressionSegmentBy}', timescaledb.compress_orderby = '{AggregateCompressionOrderByFor(view)}')";

    /// <summary>
    /// One aggregate's compression order: its own bucket column descending, the read order of every trend query, except
    /// <see cref="QueryStoreStatsCorrectedHourlyView"/>, <see cref="QueryStoreStatsCorrectedDailyView"/>, the two plan cache dailies
    /// and <see cref="QueryStatsIoDailyView"/>, which order by <c>query_hash</c> first (#8570, #9284, #10007, #10226).
    ///
    /// <para>The Query Store reads behind the fleet summary and top list aggregate one query across days. Ordered by hash, that query's
    /// hours share a compressed batch and the <c>query_hash</c> batch metadata skips the rest: 19,751 buffers to 4,956 on a seven-day
    /// rig store, against 47 to 139 buffers for a one-hour server-wide trend read. The daily views serve the fleet summary's
    /// <c>mid</c> arm (one hash over compressed daily chunks) and the plan cache statement's <c>mid</c> arm. In bucket order a chunk
    /// with no bloom filter decompresses a batch of other hashes for every row it keeps. Stores compressed before an order existed are
    /// moved by V279 and V294 and <see cref="PlanCacheDailyCompressionOrder"/>. <see cref="QueryStatsIoDailyView"/> is created with
    /// this order, so no rung moves it.</para>
    /// </summary>
    public static string AggregateCompressionOrderByFor(string view)
    {
        var bucket = AggregateBucketColumnFor(AggregateCompressionTargetFor(view).CreateSql);
        return string.Equals(view, QueryStoreStatsCorrectedHourlyView, StringComparison.Ordinal)
            || string.Equals(view, QueryStoreStatsCorrectedDailyView, StringComparison.Ordinal)
            || string.Equals(view, QueryStatsIntervalDailyView, StringComparison.Ordinal)
            || string.Equals(view, QueryStatsDailyView, StringComparison.Ordinal)
            || string.Equals(view, QueryStatsIoDailyView, StringComparison.Ordinal)
            ? $"query_hash, {bucket} DESC"
            : $"{bucket} DESC";
    }

    /// <summary>
    /// The <c>initial_start</c> expression for an aggregate compression job: <paramref name="nightOffset"/> UTC midnights after the NEXT
    /// one, at <paramref name="hour"/>:<paramref name="minute"/>.
    ///
    /// <para>Anchored to the next UTC midnight so night <c>k</c> is the same calendar day for every aggregate, which keeps "one aggregate
    /// per night, largest first" (<see cref="StageAggregateCompressionNights"/>) consecutive. Always in the future, so the statement does
    /// not depend on TimescaleDB's handling of a past anchor. Computed in UTC and cast back, as <see cref="AddContinuousAggregatePolicySql"/>
    /// explains: a bare <c>date_trunc('day', now())</c> truncates in the SESSION time zone.</para>
    /// </summary>
    public static string AggregateCompressionInitialStartSql(int hour, int minute, int nightOffset)
    {
        if (hour < 0 || hour >= 24 || minute < 0 || minute >= 60 || nightOffset < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(nightOffset), "the band instant must be a valid hour and minute of the day and a non-negative night");
        }

        return "(date_trunc('day', now() AT TIME ZONE 'UTC') + INTERVAL '1 day'"
            + $" + INTERVAL '{nightOffset.ToString(CultureInfo.InvariantCulture)} days'"
            + $" + INTERVAL '{hour.ToString(CultureInfo.InvariantCulture)} hours {minute.ToString(CultureInfo.InvariantCulture)} minutes') AT TIME ZONE 'UTC'";
    }

    /// <summary>
    /// One aggregate's compression policy: its tier's <c>compress_after</c>, the daily cadence, and a fixed schedule
    /// pinned to its band hour, first running <paramref name="nightOffset"/> nights after the next UTC midnight.
    /// <c>if_not_exists</c> returns -1 for a policy the store has, so drift on one is
    /// <see cref="SetAggregateCompressionPolicySql"/>'s job.
    /// </summary>
    public static string AddAggregateCompressionPolicySql(string view, int nightOffset)
        => $"SELECT add_compression_policy('collect.{view}', compress_after => INTERVAL '{AggregateCompressAfterFor(view)}', schedule_interval => INTERVAL '{AggregateCompressionScheduleInterval}', if_not_exists => true, initial_start => {AggregateCompressionInitialStartSql(AggregateCompressionBandHourFor(view), AggregateCompressionBandMinute, nightOffset)})";

    /// <summary>
    /// Every registered aggregate's compression state in one read: whether compression is enabled on the
    /// materialization, and its compression job if any (<c>compress_after</c>, cadence, fixed schedule, UTC hour and minute).
    ///
    /// <para>The job joins on EITHER identity, the view or its materialization, for the reason
    /// <see cref="ContinuousAggregateRefreshStateSql"/> documents. Hour and minute are extracted in UTC so a session
    /// time zone cannot make a pinned job read as stale.</para>
    ///
    /// <para>Sizes and chunk counts are not here (#6648): they cost a read that grows with the chunk count, and only an
    /// aggregate with no policy needs them (<see cref="AggregateCompressionSizeSql"/>).</para>
    ///
    /// <para>Each information view is read once via <c>MATERIALIZED</c> CTEs (#7016): the <c>OR</c> between the two
    /// identities forces a nested loop that would re-evaluate <c>timescaledb_information.jobs</c> per aggregate row.</para>
    /// </summary>
    public static string AggregateCompressionStateSql =>
        $@"
WITH ca AS MATERIALIZED (
    SELECT c.view_schema, c.view_name, c.compression_enabled,
           c.materialization_hypertable_schema, c.materialization_hypertable_name
    FROM timescaledb_information.continuous_aggregates AS c
    WHERE c.view_schema = 'collect'
),
j AS MATERIALIZED (
    SELECT jb.job_id, jb.config, jb.schedule_interval, jb.fixed_schedule, jb.initial_start,
           jb.hypertable_schema, jb.hypertable_name
    FROM timescaledb_information.jobs AS jb
    WHERE jb.proc_name LIKE '%compression%' OR jb.proc_name LIKE '%columnstore%'
)
SELECT
    ca.view_name,
    ca.compression_enabled,
    j.job_id,
    EXTRACT(EPOCH FROM (j.config->>'compress_after')::interval)::bigint AS compress_after_seconds,
    EXTRACT(EPOCH FROM j.schedule_interval)::bigint AS schedule_interval_seconds,
    j.fixed_schedule,
    CASE WHEN j.initial_start IS NULL THEN NULL ELSE EXTRACT(HOUR FROM j.initial_start AT TIME ZONE 'UTC')::int END AS phase_hour,
    CASE WHEN j.initial_start IS NULL THEN NULL ELSE EXTRACT(MINUTE FROM j.initial_start AT TIME ZONE 'UTC')::int END AS phase_minute
FROM ca
LEFT JOIN j
  ON  (j.hypertable_schema = ca.view_schema AND j.hypertable_name = ca.view_name)
   OR (j.hypertable_schema = ca.materialization_hypertable_schema AND j.hypertable_name = ca.materialization_hypertable_name)";

    /// <summary>
    /// Size of each named materialization, and how many of its chunks would compress on a first run under EACH tier's
    /// <c>compress_after</c> (#6648). The caller picks its tier's count, so the read does not restate the registry.
    /// <c>$1</c> is the view names (<c>text[]</c>), only the aggregates without a policy. Columns: view, bytes, eligible
    /// hourly, eligible daily.
    ///
    /// <para>Chunks are keyed by the MATERIALIZATION, the only identity <c>timescaledb_information.chunks</c> knows: a
    /// count keyed by view name reads zero forever, silently (#3582). Sizes include indexes, which compression removes.</para>
    /// </summary>
    public static string AggregateCompressionSizeSql =>
        $@"
WITH wanted AS (
    SELECT ca.view_name, ca.materialization_hypertable_schema AS schema_name, ca.materialization_hypertable_name AS table_name
    FROM timescaledb_information.continuous_aggregates AS ca
    WHERE ca.view_schema = 'collect'
    AND   ca.view_name = ANY($1::text[])
),
eligible AS (
    SELECT
        c.hypertable_schema,
        c.hypertable_name,
        count(*) FILTER (WHERE NOT c.is_compressed AND c.range_end < now() - INTERVAL '{HourlyAggregateCompressAfter}') AS eligible_under_hourly_rule,
        count(*) FILTER (WHERE NOT c.is_compressed AND c.range_end < now() - INTERVAL '{DailyAggregateCompressAfter}') AS eligible_under_daily_rule
    FROM timescaledb_information.chunks AS c
    WHERE EXISTS (SELECT 1 FROM wanted AS w WHERE w.schema_name = c.hypertable_schema AND w.table_name = c.hypertable_name)
    GROUP BY c.hypertable_schema, c.hypertable_name
)
SELECT
    w.view_name,
    hypertable_size(format('%I.%I', w.schema_name, w.table_name)::regclass) AS materialization_bytes,
    COALESCE(e.eligible_under_hourly_rule, 0) AS eligible_under_hourly_rule,
    COALESCE(e.eligible_under_daily_rule, 0) AS eligible_under_daily_rule
FROM wanted AS w
LEFT JOIN eligible AS e
  ON  e.hypertable_schema = w.schema_name
  AND e.hypertable_name = w.table_name";

    /// <summary>
    /// Applies <see cref="AggregateCompressionSizeSql"/> rows to the aggregates about to be staged (#6648). A target on the
    /// hourly window takes <c>EligibleHourly</c>, any other <c>EligibleDaily</c>. A view the rows do not name is returned
    /// as unread, not sized: its 0 bytes would read as "nothing eligible" and put a full backlog on night zero (#3581).
    /// The caller adds no policy for an unread view this pass.
    /// </summary>
    internal static (List<AggregateCompressionState> Sized, List<string> Unread) ApplyAggregateCompressionSizes(
        IReadOnlyList<AggregateCompressionState> needingPolicy,
        IReadOnlyDictionary<string, (long Bytes, long EligibleHourly, long EligibleDaily)> sizes)
    {
        ArgumentNullException.ThrowIfNull(needingPolicy);
        ArgumentNullException.ThrowIfNull(sizes);

        var sized = new List<AggregateCompressionState>(needingPolicy.Count);
        var unread = new List<string>();
        foreach (var state in needingPolicy)
        {
            if (sizes.TryGetValue(state.View, out var size))
            {
                sized.Add(state with
                {
                    MaterializationBytes = size.Bytes,
                    EligibleChunksNow = AggregateCompressAfterSpanFor(state.View) == HourlyAggregateCompressAfterSpan ? size.EligibleHourly : size.EligibleDaily,
                });
            }
            else
            {
                unread.Add(state.View);
            }
        }

        return (sized, unread);
    }

    /// <summary>
    /// Moves one EXISTING aggregate compression policy onto the shipped <c>compress_after</c>, cadence and band
    /// instant. <c>$1</c> the job id (<c>::integer</c>, the #1586 trap), <c>$2</c> the <c>compress_after</c>
    /// text, <c>$3</c> the hour, <c>$4</c> the minute.
    ///
    /// <para><c>add_compression_policy(if_not_exists =&gt; true)</c> returns -1 and changes nothing against an existing
    /// policy (<see cref="AddCompressionPolicySql(string)"/>), so this converges drift (#1937, #1778). <c>config</c> is
    /// updated with <c>jsonb_set</c> so the job's other keys survive. <c>scheduled</c> is not named, so this can neither
    /// arm nor pause. The anchor is re-taken at night zero: a policy created by this build cannot differ before its first
    /// run, so a staged first night is never disturbed.</para>
    /// </summary>
    public static string SetAggregateCompressionPolicySql =>
        $@"SELECT alter_job(
    j.job_id,
    config => jsonb_set(j.config, '{{compress_after}}', to_jsonb($2::text)),
    schedule_interval => INTERVAL '{AggregateCompressionScheduleInterval}',
    fixed_schedule => true,
    initial_start => (date_trunc('day', now() AT TIME ZONE 'UTC') + INTERVAL '1 day' + ($3::int * INTERVAL '1 hour') + ($4::int * INTERVAL '1 minute')) AT TIME ZONE 'UTC')
FROM timescaledb_information.jobs AS j
WHERE j.job_id = $1::integer";

    /// <summary>
    /// One aggregate as the ensure read it: what the store holds for it right now.
    /// </summary>
    public sealed record AggregateCompressionState(
        string View,
        bool CompressionEnabled,
        int? JobId,
        long? CompressAfterSeconds,
        long? ScheduleIntervalSeconds,
        bool FixedSchedule,
        int? PhaseHour,
        int? PhaseMinute,
        long MaterializationBytes,
        long EligibleChunksNow);

    /// <summary>
    /// The staging (#3581): which night each aggregate that needs a compression policy gets its FIRST run, one aggregate
    /// per night, largest first, and every aggregate with nothing to compress on night zero.
    /// Returns <c>(view, nightOffset)</c> in the order the policies should be created.
    ///
    /// <para>A first run compresses every chunk older than <c>compress_after</c>, one chunk per transaction, which is
    /// most of the aggregate (<see cref="AggregateCompressMarginSpan"/>). Later runs find only what aged in since
    /// yesterday. One backlog per night keeps each rewrite to one bounded relation, and the phase grid's runtime watch
    /// (#3044, #3166) sees it before the next begins.</para>
    ///
    /// <para>Largest first, by size read from the store (<see cref="AggregateCompressionSizeSql"/>) because which
    /// aggregate is largest depends on the workload. An aggregate with no chunk past <c>compress_after</c> has no backlog,
    /// so its policy starts on night zero and finds nothing: a fresh store gets every policy at once.</para>
    ///
    /// <para>The nights are written into each policy's <c>initial_start</c>, so the plan shows in
    /// <c>timescaledb_information.jobs</c> and survives a restart with no cursor. A start that created only some policies
    /// stages the rest from night zero on the next start, so two aggregates can share a night, each at its own hour.</para>
    ///
    /// <para>Pure, so the order pins directly. Ties on size break on registry order.</para>
    /// </summary>
    public static IReadOnlyList<(string View, int NightOffset)> StageAggregateCompressionNights(
        IReadOnlyList<AggregateCompressionState> needingPolicy)
    {
        if (needingPolicy is null)
        {
            throw new ArgumentNullException(nameof(needingPolicy));
        }

        var registryIndex = new Dictionary<string, int>(StringComparer.Ordinal);
        for (var index = 0; index < AggregateCompressionTargets.Count; index++)
        {
            registryIndex[AggregateCompressionTargets[index].View] = index;
        }

        var staged = new List<(string View, int NightOffset)>();

        var night = 0;
        foreach (var state in needingPolicy
            .Where(s => s.EligibleChunksNow > 0)
            .OrderByDescending(s => s.MaterializationBytes)
            .ThenBy(s => registryIndex.TryGetValue(s.View, out var at) ? at : int.MaxValue))
        {
            staged.Add((state.View, night++));
        }

        foreach (var state in needingPolicy
            .Where(s => s.EligibleChunksNow <= 0)
            .OrderBy(s => registryIndex.TryGetValue(s.View, out var at) ? at : int.MaxValue))
        {
            staged.Add((state.View, 0));
        }

        return staged;
    }

    /* ─────────────── materialization chunk width (#3620) ─────────────── */

    /// <summary>
    /// The chunk interval every continuous aggregate's materialization hypertable is held at: one raw chunk,
    /// <see cref="ChunkIntervalDays"/>, so raw tables and rollups cannot disagree.
    /// </summary>
    public static TimeSpan MaterializationChunkIntervalSpan => TimeSpan.FromDays(ChunkIntervalDays);

    /// <summary>The interval literal <see cref="SetMaterializationChunkIntervalSql(string)"/> interpolates, rendered
    /// through the same whole-days renderer the compression windows use.</summary>
    public static string MaterializationChunkInterval => WholeDaysInterval(MaterializationChunkIntervalSpan);

    /// <summary>
    /// Every registered aggregate's CURRENT materialization chunk interval, in seconds, keyed by view name.
    /// The join is on the materialization identity, the only name <c>timescaledb_information.dimensions</c> knows.
    /// Seconds so the comparison is an integer equality in C# against <see cref="MaterializationChunkIntervalSpan"/>.
    /// </summary>
    public static string MaterializationChunkIntervalStateSql =>
        @"
SELECT
    ca.view_name,
    EXTRACT(EPOCH FROM d.time_interval)::bigint AS chunk_interval_seconds
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.dimensions AS d
  ON  d.hypertable_schema = ca.materialization_hypertable_schema
  AND d.hypertable_name = ca.materialization_hypertable_name
  AND d.dimension_type = 'Time'
WHERE ca.view_schema = 'collect'";

    /// <summary>
    /// Moves ONE aggregate's materialization hypertable onto <see cref="MaterializationChunkInterval"/>. The
    /// materialization is resolved from the catalog because its name (<c>_timescaledb_internal._materialized_hypertable_N</c>)
    /// is never stable across stores. <c>set_chunk_time_interval</c> affects only chunks created AFTER the call (2.28.1),
    /// and the ensure gates it on the catalog so a settled store issues no statement.
    /// </summary>
    public static string SetMaterializationChunkIntervalSql(string view)
    {
        _ = AggregateCompressionTargetFor(view);
        return $@"SELECT set_chunk_time_interval(
    format('%I.%I', ca.materialization_hypertable_schema, ca.materialization_hypertable_name)::regclass,
    INTERVAL '{MaterializationChunkInterval}')
FROM timescaledb_information.continuous_aggregates AS ca
WHERE ca.view_schema = 'collect' AND ca.view_name = '{view}'";
    }

    /// <summary>
    /// Holds every registered aggregate's materialization at one raw chunk of width (#3620). Idempotent under the
    /// catalog and failure-isolated per aggregate. Returns the number of materializations changed. Runs first in
    /// <see cref="EnsureAggregateCompressionAsync"/>: aggregates exist, then chunk width, then compression.
    ///
    /// <para>TimescaleDB (2.28.1) sizes a first-level aggregate's materialization chunks at TEN TIMES the raw interval at
    /// creation, and a hierarchical aggregate's at its parent materialization's interval at creation. Left alone,
    /// retention over-holds (<c>drop_chunks</c> removes a chunk only once its whole range is past the horizon, so a tier
    /// holds up to ten extra days, #1958) and compression reaches less (a chunk compresses only once its whole range is
    /// past <c>compress_after</c>).</para>
    ///
    /// <para>One raw chunk is the granularity retention and compression both act at, and the unit
    /// <see cref="AggregateCompressMarginSpan"/> is stated in. It leaves the disjointness argument of #3581 intact.</para>
    ///
    /// <para>Convergence is gradual: existing chunks keep their range and age out, and only new chunks are narrow.</para>
    ///
    /// <para>All aggregates, every start: creation builds every aggregate BEFORE this runs, so a fresh store's hierarchical
    /// dailies inherit the wide interval. Setting each directly is correct under either inheritance rule.</para>
    /// </summary>
    public static async Task<int> EnsureMaterializationChunkIntervalAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var currentSeconds = new Dictionary<string, long>(StringComparer.Ordinal);
        try
        {
            using var probe = new NpgsqlCommand(MaterializationChunkIntervalStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var view = reader.GetString(0);
                if (!IsAggregateCompressionTarget(view) || reader.IsDBNull(1))
                {
                    continue;
                }

                currentSeconds[view] = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "TimescaleDB: could not read the continuous aggregates' materialization chunk intervals, so none was changed this start — new materialization chunks keep whatever width the store gives them (ten raw chunks, by default) until the next start reads it: {Message}",
                ex.Message);
            return 0;
        }

        var wantedSeconds = (long)MaterializationChunkIntervalSpan.TotalSeconds;
        var atTarget = 0;
        var changed = 0;
        var absent = new List<string>();

        foreach (var (_, view, _) in AggregateCompressionTargets)
        {
            if (!currentSeconds.TryGetValue(view, out var seconds))
            {
                /* The creation sweep is failure-isolated per aggregate and has already warned about this one. */
                absent.Add(view);
                continue;
            }

            if (seconds == wantedSeconds)
            {
                atTarget++;
                continue;
            }

            try
            {
                using var set = new NpgsqlCommand(SetMaterializationChunkIntervalSql(view), connection) { CommandTimeout = SetupTimeoutSeconds };
                await set.ExecuteNonQueryAsync(cancellationToken);
                atTarget++;
                changed++;

                logger?.LogInformation(
                    "TimescaleDB: continuous aggregate {View}'s materialization now chunks at {Interval} (was {WasDays:0.#} days) — existing chunks keep their range and age out on their own schedule; only chunks created from now on are one raw chunk wide, so its retention tier converges to its designed hold and its compression policy reaches its newest days over the next couple of weeks, not tonight (#3620).",
                    view, MaterializationChunkInterval, seconds / 86400d);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Could not set continuous aggregate {View}'s materialization chunk interval to {Interval} — its new chunks keep the store's default width ({WasDays:0.#} days), so its retention tier keeps over-holding and its compression policy keeps missing its newest chunk, until the next restart retries (often a permission issue: the store login must own the materialization): {Message}",
                    view, MaterializationChunkInterval, seconds / 86400d, ex.Message);
            }
        }

        /* The #1958 shape: the count that matters (how many are at the designed width), what this start did about
           it, and the interval interpolated rather than restated. */
        logger?.LogInformation(
            "TimescaleDB: {AtTarget}/{Total} materializations chunked at {Interval} (one raw chunk, ChunkIntervalDays), {Changed} changed this start, {Absent} aggregate(s) absent: {AbsentViews}",
            atTarget, AggregateCompressionTargets.Count, MaterializationChunkInterval, changed, absent.Count, absent.Count == 0 ? "none" : string.Join(", ", absent));

        return changed;
    }

    /* ─────────────── interval-dedup materialization indexes (#3597) ─────────────── */

    /// <summary>
    /// The per-GROUP-BY-column indexes TimescaleDB's default <c>create_group_indexes</c> built on
    /// <see cref="QueryStoreStatsIntervalHourlyView"/>'s materialization, resolved by SHAPE rather than name: a btree whose
    /// key is exactly one column followed by <c>bucket DESC</c>. The bucket index (<c>(bucket DESC)</c> alone) stays: the
    /// refresh's DELETE, the coverage probe and the children's bucket-range reads use it. The materialization is resolved
    /// from the view name, as in <see cref="SetMaterializationChunkIntervalSql"/>. Hypertable-level indexes only, since
    /// dropping the parent drops every chunk copy. Chunk copies are read only to SIZE a drop, by the naming convention
    /// <c>&lt;chunk&gt;_&lt;parent index&gt;</c> truncated to 63 characters (2.28.1 has no catalog edge). A copy suffixed
    /// after truncation is missed, which understates the logged figure and changes nothing else.
    ///
    /// <para>The relation is resolved BEFORE any index is deparsed (#7016): <c>pg_indexes.indexdef</c> is
    /// <c>pg_get_indexdef()</c>, which could run for every chunk index in the database before the join narrowed it. The
    /// list comes from <c>pg_index</c> by the materialization's <c>indrelid</c>, and chunk copies are sized only for a match.</para>
    /// </summary>
    public static string IntervalDedupMaterializationGroupIndexesSql =>
        $@"
WITH mat AS MATERIALIZED (
    SELECT ca.materialization_hypertable_schema AS schema_name,
           ca.materialization_hypertable_name AS table_name,
           to_regclass(format('%I.%I', ca.materialization_hypertable_schema, ca.materialization_hypertable_name)) AS relid
    FROM timescaledb_information.continuous_aggregates AS ca
    WHERE ca.view_schema = 'collect'
    AND   ca.view_name = '{QueryStoreStatsIntervalHourlyView}'
),
idx AS MATERIALIZED (
    SELECT mat.schema_name,
           mat.table_name,
           ic.relname::text AS index_name,
           pg_get_indexdef(x.indexrelid) AS index_def
    FROM mat
    JOIN pg_index AS x ON x.indrelid = mat.relid
    JOIN pg_class AS ic ON ic.oid = x.indexrelid
)
SELECT
    i.schema_name AS schemaname,
    i.index_name AS indexname,
    i.index_def AS indexdef,
    pg_relation_size(format('%I.%I', i.schema_name, i.index_name)::regclass)
      + COALESCE((SELECT sum(pg_relation_size(format('%I.%I', ci.schemaname, ci.indexname)::regclass))
                  FROM timescaledb_information.chunks AS ch
                  JOIN pg_indexes AS ci
                    ON  ci.schemaname = ch.chunk_schema
                    AND ci.tablename = ch.chunk_name
                    AND ci.indexname = left(ch.chunk_name || '_' || i.index_name, 63)
                  WHERE ch.hypertable_schema = i.schema_name
                  AND   ch.hypertable_name = i.table_name), 0) AS bytes
FROM idx AS i
WHERE i.index_def ~ 'USING btree \([a-z_]+, bucket DESC\)$'
ORDER BY i.index_name";

    /// <summary>
    /// The lock wait the index drops tolerate before giving the start back, as a <c>lock_timeout</c> literal.
    /// <c>DROP INDEX</c> takes <c>AccessExclusiveLock</c>, and the hourly refresh holds <c>RowExclusiveLock</c> on the same
    /// relation for its whole run. A queued exclusive request blocks every later shared request too (the convoy
    /// <see cref="HourlyRefreshStartOffset"/> documents), so the drop gives up after this and the next start retries.
    /// Set with <c>SET LOCAL</c> inside each drop's own transaction.
    /// </summary>
    public const string IntervalDedupIndexDropLockTimeout = "10s";

    /// <summary>
    /// Drops the per-column group indexes <c>CREATE MATERIALIZED VIEW</c> left on
    /// <see cref="QueryStoreStatsIntervalHourlyView"/>'s materialization (#3597), so an existing store matches the
    /// <c>create_group_indexes = false</c> shape of <see cref="CreateQueryStoreStatsIntervalHourlySql"/>. Idempotent under
    /// the catalog and failure-isolated per index. Returns the number of indexes dropped this start.
    ///
    /// <para>A drop rather than a recreate: the create option speaks only at CREATE, and recreating would discard the
    /// materialization the corrected tiers are gated on. <c>DROP INDEX</c> on the parent hypertable is transactional,
    /// propagates to every chunk, and leaves the refresh, <c>compress_chunk</c> and <c>decompress_chunk</c> working on the
    /// bucket index alone. The saving is write amplification per refreshed bucket (figures on
    /// <see cref="CreateQueryStoreStatsIntervalHourlySql"/>), not a measured refresh duration.</para>
    ///
    /// <para>Runs after <see cref="EnsureContinuousAggregatesAsync"/> and before
    /// <see cref="EnsureAggregateCompressionAsync"/>, so compression sees the smaller relation. Under
    /// <see cref="IntervalDedupIndexDropLockTimeout"/> a refresh in flight is yielded to: a Warning, and the next start retries.</para>
    /// </summary>
    public static async Task<int> EnsureIntervalDedupMaterializationIndexesAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var indexes = new List<(string Schema, string Name, string Definition, long Bytes)>();
        try
        {
            using var probe = new NpgsqlCommand(IntervalDedupMaterializationGroupIndexesSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                indexes.Add((
                    reader.GetString(0),
                    reader.GetString(1),
                    reader.GetString(2),
                    reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture)));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "TimescaleDB: could not read {View}'s materialization indexes, so none was dropped this start — its hourly refresh keeps paying twelve index inserts per re-materialized row until the next start reads it (#3597): {Message}",
                QueryStoreStatsIntervalHourlyView, ex.Message);
            return 0;
        }

        if (indexes.Count == 0)
        {
            logger?.LogInformation(
                "TimescaleDB: {View}'s materialization carries no per-column group index — the bucket index alone, the shape its refresh is cheapest in (#3597)",
                QueryStoreStatsIntervalHourlyView);
            return 0;
        }

        var dropped = 0;
        long freed = 0;
        foreach (var (schema, name, definition, bytes) in indexes)
        {
            /* One transaction per index, each with its own lock timeout: a drop that cannot get its lock leaves
               the others untried THIS start rather than half-done, because the convoy argument on the timeout
               constant applies to every one of them equally — if the first is blocked by a refresh, so are the
               rest, and eleven ten-second waits is a startup stalled for two minutes behind a lock it decided
               not to wait for. */
            try
            {
                await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
                using (var timeout = new NpgsqlCommand($"SET LOCAL lock_timeout = '{IntervalDedupIndexDropLockTimeout}'", connection, transaction) { CommandTimeout = SetupTimeoutSeconds })
                {
                    await timeout.ExecuteNonQueryAsync(cancellationToken);
                }

                using (var drop = new NpgsqlCommand($"DROP INDEX IF EXISTS {QuoteIdentifier(schema)}.{QuoteIdentifier(name)}", connection, transaction) { CommandTimeout = SetupTimeoutSeconds })
                {
                    await drop.ExecuteNonQueryAsync(cancellationToken);
                }

                await transaction.CommitAsync(cancellationToken);
                dropped++;
                freed += bytes;
                logger?.LogInformation(
                    "TimescaleDB: dropped {Index} ({SizeMiB:0.#} MiB across the materialization and its chunks) from {View}'s materialization — a per-column group index nothing read, whose maintenance every hourly refresh paid on every re-materialized row (#3597). Definition was: {Definition}",
                    name, bytes / 1048576d, QueryStoreStatsIntervalHourlyView, definition);
            }
            catch (PostgresException ex) when (string.Equals(ex.SqlState, PostgresErrorCodes.LockNotAvailable, StringComparison.Ordinal))
            {
                logger?.LogWarning(
                    "TimescaleDB: {Index} on {View}'s materialization could not be dropped within {Timeout} — its hourly refresh is holding the relation, and waiting would queue every reader behind this drop; the remaining {Remaining} group index(es) are left for the next start rather than each waiting its own turn (#3597).",
                    name, QueryStoreStatsIntervalHourlyView, IntervalDedupIndexDropLockTimeout, indexes.Count - dropped);
                break;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "TimescaleDB: could not drop {Index} from {View}'s materialization — its refresh keeps maintaining it until the next restart retries (often a permission issue: the store login must own the materialization) (#3597): {Message}",
                    name, QueryStoreStatsIntervalHourlyView, ex.Message);
            }
        }

        logger?.LogInformation(
            "TimescaleDB: {Dropped}/{Found} per-column group index(es) dropped from {View}'s materialization this start, {FreedMiB:0.#} MiB released; {Remaining} remain (#3597)",
            dropped, indexes.Count, QueryStoreStatsIntervalHourlyView, freed / 1048576d, indexes.Count - dropped);

        return dropped;
    }

    /// <summary>Double-quotes one SQL identifier, doubling any embedded quote — the catalog names the
    /// drops above interpolate are TimescaleDB's own, but a name is a name and gets quoted.</summary>
    private static string QuoteIdentifier(string identifier)
        => "\"" + identifier.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";

    /// <summary>
    /// Reads <see cref="AggregateCompressionSizeSql"/> for the named views (#6648): the materialization's bytes and the chunk
    /// counts under each tier's rule, keyed by view. A view the store no longer has is absent from the result.
    /// </summary>
    internal static async Task<Dictionary<string, (long Bytes, long EligibleHourly, long EligibleDaily)>> ReadAggregateCompressionSizesAsync(
        NpgsqlConnection connection, string[] views, CancellationToken cancellationToken)
    {
        var sized = new Dictionary<string, (long, long, long)>(StringComparer.Ordinal);
        using var command = new NpgsqlCommand(AggregateCompressionSizeSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        command.Parameters.AddWithValue(views);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            sized[reader.GetString(0)] = (
                reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture),
                Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture),
                Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture));
        }

        return sized;
    }

    /// <summary>
    /// Puts every continuous aggregate this product owns on the compression ladder (#3581): enables columnar
    /// compression on each materialization, attaches a once-a-day compression policy on the daily band, stages
    /// the first runs one aggregate per night largest first, and converges any policy on different values.
    /// Idempotent under the catalog and failure-isolated per aggregate, the <see cref="EnsureRetentionPoliciesAsync"/>
    /// shape. Returns the number of aggregates with a compression policy in place afterwards.
    ///
    /// <para>A startup ensure, not a schema rung: <c>ALTER MATERIALIZED VIEW ... SET (timescaledb.compress ...)</c> is
    /// idempotent under a catalog check and <c>add_compression_policy</c> has <c>if_not_exists</c>, so it re-converges
    /// each start and contends for nothing on the migration ladder.</para>
    ///
    /// <para>Ordering: MUST run AFTER <see cref="EnsureContinuousAggregatesAsync"/>. It sets the chunk width
    /// (<see cref="EnsureMaterializationChunkIntervalAsync"/>) first, and the ALTER precedes
    /// <c>add_compression_policy</c> inside each aggregate's own try, so a failed ALTER never attaches a policy to an
    /// uncompressible relation.</para>
    ///
    /// <para>Chunk width: the separation argument on <see cref="AggregateCompressMarginSpan"/> holds at any width, but
    /// the shape of the work does not. Narrowing the width FIRST (#3620) makes every chunk the policies see a day wide.
    /// Existing 10-day chunks keep their range until they age out.</para>
    ///
    /// <para>Concurrency: a compression run holds <c>AccessShareLock</c> on the materialization and escalates only on
    /// the chunk it rewrites (<see cref="AggregateCompressionBandMinute"/>), so it cannot block the aggregate's own
    /// refresh. The daily refreshes and the nightly purge (<c>DarlingWorker</c>'s <c>_nextPurgeUtc</c>) run at instants no
    /// fixed band can avoid, and neither is a lock hazard: the purge is chunk drops and the refreshes only read.</para>
    ///
    /// <para><see cref="ConvergeCompressionScheduleAsync(NpgsqlConnection, ILogger, CancellationToken)"/> skips every
    /// <see cref="IsAggregateCompressionTarget"/> job, because its cadence test would retune this family to the hourly
    /// tick. The stuck-job check (#1581, #3575) covers these jobs with a <see cref="StuckRunningBound"/>.</para>
    ///
    /// <para>The summary line names every aggregate and its window (#1958), so it can be cross-checked against
    /// <c>timescaledb_information.jobs</c>.</para>
    /// </summary>
    public static async Task<int> EnsureAggregateCompressionAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        /* Width before policies (#3620): the chunk interval governs only chunks created from now on, so the
           earlier it is set the fewer 10-day chunks the compression policies below ever have to wait out. Its own
           read, its own per-aggregate isolation, its own summary line; a failure there costs no aggregate its
           compression. */
        await EnsureMaterializationChunkIntervalAsync(connection, logger, cancellationToken);

        var states = new Dictionary<string, AggregateCompressionState>(StringComparer.Ordinal);
        try
        {
            using var probe = new NpgsqlCommand(AggregateCompressionStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var view = reader.GetString(0);
                if (!IsAggregateCompressionTarget(view))
                {
                    continue;
                }

                states[view] = new AggregateCompressionState(
                    View: view,
                    CompressionEnabled: !reader.IsDBNull(1) && reader.GetBoolean(1),
                    JobId: reader.IsDBNull(2) ? null : Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture),
                    CompressAfterSeconds: reader.IsDBNull(3) ? null : reader.GetInt64(3),
                    ScheduleIntervalSeconds: reader.IsDBNull(4) ? null : reader.GetInt64(4),
                    FixedSchedule: !reader.IsDBNull(5) && reader.GetBoolean(5),
                    PhaseHour: reader.IsDBNull(6) ? null : reader.GetInt32(6),
                    PhaseMinute: reader.IsDBNull(7) ? null : reader.GetInt32(7),
                    /* Sized below, and only for an aggregate that is still without a policy (#6648). */
                    MaterializationBytes: 0L,
                    EligibleChunksNow: 0L);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A plain-PostgreSQL store, or a catalog too old for one of these columns. The caller already gates
               on the extension; with no state there is nothing safe to add, and a warning names the cost. */
            logger?.LogWarning(
                "TimescaleDB: could not read the continuous aggregates' compression state, so none was enabled or converged this start — the aggregates keep whatever they have (uncompressed, on a store that never had this build) until the next start reads it: {Message}",
                ex.Message);
            return 0;
        }

        var enabled = 0;
        var needingPolicy = new List<AggregateCompressionState>();
        var absent = new List<string>();

        foreach (var (_, view, _) in AggregateCompressionTargets)
        {
            if (!states.TryGetValue(view, out var state))
            {
                /* The creation sweep is failure-isolated per aggregate and has already warned about this one;
                   there is no materialization to compress. Named in the summary rather than re-warned. */
                absent.Add(view);
                continue;
            }

            try
            {
                if (!state.CompressionEnabled)
                {
                    var outcome = await TryRunBoundedDdlAsync(
                        connection, new[] { EnableAggregateCompressionSql(view) }, logger,
                        $"compression on continuous aggregate collect.{view}", cancellationToken);
                    if (outcome != BoundedDdlOutcome.Applied)
                    {
                        continue;
                    }

                    state = state with { CompressionEnabled = true };
                    states[view] = state;
                }

                enabled++;

                if (state.JobId is null)
                {
                    needingPolicy.Add(state);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Compression could not be enabled on continuous aggregate {View} — it stays uncompressed, at its full materialized size, until the next restart retries: {Message}",
                    view, ex.Message);
            }
        }

        /* Size and eligible chunks for the aggregates that are about to be staged, and only those (#6648): the staging is
           the one decision that reads them. needingPolicy holds only aggregates with compression enabled and no policy,
           so a converged store has none and makes no second read. */
        if (needingPolicy.Count > 0)
        {
            try
            {
                var sizes = await ReadAggregateCompressionSizesAsync(connection, needingPolicy.Select(s => s.View).ToArray(), cancellationToken);
                var (sized, unread) = ApplyAggregateCompressionSizes(needingPolicy, sizes);
                foreach (var state in sized)
                {
                    states[state.View] = state;
                }

                needingPolicy = sized;
                if (unread.Count > 0)
                {
                    /* Unsized is not "nothing eligible" (#3707): the aggregate left the catalog between the two reads, so
                       it gets no policy this pass, like a failed read, and the next hourly ensure sizes it. */
                    logger?.LogWarning(
                        "TimescaleDB: the size read did not return {Views}, so no compression policy was added to {Count} continuous aggregate(s) this pass — the next ensure retries",
                        string.Join(", ", unread), unread.Count);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* Staging without sizes would put every backlog on night zero, the one thing #3581 staged against, so no policy
                   is added this pass; the next hourly ensure reads again. */
                logger?.LogWarning(
                    "TimescaleDB: could not read the sizes of the continuous aggregates that still need a compression policy, so none was added this pass — the next ensure retries: {Message}",
                    ex.Message);
                needingPolicy.Clear();
            }
        }

        var added = 0;
        var stagedLines = new List<string>();
        foreach (var (view, nightOffset) in StageAggregateCompressionNights(needingPolicy))
        {
            try
            {
                using var policy = new NpgsqlCommand(AddAggregateCompressionPolicySql(view, nightOffset), connection) { CommandTimeout = SetupTimeoutSeconds };
                var jobId = Convert.ToInt32(await policy.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture);
                added++;

                var state = states[view];
                var hour = AggregateCompressionBandHourFor(view);
                stagedLines.Add($"{view} night {nightOffset} at {hour:00}:{AggregateCompressionBandMinute:00}Z ({FormatGiB(state.MaterializationBytes)}, {state.EligibleChunksNow} chunk(s) eligible now)");

                logger?.LogInformation(
                    "TimescaleDB: continuous aggregate {View} ({Size}) gets a once-a-day compression policy (job {JobId}, compress_after {CompressAfter}) at {Hour:00}:{Minute:00}Z, first running {Nights} night(s) after the next UTC midnight — {Eligible} chunk(s) are past the window now and that first run compresses all of them, chunk by chunk, in one pass (#3581).",
                    view, FormatGiB(state.MaterializationBytes), jobId, AggregateCompressAfterFor(view), hour, AggregateCompressionBandMinute, nightOffset, state.EligibleChunksNow);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Compression policy for continuous aggregate {View} failed — compression is enabled on it but nothing compresses its chunks until the next restart retries: {Message}",
                    view, ex.Message);
            }
        }

        var converged = 0;
        foreach (var state in states.Values)
        {
            if (state.JobId is not int jobId)
            {
                continue;
            }

            var wantedSeconds = (long)AggregateCompressAfterSpanFor(state.View).TotalSeconds;
            var wantedCadence = (long)AggregateCompressionScheduleSpan.TotalSeconds;
            int wantedHour;
            try
            {
                wantedHour = AggregateCompressionBandHourFor(state.View);
            }
            catch (InvalidOperationException ex)
            {
                logger?.LogWarning("Continuous aggregate {View}'s compression policy cannot be placed on the daily band: {Message}", state.View, ex.Message);
                continue;
            }

            if (state.CompressAfterSeconds == wantedSeconds
                && state.ScheduleIntervalSeconds == wantedCadence
                && state.FixedSchedule
                && state.PhaseHour == wantedHour
                && state.PhaseMinute == AggregateCompressionBandMinute)
            {
                continue;
            }

            try
            {
                using var alter = new NpgsqlCommand(SetAggregateCompressionPolicySql, connection) { CommandTimeout = SetupTimeoutSeconds };
                alter.Parameters.AddWithValue(jobId);
                alter.Parameters.AddWithValue(AggregateCompressAfterFor(state.View));
                alter.Parameters.AddWithValue(wantedHour);
                alter.Parameters.AddWithValue(AggregateCompressionBandMinute);
                await alter.ExecuteNonQueryAsync(cancellationToken);
                converged++;

                logger?.LogInformation(
                    "TimescaleDB: moved {View}'s compression policy (job {JobId}) onto compress_after {CompressAfter}, a {Cadence} cadence and a fixed {Hour:00}:{Minute:00}Z schedule (was {WasSeconds}s of compress_after, {WasCadence}s of cadence, fixed_schedule={WasFixed}, {WasHour}:{WasMinute}) — add_compression_policy does not update a policy that already exists (#3581).",
                    state.View, jobId, AggregateCompressAfterFor(state.View), AggregateCompressionScheduleInterval, wantedHour, AggregateCompressionBandMinute,
                    state.CompressAfterSeconds, state.ScheduleIntervalSeconds, state.FixedSchedule, state.PhaseHour, state.PhaseMinute);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Could not converge {View}'s compression policy (job {JobId}) onto the shipped window and band — it keeps its old values (often a permission issue: the store login must own the job): {Message}",
                    state.View, jobId, ex.Message);
            }
        }

        var inPlace = states.Values.Count(s => s.JobId is not null) + added;
        var hourlyTier = AggregateCompressionTargets.Where(t => t.Hourly && AggregateCompressAfterFor(t.View) == HourlyAggregateCompressAfter).Select(t => t.View).ToArray();
        /* #6070: a daily-parented daily compresses a bucket later than the rest of the tier (its refresh window is
           a bucket wider), so it is named with its own window rather than folded into the tier's. */
        var dailyTier = AggregateCompressionTargets.Where(t => !t.Hourly || AggregateCompressAfterFor(t.View) != HourlyAggregateCompressAfter)
            .Select(t => AggregateCompressAfterFor(t.View) == DailyAggregateCompressAfter
                ? (t.Hourly ? $"{t.View}, an hourly held to the daily window" : t.View)
                : $"{t.View} at {AggregateCompressAfterFor(t.View)}")
            .ToArray();

        /* EVERY aggregate is named with its window, and the windows are interpolated rather than restated
           (#1958's rule for the retention line): an operator cross-checking timescaledb_information.jobs meets
           thirteen policies at one compress_after and seven at another, and a line that said "the aggregates
           compress after 2 days" would be a universal claim with seven counterexamples in the catalog. */
        logger?.LogInformation(
            "TimescaleDB: continuous-aggregate compression on {Enabled}/{Total} aggregates, {InPlace} once-a-day policies in place ({Added} added this start, {Converged} converged, {Absent} aggregate(s) absent: {AbsentViews}) — compress_after {HourlyAfter} for the hourly-refreshed tier ({HourlyViews}) and {DailyAfter} for the daily tier ({DailyViews}); one aggregate per hour, minute :{Minute:00}Z, from hour {FirstHour:00}Z; staged first runs, largest first: {Staged}",
            enabled, AggregateCompressionTargets.Count, inPlace, added, converged, absent.Count, absent.Count == 0 ? "none" : string.Join(", ", absent),
            HourlyAggregateCompressAfter, string.Join(", ", hourlyTier), DailyAggregateCompressAfter, string.Join(", ", dailyTier),
            AggregateCompressionBandMinute, AggregateCompressionBandFirstHour,
            stagedLines.Count == 0 ? "none this start" : string.Join("; ", stagedLines));

        /* #3653 LC point 7, the drain: a separate concern from everything above — these three are never
           AggregateCompressionTargets, so the states/needingPolicy/converge loops above never see them and
           this call never sees what they did. Runs last so it costs no target its own progress if it fails. */
        await DrainFrozenDailyCompressionPoliciesAsync(connection, logger, cancellationToken);

        return inPlace;
    }

    /// <summary>A byte count as GiB with one decimal, for the log lines above — the unit the issue's own figures
    /// are stated in.</summary>
    private static string FormatGiB(long bytes)
        => (bytes / 1073741824d).ToString("0.0", CultureInfo.InvariantCulture) + " GiB";

    /* ─────────────── the frozen dailies' compression drain (#3653, LC point 7) ─────────────── */

    /// <summary>
    /// One frozen rollup's (<see cref="FrozenRollupAggregates"/>) compression drain state, as
    /// <see cref="FrozenDailyCompressionDrainStateSql"/> reads it: its compression job if any, and how many of its
    /// materialization's chunks are uncompressed.
    /// </summary>
    public sealed record FrozenDailyCompressionDrainState(string View, int? JobId, long UncompressedChunks);

    /// <summary>
    /// The compression drain state of every frozen rollup (<see cref="FrozenRollupAggregates"/>) in one read: whether it
    /// still carries a compression job, and how many of its materialization's chunks are uncompressed, of ANY age.
    ///
    /// <para>Not the age-gated <c>eligible_under_*_rule</c> columns of <see cref="AggregateCompressionStateSql"/>: a chunk
    /// younger than <c>compress_after</c> is not eligible YET but is still uncompressed, and
    /// <see cref="ShouldDrainFrozenDailyCompression"/> must count it, or the drain would remove the policy while that
    /// chunk still waits its turn.</para>
    ///
    /// <para>Scoped BY NAME to <see cref="FrozenRollupAggregates"/>, so a broadened <c>WHERE</c> can never sweep in an
    /// unrelated aggregate. The job joins on either identity, as in <see cref="AggregateCompressionStateSql"/>.</para>
    /// </summary>
    public static string FrozenDailyCompressionDrainStateSql
    {
        get
        {
            var views = string.Join(", ", FrozenRollupAggregates.Select(a => $"'{a.View}'"));
            return $@"
SELECT
    ca.view_name,
    j.job_id,
    (
        SELECT count(*)
        FROM timescaledb_information.chunks AS c
        WHERE c.hypertable_schema = ca.materialization_hypertable_schema
        AND   c.hypertable_name = ca.materialization_hypertable_name
        AND   NOT c.is_compressed
    ) AS uncompressed_chunks
FROM timescaledb_information.continuous_aggregates AS ca
LEFT JOIN timescaledb_information.jobs AS j
  ON  (j.proc_name LIKE '%compression%' OR j.proc_name LIKE '%columnstore%')
  AND (
        (j.hypertable_schema = ca.view_schema AND j.hypertable_name = ca.view_name)
     OR (j.hypertable_schema = ca.materialization_hypertable_schema AND j.hypertable_name = ca.materialization_hypertable_name)
      )
WHERE ca.view_schema = 'collect'
AND   ca.view_name IN ({views})";
        }
    }

    /// <summary>
    /// The drain rule (#3653), pure so the truth table pins directly: does <paramref name="state"/>'s frozen daily lose
    /// its compression policy? Only when there is a policy (<c>JobId</c> not null) AND every chunk is already compressed
    /// (<c>UncompressedChunks == 0</c>). Any uncompressed chunk holds the policy in place. Once the count reaches zero it
    /// stays zero, since nothing refreshes a frozen daily to create another (<see cref="FrozenRollupAggregates"/>).
    /// </summary>
    public static bool ShouldDrainFrozenDailyCompression(FrozenDailyCompressionDrainState state)
    {
        if (state is null)
        {
            throw new ArgumentNullException(nameof(state));
        }

        return state.JobId is not null && state.UncompressedChunks == 0;
    }

    /// <summary>Removes a DRAINED frozen daily's compression policy (<see cref="ShouldDrainFrozenDailyCompression"/>)
    /// — <c>if_exists</c>, so a policy already removed on a prior start, or never created, changes nothing. The
    /// chunks it already compressed keep their compression (this removes the JOB, not the columnstore data);
    /// it only stops a future run from firing on an aggregate that will never materialize another chunk.</summary>
    public static string RemoveFrozenDailyCompressionPolicySql(string view)
        => $"SELECT remove_compression_policy('collect.{view}', if_exists => true)";

    /// <summary>
    /// The drain (#3653): walks the frozen rollups (<see cref="FrozenRollupAggregates"/>) and removes a compression policy
    /// that has nothing left to compress (<see cref="ShouldDrainFrozenDailyCompression"/>), via
    /// <see cref="RemoveFrozenDailyCompressionPolicySql"/>. Called once, at the end of
    /// <see cref="EnsureAggregateCompressionAsync"/>, whose own loops never see these aggregates
    /// (<see cref="IsAggregateCompressionTarget"/> excludes them).
    ///
    /// <para>Stores that took a build before the freeze have a policy on each of them, and the freeze stopped only the
    /// REFRESH (<see cref="RemoveFrozenRollupRefreshPolicySql"/>). A fresh store creates them with no compression policy,
    /// so <c>JobId</c> reads null forever and nothing drains.</para>
    ///
    /// <para>Failure-isolated per aggregate and per statement: a failure costs a warning and the others still run.</para>
    /// </summary>
    public static async Task<int> DrainFrozenDailyCompressionPoliciesAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var states = new List<FrozenDailyCompressionDrainState>();
        try
        {
            using var probe = new NpgsqlCommand(FrozenDailyCompressionDrainStateSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                states.Add(new FrozenDailyCompressionDrainState(
                    View: reader.GetString(0),
                    JobId: reader.IsDBNull(1) ? null : Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture),
                    UncompressedChunks: Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture)));
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug(
                "TimescaleDB: could not read the frozen dailies' compression drain state, so none was drained this start: {Message}",
                ex.Message);
            return 0;
        }

        var drained = 0;
        foreach (var state in states)
        {
            if (!ShouldDrainFrozenDailyCompression(state))
            {
                continue;
            }

            try
            {
                using var remove = new NpgsqlCommand(RemoveFrozenDailyCompressionPolicySql(state.View), connection) { CommandTimeout = SetupTimeoutSeconds };
                await remove.ExecuteNonQueryAsync(cancellationToken);
                drained++;

                logger?.LogInformation(
                    "TimescaleDB: removed frozen daily {View}'s compression policy (job {JobId}) — every chunk it will ever hold is already compressed, and nothing refreshes it past the freeze to make another (#3653).",
                    state.View, state.JobId);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Could not remove frozen daily {View}'s drained compression policy (job {JobId}) — it stays, harmlessly, since it has nothing left to compress: {Message}",
                    state.View, state.JobId, ex.Message);
            }
        }

        return drained;
    }

    /* ─────────────── rollup availability (the plain-PostgreSQL guard, #1664) ─────────────── */

    /* ─────────────── the fleet collection-health rollup (#3893 arm 2) ─────────────── */

    /// <summary>The fleet collection-health rollup's continuous aggregate (#3893): one row per
    /// (server, collector, hour) of <c>collection_log</c>.</summary>
    public const string CollectionHealthHourlyView = "collection_health_hourly";

    /// <summary>
    /// The fleet collection-health rollup's inputs, materialized per hour so the seven-day read stops decompressing
    /// six of its seven days (#3893). The first eleven aggregates are <c>DarlingFleetReader.FleetCollectionHealthSql</c>'s
    /// and re-aggregate losslessly over hours (COUNT by SUM, SUM by SUM, MAX by MAX), so the read is exact (the reader
    /// composes the partial head hour from raw).
    /// <para>The twelfth, <c>latest_run_note</c> (#4812), is <c>last(x, collection_time)</c>, which TimescaleDB accepts
    /// inside a continuous aggregate. A collector that lost half its databases still records SUCCESS, so the note is
    /// the only record of the loss. The composer keeps the note of the bucket with the greatest <c>last_run_time</c>
    /// (<c>CollectionHealthRollupSupport.LatestRunNoteComposedSql</c>). It is NULL unless the newest run is a SUCCESS
    /// carrying the partial-failure sentence (<c>CollectionHealthRollupSupport.PartialFailureRunPredicateSql</c>).</para>
    /// <para>Frozen predicates (#3698, #1757): this CREATE bakes
    /// <c>EnumeratedCollectorDriver.AbandonedByNotePredicateSql</c>, <c>EnumeratedCollectorDriver.AbandonedRunPredicateSql</c>,
    /// <c>CollectorRuntimePrecondition.NamedSkipStatusSqlList</c>, <c>PartialDatabaseFailureNote.Marker</c> and the
    /// status literals into buckets at materialization time. Changing any of them changes what existing buckets mean,
    /// so the aggregate must be dropped and rebuilt (CREATE ... IF NOT EXISTS will not re-define it).</para>
    /// <para>Selects from the hypertable like every precedent aggregate. <c>server_id &lt;&gt; 0</c> excludes the
    /// fleet-maintenance sentinel the read excludes.</para>
    /// </summary>
    public const string CreateCollectionHealthHourlySql = $@"
CREATE MATERIALIZED VIEW IF NOT EXISTS collect.{CollectionHealthHourlyView}
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    server_id,
    collector_name,
    time_bucket(INTERVAL '1 hour', collection_time) AS bucket,
    COUNT(*) AS total_runs,
    SUM(CASE WHEN status = 'SUCCESS'
              AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql}
             THEN 1 ELSE 0 END) AS success_count,
    SUM(CASE WHEN status = 'ERROR' THEN 1 ELSE 0 END) AS error_count,
    MAX(CASE WHEN status IN ('SUCCESS', 'SKIPPED') THEN collection_time END) AS last_success_time,
    SUM(CASE WHEN status = 'PERMISSIONS' THEN 1 ELSE 0 END) AS permission_denied_count,
    MAX(collection_time) AS last_run_time,
    SUM(CASE WHEN {EnumeratedCollectorDriver.AbandonedRunPredicateSql}
             THEN 1 ELSE 0 END) AS abandoned_count,
    SUM(CASE WHEN status = 'EXTENSION_MISSING' THEN 1 ELSE 0 END) AS extension_missing_count,
    MAX(CASE WHEN status IS NULL
              OR status NOT IN ({CollectorRuntimePrecondition.NamedSkipStatusSqlList})
             THEN collection_time END) AS last_non_skip_time,
    MAX(CASE WHEN rows_collected > 0 THEN collection_time END) AS last_productive_time,
    MAX(CASE WHEN NOT (status = 'SUCCESS'
                       AND COALESCE(rows_collected, 0) = 0
                       AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql})
             THEN collection_time END) AS last_zero_row_streak_break_time,
    last(CASE WHEN {CollectionHealthRollupSupport.PartialFailureRunPredicateSql} THEN error_message END, collection_time) AS latest_run_note
FROM collect.collection_log
WHERE server_id <> 0
GROUP BY server_id, collector_name, bucket
WITH NO DATA";

    /// <summary>
    /// How far back each refresh of <see cref="CollectionHealthHourlyView"/> re-materializes: eight days, equal to
    /// <see cref="CollectionHealthRetentionInterval"/> (the seven-day consumer window plus the head hour plus margin).
    /// <para>The window must cover the consumer window or holes are permanent (#3893).
    /// <c>materialized_only = false</c> serves raw rows only above the watermark, and a refresh whose window starts after
    /// the watermark jumps it past every unrefreshed hour. A window starting at or before the watermark cannot jump
    /// a gap. The first run after install is the one-time backfill.</para>
    /// <para>A refresh re-materializes only invalidated ranges, so a steady-state run touches the new hour (cost in
    /// the #3893 PR). A late row in a compressed chunk is healed by one decompression. This sizes the refresh, not the
    /// read tail (<see cref="CollectionHealthTailWorstCaseAge"/>). A pin fails if it drops below the consumer window
    /// plus a bucket.</para>
    /// </summary>
    public const string CollectionHealthRefreshStartOffset = "8 days";

    /// <summary>The refresh cadence of <see cref="CollectionHealthHourlyView"/>, and ALSO its end offset — the
    /// same argument twice, like every refresh policy here but the query_stats io hourly's (<see cref="ScheduleIntervalDoublesAsEndOffset"/>).
    /// One hour: the bucket width.</summary>
    public const string CollectionHealthRefreshScheduleInterval = "1 hour";

    /// <summary>
    /// Worst-case age of the real-time tail a <see cref="CollectionHealthHourlyView"/> read serves from raw: the end
    /// offset, plus the still-filling bucket, plus a schedule interval, plus a run's duration (1 h each, 4 h).
    /// <para>It must stay well under <see cref="CompressAfterDays"/> (a pin fails otherwise). A tail that reached a
    /// compressed chunk would decompress on every read, rebuilding the problem #3893 removes.</para>
    /// </summary>
    public static TimeSpan CollectionHealthTailWorstCaseAge =>
        CollectionHealthRefreshScheduleSpan + HourlyBucket + CollectionHealthRefreshScheduleSpan + CollectionHealthRefreshRunAllowance;

    /// <summary>Retention horizon of <see cref="CollectionHealthHourlyView"/>: seven days read, plus one bucket and
    /// margin, rounded up to eight, the same span as <see cref="CollectionHealthRefreshStartOffset"/>.
    /// <para>Never compressed (#4619). Retention equals the refresh window, so every kept chunk overlaps what each
    /// refresh re-materializes. <see cref="AggregateCompressMarginSpan"/> keeps compression out of that window
    /// (a refresh reaching a compressed chunk decompresses it), and that point, nine days, is past the eight-day
    /// retention, so no chunk becomes eligible before it is dropped. Hence no compression settings, policy or
    /// <see cref="AggregateCompressionTargets"/> entry, and <c>get_store_metrics</c> says so. A pin fails if the
    /// refresh window plus that margin ever falls inside retention.</para></summary>
    public const string CollectionHealthRetentionInterval = "8 days";

    /// <summary>
    /// <see cref="CollectionHealthHourlyView"/>'s refresh policy, off the minute grid.
    /// <para>The hourly phase grid has no free light slot: a <see cref="HourlyAggregates"/> or
    /// <see cref="BaselineAggregates"/> member drops <see cref="RefreshSlotWarningSeconds"/> below
    /// <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/> (#3698), and a registry entry would be a 24th
    /// <see cref="AggregateCompressionTargets"/> entry in a band full at 23. It is on none of those lists
    /// (<see cref="OffGridAggregates"/>).</para>
    /// <para>Finish-to-start with no <c>initial_start</c>, like the daily tier (<see cref="AddDailyRefreshPolicySql"/>),
    /// so its minute drifts and will visit the heaviest refresh window. That is fine only while the refresh stays cheap
    /// (#3893). If not, it belongs on the grid (#3892).</para>
    /// <para>Every converge that walks refresh jobs skips it by membership (#3012, #3745). Its materialization width
    /// is #3620's one raw chunk, set by the creation sweep before this policy exists
    /// (<see cref="SetOffGridMaterializationChunkIntervalSql"/>).</para>
    /// </summary>
    public static string AddCollectionHealthRefreshPolicySql()
        => AddContinuousAggregatePolicySql(
            CollectionHealthHourlyView,
            CollectionHealthRefreshStartOffset,
            CollectionHealthRefreshScheduleInterval,
            CollectionHealthRefreshScheduleInterval,
            phaseMinutes: null);

    /// <summary>
    /// The one refresh of <see cref="CollectionHealthHourlyView"/>'s whole window after a rebuild (#4812):
    /// <c>[now - <see cref="CollectionHealthRefreshStartSpan"/>, now - <see cref="CollectionHealthRefreshScheduleSpan"/>]</c>,
    /// the policy's own window, so the watermark lands where the policy puts it.
    /// <para>The ensure sweep recreates the view WITH NO DATA, so fleet reads answer from raw over seven days until a
    /// refresh runs. The policy has no <c>initial_start</c> and launches at once (see
    /// <see cref="RollupBackfill.ConcurrentRefreshSqlState"/>), so this can collide with it. TimescaleDB raises
    /// <c>55P03</c> rather than waiting. That is logged at Information and returns false, and any other failure is a
    /// Warning. Cost is in #4812. The service launches it off the start path, on its own connection.</para>
    /// <para>Gated on state: it refreshes only when the view exists in the shape the composer reads
    /// (<see cref="CollectionHealthRollupSupport.RollupProbeSql"/>) and has no watermark
    /// (<see cref="CollectionHealthRollupSupport.WatermarkSql"/>), so a restart in the first hour is covered and later
    /// starts do two statements. It reuses <see cref="RollupBackfill.RefreshSliceSql"/>. A failure is left to the
    /// policy and the reads stay exact from raw.</para>
    /// </summary>
    /// <returns>True when it ran the refresh. False when the view was absent, already materialized, the
    /// policy's refresh held the lock, or the refresh failed.</returns>
    public static async Task<bool> WarmCollectionHealthHourlyAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            using (var probe = new NpgsqlCommand(CollectionHealthRollupSupport.RollupProbeSql, connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                if (await probe.ExecuteScalarAsync(cancellationToken) is not true)
                {
                    return false;
                }
            }

            using (var watermark = new NpgsqlCommand(CollectionHealthRollupSupport.WatermarkSql, connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                if (await watermark.ExecuteScalarAsync(cancellationToken) is DateTime)
                {
                    return false;
                }
            }

            /* #10634: the refresh below creates the rebuilt view's first chunks, at TimescaleDB's default width when the ensure sweep's
               width step failed for it. A width that cannot be set leaves the refresh to a later start (the policy fills the view meanwhile). */
            if (!await TryEnsureOffGridWidthBeforeFirstWriteAsync(connection, logger, CollectionHealthHourlyView, "the warmup refresh", "the next start retries", cancellationToken))
            {
                return false;
            }

            var clock = Stopwatch.StartNew();
            using (var refresh = new NpgsqlCommand(
                RollupBackfill.RefreshSliceSql(CollectionHealthHourlyView, force: false, withOptions: false), connection)
            {
                CommandTimeout = BackfillTimeoutSeconds,
            })
            {
                refresh.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - CollectionHealthRefreshStartSpan, DateTimeKind.Unspecified));
                refresh.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - CollectionHealthRefreshScheduleSpan, DateTimeKind.Unspecified));
                await refresh.ExecuteNonQueryAsync(cancellationToken);
            }

            logger?.LogInformation(
                "TimescaleDB: {View} was empty after its rebuild (#4812); refreshed its {Window} window once, in {Seconds:F1} s, so the fleet overview and Overview cards read hourly buckets instead of a week of raw until the refresh policy's first run.",
                CollectionHealthHourlyView, CollectionHealthRefreshStartOffset, clock.Elapsed.TotalSeconds);
            return true;
        }
        catch (PostgresException ex) when (ex.SqlState == RollupBackfill.ConcurrentRefreshSqlState)
        {
            /* The policy's own first run (launched at once, with no initial_start) holds the aggregate's refresh
               lock, and TimescaleDB raises lock_not_available rather than waiting. It is the same refresh, so this
               is not a failure: step aside and let it fill the view. */
            logger?.LogInformation(
                "TimescaleDB: {View} is being refreshed by its own policy (#4812); skipped the one-time refresh of its {Window} window, the policy fills the view.",
                CollectionHealthHourlyView, CollectionHealthRefreshStartOffset);
            return false;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not refresh {View} after its rebuild (#4812) - the fleet reads answer from raw, exactly but slower, until its refresh policy runs: {Message}",
                CollectionHealthHourlyView, ex.Message);
            return false;
        }
    }

    /// <summary>
    /// Builds the <c>DO</c> block that gives a fresh migrate the same index a store upgrading through V152 keeps
    /// (its surviving auto-created group index), for one kept <paramref name="column"/> on <paramref name="view"/>.
    /// Called once per kept column, and <see cref="KeptIndexesSql(string, string[])"/> concatenates the statements.
    /// <para>The <c>CREATE INDEX</c> is unnamed and issued against the aggregate's view (<c>collect.&lt;view&gt;</c>),
    /// like TimescaleDB's own <c>create_group_indexes</c>, so TimescaleDB names the materialization's copy. A built name
    /// would be wrong for <c>query_store_stats_interval_daily</c>, whose materialization is a generated
    /// <c>_materialized_hypertable_N</c> (#4503, <see cref="PgMigrations"/>'s V152 remarks). Going through the view also
    /// stays within what the aggregate's owner may do: naming <c>_timescaledb_internal</c> needs CREATE on that schema,
    /// which a non-superuser database owner lacks (#9691). <c>bucket DESC</c> matches the upgraded survivor, and a
    /// different sort order is a different index to <c>CaggGroupIndexDropLiveTests</c>.</para>
    /// <para>Idempotence comes from a catalog read, not <c>IF NOT EXISTS</c>, since a second unnamed
    /// <c>CREATE INDEX</c> would create a second index. The block reads <c>pg_index</c>/<c>pg_attribute</c> for a two-key
    /// btree on <paramref name="column"/> then <c>bucket</c> (V152's shape-matching rule) and creates only when it finds
    /// none. A missing view (<c>v_mat_oid IS NULL</c>) is skipped.</para>
    /// </summary>
    private static string KeptIndexesSql(string view, string column) => $@"
DO $$
DECLARE
    v_mat_oid regclass;
BEGIN
    SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name)::regclass
    INTO v_mat_oid
    FROM timescaledb_information.continuous_aggregates
    WHERE view_schema = 'collect' AND view_name = '{view}';

    IF v_mat_oid IS NULL THEN
        RETURN;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_index i
        JOIN pg_attribute a1 ON a1.attrelid = i.indrelid AND a1.attnum = i.indkey[0]
        JOIN pg_attribute a2 ON a2.attrelid = i.indrelid AND a2.attnum = i.indkey[1]
        WHERE i.indrelid = v_mat_oid
        AND   i.indnatts = 2
        AND   a1.attname = '{column}'
        AND   a2.attname = 'bucket'
    ) THEN
        EXECUTE format('CREATE INDEX ON %I.%I ({column}, bucket DESC)', 'collect', '{view}');
    END IF;
END $$;";

    /// <summary>
    /// #9343: runs <paramref name="sql"/> in a transaction of its own so a leading <c>SET LOCAL lock_timeout</c> applies
    /// to the statements after it. Outside a transaction block PostgreSQL warns and the setting reaches only that one
    /// command. The connection must not already be in a transaction. Not for
    /// <c>CREATE MATERIALIZED VIEW ... WITH (timescaledb.continuous)</c>, which cannot run in one.
    /// </summary>
    internal static async Task ExecuteInTransactionAsync(NpgsqlConnection connection, string sql, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        using (var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = SetupTimeoutSeconds })
        {
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
    }

    /// <summary>Concatenates one <see cref="KeptIndexesSql(string, string)"/> block per kept column on <paramref name="view"/>.</summary>
    private static string KeptIndexesSql(string view, params string[] columns) =>
        string.Join("\n", columns.Select(column => KeptIndexesSql(view, column)));

    /// <summary>Is <paramref name="view"/> (bare or <c>collect.</c>-qualified) one of <see cref="OffGridAggregates"/>?</summary>
    public static bool IsOffGridAggregate(string? view)
    {
        if (string.IsNullOrEmpty(view))
        {
            return false;
        }

        var dot = view.LastIndexOf('.');
        var bare = dot >= 0 ? view[(dot + 1)..] : view;
        return OffGridAggregates.Any(a => string.Equals(a.View, bare, StringComparison.Ordinal));
    }

    /// <summary>
    /// Holds an off-grid aggregate's materialization at the width <see cref="OffGridMaterializationChunkIntervalSpanFor"/>
    /// gives it: one raw chunk (<see cref="MaterializationChunkInterval"/>, #3620) or 30 days for the CPU rollups
    /// (#10585). It calls <c>set_chunk_time_interval</c> only when the catalog reads another width. Run by
    /// <see cref="EnsureContinuousAggregatesAsync"/> between the aggregate's CREATE and its policy (#3893).
    /// <para>It cannot wait for #3620's ensure. TimescaleDB gives a first-level aggregate ten raw chunks by default and
    /// <c>drop_chunks</c> removes a chunk only once its whole range is past the horizon, so the 8-day
    /// <see cref="CollectionHealthRetentionInterval"/> would hold 8 to 18 days. #3620's ensure runs in a later stage,
    /// and <c>set_chunk_time_interval</c> governs only chunks created after the call. The policy has no
    /// <c>initial_start</c> and its first run (the seven-day backfill) creates the first chunks. Created
    /// <c>WITH NO DATA</c>, a width set before the policy covers every chunk.</para>
    /// </summary>
    public static string SetOffGridMaterializationChunkIntervalSql(string view)
    {
        if (!IsOffGridAggregate(view))
        {
            throw new ArgumentOutOfRangeException(
                nameof(view),
                view,
                "not an off-grid continuous aggregate — it is not in OffGridAggregates; the registry aggregates take their width from #3620's EnsureMaterializationChunkIntervalAsync");
        }

        var width = OffGridMaterializationChunkIntervalSpanFor(view);
        // The catalog's view_name is the bare name, so a collect.-qualified argument is stripped here
        // exactly as IsOffGridAggregate strips it. Left qualified, the WHERE matched no row and did nothing.
        var dot = view.LastIndexOf('.');
        var bareView = dot >= 0 ? view[(dot + 1)..] : view;
        return $@"SELECT set_chunk_time_interval(
    format('%I.%I', ca.materialization_hypertable_schema, ca.materialization_hypertable_name)::regclass,
    INTERVAL '{WholeDaysInterval(width)}')
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.dimensions AS d
  ON  d.hypertable_schema = ca.materialization_hypertable_schema
  AND d.hypertable_name = ca.materialization_hypertable_name
  AND d.dimension_type = 'Time'
WHERE ca.view_schema = 'collect' AND ca.view_name = '{bareView}'
AND   EXTRACT(EPOCH FROM d.time_interval)::bigint <> {(long)width.TotalSeconds}";
    }

    /// <summary>
    /// Runs <see cref="SetOffGridMaterializationChunkIntervalSql"/> for <paramref name="view"/> when it is an off-grid
    /// aggregate, and nothing otherwise. The ensure sweep runs it, and so do the two paths that can write the first
    /// chunks without a sweep before them (#10634): <c>--backfill-rollups</c> on a store whose aggregate a rung just
    /// created (V337's CPU rollups), and the rebuilt-rollup refill when the sweep's width step failed for the view.
    /// A chunk made at the default width stays until retention ages it out.
    /// </summary>
    public static async Task EnsureOffGridMaterializationChunkIntervalAsync(NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        if (!IsOffGridAggregate(view))
        {
            return;
        }

        using var width = new NpgsqlCommand(SetOffGridMaterializationChunkIntervalSql(view), connection) { CommandTimeout = SetupTimeoutSeconds };
        await width.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// <see cref="EnsureOffGridMaterializationChunkIntervalAsync"/> for a path that writes <paramref name="view"/>'s
    /// chunks on its own schedule (#10634): the startup daily backfill, the collection-health warmup, and the
    /// materialization-hole repair (#10663). Returns true when the width is set or the view is not off-grid. When the
    /// width cannot be set (a lock timeout on the dimension row) it logs a Warning ending with
    /// <paramref name="retry"/>, returns false, and the caller skips its write, since a write would make default-width
    /// chunks. A cancel of the caller's token goes through. The rebuilt-rollup refill calls the Ensure method directly
    /// so its own catches tell a lock timeout (deferred) from any other failure.
    /// </summary>
    internal static async Task<bool> TryEnsureOffGridWidthBeforeFirstWriteAsync(
        NpgsqlConnection connection, ILogger? logger, string view, string write, string retry, CancellationToken cancellationToken)
    {
        try
        {
            await EnsureOffGridMaterializationChunkIntervalAsync(connection, view, cancellationToken);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not set the chunk width of {View} before {Write} (#10634): {Write} is skipped for it this time so it makes no chunk at TimescaleDB's default width, and {Retry}: {Message}",
                view, write, write, retry, ex.Message);
            return false;
        }
    }

    /// <summary>
    /// The materialization chunk width an off-grid aggregate is held at: one raw chunk
    /// (<see cref="MaterializationChunkIntervalSpan"/>) except the two hourly CPU rollups, which take
    /// <see cref="CpuHourlyRollup.MaterializationChunkDays"/> days (#10585).
    /// <para>The one-day width (#3893) keeps a short horizon from being held ten extra days. The CPU rollups keep 396
    /// days, so one-day chunks would be about 396 uncompressed chunks with three indexes each, all opened by a 13 month
    /// read. At 30 days that read opens about 14. <c>drop_chunks</c> acts on whole chunks, so the over-hold is up to 30
    /// days against 396, small unlike the 8-day horizon.</para>
    /// </summary>
    public static TimeSpan OffGridMaterializationChunkIntervalSpanFor(string view)
    {
        var dot = view.LastIndexOf('.');
        var bare = dot >= 0 ? view[(dot + 1)..] : view;
        return bare == CpuHourlyRollup.SqlServerView || bare == CpuHourlyRollup.PostgresView
            ? TimeSpan.FromDays(CpuHourlyRollup.MaterializationChunkDays)
            : MaterializationChunkIntervalSpan;
    }
}
