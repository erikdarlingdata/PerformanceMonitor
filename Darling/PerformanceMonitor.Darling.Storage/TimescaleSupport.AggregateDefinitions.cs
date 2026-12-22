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
    /// The interval-honest successors of the hourly delta rollups (#3653): each filters
    /// <c>sample_interval_seconds IS DISTINCT FROM 0</c> and sums the measured interval per bucket. Unrelated to the
    /// Query Store <c>runtime_stats_interval</c> of <see cref="QueryStoreStatsIntervalHourlyView"/>.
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
    /// The query_stats hourly continuous aggregate, on the composer's <c>MeasureCatalog</c> dimensions. It keeps
    /// SUM/MIN/MAX and <c>sample_count</c>, since a pre-divided average would not re-aggregate. <c>WITH NO DATA</c>
    /// (backfilled by <c>--backfill-rollups</c>). A CAGG CREATE cannot run inside a transaction.
    /// <para>Materialized-only (#1759), do not add <c>materialized_only = false</c>: <see cref="RollupColdFloorSql"/>
    /// and <see cref="RetentionArmSafetySql"/> read <c>min(bucket)</c>, and a raw branch would report raw's oldest row
    /// and arm a purge over history nothing else holds.</para>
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
    /// The interval-honest successor of <see cref="CreateQueryStatsHourlySql"/> (#3653). The <c>WHERE</c> drops rows
    /// the collector marks unknowable (<c>sample_interval_seconds = 0</c>: first sighting, counter reset, gap). A NULL
    /// interval (pre-column rows) passes (#3698).
    /// <para><c>sample_interval_seconds_sum</c> is a SUM so a per-second reader divides by the measured seconds and a
    /// hierarchical daily can sum it again. Buckets of only pre-column rows sum to NULL.</para>
    /// <para>A separate aggregate because the query cannot be altered, and a recreate forfeits history and cascades
    /// <see cref="QueryStatsDailyView"/>. Read in preference per <see cref="PrefersSuccessor"/>.</para>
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
    /// The per-query hourly rollup that keeps reads and writes (#5329). A sibling of
    /// <see cref="CreateQueryStatsIntervalHourlySql"/> because a continuous aggregate cannot take a column (#1661) and
    /// a recreate destroys history. Created by the ensure sweep, no PgMigrations rung. Hourly only
    /// (<see cref="QueryStatsIoHourlyView"/>).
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
    /// L1 of the corrected Query Store rollups (#1849): one row per interval per collection hour, keeping each
    /// interval's last snapshot with <c>last(x, collection_time)</c> because runtime stats are cumulative. A continuous
    /// aggregate rejects <c>row_number()</c>.
    /// <para>Both interval keys are in the GROUP BY, not COALESCEd (#1853): <c>runtime_stats_interval_id</c> is NULL on
    /// pre-V41 rows, which key on <c>first_execution_time</c>.</para>
    /// <para><c>create_group_indexes = false</c> because refresh, probes and retention all go by <c>bucket</c> (#3597).
    /// <see cref="EnsureIntervalDedupMaterializationIndexesAsync"/> brings existing stores to the same shape.</para>
    /// <para>Cardinality is near-raw, so retention is short (<see cref="IntervalRetentionInterval"/>).</para>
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
    /// The corrected composer-grain hourly rollup (#1849): the columns of <see cref="CreateQueryStoreStatsHourlySql"/>
    /// exactly, computed from L1, so <c>ComposeCaggValueMapper</c> reads it unchanged.
    /// <para>Weighted sums are rebuilt as <c>avg_* * execution_count</c>, never an average of averages.</para>
    /// <para>A hierarchical aggregate with its parent's bucket is a leaf, so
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
    /// One <c>DO</c> block giving <paramref name="view"/>'s materialization the covering index
    /// <c>(query_hash, bucket DESC) INCLUDE (<paramref name="includeColumns"/>)</c> under <paramref name="indexName"/>
    /// (#9149), so the fleet summary does not cost a heap page per row. A narrow index of that name is replaced by
    /// building under a temporary name first, so readers keep an index. Builds go through the view, needing no
    /// privilege on <c>_timescaledb_internal</c> (#9691). <paramref name="keyColumns"/> can lead with the server
    /// (#11206).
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
    /// L2 of the corrected Query Store rollups (#1869): L1 re-deduped at the day grain with
    /// <c>last(execution_count, bucket)</c>, because an interval collected across an hour boundary leaves two
    /// cumulative rows. It widens to a day because a hierarchical aggregate with its parent's bucket is a leaf.
    /// <para>An interval straddling midnight is still counted twice (#1879), pinned by a live test. Short retention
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
    /// The aggregate compression cadence: once a day, since a chunk becomes eligible once, at a UTC midnight. Hourly
    /// jobs would crowd the hourly phase grid (#1778).
    /// </summary>
    public const string AggregateCompressionScheduleInterval = "1 day";

    /// <summary>
    /// The <c>segmentby</c> column for every aggregate, as on the raw hypertables, since every read filters
    /// <c>server_id</c> first. Every registered aggregate groups by it.
    /// </summary>
    public const string AggregateCompressionSegmentBy = "server_id";

    /// <summary>
    /// Does this product own <paramref name="view"/>'s compression? Accepts a bare or <c>collect.</c>-qualified name.
    /// <para>An aggregate's compression job reports its user view as the hypertable, so without this exclusion
    /// <see cref="ConvergeCompressionScheduleAsync(NpgsqlConnection, ILogger, CancellationToken)"/> would retune each
    /// daily job to the hourly grid (#1778, #3581).</para>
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

    /// <summary>The <c>compress_after</c> <paramref name="view"/> takes, by its refresh tier. A daily-parented daily's
    /// is a bucket longer (#6070).
    /// <para><see cref="QueryStatsIoHourlyView"/> takes the daily window (#8570), because
    /// <see cref="QueryStatsIoDailyView"/> and the plan-cache mid route re-read it (#10226).</para></summary>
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
    /// The daily band's minute (#3581): the last minute of the heaviest refresh's window. It is derived from geometry,
    /// so a re-taken ceiling (#3182, #3188) moves no job. A test keeps it past
    /// <see cref="HeaviestHourlyRefreshObservedCeilingSeconds"/>.
    /// <para>It cannot queue on the raw compression policies that start the next minute: they lock raw chunks, this
    /// family locks materialization chunks (<c>AccessShareLock</c>, escalating only on the chunk rewritten).</para>
    /// <para>It is outside #3174's compression band, which would shrink the heaviest refresh window (#3185). It can
    /// race monitoring reads at :35 (#3781), and the losing read retries (#3851).</para>
    /// </summary>
    public static int AggregateCompressionBandMinute =>
        HeaviestRefreshStartMinute + HeaviestRefreshWindowMinutes - 1;

    /// <summary>
    /// The UTC hour the first aggregate compresses at (<see cref="AggregateCompressionBandHourFor"/>). Every raw chunk
    /// and aggregate chunk becomes eligible at UTC midnight (#4211), and <c>00:</c> is busy with the raw rewrite
    /// (#3112).
    /// </summary>
    public const int AggregateCompressionBandFirstHour = 1;

    /// <summary>The hours in a day, named so the band's fit is an identity against the cadence it tiles rather
    /// than a literal 24.</summary>
    public static int HoursInDailyCadence => (int)AggregateCompressionScheduleSpan.TotalHours;

    /// <summary>
    /// The UTC hour <paramref name="view"/>'s compression policy runs at: one aggregate per hour, in
    /// <see cref="AggregateCompressionTargets"/> order from <see cref="AggregateCompressionBandFirstHour"/>.
    /// <para>An hour apart because distinct starts do not prevent overlap (#3185), so at most one of these jobs runs at
    /// a time. Keyed on registry position so every store gets the same plan.</para>
    /// <para>Throws for an unregistered view, and for a registry that reaches the midnight hour.</para>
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
    /// One aggregate's compression enablement: segmented by <c>server_id</c>, ordered per
    /// <see cref="AggregateCompressionOrderByFor(string)"/>. It uses <c>ALTER MATERIALIZED VIEW</c>, not the
    /// materialization. The ensure gates it on <c>compression_enabled</c>.
    /// </summary>
    public static string EnableAggregateCompressionSql(string view) =>
        $"ALTER MATERIALIZED VIEW collect.{view} SET (timescaledb.compress, timescaledb.compress_segmentby = '{AggregateCompressionSegmentBy}', timescaledb.compress_orderby = '{AggregateCompressionOrderByFor(view)}')";

    /// <summary>
    /// One aggregate's compression order: its bucket column descending, except the Query Store corrected, plan cache
    /// daily and <see cref="QueryStatsIoDailyView"/> aggregates, which order by <c>query_hash</c> first (#8570, #9284,
    /// #10007, #10226). Their reads filter one query across days, and hash order lets batch metadata skip the rest.
    /// <para>Older compressed stores are moved by V279, V294 and <see cref="PlanCacheDailyCompressionOrder"/>.</para>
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
    /// An aggregate compression job's <c>initial_start</c>: <paramref name="nightOffset"/> UTC midnights after the next
    /// one, at <paramref name="hour"/>:<paramref name="minute"/>. Computed in UTC and cast back, because
    /// <c>date_trunc('day', now())</c> truncates in the session time zone
    /// (<see cref="AddContinuousAggregatePolicySql"/>).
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
    /// Every registered aggregate's compression state in one read. The job joins on the view or its materialization,
    /// and hour and minute are extracted in UTC so a session time zone cannot make a pinned job read as stale.
    /// <para>Sizes come from <see cref="AggregateCompressionSizeSql"/> (#6648). Information views are read once through
    /// <c>MATERIALIZED</c> CTEs, or the <c>OR</c> join re-evaluates them per row (#7016).</para>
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
    /// Size of each named materialization and how many chunks would compress on a first run under each tier's
    /// <c>compress_after</c> (#6648). <c>$1</c> view names (<c>text[]</c>). Columns: view, bytes, eligible hourly,
    /// eligible daily.
    /// <para>Chunks are keyed by the materialization, and a count keyed by view name reads zero silently
    /// (#3582).</para>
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
    /// Moves an existing aggregate compression policy onto the shipped <c>compress_after</c>, cadence and band instant,
    /// since <c>add_compression_policy(if_not_exists =&gt; true)</c> changes nothing against one (#1937, #1778).
    /// <c>$1</c> job id (<c>::integer</c>, #1586), <c>$2</c> <c>compress_after</c>, <c>$3</c> hour, <c>$4</c> minute.
    /// <para><c>jsonb_set</c> keeps the job's other config keys, and <c>scheduled</c> is not named.</para>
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
    /// Which night each aggregate needing a compression policy gets its FIRST run (#3581): one per night, largest first
    /// by size read from the store (<see cref="AggregateCompressionSizeSql"/>), since a first run compresses the whole
    /// backlog. An aggregate with no chunk past <c>compress_after</c> goes on night zero. Returns <c>(view,
    /// nightOffset)</c> in creation order.
    /// <para>The nights are written into each policy's <c>initial_start</c>, so the plan survives a restart. Ties on
    /// size break on registry order.</para>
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
    /// Holds every aggregate's materialization at one raw chunk of width (#3620). Idempotent and failure-isolated per
    /// aggregate. Returns the number changed. Runs first in <see cref="EnsureAggregateCompressionAsync"/>.
    /// <para>TimescaleDB (2.28.1) sizes a first-level aggregate's chunks at ten times the raw interval, so retention
    /// over-holds (#1958) and compression reaches less. A hierarchical aggregate inherits its parent's width, and all
    /// aggregates exist before this runs, so each is set directly. Existing chunks age out.</para>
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
    /// The per-group-column indexes on <see cref="QueryStoreStatsIntervalHourlyView"/>'s materialization, matched by
    /// shape: a btree on one column then <c>bucket DESC</c>. The bucket-only index stays. Only hypertable indexes are
    /// dropped. Chunk copies are read only to size a drop, by the <c>&lt;chunk&gt;_&lt;parent index&gt;</c> name
    /// truncated to 63 characters (2.28.1 has no catalog edge).
    /// <para>The relation is resolved before any index is deparsed (#7016), else <c>pg_get_indexdef()</c> could run for
    /// every chunk index in the database.</para>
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
    /// Drops the per-column group indexes on <see cref="QueryStoreStatsIntervalHourlyView"/>'s materialization (#3597)
    /// so an existing store matches <see cref="CreateQueryStoreStatsIntervalHourlySql"/>. Idempotent and
    /// failure-isolated per index. Returns the number dropped.
    /// <para>A drop because <c>create_group_indexes</c> applies only at CREATE and a recreate would discard the
    /// materialization. Runs before <see cref="EnsureAggregateCompressionAsync"/>. A refresh in flight wins under
    /// <see cref="IntervalDedupIndexDropLockTimeout"/> and the next start retries.</para>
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
    /// Puts every continuous aggregate on the compression ladder (#3581): columnar compression and a once-a-day policy,
    /// first runs one per night largest first, converging any policy on different values. Idempotent and
    /// failure-isolated per aggregate. Returns the number of aggregates with a policy in place afterwards.
    /// <para>Runs AFTER <see cref="EnsureContinuousAggregatesAsync"/>. Each aggregate narrows its chunk width (#3620)
    /// and enables compression before <c>add_compression_policy</c>, so a failed ALTER never attaches a policy.</para>
    /// <para><see cref="ConvergeCompressionScheduleAsync(NpgsqlConnection, ILogger, CancellationToken)"/> skips these
    /// jobs, which it would retune to the hourly tick. The stuck-job check uses <see cref="StuckRunningBound"/> for
    /// them.</para>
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
    /// Each frozen rollup's compression job and uncompressed chunk count, of ANY age: a chunk younger than
    /// <c>compress_after</c> must count, or <see cref="ShouldDrainFrozenDailyCompression"/> removes the policy while it
    /// waits. Scoped by name to <see cref="FrozenRollupAggregates"/>.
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
    /// Removes a frozen rollup's compression policy once nothing is left to compress
    /// (<see cref="ShouldDrainFrozenDailyCompression"/>, #3653). The normal ensure loops skip these aggregates. Only
    /// stores built before the freeze have such a policy. Failure-isolated per aggregate.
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
    /// The fleet collection-health rollup's inputs per hour, so the seven-day read does not decompress six of its days
    /// (#3893). Counts, sums and maxes re-aggregate losslessly. <c>latest_run_note</c> (#4812) is
    /// <c>last(x, collection_time)</c>: a collector that lost databases still records SUCCESS, so the note is the only
    /// record.
    /// <para>Frozen predicates (#3698, #1757): this CREATE bakes status literals,
    /// <c>EnumeratedCollectorDriver.AbandonedByNotePredicateSql</c>, <c>EnumeratedCollectorDriver.AbandonedRunPredicateSql</c>,
    /// <c>CollectorRuntimePrecondition.NamedSkipStatusSqlList</c> and <c>PartialDatabaseFailureNote.Marker</c> into
    /// buckets. Changing any means dropping and rebuilding the aggregate.</para>
    /// <para><c>server_id &lt;&gt; 0</c> excludes the fleet-maintenance sentinel.</para>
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
    /// How far back each refresh of <see cref="CollectionHealthHourlyView"/> re-materializes, equal to
    /// <see cref="CollectionHealthRetentionInterval"/>.
    /// <para>It must cover the consumer window: a refresh starting after the watermark jumps it past unrefreshed hours
    /// and leaves permanent holes (#3893). The first run is the backfill. A pin fails if it drops below the consumer
    /// window plus a bucket.</para>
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

    /// <summary>Retention of <see cref="CollectionHealthHourlyView"/>, the same span as
    /// <see cref="CollectionHealthRefreshStartOffset"/>.
    /// <para>Never compressed (#4619): compression stays outside the refresh window plus
    /// <see cref="AggregateCompressMarginSpan"/>, which is past retention, so no chunk becomes eligible before it is
    /// dropped. A pin fails if that changes.</para></summary>
    public const string CollectionHealthRetentionInterval = "8 days";

    /// <summary>
    /// <see cref="CollectionHealthHourlyView"/>'s refresh policy, off the minute grid because the hourly phase grid and
    /// compression band are full (#3698, <see cref="OffGridAggregates"/>).
    /// <para>Finish-to-start with no <c>initial_start</c>, so its minute drifts into the heaviest refresh window. That
    /// is fine only while the refresh is cheap (#3893, else #3892). Refresh converges skip it (#3012, #3745).</para>
    /// </summary>
    public static string AddCollectionHealthRefreshPolicySql()
        => AddContinuousAggregatePolicySql(
            CollectionHealthHourlyView,
            CollectionHealthRefreshStartOffset,
            CollectionHealthRefreshScheduleInterval,
            CollectionHealthRefreshScheduleInterval,
            phaseMinutes: null);

    /// <summary>
    /// The one refresh of <see cref="CollectionHealthHourlyView"/>'s whole window after a rebuild (#4812), over the
    /// same window as its policy, so the watermark lands where the policy puts it. The rebuild leaves the view WITH NO
    /// DATA.
    /// <para>The policy launches at once (no <c>initial_start</c>), so the two can collide: TimescaleDB raises
    /// <c>55P03</c> (<see cref="RollupBackfill.ConcurrentRefreshSqlState"/>) instead of waiting, logged at
    /// Information.</para>
    /// <para>Runs only when the view exists in the composer's shape
    /// (<see cref="CollectionHealthRollupSupport.RollupProbeSql"/>) and has no watermark
    /// (<see cref="CollectionHealthRollupSupport.WatermarkSql"/>). Any failure is left to the policy and reads stay
    /// exact from raw.</para>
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
    /// A <c>DO</c> block giving a fresh migrate the index a store upgraded through V152 keeps, for one
    /// <paramref name="column"/> on <paramref name="view"/> (see <see cref="KeptIndexesSql(string, string[])"/>).
    /// <para>The <c>CREATE INDEX</c> is unnamed and goes through the view: a materialization name can be generated
    /// (#4503), and naming <c>_timescaledb_internal</c> needs CREATE on it, which a non-superuser owner lacks
    /// (#9691).</para>
    /// <para>Idempotent by a catalog shape check (two-key btree on column then <c>bucket DESC</c>), since a second
    /// unnamed create would add another index. A missing view is skipped.</para>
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
    /// Holds an off-grid aggregate's materialization at <see cref="OffGridMaterializationChunkIntervalSpanFor"/>: one
    /// raw chunk (#3620), or 30 days for the CPU rollups (#10585). Runs between CREATE and the policy (#3893), since
    /// TimescaleDB defaults to ten raw chunks, the width governs only chunks created after the call, and the policy's
    /// first run creates them.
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
    /// chunks itself (#10634, #10663). True when the width is set or the view is not off-grid. On a lock timeout it
    /// warns (ending with <paramref name="retry"/>) and returns false, and the caller skips its write, which would make
    /// default-width chunks. Caller cancellation goes through.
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
    /// The materialization chunk width of an off-grid aggregate: one raw chunk
    /// (<see cref="MaterializationChunkIntervalSpan"/>, #3893), except the hourly CPU rollups, which take
    /// <see cref="CpuHourlyRollup.MaterializationChunkDays"/> days (#10585) because their long retention would
    /// otherwise make a chunk per day.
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
