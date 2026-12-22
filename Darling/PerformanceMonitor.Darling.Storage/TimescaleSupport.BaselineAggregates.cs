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
    /* ─────────────────────────── continuous aggregates (query acceleration) ─────────────────────────── */

    /// <summary>The hourly continuous-aggregate view names: query-acceleration rollups for the two tables that dominate the store
    /// (query_stats, procedure_stats). Custom Views composer panels over them do <c>date_trunc('hour', collection_time)</c> +
    /// <c>SUM(delta_*)</c> GROUP BY a dimension, and these materialize that shape so data older than the ~2-day hot window reads the rollup
    /// instead of raw per-sweep rows. Not retention: raw still exists for the hot window.</summary>
    /* -- Baseline tier (#1757) ---------------------------------------------------------------------
       The anomaly baseline asks for BaselineWindowDays (30) of history bucketed by hour-of-day x
       day-of-week; tiered retention shrank raw to 4 days. That is a CORRECTNESS regression, not a speed
       one: seven day-of-week buckets cannot be filled from four days, so on every tiered store the
       thresholds still compute, just on a fraction of the intended history and with no error at all.

       These aggregates are the baseline's own supply. THE HOURLY BUCKET IS PURELY A PARTITIONING AND
       RETENTION KEY; collection_time CARRIES THE GRAIN -- which is why every one of them groups by
       time_bucket AND collection_time. Do not "simplify" the double GROUP BY away: collapsing to the
       hourly bucket changes the unit of observation from one collection snapshot to one hour, which is a
       different statistic at a different scale, and STDDEV_SAMP cannot be reconstructed from hourly sums
       at all (the hourly tier stores no sum-of-squares). Preserving collection_time is exactly what makes
       the provider's AVG / STDDEV_SAMP / restart-exclusion LAG numerically identical to the raw path.

       Each aggregate materializes its families' per-collection collapse with their row-level filters
       INSIDE. Baking is safe because every baseline filter is a literal constant or an immutable sanity
       bound -- the provider takes no settings dependency at all, so nothing here can freeze a configurable
       behavior. The restart-exclusion prior_* predicates deliberately stay in the provider: they apply
       AFTER the collapse, over the collapsed series. Since #3653 the perfmon and wait-stats supplies also
       bake in the collector's own restart verdict (sample_interval_seconds IS DISTINCT FROM 0) and carry the
       interval, so for a collection with a measured interval the provider's prior_* heuristic is redundant
       and is applied only to pre-column (NULL-interval) collections -- see SupersededBaselineRelations for
       why that took a new aggregate under a new name rather than an edit.

       file_io is the one family whose unit is NOT the collection: IoLatency averages a per-FILE ratio
       across file rows, so a per-collection total would be a different statistic. It stores that ratio's
       SUFFICIENT STATISTICS instead (sum, sum of squares, count), from which AVG and STDDEV_SAMP
       reconstruct exactly. */

    /// <summary>Baseline-tier retention horizon. MUST stay at or above <c>BaselineMath.BaselineWindowDays</c>
    /// (30) or #1757 silently returns; Darling.Tests pins that relation, because Storage cannot reference
    /// Analysis. 35 days gives the window five days of headroom so a drop can never eat its edge.</summary>
    public const string BaselineRetentionInterval = "35 days";

    /// <summary>The INTERVAL-HONEST perfmon and wait-stats baseline supplies (#3653, A6): the registered,
    /// live relations. "interval" names the <c>sample_interval_seconds</c> column they carry and filter on — the
    /// collector's own per-row verdict on whether a delta was knowable — and has nothing to do with the Query
    /// Store <c>runtime_stats_interval</c> that <see cref="QueryStoreStatsIntervalHourlyView"/> is named for.</summary>
    public const string PerfmonIntervalBaselineView = "perfmon_interval_baseline";
    public const string WaitStatsIntervalBaselineView = "wait_stats_interval_baseline";

    /// <summary>The cadence wait-stats baseline supply (#8106), successor of <see cref="WaitStatsIntervalBaselineView"/>. Its
    /// <c>sample_interval_seconds</c> is the collection's shortest interval, so a wait type that returns after missed passes does not
    /// divide its siblings' deltas. A continuous aggregate's query cannot change in place, so this is a new relation. The interval supply
    /// retires through <see cref="SupersededBaselineRelations"/>.</summary>
    public const string WaitStatsCadenceBaselineView = "wait_stats_cadence_baseline";

    /// <summary>The daily wait totals rollup (#8549): per server, per UTC day, per stored wait type, the summed positive
    /// <c>delta_wait_time_ms</c>. Read by <c>DailySummarySql</c>'s <c>wait_per_spelling</c> part for the closed days it holds, so a
    /// 30-day Daily Summary no longer sums a month of raw <c>wait_stats</c>. A continuous aggregate (materialized only) on a
    /// TimescaleDB store, a plain view over the same select elsewhere. OFF the hourly phase grid: see <see cref="OffGridAggregates"/>.</summary>
    public const string WaitStatsDailyView = "wait_stats_daily";

    /// <summary>The hourly wait totals rollup (#8824): per server, UTC hour and stored wait type, the summed positive
    /// <c>delta_wait_time_ms</c>. <c>DailySummarySql</c> reads it for the hours <see cref="WaitStatsDailyView"/> does not hold yet, so it
    /// keeps only those days (<see cref="WaitStatsHourlyRetentionInterval"/>). A continuous aggregate (materialized only) on a
    /// TimescaleDB store, a plain view elsewhere. Off the hourly phase grid: see <see cref="OffGridAggregates"/>.</summary>
    public const string WaitStatsHourlyView = "wait_stats_hourly";

    /// <summary>How long <see cref="WaitStatsHourlyView"/> keeps its buckets (#8824): one day past the four days of refresh window
    /// (<see cref="DailyRefreshStartOffset"/>), so a retention drop never outruns a refresh. The daily rollup holds everything older.</summary>
    public const string WaitStatsHourlyRetentionInterval = "5 days";

    /// <summary>How long the hourly CPU rollups (<see cref="CpuHourlyRollup.SqlServerView"/>, <see cref="CpuHourlyRollup.PostgresView"/>)
    /// keep their buckets (#10530): <see cref="CpuHourlyRollup.RetentionInterval"/>, named here so the retention summary line reads it
    /// beside every other horizon the sweep applies.</summary>
    public const string CpuHourlyRollupRetentionInterval = CpuHourlyRollup.RetentionInterval;

    /// <summary>How long the grant-only hourly rollup (<see cref="GrantHourlyRollup.View"/>) keeps its buckets (#11213): <see cref="GrantHourlyRollup.RetentionInterval"/>, named here so the retention summary line reads it
    /// beside every other horizon the sweep applies.</summary>
    public const string GrantHourlyRollupRetentionInterval = GrantHourlyRollup.RetentionInterval;

    /// <summary>How long the pick hourly rollup (<see cref="PickHourlyRollup.View"/>) keeps its buckets (#11213): <see cref="PickHourlyRollup.RetentionInterval"/>.</summary>
    public const string PickHourlyRollupRetentionInterval = PickHourlyRollup.RetentionInterval;

    /// <summary>The oldest run per server per UTC day (#8549): <c>min(run_datetime)</c> of <c>job_history</c>, read by the Job History
    /// time range picker's "Data starts" note. A continuous aggregate (materialized only) where <c>job_history</c> is a hypertable, a
    /// plain view elsewhere. Off the hourly phase grid: see <see cref="OffGridAggregates"/>. <c>DarlingRetention</c> drops its buckets
    /// with the raw chunks.</summary>
    public const string JobHistoryOldestDailyView = "job_history_oldest_daily";

    /// <summary>
    /// The superseded perfmon and wait-stats baseline supplies (#1757 shape, replaced by #3653). Not in
    /// <see cref="BaselineAggregates"/>, so the ensure sweep, phase grid and retention list ignore them. They hold up to
    /// <see cref="BaselineRetentionInterval"/> of history their successors lack, so <see cref="SupersededBaselineRelations"/> retires
    /// them by a coverage condition and <c>PgBaselineProvider</c> reads them for the part of its window the successor does not reach.
    /// </summary>
    public const string LegacyPerfmonBaselineView = "perfmon_baseline";
    public const string LegacyWaitStatsBaselineView = "wait_stats_baseline";

    public const string SessionStatsBaselineView = "session_stats_baseline";
    public const string QueryStatsBaselineView = "query_stats_baseline";
    public const string BlockedProcessBaselineView = "blocked_process_baseline";
    public const string DeadlockBaselineView = "deadlock_baseline";
    /// <summary>#7588: the DMV blocking snapshot baseline, the Blocking spike's history when the window counted snapshot rows
    /// (RDS, Azure, or any window with no blocked process report). A PLAIN view over the raw table, never an aggregate: see
    /// <see cref="PlainBaselineViews"/>.</summary>
    public const string DmvBlockingBaselineView = "dmv_blocking_baseline";
    public const string MemoryBaselineView = "memory_baseline";

    /// <summary>BatchRequests baseline supply (#3653 A6/A10). The counter_name and non-negative filters bake in, and so does the
    /// collector's knowability verdict: <c>sample_interval_seconds IS DISTINCT FROM 0</c> drops rows whose delta was never knowable
    /// (first sighting, counter reset, a gap past the policy), stored as 0 (<c>CollectorDeltaCalculator</c>). NULL means never recorded
    /// (kept, the provider's magnitude heuristic guards it), n means measured.
    /// <para>The interval is <c>max(sample_interval_seconds)</c> over the collection, so the provider divides by the measured interval
    /// instead of <c>LAG(collection_time)</c> as over <see cref="LegacyCreatePerfmonBaselineSql"/>.</para>
    /// <para>One row per collection is a property of the DMV (Batch Requests/sec is a single instance), and sum() over a one-row group
    /// is exact either way.</para></summary>
    public const string CreatePerfmonIntervalBaselineSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.perfmon_interval_baseline
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    server_id,
    time_bucket('1 hour', collection_time) AS bucket,
    collection_time,
    sum(delta_cntr_value) AS delta_cntr_value,
    max(sample_interval_seconds) AS sample_interval_seconds
FROM collect.perfmon_stats
WHERE counter_name = 'Batch Requests/sec'
AND   delta_cntr_value >= 0
AND   sample_interval_seconds IS DISTINCT FROM 0
GROUP BY server_id, bucket, collection_time
WITH NO DATA";

    /// <summary>The superseded (#8106) WaitStats and WaitMsPerSec baseline supply (#3653 A6/A10), as stores that ran a build between
    /// #3698 and #8106 carry it. Retained, not registered, like <see cref="LegacyCreateWaitStatsBaselineSql"/>: the live retirement test
    /// builds its fixture from this text and <c>PgBaselineProvider</c>'s legacy wait arms are written against it. Both families share this
    /// source and row-level filter (delta_wait_time_ms >= 0 AND sample_interval_seconds IS DISTINCT FROM 0), which Darling.Tests pins.
    /// <para>The interval filter is the collector's knowability verdict (see <see cref="CreatePerfmonIntervalBaselineSql"/>): a restart
    /// collection, whose every row is (0, 0), yields no row instead of a <c>total_wait_ms = 0</c> sample that skews the mean and stddev
    /// (#3653 A6). The interval is <c>max</c> over the collection's rows, falling back to <c>LAG(collection_time)</c> only for
    /// pre-column collections.</para></summary>
    public const string CreateWaitStatsIntervalBaselineSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.wait_stats_interval_baseline
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    server_id,
    time_bucket('1 hour', collection_time) AS bucket,
    collection_time,
    sum(delta_wait_time_ms) AS total_wait_ms,
    max(sample_interval_seconds) AS sample_interval_seconds
FROM collect.wait_stats
WHERE delta_wait_time_ms >= 0
AND   sample_interval_seconds IS DISTINCT FROM 0
GROUP BY server_id, bucket, collection_time
WITH NO DATA";

    /// <summary>WaitStats and WaitMsPerSec baseline supply (#8106): the shape, filter and grain of
    /// <see cref="CreateWaitStatsIntervalBaselineSql"/> (Darling.Tests pins the shared filter). <c>sample_interval_seconds</c> is the
    /// collection's cadence, the shortest interval any row measured: a wait type that returns after missed passes stores several
    /// cadences, and the longest divided every sibling's delta by it (#8106). Over the cadence the baseline total equals the sum of its
    /// parts.</summary>
    public const string CreateWaitStatsCadenceBaselineSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.wait_stats_cadence_baseline
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    server_id,
    time_bucket('1 hour', collection_time) AS bucket,
    collection_time,
    sum(delta_wait_time_ms) AS total_wait_ms,
    min(sample_interval_seconds) AS sample_interval_seconds
FROM collect.wait_stats
WHERE delta_wait_time_ms >= 0
AND   sample_interval_seconds IS DISTINCT FROM 0
GROUP BY server_id, bucket, collection_time
WITH NO DATA";

    /// <summary>The daily wait totals rollup (#8549), <see cref="WaitStatsDailyView"/>. Key (server_id, bucket, wait_type), keeping the
    /// stored spelling so the Daily Summary's <c>rtrim(wait_type)</c> merge stays where it is. The filter and sum are the Daily
    /// Summary's own <c>wait_per_spelling</c>, and <c>time_bucket('1 day')</c> equals <c>date_trunc('day', collection_time)</c> on the
    /// naive-UTC column. <c>materialized_only = true</c>: the read takes the rollup for closed days and raw for the rest.
    /// <c>WITH NO DATA</c>: the policy and backfill come from the ensure sweep.</summary>
    public const string CreateWaitStatsDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.wait_stats_daily
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT
    server_id,
    time_bucket('1 day', collection_time) AS bucket,
    wait_type,
    sum(delta_wait_time_ms) AS delta_wait_time_ms
FROM collect.wait_stats
WHERE delta_wait_time_ms > 0
GROUP BY server_id, bucket, wait_type
WITH NO DATA";

    /// <summary>The plain view <see cref="WaitStatsDailyView"/> is on a store whose <c>wait_stats</c> is not a hypertable (no
    /// TimescaleDB, or a fresh store before its conversion): the same select with <c>date_trunc('day')</c> for <c>time_bucket</c>. The
    /// ensure sweep drops it for the aggregate once the table is a hypertable. It holds the open day too, which reads the same rows
    /// the raw statement would.</summary>
    public const string CreateWaitStatsDailyFallbackViewSql = @"CREATE OR REPLACE VIEW collect.wait_stats_daily AS
SELECT
    server_id,
    date_trunc('day', collection_time) AS bucket,
    wait_type,
    sum(delta_wait_time_ms) AS delta_wait_time_ms
FROM collect.wait_stats
WHERE delta_wait_time_ms > 0
GROUP BY server_id, date_trunc('day', collection_time), wait_type";

    /// <summary><see cref="WaitStatsDailyView"/>'s refresh policy (#8549): the daily tier's window (<see cref="DailyRefreshStartOffset"/>)
    /// with the hourly tier's <see cref="HourlyRefreshScheduleInterval"/> as both <c>schedule_interval</c> and <c>end_offset</c>
    /// (<see cref="ScheduleIntervalDoublesAsEndOffset"/>). A day materializes once whole inside <c>[now - 4 days, now - 1 hour]</c>, so
    /// yesterday lands at the first run after 01:00 UTC, where the daily tier's one-day end offset left it raw another day. The window
    /// minus one hour still exceeds the two buckets TimescaleDB requires. Only this aggregate: other policies keep their own offsets.</summary>
    public static string AddWaitStatsDailyRefreshPolicySql()
        => AddContinuousAggregatePolicySql(
            WaitStatsDailyView,
            DailyRefreshStartOffset,
            HourlyRefreshScheduleInterval,
            HourlyRefreshScheduleInterval,
            phaseMinutes: null,
            bucketsPerBatch: DailyRefreshBucketsPerBatch);

    /// <summary>The hourly wait totals rollup (#8824), <see cref="WaitStatsHourlyView"/>: <see cref="CreateWaitStatsDailySql"/> at hour
    /// grain (<c>time_bucket('1 hour')</c> equals <c>date_trunc('hour', collection_time)</c> on the naive-UTC column).
    /// <c>materialized_only = true</c>: the read takes an hour from the rollup when it holds it, raw otherwise. <c>WITH NO DATA</c>: the
    /// refresh policy comes from the ensure sweep.</summary>
    public const string CreateWaitStatsHourlySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.wait_stats_hourly
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT
    server_id,
    time_bucket('1 hour', collection_time) AS bucket,
    wait_type,
    sum(delta_wait_time_ms) AS delta_wait_time_ms
FROM collect.wait_stats
WHERE delta_wait_time_ms > 0
GROUP BY server_id, bucket, wait_type
WITH NO DATA";

    /// <summary>The plain view <see cref="WaitStatsHourlyView"/> is on a store whose <c>wait_stats</c> is not a hypertable (no
    /// TimescaleDB, or a fresh store before its conversion): the same select with <c>date_trunc('hour')</c> for <c>time_bucket</c>. The
    /// ensure sweep drops it for the aggregate once the table is a hypertable. It holds every hour, which reads the same rows the raw
    /// statement would.</summary>
    public const string CreateWaitStatsHourlyFallbackViewSql = @"CREATE OR REPLACE VIEW collect.wait_stats_hourly AS
SELECT
    server_id,
    date_trunc('hour', collection_time) AS bucket,
    wait_type,
    sum(delta_wait_time_ms) AS delta_wait_time_ms
FROM collect.wait_stats
WHERE delta_wait_time_ms > 0
GROUP BY server_id, date_trunc('hour', collection_time), wait_type";

    /// <summary><see cref="WaitStatsHourlyView"/>'s refresh policy (#8824): the schedule and end offset of
    /// <see cref="WaitStatsDailyView"/> (see <see cref="ScheduleIntervalDoublesAsEndOffset"/>) over <see cref="DailyRefreshStartOffset"/>
    /// of window: the open day plus the days the daily refresh can lag. A late row invalidates its bucket and the next run re-sums it.</summary>
    public static string AddWaitStatsHourlyRefreshPolicySql()
        => AddContinuousAggregatePolicySql(
            WaitStatsHourlyView,
            DailyRefreshStartOffset,
            HourlyRefreshScheduleInterval,
            HourlyRefreshScheduleInterval,
            phaseMinutes: null);

    /// <summary>The oldest-run rollup (#8549), <see cref="JobHistoryOldestDailyView"/>. Key (server_id, bucket). The value is the
    /// smallest <c>run_datetime</c> (the server's wall clock as stored, NULLs ignored) among that server's rows collected that UTC day.
    /// A first collection copies msdb's history, so it can be months older than the bucket's day. <c>materialized_only = true</c> and
    /// <c>WITH NO DATA</c> as for <see cref="CreateWaitStatsDailySql"/>.</summary>
    public const string CreateJobHistoryOldestDailySql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.job_history_oldest_daily
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT
    server_id,
    time_bucket('1 day', collection_time) AS bucket,
    min(run_datetime) AS oldest_run_datetime
FROM collect.job_history
GROUP BY server_id, bucket
WITH NO DATA";

    /// <summary>The plain view <see cref="JobHistoryOldestDailyView"/> is on a store whose <c>job_history</c> is not a hypertable (no
    /// TimescaleDB, or a fresh store before its conversion). Nothing reads it for the note there: the note's reader finds a plain view
    /// by its catalog entry and reads the ordered one-row probe on <c>idx_job_history_server_run</c>, which is exact and fast on an
    /// uncompressed table. The ensure sweep drops it for the aggregate once the table is a hypertable.</summary>
    public const string CreateJobHistoryOldestDailyFallbackViewSql = @"CREATE OR REPLACE VIEW collect.job_history_oldest_daily AS
SELECT
    server_id,
    date_trunc('day', collection_time) AS bucket,
    min(run_datetime) AS oldest_run_datetime
FROM collect.job_history
GROUP BY server_id, date_trunc('day', collection_time)";

    /// <summary><see cref="JobHistoryOldestDailyView"/>'s refresh policy (#8549): <see cref="WaitStatsDailyView"/>'s windows exactly (four
    /// days back, the hourly interval as both schedule and end offset), for the same reason: a day is materialized once it is whole and
    /// closed, the open day is never in the rollup, and a row that arrives for an already materialized day inside the four days
    /// invalidates its bucket for the next run.</summary>
    public static string AddJobHistoryOldestDailyRefreshPolicySql()
        => AddContinuousAggregatePolicySql(
            JobHistoryOldestDailyView,
            DailyRefreshStartOffset,
            HourlyRefreshScheduleInterval,
            HourlyRefreshScheduleInterval,
            phaseMinutes: null,
            bucketsPerBatch: DailyRefreshBucketsPerBatch);

    /// <summary>The superseded BatchRequests supply, as pre-#3653 stores carry it: no interval filter, so a restart's fabricated zero counts
    /// as a quiet sample, and no interval column, so the provider derived one from <c>LAG(collection_time)</c>. Retained, not registered: it
    /// records what <see cref="LegacyPerfmonBaselineView"/> computes, is the text the live retirement test builds its fixture from, and is
    /// what <c>PgBaselineProvider</c>'s legacy arm is written against.</summary>
    public const string LegacyCreatePerfmonBaselineSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.perfmon_baseline
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    server_id,
    time_bucket('1 hour', collection_time) AS bucket,
    collection_time,
    sum(delta_cntr_value) AS delta_cntr_value
FROM collect.perfmon_stats
WHERE counter_name = 'Batch Requests/sec'
AND   delta_cntr_value >= 0
GROUP BY server_id, bucket, collection_time
WITH NO DATA";

    /// <summary>The SUPERSEDED WaitStats/WaitMsPerSec supply (#1757 shape; see <see cref="LegacyCreatePerfmonBaselineSql"/>
    /// for why the text is retained). Its <c>delta_wait_time_ms >= 0</c> filter admits the restart
    /// collection's zeros, which is the defect #3653 A6 records.</summary>
    public const string LegacyCreateWaitStatsBaselineSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.wait_stats_baseline
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    server_id,
    time_bucket('1 hour', collection_time) AS bucket,
    collection_time,
    sum(delta_wait_time_ms) AS total_wait_ms
FROM collect.wait_stats
WHERE delta_wait_time_ms >= 0
GROUP BY server_id, bucket, collection_time
WITH NO DATA";

    /// <summary>SessionCount baseline supply -- total connections per collection.</summary>
    public const string CreateSessionStatsBaselineSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.session_stats_baseline
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    server_id,
    time_bucket('1 hour', collection_time) AS bucket,
    collection_time,
    sum(connection_count) AS total_connections
FROM collect.session_stats
GROUP BY server_id, bucket, collection_time
WITH NO DATA";

    /// <summary>QueryDuration baseline supply -- the family that reported #1757, and the expensive collapse:
    /// millions of per-query rows become one row per collection_time.</summary>
    public const string CreateQueryStatsBaselineSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.query_stats_baseline
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    server_id,
    time_bucket('1 hour', collection_time) AS bucket,
    collection_time,
    sum(delta_elapsed_time) AS total_elapsed
FROM collect.query_stats
WHERE delta_execution_count > 0
AND   delta_elapsed_time >= 0
GROUP BY server_id, bucket, collection_time
WITH NO DATA";

    /// <summary>Blocking and BlockingPerMinute baseline supply: both families share this source and row-level filter. Both are compared
    /// with series that leave a parallel query's self-waits out (<see cref="PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql"/>,
    /// #6663, #6705), so the baseline leaves them out too (#6690), or it reads high and under-flags real blocking. Event counts per
    /// collection re-aggregate to either shape.
    /// <see cref="DropStaleContinuousAggregatesAsync(NpgsqlConnection, ILogger?, CancellationToken)"/> rebuilds an aggregate built
    /// without the filter (#6690).</summary>
    public const string CreateBlockedProcessBaselineSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.blocked_process_baseline
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    server_id,
    time_bucket('1 hour', collection_time) AS bucket,
    collection_time,
    count(*) AS event_count
FROM collect.blocked_process_reports
WHERE " + PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql + @"
GROUP BY server_id, bucket, collection_time
WITH NO DATA";

    /// <summary>The blocking baseline for the DMV snapshot arm (#7588). The Blocking spike counts blocked process reports, or snapshot
    /// rows when the window holds no report, and each arm is judged against its own history. Same shape and self-wait filter as
    /// <see cref="CreateBlockedProcessBaselineSql"/>, over <c>dmv_blocking_snapshots</c>. Written as aggregate text so
    /// <see cref="CreateBaselineFallbackViewSql"/> derives the view, but never created as an aggregate: another hourly refresh would
    /// leave the heaviest refresh window 4 s of headroom.</summary>
    public const string CreateDmvBlockingBaselineSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.dmv_blocking_baseline
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    server_id,
    time_bucket('1 hour', collection_time) AS bucket,
    collection_time,
    count(*) AS event_count
FROM collect.dmv_blocking_snapshots
WHERE " + PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql + @"
GROUP BY server_id, bucket, collection_time
WITH NO DATA";

    /// <summary>Deadlock baseline supply -- event counts per collection, same shape as blocking.</summary>
    public const string CreateDeadlockBaselineSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.deadlock_baseline
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    server_id,
    time_bucket('1 hour', collection_time) AS bucket,
    collection_time,
    count(*) AS event_count
FROM collect.deadlocks
GROUP BY server_id, bucket, collection_time
WITH NO DATA";

    /// <summary>Memory baseline supply -- the pressure ratio, server-level so one row per collection. The
    /// target > 0 filter bakes in, and the ratio is computed here so the provider averages the same numbers
    /// the raw path averaged.</summary>
    public const string CreateMemoryBaselineSql = @"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.memory_baseline
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT
    server_id,
    time_bucket('1 hour', collection_time) AS bucket,
    collection_time,
    avg(total_server_memory_mb::DOUBLE PRECISION / NULLIF(target_server_memory_mb::DOUBLE PRECISION, 0) * 100) AS memory_pressure_pct
FROM collect.memory_stats
WHERE target_server_memory_mb > 0
GROUP BY server_id, bucket, collection_time
WITH NO DATA";

    /// <summary>
    /// One-time backfill of the baseline aggregates (#1757). They are created WITH NO DATA and the refresh policy re-materializes only
    /// <see cref="HourlyRefreshStartOffset"/>, so without this they hold about a day.
    /// <para>Coverage-gated: it compares the oldest bucket with the oldest raw row and refreshes only the gap, a no-op on later starts.</para>
    /// <para>Runs outside a transaction because refresh_continuous_aggregate cannot run inside one, and is failure-isolated per
    /// aggregate (logged). Must run after <see cref="EnsureContinuousAggregatesAsync"/>.</para>
    /// </summary>
    public static async Task<int> BackfillBaselineAggregatesAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var backfilled = 0;

        foreach (var (_, view) in BaselineAggregates)
        {
            try
            {
                var source = SourceTableFor(view);

                /* Coverage off the materialization hypertable when there is one (#3653): through the view a
                   fresh WITH NO DATA aggregate reports raw's whole reach and the gate never fires on the start
                   that created it — see BaselineBackfillProbeSql. */
                var probeSql = BaselineBackfillProbeSql(view, source, await ResolveMaterializationAsync(connection, view, cancellationToken));

                DateTime? sourceOldest = null;
                DateTime? coverageOldest = null;
                DateTime? needFrom = null;
                using (var probe = new NpgsqlCommand(probeSql, connection) { CommandTimeout = SetupTimeoutSeconds })
                {
                    /* Kind-Unspecified so Npgsql sends `timestamp`, not `timestamptz`: the horizon is
                       compared against collection_time, which is naive UTC. */
                    probe.Parameters.AddWithValue(
                        DateTime.SpecifyKind(DateTime.UtcNow - BaselineRetentionSpan, DateTimeKind.Unspecified));

                    await using var reader = await probe.ExecuteReaderAsync(cancellationToken);

                    if (await reader.ReadAsync(cancellationToken))
                    {
                        sourceOldest = reader.IsDBNull(0) ? null : reader.GetDateTime(0);
                        coverageOldest = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
                        needFrom = reader.IsDBNull(2) ? null : reader.GetDateTime(2);
                    }
                }

                /* Nothing in the source: a fresh store has no history to materialize. */
                if (sourceOldest is null || needFrom is null)
                {
                    continue;
                }

                /* Already reaches at least as far back as we need. This is what makes the pass converge to a
                   no-op instead of re-refreshing on every start. */
                if (coverageOldest is not null && coverageOldest <= needFrom)
                {
                    continue;
                }

                /* #6705: an EMPTY materialization over a raw table that holds rows is a rebuilt (or first-built)
                   aggregate, and it is about to hold only what raw still holds. Say where that begins BEFORE the refresh. */
                if (view == BlockedProcessBaselineView && coverageOldest is null)
                {
                    await TryRecordBlockedBaselineSupplyFloorAsync(connection, logger, cancellationToken);
                }

                var after = await RefreshFromAsync(connection, view, needFrom.Value, force: false, cancellationToken);

                /* VERIFY, DO NOT ASSUME -- the failure this guards is SILENT. On a CAGG that has just been
                   created the plain refresh is enough: creation writes an infinite [-infinity, +infinity]
                   invalidation ("initially, everything is invalid") and WITH NO DATA does not skip it, so the
                   whole pre-existing history is materialized on the first pass. What the plain refresh cannot
                   be trusted to repair is the SECOND pass: a refresh CONSUMES invalidations as it goes, so an
                   earlier backfill cut short by a shutdown can leave a region un-materialized whose
                   invalidation entries are already gone, and a later plain refresh then no-ops over the hole
                   and reports success. The forced form ignores the invalidation log and batches every bucket
                   in range, which is what actually repairs that. Escalate only on evidence: it is strictly
                   more work, and `force` only exists from TimescaleDB 2.18 (an older bring-your-own store
                   raises 42883 here, which the per-aggregate catch reports rather than crashing the pass). */
                if (after is null || after > needFrom)
                {
                    logger?.LogInformation(
                        "TimescaleDB: {View} still starts at {After} after a plain refresh from {NeedFrom}; escalating to a forced refresh.",
                        view, after, needFrom);
                    after = await RefreshFromAsync(connection, view, needFrom.Value, force: true, cancellationToken);
                }

                backfilled++;
                logger?.LogInformation(
                    "TimescaleDB: backfilled baseline aggregate {View} from {NeedFrom} (now starts at {After}) -- it covered from {CoverageOldest} but {Source} reaches back to {SourceOldest}.",
                    view, needFrom, after, coverageOldest, source, sourceOldest);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* Worse than it sounds, which is why it logs loudly: with real-time aggregation the watermark
                   is a HARD PARTITION (materialized WHERE time < watermark UNION ALL raw WHERE time >=
                   watermark), so an un-materialized region older than the watermark returns nothing from
                   EITHER branch -- raw is excluded by construction. A failed backfill is not "reads raw
                   instead", it is a hole. Still isolated per aggregate: one failure must not take down the
                   pass, and the coverage gate retries it on the next start. */
                logger?.LogWarning(
                    "Baseline aggregate {View} backfill FAILED -- its baselines are computed from a short window until this succeeds, and history older than its watermark reads as absent rather than falling back to raw: {Message}",
                    view, ex.Message);
            }
        }

        return backfilled;
    }

    /// <summary>
    /// The coverage probe for <see cref="WaitStatsDailyView"/>'s backfill (#8549): the raw table's oldest row, the materialization's
    /// oldest bucket, and the first UTC midnight at or after the oldest raw row inside the retention horizon ($1). A whole-day window
    /// never materializes the day holding the oldest row, so asking for it would leave the gate open on every start.
    /// </summary>
    public static string WaitStatsDailyBackfillProbeSql((string Schema, string Name)? materialization)
        => DailyBackfillProbeSql(WaitStatsDailyView, "wait_stats", materialization);

    /// <summary>The probe behind <see cref="WaitStatsDailyBackfillProbeSql"/> and <see cref="JobHistoryOldestDailyBackfillProbeSql"/>:
    /// the same three columns for any daily aggregate over <paramref name="source"/>'s <c>collection_time</c>.</summary>
    private static string DailyBackfillProbeSql(string view, string source, (string Schema, string Name)? materialization)
    {
        var coverage = materialization is { } m
            ? $"{QuoteIdentifier(m.Schema)}.{QuoteIdentifier(m.Name)}"
            : $"collect.{view}";

        return $@"
SELECT
    (SELECT min(collection_time) FROM collect.{source}) AS source_oldest,
    (SELECT min(bucket) FROM {coverage}) AS coverage_oldest,
    (SELECT CASE WHEN o = date_trunc('day', o) THEN o ELSE date_trunc('day', o) + INTERVAL '1 day' END
     FROM (SELECT GREATEST((SELECT min(collection_time) FROM collect.{source}), $1) AS o) AS x) AS need_from";
    }

    /// <summary>The coverage probe for <see cref="JobHistoryOldestDailyView"/>'s backfill (#8549). The same three columns as
    /// <see cref="WaitStatsDailyBackfillProbeSql"/>, over <c>job_history</c>.</summary>
    public static string JobHistoryOldestDailyBackfillProbeSql((string Schema, string Name)? materialization)
        => DailyBackfillProbeSql(JobHistoryOldestDailyView, "job_history", materialization);

    /// <summary>
    /// Backfills <see cref="WaitStatsDailyView"/> from raw over the days it does not cover yet (#8549), once, on the start that finds it
    /// empty or short. A no-op on the plain view, when raw holds nothing, and once coverage reaches the need. The window ends at
    /// today's UTC midnight: an open-ended refresh would write the open day's partial sums. A failure is logged and the Daily Summary
    /// reads those days from raw.
    /// </summary>
    /// <returns>True when it ran a refresh.</returns>
    public static Task<bool> BackfillWaitStatsDailyAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken = default)
        => BackfillWaitStatsDailyAsync(connection, logger, utcNow, DailyBackfillLockRetryDelay, DailyBackfillLockRetryBound, cancellationToken);

    /// <summary>The same backfill with the lock-wait delay and bound given, so a test runs in seconds (#8549).</summary>
    internal static Task<bool> BackfillWaitStatsDailyAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, TimeSpan lockRetryDelay, TimeSpan lockRetryBound, CancellationToken cancellationToken)
        => BackfillDailyAsync(
            connection, logger, utcNow, WaitStatsDailyView, WaitStatsDailyBackfillProbeSql, BaselineRetentionSpan, sliceDays: null,
            "the Daily Summary reads those closed days from it", "the Daily Summary reads the days it does not hold from raw wait_stats, exactly but slower",
            lockRetryDelay, lockRetryBound, cancellationToken);

    /// <summary>
    /// Backfills <see cref="JobHistoryOldestDailyView"/> from raw (#8549) as <see cref="BackfillWaitStatsDailyAsync"/> does, over all
    /// of raw. It refreshes in <see cref="JobHistoryBackfillSliceDays"/>-day slices from the newest end back, so no refresh decompresses
    /// the whole table and a failure leaves contiguous coverage from today back, which the reader needs because it reads raw for every
    /// day the rollup lacks.
    /// </summary>
    /// <returns>True when it ran a refresh.</returns>
    public static Task<bool> BackfillJobHistoryOldestDailyAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken = default)
        => BackfillDailyAsync(
            connection, logger, utcNow, JobHistoryOldestDailyView, JobHistoryOldestDailyBackfillProbeSql, TimeSpan.FromDays(36500), JobHistoryBackfillSliceDays,
            "the Job History time range picker reads those closed days from it", "the picker's Data starts note reads the days it does not hold from raw job_history, exactly but slower",
            DailyBackfillLockRetryDelay, DailyBackfillLockRetryBound, cancellationToken);

    /// <summary>The slice <see cref="BackfillJobHistoryOldestDailyAsync"/> refreshes per call: seven days, so a month of a large store is five short transactions.</summary>
    public const int JobHistoryBackfillSliceDays = 7;

    private static async Task<bool> BackfillDailyAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, string view,
        Func<(string Schema, string Name)?, string> probeSql, TimeSpan horizon, int? sliceDays,
        string servesText, string failureText, TimeSpan lockRetryDelay, TimeSpan lockRetryBound, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            var materialization = await ResolveMaterializationAsync(connection, view, cancellationToken);
            if (materialization is null)
            {
                return false;
            }

            DateTime? sourceOldest = null;
            DateTime? coverageOldest = null;
            DateTime? needFrom = null;
            using (var probe = new NpgsqlCommand(probeSql(materialization), connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                probe.Parameters.AddWithValue(DateTime.SpecifyKind(utcNow - horizon, DateTimeKind.Unspecified));
                await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
                if (await reader.ReadAsync(cancellationToken))
                {
                    sourceOldest = reader.IsDBNull(0) ? null : reader.GetDateTime(0);
                    coverageOldest = reader.IsDBNull(1) ? null : reader.GetDateTime(1);
                    needFrom = reader.IsDBNull(2) ? null : reader.GetDateTime(2);
                }
            }

            /* Raw holds nothing (#8549): the probe's need_from is then the horizon itself (GREATEST ignores the NULL), which for job_history is
               36,500 days back, about 5,200 seven-day refreshes on every start, and coverage never appears to end the loop. */
            if (sourceOldest is null)
            {
                return false;
            }

            var windowEnd = DateTime.SpecifyKind(utcNow.Date, DateTimeKind.Unspecified);
            if (needFrom is null || needFrom >= windowEnd || (coverageOldest is not null && coverageOldest <= needFrom))
            {
                return false;
            }

            /* #10634: the first slice's refresh creates the materialization's first chunks, at TimescaleDB's default width when the ensure
               sweep's width step failed for this view. A width that cannot be set skips the backfill this start. */
            if (!await TryEnsureOffGridWidthBeforeFirstWriteAsync(connection, logger, view, "the startup backfill", "the next start retries", cancellationToken))
            {
                return false;
            }

            var clock = Stopwatch.StartNew();
            var sliceEnd = windowEnd;
            while (sliceEnd > needFrom.Value)
            {
                var sliceStart = sliceDays is int days && sliceEnd.AddDays(-days) > needFrom.Value
                    ? sliceEnd.AddDays(-days)
                    : needFrom.Value;
                var waited = Stopwatch.StartNew();
                var loggedWait = false;
                while (true)
                {
                    try
                    {
                        using var refresh = new NpgsqlCommand(
                            $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection)
                        {
                            CommandTimeout = BackfillTimeoutSeconds,
                        };
                        refresh.Parameters.AddWithValue(sliceStart);
                        refresh.Parameters.AddWithValue(sliceEnd);
                        await refresh.ExecuteNonQueryAsync(cancellationToken);
                        break;
                    }
                    catch (PostgresException ex) when (
                        string.Equals(ex.SqlState, PostgresErrorCodes.LockNotAvailable, StringComparison.Ordinal)
                        && waited.Elapsed + lockRetryDelay <= lockRetryBound)
                    {
                        /* Another refresh holds the aggregate (#8549), and the policy's four days are not this slice's days, so wait and retry
                           the same slice instead of stepping aside: the policy run ends in seconds. */
                        if (!loggedWait)
                        {
                            loggedWait = true;
                            logger?.LogInformation(
                                "TimescaleDB: {View} is being refreshed by its refresh policy; the backfill (#8549) waits and retries every {Seconds:F0} s.",
                                view, lockRetryDelay.TotalSeconds);
                        }

                        await Task.Delay(lockRetryDelay, cancellationToken);
                    }
                }

                sliceEnd = sliceStart;
            }

            logger?.LogInformation(
                "TimescaleDB: backfilled {View} from {NeedFrom} to {WindowEnd} in {Seconds:F1} s (#8549); {Serves}.",
                view, needFrom, windowEnd, clock.Elapsed.TotalSeconds, servesText);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not backfill {View} (#8549) - {Failure}; the next start retries: {Message}",
                view, failureText, ex.Message);
            return false;
        }
    }

    /// <summary>
    /// The backfill's refresh statement. The bounds are explicitly cast parameters: <c>window_start</c> and <c>window_end</c> are
    /// declared <c>"any"</c>, so an untyped literal leaves PostgreSQL no type to resolve.
    /// <para><paramref name="force"/> is the 4th argument of the 2.28.1 signature. <c>buckets_per_batch</c> and
    /// <c>refresh_newest_first</c> live inside <c>options</c>, and only the policy takes them by name. The defaults suffice: a manual
    /// refresh batches internally.</para>
    /// </summary>
    public static string RefreshContinuousAggregateSql(string view, bool force = false)
        => force
            ? $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, NULL::timestamp, true)"
            : $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, NULL::timestamp)";

    /// <summary>
    /// Refreshes <paramref name="view"/> from <paramref name="from"/> forward and returns the aggregate's oldest bucket afterwards, so the
    /// caller can check the refresh materialized the range instead of trusting a successful CALL.
    /// </summary>
    private static async Task<DateTime?> RefreshFromAsync(
        NpgsqlConnection connection, string view, DateTime from, bool force, CancellationToken cancellationToken)
    {
        using (var refresh = new NpgsqlCommand(RefreshContinuousAggregateSql(view, force), connection)
        {
            CommandTimeout = BackfillTimeoutSeconds,
        })
        {
            refresh.Parameters.AddWithValue(from);
            await refresh.ExecuteNonQueryAsync(cancellationToken);
        }

        using var probe = new NpgsqlCommand($"SELECT min(bucket) FROM collect.{view}", connection)
        {
            CommandTimeout = SetupTimeoutSeconds,
        };
        return await probe.ExecuteScalarAsync(cancellationToken) is DateTime oldest ? oldest : null;
    }

    /// <summary>
    /// The marker that separates a baseline aggregate's CREATE header from its SELECT body. The continuous aggregate and the
    /// plain-PostgreSQL fallback view are built from that one body, so they cannot drift into computing different statistics.
    /// </summary>
    private const string BaselineBodyMarker = "timescaledb.materialized_only = false) AS";

    /// <summary>
    /// The plain-PostgreSQL fallback for a baseline aggregate: the same select, as an ordinary view. Without it a store without
    /// TimescaleDB has no baseline relations, <c>ComputeBaselinesAsync</c> logs "Failed to compute baselines for {metric}" (#1757) and
    /// every family returns an empty baseline. The worker falls back to plain mode whenever the TimescaleDB block fails.
    /// <para><c>time_bucket</c> is the one TimescaleDB-only construct, and for a 1-hour bucket <c>date_trunc('hour', ...)</c> is the
    /// same value, so both shapes keep identical columns.</para>
    /// </summary>
    public static string CreateBaselineFallbackViewSql(string view, string createSql)
    {
        if (createSql is null)
        {
            throw new ArgumentNullException(nameof(createSql));
        }

        var bodyAt = createSql.IndexOf(BaselineBodyMarker, StringComparison.Ordinal);
        var endAt = createSql.LastIndexOf("WITH NO DATA", StringComparison.Ordinal);
        if (bodyAt < 0 || endAt < 0 || endAt <= bodyAt)
        {
            throw new ArgumentException(
                $"'{view}' does not have the expected baseline-aggregate shape, so its plain-PostgreSQL fallback cannot be derived",
                nameof(createSql));
        }

        var body = createSql[(bodyAt + BaselineBodyMarker.Length)..endAt]
            .Replace("time_bucket('1 hour', collection_time)", "date_trunc('hour', collection_time)", StringComparison.Ordinal)
            .Trim();

        return $"CREATE OR REPLACE VIEW collect.{view} AS{Environment.NewLine}{body}";
    }

    /// <summary>
    /// Guarantees every baseline relation exists, filling any gap with an ordinary view over the same select. Returns how many gaps it
    /// filled.
    /// <para>Per view and ungated: a store with the extension can still end up with one gap, because
    /// <see cref="EnsureContinuousAggregatesAsync"/> is failure-isolated per aggregate, and the provider reads these relations by name.</para>
    /// <para>The existence probe makes it safe everywhere: a continuous aggregate is itself a <c>relkind='v'</c> view, so an
    /// unconditional <c>CREATE OR REPLACE VIEW</c> would destroy a materialization. Must run after
    /// <see cref="EnsureContinuousAggregatesAsync"/> so a real aggregate wins the name.</para>
    /// </summary>
    public static async Task<int> EnsureBaselineFallbackViewsAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var filled = 0;

        foreach (var (createSql, view) in BaselineAggregates.Concat(PlainBaselineViews))
        {
            try
            {
                using (var probe = new NpgsqlCommand(BaselineRelationExistsSql(view), connection) { CommandTimeout = SetupTimeoutSeconds })
                {
                    if (await probe.ExecuteScalarAsync(cancellationToken) is true)
                    {
                        /* #6690: the one relation that is "present" and still wrong: a plain view built before the
                           blocking baseline left self-waits out. A plain view has no data to lose, so it is replaced
                           in place; a continuous aggregate is never touched here (the reshape sweep rebuilds it). */
                        if (view == BlockedProcessBaselineView && await IsStalePlainBlockedBaselineViewAsync(connection, cancellationToken))
                        {
                            using var replace = new NpgsqlCommand(CreateBaselineFallbackViewSql(view, createSql), connection)
                            {
                                CommandTimeout = SetupTimeoutSeconds,
                            };
                            await replace.ExecuteNonQueryAsync(cancellationToken);
                            filled++;

                            logger?.LogInformation(
                                "Baseline relation {View} was a plain view that still counted blocking self-waits (#6690) -- replaced it with the filtered select.",
                                view);
                        }

                        continue;
                    }
                }

                using var create = new NpgsqlCommand(CreateBaselineFallbackViewSql(view, createSql), connection)
                {
                    CommandTimeout = SetupTimeoutSeconds,
                };
                await create.ExecuteNonQueryAsync(cancellationToken);
                filled++;

                logger?.LogInformation(
                    "Baseline relation {View} had no continuous aggregate — created it as a plain view so its anomaly baseline still computes (reading raw directly).",
                    view);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Baseline relation {View} is MISSING and could not be backed by a plain view — that metric's anomaly baseline will silently return nothing: {Message}",
                    view, ex.Message);
            }
        }

        return filled;
    }

    /// <summary>
    /// #6690: is <c>collect.blocked_process_baseline</c> a plain view whose select lacks the self-wait filter? A null
    /// <see cref="ResolveMaterializationAsync"/> separates a plain view from an aggregate (also <c>relkind='v'</c>), and the filter is
    /// recognised by its <c>blocking_spid</c> column.
    /// </summary>
    private static async Task<bool> IsStalePlainBlockedBaselineViewAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        if (await ResolveMaterializationAsync(connection, BlockedProcessBaselineView, cancellationToken) is not null)
        {
            return false;
        }

        using var probe = new NpgsqlCommand(
            $"SELECT COALESCE(position('blocking_spid' IN pg_get_viewdef('collect.{BlockedProcessBaselineView}'::regclass)) = 0, false) FROM pg_class WHERE oid = 'collect.{BlockedProcessBaselineView}'::regclass AND relkind = 'v'",
            connection) { CommandTimeout = SetupTimeoutSeconds };
        return await probe.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// #6705 (the #3590 trap): the prefix of the view comment that records where the Blocking baseline's event supply begins.
    /// <see cref="PgBaselineProvider"/> counts a <c>collection_log</c> run with no event as a measured zero, so a day the rebuilt view
    /// cannot back would read as quiet, not missing. The comment holds the instant the rebuild's raw supply begins
    /// (<see cref="RecordBlockedBaselineSupplyFloorAsync"/>), and a rebuild clears it with the view.
    /// </summary>
    public const string BlockedBaselineSupplyFloorPrefix = "supply_floor_utc=";

    private const string SupplyFloorFormat = "yyyy-MM-dd'T'HH:mm:ss";

    /// <summary>The floor a view comment records; null for an absent comment or one that is not a floor.</summary>
    public static DateTime? ParseBlockedBaselineSupplyFloor(string? comment)
        => comment is not null
            && comment.StartsWith(BlockedBaselineSupplyFloorPrefix, StringComparison.Ordinal)
            && DateTime.TryParseExact(comment.AsSpan(BlockedBaselineSupplyFloorPrefix.Length), SupplyFloorFormat, CultureInfo.InvariantCulture, DateTimeStyles.None, out var floor)
            ? floor
            : null;

    private static async Task<(DateTime? Floor, int RetentionDays)> ReadBlockedBaselineSupplyAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        using var probe = new NpgsqlCommand(BlockedBaselineSupplyFloorProbeSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return (ParseBlockedBaselineSupplyFloor(reader.IsDBNull(0) ? null : reader.GetString(0)), Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture));
    }

    /// <summary>
    /// The instant before which the rebuilt <c>blocked_process_baseline</c> cannot back a day, or null (no floor recorded). The
    /// provider raises the Blocking baseline's window start to it so those days are not counted as quiet. Never the aggregate's own
    /// oldest bucket: a server that rarely blocks has real zero days.
    /// </summary>
    public static async Task<DateTime?> ReadBlockedBaselineSupplyFloorAsync(NpgsqlConnection connection, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        return (await ReadBlockedBaselineSupplyAsync(connection, cancellationToken)).Floor;
    }

    /// <summary>
    /// Records the floor on the pass that backfills a rebuilt <c>blocked_process_baseline</c>: <paramref name="utcNow"/> minus the
    /// current <c>blocked_process_report</c> retention (<see cref="DarlingRetentionHorizons.FleetRetentionDaysSql"/>). Raw drops chunks
    /// at that horizon, and <c>drop_chunks</c> records no invalidation, so the aggregate begins there. Written once, so a store whose
    /// aggregate stays empty does not move its floor forward on every start.
    /// </summary>
    private static async Task RecordBlockedBaselineSupplyFloorAsync(NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken)
    {
        var (recorded, retentionDays) = await ReadBlockedBaselineSupplyAsync(connection, cancellationToken);
        if (recorded is not null)
        {
            return;
        }

        var floor = utcNow - TimeSpan.FromDays(retentionDays);
        using var comment = new NpgsqlCommand(
            $"COMMENT ON VIEW collect.{BlockedProcessBaselineView} IS '{BlockedBaselineSupplyFloorPrefix}{floor.ToString(SupplyFloorFormat, CultureInfo.InvariantCulture)}'",
            connection) { CommandTimeout = SetupTimeoutSeconds };
        await comment.ExecuteNonQueryAsync(cancellationToken);
        logger?.LogInformation(
            "TimescaleDB: {View} was rebuilt over the {RetentionDays} days of blocked process reports the store keeps -- the Blocking baseline counts no day before {Floor:u}.",
            BlockedProcessBaselineView, retentionDays, floor);
    }

    private static async Task<bool> RawHoldsRowsAsync(NpgsqlConnection connection, string sourceTable, CancellationToken cancellationToken)
    {
        using var probe = new NpgsqlCommand($"SELECT EXISTS (SELECT 1 FROM collect.{sourceTable})", connection) { CommandTimeout = SetupTimeoutSeconds };
        return await probe.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>The line a continuous aggregate pass logs when its broken connection cannot be reopened (#11885).</summary>
    private const string AggregateSweepReopenFailedTemplate =
        "The continuous aggregate sweep's connection broke and could not be reopened, so the views after it are skipped until the next start retries them (#11885): {Message}";

    /// <summary>
    /// #6705: <see cref="RecordBlockedBaselineSupplyFloorAsync"/>, failure-isolated: a failed comment write must not skip the backfill
    /// after it. It logs and the next start retries.
    /// </summary>
    private static async Task TryRecordBlockedBaselineSupplyFloorAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await RecordBlockedBaselineSupplyFloorAsync(connection, logger, DateTime.UtcNow, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not record where the {View} supply begins -- the Blocking baseline counts quiet days it cannot back until this succeeds: {Message}",
                BlockedProcessBaselineView, ex.Message);

            /* #11885: the same failure can have closed the connection the caller goes on with. */
            await ReopenBrokenConnectionAsync(connection, logger, cancellationToken, AggregateSweepReopenFailedTemplate);
        }
    }

    /// <summary>Does this baseline relation exist under any implementation — continuous aggregate or plain view?</summary>
    public static string BaselineRelationExistsSql(string view)
        => $"SELECT to_regclass('collect.{view}') IS NOT NULL";

    /// <summary>
    /// The backfill's coverage gate: how far back the source reaches, how far back the aggregate covers, and how far back it is needed.
    /// The caller backfills when the source has rows and coverage is empty or starts later than <c>need_from</c>.
    /// <para><c>GREATEST</c> clamps the need to the tier's retention. Clamping coverage with <c>LEAST</c> inverts the gate: it is
    /// always true where raw retention is shorter than the window. BaselineSupplyTests pins this.</para>
    /// <para>The predicate shape matches <c>MeasureRetentionCoverageAsync</c>.</para>
    /// <para>The horizon is bound as <c>$1</c> (<see cref="BaselineRetentionSpan"/> off the service clock): <c>now()::timestamp</c>
    /// renders in the session TimeZone while <c>min(collection_time)</c> is naive UTC, and PostgreSQL compares them silently (#1757).</para>
    /// <para>Coverage is read off the materialization, not the view (#3653): an aggregate created <c>WITH NO DATA</c> has its watermark
    /// at the minimum timestamp, so through the view <c>min(bucket)</c> is raw's oldest bucket and the gate would skip the backfill.
    /// The two-argument form is for the plain-view shape.</para>
    /// </summary>
    public static string BaselineBackfillProbeSql(string view, string source)
        => BaselineBackfillProbeSql(view, source, materialization: null);

    /// <summary>
    /// <see cref="BaselineBackfillProbeSql(string, string)"/> with the aggregate's materialization hypertable as the
    /// coverage relation. Null probes the view instead.
    /// </summary>
    public static string BaselineBackfillProbeSql(string view, string source, (string Schema, string Name)? materialization)
    {
        var coverage = materialization is { } m
            ? $"{QuoteIdentifier(m.Schema)}.{QuoteIdentifier(m.Name)}"
            : $"collect.{view}";

        return $@"
SELECT
    (SELECT min(collection_time) FROM collect.{source}) AS source_oldest,
    (SELECT min(bucket) FROM {coverage}) AS coverage_oldest,
    time_bucket('1 hour', GREATEST(
        (SELECT min(collection_time) FROM collect.{source}),
        $1)) AS need_from";
    }

    /// <summary>The materialization hypertable behind a continuous aggregate, or null when the relation is not
    /// one (a plain fallback view, or a store without the extension). Two statements so the information view
    /// is only named once the extension is known to exist — the <see cref="JudgeSupersededBaselineRelationAsync"/>
    /// reasoning.</summary>
    public static async Task<(string Schema, string Name)?> ResolveMaterializationAsync(
        NpgsqlConnection connection, string view, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        if (!await DetectAsync(connection, cancellationToken))
        {
            return null;
        }

        using var probe = new NpgsqlCommand(
            $"SELECT materialization_hypertable_schema, materialization_hypertable_name FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{view}'",
            connection) { CommandTimeout = SetupTimeoutSeconds };
        await using var reader = await probe.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0) || reader.IsDBNull(1))
        {
            return null;
        }

        return (reader.GetString(0), reader.GetString(1));
    }

    /// <summary>
    /// Drops a baseline relation ONLY when it is a plain fallback view and NOT a continuous aggregate. A CAGG is also a
    /// <c>relkind='v'</c> view, so the <c>continuous_aggregates</c> guard keeps this from destroying a materialized tier.
    /// </summary>
    public static string DropBaselineFallbackViewSql(string view)
        => $@"DO $do$
DECLARE
    is_continuous_aggregate boolean := false;
BEGIN
    IF NOT EXISTS (
            SELECT 1
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'collect' AND c.relname = '{view}' AND c.relkind = 'v')
    THEN
        RETURN;
    END IF;

    /* timescaledb_information only exists once the extension has been created, and this runs on stores where
       it never was -- reaching it unconditionally raises 42P01. Probed with to_regclass (NULL rather than an
       error when absent) and read through EXECUTE so the reference is parsed only when it resolves. No
       extension means nothing can be a continuous aggregate, so the guard is simply false. */
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NOT NULL
    THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates WHERE view_schema = ''collect'' AND view_name = ''{view}'')'
        INTO is_continuous_aggregate;
    END IF;

    IF NOT is_continuous_aggregate
    THEN
        EXECUTE 'DROP VIEW collect.{view}';
    END IF;
END
$do$";

    /// <summary>
    /// Drops one retired baseline relation (#2007): <c>DROP MATERIALIZED VIEW ... CASCADE</c> for a continuous aggregate,
    /// <c>DROP VIEW</c> for the plain fallback, a no-op when neither exists. Same test as <see cref="DropBaselineFallbackViewSql"/>.
    /// </summary>
    public static string DropRetiredBaselineRelationSql(string view)
        => $@"DO $do$
DECLARE
    is_continuous_aggregate boolean := false;
BEGIN
    IF to_regclass('collect.{view}') IS NULL
    THEN
        RETURN;
    END IF;

    /* timescaledb_information only exists once the extension has been created; to_regclass probes
       it without raising, and no extension means nothing can be a continuous aggregate. */
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NOT NULL
    THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates WHERE view_schema = ''collect'' AND view_name = ''{view}'')'
        INTO is_continuous_aggregate;
    END IF;

    IF is_continuous_aggregate
    THEN
        EXECUTE 'DROP MATERIALIZED VIEW IF EXISTS collect.{view} CASCADE';
    ELSE
        EXECUTE 'DROP VIEW IF EXISTS collect.{view} CASCADE';
    END IF;
END
$do$";

    /// <summary>
    /// Removes the <see cref="RetiredBaselineRelations"/> (#2007) from this store. Runs from the worker's ungated fallback block on its
    /// own connection, failure-isolated per relation (retried next start). Returns how many relations were dropped.
    /// <para>The same pass walks <see cref="SupersededBaselineRelations"/> (#3653), see
    /// <see cref="SupersededBaselineRelationDropsAt"/>. This overload takes the host clock.</para>
    /// </summary>
    public static Task<int> DropRetiredBaselineAggregatesAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
        => DropRetiredBaselineAggregatesAsync(connection, logger, DateTime.UtcNow, cancellationToken);

    /// <summary>
    /// <see cref="DropRetiredBaselineAggregatesAsync(NpgsqlConnection, ILogger?, CancellationToken)"/> with the clock the superseded
    /// pass judges coverage against, bound as a parameter, never <c>now()</c> in store SQL (see <see cref="BaselineBackfillProbeSql"/>).
    /// </summary>
    public static Task<int> DropRetiredBaselineAggregatesAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken = default)
        => DropRetiredBaselineAggregatesAsync(connection, logger, utcNow, AggregateJobQuiesceOptions.Default, cancellationToken);

    /// <summary>
    /// The same sweep with the wait for a running job worker (#5551) set by the caller. Before each aggregate drop it stops the
    /// aggregate's jobs and waits for a running worker (<see cref="QuiesceContinuousAggregateJobsAsync"/>). A worker that outlasts the
    /// cap skips the aggregate this pass.
    /// </summary>
    /// <summary>
    /// The relation a superseded legacy is judged against: its named successor while that stands on the store, else the chain followed
    /// forward to the newest registered successor.
    /// </summary>
    internal static async Task<string> SuccessorToJudgeAgainstAsync(NpgsqlConnection connection, string successor, CancellationToken cancellationToken)
    {
        var registered = BaselineAggregates.Select(a => a.View).ToHashSet(StringComparer.Ordinal);
        var current = successor;
        while (!registered.Contains(current))
        {
            using (var probe = new NpgsqlCommand(BaselineRelationExistsSql(current), connection) { CommandTimeout = SetupTimeoutSeconds })
            {
                if (await probe.ExecuteScalarAsync(cancellationToken) is true)
                {
                    return current;
                }
            }

            var next = SupersededBaselineRelations.FirstOrDefault(pair => pair.Legacy == current).Successor;
            if (next is null)
            {
                return current;
            }

            current = next;
        }

        return current;
    }

    public static async Task<int> DropRetiredBaselineAggregatesAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, AggregateJobQuiesceOptions quiesce,
        CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        if (quiesce is null)
        {
            throw new ArgumentNullException(nameof(quiesce));
        }

        var dropped = 0;

        foreach (var (legacy, successor) in SupersededBaselineRelations)
        {
            var hold = AggregateJobHold.None;
            try
            {
                var judgedAgainst = await SuccessorToJudgeAgainstAsync(connection, successor, cancellationToken);
                var verdict = await JudgeSupersededBaselineRelationAsync(connection, legacy, judgedAgainst, utcNow, cancellationToken);
                if (verdict.Decision != SupersededBaselineDecision.Drop)
                {
                    if (verdict.Decision == SupersededBaselineDecision.SuccessorShort)
                    {
                        logger?.LogInformation(
                            "Superseded baseline relation {Legacy} stays for now (#3653): its successor {Successor} covers from {SuccessorOldest} and the baseline tier's horizon is {Horizon} — the legacy aggregate still holds history the successor has not yet materialized, and this start's read of it is what the provider falls back on for that part of its window. Re-judged on every start; expected to drop about five days after the first start that carried the successor.",
                            legacy, judgedAgainst, verdict.SuccessorOldest, verdict.Horizon);
                    }

                    continue;
                }

                /* #5551: stop the aggregate's jobs, and wait out a refresh already running, BEFORE the drop. */
                hold = await QuiesceContinuousAggregateJobsAsync(connection, legacy, logger, quiesce, cancellationToken);
                if (hold.Skip)
                {
                    continue;
                }

                using (var drop = new NpgsqlCommand(DropRetiredBaselineRelationSql(legacy), connection) { CommandTimeout = SetupTimeoutSeconds })
                {
                    await drop.ExecuteNonQueryAsync(cancellationToken);
                }

                hold = AggregateJobHold.None;
                dropped++;
                logger?.LogInformation(
                    "Dropped superseded baseline relation {Legacy} (#3653) — {Reason}, so nothing reads it any more; its refresh, retention and compression jobs went with it.",
                    legacy,
                    verdict.LegacyIsContinuousAggregate
                        ? verdict.LegacyHoldsRows
                            ? $"its interval-honest successor {successor} covers the baseline tier (from {verdict.SuccessorOldest:O}, horizon {verdict.Horizon:O})"
                            : "it held no rows through its own view (#4289) — an empty aggregate has no baseline history to protect, whatever its successor holds"
                        : $"its interval-honest successor {successor} exists and, like this plain view, reads raw directly");
            }
            catch (OperationCanceledException) when (hold.Unscheduled.Count > 0)
            {
                /* Shutdown or the pass's budget while this aggregate's jobs are stopped: start them again (on a
                   short grace of its own, not the cancelled token), then let the cancellation through as before. */
                await ResumeContinuousAggregateJobsAsync(connection, hold.Unscheduled, legacy, logger);
                throw;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Could not judge or drop superseded baseline relation {Legacy} — it lingers (harmlessly, but materializing) until the next restart retries: {Message}",
                    legacy, ex.Message);

                /* #5551: the aggregate stays, so its jobs go back to running. After the reopen, because a drop
                   that broke the connection is the usual way to get here; if the reopen fails the log names them. */
                if (!await ReopenAndResumeAfterFailedDropAsync(
                        connection, hold, legacy, logger,
                        "The retired-baseline sweep's connection broke and could not be reopened, so the rest of the sweep is skipped until the next pass retries it: {Message}", cancellationToken))
                {
                    return dropped;
                }
            }
        }

        foreach (var view in RetiredBaselineRelations)
        {
            var hold = AggregateJobHold.None;
            try
            {
                bool existed;
                using (var probe = new NpgsqlCommand(BaselineRelationExistsSql(view), connection) { CommandTimeout = SetupTimeoutSeconds })
                {
                    existed = await probe.ExecuteScalarAsync(cancellationToken) is true;
                }

                if (!existed)
                {
                    continue;
                }

                /* #5551: stop the aggregate's jobs, and wait out a refresh already running, BEFORE the drop. */
                hold = await QuiesceContinuousAggregateJobsAsync(connection, view, logger, quiesce, cancellationToken);
                if (hold.Skip)
                {
                    continue;
                }

                using (var drop = new NpgsqlCommand(DropRetiredBaselineRelationSql(view), connection) { CommandTimeout = SetupTimeoutSeconds })
                {
                    await drop.ExecuteNonQueryAsync(cancellationToken);
                }

                hold = AggregateJobHold.None;
                dropped++;
                logger?.LogInformation(
                    "Dropped retired baseline relation {View} (#2007) — the CPU/IO anomaly arms read the raw hypertables, so nothing consumed it.",
                    view);
            }
            catch (OperationCanceledException) when (hold.Unscheduled.Count > 0)
            {
                await ResumeContinuousAggregateJobsAsync(connection, hold.Unscheduled, view, logger);
                throw;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(
                    "Could not drop retired baseline relation {View} — it lingers (harmlessly, but materializing) until the next restart retries: {Message}",
                    view, ex.Message);
                if (!await ReopenAndResumeAfterFailedDropAsync(
                        connection, hold, view, logger,
                        "The retired-baseline sweep's connection broke and could not be reopened, so the rest of the sweep is skipped until the next pass retries it: {Message}", cancellationToken))
                {
                    return dropped;
                }
            }
        }

        return dropped;
    }

    /// <summary>
    /// #5551: how long a drop of a continuous aggregate waits for the aggregate's job workers to exit, and how often it looks. See
    /// <see cref="Default"/>.
    /// </summary>
    /// <param name="Cap">The longest the drop waits for a running worker. At the cap with a worker still listed, the jobs are
    /// scheduled again and the drop is skipped this pass. A zero cap is one look.</param>
    /// <param name="PollInterval">The gap between two looks at <c>pg_stat_activity</c>.</param>
    public sealed record AggregateJobQuiesceOptions(TimeSpan Cap, TimeSpan PollInterval)
    {
        /// <summary>
        /// The production values.
        /// <para>Both sweeps run on the start path and on the hourly maintenance pass, whose budget is 5 minutes per step
        /// (<c>DarlingWorker</c>'s <c>s_storeObjectConvergenceBudget</c>). The scheduler ends a stopped job's worker within about 8 s
        /// (measured on 2.30.1), so all eight relations stuck still fits the budget. A slower refresh is skipped, not dropped under a
        /// worker.</para>
        /// <para>The poll gap separates the two empty looks that end the wait: a worker started just before the stop may not be listed yet.</para>
        /// </summary>
        public static readonly AggregateJobQuiesceOptions Default = new(TimeSpan.FromSeconds(30), TimeSpan.FromMilliseconds(250));
    }

    /// <summary>
    /// #5551: what <see cref="QuiesceContinuousAggregateJobsAsync"/> did to one aggregate's jobs. <see cref="Unscheduled"/> holds only
    /// ids it stopped (a job already stopped is never started again), and <see cref="Skip"/> means a worker was still running at the cap.
    /// </summary>
    internal readonly record struct AggregateJobHold(IReadOnlyList<int> Unscheduled, bool Skip)
    {
        /// <summary>Nothing was stopped and nothing blocks the drop: no TimescaleDB, a plain view, or no jobs.</summary>
        public static AggregateJobHold None => new(Array.Empty<int>(), false);
    }

    /// <summary>Whether this store has the TimescaleDB information views at all. A plain-PostgreSQL store does not,
    /// and a statement naming them fails to parse there (<c>42P01</c>), so the jobs are only looked up when this
    /// says so (the same <c>to_regclass</c> probe the drop statements themselves use).</summary>
    public const string ContinuousAggregateJobsProbeSql =
        "SELECT to_regclass('timescaledb_information.continuous_aggregates') IS NOT NULL AND to_regclass('timescaledb_information.jobs') IS NOT NULL";

    /// <summary>
    /// #5551: every job of one continuous aggregate in <c>collect</c> and of every aggregate built on it (a hierarchical daily tier),
    /// because <c>DROP MATERIALIZED VIEW ... CASCADE</c> drops those too. <c>$1</c> the view name. The join matches either identity a
    /// job can report (user view or materialization hypertable, as <see cref="ContinuousAggregateRefreshStateSql"/> does), and a
    /// dependent reports the parent's materialization hypertable as its source, which is how the recursive part finds it. Returns the
    /// job id and whether it is scheduled now, no row for a plain view or absent relation.
    /// </summary>
    public const string ContinuousAggregateJobsSql = @"
WITH RECURSIVE aggregates AS (
    SELECT ca.view_schema, ca.view_name,
           ca.materialization_hypertable_schema AS mat_schema,
           ca.materialization_hypertable_name AS mat_name
    FROM timescaledb_information.continuous_aggregates AS ca
    WHERE ca.view_schema = 'collect'
    AND   ca.view_name = $1::text
    UNION
    SELECT child.view_schema, child.view_name,
           child.materialization_hypertable_schema,
           child.materialization_hypertable_name
    FROM timescaledb_information.continuous_aggregates AS child
    JOIN aggregates AS parent
      ON  child.hypertable_schema = parent.mat_schema
      AND child.hypertable_name = parent.mat_name
)
SELECT DISTINCT j.job_id, j.scheduled
FROM timescaledb_information.jobs AS j
JOIN aggregates AS a
  ON  (a.view_schema = j.hypertable_schema AND a.view_name = j.hypertable_name)
  OR  (a.mat_schema = j.hypertable_schema AND a.mat_name = j.hypertable_name)
ORDER BY j.job_id";

    /// <summary>
    /// #5551: stops jobs by id. <c>$1</c> an <c>integer[]</c> (<c>alter_job</c> takes <c>INTEGER</c>, the #1586 trap), read through
    /// <c>timescaledb_information.jobs</c> so a vanished id is skipped instead of raising. One statement, so the jobs stop together
    /// or not at all.
    /// </summary>
    public const string UnscheduleJobsSql =
        "SELECT alter_job(j.job_id, scheduled => false) FROM timescaledb_information.jobs AS j WHERE j.job_id = ANY($1::integer[])";

    /// <summary>#5551: the inverse of <see cref="UnscheduleJobsSql"/>, given only the ids that statement stopped.</summary>
    public const string RescheduleJobsSql =
        "SELECT alter_job(j.job_id, scheduled => true) FROM timescaledb_information.jobs AS j WHERE j.job_id = ANY($1::integer[])";

    /// <summary>
    /// #5551: how many backends of this database are running one of the given jobs. A worker's <c>backend_type</c> ends in the job id,
    /// e.g. <c>Refresh Continuous Aggregate Policy [1232]</c>, so the id is matched as the trailing <c>" [id]"</c>. Job ids are per
    /// database. <c>$1</c> an <c>integer[]</c>.
    /// </summary>
    public const string AggregateJobWorkerCountSql = @"
SELECT count(*)
FROM pg_stat_activity AS a
WHERE a.datname = current_database()
AND   EXISTS (SELECT 1 FROM unnest($1::integer[]) AS id WHERE a.backend_type LIKE '% [' || id::text || ']')";

    /// <summary>
    /// #5551: makes the drop of one continuous aggregate safe from its own jobs. A refresh, compression or retention worker running
    /// when <c>DROP MATERIALIZED VIEW ... CASCADE</c> lands fails the drop with <c>XX000: tuple concurrently deleted</c> (#5416) and is
    /// the inferred cause of a CI backend crash (#5549).
    /// Order: find the jobs (<see cref="ContinuousAggregateJobsSql"/>), stop the scheduled ones (<see cref="UnscheduleJobsSql"/>), then
    /// wait until two looks in a row (<see cref="AggregateJobWorkerCountSql"/>) show no worker of any of them, for at most
    /// <see cref="AggregateJobQuiesceOptions.Cap"/>. At the cap with a worker listed, the stopped jobs are scheduled again, a warning is
    /// logged and <see cref="AggregateJobHold.Skip"/> is returned.
    /// <para>Stopping a job makes TimescaleDB's scheduler end its running worker at its next wake. The refresh rolls back, harmless to
    /// the data, but the server log records "job N threw an error" and the job statistics count one failed run (the #3816 alert can
    /// report it once).</para>
    /// A plain-PostgreSQL store, a plain view and an absent relation return <see cref="AggregateJobHold.None"/>. If the stop or anything
    /// after it throws, the stopped jobs are scheduled again on a grace of their own before it propagates. The caller owns the jobs once
    /// it gets a hold back and resumes them when the drop fails (<see cref="ResumeContinuousAggregateJobsAsync"/>).
    /// </summary>
    internal static async Task<AggregateJobHold> QuiesceContinuousAggregateJobsAsync(
        NpgsqlConnection connection,
        string view,
        ILogger? logger,
        AggregateJobQuiesceOptions options,
        CancellationToken cancellationToken)
    {
        bool hasInformationViews;
        using (var probe = new NpgsqlCommand(ContinuousAggregateJobsProbeSql, connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            hasInformationViews = await probe.ExecuteScalarAsync(cancellationToken) is true;
        }

        if (!hasInformationViews)
        {
            return AggregateJobHold.None;
        }

        var jobs = new List<(int JobId, bool Scheduled)>();
        using (var find = new NpgsqlCommand(ContinuousAggregateJobsSql, connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            find.Parameters.AddWithValue(view);
            using var reader = await find.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                jobs.Add((reader.GetInt32(0), reader.GetBoolean(1)));
            }
        }

        if (jobs.Count == 0)
        {
            return AggregateJobHold.None;
        }

        var allIds = jobs.Select(j => j.JobId).ToArray();
        var stoppedIds = jobs.Where(j => j.Scheduled).Select(j => j.JobId).ToArray();
        var hold = new AggregateJobHold(stoppedIds, false);

        /* The stop is INSIDE the try: a stop that committed on the server but then lost its connection (or timed
           out) still has to be undone, and scheduling an id that was never stopped is a no-op. */
        try
        {
            if (stoppedIds.Length > 0)
            {
                using var stop = new NpgsqlCommand(UnscheduleJobsSql, connection) { CommandTimeout = SetupTimeoutSeconds };
                stop.Parameters.AddWithValue(stoppedIds);
                await stop.ExecuteNonQueryAsync(cancellationToken);
            }

            /* Two empty looks in a row: a worker the scheduler launched just before the stop can still be starting
               up and not yet listed on the first look. The deadline is checked BETWEEN looks, never by cancelling a
               statement in flight, so a cap cannot break the connection it is about to use again. At the cap the
               FINAL look decides: a worker still listed there skips the drop, an empty one lets it go ahead. */
            var clock = Stopwatch.StartNew();
            var emptyLooks = 0;
            while (true)
            {
                long workers;
                using (var count = new NpgsqlCommand(AggregateJobWorkerCountSql, connection) { CommandTimeout = SetupTimeoutSeconds })
                {
                    count.Parameters.AddWithValue(allIds);
                    workers = (long)(await count.ExecuteScalarAsync(cancellationToken))!;
                }

                emptyLooks = workers == 0 ? emptyLooks + 1 : 0;
                if (emptyLooks >= 2)
                {
                    return hold;
                }

                if (clock.Elapsed >= options.Cap)
                {
                    if (workers == 0)
                    {
                        return hold;
                    }

                    logger?.LogWarning(
                        "Not dropping continuous aggregate {View} this pass (#5551): a job worker of it was still running at the last look, {Seconds:0.0} s after its jobs were stopped (TimescaleDB usually ends such a worker itself, and this one had not exited), so the jobs are scheduled again and the drop is retried on the next pass. A worker the stop ended, if any, is recorded as one failed run in its job's statistics.",
                        view, clock.Elapsed.TotalSeconds);
                    await ResumeContinuousAggregateJobsAsync(connection, stoppedIds, view, logger);
                    return new AggregateJobHold(Array.Empty<int>(), true);
                }

                await Task.Delay(options.PollInterval, cancellationToken);
            }
        }
        catch (Exception)
        {
            /* A cancellation (shutdown, or the pass's budget) or a failure of the stop or of a look (a broken
               connection, a lock timeout). The caller never gets a hold back, so the jobs this method stopped are
               scheduled again here, on a grace of their own that the cancelled token cannot take away, before the
               exception reaches the caller's catch. */
            await ResumeContinuousAggregateJobsAsync(connection, stoppedIds, view, logger);
            throw;
        }
    }

    /// <summary>The operator's way back, put in every log line that says jobs stayed stopped: the ids and the view.</summary>
    private static string StoppedJobsNote(IReadOnlyList<int> jobIds, string view)
        => $"Job(s) {string.Join(", ", jobIds)} of continuous aggregate {view} are still stopped; schedule each again with SELECT alter_job(<job id>, scheduled => true). A later pass reads a stopped job as one stopped by hand and leaves it alone.";

    /// <summary>
    /// #5551: schedules again the jobs a drop attempt stopped. Best effort and logged, never throws: a second failure must not hide
    /// the first. Runs on a grace token of its own (<see cref="s_resumeGrace"/>) so a cancelled caller cannot swallow it, and reopens
    /// the connection first if the failed statement broke it (<see cref="ReopenBrokenConnectionAsync"/>, #5416). Only jobs the caller
    /// stopped are passed in, so one stopped by hand stays stopped.
    /// </summary>
    internal static async Task ResumeContinuousAggregateJobsAsync(
        NpgsqlConnection connection,
        IReadOnlyList<int> stoppedJobIds,
        string view,
        ILogger? logger)
    {
        if (stoppedJobIds.Count == 0)
        {
            return;
        }

        try
        {
            using var grace = new CancellationTokenSource(s_resumeGrace);
            if (!await ReopenBrokenConnectionAsync(
                    connection, logger, grace.Token,
                    "The connection broke while the jobs of a continuous aggregate were stopped and could not be reopened, so they could not be scheduled again: {Message} "
                    + StoppedJobsNote(stoppedJobIds, view)))
            {
                return;
            }

            using var start = new NpgsqlCommand(RescheduleJobsSql, connection) { CommandTimeout = SetupTimeoutSeconds };
            start.Parameters.AddWithValue(stoppedJobIds.ToArray());
            await start.ExecuteNonQueryAsync(grace.Token);
            logger?.LogInformation(
                "Scheduled {Count} job(s) of continuous aggregate {View} again (#5551): the drop did not go ahead, so it keeps refreshing.",
                stoppedJobIds.Count, view);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(
                "Could not schedule the stopped jobs of continuous aggregate {View} again after the drop did not go ahead (#5551): {Message} {Note}",
                view, ex.Message, StoppedJobsNote(stoppedJobIds, view));
        }
    }

    /// <summary>
    /// #5551: what each sweep's per-relation catch does after a failed drop while it holds stopped jobs: reopen the connection if the
    /// failure broke it, then schedule the jobs again. Returns false when the connection could not be reopened (the sweep ends). The
    /// reopen runs on the resume grace, so an <see cref="OperationCanceledException"/> out of it is the grace running out, never the
    /// caller's cancellation: it is logged with the job ids and the view and the sweep ends. <paramref name="resumeGrace"/> is the
    /// seam for a test.
    /// </summary>
    internal static async Task<bool> ReopenAndResumeAfterFailedDropAsync(
        NpgsqlConnection connection,
        AggregateJobHold hold,
        string view,
        ILogger? logger,
        string reopenFailedTemplate,
        CancellationToken cancellationToken,
        TimeSpan? resumeGrace = null)
    {
        if (hold.Unscheduled.Count == 0)
        {
            return await ReopenBrokenConnectionAsync(connection, logger, cancellationToken, reopenFailedTemplate);
        }

        var reopenFailed = reopenFailedTemplate + " " + StoppedJobsNote(hold.Unscheduled, view);
        var reopened = false;
        try
        {
            using var grace = new CancellationTokenSource(resumeGrace ?? s_resumeGrace);
            reopened = await ReopenBrokenConnectionAsync(connection, logger, grace.Token, reopenFailed);
        }
        catch (OperationCanceledException)
        {
            logger?.LogWarning(reopenFailed, "the connection did not reopen within " + (resumeGrace ?? s_resumeGrace).TotalSeconds.ToString("0.###", System.Globalization.CultureInfo.InvariantCulture) + " s");
            if (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
        }

        if (!reopened)
        {
            return false;
        }

        await ResumeContinuousAggregateJobsAsync(connection, hold.Unscheduled, view, logger);
        return true;
    }

    /// <summary>
    /// #5416: after a failed attempt, hands the sweep (and every convergence step sharing its connection) an open connection again. A
    /// refresh job running at the sweep's <c>DROP MATERIALIZED VIEW ... CASCADE</c> fails the drop with <c>XX000: tuple concurrently
    /// deleted</c>, and Npgsql 10 closes the connection on an ERROR in SQLSTATE classes XX, 58 and 53 (measured on 10.0.3). The
    /// per-relation catch swallows the error, so without a reopen every later step fails with "Connection is not open" until the next
    /// hourly pass. Reopens the same <see cref="NpgsqlConnection"/> object (the #3971 capture). A connection still Open is left alone.
    /// Returns false when the reopen failed, which ends the sweep.
    /// <para>#5444: shared, so <c>DarlingWorker.RunStoreObjectConvergenceStepAsync</c> reopens the connection after any step breaks it.
    /// The caller words the reopen-failed warning (<paramref name="reopenFailedTemplate"/>, one <c>{Message}</c> placeholder).</para>
    /// </summary>
    public static async Task<bool> ReopenBrokenConnectionAsync(
        NpgsqlConnection connection,
        ILogger? logger,
        CancellationToken cancellationToken,
        string reopenFailedTemplate = "The retired-baseline sweep's connection broke and could not be reopened, so the rest of the sweep is skipped until the next pass retries it: {Message}")
    {
        if (connection.State == System.Data.ConnectionState.Open)
        {
            return true;
        }

        try
        {
            /* A Broken connection must be closed before it can open again; closing a Closed one is a no-op. */
            await connection.CloseAsync();
            await connection.OpenAsync(cancellationToken);

            /* #11529: the reopen starts from the pool's name, so a connection that was named when it was leased is named again, or the
               rest of the pass shows in pg_stat_activity under the service's default name. A failed naming is a failed reopen: the
               connection is closed again so the caller's next check reopens and names it, instead of carrying on unnamed. */
            if (StoreSessionNames.NameOf(connection) is { } applicationName)
            {
                try
                {
                    await StoreSessionNames.NameAsync(connection, applicationName, cancellationToken);
                }
                catch
                {
                    await connection.CloseAsync();
                    throw;
                }
            }

            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(reopenFailedTemplate, ex.Message);
            return false;
        }
    }

    /// <summary>What the superseded pass decided for one legacy relation, and why.</summary>
    public enum SupersededBaselineDecision
    {
        /// <summary>The legacy relation does not exist on this store (fresh store, or already retired).</summary>
        LegacyAbsent,

        /// <summary>The successor does not exist yet, so there is nothing to hand the readers over to. On the
        /// first start that carries this build the drop pass runs BEFORE the ensure that creates the successor,
        /// so this is the expected verdict of that one start; the next start finds the successor.</summary>
        SuccessorAbsent,

        /// <summary>The legacy relation is a continuous aggregate that holds rows of its own, and the successor's
        /// oldest bucket is later than the tier horizon (or the successor is empty) — the legacy still holds
        /// history the successor lacks.</summary>
        SuccessorShort,

        /// <summary>Drop: the successor covers the tier, the legacy relation is a plain view (nothing of its
        /// own to lose), or the legacy is a continuous aggregate that holds no rows of its own (#4289 — it has
        /// no history to protect, whatever the successor holds).</summary>
        Drop,
    }

    /// <summary>The superseded pass's evidence for one legacy relation: the decision plus the four facts it rests on.
    /// <see cref="LegacyHoldsRows"/> is meaningful only when <see cref="LegacyIsContinuousAggregate"/> is true (#4289).
    /// Elsewhere (a plain view, <see cref="SupersededBaselineDecision.LegacyAbsent"/>,
    /// <see cref="SupersededBaselineDecision.SuccessorAbsent"/>) nothing asked it and it reads <c>true</c>.</summary>
    public readonly record struct SupersededBaselineVerdict(
        SupersededBaselineDecision Decision,
        bool LegacyIsContinuousAggregate,
        bool LegacyHoldsRows,
        DateTime? SuccessorOldest,
        DateTime Horizon);

    /// <summary>
    /// The retirement condition (#3653, #4289), a pure predicate so tests walk it across time. A legacy continuous aggregate with no
    /// rows (<paramref name="legacyHoldsRows"/> false) drops on sight. One with rows drops once its successor's oldest bucket is at or
    /// before the tier horizon (<paramref name="utcNow"/> minus <see cref="BaselineRetentionSpan"/>). An empty successor (<c>null</c>
    /// oldest) never releases it. A legacy plain view drops as soon as a successor exists, ignoring both other arguments.
    /// <para>The tier horizon, not the provider's 30-day window: "covers the tier" is the claim that dropping loses nothing. The
    /// successor's retention drops chunks whose end is older than the horizon, so <c>min(bucket)</c> sits at or before it once a full
    /// tier is held, and stays so. <c>&lt;=</c> so a bucket exactly on the horizon counts.</para>
    /// </summary>
    public static bool SupersededBaselineRelationDropsAt(bool legacyIsContinuousAggregate, bool legacyHoldsRows, DateTime? successorOldest, DateTime utcNow)
    {
        if (!legacyIsContinuousAggregate)
        {
            return true;
        }

        if (!legacyHoldsRows)
        {
            return true;
        }

        return successorOldest is DateTime oldest && oldest <= utcNow - BaselineRetentionSpan;
    }

    /// <summary>
    /// Reads the four facts <see cref="SupersededBaselineRelationDropsAt"/> needs and returns the verdict. The successor's
    /// <c>min(bucket)</c> is read only when the legacy's <c>EXISTS</c> probe (<see cref="BaselineRelationHasRowsSql"/>, #4289) found rows.
    /// <para>The continuous-aggregate question takes two statements: <c>timescaledb_information</c> does not exist without the
    /// extension and a reference fails at parse time, so <c>pg_extension</c> is probed first (as <see cref="DetectAsync"/> does).</para>
    /// </summary>
    public static async Task<SupersededBaselineVerdict> JudgeSupersededBaselineRelationAsync(
        NpgsqlConnection connection, string legacy, string successor, DateTime utcNow, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var horizon = utcNow - BaselineRetentionSpan;

        using (var probe = new NpgsqlCommand(BaselineRelationExistsSql(legacy), connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            if (await probe.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return new SupersededBaselineVerdict(SupersededBaselineDecision.LegacyAbsent, false, true, null, horizon);
            }
        }

        using (var probe = new NpgsqlCommand(BaselineRelationExistsSql(successor), connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            if (await probe.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return new SupersededBaselineVerdict(SupersededBaselineDecision.SuccessorAbsent, false, true, null, horizon);
            }
        }

        var legacyIsContinuousAggregate = false;
        if (await DetectAsync(connection, cancellationToken))
        {
            using var probe = new NpgsqlCommand(BaselineRelationIsContinuousAggregateSql(legacy), connection) { CommandTimeout = SetupTimeoutSeconds };
            legacyIsContinuousAggregate = await probe.ExecuteScalarAsync(cancellationToken) is true;
        }

        /* #4289: asked BEFORE the coverage read, and only for a CAGG — a plain view has nothing of its own to
           lose either way, so SupersededBaselineRelationDropsAt never consults this for one. */
        var legacyHoldsRows = true;
        if (legacyIsContinuousAggregate)
        {
            using var probe = new NpgsqlCommand(BaselineRelationHasRowsSql(legacy), connection) { CommandTimeout = SetupTimeoutSeconds };
            /* is not false, not is true: only a definite false answer means empty. A later edit that lets this
               read return null (a swallowed error, or SQL changed to return no row) must NOT read as "empty"
               and drop a legacy that holds rows -- the safe default for an unrecognized answer is "holds rows". */
            legacyHoldsRows = await probe.ExecuteScalarAsync(cancellationToken) is not false;
        }

        DateTime? successorOldest = null;
        if (legacyIsContinuousAggregate && legacyHoldsRows)
        {
            successorOldest = await ReadBaselineCoverageOldestAsync(connection, successor, cancellationToken);
        }

        var decision = SupersededBaselineRelationDropsAt(legacyIsContinuousAggregate, legacyHoldsRows, successorOldest, utcNow)
            ? SupersededBaselineDecision.Drop
            : SupersededBaselineDecision.SuccessorShort;

        return new SupersededBaselineVerdict(decision, legacyIsContinuousAggregate, legacyHoldsRows, successorOldest, horizon);
    }

    /// <summary>Is this baseline relation a CONTINUOUS AGGREGATE (as opposed to the plain fallback view a
    /// TimescaleDB-less store creates under the same name)? Valid only once <see cref="DetectAsync"/> has
    /// answered true: the information view it reads does not exist before the extension is created.</summary>
    public static string BaselineRelationIsContinuousAggregateSql(string view)
        => $"SELECT EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{view}')";

    /// <summary>How far back a baseline relation reaches: its oldest hourly bucket, or NULL when it holds nothing. On a real-time
    /// aggregate it is the materialized floor when the materialization is non-empty.
    /// <para>#11494: with <paramref name="batchMetadata"/> (<see cref="BatchMetadataCatalogSql"/>) the value comes from
    /// <see cref="OldestRowSql"/>'s walk, which avoids aggregating the raw tail or decompressing a chunk whose compression order does
    /// not lead with <c>bucket</c>. An empty materialization falls back to the plain <c>min</c> through the view, as does
    /// <paramref name="batchMetadata"/> false.</para></summary>
    public static string BaselineCoverageOldestSql(string view, bool batchMetadata)
        => batchMetadata
            ? $"SELECT {OldestRowSql(view, "bucket", string.Empty, batchMetadata: true)}"
            : $"SELECT min(bucket) FROM collect.{view}";

    /// <summary>Does this store's catalog carry what <see cref="OldestRowSql"/>'s walk reads (<see cref="BatchMetadataCatalogSql"/>)?
    /// False on a store without the extension, where the catalog tables do not resolve.</summary>
    internal static async Task<bool> BatchMetadataAvailableAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        using var catalog = new NpgsqlCommand(BatchMetadataCatalogSql, connection) { CommandTimeout = SetupTimeoutSeconds };
        return await catalog.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// #11494: the oldest bucket <see cref="BaselineCoverageOldestSql"/> reads for <paramref name="view"/>, null when the
    /// relation holds nothing. Every superseded-rollup check reads its oldest bucket here.
    /// </summary>
    public static async Task<DateTime?> ReadBaselineCoverageOldestAsync(
        NpgsqlConnection connection, string view, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var batchMetadata = await BatchMetadataAvailableAsync(connection, cancellationToken);
        using var probe = new NpgsqlCommand(BaselineCoverageOldestSql(view, batchMetadata), connection) { CommandTimeout = SetupTimeoutSeconds };
        return await probe.ExecuteScalarAsync(cancellationToken) is DateTime oldest ? oldest : null;
    }

    /// <summary>Does this baseline relation hold any rows through its own view (#4289)? Through the view, not the materialization, so a
    /// <c>materialized_only = false</c> legacy shows the real-time rows a reader sees. Asked only of a legacy known to be a continuous
    /// aggregate: an empty one holds no history, so the drop does not wait on the successor's coverage.</summary>
    public static string BaselineRelationHasRowsSql(string view)
        => $"SELECT EXISTS (SELECT 1 FROM collect.{view})";

    /// <summary>The raw table each baseline aggregate is sourced from, for the backfill's coverage probe.</summary>
    public static string SourceTableFor(string view) => view switch
    {
        PerfmonIntervalBaselineView => "perfmon_stats",
        WaitStatsCadenceBaselineView => "wait_stats",
        WaitStatsDailyView => "wait_stats",
        WaitStatsHourlyView => "wait_stats",
        CpuHourlyRollup.SqlServerView => "cpu_utilization_stats",
        CpuHourlyRollup.PostgresView => "pg_cpu_utilization",
        JobHistoryOldestDailyView => "job_history",
        WaitStatsIntervalBaselineView => "wait_stats",
        /* The superseded pair reads the same raw tables; named so the retirement fixture and any coverage probe
           over a legacy relation resolve without a second map. */
        LegacyPerfmonBaselineView => "perfmon_stats",
        LegacyWaitStatsBaselineView => "wait_stats",
        SessionStatsBaselineView => "session_stats",
        QueryStatsBaselineView => "query_stats",
        BlockedProcessBaselineView => "blocked_process_reports",
        DeadlockBaselineView => "deadlocks",
        MemoryBaselineView => "memory_stats",
        _ => throw new ArgumentOutOfRangeException(nameof(view), view, "not a baseline aggregate"),
    };

    /// <summary>The interval-honest successor that supersedes <paramref name="legacyHourly"/> for the hourly-tier
    /// read, or <c>null</c> for an hourly rollup that was never superseded (the Query Store family, and the
    /// successors themselves).</summary>
    public static string? SuccessorOf(string legacyHourly)
    {
        foreach (var (legacy, successor, _) in SupersededHourlyRollups)
        {
            if (string.Equals(legacy, legacyHourly, StringComparison.Ordinal))
            {
                return successor;
            }
        }

        return null;
    }

    /// <summary>Same as <see cref="SuccessorOf"/>, for a caller (<see cref="RawTierCoverage"/>'s query_stats and
    /// procedure_stats rows) that already knows <paramref name="legacyHourly"/> must be superseded — a
    /// <c>null</c> there would only hide <see cref="SupersededHourlyRollups"/> and its caller drifting apart, so
    /// this throws instead of handing one back.</summary>
    private static string RequireSuccessorOf(string legacyHourly)
        => SuccessorOf(legacyHourly) ?? throw new InvalidOperationException($"{legacyHourly} has no successor in {nameof(SupersededHourlyRollups)}.");

    /// <summary>The frozen hourly that <paramref name="successor"/> supersedes, or <c>null</c> when it is neither a successor in
    /// <see cref="SupersededHourlyRollups"/> nor an io hourly in <see cref="IoSupersededHourlyRollups"/>.
    /// <see cref="RetentionArmSafetySql"/> uses it to build stitched coverage SQL for frozen-legacy and successor pairs (#3653), and
    /// the repair walk to fill a successor down to raw's floor.
    /// <para>#10226: an io hourly stands for its frozen interval hourly. On an upgraded store whose io hourly starts after raw's oldest
    /// row, a plain <c>min(bucket)</c> on the io hourly alone would hold raw there with nothing to release it, so raw is covered where
    /// either holds it, with the seam probed. Once the frozen hourly's retention drops its chunks its floor and ceiling read NULL and
    /// the slot is the io hourly's own floor.</para></summary>
    private static string? LegacyOf(string successor)
    {
        foreach (var (legacy, s, _) in SupersededHourlyRollups)
        {
            if (string.Equals(s, successor, StringComparison.Ordinal))
            {
                return legacy;
            }
        }

        foreach (var (interval, io) in IoSupersededHourlyRollups)
        {
            if (string.Equals(io, successor, StringComparison.Ordinal))
            {
                return interval;
            }
        }

        return null;
    }

    /// <summary>The successor daily that covers <paramref name="successorHourly"/> once the hourly-tier read routes past its horizon
    /// (#3653): the coverage relation <see cref="RetentionPolicies"/> arms a successor hourly's drop_chunks against, in place of the
    /// frozen legacy daily. #10226: an io hourly (<see cref="IoSupersededHourlyRollups"/>) is stitched the same way, so its successor
    /// daily is the io daily (<see cref="IoSupersededDailyRollups"/>). <c>null</c> for anything else.</summary>
    public static string? SuccessorDailyOf(string successorHourly)
    {
        foreach (var (_, successorDaily, hourly) in SupersededDailyRollups)
        {
            if (string.Equals(hourly, successorHourly, StringComparison.Ordinal))
            {
                return successorDaily;
            }
        }

        foreach (var (interval, io) in IoSupersededHourlyRollups)
        {
            if (string.Equals(io, successorHourly, StringComparison.Ordinal))
            {
                var intervalDaily = SuccessorDailyOf(interval);
                return intervalDaily is null ? null : IoDailyOf(intervalDaily);
            }
        }

        return null;
    }

    /// <summary>Same as <see cref="SuccessorDailyOf"/>, for a caller (<see cref="RetentionPolicies"/>'s three
    /// successor-hourly rows) that already knows <paramref name="successorHourly"/> must have one — throws
    /// rather than silently naming a policy's coverage <c>null</c>.</summary>
    private static string RequireSuccessorDailyOf(string successorHourly)
        => SuccessorDailyOf(successorHourly) ?? throw new InvalidOperationException($"{successorHourly} has no successor daily in {nameof(SupersededDailyRollups)}.");

    /// <summary>The io daily of <paramref name="intervalDaily"/> (<see cref="IoSupersededDailyRollups"/>), or <c>null</c> for any other relation.</summary>
    public static string? IoDailyOf(string intervalDaily)
    {
        foreach (var (interval, io) in IoSupersededDailyRollups)
        {
            if (string.Equals(interval, intervalDaily, StringComparison.Ordinal))
            {
                return io;
            }
        }

        return null;
    }

    /// <summary>The io hourly sibling of <paramref name="intervalHourly"/> (<see cref="IoSupersededHourlyRollups"/>), or <c>null</c> for any
    /// other relation.</summary>
    public static string? IoSuccessorOf(string intervalHourly)
    {
        foreach (var (interval, io) in IoSupersededHourlyRollups)
        {
            if (string.Equals(interval, intervalHourly, StringComparison.Ordinal))
            {
                return io;
            }
        }

        return null;
    }

    /// <summary>
    /// The interval-honest hourly that <paramref name="relation"/> stands for (#10226): itself, the pair's interval hourly when it is
    /// the io hourly, else <c>null</c>. A reader that picks a rollup's family by relation name asks this, so the io hourly gets the
    /// answer the interval hourly gets.
    /// </summary>
    public static string? IntervalHourlyOf(string relation)
    {
        foreach (var (interval, io) in IoSupersededHourlyRollups)
        {
            if (string.Equals(interval, relation, StringComparison.Ordinal) || string.Equals(io, relation, StringComparison.Ordinal))
            {
                return interval;
            }
        }

        return null;
    }

    /// <summary>
    /// The supply rule (#3653), pure and shared by <c>PgBaselineProvider</c> (per metric, against one server's reach) and
    /// <see cref="RollupCoverage.HourlyRelationNameFor"/> (against store floors). Read the successor when the legacy is absent, or when the
    /// successor reaches at least as far back as the legacy does. <paramref name="windowStart"/> bounds "as far back".
    /// <para>Compared against the legacy's own reach, not the window alone: a relation that began three days ago has three days in both
    /// supplies, and "successor covers the window" would send that read to the contaminated legacy for no gain. The test is
    /// <c>successorOldest &lt;= GREATEST(legacyOldest, windowStart)</c>.</para>
    /// <para>An empty successor (<c>null</c> oldest) never wins while a legacy with rows exists, an empty legacy always loses, and with
    /// both empty the successor wins because it will fill.</para>
    /// </summary>
    public static bool PrefersSuccessor(bool legacyExists, DateTime? legacyOldest, DateTime? successorOldest, DateTime windowStart)
    {
        if (!legacyExists || legacyOldest is null)
        {
            return true;
        }

        if (successorOldest is null)
        {
            return false;
        }

        var legacyReach = legacyOldest.Value > windowStart ? legacyOldest.Value : windowStart;
        return successorOldest.Value <= legacyReach;
    }

    /// <summary>
    /// Does <paramref name="successorOldest"/> reach the hourly tier's horizon, <paramref name="utcNow"/> minus
    /// <see cref="HourlyRetentionSpan"/>? Past it, <see cref="PrefersSuccessor"/> answers the successor for every hourly read. It does
    /// not release the legacy. An empty successor (<c>null</c>) reaches nothing. <c>&lt;=</c> so a bucket exactly on the horizon
    /// counts, as in <see cref="SupersededBaselineRelationDropsAt"/>.
    /// </summary>
    public static bool SuccessorCoversHourlyTier(DateTime? successorOldest, DateTime utcNow)
        => successorOldest is DateTime oldest && oldest <= utcNow - HourlyRetentionSpan;

    /// <summary>
    /// One Information line per superseded hourly rollup on every start (#3653, Q12): where the successor's materialized floor stands
    /// against the legacy's and the tier horizon, so an operator can watch the hand-over.
    /// <para>An instrument, not a mechanism. The oldest-bucket reads (<see cref="ReadBaselineCoverageOldestAsync"/>) match
    /// <see cref="RollupColdFloorSql"/>. Failure-isolated per pair (a store without the extension logs the miss at Debug). Runs after
    /// <see cref="EnsureContinuousAggregatesAsync"/> so both relations exist. <paramref name="utcNow"/> is the service clock, never
    /// <c>now()</c> in store SQL.</para>
    /// </summary>
    public static async Task LogSupersededHourlyRollupCoverageAsync(
        NpgsqlConnection connection, ILogger? logger, DateTime utcNow, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        foreach (var (legacy, successor, dependentDaily) in SupersededHourlyRollups)
        {
            try
            {
                var legacyOldest = await ReadBaselineCoverageOldestAsync(connection, legacy, cancellationToken);
                var successorOldest = await ReadBaselineCoverageOldestAsync(connection, successor, cancellationToken);

                var horizon = utcNow - HourlyRetentionSpan;
                logger?.LogInformation(
                    "Superseded hourly rollup {Legacy} (#3653): its interval-honest successor {Successor} covers from {SuccessorOldest} where the legacy covers from {LegacyOldest}; the hourly tier's horizon is {Horizon}. {Verdict} The legacy stays registered and refreshing: {DependentDaily} is hierarchical from it and is the indefinite tier.",
                    legacy, successor,
                    successorOldest is DateTime s ? s.ToString("O", CultureInfo.InvariantCulture) : "nothing yet (WITH NO DATA; the first hourly refresh or --backfill-rollups fills it)",
                    legacyOldest is DateTime l ? l.ToString("O", CultureInfo.InvariantCulture) : "nothing",
                    horizon.ToString("O", CultureInfo.InvariantCulture),
                    SuccessorCoversHourlyTier(successorOldest, utcNow)
                        ? "The successor covers the whole hourly tier, so every hourly-tier read now takes it."
                        : "Hourly-tier reads take the successor for windows it reaches as far back into as the legacy does, and the legacy for the rest, until it covers the tier.",
                    dependentDaily);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogDebug(
                    "Could not read the superseded hourly rollup {Legacy} / {Successor} coverage this start: {Message}",
                    legacy, successor, ex.Message);
            }
        }
    }

    /// <summary>Is <paramref name="view"/> (bare or <c>collect.</c>-qualified) one of the frozen
    /// rollups (<see cref="FrozenRollupAggregates"/>)? Same bare-name resolution as
    /// <see cref="IsOffGridAggregate"/>.</summary>
    public static bool IsFrozenRollupAggregate(string? view)
    {
        if (string.IsNullOrEmpty(view))
        {
            return false;
        }

        var dot = view.LastIndexOf('.');
        var bare = dot >= 0 ? view[(dot + 1)..] : view;
        return FrozenRollupAggregates.Any(a => string.Equals(a.View, bare, StringComparison.Ordinal));
    }

    /// <summary>Does <paramref name="view"/> hold the raw purge when it has a hole? False for
    /// <see cref="RawPurgeUngatedRollups"/>; true for every other rollup that reads a raw table.</summary>
    public static bool HoldsRawPurge(string view)
        => !RawPurgeUngatedRollups.Contains(view, StringComparer.Ordinal);

    /// <summary>Detaches an EXISTING refresh policy from a frozen legacy rollup, <c>if_exists</c>, so a store that never
    /// had one changes nothing. Issued per <see cref="FrozenRollupAggregates"/> member on every start by
    /// <see cref="EnsureContinuousAggregatesAsync"/>, the one place a refresh policy is REMOVED in this file.</summary>
    public static string RemoveFrozenRollupRefreshPolicySql(string view)
        => $"SELECT remove_continuous_aggregate_policy('collect.{view}', if_exists => true)";
}
