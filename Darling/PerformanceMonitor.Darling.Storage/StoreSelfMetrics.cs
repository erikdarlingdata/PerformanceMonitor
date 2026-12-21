/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The hourly store self-metrics sweep (#2068): the service measuring ITS OWN store into <c>collect.store_metrics</c>, so
/// capacity forecasting is a query. Raw chunks age out in 4 days, so the chunk catalog cannot reconstruct ingest history (a
/// ~3x jump in compressed daily ingest went unrecorded). Each run writes, under ONE <paramref name="metric_time"/> so a run's
/// rows join:
/// <list type="bullet">
/// <item>one row per hypertable (<c>object_kind = 'hypertable'</c>): total bytes (<c>hypertable_detailed_size</c>),
/// pre/post-compression bytes (<c>chunk_compression_stats</c>, summed over compressed chunks) and the chunk count. Only when
/// TimescaleDB is available (<see cref="TimescaleSupport"/>: the caller passes the worker's cached flag, and a plain-PostgreSQL
/// store skips the arm because the <c>timescaledb_information</c> views do not exist);</item>
/// <item>one row per payload dimension table (<c>object_kind = 'dimension'</c>): total bytes (<c>pg_total_relation_size</c>,
/// where the plan XML lives), the planner's <c>reltuples</c> row count (#5520) and, since V137 (#3783), the TOAST file's size
/// (<c>toast_bytes</c>) beside a <c>toast_live_bytes</c> that is NULL unless the store carries <c>pg_freespacemap</c> (see
/// <see cref="DimensionInsertSql"/>, <see cref="ToastLiveBytesUpdateSql"/>). The dims are plain tables
/// (<see cref="PayloadDimensions.CreateDimTable"/>), so every hypertable-shaped surface misses them;</item>
/// <item>one row per continuous aggregate (<c>object_kind = 'continuous_aggregate'</c>, #3582): a hypertable row's three facts
/// from the aggregate's MATERIALIZATION hypertable, under the view's name. TimescaleDB-only. The hypertable arm cannot see
/// them: <c>timescaledb_information.hypertables</c> ends <c>AND ca.mat_hypertable_id IS NULL</c> (2.28.1 view definition);</item>
/// <item>one row per product-owned plain table the walk would lump (<c>object_kind = 'table'</c>, #3582):
/// <c>collect.query_store_text</c>, <c>collect.query_store_plan_map</c>, <c>config.config_alert_log</c> and, since #8817,
/// <c>collect.oversized_plan_backlog</c>. Every store shape;</item>
/// <item>two catch-all rows that reconcile the inventory with <c>pg_database_size</c> (#3582): <c>object_kind = 'other'</c>
/// sums every user-schema relation no row above accounts for, with the relation count, and <c>object_kind = 'system'</c> does
/// the same for system catalogs and TimescaleDB's bookkeeping schemas;</item>
/// <item>one row with the OWNER's reading of <c>timescaledb_information.job_history</c> (<c>object_kind = 'job_history'</c>,
/// #3574). The MCP host reads as the least-privilege <c>mcp</c> role, which the view's ownership filter shows NOTHING, so the
/// tool's own count is zero by construction on a managed store and only this row makes <c>recording</c> a measurement.
/// TimescaleDB-only;</item>
/// <item>one row with the store's OWN checkpointer counters (<c>object_kind = 'checkpointer'</c>, #3783): CUMULATIVE write and
/// sync milliseconds and the cumulative count of REQUESTED checkpoints (WAL volume reaching <c>max_wal_size</c>, a base backup
/// or a <c>CHECKPOINT</c> statement), from <c>pg_stat_checkpointer</c> on PostgreSQL 17+ and <c>pg_stat_bgwriter</c> before.
/// Every store shape. Per-interval figures are DIFFERENCES between consecutive rows computed at read time (see
/// <see cref="CheckpointerInsertSql"/>);</item>
/// <item>one row with the store's WAL figures (<c>object_kind = 'wal'</c>, #9419): <c>pg_stat_wal</c>'s cumulative counters and
/// the size and file count of <c>pg_wal</c>, written by <see cref="StoreWalFigures"/> into its own columns (V305);</item>
/// <item>one summary row (<c>object_kind = 'store'</c>): <c>pg_database_size</c> plus the enabled-server count, so per-server
/// ingest rate derives from the stored series alone.</item>
/// </list>
///
/// <para>Column meaning per kind. The table has one set of nullable columns and each kind leaves unused ones NULL. The
/// catch-all and <c>job_history</c> kinds reuse columns named for hypertables and jobs, mapped here because a raw read has
/// nothing else. <c>chunk_count</c> on an <c>other</c> or <c>system</c> row is the RELATION count the sum spans. On a
/// <c>job_history</c> row: <c>object_name</c> is the role that counted, <c>row_count</c> the history rows with a start inside
/// the window the view showed that role (NULL when the role was not admitted to every job's history, since a truncated count
/// is not a count), <c>total_runs</c> the jobs whose newest start falls inside the window (the unfiltered <c>job_stats</c>
/// half), <c>schedule_interval_ms</c> the window's width, and <c>last_run_duration_ms</c> the AGE of the newest history row at
/// the sweep (milliseconds from its start to <c>metric_time</c>), NOT a run's duration. That overload was taken instead of a
/// migration rung (the store has no timestamp column besides <c>metric_time</c>) and the MCP reader decodes it back into an
/// absolute instant. On a <c>checkpointer</c> row (V137, #3783) <c>checkpoint_write_ms</c>, <c>checkpoint_sync_ms</c> and
/// <c>checkpoints_requested</c> hold the CUMULATIVE counters as read, NOT the interval's delta. Since V139 (#3955)
/// <c>postmaster_start_time</c> holds the postmaster's <c>pg_postmaster_start_time()</c> as naive UTC, so a reader can tell an
/// interval that spans a restart. Since V156 (#4834) <c>checkpoint_longest_sync_ms</c> and <c>checkpoint_longest_sync_at</c>
/// hold the hour's LONGEST single sync and the naive-UTC time of the minute sample that saw it (NULL when the sampler took no
/// difference in the hour). Every other kind leaves all of these NULL, and the two TOAST columns are filled on
/// <c>dimension</c> rows only. Raw counters follow every <c>pg_stat_*</c>-sourced collector table in this store
/// (<see cref="CheckpointerInsertSql"/> says why not an in-process baseline).</para>
///
/// <para>Retention is ONE bounded DELETE inside the sweep. <c>collect.store_metrics</c> is a PLAIN table and must stay one: it
/// is not in the collector catalog, so <see cref="TimescaleSupport"/>'s hypertable conversion and DarlingRetention's purge
/// never recurse onto the table that measures them (pinned by test). At about 30 rows an hour, <see cref="RetentionDays"/>
/// days is about 100k narrow rows.</para>
///
/// <para>Failure isolation is the caller's (the worker wraps the sweep). The statements run sequentially on one connection
/// and a failed run leaves a one-hour gap in the series.</para>
/// </summary>
public static class StoreSelfMetrics
{
    /// <summary>
    /// The TimescaleDB GUC that decides whether <c>timescaledb_information.job_history</c> records anything (#3175). Named
    /// ONCE because two consumers must agree: the managed provisioner writes it into postgresql.conf
    /// (<c>DarlingManagedPostgres.BuildJobExecutionLoggingConfAppend</c>) and the MCP read probes <c>pg_settings</c> for it
    /// (<c>DarlingStoreMetricsReader.JobExecutionLoggingSql</c>). A drifted copy would not error: <c>pg_settings</c> returns no
    /// row and the read reports "the server has no such setting", indistinguishable from a plain-PostgreSQL store.
    ///
    /// <para>It lives here, not on the provisioner, because <c>DarlingManagedPostgres</c> is
    /// <c>[SupportedOSPlatform("windows")]</c> and a constant there makes every call site raise CA1416.</para>
    /// </summary>
    public const string JobExecutionLoggingSetting = "timescaledb.enable_job_execution_logging";

    /// <summary>
    /// Per-statement command timeout for the sweep (#2317), and at the worker's call site the budget for the WHOLE sweep via a
    /// linked CTS (see SweepStoreSelfMetricsAsync: the sweep is awaited on the main loop, so the sequential timeouts must not
    /// stack). The sizing queries (<c>hypertable_detailed_size</c> across every hypertable, sizing every chunk in one pass since
    /// #5857, and <c>pg_database_size</c>) outgrew Npgsql's default 30 seconds about 5 times a day on a 141-object store with
    /// a 100+ GB dimension. That surfaced as "Exception while reading from stream": Npgsql cancels the statement, the server
    /// logs 'canceling statement due to user request', and the client holds a torn stream, an ERROR that reads as a network
    /// fault. Five minutes matches DarlingRetention's destructive-statement budget. A sweep that cannot finish in that time
    /// should skip the tick (a self-healing one-hour gap) rather than retry into the same load.
    /// </summary>
    public const int SweepTimeoutSeconds = 300;
    /// <summary>How long the series is kept — 400 days, so a year-over-year forecast always has a full
    /// prior year plus headroom. Enforced by the sweep's own DELETE, not a retention policy.</summary>
    public const int RetentionDays = 400;

    /// <summary>The <c>object_kind</c> of the per-hypertable rows. Named for the reason
    /// <see cref="StoreObjectKind"/> gives: the MCP reader partitions and sums by kind, and a drifted
    /// spelling returns zero rows rather than an error. The value is part of the on-disk contract.</summary>
    public const string HypertableObjectKind = "hypertable";

    /// <summary>The <c>object_kind</c> of the two payload-dimension rows. See <see cref="HypertableObjectKind"/>.</summary>
    public const string DimensionObjectKind = "dimension";

    /// <summary>The <c>object_kind</c> of the per-background-job rows (#2136). See <see cref="HypertableObjectKind"/>.</summary>
    public const string BackgroundJobObjectKind = "background_job";

    /// <summary>
    /// The sizing CTEs the hypertable and continuous-aggregate size statements share (#5857). The caller puts a
    /// <c>targets(hypertable_schema, hypertable_name)</c> CTE in front: the hypertables, or the aggregates' materialization
    /// hypertables. They read every target's sizes in ONE pass over the catalogs instead of a
    /// <c>hypertable_detailed_size</c> and <c>chunk_compression_stats</c> call per hypertable.
    ///
    /// <para>Why. The cost of <c>hypertable_detailed_size</c> (5.3 s across 72 hypertables and 1,904 chunks, against 0.1 s for
    /// <c>chunk_compression_stats</c>) is one <c>relation_size</c> (file opens per fork, TOAST and index) per chunk and per
    /// compressed relation plus a catalog walk per hypertable. This form sizes the same population with
    /// <c>pg_total_relation_size</c>: the root, each chunk the public <c>chunks</c> view lists, and each chunk's compressed
    /// relation named by <c>compression_settings.compress_relid</c> (the join <see cref="TimescaleInventoriedPredicateSql"/>
    /// documents, identical on 2.28.1 and 2.30.1). Chunks come from the public view and relations from a name join to
    /// <c>pg_class</c> because the chunk catalog was rebuilt in 2.29.0 (#3918) and a join on its columns fails on one side. The
    /// compression bytes come from the public <c>chunk_compression_stats</c>, which reads stored catalog sizes with no file
    /// call, and naming no internal object survives a TimescaleDB rename. It has zero rows for a hypertable with compression
    /// off, so the sums stay NULL there.</para>
    ///
    /// <para>Totals equal <c>hypertable_detailed_size</c> byte for byte (pinned in StoreSelfMetricsTests). A <c>relpages</c>
    /// estimate costs no file call but is 0 until a relation is vacuumed or analysed, so the file calls remain and the cost
    /// still grows with chunk count, about 1.6 times lower than the function's. <c>chunk_counts</c> counts the <c>chunks</c>
    /// view's rows, as the aggregate arm always did. The hourly sweep writes <see cref="HypertableEstimateSizingCtesSql"/>
    /// instead and runs this exact form once a day (#5857).</para>
    /// </summary>
    public const string HypertableSizingCtesSql = @"all_chunks AS MATERIALIZED (
    SELECT hypertable_schema, hypertable_name, chunk_schema, chunk_name
    FROM timescaledb_information.chunks
),
chunk_rels AS (
    SELECT t.hypertable_schema, t.hypertable_name, pc.oid
    FROM targets t
    JOIN all_chunks ch
        ON  ch.hypertable_schema = t.hypertable_schema
        AND ch.hypertable_name = t.hypertable_name
    LEFT JOIN pg_namespace pn ON pn.nspname = ch.chunk_schema
    LEFT JOIN pg_class pc ON pc.relnamespace = pn.oid AND pc.relname = ch.chunk_name
),
chunk_counts AS (
    SELECT hypertable_schema, hypertable_name, count(*)::integer AS chunk_count
    FROM chunk_rels
    GROUP BY hypertable_schema, hypertable_name
),
sizes AS (
    SELECT hypertable_schema, hypertable_name, sum(pg_total_relation_size(oid))::bigint AS total_bytes
    FROM (
        SELECT t.hypertable_schema, t.hypertable_name, pc.oid
        FROM targets t
        JOIN pg_namespace pn ON pn.nspname = t.hypertable_schema
        JOIN pg_class pc ON pc.relnamespace = pn.oid AND pc.relname = t.hypertable_name
        UNION ALL
        SELECT hypertable_schema, hypertable_name, oid
        FROM chunk_rels
        UNION ALL
        SELECT r.hypertable_schema, r.hypertable_name, cs.compress_relid::oid
        FROM chunk_rels r
        JOIN _timescaledb_catalog.compression_settings cs ON cs.relid::oid = r.oid
        WHERE cs.compress_relid IS NOT NULL
    ) x
    GROUP BY hypertable_schema, hypertable_name
),
compression AS (
    SELECT t.hypertable_schema, t.hypertable_name,
           sum(s.before_compression_total_bytes)::bigint AS before_bytes,
           sum(s.after_compression_total_bytes)::bigint AS after_bytes
    FROM targets t
    CROSS JOIN LATERAL chunk_compression_stats(format('%I.%I', t.hypertable_schema, t.hypertable_name)::regclass) s
    GROUP BY t.hypertable_schema, t.hypertable_name
)";

    /// <summary>
    /// The ESTIMATE twin of <see cref="HypertableSizingCtesSql"/> (#5857): the same <c>targets</c> contract and output CTEs
    /// (<c>sizes</c>, <c>compression</c>, <c>chunk_counts</c>), but a compressed chunk is not sized from the file system, whose
    /// call per chunk made the exact insert grow with the chunk count (0.7 s on day 1 to 3.3 s on day 9 of a 2.4 GB store).
    /// <list type="bullet">
    /// <item>The root and every chunk that is NOT compressed (no <c>after_compression_total_bytes</c> in
    /// <c>chunk_compression_stats</c>, about two chunks per hypertable since <c>TimescaleSupport.CompressAfterDays</c> is 1)
    /// are summed from <c>pg_class.relpages</c> times the block size over the relation, its TOAST table and every index of
    /// either (#6971). That replaced a call costing 3 to 5 ms per chunk on Windows, a stat of every fork of every index.
    /// relpages is what the last VACUUM, ANALYZE or index build recorded, so a chunk still taking inserts reads a little low,
    /// and the free-space and visibility forks are not counted. The daily exact sweep corrects both;</item>
    /// <item>every compressed chunk by <c>after_compression_total_bytes</c>, which TimescaleDB recorded in its catalog (heap,
    /// TOAST and indexes of the compressed relation), with no file call.</item>
    /// </list>
    /// The compressed chunks' own relations are NOT sized, the saving and the main systematic error. After compression
    /// TimescaleDB truncates the chunk's relation to index metapages (16 KB) plus rows inserted since, so the estimate is a
    /// fixed 16 KB low per compressed chunk (7.3% on few-KB test chunks, 18% on a 1,000-chunk bench). The hourly sweep writes
    /// this form with <c>size_estimated = true</c> and one sweep a day writes the exact form
    /// (<see cref="ExactSizeIntervalHours"/>). <c>compressed_before_bytes</c>, <c>compressed_after_bytes</c> and
    /// <c>chunk_count</c> are computed as the exact form does. A hypertable with compression off has zero stats rows, so every
    /// chunk is sized and the estimate equals the exact total.
    /// </summary>
    public const string HypertableEstimateSizingCtesSql = @"all_chunks AS MATERIALIZED (
    SELECT hypertable_schema, hypertable_name, chunk_schema, chunk_name
    FROM timescaledb_information.chunks
),
chunk_rels AS (
    SELECT t.hypertable_schema, t.hypertable_name, ch.chunk_schema, ch.chunk_name, pc.oid
    FROM targets t
    JOIN all_chunks ch
        ON  ch.hypertable_schema = t.hypertable_schema
        AND ch.hypertable_name = t.hypertable_name
    LEFT JOIN pg_namespace pn ON pn.nspname = ch.chunk_schema
    LEFT JOIN pg_class pc ON pc.relnamespace = pn.oid AND pc.relname = ch.chunk_name
),
chunk_counts AS (
    SELECT hypertable_schema, hypertable_name, count(*)::integer AS chunk_count
    FROM chunk_rels
    GROUP BY hypertable_schema, hypertable_name
),
chunk_stats AS MATERIALIZED (
    SELECT t.hypertable_schema, t.hypertable_name, s.chunk_schema, s.chunk_name,
           s.before_compression_total_bytes, s.after_compression_total_bytes
    FROM targets t
    CROSS JOIN LATERAL chunk_compression_stats(format('%I.%I', t.hypertable_schema, t.hypertable_name)::regclass) s
),
sized_rels AS (
    SELECT t.hypertable_schema, t.hypertable_name, pc.oid
    FROM targets t
    JOIN pg_namespace pn ON pn.nspname = t.hypertable_schema
    JOIN pg_class pc ON pc.relnamespace = pn.oid AND pc.relname = t.hypertable_name
    UNION ALL
    SELECT r.hypertable_schema, r.hypertable_name, r.oid
    FROM chunk_rels r
    LEFT JOIN chunk_stats s
        ON  s.hypertable_schema = r.hypertable_schema
        AND s.hypertable_name = r.hypertable_name
        AND s.chunk_schema = r.chunk_schema
        AND s.chunk_name = r.chunk_name
    WHERE s.after_compression_total_bytes IS NULL
),
page_rels AS (
    SELECT hypertable_schema, hypertable_name, oid FROM sized_rels
    UNION ALL
    SELECT e.hypertable_schema, e.hypertable_name, c.reltoastrelid
    FROM sized_rels e
    JOIN pg_class c ON c.oid = e.oid
    WHERE c.reltoastrelid <> 0
    UNION ALL
    SELECT e.hypertable_schema, e.hypertable_name, i.indexrelid
    FROM sized_rels e
    JOIN pg_index i ON i.indrelid = e.oid
    UNION ALL
    SELECT e.hypertable_schema, e.hypertable_name, i.indexrelid
    FROM sized_rels e
    JOIN pg_class c ON c.oid = e.oid
    JOIN pg_index i ON i.indrelid = c.reltoastrelid
    WHERE c.reltoastrelid <> 0
),
sizes AS (
    SELECT hypertable_schema, hypertable_name, sum(bytes)::bigint AS total_bytes
    FROM (
        SELECT pr.hypertable_schema, pr.hypertable_name,
               greatest(p.relpages, 0)::bigint * current_setting('block_size')::bigint AS bytes
        FROM page_rels pr
        JOIN pg_class p ON p.oid = pr.oid
        UNION ALL
        SELECT hypertable_schema, hypertable_name, after_compression_total_bytes
        FROM chunk_stats
        WHERE after_compression_total_bytes IS NOT NULL
    ) x
    GROUP BY hypertable_schema, hypertable_name
),
compression AS (
    SELECT hypertable_schema, hypertable_name,
           sum(before_compression_total_bytes)::bigint AS before_bytes,
           sum(after_compression_total_bytes)::bigint AS after_bytes
    FROM chunk_stats
    GROUP BY hypertable_schema, hypertable_name
)";

    /// <summary>
    /// Whether an exact hypertable row exists at or after $1 (#5857). The sweep writes the estimate form when true, the exact
    /// form when false. The time bound lets the <c>idx_store_metrics_time</c> range serve it. $1 is a naive UTC timestamp: the
    /// sweep's clock minus <see cref="ExactSizeIntervalHours"/>. A pre-rung row has <c>size_estimated</c> NULL and does not
    /// count.
    /// </summary>
    public const string RecentExactSizeSql = $@"
SELECT EXISTS (
    SELECT 1
    FROM collect.store_metrics
    WHERE metric_time >= $1
      AND object_kind = '{HypertableObjectKind}'
      AND size_estimated = false)";

    /// <summary>
    /// <see cref="RecentExactSizeSql"/> for a store without TimescaleDB (#6245), which has no hypertable rows: whether an exact
    /// whole-store row exists at or after $1. A TimescaleDB store decides by its hypertable rows, so its whole-store row is
    /// exact on the same sweep.
    /// </summary>
    public const string RecentExactStoreSizeSql = $@"
SELECT EXISTS (
    SELECT 1
    FROM collect.store_metrics
    WHERE metric_time >= $1
      AND object_kind = '{StoreObjectKind}'
      AND size_estimated = false)";

    /// <summary>
    /// How old the newest exact hypertable row may be before the sweep writes the exact form again (#5857). 23 hours, not 24,
    /// so a host stopped nightly still gets an exact row each day it runs. The first sweep after the upgrade finds no exact row
    /// and is exact.
    /// </summary>
    public const int ExactSizeIntervalHours = 23;

    /// <summary>
    /// The per-hypertable rows, TimescaleDB stores only (the caller gates on the detected flag, and the
    /// <c>timescaledb_information</c> views do not exist on plain PostgreSQL). Sized in one pass over the catalogs
    /// (<see cref="HypertableSizingCtesSql"/>, #5857). <c>compressed_*_bytes</c> are NULL for a hypertable with no compressed
    /// chunks yet. $1 metric_time (naive UTC, one value per run).
    ///
    /// <para>The view itself excludes two classes of hypertable (#3582), not a filter of ours. Internal compressed hypertables
    /// (<c>compression_state &lt;&gt; 2</c>, which exist only before 2.29.0) are rightly excluded because
    /// <c>hypertable_detailed_size</c> on a user hypertable already includes its compressed chunk relations, byte-exact
    /// (verified on 2.28.1 and 2.30.1 against <c>pg_total_relation_size</c>). Every continuous aggregate's materialization
    /// (<c>ca.mat_hypertable_id IS NULL</c>) holds real bytes and is enumerated under NO name, the gap
    /// <see cref="ContinuousAggregateInsertSql"/> closes.</para>
    /// </summary>
    public const string HypertableInsertSql = $@"{HypertableInsertHeadSql}
{HypertableSizingCtesSql}
{HypertableSelectSql}
    false{HypertableTailSql}";

    /// <summary>
    /// The hypertable rows sized by the catalog estimate (#5857): <see cref="HypertableInsertSql"/> with
    /// <see cref="HypertableEstimateSizingCtesSql"/> and <c>size_estimated = true</c>. The hourly sweep writes this one and
    /// <see cref="HypertableInsertSql"/> once a day. Same columns and $1.
    /// </summary>
    public const string HypertableEstimateInsertSql = $@"{HypertableInsertHeadSql}
{HypertableEstimateSizingCtesSql}
{HypertableSelectSql}
    true{HypertableTailSql}";

    private const string HypertableInsertHeadSql = @"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, total_bytes, compressed_before_bytes, compressed_after_bytes, chunk_count, size_estimated)
WITH targets AS (
    SELECT hypertable_schema, hypertable_name
    FROM timescaledb_information.hypertables
),";

    private const string HypertableSelectSql = $@"SELECT
    $1,
    h.hypertable_name,
    '{HypertableObjectKind}',
    s.total_bytes,
    c.before_bytes,
    c.after_bytes,
    h.num_chunks,";

    private const string HypertableTailSql = @"
FROM timescaledb_information.hypertables h
LEFT JOIN sizes s
    ON  s.hypertable_schema = h.hypertable_schema
    AND s.hypertable_name = h.hypertable_name
LEFT JOIN compression c
    ON  c.hypertable_schema = h.hypertable_schema
    AND c.hypertable_name = h.hypertable_name";

    /// <summary>The <c>object_kind</c> of the per-continuous-aggregate rows (#3582). See
    /// <see cref="HypertableObjectKind"/> for why it is a const.</summary>
    public const string ContinuousAggregateObjectKind = "continuous_aggregate";

    /// <summary>
    /// The per-continuous-aggregate rows (#3582), TimescaleDB stores only. One row per aggregate in
    /// <c>timescaledb_information.continuous_aggregates</c> under its USER-FACING bare <c>view_name</c>, sized through its
    /// materialization hypertable by <see cref="HypertableSizingCtesSql"/> (#5857): total, pre/post-compression bytes and the
    /// chunk count from <c>timescaledb_information.chunks</c>.
    ///
    /// <para>The chunk count is its own CTE because the compression stats have ZERO rows for a hypertable with compression off
    /// (measured on 2.28.1), so a <c>count(*)</c> over them would report every uncompressed aggregate as chunkless. The
    /// <c>chunks</c> view lists every non-OSM chunk, materializations included, as the <c>hypertables</c> view does for
    /// <c>num_chunks</c>.</para>
    ///
    /// <para>The row does not carry <c>compression_enabled</c> or whether a refresh, compression or retention policy exists
    /// (#3581). They are STATE, not series, and the table has no column that could hold a bool without bending a byte or count
    /// column's meaning. <c>get_store_metrics</c> reads them LIVE from the same catalog views
    /// (<c>DarlingStoreMetricsReader.ContinuousAggregateStateSql</c>, the #2813 precedent) and joins by view name, so no
    /// migration rung is needed.</para>
    ///
    /// <para>Bare <c>view_name</c> shares the hypertable rows' exposure: same-named aggregates in different schemas would share
    /// a series. Every aggregate this product creates lives in <c>collect</c>. $1 metric_time.</para>
    /// </summary>
    public const string ContinuousAggregateInsertSql = $@"{ContinuousAggregateInsertHeadSql}
{HypertableSizingCtesSql}
{ContinuousAggregateSelectSql}
    false{ContinuousAggregateTailSql}";

    /// <summary>
    /// The aggregate rows sized by the catalog estimate (#5857): <see cref="ContinuousAggregateInsertSql"/> with
    /// <see cref="HypertableEstimateSizingCtesSql"/> and <c>size_estimated = true</c>. See <see cref="HypertableEstimateInsertSql"/>.
    /// </summary>
    public const string ContinuousAggregateEstimateInsertSql = $@"{ContinuousAggregateInsertHeadSql}
{HypertableEstimateSizingCtesSql}
{ContinuousAggregateSelectSql}
    true{ContinuousAggregateTailSql}";

    private const string ContinuousAggregateInsertHeadSql = @"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, total_bytes, compressed_before_bytes, compressed_after_bytes, chunk_count, size_estimated)
WITH targets AS (
    SELECT materialization_hypertable_schema AS hypertable_schema, materialization_hypertable_name AS hypertable_name
    FROM timescaledb_information.continuous_aggregates
),";

    private const string ContinuousAggregateSelectSql = $@"SELECT
    $1,
    ca.view_name,
    '{ContinuousAggregateObjectKind}',
    s.total_bytes,
    c.before_bytes,
    c.after_bytes,
    coalesce(n.chunk_count, 0),";

    private const string ContinuousAggregateTailSql = @"
FROM timescaledb_information.continuous_aggregates ca
LEFT JOIN sizes s
    ON  s.hypertable_schema = ca.materialization_hypertable_schema
    AND s.hypertable_name = ca.materialization_hypertable_name
LEFT JOIN compression c
    ON  c.hypertable_schema = ca.materialization_hypertable_schema
    AND c.hypertable_name = ca.materialization_hypertable_name
LEFT JOIN chunk_counts n
    ON  n.hypertable_schema = ca.materialization_hypertable_schema
    AND n.hypertable_name = ca.materialization_hypertable_name";

    /// <summary>
    /// The <c>object_name</c> a <see cref="BackgroundJobObjectKind"/> row carries, over a <c>timescaledb_information.jobs</c>
    /// row aliased <c>j</c>: <c>proc_name</c>, the hypertable or aggregate it serves, and <c>[job_id]</c>
    /// (<see cref="BackgroundJobInsertSql"/> says why). ONE expression because the sweep's write and the MCP reader's existence
    /// check (#4619) must agree byte for byte, and a drifted copy would call every live job dropped.
    /// </summary>
    public const string BackgroundJobObjectNameSql = "j.proc_name || coalesce(' ' || j.hypertable_name, '') || ' [' || j.job_id || ']'";

    /// <summary>
    /// The background-job rows (#2136), TimescaleDB stores only. The store's own background jobs (CAGG refreshes, compression,
    /// retention) are its heaviest recurring work and their runtimes scale SERIALLY with raw volume (the finalize hash-aggregate
    /// runs in one process: compression took 157 s and the interval_hourly refresh 96 s on a 52-server store). A job that
    /// outgrows its schedule interval compounds refresh lag silently, so one row per job per sweep makes that a series.
    /// object_name is <c>proc_name</c> plus the hypertable or CAGG it serves (the telemetry job has neither) plus a
    /// <c>[job_id]</c> suffix: without it, two user-added jobs sharing a proc_name, or two hypertable-less jobs, collide and
    /// the readers' DISTINCT ON drops one job's telemetry. job_id is stable for a job's lifetime. <c>schedule_interval_ms</c>
    /// makes "duration vs cadence" one division. $1 metric_time.
    /// </summary>
    public const string BackgroundJobInsertSql = $@"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, last_run_duration_ms, schedule_interval_ms, total_runs, total_failures)
SELECT
    $1,
    {BackgroundJobObjectNameSql},
    '{BackgroundJobObjectKind}',
    (EXTRACT(EPOCH FROM js.last_run_duration) * 1000)::bigint,
    (EXTRACT(EPOCH FROM j.schedule_interval) * 1000)::bigint,
    js.total_runs,
    js.total_failures
FROM timescaledb_information.job_stats AS js
JOIN timescaledb_information.jobs AS j USING (job_id)";

    /// <summary>
    /// The payload dimension rows — every store shape (the dims are plain tables everywhere). Table names
    /// are the <see cref="PayloadDimensions"/> compile-time constants, so interpolation is safe (the
    /// DarlingRetention.DeleteSqlFor reasoning). <c>row_count</c> is the planner's
    /// <c>pg_class.reltuples</c> ESTIMATE, not a <c>count(*)</c> (#5520). This used to be an exact count, chosen
    /// on the premise of an hourly index-only scan over the digest PK of a small heap, with the bytes in TOAST
    /// where a scan never goes. The premise does not hold on a large store: 329 calls measured 149,562 blocks and
    /// 25.9 s each (49.2 M blocks, 8,510 s in all), because the scan reads the index and whatever of the heap it
    /// must, and a table this size is not read cheaply once an hour for a figure whose job is "roughly how many
    /// distinct statements and plans are stored". <c>reltuples</c> is refreshed by every autovacuum and ANALYZE
    /// (the dims churn through row-capped deletes, so that is often), costs one catalog row, and is the same
    /// estimate <see cref="TableInsertSql"/> already uses, so <c>row_count</c> means one thing across the kinds
    /// that carry it. It is <c>-1</c> for a table never vacuumed or analysed (PostgreSQL 14+), which maps to NULL
    /// rather than a count of minus one, as it does there. Every reader of a dimension row's <c>row_count</c>
    /// passes it through (<c>get_store_metrics</c> and its daily series); none computes from it, and the test
    /// <c>NoReaderComputesFromADimensionRowCount</c> pins that. Because it is an estimate, the daily <c>row_count</c>
    /// series moves in steps between ANALYZE and autovacuum runs (flat for days, then a jump, so a flat day is not
    /// "no new rows"), and <c>reltuples</c> is a 4-byte float, so above about 16.7 M rows (2^24) the value is
    /// rounded to a multiple of the float's step. $1 metric_time.
    ///
    /// <para><b><c>toast_bytes</c> and <c>toast_live_bytes</c> (V137, #3783) — the dimension rows are the
    /// only kind that fills them.</b> <c>pg_total_relation_size</c> says how big the dimension is and nothing
    /// about how FULL its TOAST file is, and on one production store class the plan dimension's TOAST file
    /// sat at 154 GB for ~61 GB of live chunks — 40 % utilisation, ~93 GB of slack left by the V54 text→gz
    /// conversion plus ~755 k rows a day cycling through row-capped deletes, which ordinary <c>VACUUM</c>
    /// returns to the table and never to the OS. <c>toast_bytes</c> is <c>pg_relation_size(reltoastrelid)</c>:
    /// the TOAST relation's main fork, the file whose slack that read measured, taken through
    /// <c>NULLIF(reltoastrelid, 0)</c> so a table with no TOAST relation stores NULL rather than erroring
    /// (both dims have one — every table with a TOAST-able column gets one at CREATE — but the read says
    /// so rather than assuming it). Its index (<c>pg_toast_NNN_index</c>) is deliberately NOT included: the
    /// utilisation question is about the heap file's pages, and the index is already inside
    /// <c>total_bytes</c>.</para>
    ///
    /// <para><b><c>toast_live_bytes</c> is written <c>NULL</c> here, on purpose, because every extension-free
    /// read of it was measured and found wanting</b> (rig: TimescaleDB 2.28.1 / PostgreSQL 18, 215 MB of
    /// 9.6 KB TOASTed values, half deleted, ordinary <c>VACUUM</c>; <c>pgstattuple</c> as the oracle, 47.9 %
    /// live). <c>n_live_tup / (n_live_tup + n_dead_tup) × file</c> reads 100 % after a vacuum — the #3783 shape
    /// exactly — and is a lie. <c>n_live_tup(toast) × 1996</c> (chunk count × <c>TOAST_MAX_CHUNK_SIZE</c>) reads
    /// 48.9 %, honest on 9.6 KB values but overstating by up to one partial chunk per value, so a dimension
    /// whose values barely cross the TOAST threshold reads up to half again too high, and <c>n_live_tup</c>
    /// is exact only just after a vacuum. <c>pg_freespacemap</c>'s <c>file − sum(avail)</c> reads 48.5 % — a
    /// real byte measurement — but <c>CREATE EXTENSION pg_freespacemap</c> is a product dependency the
    /// maintainer decides, not this sweep. The column exists so that decision needs no rung; until it is
    /// made, a reader that finds NULL beside a non-NULL <c>toast_bytes</c> says "not measured" and computes
    /// nothing from the total. The literal <c>NULL::bigint</c> is typed so the UNION's column list resolves
    /// on every PostgreSQL major the store runs on. This INSERT never consults the extension; the one
    /// statement that does is <see cref="ToastLiveBytesUpdateSql"/>, run afterwards ONLY where the sweep has
    /// just found <c>pg_freespacemap</c> installed (#3783's code half), so the maintainer's single
    /// <c>CREATE EXTENSION</c> lights the utilisation surface without another release.</para>
    /// </summary>
    public const string DimensionInsertSql = $@"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, total_bytes, row_count, toast_bytes, toast_live_bytes)
SELECT
    $1,
    '{PayloadDimensions.QueryTextDimTable}',
    '{DimensionObjectKind}',
    pg_total_relation_size('collect.{PayloadDimensions.QueryTextDimTable}'),
    (SELECT CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END FROM pg_class AS c WHERE c.oid = 'collect.{PayloadDimensions.QueryTextDimTable}'::regclass),
    pg_relation_size(NULLIF((SELECT c.reltoastrelid FROM pg_class AS c WHERE c.oid = 'collect.{PayloadDimensions.QueryTextDimTable}'::regclass), 0)),
    NULL::bigint
UNION ALL
SELECT
    $1,
    '{PayloadDimensions.QueryPlanDimTable}',
    '{DimensionObjectKind}',
    pg_total_relation_size('collect.{PayloadDimensions.QueryPlanDimTable}'),
    (SELECT CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END FROM pg_class AS c WHERE c.oid = 'collect.{PayloadDimensions.QueryPlanDimTable}'::regclass),
    pg_relation_size(NULLIF((SELECT c.reltoastrelid FROM pg_class AS c WHERE c.oid = 'collect.{PayloadDimensions.QueryPlanDimTable}'::regclass), 0)),
    NULL::bigint";

    /// <summary>
    /// The plan dimension's row grows by the day partitions of <c>collect.plan_content</c> (#11516): the legacy table's figures
    /// <see cref="DimensionInsertSql"/> wrote plus every leaf of the partition tree (the DEFAULT partition included), under the one
    /// <c>query_plan_dim</c> row and name so the history lines up and the growth alert follows it. Run right after the dimension INSERT
    /// for the same metric time. A store without the table adds nothing. $1 metric_time.
    /// </summary>
    public const string PlanContentSizeUpdateSql = $@"
UPDATE collect.store_metrics AS m
SET    total_bytes = m.total_bytes + p.total_bytes,
       row_count = CASE WHEN m.row_count IS NULL AND p.row_count IS NULL THEN NULL ELSE coalesce(m.row_count, 0) + coalesce(p.row_count, 0) END,
       toast_bytes = CASE WHEN m.toast_bytes IS NULL AND p.toast_bytes IS NULL THEN NULL ELSE coalesce(m.toast_bytes, 0) + coalesce(p.toast_bytes, 0) END
FROM (
    SELECT coalesce(sum(pg_total_relation_size(t.relid)), 0)::bigint AS total_bytes,
           sum(CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END) AS row_count,
           sum(pg_relation_size(NULLIF(c.reltoastrelid, 0))) AS toast_bytes
    FROM pg_partition_tree(to_regclass($${PlanContentPartitions.ParentTable}$$)) AS t
    JOIN pg_class AS c ON c.oid = t.relid
    WHERE t.isleaf
) AS p
WHERE m.metric_time = $1
AND   m.object_kind = '{DimensionObjectKind}'
AND   m.object_name = '{PayloadDimensions.QueryPlanDimTable}'";

    /// <summary>
    /// The contrib module that lets the sweep measure <c>toast_live_bytes</c> (#3783). The probe and the MCP reader's
    /// NULL-column sentence both spell it, so it is named once.
    /// </summary>
    public const string FreespacemapExtensionName = "pg_freespacemap";

    /// <summary>
    /// One row when the extension is INSTALLED in this database, none otherwise (#3783). Uses <c>pg_extension</c>, not
    /// <c>pg_available_extensions</c>: the TimescaleDB image ships <c>pg_freespacemap</c> without creating it.
    /// A statement naming a missing function fails at analysis, so a <c>CASE WHEN EXISTS</c> inside
    /// <see cref="DimensionInsertSql"/> would fail the whole dimension arm. Hence a separate probe.
    /// $1 the extension name (<see cref="FreespacemapExtensionName"/>).
    /// </summary>
    public const string ExtensionInstalledSql = @"
SELECT 1
FROM pg_extension
WHERE extname = $1";

    /// <summary>
    /// Fills <c>toast_live_bytes</c> on the dimension rows the sweep just wrote, from the free-space map (#3783).
    /// Runs only after <see cref="ExtensionInstalledSql"/> found <see cref="FreespacemapExtensionName"/> installed.
    /// $1 metric_time, the same stamp the dimension INSERT carried, so only this run's rows are updated.
    ///
    /// <para><c>pg_freespace(reltoastrelid)</c> returns one row per page with its available bytes, so
    /// <c>toast_bytes - sum(avail)</c> is the live figure. Measured at 48.5 % against 47.9 % from <c>pgstattuple</c>.
    /// The small overstatement of live bytes (32-byte FSM buckets, pages no VACUUM has visited) cannot understate slack.</para>
    ///
    /// <para>It subtracts from the row's own <c>toast_bytes</c> so the published quotient uses one recorded size.
    /// <c>greatest(..., 0)</c> covers a file truncated by a concurrent VACUUM between the two statements.
    /// <c>reltoastrelid &lt;&gt; 0</c> guards the call because <c>pg_freespace(0)</c> raises (the filter runs on the
    /// <c>pg_class</c> scan before the lateral scan). <c>coalesce(sum(avail), 0)</c> because a zero-page TOAST file has
    /// no FSM rows and its live figure is a real zero.</para>
    ///
    /// <para>Cost: the function walks the free-space map and returns one row per page. Single-digit milliseconds on a
    /// 215 MB TOAST file, estimated at tens of seconds on 154 GB (unmeasured), inside the 300 s budget.</para>
    /// </summary>
    public const string ToastLiveBytesUpdateSql = $@"
UPDATE collect.store_metrics AS m
SET    toast_live_bytes = greatest(m.toast_bytes - f.free_bytes, 0)
FROM (
    SELECT
        d.dim_name,
        (SELECT coalesce(sum(fs.avail), 0)::bigint
           FROM pg_class AS c
           CROSS JOIN LATERAL pg_freespace(c.reltoastrelid) AS fs
          WHERE c.oid = ('collect.' || d.dim_name)::regclass
          AND   c.reltoastrelid <> 0) AS free_bytes
    FROM (VALUES ('{PayloadDimensions.QueryTextDimTable}'), ('{PayloadDimensions.QueryPlanDimTable}')) AS d(dim_name)
) AS f
WHERE m.metric_time = $1
AND   m.object_kind = '{DimensionObjectKind}'
AND   m.object_name = f.dim_name
AND   m.toast_bytes IS NOT NULL";

    /// <summary>The <c>object_kind</c> of the store's own checkpointer row (#3783). See
    /// <see cref="HypertableObjectKind"/> for why it is a const; the MCP reader and the self-alert both
    /// filter on it, and a drifted spelling would read as "no checkpointer row yet" forever.</summary>
    public const string CheckpointerObjectKind = "checkpointer";

    /// <summary>The <c>object_name</c> of the one <see cref="CheckpointerObjectKind"/> row — the 17+ view's
    /// name on EVERY major, including the ones that still serve the counters from <c>pg_stat_bgwriter</c>
    /// (#3783). One name, so a store that crosses a major upgrade keeps one series: the row is named for
    /// the process it measures, not for the catalog view the sweep happened to read it from.</summary>
    public const string CheckpointerObjectName = "pg_stat_checkpointer";

    /// <summary>The first PostgreSQL major with <c>pg_stat_checkpointer</c> (17). Below it the counters are columns of
    /// <c>pg_stat_bgwriter</c>. <see cref="SweepAsync"/> picks the statement by the connection's major, because a statement
    /// naming a missing view fails at analysis (see <see cref="ExtensionInstalledSql"/>).</summary>
    public const int CheckpointerViewMajorVersion = 17;

    /// <summary>
    /// The store's own checkpointer row (#3783), PostgreSQL 17+, one row per sweep with the CUMULATIVE counters:
    /// write and sync milliseconds (rounded from <c>double precision</c>) and the REQUESTED checkpoint count, the ones
    /// forced by WAL volume reaching <c>max_wal_size</c>.
    ///
    /// <para>The row stores raw counters and the read computes the interval. That keeps the row stateless across a
    /// service restart, makes a counter reset detectable from the rows (the newest counter reads below the previous one),
    /// and takes the interval from the two rows' <c>metric_time</c>. It matches the other <c>pg_stat_*</c> collector
    /// tables, so never <c>SUM()</c> a stored counter. <c>DarlingStoreMetricsReader.CheckpointerReading</c> takes the
    /// difference for the tool and the self-alert.</para>
    ///
    /// <para>Delta is newest minus previous on each counter. Any counter going backwards means
    /// <c>pg_stat_reset_shared('checkpointer')</c> (<c>'bgwriter'</c> before 17) or a restart without statistics
    /// persistence, so the interval is unmeasurable and every delta is NULL (the #3705 idiom). A reset followed within
    /// one interval by more activity than the whole prior lifetime reads as a small positive delta and is not guarded.</para>
    ///
    /// <para>V139, #3955: a clean restart keeps the counters and adds one requested checkpoint (the shutdown
    /// checkpoint, +1 per fast stop on 18.6). The row also stores <c>pg_postmaster_start_time()</c> as naive UTC
    /// (<c>AT TIME ZONE 'UTC'</c>, never a bare cast, which renders in the session's zone). The reader applies
    /// <see cref="PostmasterRestart"/>: across a restart the interval states no delta.</para>
    ///
    /// <para>V140, #4037: <c>num_timed</c> lets the reader judge average sync milliseconds per checkpoint
    /// (<c>SyncMs / (timed + requested)</c>). A NULL timed count reads as unmeasured, never zero.</para>
    ///
    /// <para>V156, #4834: the worker's once-a-minute sample finds the hour's longest single sync, stored as
    /// milliseconds ($2) and the naive-UTC time of the sample ($3). Both are NULL when the sampler took no difference
    /// in the hour. The casts are needed because a parameter in a SELECT list is otherwise inferred as text.</para>
    ///
    /// <para>$1 metric_time, $2 the longest sync in milliseconds (or NULL), $3 the sample's time, naive UTC (or NULL).</para>
    /// </summary>
    public const string CheckpointerInsertSql = $@"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, checkpoint_write_ms, checkpoint_sync_ms, checkpoints_requested, postmaster_start_time, checkpoints_timed, checkpoint_longest_sync_ms, checkpoint_longest_sync_at)
SELECT
    $1,
    '{CheckpointerObjectName}',
    '{CheckpointerObjectKind}',
    round(c.write_time)::bigint,
    round(c.sync_time)::bigint,
    c.num_requested,
    pg_postmaster_start_time() AT TIME ZONE 'UTC',
    c.num_timed,
    $2::bigint,
    $3::timestamp
FROM pg_stat_checkpointer AS c";

    /// <summary>
    /// <see cref="CheckpointerInsertSql"/> for PostgreSQL below <see cref="CheckpointerViewMajorVersion"/> (#3783):
    /// the same counters under their <c>pg_stat_bgwriter</c> names (<c>checkpoint_write_time</c>,
    /// <c>checkpoint_sync_time</c>, <c>checkpoints_req</c>), written under the same object name and kind so the series
    /// is one series. $1 metric_time, $2 the longest sync in milliseconds, $3 its sample's time.
    /// </summary>
    public const string CheckpointerBgwriterInsertSql = $@"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, checkpoint_write_ms, checkpoint_sync_ms, checkpoints_requested, postmaster_start_time, checkpoints_timed, checkpoint_longest_sync_ms, checkpoint_longest_sync_at)
SELECT
    $1,
    '{CheckpointerObjectName}',
    '{CheckpointerObjectKind}',
    round(b.checkpoint_write_time)::bigint,
    round(b.checkpoint_sync_time)::bigint,
    b.checkpoints_req,
    pg_postmaster_start_time() AT TIME ZONE 'UTC',
    b.checkpoints_timed,
    $2::bigint,
    $3::timestamp
FROM pg_stat_bgwriter AS b";

    /// <summary>
    /// The checkpointer's CUMULATIVE sync time in milliseconds, PostgreSQL 17+ (#4823). The worker reads it once a minute
    /// to find each single checkpoint sync inside an hour (#9549 looks for a store read or write that suffered in such a
    /// minute). The hourly row cannot show it: two counters an hour apart difference to an average, so one 23.5 s sync
    /// among four checkpoints reads as 5.9 s. Rounded as the hourly row rounds it. Nothing is written:
    /// <c>CheckpointSyncSampler</c> keeps the previous value in memory.
    /// </summary>
    public const string CheckpointerSyncTimeSql = "SELECT round(sync_time)::bigint FROM pg_stat_checkpointer";

    /// <summary>
    /// <see cref="CheckpointerSyncTimeSql"/> for PostgreSQL below <see cref="CheckpointerViewMajorVersion"/> (#4823):
    /// the same counter under the name <c>pg_stat_bgwriter</c> carried it by through 16, <c>checkpoint_sync_time</c>.
    /// </summary>
    public const string CheckpointerBgwriterSyncTimeSql = "SELECT round(checkpoint_sync_time)::bigint FROM pg_stat_bgwriter";

    /// <summary>
    /// The statement for a server of major version <paramref name="postgreSqlMajor"/> (#4823): the view's own statement
    /// from <see cref="CheckpointerViewMajorVersion"/> on, the <c>pg_stat_bgwriter</c> one below it.
    /// </summary>
    public static string CheckpointerSyncTimeSqlFor(int postgreSqlMajor) =>
        postgreSqlMajor >= CheckpointerViewMajorVersion ? CheckpointerSyncTimeSql : CheckpointerBgwriterSyncTimeSql;

    /// <summary>
    /// Reads the checkpointer's cumulative sync time in milliseconds (#4823), by the connection's reported major version
    /// (no round trip). Null when the view returns no row. The once-a-minute caller passes a token that cancels after a
    /// few seconds, which is the bound that matters on its loop. NOT failure-isolated: the caller decides what a
    /// failed read costs.
    /// </summary>
    public static async Task<long?> ReadCheckpointerSyncTimeMsAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken = default)
    {
        using var command = new NpgsqlCommand(CheckpointerSyncTimeSqlFor(connection.PostgreSqlVersion.Major), connection) { CommandTimeout = SweepTimeoutSeconds };
        return await command.ExecuteScalarAsync(cancellationToken) is long syncMs ? syncMs : null;
    }

    /// <summary>The <c>object_kind</c> of the named plain-table rows (#3582). See
    /// <see cref="HypertableObjectKind"/> for why it is a const.</summary>
    public const string TableObjectKind = "table";

    /// <summary>
    /// <c>config.config_alert_log</c>, schema-qualified, for <see cref="TableInsertSql"/> and the un-enumerated predicate.
    /// Its writers reach it through the bare name and the session <c>search_path</c>, so no owning class has a constant.
    /// </summary>
    public const string AlertLogTable = "config.config_alert_log";

    /// <summary>
    /// The size of a day-partitioned interval parent (#5571): the sum of <c>pg_total_relation_size</c> over its LEAF
    /// partitions, because the partitioned parent has no storage and reads 0. <c>pg_partition_tree</c> returns NO row for
    /// a plain table (not even its own leaf), so a store below the rung gets a NULL sum and the COALESCE falls back to the
    /// plain size.
    /// </summary>
    private const string IntervalLatestPartitionBytesSql =
        $"COALESCE((SELECT sum(pg_total_relation_size(t.relid)) FROM pg_partition_tree('collect.{QueryStoreIntervalLatest.TableName}'::regclass) AS t WHERE t.isleaf), pg_total_relation_size('collect.{QueryStoreIntervalLatest.TableName}'))::bigint";

    /// <summary>The wide parent's size, summed over its leaf partitions. See <see cref="IntervalLatestPartitionBytesSql"/>.</summary>
    private const string IntervalWidePartitionBytesSql =
        $"COALESCE((SELECT sum(pg_total_relation_size(t.relid)) FROM pg_partition_tree('collect.{QueryStoreIntervalWide.TableName}'::regclass) AS t WHERE t.isleaf), pg_total_relation_size('collect.{QueryStoreIntervalWide.TableName}'))::bigint";

    /// <summary>
    /// The row count of a day-partitioned interval parent (#5571): the sum of the leaf partitions' <c>reltuples</c>
    /// estimates, NULL where none has been vacuumed or analysed. The parent's own <c>reltuples</c> only moves on an ANALYZE
    /// of the parent. For a plain table <c>pg_partition_tree</c> returns no row, so the <c>NOT EXISTS</c> arm counts the
    /// table's own estimate.
    /// </summary>
    private const string IntervalLatestPartitionRowsSql =
        $"(SELECT sum(c.reltuples)::bigint FROM pg_class AS c WHERE c.reltuples >= 0 AND (c.oid IN (SELECT t.relid FROM pg_partition_tree('collect.{QueryStoreIntervalLatest.TableName}'::regclass) AS t WHERE t.isleaf) OR (c.oid = 'collect.{QueryStoreIntervalLatest.TableName}'::regclass AND NOT EXISTS (SELECT 1 FROM pg_partition_tree('collect.{QueryStoreIntervalLatest.TableName}'::regclass)))))";

    /// <summary>The wide parent's row estimate, summed over its leaf partitions. See <see cref="IntervalLatestPartitionRowsSql"/>.</summary>
    private const string IntervalWidePartitionRowsSql =
        $"(SELECT sum(c.reltuples)::bigint FROM pg_class AS c WHERE c.reltuples >= 0 AND (c.oid IN (SELECT t.relid FROM pg_partition_tree('collect.{QueryStoreIntervalWide.TableName}'::regclass) AS t WHERE t.isleaf) OR (c.oid = 'collect.{QueryStoreIntervalWide.TableName}'::regclass AND NOT EXISTS (SELECT 1 FROM pg_partition_tree('collect.{QueryStoreIntervalWide.TableName}'::regclass)))))";

    /// <summary>
    /// The named plain-table rows (#3582, #4609): <c>pg_total_relation_size</c> and a row count, for every store shape.
    /// These tables are neither hypertables nor payload dimensions, so naming them keeps them out of
    /// <see cref="OtherObjectKind"/>: <c>collect.query_store_text</c> (inline text store, 15 GiB on the largest production
    /// store), <c>collect.query_store_plan_map</c>, <c>config.config_alert_log</c>, <c>collect.oversized_plan_backlog</c>
    /// (#8817, 15.6 GiB on one store) and the four per-interval Query Store tables (#3953, #4382).
    ///
    /// <para>The two <c>_coverage</c> tables are not named: one row per server is too small to matter.</para>
    ///
    /// <para><c>object_name</c> is schema-qualified here, unlike every other kind, because this kind spans two schemas and
    /// the un-enumerated census (<c>DarlingStoreMetricsReader.LargestUnenumeratedSql</c>) names relations
    /// <c>schema.relation</c>, so a table keeps its name when it moves between them.</para>
    ///
    /// <para><c>row_count</c> is the planner's <c>reltuples</c> ESTIMATE, as for the dimension kind (#5520). An exact
    /// <c>count(*)</c> on <c>query_store_text</c> would read 15 GiB an hour (the dimension arm measured 149,562 blocks and
    /// 25.9 s a call, see <see cref="DimensionInsertSql"/>). <c>reltuples</c> is <c>-1</c> for a table never vacuumed or
    /// analysed (PostgreSQL 14+), which maps to NULL. $1 metric_time.</para>
    /// </summary>
    public const string TableInsertSql = $@"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, total_bytes, row_count)
SELECT
    $1,
    '{QueryStoreTextStore.TableName}',
    '{TableObjectKind}',
    pg_total_relation_size('{QueryStoreTextStore.TableName}'),
    (SELECT CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END FROM pg_class c WHERE c.oid = '{QueryStoreTextStore.TableName}'::regclass)
UNION ALL
SELECT
    $1,
    '{QueryStorePlanMap.TableName}',
    '{TableObjectKind}',
    pg_total_relation_size('{QueryStorePlanMap.TableName}'),
    (SELECT CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END FROM pg_class c WHERE c.oid = '{QueryStorePlanMap.TableName}'::regclass)
UNION ALL
SELECT
    $1,
    '{AlertLogTable}',
    '{TableObjectKind}',
    pg_total_relation_size('{AlertLogTable}'),
    (SELECT CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END FROM pg_class c WHERE c.oid = '{AlertLogTable}'::regclass)
UNION ALL
SELECT
    $1,
    'collect.{QueryStoreIntervalLatest.TableName}',
    '{TableObjectKind}',
    {IntervalLatestPartitionBytesSql},
    {IntervalLatestPartitionRowsSql}
UNION ALL
SELECT
    $1,
    'collect.{QueryStoreIntervalLatest.PendingTableName}',
    '{TableObjectKind}',
    pg_total_relation_size('collect.{QueryStoreIntervalLatest.PendingTableName}'),
    (SELECT CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END FROM pg_class c WHERE c.oid = 'collect.{QueryStoreIntervalLatest.PendingTableName}'::regclass)
UNION ALL
SELECT
    $1,
    'collect.{QueryStoreIntervalWide.TableName}',
    '{TableObjectKind}',
    {IntervalWidePartitionBytesSql},
    {IntervalWidePartitionRowsSql}
UNION ALL
SELECT
    $1,
    'collect.{QueryStoreIntervalWide.PendingTableName}',
    '{TableObjectKind}',
    pg_total_relation_size('collect.{QueryStoreIntervalWide.PendingTableName}'),
    (SELECT CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END FROM pg_class c WHERE c.oid = 'collect.{QueryStoreIntervalWide.PendingTableName}'::regclass)
UNION ALL
SELECT
    $1,
    '{OversizedPlanBacklog.TableName}',
    '{TableObjectKind}',
    pg_total_relation_size('{OversizedPlanBacklog.TableName}'),
    (SELECT CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END FROM pg_class c WHERE c.oid = '{OversizedPlanBacklog.TableName}'::regclass)";

    /// <summary>The <c>object_kind</c> of the user-schema catch-all row (#3582): every relation in a
    /// non-system schema that no named row accounts for. See <see cref="HypertableObjectKind"/> for why
    /// it is a const.</summary>
    public const string OtherObjectKind = "other";

    /// <summary>The <c>object_name</c> of the one <see cref="OtherObjectKind"/> row. A singleton per sweep,
    /// so the name is a fixed label rather than a relation's name.</summary>
    public const string OtherObjectName = "un-enumerated relations";

    /// <summary>The <c>object_kind</c> of the system catch-all row (#3582): <c>pg_catalog</c>,
    /// <c>information_schema</c>, and TimescaleDB's own schemas minus the chunk relations the hypertable
    /// and aggregate rows already size. See <see cref="HypertableObjectKind"/> for why it is a const.</summary>
    public const string SystemObjectKind = "system";

    /// <summary>The <c>object_name</c> of the one <see cref="SystemObjectKind"/> row.</summary>
    public const string SystemObjectName = "catalog and TimescaleDB internals";

    /// <summary>
    /// The relations the catch-all census considers, shared by the two sweep variants and the MCP reader's live top-N
    /// (#3582): ordinary tables, materialized views, partitioned parents and sequences, sized with
    /// <c>pg_total_relation_size</c> so indexes and TOAST ride along (hence no <c>relkind</c> <c>i</c>, <c>I</c>, <c>t</c>).
    /// <c>NOT c.relisshared</c> because the shared catalogs live in <c>global/</c>, outside <c>pg_database_size</c>:
    /// summing them made the census exceed the database by 512 KiB. Consumers supply aliases <c>c</c> (<c>pg_class</c>)
    /// and <c>n</c> (<c>pg_namespace</c>).
    /// </summary>
    public const string CensusRelationPredicateSql = $@"c.relkind IN ('r', 'm', 'p', 'S')
AND   NOT c.relisshared
AND   NOT (c.relispartition AND EXISTS (
        SELECT 1 FROM pg_inherits AS inh
        JOIN pg_class AS parent_c ON parent_c.oid = inh.inhparent
        JOIN pg_namespace AS parent_n ON parent_n.oid = parent_c.relnamespace
        WHERE inh.inhrelid = c.oid
        AND   (parent_n.nspname || '.' || parent_c.relname) IN (
            'collect.{QueryStoreIntervalLatest.TableName}',
            'collect.{QueryStoreIntervalWide.TableName}')))";

    /// <summary>
    /// Which side of the user/system line a relation falls on, over <c>n.nspname</c> (#3582): PostgreSQL's own schemas and
    /// every TimescaleDB schema (the <c>_timescaledb_</c> family and its two information schemas). Chunks are removed
    /// before this applies (<see cref="TimescaleInventoriedPredicateSql"/>), so the remainder is TimescaleDB bookkeeping
    /// and residue a reconciliation should count. <c>pg_toast</c> is not named because TOAST relations are
    /// <c>relkind = 't'</c>, already excluded by <see cref="CensusRelationPredicateSql"/>. <c>starts_with</c> rather than
    /// <c>LIKE</c> so the underscore is not a wildcard.
    /// </summary>
    public const string SystemSchemaPredicateSql =
        @"(n.nspname IN ('pg_catalog', 'information_schema', 'timescaledb_information', 'timescaledb_experimental')
       OR starts_with(n.nspname, '_timescaledb_'))";

    /// <summary>
    /// The relations a NAMED row already sizes, every store shape (#3582, #4609): the two payload dimensions and the named
    /// plain tables. A match here never lands in a catch-all row, or the reconciliation would count it twice. Every name
    /// is the same compile-time constant the INSERT arm interpolates, so the two cannot drift. The comparison is on the
    /// concatenated <c>schema.relation</c> because the table constants are compound (<c>"collect.query_store_text"</c>)
    /// and cannot be split at compile time. No product relation name contains a dot. Aliases <c>c</c> and <c>n</c> as on
    /// <see cref="CensusRelationPredicateSql"/>.
    /// </summary>
    public const string NamedRelationPredicateSql = $@"((n.nspname || '.' || c.relname) IN (
        'collect.{PayloadDimensions.QueryTextDimTable}',
        'collect.{PayloadDimensions.QueryPlanDimTable}',
        '{QueryStoreTextStore.TableName}',
        '{QueryStorePlanMap.TableName}',
        '{AlertLogTable}',
        'collect.{QueryStoreIntervalLatest.TableName}',
        'collect.{QueryStoreIntervalLatest.PendingTableName}',
        'collect.{QueryStoreIntervalWide.TableName}',
        'collect.{QueryStoreIntervalWide.PendingTableName}',
        '{OversizedPlanBacklog.TableName}')
       OR c.oid IN (SELECT t.relid FROM pg_partition_tree(to_regclass($${PlanContentPartitions.ParentTable}$$)) AS t))";

    /// <summary>
    /// The relations the TimescaleDB rows already size (#3582, #3918): every hypertable root in the <c>hypertables</c>
    /// view, every materialization root in <c>continuous_aggregates</c>, every chunk in <c>chunks</c>, and every relation
    /// holding a chunk's COMPRESSED data. That is the population <c>hypertable_detailed_size</c> adds up. Excluding them
    /// keeps the census from re-summing the ~40,000 chunk relations of a production store. The root and chunk arms join
    /// on <c>(schema, name)</c> rather than casting to <c>regclass</c>, because a cast on a gone relation RAISES and fails
    /// the sweep, where a name join matches nothing.
    ///
    /// <para>The public <c>chunks</c> view and not <c>_timescaledb_catalog.chunk</c> (#3918): TimescaleDB 2.29.0 dropped
    /// <c>chunk.schema_name</c>, <c>table_name</c> and <c>compressed_chunk_id</c> and added <c>relid regclass</c>, and
    /// PostgreSQL resolves column names at analysis, so a join on either shape fails the whole statement with 42703 on the
    /// other version. The <c>chunks</c> view keeps <c>chunk_schema</c> and <c>chunk_name</c> across the rewrite, so one
    /// statement serves 2.28.1 and 2.30.1 with no version probe.</para>
    ///
    /// <para>Compressed data is a fourth arm keyed on <c>compression_settings.compress_relid</c>. On 2.28.1 it lives in
    /// <c>compress_hyper_N_M_chunk</c>, an internal hypertable chunk. From 2.29.0 the compressed relation is in no chunk
    /// catalog row at all, and <c>compress_relid</c> is the one catalog that names it on every version. Without this arm
    /// the <see cref="SystemObjectKind"/> row counts those bytes a second time. On 2.28.1 the <c>chunks</c> view hides
    /// compressed chunks (<c>compression_state != 2</c>) and this arm removes them instead. Decompressing a chunk clears
    /// its <c>compress_relid</c> and dropping a chunk deletes the settings row. The comparison is on the OID the
    /// <c>regclass</c> column stores, which resolves no name and cannot raise.</para>
    ///
    /// <para>The 2.28.1 internal compressed hypertable roots (<c>_compressed_hypertable_N</c>, zero bytes) are not
    /// excluded: no named row sizes them, so they fall to <see cref="SystemObjectKind"/>. TimescaleDB-only. Aliases
    /// <c>c</c> and <c>n</c> as on <see cref="CensusRelationPredicateSql"/>.</para>
    /// </summary>
    public const string TimescaleInventoriedPredicateSql = @"NOT EXISTS (
        SELECT 1 FROM timescaledb_information.hypertables h
        WHERE h.hypertable_schema = n.nspname AND h.hypertable_name = c.relname)
AND   NOT EXISTS (
        SELECT 1 FROM timescaledb_information.continuous_aggregates ca
        WHERE ca.materialization_hypertable_schema = n.nspname AND ca.materialization_hypertable_name = c.relname)
AND   NOT EXISTS (
        SELECT 1 FROM timescaledb_information.chunks ch
        WHERE ch.chunk_schema = n.nspname AND ch.chunk_name = c.relname)
AND   NOT EXISTS (
        SELECT 1 FROM _timescaledb_catalog.compression_settings cs
        WHERE cs.compress_relid = c.oid)";

    /// <summary>
    /// The two catch-all rows (#3582), TimescaleDB variant: one <c>INSERT ... SELECT</c> over a census CTE of every
    /// relation no named row accounts for, split by <see cref="SystemSchemaPredicateSql"/> into
    /// <see cref="OtherObjectKind"/> (user schemas, the population the product might name next) and
    /// <see cref="SystemObjectKind"/> (the catalogs, which grow with the chunk count). <c>total_bytes</c> is the
    /// <c>pg_total_relation_size</c> sum and <c>chunk_count</c> the relation count. <c>coalesce(..., 0)</c> because an
    /// empty bucket is a zero, and both rows must be present every sweep so an absent row means the statement did not run.
    ///
    /// <para>Two rows because folding the catalogs into <c>other</c> would inflate it with <c>pg_catalog</c> tables no
    /// product would name, and leaving them out would show an unreconciled gap of a percent or more on every store.</para>
    ///
    /// <para>The statement touches <c>pg_class</c> once and sizes only the relations that survive the anti-joins, so its
    /// cost does not follow the chunk count. $1 metric_time.</para>
    /// </summary>
    public const string UnenumeratedInsertSql = $@"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, total_bytes, chunk_count)
WITH census AS (
    SELECT
        c.oid,
        {SystemSchemaPredicateSql} AS is_system
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE {CensusRelationPredicateSql}
    AND   NOT {NamedRelationPredicateSql}
    AND   {TimescaleInventoriedPredicateSql}
)
SELECT $1, '{OtherObjectName}', '{OtherObjectKind}', coalesce(sum(pg_total_relation_size(oid)), 0)::bigint, count(*)::integer
FROM census WHERE NOT is_system
UNION ALL
SELECT $1, '{SystemObjectName}', '{SystemObjectKind}', coalesce(sum(pg_total_relation_size(oid)), 0)::bigint, count(*)::integer
FROM census WHERE is_system";

    /// <summary>
    /// The two catch-all rows, plain-PostgreSQL variant (#3582): <see cref="UnenumeratedInsertSql"/> minus
    /// <see cref="TimescaleInventoriedPredicateSql"/>, because the TimescaleDB catalogs do not exist there. The collector
    /// tables are ordinary tables with no row of their own, so <see cref="OtherObjectKind"/> holds most of the database and
    /// the reader's coverage note says so. $1 metric_time.
    /// </summary>
    public const string UnenumeratedPlainInsertSql = $@"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, total_bytes, chunk_count)
WITH census AS (
    SELECT
        c.oid,
        {SystemSchemaPredicateSql} AS is_system
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE {CensusRelationPredicateSql}
    AND   NOT {NamedRelationPredicateSql}
)
SELECT $1, '{OtherObjectName}', '{OtherObjectKind}', coalesce(sum(pg_total_relation_size(oid)), 0)::bigint, count(*)::integer
FROM census WHERE NOT is_system
UNION ALL
SELECT $1, '{SystemObjectName}', '{SystemObjectKind}', coalesce(sum(pg_total_relation_size(oid)), 0)::bigint, count(*)::integer
FROM census WHERE is_system";

    /// <summary>
    /// The two catch-all rows sized from the catalog (#6971), the twin of <see cref="UnenumeratedInsertSql"/> in the form
    /// of <see cref="HypertableEstimateInsertSql"/> and <see cref="StoreEstimateInsertSql"/>: the sum of <c>relpages</c>
    /// times the block size over each census relation, its TOAST table and every index of either, with
    /// <c>size_estimated = true</c>. The exact statement measured 0.64 s from the file stats of every index fork. This one
    /// makes no file call. The hourly sweep writes this form and the exact sweep
    /// (<see cref="ExactSizeIntervalHours"/>) writes <see cref="UnenumeratedInsertSql"/>. $1 metric_time.
    /// </summary>
    public const string UnenumeratedEstimateInsertSql = $@"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, total_bytes, chunk_count, size_estimated)
WITH census AS (
    SELECT
        c.oid,
        {SystemSchemaPredicateSql} AS is_system
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE {CensusRelationPredicateSql}
    AND   NOT {NamedRelationPredicateSql}
    AND   {TimescaleInventoriedPredicateSql}
),{UnenumeratedEstimateTailSql}";

    /// <summary><see cref="UnenumeratedEstimateInsertSql"/> for a store without TimescaleDB, the twin of
    /// <see cref="UnenumeratedPlainInsertSql"/>. $1 metric_time.</summary>
    public const string UnenumeratedPlainEstimateInsertSql = $@"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, total_bytes, chunk_count, size_estimated)
WITH census AS (
    SELECT
        c.oid,
        {SystemSchemaPredicateSql} AS is_system
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE {CensusRelationPredicateSql}
    AND   NOT {NamedRelationPredicateSql}
),{UnenumeratedEstimateTailSql}";

    private const string UnenumeratedEstimateTailSql = $@"
page_rels AS (
    SELECT is_system, oid FROM census
    UNION ALL
    SELECT e.is_system, c.reltoastrelid
    FROM census e
    JOIN pg_class c ON c.oid = e.oid
    WHERE c.reltoastrelid <> 0
    UNION ALL
    SELECT e.is_system, i.indexrelid
    FROM census e
    JOIN pg_index i ON i.indrelid = e.oid
    UNION ALL
    SELECT e.is_system, i.indexrelid
    FROM census e
    JOIN pg_class c ON c.oid = e.oid
    JOIN pg_index i ON i.indrelid = c.reltoastrelid
    WHERE c.reltoastrelid <> 0
),
pages AS (
    SELECT pr.is_system, coalesce(sum(greatest(p.relpages, 0)), 0)::bigint AS page_count
    FROM page_rels pr
    JOIN pg_class p ON p.oid = pr.oid
    GROUP BY pr.is_system
)
SELECT $1, '{OtherObjectName}', '{OtherObjectKind}',
       coalesce((SELECT page_count FROM pages WHERE NOT is_system), 0) * current_setting('block_size')::bigint,
       (SELECT count(*)::integer FROM census WHERE NOT is_system),
       true
UNION ALL
SELECT $1, '{SystemObjectName}', '{SystemObjectKind}',
       coalesce((SELECT page_count FROM pages WHERE is_system), 0) * current_setting('block_size')::bigint,
       (SELECT count(*)::integer FROM census WHERE is_system),
       true";

    /// <summary>
    /// The <c>object_kind</c> of the owner's <c>job_history</c> evidence row (#3574). The MCP reader filters on it to find
    /// the one row that can make <c>recording</c> a measurement in managed mode. See <see cref="HypertableObjectKind"/>.
    /// </summary>
    public const string JobHistoryObjectKind = "job_history";

    /// <summary>
    /// The evidence read behind <c>recording</c> (#3574), named once because two consumers must count the same thing:
    /// the MCP reader runs it as the connection asking (<c>DarlingStoreMetricsReader.JobHistoryEvidenceSql</c> is this
    /// string) and <see cref="JobHistoryInsertSql"/> embeds it to run as the sweep's OWNER role. It lives here because the
    /// Storage project cannot reference the Service project and a retyped nine-column predicate would drift. The reasoning
    /// is on the reader's alias.
    ///
    /// <para>$1 is the window start, <c>timestamptz</c>, bound with <c>Kind = Utc</c>: the columns it is compared to are
    /// TimescaleDB's own <c>TIMESTAMPTZ</c>, the inverse of the store's naive-UTC rule.</para>
    /// </summary>
    public const string JobHistoryEvidenceSql = @"
SELECT
    current_user::text AS reader_role,
    pg_has_role(
        current_user,
        (SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname = current_database()),
        'MEMBER') IS TRUE AS reader_is_database_owner_member,
    (SELECT count(*) FROM timescaledb_information.jobs) AS job_count,
    (SELECT count(*)
       FROM timescaledb_information.jobs AS j
      WHERE pg_has_role(current_user, j.owner, 'MEMBER') IS TRUE) AS owner_member_job_count,
    (SELECT count(*)
       FROM timescaledb_information.job_history AS h
      WHERE h.start_time >= $1) AS rows_observed,
    (SELECT max(h.start_time) FROM timescaledb_information.job_history AS h) AS newest_row_at,
    (SELECT count(*)
       FROM timescaledb_information.job_stats AS js
      WHERE js.last_run_started_at >= $1) AS jobs_run_in_window,
    (SELECT max(NULLIF(js.last_run_started_at, '-infinity'::timestamptz))
       FROM timescaledb_information.job_stats AS js) AS newest_run_started_at";

    /// <summary>The evidence window <see cref="JobHistoryEvidenceSql"/> counts over, in hours — shared with
    /// the MCP reader for the same reason as the SQL. Fixed, not the tool's <c>days_back</c>: the question
    /// is whether the instrument is writing NOW, every job this product schedules runs at least daily, and
    /// the view's own retention policy trims rows after a month.</summary>
    public const int JobHistoryEvidenceWindowHours = 24;

    /// <summary>
    /// The owner's <c>job_history</c> evidence row (#3574), TimescaleDB stores only. The sweep runs on the OWNER pool, the
    /// role <c>timescaledb_information.job_history</c>'s ownership filter admits, runs <see cref="JobHistoryEvidenceSql"/>
    /// as that role and persists what it saw. In managed mode <c>get_store_metrics</c> reads as the <c>mcp</c> role, which
    /// the filter shows NOTHING, so this row lets it report the owner's count and where the number came from.
    ///
    /// <para>The column mapping is on the class summary. <c>row_count</c> is the owner's <c>rows_observed</c> ONLY when
    /// the view admits this role to every job's history (database-owner membership, or membership in every job's owner with
    /// at least one job), otherwise NULL, because a truncated count is not a count. <c>object_name</c> is that role.
    /// <c>total_runs</c> is the unfiltered population half. <c>last_run_duration_ms</c> is the newest row's AGE at the
    /// sweep (<c>$2 - newest_row_at</c>, NULL when the role saw no row ever). <c>schedule_interval_ms</c> carries the
    /// window width, computed from the binds (<c>$2 - $1</c>), so the row records the window it counted over.</para>
    ///
    /// <para>$1 is NOT metric_time here. The embedded evidence SELECT is shared verbatim with the MCP reader and binds its
    /// window start as $1, and renumbering it would mean two copies of the predicate. So $1 is the window start
    /// (<c>timestamptz</c>, <c>Kind = Utc</c>) and $2 is metric_time (naive UTC). <c>$2::timestamp AT TIME ZONE 'UTC'</c>
    /// makes the age subtraction between two <c>timestamptz</c> values.</para>
    /// </summary>
    public const string JobHistoryInsertSql = $@"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, row_count, total_runs, schedule_interval_ms, last_run_duration_ms)
SELECT
    $2,
    e.reader_role,
    '{JobHistoryObjectKind}',
    CASE
        WHEN e.reader_is_database_owner_member
          OR (e.job_count > 0 AND e.owner_member_job_count >= e.job_count)
        THEN e.rows_observed
    END,
    e.jobs_run_in_window,
    (EXTRACT(EPOCH FROM (($2::timestamp AT TIME ZONE 'UTC') - $1)) * 1000)::bigint,
    (EXTRACT(EPOCH FROM (($2::timestamp AT TIME ZONE 'UTC') - e.newest_row_at)) * 1000)::bigint
FROM ({JobHistoryEvidenceSql}
) AS e";

    /// <summary>
    /// The <c>object_kind</c> of the whole-store summary row, named once because several consumers must agree: this sweep
    /// writes it (<see cref="StoreInsertSql"/>), the disk-pressure check filters on it (<see cref="LatestStoreSizeSql"/>),
    /// and <c>DarlingMcpStoreMetricsTools</c> partitions its response by it. It is also the denominator the other kinds'
    /// bytes reconcile against (#3582).
    ///
    /// <para>A reader filtering on a kind the writer stopped writing gets ZERO ROWS, not an error, which every consumer
    /// maps to null, so a drifted spelling looks like a store that has not swept yet. The value is part of the on-disk
    /// contract and cannot be renamed without orphaning that history.</para>
    /// </summary>
    public const string StoreObjectKind = "store";

    /// <summary>
    /// The whole-store summary row. <c>pg_database_size</c> walks every file in the database directory, so its cost scales
    /// with the store, and this is the only place the product runs it on a cadence: hourly, on its own connection, under
    /// <see cref="SweepTimeoutSeconds"/> (a budget #2317 sized against a production store). The worker awaits this sweep
    /// inline, so its worst case still stalls per-server dispatch. <c>is_enabled</c> over the servers registry is the fleet
    /// reader's enabled predicate. $1 metric_time. #6245: this exact form runs once a day
    /// (<see cref="ExactSizeIntervalHours"/>) and writes <c>size_estimated = false</c>. The other sweeps write
    /// <see cref="StoreEstimateInsertSql"/>.
    /// </summary>
    public const string StoreInsertSql = $@"{StoreInsertHeadSql}
    pg_database_size(current_database()),
    (SELECT count(*)::integer FROM collect.servers WHERE is_enabled),
    false";

    /// <summary>
    /// The whole-store summary row sized from the catalog (#6245), the twin of <see cref="StoreInsertSql"/> and shaped like
    /// the hypertable estimate (#5857): the sum of <c>relpages</c> times the block size over every relation with storage
    /// (shared catalogs live in <c>global/</c> and are not in <c>pg_database_size</c>). <c>pg_database_size</c> opens every
    /// file, and a TimescaleDB store has a file per chunk and index (averaged 7.2 s, reached 77 s on a dev store). This
    /// reads <c>pg_class</c> and makes no file call. <c>relpages</c> is 0 or -1 until a VACUUM, ANALYZE or index build
    /// records it (floored at 0 here), so the figure lags the files and reads a little low. The hourly sweep writes
    /// this form with <c>size_estimated = true</c>. $1 metric_time.
    /// </summary>
    public const string StoreEstimateInsertSql = $@"{StoreInsertHeadSql}
    (SELECT coalesce(sum(greatest(c.relpages, 0)::bigint), 0)::bigint * current_setting('block_size')::bigint
     FROM pg_class c
     WHERE c.relkind IN ('r', 'i', 't', 'm', 'S')
       AND NOT c.relisshared),
    (SELECT count(*)::integer FROM collect.servers WHERE is_enabled),
    true";

    private const string StoreInsertHeadSql = $@"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, total_bytes, enabled_server_count, size_estimated)
SELECT
    $1,
    current_database(),
    '{StoreObjectKind}',";

    /// <summary>
    /// The newest recorded whole-store size in bytes, read by the store disk-pressure check to decorate its alert text
    /// instead of running <c>pg_database_size</c> every five minutes on the collection loop's serial thread (#3199).
    ///
    /// <para><c>pg_database_size</c> stats every file in the database directory, so its cost follows file count (chunks on a
    /// TimescaleDB store), not bytes. On a 225 GiB store 13 samples spanned 2,090-3,745 ms against a 5 s bound floored on a
    /// 4.05 GB fixture. This read is 0.101 ms cold (an <c>Index Scan Backward</c> on the V53 <c>(metric_time)</c> index).
    /// The walk still happens once an hour in <see cref="StoreInsertSql"/>, inside a sweep with a
    /// <see cref="SweepTimeoutSeconds"/> budget (#2317).</para>
    ///
    /// <para>The value is the newest recorded sample, so the alert text names the sample rather than claiming currency.
    /// <c>DarlingSelfAlertEvaluator.ApplyDiskPressureAsync</c> uses it in one sentence of the alert detail and never in a
    /// threshold, which is judged on the volume's free/total from <c>DriveInfo</c>. It is deliberately not age-bounded: a
    /// stale sweep is reported by the sweep's own surfaces (its Warning line, the <c>get_store_metrics</c> series and
    /// #3175's job-cadence self-alert). Over 30 days on one store the mean gap was 58.6 minutes and the largest 2.47 h, an
    /// observation and not a bound.</para>
    ///
    /// <para>The cheap scan depends on ordering. Every row of a <see cref="SweepAsync"/> run carries the same
    /// <c>metric_time</c> and <c>idx_store_metrics_time</c> (V53) indexes it alone, so the backward scan reaches this row
    /// early only because <see cref="StoreInsertSql"/> runs LAST in the sweep. Reordering the sweep, a <c>VACUUM</c> or a
    /// <c>REINDEX</c> could make the scan step past the rest of the tied group. The tied group is one sweep's output, which
    /// tracks the collector catalog and not retention or ingest, so it stays small. A composite
    /// <c>(object_kind, metric_time DESC)</c> index would make it exact and needs a migration rung.</para>
    ///
    /// <para><c>total_bytes IS NOT NULL</c> because the column is nullable for the per-hypertable rows, and a NULL newest
    /// row would mask a good older one. A store that has never completed a sweep returns no row, so the alert text carries
    /// no size. No parameters.</para>
    /// </summary>
    public const string LatestStoreSizeSql = "SELECT total_bytes" + LatestStoreSizeTail;

    /// <summary>The shared tail of <see cref="LatestStoreSizeSql"/> and <see cref="LatestStoreSizeWithTimeSql"/>:
    /// one definition, so the recorded-size predicate and ordering cannot drift between the two (#5718).</summary>
    private const string LatestStoreSizeTail = $@"
FROM collect.store_metrics
WHERE object_kind = '{StoreObjectKind}'
AND   total_bytes IS NOT NULL
ORDER BY metric_time DESC
LIMIT 1";

    /// <summary>
    /// <see cref="LatestStoreSizeSql"/> with the row's <c>metric_time</c> (naive UTC) added (#5718): the polled
    /// <c>get_store_host</c> reads take the store size from the hourly sweep, not <c>pg_database_size</c> on every poll, and
    /// report its age. Same predicate and ordering, so the same backward scan serves it. #6245: <c>size_estimated</c> is the
    /// third column, true for the hourly catalog estimate and false for the daily exact figure (NULL on a row without the
    /// column). No parameters.
    /// </summary>
    public const string LatestStoreSizeWithTimeSql = "SELECT total_bytes, metric_time, size_estimated" + LatestStoreSizeTail;

    /// <summary>
    /// Whether the newest recorded whole-store size (<see cref="LatestStoreSizeSql"/>) is the hourly catalog estimate
    /// (#6245): true for the estimate, false for the daily exact figure, NULL on a row without the marker. Same predicate
    /// and ordering. No parameters.
    /// </summary>
    public const string LatestStoreSizeEstimatedSql = "SELECT size_estimated" + LatestStoreSizeTail;

    /// <summary>The sweep's own retention — one bounded DELETE, no policy machinery. $1 cutoff (naive UTC,
    /// metric_time minus <see cref="RetentionDays"/> days).</summary>
    public const string RetentionDeleteSql = @"
DELETE FROM collect.store_metrics
WHERE metric_time < $1";

    /// <summary>
    /// One self-metrics run, all rows stamped with one <paramref name="utcNow"/>: the hypertable, continuous-aggregate,
    /// background-job and owner <c>job_history</c> rows (only when <paramref name="timescaleAvailable"/>), the dimension
    /// rows (plus <c>toast_live_bytes</c> where the store carries <see cref="FreespacemapExtensionName"/>), the
    /// checkpointer row (statement chosen by the connection's PostgreSQL major), the named plain-table rows, the two
    /// catch-all rows (TimescaleDB or plain variant by the same flag), the store summary row, then the retention DELETE.
    /// Returns the number of metric rows written, which the live-bytes UPDATE does not add to.
    /// <paramref name="checkpointLongestSyncMs"/> and <paramref name="checkpointLongestSyncAt"/> (#4834) are the hour's
    /// longest checkpoint sync and its sample time from the worker's minute sampler, written to the checkpointer row only.
    /// Both are null when the sampler took no difference in the hour.
    ///
    /// <para>Order matters for the reconciliation. Every sizing statement runs before <see cref="StoreInsertSql"/>'s
    /// <c>pg_database_size</c>, so the database figure is the newest reading and the MCP reader's residual is small and
    /// non-zero. The catch-all rows run last among the sizing statements so their population matches the named rows'.
    /// <see cref="LatestStoreSizeSql"/> documents the other property this order carries.</para>
    /// </summary>
    public static async Task<int> SweepAsync(
        NpgsqlConnection connection,
        bool timescaleAvailable,
        DateTime utcNow,
        ILogger? logger,
        long? checkpointLongestSyncMs,
        DateTime? checkpointLongestSyncAt,
        CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        /* Naive UTC by the product-wide cross-store contract — the same shape every collector stamps. */
        var metricTime = DateTime.SpecifyKind(utcNow, DateTimeKind.Unspecified);
        var written = 0;

        /* #5857: the exact sizes cost a file call per chunk, so the hourly rows come from the catalog estimate
           and one sweep a day (the first without an exact row in the last ExactSizeIntervalHours) is exact.
           One indexed read decides it, inside the same per-statement budget. #6245: the whole-store row follows the
           same decision (pg_database_size is the same file walk); a store without TimescaleDB has no hypertable rows,
           so it decides by its own exact whole-store row. */
        bool exact;
        using (var recent = new NpgsqlCommand(timescaleAvailable ? RecentExactSizeSql : RecentExactStoreSizeSql, connection) { CommandTimeout = SweepTimeoutSeconds })
        {
            recent.Parameters.AddWithValue(metricTime.AddHours(-ExactSizeIntervalHours));
            exact = !(bool)(await recent.ExecuteScalarAsync(cancellationToken))!;
        }

        if (timescaleAvailable)
        {
            logger?.LogDebug("Store self-metrics sweep sizes hypertables and aggregates with the {SizeForm} form", exact ? "exact" : "catalog estimate");

            using var hypertables = new NpgsqlCommand(exact ? HypertableInsertSql : HypertableEstimateInsertSql, connection) { CommandTimeout = SweepTimeoutSeconds };
            hypertables.Parameters.AddWithValue(metricTime);
            written += await hypertables.ExecuteNonQueryAsync(cancellationToken);

            /* #3582: the materializations the hypertables view structurally omits. */
            using var aggregates = new NpgsqlCommand(exact ? ContinuousAggregateInsertSql : ContinuousAggregateEstimateInsertSql, connection) { CommandTimeout = SweepTimeoutSeconds };
            aggregates.Parameters.AddWithValue(metricTime);
            written += await aggregates.ExecuteNonQueryAsync(cancellationToken);

            using var jobs = new NpgsqlCommand(BackgroundJobInsertSql, connection) { CommandTimeout = SweepTimeoutSeconds };
            jobs.Parameters.AddWithValue(metricTime);
            written += await jobs.ExecuteNonQueryAsync(cancellationToken);

            /* #3574: the owner's own reading of job_history, for the managed-mode reader that cannot take
               one. $1 is the evidence window start as an EXPLICIT timestamptz with Kind = Utc — the same
               bind the MCP reader makes and the inverse of every other bind in this sweep, because the
               columns it is compared to are TimescaleDB's own TIMESTAMPTZ (the reader's
               JobHistoryEvidenceSql paragraph has the full reasoning). $2 is the sweep's naive stamp. */
            using var history = new NpgsqlCommand(JobHistoryInsertSql, connection) { CommandTimeout = SweepTimeoutSeconds };
            history.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.TimestampTz,
                Value = DateTime.SpecifyKind(utcNow.AddHours(-JobHistoryEvidenceWindowHours), DateTimeKind.Utc),
            });
            history.Parameters.AddWithValue(metricTime);
            written += await history.ExecuteNonQueryAsync(cancellationToken);
        }

        using (var dimensions = new NpgsqlCommand(DimensionInsertSql, connection) { CommandTimeout = SweepTimeoutSeconds })
        {
            dimensions.Parameters.AddWithValue(metricTime);
            written += await dimensions.ExecuteNonQueryAsync(cancellationToken);
        }

        /* #11516: the plan dimension's row also carries the day partitions of plan_content. */
        using (var planContent = new NpgsqlCommand(PlanContentSizeUpdateSql, connection) { CommandTimeout = SweepTimeoutSeconds })
        {
            planContent.Parameters.AddWithValue(metricTime);
            await planContent.ExecuteNonQueryAsync(cancellationToken);
        }

        /* #3783: toast_live_bytes, ONLY where the maintainer has installed pg_freespacemap. Two statements
           rather than one because a statement naming pg_freespace() fails at analysis on a store without
           the extension, whichever CASE arm would have reached it (the ExtensionInstalledSql paragraph). On
           the shipped store the probe returns no row and the column stays the NULL the INSERT wrote. */
        bool freespacemapInstalled;
        using (var probe = new NpgsqlCommand(ExtensionInstalledSql, connection) { CommandTimeout = SweepTimeoutSeconds })
        {
            probe.Parameters.AddWithValue(FreespacemapExtensionName);
            freespacemapInstalled = await probe.ExecuteScalarAsync(cancellationToken) is not null;
        }

        if (freespacemapInstalled)
        {
            using var liveBytes = new NpgsqlCommand(ToastLiveBytesUpdateSql, connection) { CommandTimeout = SweepTimeoutSeconds };
            liveBytes.Parameters.AddWithValue(metricTime);
            await liveBytes.ExecuteNonQueryAsync(cancellationToken);
        }

        /* #3783: the store's own checkpointer counters, raw (the CheckpointerInsertSql paragraph says why
           the read differences them). The view moved in 17 and a statement naming a view the catalog lacks
           fails at analysis, so the major picks the statement here; Npgsql reports it from the server's
           startup parameters, no round trip. Every store shape: both views exist on plain PostgreSQL. */
        var checkpointerSql = connection.PostgreSqlVersion.Major >= CheckpointerViewMajorVersion
            ? CheckpointerInsertSql
            : CheckpointerBgwriterInsertSql;
        using (var checkpointer = new NpgsqlCommand(checkpointerSql, connection) { CommandTimeout = SweepTimeoutSeconds })
        {
            checkpointer.Parameters.AddWithValue(metricTime);
            /* #4834: the hour's longest single sync, typed explicitly because a NULL carries no type of its own. The
               instant is naive UTC like every stamp in this table. */
            checkpointer.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint,
                Value = checkpointLongestSyncMs is long longestMs ? longestMs : DBNull.Value,
            });
            checkpointer.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp,
                Value = checkpointLongestSyncAt is DateTime longestAt ? DateTime.SpecifyKind(longestAt, DateTimeKind.Unspecified) : DBNull.Value,
            });
            written += await checkpointer.ExecuteNonQueryAsync(cancellationToken);
        }

        /* #9419: the store's own WAL figures, raw like the checkpointer row. Failure-isolated inside: a role that cannot read them never fails the sweep. */
        written += await StoreWalFigures.CaptureAsync(connection, metricTime, logger, cancellationToken);

        /* #3582: the product-owned plain tables the inventory knows by name. */
        using (var tables = new NpgsqlCommand(TableInsertSql, connection) { CommandTimeout = SweepTimeoutSeconds })
        {
            tables.Parameters.AddWithValue(metricTime);
            written += await tables.ExecuteNonQueryAsync(cancellationToken);
        }

        /* #3582: everything else, attributed to a row so the total reconciles. The TimescaleDB variant
           removes chunk relations, their compressed relations (#3918) and the roots the hypertable/aggregate
           rows already size; the plain variant cannot name those catalogs and has nothing to remove. Last of
           the sizing statements on purpose — see the summary. */
        using (var unenumerated = new NpgsqlCommand(
            timescaleAvailable
                ? (exact ? UnenumeratedInsertSql : UnenumeratedEstimateInsertSql)
                : (exact ? UnenumeratedPlainInsertSql : UnenumeratedPlainEstimateInsertSql), connection)
            { CommandTimeout = SweepTimeoutSeconds })
        {
            unenumerated.Parameters.AddWithValue(metricTime);
            written += await unenumerated.ExecuteNonQueryAsync(cancellationToken);
        }

        using (var store = new NpgsqlCommand(exact ? StoreInsertSql : StoreEstimateInsertSql, connection) { CommandTimeout = SweepTimeoutSeconds })
        {
            store.Parameters.AddWithValue(metricTime);
            written += await store.ExecuteNonQueryAsync(cancellationToken);
        }

        using (var retention = new NpgsqlCommand(RetentionDeleteSql, connection) { CommandTimeout = SweepTimeoutSeconds })
        {
            retention.Parameters.AddWithValue(metricTime.AddDays(-RetentionDays));
            await retention.ExecuteNonQueryAsync(cancellationToken);
        }

        /* #9413: what each store table did this hour, as deltas. Its own rows and its own retention, so it adds nothing to the count above, and a failure
           inside it is logged there and never fails the sweep. */
        await StoreTableActivity.CaptureAsync(connection, timescaleAvailable, utcNow, logger, SweepTimeoutSeconds, cancellationToken);

        logger?.LogDebug("Store self-metrics sweep wrote {Rows} rows at {MetricTime}", written, metricTime);
        return written;
    }
}
