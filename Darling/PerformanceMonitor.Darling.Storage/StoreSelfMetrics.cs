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
/// The hourly store self-metrics sweep (#2068): the service measures its own store into <c>collect.store_metrics</c>.
/// All rows of a run share one <paramref name="metric_time"/>. Raw chunks age out, so chunk catalogs cannot rebuild it.
/// <list type="bullet">
/// <item><c>hypertable</c> and <c>continuous_aggregate</c> (#3582) rows need TimescaleDB (<see cref="TimescaleSupport"/>).
/// <c>timescaledb_information.hypertables</c> leaves aggregates' materialization hypertables out.</item>
/// <item><c>dimension</c> (plain <see cref="PayloadDimensions"/> tables), <c>table</c>, <c>other</c> and <c>system</c>
/// rows cover the rest of <c>pg_database_size</c> (#3582).</item>
/// <item><c>job_history</c> (#3574) holds the owner's reading: the <c>mcp</c> role sees nothing in the view.</item>
/// <item><c>checkpointer</c> (#3783), <c>wal</c> (#9419, <see cref="StoreWalFigures"/>) and <c>store</c> rows.</item>
/// </list>
///
/// <para>Each kind leaves unused columns NULL. On <c>other</c>/<c>system</c>, <c>chunk_count</c> is the relation count.
/// On <c>job_history</c>: <c>object_name</c> is the counting role, <c>row_count</c> the history rows in the window
/// (NULL if the role cannot see every job), <c>total_runs</c> the jobs whose newest start is inside the window,
/// <c>schedule_interval_ms</c> the window width, <c>last_run_duration_ms</c> the age of the newest history row.
/// <c>checkpointer</c> counters are cumulative, not deltas (#3783, #3955, #4834).</para>
///
/// <para><c>collect.store_metrics</c> must stay a plain table, out of the collector catalog, so
/// <see cref="TimescaleSupport"/> and DarlingRetention never touch it (pinned by test). Retention is one DELETE
/// (<see cref="RetentionDays"/>). The caller isolates failures.</para>
/// </summary>
public static class StoreSelfMetrics
{
    /// <summary>
    /// The TimescaleDB GUC behind <c>job_history</c> (#3175), named once so the provisioner and the MCP probe agree
    /// (a drifted name reads as plain PostgreSQL). Here, not on <c>DarlingManagedPostgres</c>, whose
    /// <c>[SupportedOSPlatform("windows")]</c> would raise CA1416.
    /// </summary>
    public const string JobExecutionLoggingSetting = "timescaledb.enable_job_execution_logging";

    /// <summary>
    /// Per-statement timeout for the sweep, and the worker's budget for the whole sweep (#2317, #5857): it is awaited
    /// on the main loop. Npgsql's 30 s default tears the stream on sizing queries. A sweep that cannot finish skips the
    /// tick.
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
    /// The sizing CTEs shared by the hypertable and continuous-aggregate size statements (#5857). The caller supplies a
    /// <c>targets(hypertable_schema, hypertable_name)</c> CTE. One pass over the catalogs, because a
    /// <c>hypertable_detailed_size</c> call per hypertable is far slower.
    ///
    /// <para>Sizes the root, each chunk in the public <c>chunks</c> view and each compressed relation
    /// (<c>compress_relid</c>, see <see cref="TimescaleInventoriedPredicateSql"/>), so it works across the 2.29.0 chunk
    /// catalog rebuild (#3918). Totals equal <c>hypertable_detailed_size</c> byte for byte (StoreSelfMetricsTests).
    /// Compression sums are NULL with compression off. The hourly sweep uses
    /// <see cref="HypertableEstimateSizingCtesSql"/> and runs this exact form once a day.</para>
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
    /// The ESTIMATE twin of <see cref="HypertableSizingCtesSql"/> (#5857), same <c>targets</c> contract and output CTEs,
    /// without a file call per chunk.
    /// <list type="bullet">
    /// <item>Roots and uncompressed chunks sum <c>pg_class.relpages</c> over the relation, TOAST and indexes (#6971).
    /// That reads a little low while a chunk takes inserts, and skips the free-space and visibility forks.</item>
    /// <item>Compressed chunks use <c>after_compression_total_bytes</c> from the catalog, with no file call. Their
    /// own truncated relations are not sized, so each reads slightly low.</item>
    /// </list>
    /// The hourly sweep writes this with <c>size_estimated = true</c>, and the exact form once a day
    /// (<see cref="ExactSizeIntervalHours"/>).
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
    /// The per-hypertable rows, TimescaleDB only (#5857, <see cref="HypertableSizingCtesSql"/>). <c>compressed_*_bytes</c>
    /// are NULL with no compressed chunks. $1 metric_time (naive UTC).
    /// <para>The view excludes internal compressed hypertables (their bytes count in the user hypertable) and
    /// continuous-aggregate materializations (#3582), which <see cref="ContinuousAggregateInsertSql"/> covers.</para>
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
    /// The per-continuous-aggregate rows (#3582), TimescaleDB only, under the bare <c>view_name</c> (aggregates live in
    /// <c>collect</c>), sized through the materialization hypertable (<see cref="HypertableSizingCtesSql"/>, #5857).
    ///
    /// <para>The chunk count is its own CTE because compression stats have zero rows with compression off. Policy and
    /// compression state are read live by <c>DarlingStoreMetricsReader.ContinuousAggregateStateSql</c> (#3581, #2813).
    /// $1 metric_time.</para>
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
    /// The background-job rows (#2136), TimescaleDB only, so a job outgrowing its schedule interval shows up.
    /// <c>object_name</c> ends in <c>[job_id]</c> so two jobs sharing a proc_name do not collide in the readers'
    /// DISTINCT ON. $1 metric_time.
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
    /// The payload dimension rows, every store shape. Table names are <see cref="PayloadDimensions"/> constants, so
    /// interpolation is safe. <c>row_count</c> is the <c>reltuples</c> estimate, not <c>count(*)</c> (#5520):
    /// <c>-1</c> (never analyzed) maps to NULL, it moves in steps, and no reader computes from it
    /// (<c>NoReaderComputesFromADimensionRowCount</c>). $1 metric_time.
    ///
    /// <para><c>toast_bytes</c> (V137, #3783) is the TOAST main fork without its index, NULL when there is no TOAST
    /// relation. <c>toast_live_bytes</c> is a typed <c>NULL::bigint</c> here: extension-free estimates are wrong.
    /// <see cref="ToastLiveBytesUpdateSql"/> fills it only where <c>pg_freespacemap</c> is installed.</para>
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
    /// One row when the extension is installed (#3783). <c>pg_extension</c>, because the image ships
    /// <c>pg_freespacemap</c> uncreated. A probe, because naming a missing function fails at analysis.
    /// $1 <see cref="FreespacemapExtensionName"/>.
    /// </summary>
    public const string ExtensionInstalledSql = @"
SELECT 1
FROM pg_extension
WHERE extname = $1";

    /// <summary>
    /// Fills <c>toast_live_bytes</c> on the dimension rows just written (#3783), only after
    /// <see cref="ExtensionInstalledSql"/> finds <see cref="FreespacemapExtensionName"/>. $1 metric_time.
    ///
    /// <para>Live is <c>toast_bytes - sum(pg_freespace avail)</c>, from the row's own size, floored at 0 for a
    /// concurrent VACUUM truncate. <c>reltoastrelid &lt;&gt; 0</c> guards the call because <c>pg_freespace(0)</c> raises.
    /// <c>coalesce</c> covers a zero-page TOAST file.</para>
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
    /// The store's checkpointer row (#3783), PostgreSQL 17+: CUMULATIVE write and sync milliseconds and REQUESTED
    /// checkpoint count. The reader differences consecutive rows, so never <c>SUM()</c> them. A counter going backwards
    /// (stats reset) makes every delta NULL (#3705). A restart adds one requested checkpoint, so the row stores
    /// <c>pg_postmaster_start_time()</c> in UTC and <see cref="PostmasterRestart"/> drops that interval (V139, #3955).
    /// <c>num_timed</c> NULL means unmeasured (V140, #4037). V156 (#4834) adds the hour's longest sync; its casts stop
    /// a SELECT-list parameter being inferred as text.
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
    /// Cumulative checkpointer sync milliseconds, PostgreSQL 17+ (#4823). The worker samples it each minute to find
    /// single slow syncs that the hourly difference averages away (#9549). <c>CheckpointSyncSampler</c> holds the
    /// previous value.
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
    /// The named plain-table rows (#3582, #4609, #8817, #3953, #4382), kept out of <see cref="OtherObjectKind"/>.
    /// <c>object_name</c> is schema-qualified, unlike other kinds, to match
    /// <c>DarlingStoreMetricsReader.LargestUnenumeratedSql</c>. The two <c>_coverage</c> tables are too small to name.
    ///
    /// <para><c>row_count</c> is the <c>reltuples</c> estimate (#5520, see <see cref="DimensionInsertSql"/>), <c>-1</c>
    /// mapped to NULL. $1 metric_time.</para>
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
    /// The relations the catch-all census considers (#3582), sized with <c>pg_total_relation_size</c> (so no index or
    /// TOAST relkinds). Shared catalogs live outside <c>pg_database_size</c>, hence <c>NOT c.relisshared</c>. Aliases
    /// <c>c</c> (<c>pg_class</c>) and <c>n</c> (<c>pg_namespace</c>).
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
    /// The user/system split over <c>n.nspname</c> (#3582): PostgreSQL's and TimescaleDB's schemas. <c>pg_toast</c> is
    /// already excluded by relkind. <c>starts_with</c>, so the underscore is not a <c>LIKE</c> wildcard.
    /// </summary>
    public const string SystemSchemaPredicateSql =
        @"(n.nspname IN ('pg_catalog', 'information_schema', 'timescaledb_information', 'timescaledb_experimental')
       OR starts_with(n.nspname, '_timescaledb_'))";

    /// <summary>
    /// The relations a NAMED row already sizes (#3582, #4609), so no catch-all counts them twice. It compares
    /// <c>schema.relation</c> because the table constants are compound. Aliases <c>c</c> and <c>n</c>.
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
    /// The relations the TimescaleDB rows already size (#3582, #3918): hypertable and materialization roots, chunks and
    /// compressed relations. Name joins, not <c>regclass</c> casts, which raise on a gone relation. The public
    /// <c>chunks</c> view, because 2.29.0 rebuilt the chunk catalog and either shape fails with 42703 on the other.
    ///
    /// <para>Compressed data is matched on <c>compression_settings.compress_relid</c> (an OID), the one catalog that
    /// names it on 2.28.1 and 2.29.0+. Without it <see cref="SystemObjectKind"/> counts it twice. Zero-byte
    /// <c>_compressed_hypertable_N</c> roots fall to that row. TimescaleDB-only. Aliases <c>c</c> and <c>n</c> as on
    /// <see cref="CensusRelationPredicateSql"/>.</para>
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
    /// The two catch-all rows (#3582), TimescaleDB variant: every relation no named row covers, split by
    /// <see cref="SystemSchemaPredicateSql"/> into <see cref="OtherObjectKind"/> and <see cref="SystemObjectKind"/>.
    /// Both rows are written every sweep (<c>coalesce</c> to 0), so an absent row means the statement did not run.
    /// $1 metric_time.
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
    /// <see cref="UnenumeratedInsertSql"/> from <c>relpages</c> times block size, with no file calls (#6971), written
    /// hourly with <c>size_estimated = true</c>. $1 metric_time.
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
    /// The evidence read behind <c>recording</c> (#3574), shared by the MCP reader
    /// (<c>DarlingStoreMetricsReader.JobHistoryEvidenceSql</c>) and <see cref="JobHistoryInsertSql"/> so they cannot
    /// drift. $1 is the window start, <c>timestamptz</c> with <c>Kind = Utc</c>, matching TimescaleDB's columns.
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
    /// The owner's <c>job_history</c> evidence row (#3574), TimescaleDB only: the view's ownership filter shows the
    /// <c>mcp</c> role nothing, so the sweep records what the owner sees. Column mapping is on the class summary.
    ///
    /// <para><c>row_count</c> is set only when the role sees every job's history, since a truncated count is not a
    /// count. $1 is the window start, not metric_time (<c>timestamptz</c> UTC, shared verbatim with
    /// <see cref="JobHistoryEvidenceSql"/>), and $2 is metric_time (naive UTC).</para>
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
    /// The <c>object_kind</c> of the whole-store summary row, named once: <see cref="StoreInsertSql"/> writes it,
    /// <see cref="LatestStoreSizeSql"/> and <c>DarlingMcpStoreMetricsTools</c> read it (#3582). It is on-disk data:
    /// renaming it orphans history, and a drifted reader gets no rows rather than an error.
    /// </summary>
    public const string StoreObjectKind = "store";

    /// <summary>
    /// The exact whole-store summary row via <c>pg_database_size</c>, which walks every file, so it runs once a day
    /// (#6245, <see cref="ExactSizeIntervalHours"/>, <c>size_estimated = false</c>) under
    /// <see cref="SweepTimeoutSeconds"/> (#2317). Other sweeps write <see cref="StoreEstimateInsertSql"/>. $1 metric_time.
    /// </summary>
    public const string StoreInsertSql = $@"{StoreInsertHeadSql}
    pg_database_size(current_database()),
    (SELECT count(*)::integer FROM collect.servers WHERE is_enabled),
    false";

    /// <summary>
    /// The whole-store summary row from <c>pg_class.relpages</c> times block size, with no file calls (#6245, #5857).
    /// It lags and reads a little low, since <c>relpages</c> is 0 or -1 (floored at 0) until VACUUM or ANALYZE.
    /// Written hourly with <c>size_estimated = true</c>. $1 metric_time.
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
    /// The newest recorded whole-store size, so the disk-pressure check need not run <c>pg_database_size</c>, which
    /// stats every file, on the collection loop's serial thread (#3199, #2317). It only decorates the alert text and is
    /// not age-bounded: stale sweeps are reported elsewhere.
    ///
    /// <para>The backward scan of <c>idx_store_metrics_time</c> (V53) is cheap only because
    /// <see cref="StoreInsertSql"/> runs LAST in <see cref="SweepAsync"/>. <c>total_bytes IS NOT NULL</c> skips rows
    /// where the column is NULL. No row before the first sweep. No parameters.</para>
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
    /// <see cref="LatestStoreSizeSql"/> plus <c>metric_time</c> and <c>size_estimated</c> (#5718, #6245) for the polled
    /// <c>get_store_host</c> reads. NULL <c>size_estimated</c> on rows without the column. No parameters.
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
    /// One self-metrics run, all rows stamped <paramref name="utcNow"/>, then the retention DELETE. TimescaleDB rows
    /// need <paramref name="timescaleAvailable"/>. Returns rows written, not counting the live-bytes UPDATE.
    /// <paramref name="checkpointLongestSyncMs"/> and <paramref name="checkpointLongestSyncAt"/> (#4834) go on the
    /// checkpointer row and are null when the sampler took no difference.
    ///
    /// <para>Order matters: sizing statements run before <see cref="StoreInsertSql"/>'s <c>pg_database_size</c> so the
    /// reader's residual stays small, the catch-alls last so their population matches, and see
    /// <see cref="LatestStoreSizeSql"/>.</para>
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
