/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Store self-metrics reads for the MCP/web surface (#2068) over <c>collect.store_metrics</c>: the latest snapshot per object
/// and the daily series (the last sample of each object per day). The daily grain drops a day's peak, so it cannot answer a maximum question (#3119).
/// </summary>
internal static class DarlingStoreMetricsReader
{
    /// <summary>
    /// Latest snapshot per object: each (kind, name)'s newest row. The two trailing TOAST columns (V137, #3783) are non-NULL on <c>dimension</c> rows only.
    /// <para>#3934: a skip-scan over <c>idx_store_metrics_kind_name_time</c> (<c>PgTableTuning.Statements</c>), because <c>DISTINCT ON</c> sorted every retained row
    /// (7,772 ms against 15 ms with identical rows), a cost that grows with store age.</para>
    /// </summary>
    public const string StoreMetricsLatestSql = @"
WITH RECURSIVE objects AS (
    (
        SELECT object_kind, object_name
        FROM collect.store_metrics
        ORDER BY object_kind, object_name
        LIMIT 1
    )
    UNION ALL
    SELECT next_object.object_kind, next_object.object_name
    FROM objects
    CROSS JOIN LATERAL
    (
        SELECT object_kind, object_name
        FROM collect.store_metrics
        WHERE (object_kind, object_name) > (objects.object_kind, objects.object_name)
        ORDER BY object_kind, object_name
        LIMIT 1
    ) AS next_object
)
SELECT
    latest.object_kind,
    latest.object_name,
    latest.metric_time,
    latest.total_bytes,
    latest.compressed_before_bytes,
    latest.compressed_after_bytes,
    latest.chunk_count,
    latest.row_count,
    latest.enabled_server_count,
    latest.last_run_duration_ms,
    latest.schedule_interval_ms,
    latest.total_runs,
    latest.total_failures,
    latest.toast_bytes,
    latest.toast_live_bytes,
    latest.size_estimated
FROM objects
CROSS JOIN LATERAL
(
    SELECT
        object_kind,
        object_name,
        metric_time,
        total_bytes,
        compressed_before_bytes,
        compressed_after_bytes,
        chunk_count,
        row_count,
        enabled_server_count,
        last_run_duration_ms,
        schedule_interval_ms,
        total_runs,
        total_failures,
        toast_bytes,
        toast_live_bytes,
        size_estimated
    FROM collect.store_metrics
    WHERE object_kind = objects.object_kind
    AND   object_name = objects.object_name
    ORDER BY metric_time DESC
    LIMIT 1
) AS latest
ORDER BY latest.object_kind, latest.object_name";

    /// <summary>The daily series: the last sample of each object per day. A hypertable or aggregate day keeps its newest exact row when it has one,
    /// so a growth never subtracts an estimate from an exact size (#5857, #6971). Not a per-day maximum (#3119).
    /// The last column is the kept row's own <c>metric_time</c> (#4734). $1 window start (naive UTC).</summary>
    public const string StoreMetricsDailySql = @"
SELECT DISTINCT ON (object_kind, object_name, date_trunc('day', metric_time))
    object_kind,
    object_name,
    date_trunc('day', metric_time) AS day,
    total_bytes,
    compressed_before_bytes,
    compressed_after_bytes,
    chunk_count,
    row_count,
    enabled_server_count,
    last_run_duration_ms,
    schedule_interval_ms,
    total_runs,
    total_failures,
    toast_bytes,
    toast_live_bytes,
    metric_time,
    size_estimated
FROM collect.store_metrics
WHERE metric_time >= $1
ORDER BY object_kind, object_name, date_trunc('day', metric_time), (size_estimated IS TRUE), metric_time DESC";

    /// <summary>
    /// <see cref="StoreMetricsDailySql"/> for one object kind, <c>$2</c> (#9429). The growth forecast needs only the store's own total, and reading every table and
    /// index row of the window made each <c>get_store_host</c> call pay for rows it discarded. Same selection and order per object as the full read.
    /// </summary>
    public const string StoreMetricsDailyForKindSql = @"
SELECT DISTINCT ON (object_kind, object_name, date_trunc('day', metric_time))
    object_kind,
    object_name,
    date_trunc('day', metric_time) AS day,
    total_bytes,
    compressed_before_bytes,
    compressed_after_bytes,
    chunk_count,
    row_count,
    enabled_server_count,
    last_run_duration_ms,
    schedule_interval_ms,
    total_runs,
    total_failures,
    toast_bytes,
    toast_live_bytes,
    metric_time,
    size_estimated
FROM collect.store_metrics
WHERE metric_time >= $1
AND   object_kind = $2
ORDER BY object_kind, object_name, date_trunc('day', metric_time), (size_estimated IS TRUE), metric_time DESC";

    /// <summary><see cref="StoreMetricsDailyEstimatesSql"/> for ONE object kind, <c>$2</c>, beside <see cref="StoreMetricsDailyForKindSql"/> (#9429).</summary>
    public const string StoreMetricsDailyEstimatesForKindSql = @"
SELECT DISTINCT ON (object_kind, object_name, date_trunc('day', metric_time))
    object_kind,
    object_name,
    date_trunc('day', metric_time) AS day,
    total_bytes,
    metric_time
FROM collect.store_metrics
WHERE metric_time >= $1
AND   object_kind = $2
AND   size_estimated IS TRUE
ORDER BY object_kind, object_name, date_trunc('day', metric_time), metric_time DESC";

    /// <summary>
    /// The names of kind <c>$2</c> and its days (#10086), shared by the by-day kind reads. <c>names</c> is the skip-scan of <see cref="StoreMetricsLatestSql"/> for one kind.
    /// <c>days</c> runs from <c>$1</c> (or the oldest row, whichever is later) to the kind's newest row.
    /// </summary>
    private const string KindNamesAndDaysCte = @"
WITH RECURSIVE names AS (
    (
        SELECT object_name
        FROM collect.store_metrics
        WHERE object_kind = $2
        ORDER BY object_name
        LIMIT 1
    )
    UNION ALL
    SELECT next_name.object_name
    FROM names
    CROSS JOIN LATERAL
    (
        SELECT object_name
        FROM collect.store_metrics
        WHERE object_kind = $2
        AND   object_name > names.object_name
        ORDER BY object_name
        LIMIT 1
    ) AS next_name
),
days AS (
    SELECT series.day
    FROM generate_series(
        greatest(date_trunc('day', $1::timestamp), date_trunc('day', (SELECT min(metric_time) FROM collect.store_metrics))),
        date_trunc('day', (SELECT max(metric_time) FROM collect.store_metrics WHERE object_kind = $2)),
        interval '1 day') AS series(day)
)";

    /// <summary>
    /// <see cref="StoreMetricsDailyForKindSql"/> as one probe a day (#10086), with the same columns, rows and order. Each (name, day) asks for its newest non-estimate row,
    /// and only when it has none, its newest estimate. The literal <c>size_estimated IS NOT TRUE</c> lets the planner prove
    /// <see cref="PgTableTuning.StoreMetricsNotEstimatedIndexName"/> applies. $1 window start (naive UTC), $2 object kind.
    /// </summary>
    public const string StoreMetricsDailyForKindByDaySql = KindNamesAndDaysCte + @"
SELECT
    pick.object_kind,
    pick.object_name,
    pick.day,
    pick.total_bytes,
    pick.compressed_before_bytes,
    pick.compressed_after_bytes,
    pick.chunk_count,
    pick.row_count,
    pick.enabled_server_count,
    pick.last_run_duration_ms,
    pick.schedule_interval_ms,
    pick.total_runs,
    pick.total_failures,
    pick.toast_bytes,
    pick.toast_live_bytes,
    pick.metric_time,
    pick.size_estimated
FROM names
CROSS JOIN days
CROSS JOIN LATERAL
(
    SELECT first_row.*
    FROM
    (
        (
            SELECT
                object_kind,
                object_name,
                days.day AS day,
                total_bytes,
                compressed_before_bytes,
                compressed_after_bytes,
                chunk_count,
                row_count,
                enabled_server_count,
                last_run_duration_ms,
                schedule_interval_ms,
                total_runs,
                total_failures,
                toast_bytes,
                toast_live_bytes,
                metric_time,
                size_estimated
            FROM collect.store_metrics
            WHERE object_kind = $2
            AND   object_name = names.object_name
            AND   metric_time >= $1
            AND   metric_time >= days.day
            AND   metric_time <  days.day + interval '1 day'
            AND   size_estimated IS NOT TRUE
            ORDER BY metric_time DESC
            LIMIT 1
        )
        UNION ALL
        (
            SELECT
                object_kind,
                object_name,
                days.day AS day,
                total_bytes,
                compressed_before_bytes,
                compressed_after_bytes,
                chunk_count,
                row_count,
                enabled_server_count,
                last_run_duration_ms,
                schedule_interval_ms,
                total_runs,
                total_failures,
                toast_bytes,
                toast_live_bytes,
                metric_time,
                size_estimated
            FROM collect.store_metrics
            WHERE object_kind = $2
            AND   object_name = names.object_name
            AND   metric_time >= $1
            AND   metric_time >= days.day
            AND   metric_time <  days.day + interval '1 day'
            AND   size_estimated IS TRUE
            ORDER BY metric_time DESC
            LIMIT 1
        )
    ) AS first_row
    LIMIT 1
) AS pick
ORDER BY pick.object_name, pick.day";

    /// <summary>
    /// <see cref="StoreMetricsDailyEstimatesForKindSql"/> as one probe a day (#10086): each (name, day) asks <see cref="StoreMetricsLatestIndexName"/> for its newest estimate row.
    /// $1 window start (naive UTC), $2 object kind.
    /// </summary>
    public const string StoreMetricsDailyEstimatesForKindByDaySql = KindNamesAndDaysCte + @"
SELECT
    pick.object_kind,
    pick.object_name,
    pick.day,
    pick.total_bytes,
    pick.metric_time
FROM names
CROSS JOIN days
CROSS JOIN LATERAL
(
    SELECT
        object_kind,
        object_name,
        days.day AS day,
        total_bytes,
        metric_time
    FROM collect.store_metrics
    WHERE object_kind = $2
    AND   object_name = names.object_name
    AND   metric_time >= $1
    AND   metric_time >= days.day
    AND   metric_time <  days.day + interval '1 day'
    AND   size_estimated IS TRUE
    ORDER BY metric_time DESC
    LIMIT 1
) AS pick
ORDER BY pick.object_name, pick.day";

    /// <summary>
    /// The newest estimate row of each object per day (#5857). A growth subtracts like from like, so a day whose kept point is exact
    /// can still need its estimate row as the other end. $1 window start (naive UTC).
    /// </summary>
    public const string StoreMetricsDailyEstimatesSql = @"
SELECT DISTINCT ON (object_kind, object_name, date_trunc('day', metric_time))
    object_kind,
    object_name,
    date_trunc('day', metric_time) AS day,
    total_bytes,
    metric_time
FROM collect.store_metrics
WHERE metric_time >= $1
AND   size_estimated IS TRUE
ORDER BY object_kind, object_name, date_trunc('day', metric_time), metric_time DESC";

    /// <summary>
    /// <see cref="StoreMetricsDailySql"/> for one object, kind <c>$2</c> and name <c>$3</c> (#10086): one range of <see cref="StoreMetricsLatestIndexName"/>.
    /// </summary>
    public const string StoreMetricsDailyForObjectSql = @"
SELECT DISTINCT ON (object_kind, object_name, date_trunc('day', metric_time))
    object_kind,
    object_name,
    date_trunc('day', metric_time) AS day,
    total_bytes,
    compressed_before_bytes,
    compressed_after_bytes,
    chunk_count,
    row_count,
    enabled_server_count,
    last_run_duration_ms,
    schedule_interval_ms,
    total_runs,
    total_failures,
    toast_bytes,
    toast_live_bytes,
    metric_time,
    size_estimated
FROM collect.store_metrics
WHERE metric_time >= $1
AND   object_kind = $2
AND   object_name = $3
ORDER BY object_kind, object_name, date_trunc('day', metric_time), (size_estimated IS TRUE), metric_time DESC";

    /// <summary><see cref="StoreMetricsDailyEstimatesSql"/> for ONE object, beside <see cref="StoreMetricsDailyForObjectSql"/> (#10086).</summary>
    public const string StoreMetricsDailyEstimatesForObjectSql = @"
SELECT DISTINCT ON (object_kind, object_name, date_trunc('day', metric_time))
    object_kind,
    object_name,
    date_trunc('day', metric_time) AS day,
    total_bytes,
    metric_time
FROM collect.store_metrics
WHERE metric_time >= $1
AND   object_kind = $2
AND   object_name = $3
AND   size_estimated IS TRUE
ORDER BY object_kind, object_name, date_trunc('day', metric_time), metric_time DESC";

    /// <summary>
    /// The first and last day each object has a row on inside the window starting at <c>$1</c> (#10086), shared by the edge reads.
    /// <c>edge_days</c> asks <see cref="StoreMetricsLatestIndexName"/> for each object's oldest and newest row and keeps their days.
    /// </summary>
    private const string DailyEdgeDaysCte = @"
WITH RECURSIVE objects AS (
    (
        SELECT object_kind, object_name
        FROM collect.store_metrics
        ORDER BY object_kind, object_name
        LIMIT 1
    )
    UNION ALL
    SELECT next_object.object_kind, next_object.object_name
    FROM objects
    CROSS JOIN LATERAL
    (
        SELECT object_kind, object_name
        FROM collect.store_metrics
        WHERE (object_kind, object_name) > (objects.object_kind, objects.object_name)
        ORDER BY object_kind, object_name
        LIMIT 1
    ) AS next_object
),
edge_days AS (
    SELECT objects.object_kind, objects.object_name, edge.day
    FROM objects
    CROSS JOIN LATERAL
    (
        (
            SELECT date_trunc('day', metric_time) AS day
            FROM collect.store_metrics
            WHERE object_kind = objects.object_kind
            AND   object_name = objects.object_name
            AND   metric_time >= $1
            ORDER BY metric_time
            LIMIT 1
        )
        UNION
        (
            SELECT date_trunc('day', metric_time) AS day
            FROM collect.store_metrics
            WHERE object_kind = objects.object_kind
            AND   object_name = objects.object_name
            AND   metric_time >= $1
            ORDER BY metric_time DESC
            LIMIT 1
        )
    ) AS edge
)";

    /// <summary>
    /// The rows of <see cref="StoreMetricsDailySql"/> on each object's first and last day of the window (#10086), the only two points <see cref="ComputeWindowDeltas"/> reads,
    /// so the cost does not grow with <c>days_back</c>. The lateral subquery keeps <c>OFFSET 0</c> so the planner runs it once per edge day through the index.
    /// $1 window start (naive UTC).
    /// </summary>
    public const string StoreMetricsDailyEdgesSql = DailyEdgeDaysCte + @"
SELECT DISTINCT ON (edge_row.object_kind, edge_row.object_name, edge_row.day)
    edge_row.object_kind,
    edge_row.object_name,
    edge_row.day,
    edge_row.total_bytes,
    edge_row.compressed_before_bytes,
    edge_row.compressed_after_bytes,
    edge_row.chunk_count,
    edge_row.row_count,
    edge_row.enabled_server_count,
    edge_row.last_run_duration_ms,
    edge_row.schedule_interval_ms,
    edge_row.total_runs,
    edge_row.total_failures,
    edge_row.toast_bytes,
    edge_row.toast_live_bytes,
    edge_row.metric_time,
    edge_row.size_estimated
FROM edge_days
CROSS JOIN LATERAL
(
    SELECT
        object_kind,
        object_name,
        date_trunc('day', metric_time) AS day,
        total_bytes,
        compressed_before_bytes,
        compressed_after_bytes,
        chunk_count,
        row_count,
        enabled_server_count,
        last_run_duration_ms,
        schedule_interval_ms,
        total_runs,
        total_failures,
        toast_bytes,
        toast_live_bytes,
        metric_time,
        size_estimated
    FROM collect.store_metrics
    WHERE object_kind = edge_days.object_kind
    AND   object_name = edge_days.object_name
    AND   metric_time >= GREATEST(edge_days.day, $1)
    AND   metric_time < edge_days.day + INTERVAL '1 day'
    OFFSET 0
) AS edge_row
ORDER BY edge_row.object_kind, edge_row.object_name, edge_row.day, (edge_row.size_estimated IS TRUE), edge_row.metric_time DESC";

    /// <summary><see cref="StoreMetricsDailyEstimatesSql"/> on the same two days per object, beside <see cref="StoreMetricsDailyEdgesSql"/> (#10086).</summary>
    public const string StoreMetricsDailyEdgeEstimatesSql = DailyEdgeDaysCte + @"
SELECT DISTINCT ON (edge_row.object_kind, edge_row.object_name, edge_row.day)
    edge_row.object_kind,
    edge_row.object_name,
    edge_row.day,
    edge_row.total_bytes,
    edge_row.metric_time
FROM edge_days
CROSS JOIN LATERAL
(
    SELECT
        object_kind,
        object_name,
        date_trunc('day', metric_time) AS day,
        total_bytes,
        metric_time
    FROM collect.store_metrics
    WHERE object_kind = edge_days.object_kind
    AND   object_name = edge_days.object_name
    AND   metric_time >= GREATEST(edge_days.day, $1)
    AND   metric_time < edge_days.day + INTERVAL '1 day'
    AND   size_estimated IS TRUE
    OFFSET 0
) AS edge_row
ORDER BY edge_row.object_kind, edge_row.object_name, edge_row.day, edge_row.metric_time DESC";

    /// <summary>#8570: how far back from the newest store row the exact-sweep read looks first. The service sizes the store exactly once a day,
    /// and walking every retained sweep to find it is costly. A store with no exact sweep in the window falls through to the whole-history read.</summary>
    internal const string ExactSweepRecentWindow = "2 days";

    /// <summary>
    /// Every row of the newest exactly sized sweep (#5857): its store row carries a size and its stamp holds no estimate row.
    /// Hourly sweeps size hypertables and aggregates from the catalog (a little low), so attributing <c>pg_database_size</c> to object rows is only meaningful on this set.
    /// </summary>
    public const string StoreMetricsExactSweepSql = $@"
SELECT
    m.object_kind,
    m.object_name,
    m.metric_time,
    m.total_bytes,
    m.compressed_before_bytes,
    m.compressed_after_bytes,
    m.chunk_count,
    m.row_count,
    m.enabled_server_count,
    m.last_run_duration_ms,
    m.schedule_interval_ms,
    m.total_runs,
    m.total_failures,
    m.toast_bytes,
    m.toast_live_bytes,
    m.size_estimated
FROM collect.store_metrics AS m
WHERE m.metric_time = COALESCE
(
    (
        SELECT s.metric_time
        FROM collect.store_metrics AS s
        WHERE s.object_kind = '{StoreSelfMetrics.StoreObjectKind}'
        AND   s.total_bytes IS NOT NULL
        AND   s.metric_time >=
              (
                  SELECT MAX(n.metric_time)
                  FROM collect.store_metrics AS n
                  WHERE n.object_kind = '{StoreSelfMetrics.StoreObjectKind}'
              ) - INTERVAL '{ExactSweepRecentWindow}'
        AND   NOT EXISTS
              (
                  SELECT 1
                  FROM collect.store_metrics AS e
                  WHERE e.metric_time = s.metric_time
                  AND   e.size_estimated IS TRUE
              )
        ORDER BY s.metric_time DESC
        LIMIT 1
    ),
    (
        SELECT s.metric_time
        FROM collect.store_metrics AS s
        WHERE s.object_kind = '{StoreSelfMetrics.StoreObjectKind}'
        AND   s.total_bytes IS NOT NULL
        AND   NOT EXISTS
              (
                  SELECT 1
                  FROM collect.store_metrics AS e
                  WHERE e.metric_time = s.metric_time
                  AND   e.size_estimated IS TRUE
              )
        ORDER BY s.metric_time DESC
        LIMIT 1
    )
)";

    /// <summary>
    /// Whether <c>timescaledb_information.job_history</c> is recording (#3175). TimescaleDB logs a successful run only while
    /// <c>timescaledb.enable_job_execution_logging</c> is on (default OFF) and a failed run always, so an empty history and a quiet fleet look the same.
    /// <para>Reads the effective value and its <c>source</c>, not the managed conf block: <c>postgresql.auto.conf</c> is read after <c>postgresql.conf</c>,
    /// so an <c>ALTER SYSTEM</c> off beats the append.</para>
    /// <para>Zero rows is a real answer. Plain PostgreSQL has no such GUC, and neither does a database without the <c>timescaledb</c> extension
    /// (the loader defines it only there). Both are <see cref="JobExecutionLoggingStatus.NotRegistered"/>. <c>current_setting</c> is avoided because
    /// its missing_ok form flattens "unregistered" into NULL.</para>
    /// <para><c>sourcefile</c> is NULL for the least-privilege <c>mcp</c> role (visible only to a superuser or <c>pg_read_all_settings</c>), so
    /// <see cref="JobExecutionLoggingReading.OffByExplicitOverride"/> keys on <c>source</c>. Do not escalate the read's privileges. $1 setting name.</para>
    /// </summary>
    public const string JobExecutionLoggingSql = @"
SELECT
    setting,
    source,
    sourcefile
FROM pg_settings
WHERE name = $1";

    /// <summary>
    /// The evidence behind <see cref="JobExecutionLoggingReading.Recording"/>: what this connection sees in <c>timescaledb_information.job_history</c> (#3574).
    /// <para><c>job_history</c> is a <c>security_barrier</c> view that shows a row only to a member of the database owner's role or of the job's owner role,
    /// and the base table is revoked from PUBLIC. <c>jobs</c> and <c>job_stats</c> are not filtered, so a role can see every job and still read zero history rows on a recording store.</para>
    /// <para>This read is subject to the same filter, so it evaluates both <c>pg_has_role</c> tests and returns <c>current_user</c>.
    /// The managed-mode <c>mcp</c> role is never an owner member, so a bare <c>count(*)</c> would report 0 on every managed store.</para>
    /// <para>The population half comes from the unfiltered <c>job_stats</c>: jobs started inside the window. With logging on, TimescaleDB inserts the history row at job start,
    /// so recording on, an admitted reader, zero rows and jobs started is a contradiction. Logging switched on after the last start is benign.</para>
    /// <para>The window is a fixed 24 hours, not <c>days_back</c>: the question is whether the instrument writes now, every job runs at least daily,
    /// and the default retention policy trims history after a month. $1 is the window start.</para>
    /// <para>$1 is bound as <c>timestamptz</c> with <c>Kind = Utc</c>, the inverse of the usual naive-UTC rule, because <c>execution_start</c> and <c>last_start</c>
    /// are <c>TIMESTAMPTZ</c> and a naive bind would skew the window by the session offset.</para>
    /// <para><c>'-infinity'</c> in <c>last_run_started_at</c> is the never-ran sentinel (#1760), so the newest start NULLIFs it.
    /// <c>IS TRUE</c> on each <c>pg_has_role</c> mirrors the view, which can meet a NULL owner.</para>
    /// <para>The text lives on <see cref="StoreSelfMetrics.JobHistoryEvidenceSql"/> because the hourly sweep embeds it verbatim and the Storage project cannot reference this one.</para>
    /// </summary>
    public const string JobHistoryEvidenceSql = StoreSelfMetrics.JobHistoryEvidenceSql;

    /// <summary>The evidence window <see cref="JobHistoryEvidenceSql"/> counts over, in hours. Fixed, not <c>days_back</c> (see that constant).
    /// Published beside the count so the number never travels without its denominator. An alias of the sweep's constant, because the owner's persisted count and this
    /// connection's live one must cover the same window.</summary>
    public const int JobHistoryEvidenceWindowHours = StoreSelfMetrics.JobHistoryEvidenceWindowHours;

    /// <summary>
    /// The four distinguishable states of the <c>job_history</c> precondition. Four rather than a bool because a store told not to record, a server with no such setting,
    /// and a probe that did not complete call for three different readings of an empty <c>job_history</c>.
    /// </summary>
    public enum JobExecutionLoggingStatus
    {
        /// <summary>The probe did not complete. Whether <c>job_history</c> is recording is UNKNOWN —
        /// never reported as off, which would be an answer this read did not obtain.</summary>
        Unreadable,

        /// <summary>No <c>pg_settings</c> row, from either of two causes: the TimescaleDB library is not loaded, or it is loaded and the connected database has no
        /// <c>timescaledb</c> extension, so the versioned library defining this GUC was never pulled in. Either way <c>job_history</c> does not exist on this connection.
        /// See the zero-rows paragraph on <see cref="JobExecutionLoggingSql"/>.</summary>
        NotRegistered,

        /// <summary>Registered and off. <c>job_history</c> records FAILED runs only — TimescaleDB writes a
        /// failure's row regardless of this setting and a success's only while it is on — so a result from
        /// it is a census of failures, not of runs: an empty one means no failure was recorded, not that
        /// nothing happened, and a non-empty one is not a sign the setting is secretly on.</summary>
        Off,

        /// <summary>Registered and on. <c>job_history</c> carries one row per run <b>from the point logging
        /// was turned on</b> — never before it, because nothing was written to recover.</summary>
        On,
    }

    /// <summary>
    /// One reading of the <c>job_history</c> precondition: the state, plus the raw <c>pg_settings</c> columns behind it so a caller can see which file won.
    /// </summary>
    public sealed record JobExecutionLoggingReading(
        JobExecutionLoggingStatus Status,
        string? Setting,
        string? Source,
        string? SourceFile)
    {
        /// <summary><c>true</c> only for <see cref="JobExecutionLoggingStatus.On"/> — the one state in
        /// which a maximum over <c>job_history</c> is a census rather than an artefact.</summary>
        public bool Recording => Status == JobExecutionLoggingStatus.On;

        /// <summary>
        /// <c>true</c> when the GUC is off and something set it off (a source other than <c>default</c>). The v11 conf append cannot win against an
        /// <c>ALTER SYSTEM</c> (<c>postgresql.auto.conf</c> is read last), so the advice differs: one case heals on the next service-owned start, the other needs the override removed.
        /// </summary>
        public bool OffByExplicitOverride =>
            Status == JobExecutionLoggingStatus.Off
            && Source is not null
            && !string.Equals(Source, "default", StringComparison.Ordinal);
    }

    /// <summary>
    /// Reads <see cref="JobExecutionLoggingSql"/>. A failure yields <see cref="JobExecutionLoggingStatus.Unreadable"/>, not an exception or a guessed <c>Off</c>.
    /// Takes no logger because <c>Unreadable</c> and its note go into the response the caller reads.
    /// </summary>
    public static async Task<JobExecutionLoggingReading> GetJobExecutionLoggingAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        try
        {
            await using var command = postgres.CreateCommand(JobExecutionLoggingSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(StoreSelfMetrics.JobExecutionLoggingSetting);

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                /* No row = the GUC is not registered on this server. A real answer, and the reason this
                   probe counts rows instead of calling current_setting(). */
                return new JobExecutionLoggingReading(JobExecutionLoggingStatus.NotRegistered, null, null, null);
            }

            var setting = reader.IsDBNull(0) ? null : reader.GetString(0);
            var source = reader.IsDBNull(1) ? null : reader.GetString(1);
            var sourceFile = reader.IsDBNull(2) ? null : reader.GetString(2);

            /* PostgreSQL renders a bool GUC as exactly "on" or "off" in pg_settings.setting. Anything else
               is a shape this read does not understand, and claiming "off" for it would be inventing a
               measurement — so it reports Unreadable and keeps the raw value for the caller to see. */
            var status = setting switch
            {
                "on" => JobExecutionLoggingStatus.On,
                "off" => JobExecutionLoggingStatus.Off,
                _ => JobExecutionLoggingStatus.Unreadable,
            };

            return new JobExecutionLoggingReading(status, setting, source, sourceFile);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Cancellation is deliberately NOT isolated, matching every other broad catch in this codebase.
               A caller who cancelled did not ask "is logging on?" and get no answer — they asked us to stop,
               and reporting that as Unreadable would put a measurement-shaped word on an act of the caller's
               own. Everything else becomes Unreadable, which the response says out loud. */
            return new JobExecutionLoggingReading(JobExecutionLoggingStatus.Unreadable, null, null, null);
        }
    }

    /// <summary>
    /// Whether <see cref="JobHistoryEvidenceSql"/> produced a reading (#3574). Three states rather than a nullable count, as in <see cref="JobExecutionLoggingStatus"/>:
    /// a count not obtained, a count with nothing to obtain, and a count of zero are different facts about an empty <c>job_history</c>.
    /// </summary>
    public enum JobHistoryEvidenceStatus
    {
        /// <summary>The read did not complete. Every evidence field is null and the flag stays a GUC echo
        /// — reported as such, never as "zero rows".</summary>
        Unreadable,

        /// <summary>Not attempted, because the GUC read said the view does not exist on this connection
        /// (<see cref="JobExecutionLoggingStatus.NotRegistered"/>). A plain-PostgreSQL store has no
        /// <c>job_history</c> to count, and a failed read of an absent view would report as Unreadable —
        /// a fault-shaped word for a store that has no fault.</summary>
        NotApplicable,

        /// <summary>The read completed. The counts are what this connection saw, and
        /// <see cref="JobHistoryEvidence.Visibility"/> says whether what it saw is what is there.</summary>
        Observed,
    }

    /// <summary>
    /// How much of <c>job_history</c> the view's ownership predicate lets THIS reader see (#3574) — derived
    /// from the two <c>pg_has_role</c> facts the read evaluates, never assumed.
    /// </summary>
    public enum JobHistoryVisibility
    {
        /// <summary>Not established: the evidence read did not complete, or there are no jobs to be a
        /// member of the owner of.</summary>
        Unknown,

        /// <summary>The reader is a member of neither the database owner nor any job's owner. The view
        /// returns it NOTHING by construction, so a zero count here is the filter, not the table. This is
        /// the managed-mode <c>mcp</c> role's reading on every store.</summary>
        None,

        /// <summary>The reader is a member of some jobs' owners but not all, and not of the database owner.
        /// The count is a census of those jobs only.</summary>
        Partial,

        /// <summary>The reader is a member of the database owner, or of every job's owner. The count is a
        /// census — the one state in which a zero says something about recording.</summary>
        All,
    }

    /// <summary>
    /// One reading of <see cref="JobHistoryEvidenceSql"/> (#3574): who read, what the view lets them see, what they saw, and whether anything ran.
    /// One value, so a caller cannot take the count and drop the role it was counted through.
    /// </summary>
    /// <param name="Status">Whether the read completed. Every other field is null unless <see cref="JobHistoryEvidenceStatus.Observed"/>.</param>
    /// <param name="ReaderRole"><c>current_user</c> on the connection that counted.</param>
    /// <param name="ReaderIsDatabaseOwnerMember">The view's first <c>pg_has_role</c> test: membership in the database owner's role, which sees every row.</param>
    /// <param name="JobCount">Every job in the unfiltered <c>timescaledb_information.jobs</c>, the denominator of the visibility fraction.</param>
    /// <param name="OwnerMemberJobCount">The view's second test, per job: how many jobs' owner roles this reader is a member of.</param>
    /// <param name="RowsObserved">History rows with a start inside the window that the view showed this reader. A census only when <see cref="Visibility"/> is <see cref="JobHistoryVisibility.All"/>.</param>
    /// <param name="NewestRowAt">The newest history start the view showed this reader, over all time, or null. UTC.</param>
    /// <param name="JobsRunInWindow">Jobs whose <c>job_stats.last_run_started_at</c> falls inside the window, from the unfiltered view.</param>
    /// <param name="NewestRunStartedAt">The newest job start <c>job_stats</c> knows of, over all time, or null when no job has run. UTC.</param>
    public sealed record JobHistoryEvidence(
        JobHistoryEvidenceStatus Status,
        string? ReaderRole,
        bool? ReaderIsDatabaseOwnerMember,
        long? JobCount,
        long? OwnerMemberJobCount,
        long? RowsObserved,
        DateTime? NewestRowAt,
        long? JobsRunInWindow,
        DateTime? NewestRunStartedAt)
    {
        /// <summary>The reading for a connection on which the view does not exist — every field null,
        /// status <see cref="JobHistoryEvidenceStatus.NotApplicable"/>.</summary>
        public static JobHistoryEvidence NotApplicable { get; } =
            new(JobHistoryEvidenceStatus.NotApplicable, null, null, null, null, null, null, null, null);

        /// <summary>The reading for a read that did not complete — every field null, status
        /// <see cref="JobHistoryEvidenceStatus.Unreadable"/>.</summary>
        public static JobHistoryEvidence Unreadable { get; } =
            new(JobHistoryEvidenceStatus.Unreadable, null, null, null, null, null, null, null, null);

        /// <summary>
        /// How many jobs' history the view lets this reader see: every job when the reader is a member of the database owner (the view's first test short-circuits the second),
        /// otherwise the per-job membership count. Null unless observed.
        /// </summary>
        public long? HistoryVisibleJobCount =>
            Status != JobHistoryEvidenceStatus.Observed ? null
            : ReaderIsDatabaseOwnerMember == true ? JobCount
            : OwnerMemberJobCount;

        /// <summary>
        /// The reader's standing under the view's predicate, from the two membership facts and the job count. <see cref="JobHistoryVisibility.Unknown"/> when the read did not
        /// complete or there are no jobs: with nothing to own, "none" and "all" are both vacuously true and a note built on either would invent a measurement.
        /// </summary>
        public JobHistoryVisibility Visibility
        {
            get
            {
                if (Status != JobHistoryEvidenceStatus.Observed || JobCount is not > 0)
                {
                    return JobHistoryVisibility.Unknown;
                }

                if (ReaderIsDatabaseOwnerMember == true)
                {
                    return JobHistoryVisibility.All;
                }

                return OwnerMemberJobCount switch
                {
                    null or 0 => JobHistoryVisibility.None,
                    var n when n >= JobCount => JobHistoryVisibility.All,
                    _ => JobHistoryVisibility.Partial,
                };
            }
        }

        /// <summary>
        /// The #3574 finding: the GUC says recording, the view admits this reader to every job's history, jobs ran inside the window, and the reader saw no rows.
        /// <paramref name="recording"/> is passed in because the GUC reading is read separately and fails separately.
        /// </summary>
        public bool ContradictsRecording(bool recording) =>
            recording
            && Status == JobHistoryEvidenceStatus.Observed
            && Visibility == JobHistoryVisibility.All
            && RowsObserved == 0
            && JobsRunInWindow is > 0;
    }

    /// <summary>
    /// Reads <see cref="JobHistoryEvidenceSql"/> over the last <see cref="JobHistoryEvidenceWindowHours"/> hours. A failure yields <see cref="JobHistoryEvidence.Unreadable"/>,
    /// independent of the GUC read (separate statements). Not attempted for <see cref="JobExecutionLoggingStatus.NotRegistered"/>, where the view is absent.
    /// No logger, as in <see cref="GetJobExecutionLoggingAsync"/>.
    /// </summary>
    public static async Task<JobHistoryEvidence> GetJobHistoryEvidenceAsync(
        NpgsqlDataSource postgres,
        JobExecutionLoggingReading logging,
        CancellationToken cancellationToken = default)
    {
        if (logging is null)
        {
            throw new ArgumentNullException(nameof(logging));
        }

        if (logging.Status == JobExecutionLoggingStatus.NotRegistered)
        {
            return JobHistoryEvidence.NotApplicable;
        }

        try
        {
            await using var command = postgres.CreateCommand(JobHistoryEvidenceSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;

            /* Kind = Utc and an EXPLICIT timestamptz, against timestamptz columns — the inverse of every
               other bind on this surface, and the paragraph on JobHistoryEvidenceSql says why. Stated rather
               than inferred so that a caller's DateTime of another Kind cannot quietly turn this into the
               naive bind that would skew the window by the session zone. */
            var windowStartUtc = DateTime.SpecifyKind(
                DateTime.UtcNow.AddHours(-JobHistoryEvidenceWindowHours), DateTimeKind.Utc);
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.TimestampTz,
                Value = windowStartUtc,
            });

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                /* A single-row SELECT of scalar subqueries always yields one row; no row is a shape this
                   read does not understand, and Unreadable is the only honest word for it. */
                return JobHistoryEvidence.Unreadable;
            }

            return new JobHistoryEvidence(
                JobHistoryEvidenceStatus.Observed,
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetBoolean(1),
                reader.IsDBNull(2) ? null : reader.GetInt64(2),
                reader.IsDBNull(3) ? null : reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetInt64(4),
                reader.IsDBNull(5) ? null : DateTime.SpecifyKind(reader.GetDateTime(5), DateTimeKind.Utc),
                reader.IsDBNull(6) ? null : reader.GetInt64(6),
                reader.IsDBNull(7) ? null : DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Same cancellation discipline as the GUC read: a caller's own stop is not a measurement. */
            return JobHistoryEvidence.Unreadable;
        }
    }

    /// <summary>
    /// Whether the series held an owner's reading of <c>job_history</c> for the block to lean on (#3574). Four states rather than a nullable count: never recorded,
    /// recorded but could not see, recorded too long ago to speak for now, and the count.
    /// </summary>
    public enum OwnerJobHistoryEvidenceStatus
    {
        /// <summary>No <c>job_history</c> row in the series. A store whose sweep predates this row, a
        /// plain-PostgreSQL store (the arm is TimescaleDB-gated), or a sweep that has not completed since
        /// the service started on this build.</summary>
        Absent,

        /// <summary>A row exists, but the sweep's role was itself not admitted to every job's history, so
        /// it recorded no count (<c>row_count</c> NULL). The role is named so the reader knows which
        /// connection to fix; the population half is still carried.</summary>
        Filtered,

        /// <summary>A row exists and carries a census, but its <c>metric_time</c> is older than
        /// <see cref="OwnerEvidenceFreshHours"/>. Shown with its age; NOT used for a verdict about now.</summary>
        Stale,

        /// <summary>A fresh census from an admitted role. The one state in which the owner's zero says
        /// something about recording.</summary>
        Observed,
    }

    /// <summary>
    /// How old the owner's <c>job_history</c> row may be and still speak for the present, in hours. The sweep is hourly and its gaps reach about 2.5 hours
    /// (see <see cref="StoreSelfMetrics.LatestStoreSizeSql"/>), so 3 is the first whole hour past that. A staler row is shown with its age and only the verdict is withheld.
    /// </summary>
    public const int OwnerEvidenceFreshHours = 3;

    /// <summary>
    /// The owner's reading of <c>job_history</c>, decoded from the <c>object_kind = 'job_history'</c> row the hourly sweep persists (#3574).
    /// The MCP host's <c>mcp</c> role sees nothing through the view's ownership filter and the sweep runs as the owner. One value, so the count cannot travel without its instant or role.
    /// </summary>
    /// <param name="Status">Whether there is a usable reading; see <see cref="OwnerJobHistoryEvidenceStatus"/>.</param>
    /// <param name="ReaderRole">The role the sweep counted as (<c>object_name</c>). Null when Absent.</param>
    /// <param name="ObservedAt">The sweep's <c>metric_time</c>, UTC, the instant the count is true of. Null when Absent.</param>
    /// <param name="AgeHours">How long before <c>nowUtc</c> the sweep ran. Null when Absent.</param>
    /// <param name="WindowHours">The evidence window the row counted over, from <c>schedule_interval_ms</c>.</param>
    /// <param name="RowsObserved">History rows with a start inside the window, as the owner saw them (<c>row_count</c>). Null when Absent or Filtered.</param>
    /// <param name="NewestRowAt">The newest history start the owner had seen at the sweep, UTC (<c>metric_time</c> minus the persisted age). Null when none.</param>
    /// <param name="JobsRunInWindow">Jobs whose newest start fell inside the window (<c>total_runs</c>), from the unfiltered <c>job_stats</c>.</param>
    public sealed record OwnerJobHistoryEvidence(
        OwnerJobHistoryEvidenceStatus Status,
        string? ReaderRole,
        DateTime? ObservedAt,
        double? AgeHours,
        double? WindowHours,
        long? RowsObserved,
        DateTime? NewestRowAt,
        long? JobsRunInWindow)
    {
        /// <summary>The reading when the series holds no <c>job_history</c> row — every field null.</summary>
        public static OwnerJobHistoryEvidence Absent { get; } =
            new(OwnerJobHistoryEvidenceStatus.Absent, null, null, null, null, null, null, null);

        /// <summary>
        /// The #3574 contradiction judged from the owner's numbers: recording now, the owner saw no rows over its window, and jobs ran inside it.
        /// Only for a fresh, admitted reading, since a stale row cannot say what the instrument does now and a filtered row made no count.
        /// </summary>
        public bool ContradictsRecording(bool recording) =>
            recording
            && Status == OwnerJobHistoryEvidenceStatus.Observed
            && RowsObserved == 0
            && JobsRunInWindow is > 0;

        /// <summary>
        /// Decodes the newest <c>job_history</c> row out of the latest-per-object read. Pure. <c>row_count</c> is the count, <c>total_runs</c> the population,
        /// <c>schedule_interval_ms</c> the window, and <c>last_run_duration_ms</c> the newest row's age at the sweep (see the <see cref="StoreSelfMetrics"/> class summary).
        /// </summary>
        public static OwnerJobHistoryEvidence FromLatest(IReadOnlyList<StoreMetricRow> latest, DateTime nowUtc)
        {
            if (latest is null)
            {
                throw new ArgumentNullException(nameof(latest));
            }

            /* The latest read is DISTINCT ON (kind, name), so a store whose owner role was renamed could hold
               two job_history rows under two names; the newest sweep's is the one that speaks for now. */
            StoreMetricRow? row = null;
            foreach (var candidate in latest)
            {
                if (candidate.ObjectKind == StoreSelfMetrics.JobHistoryObjectKind
                    && (row is null || candidate.MetricTime > row.MetricTime))
                {
                    row = candidate;
                }
            }

            if (row is null)
            {
                return Absent;
            }

            /* metric_time is naive UTC by the store contract; it is the instant the count is true of. */
            var observedAt = DateTime.SpecifyKind(row.MetricTime, DateTimeKind.Utc);
            var ageHours = (DateTime.SpecifyKind(nowUtc, DateTimeKind.Utc) - observedAt).TotalHours;
            double? windowHours = row.ScheduleIntervalMs is { } w ? w / 3_600_000.0 : null;
            DateTime? newestRowAt = row.LastRunDurationMs is { } age ? observedAt.AddMilliseconds(-age) : null;

            var status = row.RowCount is null ? OwnerJobHistoryEvidenceStatus.Filtered
                : ageHours > OwnerEvidenceFreshHours ? OwnerJobHistoryEvidenceStatus.Stale
                : OwnerJobHistoryEvidenceStatus.Observed;

            return new OwnerJobHistoryEvidence(
                status,
                row.ObjectName,
                observedAt,
                Math.Round(ageHours, 2),
                windowHours,
                row.RowCount,
                newestRowAt,
                row.TotalRuns);
        }
    }

    /* ---------------- #3582: coverage, reconciled ---------------- */

    /// <summary>
    /// How far the inventory's rows may miss <c>pg_database_size</c> and still be called reconciled, as a percentage of the database. Below it the residual is the
    /// database directory's non-relation files plus movement between statements. Paired with <see cref="ReconciliationToleranceFloorBytes"/>.
    /// </summary>
    public const double ReconciliationTolerancePercent = 1.0;

    /// <summary>
    /// The absolute floor under <see cref="ReconciliationTolerancePercent"/>. The directory's non-relation files (<c>pg_internal.init</c>, <c>PG_VERSION</c> and others)
    /// are a fixed overhead that would trip a percent-only bar on a small store.
    /// </summary>
    public const long ReconciliationToleranceFloorBytes = 64L * 1024 * 1024;

    /// <summary>
    /// One sweep's inventory, reconciled against its own <c>pg_database_size</c> (#3582). Computed over the rows sharing the store row's <c>metric_time</c>,
    /// because a sweep that died half-way leaves older rows for kinds it never reached, and summing those against a newer database figure would manufacture a gap.
    /// </summary>
    /// <param name="SweepAt">The store row's <c>metric_time</c>, the sweep every figure here comes from.</param>
    /// <param name="DatabaseBytes"><c>pg_database_size</c> as that sweep recorded it.</param>
    /// <param name="BytesByKind">Byte totals per byte-bearing kind in that sweep, in the sweep's kind order. Kinds with no row are absent, never zero.</param>
    /// <param name="EnumeratedBytes">Bytes under named objects: hypertables, continuous aggregates, payload dimensions and named tables. The inventory coverage numerator.</param>
    /// <param name="AttributedBytes">Every byte the sweep put in some row: the enumerated bytes plus the two catch-all rows. The reconciliation numerator.</param>
    /// <param name="UnenumeratedBytes">The <c>other</c> row's bytes, null when that row is missing from the sweep.</param>
    /// <param name="UnenumeratedRelationCount">The <c>other</c> row's relation count, null likewise.</param>
    /// <param name="SystemBytes">The <c>system</c> row's bytes, null when missing.</param>
    /// <param name="SystemRelationCount">The <c>system</c> row's relation count, null likewise.</param>
    /// <param name="ResidualBytes"><c>DatabaseBytes - AttributedBytes</c>. Expected small and non-zero, and can be negative.</param>
    /// <param name="StaleRowCount">Latest rows whose <c>metric_time</c> is not the store row's and whose object still exists (#4619).
    /// Non-zero is a sweep that failed part-way or skipped its TimescaleDB arms.</param>
    /// <param name="UncheckedRowCount">Latest rows from another sweep whose object's existence could not be read. Excluded from the sums, with no verdict either way.</param>
    /// <param name="DroppedObjects">Latest rows from another sweep whose object is gone (#4619), retired by the product (#4289, #3653) or dropped by hand.
    /// <c>collect.store_metrics</c> is append-only, so the row stays newest for <see cref="StoreSelfMetrics.RetentionDays"/> days. It is history, not a sweep failure. Newest last row first.</param>
    public sealed record InventoryReconciliation(
        DateTime SweepAt,
        long DatabaseBytes,
        IReadOnlyDictionary<string, long> BytesByKind,
        long EnumeratedBytes,
        long AttributedBytes,
        long? UnenumeratedBytes,
        int? UnenumeratedRelationCount,
        long? SystemBytes,
        int? SystemRelationCount,
        long ResidualBytes,
        int StaleRowCount,
        int UncheckedRowCount,
        IReadOnlyList<DroppedObject> DroppedObjects)
    {
        /// <summary>Percent of the database under named objects — the coverage statement. Null on a zero-byte
        /// database, never a division by zero dressed as a hundred.</summary>
        public double? EnumeratedPercent => DatabaseBytes > 0 ? Math.Round(100.0 * EnumeratedBytes / DatabaseBytes, 2) : null;

        /// <summary>Percent of the database some row attributes — the reconciliation statement.</summary>
        public double? AttributedPercent => DatabaseBytes > 0 ? Math.Round(100.0 * AttributedBytes / DatabaseBytes, 2) : null;

        /// <summary>Both catch-all rows present in the sweep, so the attribution is complete enough to judge.
        /// Without them the residual is the un-enumerated bytes themselves and says nothing.</summary>
        public bool CatchAllPresent => UnenumeratedBytes is not null && SystemBytes is not null;

        /// <summary>The bar the residual is judged against: the larger of the percent and the floor.</summary>
        public long ToleranceBytes => Math.Max(
            (long)Math.Ceiling(DatabaseBytes * ReconciliationTolerancePercent / 100.0),
            ReconciliationToleranceFloorBytes);

        /// <summary><c>true</c> when the catch-all rows are present and the residual is inside the bar. A
        /// <c>false</c> is a finding: bytes the database holds that no row of the inventory accounts for.</summary>
        public bool Reconciled => CatchAllPresent && Math.Abs(ResidualBytes) <= ToleranceBytes;
    }

    /// <summary>
    /// The kinds whose <c>total_bytes</c> are bytes under a NAMED object. The catch-all kinds are not here
    /// by definition; the store row is the denominator; the job kinds carry no bytes.
    /// </summary>
    private static readonly string[] EnumeratedKinds =
    {
        StoreSelfMetrics.HypertableObjectKind,
        StoreSelfMetrics.ContinuousAggregateObjectKind,
        StoreSelfMetrics.DimensionObjectKind,
        StoreSelfMetrics.TableObjectKind,
    };

    /// <summary>One object the newest sweep did not reach because it no longer exists (#4619), with the
    /// <c>metric_time</c> of its last row — "dropped since" that time.</summary>
    public sealed record DroppedObject(string ObjectKind, string ObjectName, DateTime LastRowAt);

    /// <summary>The newest store row that carries a size: the sweep every inventory figure is taken from.
    /// Null when no sweep has written one.</summary>
    private static StoreMetricRow? NewestStoreRow(IReadOnlyList<StoreMetricRow> latest)
    {
        StoreMetricRow? store = null;
        foreach (var row in latest)
        {
            if (row.ObjectKind == StoreSelfMetrics.StoreObjectKind && row.TotalBytes is not null
                && (store is null || row.MetricTime > store.MetricTime))
            {
                store = row;
            }
        }

        return store;
    }

    /// <summary>
    /// The object rows that are not from the store row's sweep (#4619), whose objects <see cref="GetObjectExistenceAsync"/> checks. Pure.
    /// Older rows are objects the newest sweep did not reach. Newer rows exist too, because the sweep is not one transaction and writes the store row last.
    /// Empty when there is no store row or every row shares its stamp, so a healthy store costs no query.
    /// </summary>
    public static IReadOnlyList<StoreMetricRow> RowsOutsideTheSweep(IReadOnlyList<StoreMetricRow> latest)
    {
        if (latest is null)
        {
            throw new ArgumentNullException(nameof(latest));
        }

        var store = NewestStoreRow(latest);
        if (store is null)
        {
            return Array.Empty<StoreMetricRow>();
        }

        return latest
            .Where(r => r.ObjectKind != StoreSelfMetrics.StoreObjectKind && r.MetricTime != store.MetricTime)
            .ToList();
    }

    /// <summary>
    /// Reconciles the newest sweep's inventory against its own database figure (#3582). Pure. Null when there is no store row. Rows from other sweeps are never summed.
    /// They are split by <paramref name="existence"/> (#4619): true is a sweep gap (<see cref="InventoryReconciliation.StaleRowCount"/>), false a retired object
    /// (<see cref="InventoryReconciliation.DroppedObjects"/>), null or a null map no verdict (<see cref="InventoryReconciliation.UncheckedRowCount"/>).
    /// <para>A <c>job_history</c> row is named for the role the sweep read as, and that role usually still exists after the sweep stops running as it,
    /// so an older row under another role counts as retired once the newest sweep wrote its own.</para>
    /// </summary>
    public static InventoryReconciliation? ComputeInventory(
        IReadOnlyList<StoreMetricRow> latest,
        IReadOnlyDictionary<(string ObjectKind, string ObjectName), bool?>? existence)
    {
        if (latest is null)
        {
            throw new ArgumentNullException(nameof(latest));
        }

        var store = NewestStoreRow(latest);
        if (store is null)
        {
            return null;
        }

        var byKind = new Dictionary<string, long>(StringComparer.Ordinal);
        long? other = null, system = null;
        int? otherCount = null, systemCount = null;
        var stale = 0;
        var uncheckedCount = 0;
        var dropped = new List<DroppedObject>();
        var sweepWroteJobHistory = latest.Any(r =>
            r.ObjectKind == StoreSelfMetrics.JobHistoryObjectKind && r.MetricTime == store.MetricTime);

        foreach (var row in latest)
        {
            if (row.ObjectKind == StoreSelfMetrics.StoreObjectKind)
            {
                continue;
            }

            if (row.MetricTime != store.MetricTime)
            {
                bool? exists = row.ObjectKind == StoreSelfMetrics.JobHistoryObjectKind && sweepWroteJobHistory
                    ? false
                    : existence is not null && existence.TryGetValue((row.ObjectKind, row.ObjectName), out var known)
                        ? known
                        : null;

                if (exists == true)
                {
                    stale++;
                }
                else if (exists == false)
                {
                    dropped.Add(new DroppedObject(row.ObjectKind, row.ObjectName, row.MetricTime));
                }
                else
                {
                    uncheckedCount++;
                }

                continue;
            }

            if (row.TotalBytes is not { } bytes)
            {
                continue;
            }

            byKind[row.ObjectKind] = byKind.TryGetValue(row.ObjectKind, out var soFar) ? soFar + bytes : bytes;

            if (row.ObjectKind == StoreSelfMetrics.OtherObjectKind)
            {
                other = bytes;
                otherCount = row.ChunkCount;
            }
            else if (row.ObjectKind == StoreSelfMetrics.SystemObjectKind)
            {
                system = bytes;
                systemCount = row.ChunkCount;
            }
        }

        long enumerated = 0;
        foreach (var kind in EnumeratedKinds)
        {
            if (byKind.TryGetValue(kind, out var bytes))
            {
                enumerated += bytes;
            }
        }

        var attributed = enumerated + (other ?? 0) + (system ?? 0);

        return new InventoryReconciliation(
            store.MetricTime,
            store.TotalBytes!.Value,
            byKind,
            enumerated,
            attributed,
            other,
            otherCount,
            system,
            systemCount,
            store.TotalBytes.Value - attributed,
            stale,
            uncheckedCount,
            dropped
                .OrderByDescending(d => d.LastRowAt)
                .ThenBy(d => d.ObjectKind, StringComparer.Ordinal)
                .ThenBy(d => d.ObjectName, StringComparer.Ordinal)
                .ToList());
    }

    /// <summary>
    /// Whether each object named by a row from another sweep still exists (#4619), read live at tool time. The append-only series keeps a retired object's last row
    /// (#4289, #3653), which would otherwise read as a sweep that did not reach it. One lookup per <c>object_kind</c>, in the name form the sweep writes:
    /// <list type="bullet">
    /// <item><c>hypertable</c> and <c>continuous_aggregate</c>: the bare name in the <c>timescaledb_information</c> view the sweep enumerates from,</item>
    /// <item><c>background_job</c>: <see cref="StoreSelfMetrics.BackgroundJobObjectNameSql"/>, so a job re-created under a new <c>job_id</c> is the old one gone,</item>
    /// <item><c>dimension</c>: the bare table name in <c>collect</c>. <c>table</c>: the schema-qualified name (a name without a schema gets no verdict),</item>
    /// <item><c>job_history</c>: the role the sweep read as, in <c>pg_roles</c>,</item>
    /// <item>the constant-named rows (<c>other</c>, <c>system</c>, <c>checkpointer</c>): true, since such a row from another sweep is always a real gap,</item>
    /// <item>any other kind: NULL, no verdict.</item>
    /// </list>
    /// Catalog reads only, readable by every role including <c>mcp</c>. $1 the kinds and $2 the names, as two parallel arrays.
    /// </summary>
    public const string ObjectExistenceSql = $@"
SELECT
    s.object_kind,
    s.object_name,
    CASE s.object_kind
        WHEN '{StoreSelfMetrics.HypertableObjectKind}' THEN EXISTS (
            SELECT 1 FROM timescaledb_information.hypertables h WHERE h.hypertable_name = s.object_name)
        WHEN '{StoreSelfMetrics.ContinuousAggregateObjectKind}' THEN EXISTS (
            SELECT 1 FROM timescaledb_information.continuous_aggregates ca WHERE ca.view_name = s.object_name)
        WHEN '{StoreSelfMetrics.BackgroundJobObjectKind}' THEN EXISTS (
            SELECT 1 FROM timescaledb_information.jobs j WHERE {StoreSelfMetrics.BackgroundJobObjectNameSql} = s.object_name)
        {ObjectExistenceCatalogArms}
    END AS still_exists
FROM unnest($1::text[], $2::text[]) AS s (object_kind, object_name)";

    /// <summary>The plain-PostgreSQL variant of <see cref="ObjectExistenceSql"/>: the TimescaleDB views do not
    /// exist there, so the three kinds read from them get no verdict (NULL), and every other kind is judged
    /// exactly as on a TimescaleDB store. $1 the kinds, $2 the names.</summary>
    public const string ObjectExistencePlainSql = $@"
SELECT
    s.object_kind,
    s.object_name,
    CASE s.object_kind
        {ObjectExistenceCatalogArms}
    END AS still_exists
FROM unnest($1::text[], $2::text[]) AS s (object_kind, object_name)";

    /// <summary>The arms of both existence variants that read only PostgreSQL's own catalogs. The CASE falls
    /// through to NULL for any kind not named here or above it.</summary>
    private const string ObjectExistenceCatalogArms = $@"WHEN '{StoreSelfMetrics.DimensionObjectKind}' THEN EXISTS (
            SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'collect' AND c.relname = s.object_name)
        WHEN '{StoreSelfMetrics.TableObjectKind}' THEN CASE WHEN strpos(s.object_name, '.') > 0 THEN EXISTS (
            SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = split_part(s.object_name, '.', 1) AND c.relname = split_part(s.object_name, '.', 2)) END
        WHEN '{StoreSelfMetrics.JobHistoryObjectKind}' THEN EXISTS (
            SELECT 1 FROM pg_roles r WHERE r.rolname = s.object_name)
        WHEN '{StoreSelfMetrics.OtherObjectKind}' THEN true
        WHEN '{StoreSelfMetrics.SystemObjectKind}' THEN true
        WHEN '{StoreSelfMetrics.CheckpointerObjectKind}' THEN true
        WHEN '{StoreWalFigures.WalObjectKind}' THEN true";

    /// <summary>
    /// Reads <see cref="ObjectExistenceSql"/> (or its plain variant, by the <see cref="JobExecutionLoggingStatus.NotRegistered"/> signal) for <paramref name="rows"/>,
    /// <see cref="RowsOutsideTheSweep"/>'s result. No rows, no query. A store without TimescaleDB still queries, because three kinds are judged from PostgreSQL's catalogs.
    /// A failure yields NULL (every row gets no verdict and the note says the check did not complete), not an empty map.
    /// </summary>
    public static async Task<IReadOnlyDictionary<(string ObjectKind, string ObjectName), bool?>?> GetObjectExistenceAsync(
        NpgsqlDataSource postgres,
        JobExecutionLoggingReading logging,
        IReadOnlyList<StoreMetricRow> rows,
        CancellationToken cancellationToken = default)
    {
        if (logging is null)
        {
            throw new ArgumentNullException(nameof(logging));
        }

        if (rows is null)
        {
            throw new ArgumentNullException(nameof(rows));
        }

        var existence = new Dictionary<(string ObjectKind, string ObjectName), bool?>();
        if (rows.Count == 0)
        {
            return existence;
        }

        try
        {
            await using var command = postgres.CreateCommand(
                logging.Status == JobExecutionLoggingStatus.NotRegistered ? ObjectExistencePlainSql : ObjectExistenceSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(rows.Select(r => r.ObjectKind).ToArray());
            command.Parameters.AddWithValue(rows.Select(r => r.ObjectName).ToArray());
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                existence[(reader.GetString(0), reader.GetString(1))] = reader.IsDBNull(2) ? null : reader.GetBoolean(2);
            }

            return existence;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// The catalog facts about each continuous aggregate that the series does not carry (#3582), read live at tool time: whether compression is enabled
    /// on its materialization and which of the three policies exist, by job id. They are state, not series, so they are not persisted.
    /// <para><c>timescaledb_information.jobs</c> reports an aggregate's policy under its user-facing view name (<c>COALESCE(ca.user_view_schema, ht.schema_name)</c>),
    /// which the correlated lookups join on. The compression predicate carries the 2.18+ <c>columnstore</c> rebrand. <c>hypertable_name</c> in the aggregates view is the
    /// aggregate's source, which for a hierarchical aggregate is another aggregate's internal materialization, so it is resolved back to that parent's view name.
    /// Readable by the <c>mcp</c> role (the information views are granted to PUBLIC). No parameters.</para>
    /// </summary>
    public const string ContinuousAggregateStateSql = @"
SELECT
    ca.view_name,
    ca.compression_enabled,
    ca.materialized_only,
    coalesce(parent.view_name, ca.hypertable_name) AS source_name,
    (SELECT min(j.job_id) FROM timescaledb_information.jobs j
      WHERE j.proc_name = 'policy_refresh_continuous_aggregate'
      AND   j.hypertable_schema = ca.view_schema AND j.hypertable_name = ca.view_name) AS refresh_job_id,
    (SELECT min(j.job_id) FROM timescaledb_information.jobs j
      WHERE (j.proc_name LIKE '%compression%' OR j.proc_name LIKE '%columnstore%')
      AND   j.hypertable_schema = ca.view_schema AND j.hypertable_name = ca.view_name) AS compression_job_id,
    (SELECT min(j.job_id) FROM timescaledb_information.jobs j
      WHERE j.proc_name = 'policy_retention'
      AND   j.hypertable_schema = ca.view_schema AND j.hypertable_name = ca.view_name) AS retention_job_id
FROM timescaledb_information.continuous_aggregates ca
LEFT JOIN timescaledb_information.continuous_aggregates parent
       ON parent.materialization_hypertable_schema = ca.hypertable_schema
      AND parent.materialization_hypertable_name = ca.hypertable_name";

    /// <summary>One aggregate's live catalog state. Job ids null where no such policy exists.</summary>
    public sealed record ContinuousAggregateState(
        string ViewName,
        bool CompressionEnabled,
        bool MaterializedOnly,
        string? SourceName,
        int? RefreshJobId,
        int? CompressionJobId,
        int? RetentionJobId);

    /// <summary>
    /// Reads <see cref="ContinuousAggregateStateSql"/>. A failure yields NULL, not an empty list, which would drop the flags from every aggregate row silently.
    /// Not attempted when TimescaleDB is not loaded (<see cref="JobExecutionLoggingStatus.NotRegistered"/>). No logger, as in <see cref="GetJobExecutionLoggingAsync"/>.
    /// </summary>
    public static async Task<IReadOnlyList<ContinuousAggregateState>?> GetContinuousAggregateStatesAsync(
        NpgsqlDataSource postgres,
        JobExecutionLoggingReading logging,
        CancellationToken cancellationToken = default)
    {
        if (logging is null)
        {
            throw new ArgumentNullException(nameof(logging));
        }

        if (logging.Status == JobExecutionLoggingStatus.NotRegistered)
        {
            return Array.Empty<ContinuousAggregateState>();
        }

        try
        {
            var states = new List<ContinuousAggregateState>();
            await using var command = postgres.CreateCommand(ContinuousAggregateStateSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                states.Add(new ContinuousAggregateState(
                    reader.GetString(0),
                    reader.GetBoolean(1),
                    reader.GetBoolean(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.IsDBNull(4) ? null : reader.GetInt32(4),
                    reader.IsDBNull(5) ? null : reader.GetInt32(5),
                    reader.IsDBNull(6) ? null : reader.GetInt32(6)));
            }

            return states;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>How many of the un-enumerated relations the tool names, largest first.</summary>
    public const int LargestUnenumeratedLimit = 10;

    /// <summary>
    /// The biggest relations inside the <c>other</c> row, by name (#3582), read live over the same census predicate the sweep sums with
    /// (the fragments on <see cref="StoreSelfMetrics"/>), so the list and the number it explains cannot disagree. Named <c>schema.relation</c>, the form the <c>table</c> rows use.
    /// TimescaleDB variant, readable by the <c>mcp</c> role (<c>pg_total_relation_size</c> needs no privilege on the relation). $1 the limit.
    /// </summary>
    public const string LargestUnenumeratedSql = $@"
SELECT
    n.nspname || '.' || c.relname AS relation,
    c.relkind::text,
    pg_total_relation_size(c.oid) AS total_bytes
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE {StoreSelfMetrics.CensusRelationPredicateSql}
AND   NOT {StoreSelfMetrics.SystemSchemaPredicateSql}
AND   NOT {StoreSelfMetrics.NamedRelationPredicateSql}
AND   {StoreSelfMetrics.TimescaleInventoriedPredicateSql}
ORDER BY pg_total_relation_size(c.oid) DESC, 1
LIMIT $1";

    /// <summary>The plain-PostgreSQL variant of <see cref="LargestUnenumeratedSql"/>: the same census minus
    /// the TimescaleDB catalogs it cannot name. On such a store the collector tables lead this list, which
    /// is the honest answer (see <see cref="StoreSelfMetrics.UnenumeratedPlainInsertSql"/>). $1 the limit.</summary>
    public const string LargestUnenumeratedPlainSql = $@"
SELECT
    n.nspname || '.' || c.relname AS relation,
    c.relkind::text,
    pg_total_relation_size(c.oid) AS total_bytes
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE {StoreSelfMetrics.CensusRelationPredicateSql}
AND   NOT {StoreSelfMetrics.SystemSchemaPredicateSql}
AND   NOT {StoreSelfMetrics.NamedRelationPredicateSql}
ORDER BY pg_total_relation_size(c.oid) DESC, 1
LIMIT $1";

    /// <summary>
    /// The un-enumerated relations whose name matches <c>$1</c> (#8817), over the same census predicate as <see cref="LargestUnenumeratedSql"/>.
    /// The match is on <c>relname</c> or <c>schema.relation</c>, case-insensitive: an exact one wins and is the only answer, otherwise every relation whose qualified name
    /// contains it is returned. <c>strpos</c> and not <c>LIKE</c>, so an underscore or percent sign matches itself. Columns: relation, relkind, total_bytes, matched (the count
    /// before the limit). TimescaleDB variant. $1 the name, $2 the limit.
    /// </summary>
    public const string UnenumeratedByNameSql = $@"
WITH m AS (
    SELECT
        n.nspname || '.' || c.relname AS relation,
        c.relkind::text AS relkind,
        pg_total_relation_size(c.oid) AS total_bytes,
        (lower(c.relname) = lower($1) OR lower(n.nspname || '.' || c.relname) = lower($1)) AS is_exact
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE {StoreSelfMetrics.CensusRelationPredicateSql}
    AND   NOT {StoreSelfMetrics.SystemSchemaPredicateSql}
    AND   NOT {StoreSelfMetrics.NamedRelationPredicateSql}
    AND   {StoreSelfMetrics.TimescaleInventoriedPredicateSql}
    AND   strpos(lower(n.nspname || '.' || c.relname), lower($1)) > 0
)
SELECT relation, relkind, total_bytes, count(*) OVER ()::integer AS matched
FROM m
WHERE is_exact OR NOT EXISTS (SELECT 1 FROM m WHERE is_exact)
ORDER BY total_bytes DESC, relation
LIMIT $2";

    /// <summary>The plain-PostgreSQL variant of <see cref="UnenumeratedByNameSql"/>, minus the TimescaleDB catalogs it cannot name.</summary>
    public const string UnenumeratedByNamePlainSql = $@"
WITH m AS (
    SELECT
        n.nspname || '.' || c.relname AS relation,
        c.relkind::text AS relkind,
        pg_total_relation_size(c.oid) AS total_bytes,
        (lower(c.relname) = lower($1) OR lower(n.nspname || '.' || c.relname) = lower($1)) AS is_exact
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE {StoreSelfMetrics.CensusRelationPredicateSql}
    AND   NOT {StoreSelfMetrics.SystemSchemaPredicateSql}
    AND   NOT {StoreSelfMetrics.NamedRelationPredicateSql}
    AND   strpos(lower(n.nspname || '.' || c.relname), lower($1)) > 0
)
SELECT relation, relkind, total_bytes, count(*) OVER ()::integer AS matched
FROM m
WHERE is_exact OR NOT EXISTS (SELECT 1 FROM m WHERE is_exact)
ORDER BY total_bytes DESC, relation
LIMIT $2";

    /// <summary>Un-enumerated relations matching a name: the page (largest first) and how many matched before the limit.</summary>
    public sealed record UnenumeratedMatches(IReadOnlyList<UnenumeratedRelation> Relations, int Matched);

    /// <summary>
    /// Looks <paramref name="name"/> up among the un-enumerated relations (#8817), live. A failure yields NULL, not "no match", as in <see cref="GetLargestUnenumeratedAsync"/>.
    /// </summary>
    public static async Task<UnenumeratedMatches?> GetUnenumeratedByNameAsync(
        NpgsqlDataSource postgres,
        JobExecutionLoggingReading logging,
        string name,
        int limit,
        CancellationToken cancellationToken = default)
    {
        if (logging is null)
        {
            throw new ArgumentNullException(nameof(logging));
        }

        try
        {
            var rows = new List<UnenumeratedRelation>();
            var matched = 0;
            await using var command = postgres.CreateCommand(
                logging.Status == JobExecutionLoggingStatus.NotRegistered ? UnenumeratedByNamePlainSql : UnenumeratedByNameSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(name);
            command.Parameters.AddWithValue(limit);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(new UnenumeratedRelation(reader.GetString(0), reader.GetString(1), reader.GetInt64(2)));
                matched = reader.GetInt32(3);
            }

            return new UnenumeratedMatches(rows, matched);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>One un-enumerated relation, sized live.</summary>
    public sealed record UnenumeratedRelation(string Relation, string RelKind, long TotalBytes);

    /// <summary>
    /// Reads the live top-N of un-enumerated relations, choosing the variant by <see cref="JobExecutionLoggingStatus.NotRegistered"/>.
    /// A failure yields NULL, not an empty list, as in <see cref="GetContinuousAggregateStatesAsync"/>.
    /// </summary>
    public static async Task<IReadOnlyList<UnenumeratedRelation>?> GetLargestUnenumeratedAsync(
        NpgsqlDataSource postgres,
        JobExecutionLoggingReading logging,
        CancellationToken cancellationToken = default)
    {
        if (logging is null)
        {
            throw new ArgumentNullException(nameof(logging));
        }

        try
        {
            var rows = new List<UnenumeratedRelation>();
            await using var command = postgres.CreateCommand(
                logging.Status == JobExecutionLoggingStatus.NotRegistered ? LargestUnenumeratedPlainSql : LargestUnenumeratedSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(LargestUnenumeratedLimit);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(new UnenumeratedRelation(reader.GetString(0), reader.GetString(1), reader.GetInt64(2)));
            }

            return rows;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>One object's newest self-metrics row. The four job fields (#2136, V56) are non-null only on <c>background_job</c> rows and, since #3574,
    /// on the <c>job_history</c> row (column mapping in the <see cref="StoreSelfMetrics"/> class summary). The two TOAST fields (V137, #3783) are non-null on <c>dimension</c> rows only,
    /// and <c>ToastLiveBytes</c> is NULL even there unless the store carries <c>pg_freespacemap</c> (<see cref="ToastFacts"/> says so).</summary>
    public sealed record StoreMetricRow(
        string ObjectKind,
        string ObjectName,
        DateTime MetricTime,
        long? TotalBytes,
        long? CompressedBeforeBytes,
        long? CompressedAfterBytes,
        int? ChunkCount,
        long? RowCount,
        int? EnabledServerCount,
        long? LastRunDurationMs = null,
        long? ScheduleIntervalMs = null,
        long? TotalRuns = null,
        long? TotalFailures = null,
        long? ToastBytes = null,
        long? ToastLiveBytes = null,
        bool? SizeEstimated = null);

    /// <summary>One object's settled point for one day (the day's last sample). Job and TOAST fields as on
    /// <see cref="StoreMetricRow"/>. <c>MetricTime</c> is that last sample's own time (#4734), which <c>Day</c>,
    /// the midnight bucket it falls in, is not; null on a point built without one.</summary>
    public sealed record StoreMetricDailyPoint(
        string ObjectKind,
        string ObjectName,
        DateTime Day,
        long? TotalBytes,
        long? CompressedBeforeBytes,
        long? CompressedAfterBytes,
        int? ChunkCount,
        long? RowCount,
        int? EnabledServerCount,
        long? LastRunDurationMs = null,
        long? ScheduleIntervalMs = null,
        long? TotalRuns = null,
        long? TotalFailures = null,
        long? ToastBytes = null,
        long? ToastLiveBytes = null,
        DateTime? MetricTime = null,
        bool? SizeEstimated = null,
        long? EstimateTotalBytes = null,
        DateTime? EstimateMetricTime = null);

    /* ---------------- #3783: TOAST utilisation on the dimension rows ---------------- */

    /// <summary>
    /// What a dimension row's TOAST pair means (#3783), computed once for the tool and the self-alert so the percentage and the alert's verdict are the same arithmetic.
    /// <c>null</c> for every kind but <c>dimension</c>, which are the only rows with TOAST columns.
    /// <para>The quotient is <c>toast_live_bytes / toast_bytes × 100</c>, one decimal. NULL when either count is NULL or the file is empty. Never computed from <c>total_bytes</c>
    /// or a tuple share, because the tuple-share proxy read 100 % on exactly the shape this exists to catch.</para>
    /// <para>The note says in words why a field is null (row predates the column, live bytes not measured) or gives the utilisation, with the reclaim path when under the self-alert's bars
    /// (<see cref="DarlingSelfAlertEvaluator.ToastSlackUtilisationBarPercent"/>, <see cref="DarlingSelfAlertEvaluator.ToastSlackFileFloorBytes"/>), read from one place so the sentence and the alert cannot differ.</para>
    /// </summary>
    /// <param name="ToastBytes">The TOAST relation's main-fork size as the sweep recorded it.</param>
    /// <param name="ToastLiveBytes">Bytes of that file holding live data, from the free-space map; NULL where
    /// the store has no <c>pg_freespacemap</c>.</param>
    /// <param name="UtilisationPercent">The quotient above, or NULL.</param>
    /// <param name="Note">The sentence.</param>
    public sealed record ToastFacts(
        long? ToastBytes,
        long? ToastLiveBytes,
        double? UtilisationPercent,
        string Note)
    {
        /// <summary>The facts for one latest row, or null for a kind that carries none.</summary>
        public static ToastFacts? For(StoreMetricRow row)
        {
            if (row is null)
            {
                throw new ArgumentNullException(nameof(row));
            }

            return row.ObjectKind == StoreSelfMetrics.DimensionObjectKind
                ? Compute(row.ObjectName, row.ToastBytes, row.ToastLiveBytes)
                : null;
        }

        /// <summary>The facts for one daily point, on the same terms.</summary>
        public static ToastFacts? For(StoreMetricDailyPoint point)
        {
            if (point is null)
            {
                throw new ArgumentNullException(nameof(point));
            }

            return point.ObjectKind == StoreSelfMetrics.DimensionObjectKind
                ? Compute(point.ObjectName, point.ToastBytes, point.ToastLiveBytes)
                : null;
        }

        /// <summary>The quotient, exactly as stated on the record: NULL when either side is NULL or the file
        /// is empty; otherwise live over file, one decimal.</summary>
        public static double? UtilisationPercentOf(long? toastBytes, long? toastLiveBytes)
        {
            if (toastBytes is not long file || toastLiveBytes is not long live || file <= 0)
            {
                return null;
            }

            return Math.Round(100.0 * live / file, 1);
        }

        /// <summary>
        /// Whether the row is the finding the self-alert fires on (#3783): a measured utilisation under the bar on a file over the floor.
        /// False when the utilisation is NULL, which keeps the alert dormant on a store without the extension.
        /// </summary>
        public static bool IsSlack(long? toastBytes, double? utilisationPercent) =>
            toastBytes is long file
            && utilisationPercent is double pct
            && file > DarlingSelfAlertEvaluator.ToastSlackFileFloorBytes
            && pct < DarlingSelfAlertEvaluator.ToastSlackUtilisationBarPercent;

        internal static ToastFacts Compute(string dimension, long? toastBytes, long? toastLiveBytes)
        {
            var pct = UtilisationPercentOf(toastBytes, toastLiveBytes);
            return new ToastFacts(toastBytes, toastLiveBytes, pct, NoteFor(dimension, toastBytes, toastLiveBytes, pct));
        }

        /// <summary>The sentence, pure so the words a reader gets are assertable.</summary>
        internal static string NoteFor(string dimension, long? toastBytes, long? toastLiveBytes, double? pct)
        {
            if (toastBytes is not long file)
            {
                return "toast_bytes is not recorded on this row: the sweep that wrote it did not record it, or the table has no "
                    + "TOAST relation. The next hourly sweep records the file size.";
            }

            if (file == 0)
            {
                return "The TOAST file is empty, so there is no utilisation to state.";
            }

            if (toastLiveBytes is null || pct is not double utilisation)
            {
                return $"toast_utilisation_pct is not measured: the {DarlingMcpStoreMetricsTools.Gib(file)} TOAST file size is real, but the live "
                    + $"bytes inside it need the {StoreSelfMetrics.FreespacemapExtensionName} extension, which the bundled store image "
                    + "ships and does not install, installing it is the maintainer's call (CREATE EXTENSION IF NOT EXISTS "
                    + $"{StoreSelfMetrics.FreespacemapExtensionName} on the store; the next hourly sweep then fills toast_live_bytes and "
                    + "this reads as a percentage, and the slack self-alert arms itself). Nothing here is computed from "
                    + "total_bytes or from a tuple share: after a VACUUM the dead tuples are gone and the file keeps its "
                    + "pages, so a tuple share reads 100 % on exactly the file this column exists to judge.";
            }

            var live = toastLiveBytes.Value;
            var slackBytes = Math.Max(file - live, 0);
            var head = $"{utilisation.ToString("0.0", CultureInfo.InvariantCulture)} % of the {DarlingMcpStoreMetricsTools.Gib(file)} TOAST file behind "
                + $"{dimension} holds live data ({DarlingMcpStoreMetricsTools.Gib(live)} live, {DarlingMcpStoreMetricsTools.Gib(slackBytes)} free inside the file).";

            if (IsSlack(file, utilisation))
            {
                return head + " That is under the "
                    + $"{DarlingSelfAlertEvaluator.ToastSlackUtilisationBarPercent.ToString("0", CultureInfo.InvariantCulture)} % bar on a file over "
                    + $"{DarlingMcpStoreMetricsTools.Gib(DarlingSelfAlertEvaluator.ToastSlackFileFloorBytes)}: the free pages are slack that ordinary VACUUM returns to the table "
                    + "and never to the OS, and the store self-alert says so. --recompress-plan-dim --vacuum-full compacts the "
                    + "file, at the maintainer's word in a maintenance window: it takes an ACCESS EXCLUSIVE lock on the "
                    + "dimension for the rebuild and needs free disk for a full copy of the live data while it runs. This "
                    + "tool never reclaims anything by itself.";
            }

            if (utilisation < DarlingSelfAlertEvaluator.ToastSlackUtilisationBarPercent)
            {
                return head + " Under the "
                    + $"{DarlingSelfAlertEvaluator.ToastSlackUtilisationBarPercent.ToString("0", CultureInfo.InvariantCulture)} % bar but the file is under the "
                    + $"{DarlingMcpStoreMetricsTools.Gib(DarlingSelfAlertEvaluator.ToastSlackFileFloorBytes)} floor the self-alert judges, so the slack is real and small: no finding.";
            }

            return head;
        }
    }

    /* ---------------- #3783: the store's own checkpointer, differenced ---------------- */

    /// <summary>
    /// The two newest <c>checkpointer</c> rows, newest first (#3783), the pair a difference needs: the sweep stores cumulative counters
    /// (<see cref="StoreSelfMetrics.CheckpointerInsertSql"/>), so one row says nothing about an interval.
    /// <c>checkpoint_write_ms IS NOT NULL</c> keeps a half-written row from becoming the "previous" and NULLing a good delta.
    /// $1 is <see cref="CheckpointerPairRows"/>, bound as <see cref="LargestUnenumeratedSql"/> binds its cap, because a terminal literal <c>LIMIT</c> is the shape the page census inventories.
    /// <c>postmaster_start_time</c> (V139, #3955) lets <see cref="CheckpointerReading.From"/> detect an interval spanning a restart (NULL before the rung).
    /// <c>checkpoint_longest_sync_ms</c> and <c>checkpoint_longest_sync_at</c> (V156, #4834) are the hour's longest sync, read off the newer row only, and a NULL pair is no evidence.
    /// </summary>
    public const string CheckpointerPairSql = $@"
SELECT
    metric_time,
    checkpoint_write_ms,
    checkpoint_sync_ms,
    checkpoints_requested,
    postmaster_start_time,
    checkpoints_timed,
    checkpoint_longest_sync_ms,
    checkpoint_longest_sync_at
FROM collect.store_metrics
WHERE object_kind = '{StoreSelfMetrics.CheckpointerObjectKind}'
AND   checkpoint_write_ms IS NOT NULL
ORDER BY metric_time DESC
LIMIT $1";

    /// <summary>How many checkpointer rows <see cref="CheckpointerPairSql"/> reads: two, because a difference
    /// needs exactly the newest row and the one before it and nothing a third row could add.</summary>
    public const int CheckpointerPairRows = 2;

    /// <summary>One checkpointer row as stored: the sweep's stamp (naive UTC), the three cumulative counters at that instant, and (V139, #3955)
    /// the postmaster's <c>pg_postmaster_start_time()</c> (naive UTC, null before the rung).</summary>
    /// <param name="Timed">(V140, #4037) The cumulative count of timed checkpoints, null before the rung.
    /// <see cref="CheckpointerReading.From"/> reads a null on either sample as no evidence for the average-per-checkpoint arm, never as zero.</param>
    /// <param name="LongestSyncMs">(V156, #4834) The hour's longest single checkpoint sync in milliseconds, null before the rung or in an hour with no difference.</param>
    /// <param name="LongestSyncAt">(V156, #4834) The naive-UTC time of the minute sample that saw it, null with <paramref name="LongestSyncMs"/>.</param>
    public sealed record CheckpointerSample(DateTime MetricTime, long WriteMs, long SyncMs, long Requested, DateTime? PostmasterStartTime = null, long? Timed = null, long? LongestSyncMs = null, DateTime? LongestSyncAt = null);

    /// <summary>
    /// Whether the pair yielded an interval (#3783). Five states, not a nullable delta: never written, one row and nothing to subtract, counters went backwards,
    /// a restart between the two put the shutdown checkpoint's work into the counters (#3955), or the interval. The self-alert fires on exactly one of them.
    /// </summary>
    public enum CheckpointerDeltaStatus
    {
        /// <summary>No checkpointer row in the series: a store whose sweep predates the row, or a service that
        /// has not completed a sweep since starting on this build.</summary>
        Absent,

        /// <summary>Exactly one row. The counters are real but there is no earlier sample to difference
        /// against; the next hourly sweep makes the first interval.</summary>
        NoPrevious,

        /// <summary>At least one counter reads lower on the newest row than on the one before it (<c>pg_stat_reset_shared('checkpointer')</c>, <c>'bgwriter'</c> before 17,
        /// or a restart without statistics persistence). Every delta is NULL, never negative and never clamped to zero (the #3705 discontinuity idiom).</summary>
        Reset,

        /// <summary>The postmaster restarted between the two sweeps (<see cref="PostmasterRestart.Spans"/>, #3955) and the counters did not go backwards: the clean stop's shutdown checkpoint
        /// lands in all three counters and cannot be separated from live work. No delta is stated and the self-alert judges neither arm, at the cost of one skipped interval.</summary>
        Restarted,

        /// <summary>A measured interval on one postmaster. The one state the self-alert judges.</summary>
        Observed,
    }

    /// <summary>
    /// The checkpointer's last interval, differenced from the two newest rows (#3783). One value carrying the deltas, the span and its instants,
    /// so a caller cannot take a millisecond figure and drop the hour it belongs to. Pure.
    /// </summary>
    /// <param name="Status">Whether there is an interval; the delta fields are null unless <see cref="CheckpointerDeltaStatus.Observed"/>.</param>
    /// <param name="ObservedAt">The newest row's stamp, UTC, the end of the interval. Null when Absent.</param>
    /// <param name="PreviousAt">The row before it, UTC, the start of the interval. Null when Absent or NoPrevious.</param>
    /// <param name="IntervalSeconds">The span, measured from the two stamps, not assumed from the sweep's cadence. Null unless Observed.</param>
    /// <param name="WriteMs">Milliseconds the checkpointer spent in the write phase inside the interval.</param>
    /// <param name="SyncMs">Milliseconds it spent in the sync (fsync) phase inside the interval.</param>
    /// <param name="Requested">Checkpoints inside the interval that were requested rather than timed: started by WAL
    /// volume reaching <c>max_wal_size</c>, a base backup, or a <c>CHECKPOINT</c> statement.</param>
    /// <param name="CumulativeWriteMs">The newest row's raw counter, for a reader who wants the lifetime figure. Null when Absent.</param>
    /// <param name="CumulativeSyncMs">Likewise.</param>
    /// <param name="CumulativeRequested">Likewise.</param>
    /// <param name="PostmasterRestarted">The interval spans a postmaster restart by <see cref="PostmasterRestart.Spans"/> (V139, #3955):
    /// true on every <see cref="CheckpointerDeltaStatus.Restarted"/> reading and on a <see cref="CheckpointerDeltaStatus.Reset"/> one whose counters fell
    /// because the restart was unclean. False when there is no interval to span and on every Observed one.</param>
    /// <param name="PostmasterStartTime">When the postmaster that produced the newest row started, UTC; null when the
    /// newest row predates V139 or there is no row.</param>
    /// <param name="Timed">(V140, #4037) Timed checkpoints inside the interval. Null when either sample predates the rung,
    /// so <see cref="AverageSyncMsPerCheckpoint"/> has no denominator and is null.</param>
    /// <param name="CumulativeTimed">The newest row's raw timed-checkpoint counter. Null when Absent or the row predates V140.</param>
    /// <param name="LongestSyncMs">(V156, #4834) The longest single checkpoint sync inside the interval in milliseconds, as the worker's minute sample found it
    /// and the sweep stored it on the newer row. Null unless <see cref="CheckpointerDeltaStatus.Observed"/>, and null on a row from before the rung or in an hour
    /// with no sample difference: no evidence, never zero. Attribution (#9549): <see cref="IsPressure"/> does not judge it.</param>
    /// <param name="LongestSyncAtUtc">(V156, #4834) The time of the minute sample that saw it, UTC; null with
    /// <paramref name="LongestSyncMs"/>.</param>
    /// <param name="HarmInsideSync">(#9549) How many store operations suffered while a checkpoint sync of the interval ran: alert-pass reads that failed or were retried,
    /// served reads cut off at their deadline, and collector store writes that stalled. Set by <see cref="WithHarm"/> from the service's own record of the window:
    /// null when the service holds no judgment for this interval, zero when it watched and nothing suffered.</param>
    public sealed record CheckpointerReading(
        CheckpointerDeltaStatus Status,
        DateTime? ObservedAt,
        DateTime? PreviousAt,
        double? IntervalSeconds,
        long? WriteMs,
        long? SyncMs,
        long? Requested,
        long? CumulativeWriteMs,
        long? CumulativeSyncMs,
        long? CumulativeRequested,
        bool PostmasterRestarted = false,
        DateTime? PostmasterStartTime = null,
        long? Timed = null,
        long? CumulativeTimed = null,
        long? LongestSyncMs = null,
        DateTime? LongestSyncAtUtc = null,
        int? HarmInsideSync = null)
    {
        /// <summary>The reading when the series holds no checkpointer row — every field null.</summary>
        public static CheckpointerReading Absent { get; } =
            new(CheckpointerDeltaStatus.Absent, null, null, null, null, null, null, null, null, null);

        /// <summary>
        /// Differences the pair. A null <paramref name="newest"/> is <see cref="CheckpointerDeltaStatus.Absent"/>, a null <paramref name="previous"/> is <see cref="CheckpointerDeltaStatus.NoPrevious"/>,
        /// any counter lower on the newest row is <see cref="CheckpointerDeltaStatus.Reset"/>, and stamps that do not advance are no interval (no division by zero).
        /// A pair spanning a postmaster restart (<see cref="PostmasterRestart.Spans"/>, #3955) is <see cref="CheckpointerDeltaStatus.Restarted"/>, with no delta,
        /// because the shutdown checkpoint is in all three counters.
        /// </summary>
        public static CheckpointerReading From(CheckpointerSample? newest, CheckpointerSample? previous)
        {
            if (newest is null)
            {
                return Absent;
            }

            var observedAt = DateTime.SpecifyKind(newest.MetricTime, DateTimeKind.Utc);
            DateTime? startedAt = newest.PostmasterStartTime is DateTime started
                ? DateTime.SpecifyKind(started, DateTimeKind.Utc)
                : null;

            if (previous is null)
            {
                return new CheckpointerReading(
                    CheckpointerDeltaStatus.NoPrevious, observedAt, null, null, null, null, null,
                    newest.WriteMs, newest.SyncMs, newest.Requested,
                    PostmasterRestarted: false, PostmasterStartTime: startedAt,
                    Timed: null, CumulativeTimed: newest.Timed);
            }

            var previousAt = DateTime.SpecifyKind(previous.MetricTime, DateTimeKind.Utc);
            var span = (observedAt - previousAt).TotalSeconds;
            var restarted = PostmasterRestart.Spans(previous.MetricTime, previous.PostmasterStartTime, newest.PostmasterStartTime);

            /* Timed goes backwards only when both samples carry it; a null on either side is "no evidence",
               never treated as a fall from something to nothing (#4037). */
            var timedReset = newest.Timed is long nt && previous.Timed is long pt && nt < pt;

            if (newest.WriteMs < previous.WriteMs || newest.SyncMs < previous.SyncMs || newest.Requested < previous.Requested || timedReset || span <= 0)
            {
                return new CheckpointerReading(
                    CheckpointerDeltaStatus.Reset, observedAt, previousAt, null, null, null, null,
                    newest.WriteMs, newest.SyncMs, newest.Requested,
                    restarted, startedAt,
                    Timed: null, CumulativeTimed: newest.Timed);
            }

            /* #3955: the shutdown checkpoint is one more requested checkpoint and its own write and sync phases,
               in counters that kept running across the restart, and nothing separates it from the live
               checkpoints' work. No delta, never a zero: the next interval is judged normally. */
            if (restarted)
            {
                return new CheckpointerReading(
                    CheckpointerDeltaStatus.Restarted, observedAt, previousAt, null, null, null, null,
                    newest.WriteMs, newest.SyncMs, newest.Requested,
                    PostmasterRestarted: true, PostmasterStartTime: startedAt,
                    Timed: null, CumulativeTimed: newest.Timed);
            }

            /* (V140, #4037) Timed only when BOTH samples carry it; one row from before the rung leaves the
               average-per-checkpoint arm with no denominator for this interval, stated as null rather than
               guessed at from the requested count alone. */
            long? timedDelta = newest.Timed is long newestTimed && previous.Timed is long previousTimed
                ? newestTimed - previousTimed
                : null;

            /* (V156, #4834) The hour's longest single sync rides on the NEWER row, and counts only as the pair it is
               stored as; the older row's pair described the hour before this interval. */
            long? longestMs = null;
            DateTime? longestAt = null;
            if (newest.LongestSyncMs is long storedMs && newest.LongestSyncAt is DateTime storedAt)
            {
                longestMs = storedMs;
                longestAt = DateTime.SpecifyKind(storedAt, DateTimeKind.Utc);
            }

            return new CheckpointerReading(
                CheckpointerDeltaStatus.Observed, observedAt, previousAt, Math.Round(span, 1),
                newest.WriteMs - previous.WriteMs,
                newest.SyncMs - previous.SyncMs,
                newest.Requested - previous.Requested,
                newest.WriteMs, newest.SyncMs, newest.Requested,
                PostmasterRestarted: false, PostmasterStartTime: startedAt,
                Timed: timedDelta, CumulativeTimed: newest.Timed,
                LongestSyncMs: longestMs, LongestSyncAtUtc: longestAt);
        }

        /// <summary>(V140, #4037) Checkpoints inside the interval, timed plus requested — the average arm's
        /// denominator. Null when <see cref="Timed"/> is null (a pre-rung sample on either side of the pair).</summary>
        public long? CheckpointCount => Timed is long timed ? timed + (Requested ?? 0) : null;

        /// <summary>(V140, #4037) <see cref="SyncMs"/> divided by <see cref="CheckpointCount"/> — the average the
        /// self-alert's text and the MCP block state as attribution (#9549), set beside
        /// <see cref="DarlingSelfAlertEvaluator.CheckpointSyncBarMs"/>. Null when there is no checkpoint count to
        /// divide by, or the interval held zero checkpoints (nothing to average).</summary>
        public double? AverageSyncMsPerCheckpoint =>
            CheckpointCount is long count && count > 0 && SyncMs is long sync ? (double)sync / count : null;

        /// <summary>
        /// The self-alert's condition (#3783, #9549), on an Observed interval only, and harm rather than sync length: at least one store operation suffered while a checkpoint sync
        /// of at least the read deadline ran (<see cref="HarmInsideSync"/> above zero), or at least one checkpoint was requested. Where PostgreSQL cannot flush early
        /// (every <c>*_flush_after</c> is 0, as on Windows) a checkpoint's whole write lands on its fsync, so a long sync is normal there.
        /// A null <see cref="HarmInsideSync"/> is no evidence and leaves the requested arm to decide alone. False on every other status, including a restart-spanning interval (#3955).
        /// </summary>
        public bool IsPressure =>
            Status == CheckpointerDeltaStatus.Observed
            && ((Requested is long requested && requested > 0)
                || (HarmInsideSync is int harm && harm > 0));

        /// <summary>
        /// This reading with <see cref="HarmInsideSync"/> taken from <paramref name="verdict"/> (#9549), so the self-alert and <c>get_store_metrics</c> judge one number.
        /// Returned as it is unless it is Observed and the verdict describes its interval (<see cref="CheckpointHarmVerdict.Describes"/> against <see cref="ObservedAt"/>).
        /// </summary>
        internal CheckpointerReading WithHarm(CheckpointHarmVerdict? verdict) =>
            Status == CheckpointerDeltaStatus.Observed
            && verdict is not null
            && ObservedAt is DateTime observedAt
            && verdict.Describes(observedAt)
                ? this with { HarmInsideSync = verdict.Findings.Count }
                : this;
    }

    /// <summary>
    /// Reads <see cref="CheckpointerPairSql"/> and differences it. Not failure-isolated: both callers own the isolation (the tool's outer catch, the evaluator's
    /// <c>Evaluate*</c> wrapper, #3013), and swallowing here would hand them a plausible <c>Absent</c> for a store whose read timed out.
    /// </summary>
    public static async Task<CheckpointerReading> GetCheckpointerAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CheckpointerPairSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(CheckpointerPairRows);

        CheckpointerSample? newest = null, previous = null;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var sample = new CheckpointerSample(
                reader.GetDateTime(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetDateTime(4),
                reader.IsDBNull(5) ? null : reader.GetInt64(5),
                reader.IsDBNull(6) ? null : reader.GetInt64(6),
                reader.IsDBNull(7) ? null : reader.GetDateTime(7));
            if (newest is null)
            {
                newest = sample;
            }
            else
            {
                previous = sample;
            }
        }

        return CheckpointerReading.From(newest, previous);
    }

    /// <summary>One day's whole-store growth: the byte delta from the previous day's settled point and that delta divided by the day's enabled-server count.
    /// <c>PerServerBytes</c> is null when the server count is unknown or zero. <c>MetricTime</c> is the snapshot the day's point was read from (#4734), null when none.
    /// <c>SpanDays</c> is always 1 on a point <see cref="ComputeDailyGrowth"/> returns, since a pair that is not consecutive or about a day apart is left out (#4734).
    /// <c>Partial</c> is true for the day in progress.</summary>
    public sealed record DailyGrowthPoint(
        DateTime Day,
        long DeltaBytes,
        double? PerServerBytes,
        DateTime? MetricTime = null,
        int SpanDays = 1,
        bool Partial = false,
        bool SizeEstimated = false);

    /// <summary>
    /// The index <see cref="StoreMetricsLatestSql"/>'s skip-scan walks (#3934), created by the Tuning stage
    /// (<c>PgTableTuning</c>), not by a migration.
    /// </summary>
    public const string StoreMetricsLatestIndexName = "idx_store_metrics_kind_name_time";

    /// <summary>Whether that index exists: <c>to_regclass</c>, a catalog lookup with no table scan.</summary>
    public const string StoreMetricsLatestIndexProbeSql =
        "SELECT pg_catalog.to_regclass('collect." + StoreMetricsLatestIndexName + "') IS NOT NULL";

    /// <summary>
    /// The pre-#3934 read, for a store without <see cref="StoreMetricsLatestIndexName"/> (the Tuning stage has not run or could not create it).
    /// Without the index every skip-scan step re-reads the table, and CI measured that past the 30-second MCP read deadline where this form's single sort answers. The answers are identical.
    /// </summary>
    public const string StoreMetricsLatestWithoutIndexSql = @"
SELECT DISTINCT ON (object_kind, object_name)
    object_kind,
    object_name,
    metric_time,
    total_bytes,
    compressed_before_bytes,
    compressed_after_bytes,
    chunk_count,
    row_count,
    enabled_server_count,
    last_run_duration_ms,
    schedule_interval_ms,
    total_runs,
    total_failures,
    toast_bytes,
    toast_live_bytes,
    size_estimated
FROM collect.store_metrics
ORDER BY object_kind, object_name, metric_time DESC";

    public static Task<List<StoreMetricRow>> GetLatestAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken = default) =>
        ReadStoreMetricRowsAsync(postgres, null, cancellationToken);

    private static async Task<List<StoreMetricRow>> ReadStoreMetricRowsAsync(
        NpgsqlDataSource postgres, string? statement, CancellationToken cancellationToken)
    {
        /* statement: another read with the same sixteen columns (the exact-sweep read, #5857), which needs no index probe. */
        var indexed = false;
        if (statement is null)
        {
            await using var probe = postgres.CreateCommand(StoreMetricsLatestIndexProbeSql);
            probe.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            indexed = await probe.ExecuteScalarAsync(cancellationToken) is true;
        }

        var rows = new List<StoreMetricRow>();
        await using var command = postgres.CreateCommand(statement ?? (indexed ? StoreMetricsLatestSql : StoreMetricsLatestWithoutIndexSql));
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new StoreMetricRow(
                reader.GetString(0),
                reader.GetString(1),
                reader.GetDateTime(2),
                reader.IsDBNull(3) ? null : reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetInt64(4),
                reader.IsDBNull(5) ? null : reader.GetInt64(5),
                reader.IsDBNull(6) ? null : reader.GetInt32(6),
                reader.IsDBNull(7) ? null : reader.GetInt64(7),
                reader.IsDBNull(8) ? null : reader.GetInt32(8),
                reader.IsDBNull(9) ? null : reader.GetInt64(9),
                reader.IsDBNull(10) ? null : reader.GetInt64(10),
                reader.IsDBNull(11) ? null : reader.GetInt64(11),
                reader.IsDBNull(12) ? null : reader.GetInt64(12),
                reader.IsDBNull(13) ? null : reader.GetInt64(13),
                reader.IsDBNull(14) ? null : reader.GetInt64(14),
                reader.IsDBNull(15) ? null : reader.GetBoolean(15)));
        }

        return rows;
    }

    /// <summary>The newest exactly-sized sweep's rows (<see cref="StoreMetricsExactSweepSql"/>); empty when the store
    /// has none (#5857). Read through the latest read's row mapping.</summary>
    public static Task<List<StoreMetricRow>> GetExactSweepAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken = default) =>
        ReadStoreMetricRowsAsync(postgres, StoreMetricsExactSweepSql, cancellationToken);

    /// <summary>
    /// The rows the inventory is reconciled from (#5857). Pure. The newest sweep sizes hypertables and aggregates from the catalog, a little low,
    /// so attributing <c>pg_database_size</c> to it would put the shortfall in the residual. The inventory is the newest exactly sized sweep
    /// (<paramref name="exactSweep"/>) plus the objects it did not reach whose newest row is older. Objects created after the exact sweep are left out.
    /// Empty when there is no exact sweep, which makes the inventory unavailable rather than a finding.
    /// </summary>
    public static IReadOnlyList<StoreMetricRow> InventoryRows(
        IReadOnlyList<StoreMetricRow> latest, IReadOnlyList<StoreMetricRow> exactSweep)
    {
        if (latest is null)
        {
            throw new ArgumentNullException(nameof(latest));
        }

        if (exactSweep is null)
        {
            throw new ArgumentNullException(nameof(exactSweep));
        }

        var store = NewestStoreRow(exactSweep);
        if (store is null)
        {
            return Array.Empty<StoreMetricRow>();
        }

        var inSweep = exactSweep.Select(r => (r.ObjectKind, r.ObjectName)).ToHashSet();
        return exactSweep
            .Concat(latest.Where(r => r.MetricTime < store.MetricTime && !inSweep.Contains((r.ObjectKind, r.ObjectName))))
            .ToList();
    }

    public static Task<List<StoreMetricDailyPoint>> GetDailyAsync(
        NpgsqlDataSource postgres, DateTime sinceUtc, CancellationToken cancellationToken = default) =>
        ReadDailyAsync(postgres, sinceUtc, StoreMetricsDailySql, StoreMetricsDailyEstimatesSql, null, null, cancellationToken);

    /// <summary>
    /// <see cref="GetDailyAsync"/> for only the rows of <paramref name="objectKind"/> (#9429). With <see cref="StoreMetricsLatestIndexName"/> it reads one probe a day per name
    /// (#10086, <see cref="StoreMetricsDailyForKindByDaySql"/>), without it the whole window of the kind (<see cref="StoreMetricsDailyForKindSql"/>), because a probe with no index re-reads the table each time.
    /// </summary>
    public static async Task<List<StoreMetricDailyPoint>> GetDailyForKindAsync(
        NpgsqlDataSource postgres, DateTime sinceUtc, string objectKind, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(objectKind);
        bool indexed;
        await using (var probe = postgres.CreateCommand(StoreMetricsLatestIndexProbeSql))
        {
            probe.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            indexed = await probe.ExecuteScalarAsync(cancellationToken) is true;
        }

        return indexed
            ? await ReadDailyAsync(postgres, sinceUtc, StoreMetricsDailyForKindByDaySql, StoreMetricsDailyEstimatesForKindByDaySql, objectKind, null, cancellationToken)
            : await ReadDailyAsync(postgres, sinceUtc, StoreMetricsDailyForKindSql, StoreMetricsDailyEstimatesForKindSql, objectKind, null, cancellationToken);
    }

    /// <summary><see cref="GetDailyAsync"/> for the one object of that kind and name (#10086), through <see cref="StoreMetricsDailyForObjectSql"/>.</summary>
    public static Task<List<StoreMetricDailyPoint>> GetDailyForObjectAsync(
        NpgsqlDataSource postgres, DateTime sinceUtc, string objectKind, string objectName, CancellationToken cancellationToken = default) =>
        ReadDailyAsync(
            postgres, sinceUtc, StoreMetricsDailyForObjectSql, StoreMetricsDailyEstimatesForObjectSql,
            objectKind ?? throw new ArgumentNullException(nameof(objectKind)),
            objectName ?? throw new ArgumentNullException(nameof(objectName)), cancellationToken);

    /// <summary>
    /// Each object's daily points on its first and last day of the window (#10086) through <see cref="StoreMetricsDailyEdgesSql"/>, all <see cref="ComputeWindowDeltas"/> needs.
    /// Without <see cref="StoreMetricsLatestIndexName"/> it reads the whole window through <see cref="GetDailyAsync"/>, because the edge walk re-reads the table per object with no index.
    /// </summary>
    public static async Task<List<StoreMetricDailyPoint>> GetDailyEdgesAsync(
        NpgsqlDataSource postgres, DateTime sinceUtc, CancellationToken cancellationToken = default)
    {
        bool indexed;
        await using (var probe = postgres.CreateCommand(StoreMetricsLatestIndexProbeSql))
        {
            probe.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            indexed = await probe.ExecuteScalarAsync(cancellationToken) is true;
        }

        return indexed
            ? await ReadDailyAsync(postgres, sinceUtc, StoreMetricsDailyEdgesSql, StoreMetricsDailyEdgeEstimatesSql, null, null, cancellationToken)
            : await GetDailyAsync(postgres, sinceUtc, cancellationToken);
    }

    private static async Task<List<StoreMetricDailyPoint>> ReadDailyAsync(
        NpgsqlDataSource postgres, DateTime sinceUtc, string pointsSql, string estimatesSql, string? objectKind, string? objectName,
        CancellationToken cancellationToken)
    {
        var rows = new List<StoreMetricDailyPoint>();
        await using var command = postgres.CreateCommand(pointsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified));
        if (objectKind is not null)
        {
            command.Parameters.AddWithValue(objectKind);
        }

        if (objectName is not null)
        {
            command.Parameters.AddWithValue(objectName);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new StoreMetricDailyPoint(
                reader.GetString(0),
                reader.GetString(1),
                reader.GetDateTime(2),
                reader.IsDBNull(3) ? null : reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetInt64(4),
                reader.IsDBNull(5) ? null : reader.GetInt64(5),
                reader.IsDBNull(6) ? null : reader.GetInt32(6),
                reader.IsDBNull(7) ? null : reader.GetInt64(7),
                reader.IsDBNull(8) ? null : reader.GetInt32(8),
                reader.IsDBNull(9) ? null : reader.GetInt64(9),
                reader.IsDBNull(10) ? null : reader.GetInt64(10),
                reader.IsDBNull(11) ? null : reader.GetInt64(11),
                reader.IsDBNull(12) ? null : reader.GetInt64(12),
                reader.IsDBNull(13) ? null : reader.GetInt64(13),
                reader.IsDBNull(14) ? null : reader.GetInt64(14),
                reader.GetDateTime(15),
                reader.IsDBNull(16) ? null : reader.GetBoolean(16)));
        }

        /* #5857: the day's newest estimate row, attached to the points that kept an EXACT row. A point that is itself an
           estimate (a day with no exact row) is its own newest estimate. */
        var estimates = new Dictionary<(string Kind, string Name, DateTime Day), (long? Bytes, DateTime Time)>();
        await using (var estimateCommand = postgres.CreateCommand(estimatesSql))
        {
            estimateCommand.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            estimateCommand.Parameters.AddWithValue(DateTime.SpecifyKind(sinceUtc, DateTimeKind.Unspecified));
            if (objectKind is not null)
            {
                estimateCommand.Parameters.AddWithValue(objectKind);
            }

            if (objectName is not null)
            {
                estimateCommand.Parameters.AddWithValue(objectName);
            }

            await using var estimateReader = await estimateCommand.ExecuteReaderAsync(cancellationToken);
            while (await estimateReader.ReadAsync(cancellationToken))
            {
                estimates[(estimateReader.GetString(0), estimateReader.GetString(1), estimateReader.GetDateTime(2))] =
                    (estimateReader.IsDBNull(3) ? null : estimateReader.GetInt64(3), estimateReader.GetDateTime(4));
            }
        }

        for (var i = 0; i < rows.Count; i++)
        {
            var point = rows[i];
            if (point.SizeEstimated != true
                && estimates.TryGetValue((point.ObjectKind, point.ObjectName, point.Day), out var estimate))
            {
                rows[i] = point with { EstimateTotalBytes = estimate.Bytes, EstimateMetricTime = estimate.Time };
            }
        }

        return rows;
    }

    /// <summary>The shortest time between two daily points' snapshots that still reads as one day's growth
    /// (#4734): half a day, where a span starts to round to one day. A shorter pair is left out, except for
    /// today's partial point, which is short by nature.</summary>
    internal static readonly TimeSpan MinDailyGrowthSpan = TimeSpan.FromHours(12);

    /// <summary>The time between two daily points' snapshots at which a pair stops reading as one day's growth
    /// (#4734): a day and a half, where a span starts to round to two days. A pair this far apart or more is
    /// left out, today's partial point included.</summary>
    internal static readonly TimeSpan MaxDailyGrowthSpan = TimeSpan.FromHours(36);

    /// <summary>
    /// The whole-store daily growth series from the store-kind daily points, ordered by day: each day's byte delta from the previous day's settled point,
    /// plus the per-server rate (delta over THAT day's enabled-server count). Pure, apart from the clock <paramref name="asOfUtc"/> falls back to.
    /// The first day yields no point, a day with an unrecorded total is skipped, and the per-server rate is null when the server count is missing or zero.
    /// Deltas can be negative (retention drops and compression shrink the store).
    /// <para>A gap is not one day's growth (#4734): a day is compared only with the calendar day before it, so a pair spanning unrecorded days is skipped, not read as a single-day spike.</para>
    /// <para>Consecutive days are not always a day apart (#4734): each point is its day's last snapshot, so two points can be about 47 hours apart.
    /// When both carry a snapshot time, the pair is kept only when they are at least <see cref="MinDailyGrowthSpan"/> and under <see cref="MaxDailyGrowthSpan"/> apart.
    /// The calendar-day test still applies to every pair.</para>
    /// <para>Today is partial: the day in progress (the UTC date of <paramref name="asOfUtc"/>) is kept, marked <c>Partial</c>, and exempt from the lower span bound but not the upper.</para>
    /// </summary>
    public static List<DailyGrowthPoint> ComputeDailyGrowth(
        IReadOnlyList<StoreMetricDailyPoint> storePoints, DateTime? asOfUtc = null)
    {
        if (storePoints is null)
        {
            throw new ArgumentNullException(nameof(storePoints));
        }

        var today = (asOfUtc ?? DateTime.UtcNow).Date;
        var growth = new List<DailyGrowthPoint>();
        for (var i = 1; i < storePoints.Count; i++)
        {
            var previous = storePoints[i - 1];
            var current = storePoints[i];

            var spanDays = (current.Day.Date - previous.Day.Date).Days;
            if (spanDays != 1)
            {
                continue;
            }

            var partial = current.Day.Date >= today;

            /* #4734: consecutive calendar days can still be nearly two days apart, because each point is the
               day's LAST snapshot. Measure the span from the two snapshots' own times. A point with no time
               leaves nothing to measure, and the day's midnight bucket is not a snapshot time to measure from,
               so that pair stays judged by its calendar days alone. */
            if (previous.MetricTime is { } previousAt && current.MetricTime is { } currentAt)
            {
                var elapsed = currentAt - previousAt;
                if (elapsed >= MaxDailyGrowthSpan || (elapsed < MinDailyGrowthSpan && !partial))
                {
                    continue;
                }
            }

            if (previous.TotalBytes is not { } before || current.TotalBytes is not { } after)
            {
                continue;
            }

            var delta = after - before;
            double? perServer = current.EnabledServerCount is > 0
                ? delta / (double)current.EnabledServerCount.Value
                : null;

            /* #6245: the whole-store row is an estimate on most hourly sweeps and exact on one a day. A day's point is its
               exact row when it has one, so a pair is an estimate only on a day (usually today) with no exact sweep yet. */
            growth.Add(new DailyGrowthPoint(
                current.Day, delta, perServer, current.MetricTime, spanDays, Partial: partial,
                SizeEstimated: previous.SizeEstimated == true || current.SizeEstimated == true));
        }

        return growth;
    }

    /* ---------------- #3903: the summary-first payload ---------------- */

    /// <summary>
    /// The kinds <c>get_store_metrics</c> lists as rows (#3903), also the closed set its <c>object_kind</c> filter accepts: the six byte-bearing kinds and <c>background_job</c>.
    /// The <c>store</c>, <c>job_history</c> and <c>checkpointer</c> rows are blocks of their own, because their columns are overloaded or cumulative and would mislead as rows.
    /// </summary>
    public static readonly IReadOnlyList<string> ListedKinds = new[]
    {
        StoreSelfMetrics.HypertableObjectKind,
        StoreSelfMetrics.ContinuousAggregateObjectKind,
        StoreSelfMetrics.DimensionObjectKind,
        StoreSelfMetrics.TableObjectKind,
        StoreSelfMetrics.OtherObjectKind,
        StoreSelfMetrics.SystemObjectKind,
        StoreSelfMetrics.BackgroundJobObjectKind,
    };

    /// <summary>A listed kind whose rows carry bytes: every listed kind but <c>background_job</c>.</summary>
    public static bool IsByteBearing(string objectKind) =>
        objectKind != StoreSelfMetrics.BackgroundJobObjectKind && ListedKinds.Contains(objectKind, StringComparer.Ordinal);

    /// <summary>How much of its own schedule interval a job's last run took, unrounded, or null when either
    /// figure is missing or not positive. The ranking reads it whole; the payload rounds it to one decimal.</summary>
    public static double? CadencePercent(long? lastRunDurationMs, long? scheduleIntervalMs) =>
        lastRunDurationMs is > 0 && scheduleIntervalMs is > 0
            ? 100.0 * lastRunDurationMs.Value / scheduleIntervalMs.Value
            : null;

    /// <summary>
    /// One object's change across the window, from its first daily point to its last (#3903), carried by the object lists in place of the per-object daily series.
    /// Each daily point is that day's last snapshot (<see cref="StoreMetricsDailySql"/>). <see cref="Since"/> is the first point's day.
    /// <para>Null, never zero, when there is no delta to state: a null reading at either end, or a job counter that went backwards (a reset, as in <see cref="CheckpointerReading"/>).
    /// An object with fewer than two points has no entry.</para>
    /// <para>Like from like (#5857): a growth runs from the newest row of the last day to the newest row of the first day in the same form (estimate or exact, a missing flag counts as exact).
    /// When the first day has no row of that form, it uses that day's newest row of any form and <see cref="GrowthMixedForms"/> is true.</para>
    /// </summary>
    public sealed record WindowDelta(
        DateTime Since, long? GrowthBytes, long? RunsInWindow, long? FailuresInWindow, bool GrowthMixedForms = false);

    private readonly record struct SizeEnd(long? Bytes, DateTime? Time, bool Estimated);

    /// <summary>The rows a daily point stands for: the point's own row, and the day's newest estimate row when the point kept
    /// an exact one.</summary>
    private static IEnumerable<SizeEnd> EndsOf(StoreMetricDailyPoint point)
    {
        yield return new SizeEnd(point.TotalBytes, point.MetricTime, point.SizeEstimated == true);
        if (point.EstimateMetricTime is not null)
        {
            yield return new SizeEnd(point.EstimateTotalBytes, point.EstimateMetricTime, true);
        }
    }

    private static bool Newer(SizeEnd candidate, SizeEnd current) =>
        candidate.Time is { } c && (current.Time is not { } t || c > t);

    /// <summary>The growth between a window's first and last daily points, like from like where it can be (#5857).</summary>
    private static (long? Growth, bool Mixed) SizeGrowth(StoreMetricDailyPoint first, StoreMetricDailyPoint last)
    {
        var end = EndsOf(last).Aggregate((a, b) => Newer(b, a) ? b : a);
        var starts = EndsOf(first).ToList();
        var start = starts.Where(s => s.Estimated == end.Estimated).Cast<SizeEnd?>().FirstOrDefault();
        var mixed = false;
        if (start is null)
        {
            start = starts.Aggregate((a, b) => Newer(b, a) ? b : a);
            mixed = true;
        }

        return (end.Bytes - start.Value.Bytes, mixed && end.Bytes is not null && start.Value.Bytes is not null);
    }

    /// <summary>
    /// Every object's <see cref="WindowDelta"/> from the daily series (#3903). Pure. Keyed by (kind, name)
    /// because the name alone is not unique across kinds: the store row and the job_history row can share one.
    /// </summary>
    public static Dictionary<(string Kind, string Name), WindowDelta> ComputeWindowDeltas(IReadOnlyList<StoreMetricDailyPoint> daily)
    {
        if (daily is null)
        {
            throw new ArgumentNullException(nameof(daily));
        }

        var deltas = new Dictionary<(string Kind, string Name), WindowDelta>();
        foreach (var series in daily.GroupBy(p => (p.ObjectKind, p.ObjectName)))
        {
            var points = series.OrderBy(p => p.Day).ToList();
            if (points.Count < 2)
            {
                continue;
            }

            var first = points[0];
            var last = points[^1];
            var (growth, mixed) = SizeGrowth(first, last);
            deltas[series.Key] = new WindowDelta(
                first.Day,
                growth,
                Counted(first.TotalRuns, last.TotalRuns),
                Counted(first.TotalFailures, last.TotalFailures),
                mixed);
        }

        return deltas;
    }

    /// <summary>A cumulative counter's increase, or null when either end is missing or it went backwards.</summary>
    private static long? Counted(long? first, long? last)
    {
        if (first is null || last is null || last < first)
        {
            return null;
        }

        return last - first;
    }

    /// <summary>Which of the three shapes a <c>get_store_metrics</c> call resolved to (#3903).</summary>
    public enum StoreMetricsView
    {
        /// <summary>No filter: the store-level blocks and three ranked lists.</summary>
        Summary,

        /// <summary>A filter matched objects: every match, ranked, as one list bounded by <c>limit</c>.</summary>
        List,

        /// <summary>An exact <c>object_name</c> matched one object: its row and its daily series.</summary>
        Object,
    }

    /// <summary>What the filters selected: the view, and the listed rows it covers (every listed row for the
    /// summary; possibly none for a filter, which the tool answers as <c>empty</c>).</summary>
    public sealed record ObjectSelection(StoreMetricsView View, IReadOnlyList<StoreMetricRow> Matched);

    /// <summary>
    /// Resolves the two filters against the latest rows (#3903). Pure. <paramref name="objectKind"/> narrows to one kind, then <paramref name="objectName"/> matches case-insensitively, exact first:
    /// one exact match is the object view, so a name that is also a substring of others (wait_stats and the jobs named after it) stays reachable. Otherwise every name that contains it is listed.
    /// Only <see cref="ListedKinds"/> are candidates.
    /// </summary>
    public static ObjectSelection SelectObjects(IReadOnlyList<StoreMetricRow> latest, string? objectKind, string? objectName)
    {
        if (latest is null)
        {
            throw new ArgumentNullException(nameof(latest));
        }

        var candidates = latest
            .Where(r => ListedKinds.Contains(r.ObjectKind, StringComparer.Ordinal))
            .Where(r => objectKind is null || string.Equals(r.ObjectKind, objectKind, StringComparison.Ordinal))
            .ToList();

        if (objectName is null)
        {
            return new ObjectSelection(objectKind is null ? StoreMetricsView.Summary : StoreMetricsView.List, candidates);
        }

        var exact = candidates.Where(r => string.Equals(r.ObjectName, objectName, StringComparison.OrdinalIgnoreCase)).ToList();
        if (exact.Count == 1)
        {
            return new ObjectSelection(StoreMetricsView.Object, exact);
        }

        return new ObjectSelection(
            StoreMetricsView.List,
            exact.Count > 1
                ? exact
                : candidates.Where(r => r.ObjectName.Contains(objectName, StringComparison.OrdinalIgnoreCase)).ToList());
    }

    /// <summary>
    /// The rows without the objects the inventory names as retired (#9588). Pure. The summary's ranked lists leave out exactly the objects <see cref="InventoryReconciliation.DroppedObjects"/> lists,
    /// because a retired object's last row is frozen history (stale job telemetry, the size it had when dropped). The match is on kind and name. A null inventory leaves every row in.
    /// A filter or an exact name does not call this, so a retired object stays reachable by name.
    /// </summary>
    public static IEnumerable<StoreMetricRow> WithoutDropped(IEnumerable<StoreMetricRow> rows, InventoryReconciliation? inventory)
    {
        if (rows is null)
        {
            throw new ArgumentNullException(nameof(rows));
        }

        if (inventory is null || inventory.DroppedObjects.Count == 0)
        {
            return rows;
        }

        var dropped = inventory.DroppedObjects.Select(d => (d.ObjectKind, d.ObjectName)).ToHashSet();
        return rows.Where(r => !dropped.Contains((r.ObjectKind, r.ObjectName)));
    }

    /// <summary>
    /// The one order every object list uses (#3903): byte-bearing objects largest first, then background jobs, those whose failure count grew in the window first and then the closest to their own cadence.
    /// A failing job leads because the Store Job Over Cadence alert never judges it (<see cref="TimescaleSupport.JobCadenceReadSql"/> reads successful runs only). Ties break on last run, kind and name. Pure.
    /// </summary>
    public static List<StoreMetricRow> OrderForList(
        IEnumerable<StoreMetricRow> rows, IReadOnlyDictionary<(string Kind, string Name), WindowDelta> deltas)
    {
        return rows
            .OrderBy(r => IsByteBearing(r.ObjectKind) ? 0 : 1)
            .ThenByDescending(r => r.TotalBytes ?? long.MinValue)
            .ThenByDescending(r => Delta(deltas, r)?.FailuresInWindow ?? 0)
            .ThenByDescending(r => CadencePercent(r.LastRunDurationMs, r.ScheduleIntervalMs) ?? double.MinValue)
            .ThenByDescending(r => r.LastRunDurationMs ?? long.MinValue)
            .ThenBy(r => r.ObjectKind, StringComparer.Ordinal)
            .ThenBy(r => r.ObjectName, StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>The byte-bearing rows that have a growth figure, largest growth first (#3903). A shrinking
    /// object ranks by its negative delta, so it trails rather than vanishing. Pure.</summary>
    public static List<StoreMetricRow> OrderByGrowth(
        IEnumerable<StoreMetricRow> rows, IReadOnlyDictionary<(string Kind, string Name), WindowDelta> deltas)
    {
        return rows
            .Where(r => IsByteBearing(r.ObjectKind) && Delta(deltas, r)?.GrowthBytes is not null)
            .OrderByDescending(r => Delta(deltas, r)!.GrowthBytes)
            .ThenByDescending(r => r.TotalBytes ?? long.MinValue)
            .ThenBy(r => r.ObjectKind, StringComparer.Ordinal)
            .ThenBy(r => r.ObjectName, StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>One row's window delta, or null when its series has fewer than two points.</summary>
    public static WindowDelta? Delta(IReadOnlyDictionary<(string Kind, string Name), WindowDelta> deltas, StoreMetricRow row) =>
        deltas.TryGetValue((row.ObjectKind, row.ObjectName), out var delta) ? delta : null;

    /// <summary>One object's daily points, oldest first (#3903): the object view's series, matched on kind AND
    /// name for the reason <see cref="ComputeWindowDeltas"/> keys on both.</summary>
    public static List<StoreMetricDailyPoint> SeriesFor(IReadOnlyList<StoreMetricDailyPoint> daily, StoreMetricRow row)
    {
        if (daily is null)
        {
            throw new ArgumentNullException(nameof(daily));
        }

        return daily
            .Where(p => string.Equals(p.ObjectKind, row.ObjectKind, StringComparison.Ordinal)
                        && string.Equals(p.ObjectName, row.ObjectName, StringComparison.Ordinal))
            .OrderBy(p => p.Day)
            .ToList();
    }
}
