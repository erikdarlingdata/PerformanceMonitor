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
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The Fleet-wide NOC roll-up read (#1562) — the enriched per-server Overview CARD and the cross-server rollup
/// lifted out of the WPF-only <c>ViewerDataService.Overview.cs</c> / <c>.Fleet.cs</c> into a service-side reader
/// so the SAME reads power the web dashboard's <c>/api/fleet</c>, the <c>get_fleet_overview</c> MCP tool, and
/// (via the shared <see cref="ServerHealthClassifier"/> banding) the WPF viewer. STORED reads only, no live
/// monitored-server hit.
///
/// <para><b>Scale lens (the plan's R6).</b> The WPF Overview fans out N servers x ~8 per-server reads on every
/// refresh; that does not scale to a 500-server central store. Because Darling keys every row by
/// <c>server_id</c> in ONE Postgres database, this reader instead runs a BOUNDED set of cross-server reads
/// (one per-server newest-row probe per metric, driven from the registry in one statement; one
/// <c>GROUP BY server_id</c> windowed count per incident source; one cross-server collection-health aggregate)
/// — a fixed ~9 round-trips regardless of fleet size — then assembles the per-server cards in C#.</para>
///
/// <para><b>Every read is bounded by the fleet, never by the retention (#3895).</b> The newest-row reads were
/// <c>DISTINCT ON (server_id)</c> over the whole table, which reads, decompresses and sorts every retained row
/// to keep one per server; the windowed counts were bounded on the EVENT's timestamp, which no chunk is
/// partitioned on. Both grew with servers x retained days, and a 43-server store measured 12.3 s cold for one
/// overview. Now each newest-row read is a per-server <c>LATERAL ... LIMIT 1</c> (one index descent in the
/// live chunk for a server that is collecting) and each windowed count also carries
/// <see cref="EventWindowFloor"/> on the partition column. <c>FleetReadsAreBoundedByTheFleetTests</c> holds
/// every statement here to one of those two shapes.</para>
///
/// <para><b>Banding lives once.</b> Every band (per-metric severity, the card's overall band, collection
/// freshness, the fleet band + worst-first score) comes from <see cref="ServerHealthClassifier"/> in
/// PerformanceMonitor.Common — the SAME classifier the WPF cards use — so the thresholds are defined in exactly
/// one place. The fleet blocking / deadlock totals are the SUM of the per-server card counts (each already
/// applying Lite's per-server XE-preferred / DMV-fallback rule), so the totals reconcile with the cards by
/// construction; no separate totals query is needed.</para>
/// </summary>
internal static class DarlingFleetReader
{
    /// <summary>Shared serializer options for the fleet DTOs — snake_case field names come from the DTOs'
    /// <c>[JsonPropertyName]</c> attributes, enum bands serialize as their string names, and the output is
    /// COMPACT (#2350, matching the MCP tool convention). ONE options object so the web endpoint and the MCP
    /// tool serialize the identical shape.</summary>
    public static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = false,
        Converters = { new JsonStringEnumConverter() },
    };

    /* ─────────────────────────── cross-server SQL (public for dialect pinning) ─────────────────────────── */

    /// <summary>The enabled fleet — the servers the roll-up cards cover, from the registry the worker upserts on
    /// each first connect (the same source <c>DarlingServerResolver</c> resolves against, so every card is
    /// drillable via <c>/api/read/{tool}?server=</c>). <c>sql_engine_edition</c> is the raw probed
    /// SERVERPROPERTY('EngineEdition') the worker stamped on connect (5 = Azure SQL DB, 8 = Azure MI, box
    /// editions otherwise), the reliable per-server platform signal the composer's D4 auto-greying keys on;
    /// nullable when a server has not yet connected.
    ///
    /// <para><c>engine_kind</c> (V82, #2530) is the other engine axis, and the one the edition cannot carry:
    /// a PostgreSQL target has no <c>SERVERPROPERTY</c>, so it lands at edition 0 exactly like a SQL Server
    /// that has never connected. Riding on the SAME registry row costs no extra round-trip, which is what
    /// keeps this reader's bounded fan-out bounded.</para>
    ///
    /// <para>The <c>is_silenced</c> column (#2031) is the SQL mirror of the Viewer's
    /// <c>ViewerDataService.IsWholeServerSilence</c> predicate — an enabled, unexpired mute rule scoped to the
    /// server (matched on the store server id when the rule carries one, else — a legacy rule — case-insensitively on the
    /// same COALESCE(display, storage) name the card shows) with NO narrowing pattern on any other field and no external source (#5654: a rule limited to one source mutes only that source's alerts, so it is not a whole-server silence). The
    /// column is read-only; the fleet page's Silence / Unsilence button writes the rule it reads back. It exists so a dataless-quiet server and a silenced one stop looking
    /// identical on the fleet cards and to <c>get_fleet_overview</c>.</para> $ none.</summary>
    public static readonly string FleetServersSql = $@"
SELECT s.server_id, COALESCE(s.display_name, s.server_name) AS display_name, s.server_name, s.sql_engine_edition, s.engine_kind,
       EXISTS
       (
           SELECT 1
           FROM config_mute_rules m
           WHERE (m.server_id = s.server_id OR (m.server_id IS NULL AND lower(m.server_name) = lower(COALESCE(s.display_name, s.server_name))))
           AND   m.enabled
           AND   (m.expires_at_utc IS NULL OR m.expires_at_utc > (CURRENT_TIMESTAMP AT TIME ZONE 'UTC'))
           AND   (m.starts_at_utc IS NULL OR m.starts_at_utc <= (CURRENT_TIMESTAMP AT TIME ZONE 'UTC'))
           AND   {MuteRuleRecurrenceSql.InWindow()}
           AND   m.metric_name IS NULL
           AND   m.external_source IS NULL
           AND   m.database_pattern IS NULL
           AND   m.query_text_pattern IS NULL
           AND   m.wait_type_pattern IS NULL
           AND   m.job_name_pattern IS NULL
           AND   m.client_app_pattern IS NULL
       ) AS is_silenced,
       {ConnectDownSinceSql.Healed} AS connect_down_since, s.last_connect_error,
       EXISTS (SELECT 1 FROM config_monitored_servers AS c WHERE c.server_id = s.server_id AND c.azure_resource_id IS NOT NULL) AS has_azure_resource_id
FROM servers s
WHERE s.is_enabled
ORDER BY s.server_name";

    /// <summary>Every (server, tag) assignment — one row per tag a server carries — for the fleet cards'
    /// read-only tag pills (#2020). Ordered by the tag's sort order then name so a card's pills are stable;
    /// <c>colour</c> is the stored <c>#RRGGBB</c> or NULL (an uncoloured tag renders as a neutral pill, the same
    /// as the desktop apps — no palette is resolved here). Bare table names resolve through the store's
    /// search_path to <c>config.server_tag_map</c> / <c>config.server_tags</c>. $ none.</summary>
    public const string FleetTagsSql = @"
SELECT m.server_id, t.id, t.name, t.colour
FROM server_tag_map m
JOIN server_tags t ON t.id = m.tag_id
ORDER BY m.server_id, t.sort_order, lower(t.name)";

    /// <summary>The full tag forest — every tag with its parent and colour — for the web fleet's read-only
    /// tree/group rendering (#2020). Ordered by sort order then name so siblings render stably. Separate from the
    /// per-server <see cref="FleetTagsSql"/> because the tree needs the WHOLE hierarchy: an organisational parent
    /// tag with no directly-assigned servers must still nest its children correctly, exactly as the desktop
    /// FleetView does (it is handed the whole tag list). $ none.</summary>
    public const string FleetTagForestSql = @"
SELECT id, name, parent_id, sort_order, colour
FROM server_tags
ORDER BY sort_order, lower(name)";

    /// <summary>The driver predicate of the four newest-row reads over SQL Server-only collector tables
    /// (<see cref="FleetCpuSql"/>, <see cref="FleetMemorySql"/>, <see cref="FleetMemoryPressureSql"/>,
    /// <see cref="FleetThreadsSql"/>): every registry row EXCEPT the ones the registry positively says are
    /// PostgreSQL (#3895).
    ///
    /// <para><b>Why exclude anyone.</b> A per-server probe for a server with no row in the table has to walk
    /// every retained chunk before it can say so, and on an uncompressed chunk the planner may take that walk
    /// through the time index, filtering the whole chunk to find nothing: on DARLING01 the two PostgreSQL
    /// targets were 16 of the 17 ms the memory probe cost. A PostgreSQL target never has a row here — its CPU
    /// is <see cref="FleetPgCpuSql"/>'s, and it has no ring buffer, grant semaphores or schedulers to collect —
    /// so skipping it changes no card, and a store monitoring a few SQL Servers beside fifty PostgreSQL
    /// clusters does not pay fifty walks per metric.</para>
    ///
    /// <para><b>Only on a positive claim.</b> A NULL kind (never stamped) and an unrecognised one are probed,
    /// the direction that cannot lose a SQL Server's reading. Normalised the way
    /// <see cref="MonitoredEngineKind.IsPostgres"/> normalises — trim, then lowercase — so the SQL and the C#
    /// give the same answer about the same row.</para></summary>
    internal const string SqlServerCollectedTargetSql =
        "(s.engine_kind IS NULL OR lower(btrim(s.engine_kind)) NOT IN ('"
        + MonitoredEngineKind.Postgres + "', '" + MonitoredEngineKind.AuroraPostgres + "', '" + MonitoredEngineKind.AzurePostgres + "'))";

    /// <summary>Latest SQL + other-process CPU per server (newest ring-buffer sample). $ none.
    ///
    /// <para>The <c>collection_time</c> key, matching <see cref="FleetMemorySql"/> below, is here for the
    /// FRAME as well as for the cost. <c>sample_time</c> is the monitored server's local wall clock, so
    /// leading on it invites the bound that looks like the obvious optimisation and returns zero rows for
    /// every server behind the store. Ordering carries no clock frame; see <c>DarlingWorker.LatestCpuSql</c>
    /// for the full reasoning and <c>LatestCpuReadShapeSqlTests</c> for the guard.</para>
    ///
    /// <para><b>One probe per server, not one sort of the table</b> (#3895). This was <c>DISTINCT ON
    /// (server_id)</c> over the whole view, which has no per-server <c>LIMIT</c> and so reads, decompresses and
    /// sorts every retained row whatever the time key is: 260,291 rows, 26 MB and 188 ms (plus 63 ms of
    /// planning) on DARLING01's nine servers, 1.2 s on a 43-server, thirty-day rig. Driven from the registry,
    /// each server gets its own <c>LIMIT 1</c>, so TimescaleDB's ordered ChunkAppend walks that server's
    /// chunks newest-first and stops at the first row: 28 buffers and 0.6 ms on DARLING01, 3 ms at 43
    /// servers, and no longer a function of how many days are retained. The rows are identical: the registry
    /// is where the cards come from, and <see cref="SqlServerCollectedTargetSql"/> skips only servers that
    /// never write this table.</para>
    ///
    /// <para><b>The probe is bounded on <c>collection_time</c>, and only on it</b> (#7196). $1 is now (naive UTC)
    /// and $2 the freshness floor in minutes (<c>DarlingPgCpuUtilizationReader.Freshness</c>, the bound
    /// <see cref="FleetPgCpuSql"/> uses). The cutoff is now minus the larger of that floor and twice the server's own
    /// <c>cpu_utilization</c> interval (<see cref="CpuReadingFreshnessSql"/>), so a collector scheduled every 30
    /// minutes is not read as stopped between samples. Freshness of the card is per SERVER (any collector), not per metric, so a server whose
    /// <c>cpu_utilization</c> collector was switched off or keeps failing stayed Online and kept showing and
    /// banding its last CPU from days ago as current. A server with no row inside the bound falls out of this
    /// read, so its card reads <see cref="FleetCpuSource.NotCollected"/> and bands Unknown. The bound is on
    /// <c>collection_time</c> because that is the store's own clock; <c>sample_time</c> stays unbounded, since it
    /// is the monitored server's local wall clock.</para>
    /// </summary>
    public static readonly string FleetCpuSql = $@"
SELECT
    s.server_id,
    latest.sqlserver_cpu_utilization,
    latest.other_process_cpu_utilization
FROM servers AS s
CROSS JOIN LATERAL
(
    SELECT
        sqlserver_cpu_utilization,
        other_process_cpu_utilization
    FROM v_cpu_utilization_stats
    WHERE server_id = s.server_id
    AND   collection_time >= {CpuReadingFreshnessSql.Cutoff("s.server_id", "$1", "$2")}
    ORDER BY collection_time DESC, sample_time DESC
    LIMIT 1
) AS latest
WHERE s.is_enabled
AND   {SqlServerCollectedTargetSql}";

    /// <summary>Latest instance CPU per PostgreSQL/Aurora target — the newest Performance Insights sample
    /// per server, within the freshness bound. $1 the freshness cutoff (naive UTC).
    ///
    /// <para><b>Why a second CPU read rather than a wider first one</b> (#3267). <see cref="FleetCpuSql"/>
    /// reads <c>v_cpu_utilization_stats</c>, which the SQL Server ring-buffer collector writes and a
    /// PostgreSQL target never has a row in; instance CPU for those targets lands in
    /// <c>collect.pg_cpu_utilization</c> from the AWS API (#2719), a different table with different
    /// columns. Nothing joins them and nothing should — the two carry different detail (see
    /// <see cref="FleetCpuSource"/>) and the SQL Server path is deliberately untouched.</para>
    ///
    /// <para><b>Both predicates are load-bearing, and they are not the same predicate.</b>
    /// <c>collection_time</c> is the hypertable's partition dimension, so it is the one that lets
    /// TimescaleDB chunk-exclude — the same reasoning as <see cref="FleetLastCollectionSql"/>, and the
    /// mistake to avoid is a bare <c>DISTINCT ON</c> that reads this table's whole retained history on
    /// every fleet call. <c>sample_time</c> is what the reading is ABOUT, and it is the honest freshness
    /// test: a cycle backfills up to <c>RdsCpuIngestor.LookbackWindow</c> of points under one
    /// <c>collection_time</c>, so a row inside the collection bound can still carry a sample older than
    /// it. Unlike the SQL Server arm, comparing <c>sample_time</c> to a store-derived instant is
    /// frame-correct here: Performance Insights stamps its data points in UTC and the ingestor stores them
    /// naive-UTC unchanged, where the ring buffer's <c>sample_time</c> is the monitored server's LOCAL wall
    /// clock (see <c>LatestCpuReadShapeSqlTests</c> for what a bound on that one costs).</para>
    ///
    /// <para><b>Falling out of this read is the correct answer, unlike
    /// <see cref="FleetLastCollectionSql"/>'s 48 hours.</b> That read's value is "when did we last see this
    /// server", so a long-dark server that falls out of it must still read Offline rather than never
    /// collected (#3935, <see cref="ClassifyWindowedFreshness"/>). A CPU LEVEL is the opposite: a
    /// four-hour-old reading is not this server's CPU now, and the card says so by carrying
    /// null and banding Unknown. The bound is <c>DarlingPgCpuUtilizationReader.Freshness</c> — three times
    /// the collector's own 5-minute cadence, so two missed cycles are tolerated — and it is that constant
    /// rather than a new number so the card and the High CPU alert agree on what "current" means.</para>
    ///
    /// <para><c>cpu_percent IS NOT NULL</c> because Performance Insights returns a data point with a null
    /// value for a period it has no sample for, and the ingestor stores it; the newest row is not
    /// necessarily the newest MEASUREMENT.</para>
    ///
    /// <para><b>The capacity columns come off the SAME row, and are deliberately not filtered on</b>
    /// (#3281). <c>acu_utilization_percent</c> is what the CPU band actually reads, so a second
    /// <c>IS NOT NULL</c> on it would silently drop a whole card's CPU reading in order to find an older
    /// row that happened to have a capacity sample — trading a current measurement for a stale one. A NULL
    /// capacity on the newest CPU row is the honest answer and bands Unknown.</para></summary>
    public const string FleetPgCpuSql = @"
SELECT DISTINCT ON (server_id)
    server_id,
    cpu_percent,
    acu_utilization_percent,
    max_configured_acu,
    " + DarlingPgCpuUtilizationReader.HasCapacityHistoryColumn + @"
FROM pg_cpu_utilization c
WHERE collection_time >= $1
AND   sample_time >= $1
AND   cpu_percent IS NOT NULL
ORDER BY server_id, collection_time DESC, sample_time DESC";

    /// <summary>Latest host CPU and memory per self-hosted PostgreSQL target, from <c>pg_host_stats</c> (#12100): the newest row
    /// within the freshness bound that carries a CPU reading. $1 the freshness cutoff (naive UTC). A server with a Performance Insights
    /// row is read from <see cref="FleetPgCpuSql"/> and this row is ignored for it.</summary>
    public const string FleetPgHostSql = @"
SELECT DISTINCT ON (server_id)
    server_id,
    cpu_busy_percent,
    memory_total_bytes
FROM pg_host_stats
WHERE collection_time >= $1
AND   cpu_busy_percent IS NOT NULL
ORDER BY server_id, collection_time DESC";

    /// <summary>Latest total server memory + buffer pool (MB) per server. $ none. The per-server probe
    /// <see cref="FleetCpuSql"/> describes (#3895): 48.5 ms plus 42.4 ms of planning on DARLING01 as a
    /// <c>DISTINCT ON</c> over every retained row, one index descent per collecting server now.</summary>
    public const string FleetMemorySql = $@"
SELECT
    s.server_id,
    latest.total_server_memory_mb,
    latest.buffer_pool_mb
FROM servers AS s
CROSS JOIN LATERAL
(
    SELECT
        CAST(total_server_memory_mb AS double precision) AS total_server_memory_mb,
        CAST(buffer_pool_mb AS double precision) AS buffer_pool_mb
    FROM v_memory_stats
    WHERE server_id = s.server_id
    ORDER BY collection_time DESC
    LIMIT 1
) AS latest
WHERE s.is_enabled
AND   {SqlServerCollectedTargetSql}";

    /// <summary>Latest resource-semaphore pressure per server — grant waiters / timeout + forced-grant deltas /
    /// granted MB, summed across every pool at each server's newest grant-snapshot instant. $ none.
    ///
    /// <para><b>Two probes per server, both bounded</b> (#3895): the newest instant, by the same per-server
    /// <c>LIMIT 1</c> <see cref="FleetCpuSql"/> uses (it needs only the key, so it is an index-only descent),
    /// then the pools AT that instant by equality, which TimescaleDB excludes to the one chunk holding it at
    /// run time. This was a <c>MAX(collection_time)</c> over every retained row joined back to the same
    /// table: 9,537 buffers and 256.6 ms on DARLING01, where the two probes take 44 buffers and 2.3 ms. The
    /// price is planning, because each probe plans the table's chunk list: 15.9 ms against the join's 8.0 ms
    /// warm. A server with no grant snapshot at all has no instant and so no row, exactly as the join had
    /// none.</para></summary>
    public const string FleetMemoryPressureSql = $@"
SELECT
    s.server_id,
    pressure.waiter_count,
    pressure.timeout_error_count,
    pressure.forced_grant_count,
    pressure.granted_memory_mb
FROM servers AS s
CROSS JOIN LATERAL
(
    SELECT collection_time
    FROM v_memory_grant_stats
    WHERE server_id = s.server_id
    ORDER BY collection_time DESC
    LIMIT 1
) AS latest
CROSS JOIN LATERAL
(
    SELECT
        CAST(COALESCE(SUM(m.waiter_count), 0) AS bigint) AS waiter_count,
        CAST(COALESCE(SUM(m.timeout_error_count_delta), 0) AS bigint) AS timeout_error_count,
        CAST(COALESCE(SUM(m.forced_grant_count_delta), 0) AS bigint) AS forced_grant_count,
        CAST(COALESCE(SUM(m.granted_memory_mb), 0) AS double precision) AS granted_memory_mb
    FROM v_memory_grant_stats AS m
    WHERE m.server_id = s.server_id
    AND   m.collection_time = latest.collection_time
    AND   COALESCE(m.resource_semaphore_id, 0) = 0 /* #7676: regular semaphore only, as before id 1 was collected */
) AS pressure
WHERE s.is_enabled
AND   {SqlServerCollectedTargetSql}";

    /// <summary>Latest worker-thread pressure per server (newest cpu_scheduler_stats snapshot). $ none. The
    /// per-server probe <see cref="FleetCpuSql"/> describes (#3895): 37.6 ms plus 46.0 ms of planning on
    /// DARLING01 as a <c>DISTINCT ON</c> over every retained row.
    ///
    /// <para>#5710: the newest <c>collection_time</c> is found first, then ALL of its rows are combined into one
    /// (<see cref="CpuSchedulerCollectionSql"/>): a collection written before the collector fix can be split across
    /// several rows that each cover some of the schedulers, so the workers and runnable tasks are their SUM. This
    /// replaces the #3936 <c>collection_id DESC</c> tiebreak.</para></summary>
    public static readonly string FleetThreadsSql = $@"
SELECT
    s.server_id,
    latest.max_workers_count,
    latest.total_current_workers_count,
    latest.total_runnable_tasks_count,
    latest.total_work_queue_count
FROM servers AS s
CROSS JOIN LATERAL
(
    SELECT
        max_workers_count,
        total_current_workers_count,
        total_runnable_tasks_count,
        total_work_queue_count
    FROM
    (
        {CpuSchedulerCollectionSql.PerCollection("v_cpu_scheduler_stats", "server_id = s.server_id", newestOnly: true)}
    ) AS combined
    LIMIT 1 /*the combine is already one row; the LIMIT is the probe's stated bound (#3895)*/
) AS latest
WHERE s.is_enabled
AND   {SqlServerCollectedTargetSql}";

    /// <summary>Blocking in the window per server, on the blocking alerts' own measures (#7028). One row per server with
    /// any blocking: <c>band_count</c> and <c>band_max_wait</c> are the WAITS (#5644) of the source chosen in each hour of
    /// the window (the XE blocked-process waits when the hour has any, else the DMV snapshot waits, as the alerts choose
    /// for their rolling hour) summed over the hours, and the longest of them; <c>peak_snapshot_wait_ms</c> is the
    /// <c>Blocking Wait Time</c> alert's measure, the largest total blocked wait of one DMV snapshot, after the alert's
    /// persistence gate, read from the DMV snapshots whatever the count chose (null when the window holds none). $1 window
    /// start, $2 window end, $3 the <see cref="EventWindowFloor"/> for $1 (all naive UTC). This is the general statement:
    /// hours are bucketed with <c>date_bin</c> from $2, so the newest hour is the alerts' rolling hour.
    ///
    /// <para>$3 is the partition-column bound the event window cannot supply (#3895): without it both scans
    /// open every retained chunk to count the last hour. It cannot drop a row the window wants —
    /// <see cref="EventWindowFloor"/> says why.</para></summary>
    public static readonly string FleetBlockingSql = BuildFleetBlockingSql(singleBucket: false, serverWhere: "", xeWhere: "", serverIdSql: null);

    /// <summary>The same statement for a window of one hour or less (#7028): one bucket, the alerts' rolling hour itself,
    /// so it skips the bucketing. Same parameters and columns as <see cref="FleetBlockingSql"/>.</summary>
    public static readonly string FleetBlockingOneHourSql = BuildFleetBlockingSql(singleBucket: true, serverWhere: "", xeWhere: "", serverIdSql: null);

    /// <summary>The statement <see cref="ReadBlockingAsync"/> runs for a window of this length.</summary>
    internal static string FleetBlockingSqlFor(TimeSpan window) =>
        window <= TimeSpan.FromHours(1) ? FleetBlockingOneHourSql : FleetBlockingSql;

    /// <summary>An Azure SQL Database master target's statement: the same columns for ONE server ($4), with the
    /// blocked-process reports of the databases monitored as their own targets ($5, a text array) skipped (a NULL
    /// database still counts). The DMV side is not database-scoped, as before. $3 is the event-window floor.</summary>
    internal static string AzureMasterBlockingBandSql(bool singleBucket) => BuildFleetBlockingSql(
        singleBucket,
        serverWhere: "\n    AND   server_id = $4",
        xeWhere: "\n    AND   (database_name IS NULL OR NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($5::text[]) x)))",
        serverIdSql: "$4");

    /* #5644 W1: the counts are WAITS, not report rows: SQL Server writes a report for a still-blocked session every
       threshold seconds, so one one-minute wait was about eleven tile counts. BlockingWaits.WaitsCteSql is the one
       definition the alert engine and the analysis fact share. The DMV side applies the same rule to its snapshot rows
       (a wait seen in several snapshots is one wait).

       #7028: the band reads these waits too (it read report rows, #5644 review), so the tier numbers mean what
       blocking.count_threshold means. A window longer than one hour is chosen hour by hour
       (BlockingWaits.HourlyChosenWaitsSql), so an hour that paged on DMV waits alone counts in its window even when
       another hour holds blocked-process reports. The count is the sum of the chosen waits and the band divides it by
       the window hours (the average, not the worst hour: a day with one paging hour in 24 is 1/24 of that hour's rate).

       #6705: both reads leave a parallel query waiting on itself out (BlockingWaits.NotSelfWaitSql).

       The snapshot arm: DailySummarySql.BlockingSnapshotGateSql (BlockingWaits.GatedSnapshotWaitSql) sums each DMV
       snapshot (the Blocking Wait Time alert's expression) and applies the alert's persistence gate with the alert's
       own constants, on each server's own dmv_blocking_snapshot cadence. It reads the snapshots from before the window
       start, so a streak that began before the window counts, and keeps the ones inside it. */
    private static string BuildFleetBlockingSql(bool singleBucket, string serverWhere, string xeWhere, string? serverIdSql) => @"
WITH xe_reports AS (
    SELECT server_id, blocked_spid, blocking_spid, event_time, wait_time_ms
    FROM v_blocked_process_reports
    WHERE event_time > $1
    AND   event_time <= $2
    AND   collection_time >= $3
    AND   " + BlockingWaits.NotSelfWaitSql + serverWhere + xeWhere + @"
),
dmv_src AS (
    /* #7028: ONE scan of the snapshots, shared by the wait count and the snapshot gate. Reading them once for each took
       the statement to 1.7 times the buffers of the statement before the gate. */
    SELECT server_id, blocked_spid, blocking_spid, event_time, collection_time, wait_time_ms
    FROM v_dmv_blocking_snapshots
    WHERE collection_time >= $3" + serverWhere + @"
),
dmv_reports AS (
    SELECT server_id, blocked_spid, blocking_spid, event_time, collection_time, wait_time_ms
    FROM dmv_src
    WHERE event_time > $1
    AND   event_time <= $2
    AND   " + BlockingWaits.NotSelfWaitSql + @"
)," + BlockingWaits.WaitsCteSql(
        BlockingWaits.SqlDialect.Postgres, "xe_waits",
        "SELECT * FROM xe_reports", new[] { "server_id" }) + "," + BlockingWaits.WaitsCteSql(
        BlockingWaits.SqlDialect.Postgres, "dmv_waits",
        "SELECT * FROM dmv_reports", new[] { "server_id" }) + "," + BlockingWaits.HourlyChosenWaitsSql(
        "chosen", "xe_waits", "dmv_waits", "$2", singleBucket, new[] { "server_id" }) + ","
        + DailySummarySql.BlockingSnapshotGateSql("snapshot_gated", "$1", "$2", true, serverIdSql, "$3", "dmv_src") + @",
band AS (
    SELECT server_id, COUNT(*) AS band_count, MAX(wait_time_ms) AS band_max_wait
    FROM chosen
    GROUP BY server_id
)
SELECT
    COALESCE(b.server_id, g.server_id) AS server_id,
    COALESCE(b.band_count, 0) AS band_count,
    COALESCE(b.band_max_wait, 0) AS band_max_wait,
    g.peak_snapshot_wait_ms
FROM band AS b
FULL OUTER JOIN snapshot_gated AS g ON b.server_id = g.server_id";

    /// <summary>Deadlocks in the window per server — count and newest deadlock instant (for each card's
    /// "last seen" detail). $1 window start, $2 window end, $3 the <see cref="EventWindowFloor"/> for $1 (all
    /// naive UTC) — the partition-column bound <see cref="FleetBlockingSql"/> carries, for its reason (#3895):
    /// 131 ms over every retained chunk on DARLING01 without it.
    ///
    /// <para><b>This view is the SQL Server extended-event capture and nothing else</b> (#3017).
    /// <c>v_deadlocks</c> is <c>SELECT * FROM deadlocks</c>, and <c>deadlocks</c> is written by exactly one
    /// collector — <c>DeadlocksCollector</c>, whose <c>TargetTable</c> it is. A PostgreSQL target's deadlocks
    /// never reach it, so this count is structurally zero for a PostgreSQL server no matter how many
    /// deadlocks its clusters have; <see cref="FleetPgDeadlockSql"/> is that engine's read (#3539), and
    /// <see cref="BuildCard"/> takes one or the other by engine. Zero is also what a genuinely quiet SQL
    /// Server reports, which is why the total ships with <see cref="FleetDeadlockCoverage"/> beside it: the
    /// reading that needs no action and the reading whose collector is silent are otherwise the same
    /// character.</para></summary>
    public const string FleetDeadlockSql = @"
SELECT server_id, COUNT(*) AS cnt, MAX(deadlock_time) AS last_seen
FROM v_deadlocks
WHERE deadlock_time > $1
AND   deadlock_time <= $2
AND   collection_time >= $3
GROUP BY server_id";

    /// <summary>Deadlocks in the window per PostgreSQL server (#3539) — the same two columns as
    /// <see cref="FleetDeadlockSql"/>, from the engine's own counter rather than a captured graph. $1 window
    /// start, $2 window end (both naive UTC).
    ///
    /// <para><b>A counter DIFFERENCE, never a sum of the column.</b> <c>pg_database_stats.deadlocks</c> is
    /// <c>pg_stat_database.deadlocks</c> stored raw: a lifetime counter per database, sampled every minute,
    /// so the same 122 sits in every one of a day's 1,440 rows and <c>SUM(deadlocks)</c> over a window is a
    /// number with no meaning (measured on one store: 8,006,912 across 50 servers with zero new deadlocks in
    /// the window). What happened IN the window is each consecutive pair's difference, taken per
    /// <c>(server_id, database_name)</c> series — the same <c>LAG</c> shape <c>DarlingPgDatabaseReader.PgDatabaseSql</c>
    /// uses for <c>get_pg_database_stats</c>, and the two must agree on a server or the fleet card would
    /// contradict the tool it sends a reader to.</para>
    ///
    /// <para><b>Clamped at zero across a reset.</b> <c>pg_stat_reset()</c> or a crash restart rewinds the
    /// counter, and a plain difference goes negative there; <c>GREATEST(…, 0)</c> drops that interval
    /// rather than subtracting a lifetime from the window. The interval's real deadlocks (those between the
    /// reset and the next sample) survive as the next difference. The tool reports how many intervals
    /// clamped; this card does not — a band is not the place for a reset count, and
    /// <c>get_pg_database_stats</c> is one call away.</para>
    ///
    /// <para><b>Summed across databases</b> because the card is per SERVER and the SQL Server count it
    /// sits beside is too: a deadlock graph names the databases involved, but <c>v_deadlocks</c> is counted
    /// per <c>server_id</c>, and the band's tiers were measured per server-hour (#3368). The NULL-named
    /// shared-relation row PostgreSQL emits is its own series under <c>PARTITION BY</c> (grouping
    /// semantics), so it differences correctly and is summed in.</para>
    ///
    /// <para><b><c>last_seen</c> is the sample that first showed the increase</b> — the deadlock happened
    /// somewhere in the preceding minute, which is the resolution a per-minute counter has. Bounded to the
    /// window like the count, where the SQL Server "last seen" is the newest graph in the window too; the
    /// unbounded "ever" the viewer's card shows for SQL Server has no cheap PostgreSQL twin (it would be a
    /// scan of the whole counter series for its last step), and "last within the window" is what the
    /// count-carrying chip actually renders.</para>
    ///
    /// <para><b><c>intervals</c> is how many differences were taken</b> — the count of consecutive-sample
    /// pairs across every series in the window — and it is what makes the count a MEASUREMENT. A difference
    /// needs two samples; a server with one row in the window, or none, has had no difference taken, and
    /// its <c>cnt</c> of zero is the arithmetic of an empty set, not an observation that nothing deadlocked.
    /// This is where the PostgreSQL arm parts from the SQL Server one on purpose: <c>COUNT(*)</c> over an
    /// event table with no events IS an observation (the collector looked and found none), where
    /// <c>LAG</c> over no samples is undefined. <see cref="BuildCard"/> bands only when this is positive,
    /// which is also what keeps #3539 A6 intact — an online PostgreSQL target nothing has collected from
    /// measures nothing and reads Warning, not "Healthy — 1 of 6 measured".</para>
    ///
    /// <para>Bounded on <c>collection_time</c>, the hypertable's partitioning column, so chunk exclusion
    /// keeps the read to the window's chunk(s): on the one-minute cadence the default hour is ~60 rows per
    /// database per server, and the fleet's whole hour is tens of thousands of rows behind the
    /// <c>(server_id, collection_time)</c> index — the same order as <see cref="FleetBlockingSql"/>'s
    /// two scans.</para>
    ///
    /// <para><b>Only the pairs that moved are ordered (#5526).</b> The read used to be one <c>LAG</c> window,
    /// <c>PARTITION BY server_id, database_name</c>, over every server's rows, so one sort and one window pass
    /// covered the whole fleet's window. On a store with 50 PostgreSQL targets that took 6.8 s for 7 days (168
    /// hours, the most <c>get_fleet_overview</c> and <c>/api/fleet</c> accept), most of it the sort and the window
    /// rather than I/O; this form took 0.68 to 0.77 s there, with 433 of 443 pairs flat. A
    /// <c>(server_id, database_name)</c> pair that never changes its counter inside a window needs no ordering:
    /// with every sample equal, every difference is 0. So <c>pairs</c> first takes ONE
    /// unordered aggregate over the window (rows, rows with a counter, min, max) and marks a pair <c>flat</c>
    /// when it has a counter in every row (<c>count(deadlocks) = count(*)</c>) and the counter never moves
    /// (<c>min = max</c>). A flat pair of <c>n</c> samples has <c>n - 1</c> differences, all 0, so it adds 0 to
    /// <c>cnt</c>, nothing to <c>last_seen</c> and <c>n - 1</c> to <c>intervals</c>, exactly what the ordered
    /// form gave it; that is arithmetic, not an estimate. Every other pair (any change, any NULL counter, a
    /// column that is NULL throughout, a reset) goes through the old ordered <c>LAG</c> unchanged. The
    /// <c>LATERAL</c> reads one server at a time (<c>server_id = s.server_id</c>, the hypertable's segmentby, so a
    /// compressed chunk is read through its segment index and no sort or window covers more than one server's
    /// rows) and keeps only that server's ordered pairs by name, the NULL-named shared-relation series by
    /// <c>IS NULL</c> because <c>= ANY</c> never matches NULL. A server with no ordered pair skips the read
    /// (the pair test is a one-time filter on the lateral), and still gets its row: <c>cnt</c> 0,
    /// <c>last_seen</c> NULL, <c>intervals</c> the flat pairs' sum. A server whose only row in the window is
    /// one sample still gets its row with <c>intervals</c> 0, and a server with no row in the window still does
    /// not appear. <c>FleetTotalsSql</c> in the viewer is the same shape, keeping only the total.</para></summary>
    public const string FleetPgDeadlockSql = @"
WITH pairs AS
(
    SELECT
        server_id,
        database_name,
        count(*) AS n,
        (count(deadlocks) = count(*) AND min(deadlocks) = max(deadlocks)) AS flat
    FROM pg_database_stats
    WHERE collection_time >= $1
    AND   collection_time <= $2
    GROUP BY server_id, database_name
),
window_servers AS
(
    SELECT
        server_id,
        CAST(coalesce(SUM(n - 1) FILTER (WHERE flat), 0) AS bigint) AS flat_intervals,
        array_agg(database_name) FILTER (WHERE NOT flat AND database_name IS NOT NULL) AS ordered_names,
        coalesce(bool_or(database_name IS NULL) FILTER (WHERE NOT flat), false) AS ordered_null_name
    FROM pairs
    GROUP BY server_id
)
SELECT
    s.server_id,
    d.cnt,
    d.last_seen,
    s.flat_intervals + d.intervals AS intervals
FROM window_servers AS s
CROSS JOIN LATERAL
(
    SELECT
        CAST(coalesce(SUM(GREATEST(sampled.raw_delta, 0)), 0) AS bigint) AS cnt,
        MAX(sampled.collection_time) FILTER (WHERE sampled.raw_delta > 0) AS last_seen,
        CAST(count(sampled.raw_delta) AS bigint) AS intervals
    FROM
    (
        SELECT
            collection_time,
            deadlocks - LAG(deadlocks) OVER (PARTITION BY database_name ORDER BY collection_time) AS raw_delta
        FROM pg_database_stats
        WHERE (cardinality(s.ordered_names) > 0 OR s.ordered_null_name)
        AND   server_id = s.server_id
        AND   collection_time >= $1
        AND   collection_time <= $2
        AND   (database_name = ANY (s.ordered_names) OR (s.ordered_null_name AND database_name IS NULL))
    ) AS sampled
) AS d";

    /// <summary>The deadlock health band's two tiers from the singleton settings row (#3368, V120).
    ///
    /// <para>Read through the same VIEWER-role pool every other fleet read uses, and no window parameter:
    /// this is the current configuration, not history. <c>config_alert_settings</c> is the store's one
    /// control-plane row, so the tiers sit beside every other operator-settable threshold rather than in a
    /// second settings table an operator would have to know to look in.</para></summary>
    public const string FleetDeadlockRateThresholdSql = @"
SELECT deadlock_warn_per_hour, deadlock_critical_per_hour
FROM config_alert_settings
WHERE id = 1";

    /// <summary>Newest collection time per server — drives each card's freshness status. $1 window start
    /// (<see cref="LastCollectionWindowStart"/>).
    /// Bounded (not a bare GROUP BY over the whole table) so TimescaleDB can chunk-exclude: this table only
    /// grows, and every collector run adds a row, so an unbounded MAX(collection_time) over ALL history was
    /// re-scanning the server's ENTIRE collection archive (millions of rows) on every fleet-overview call just
    /// to find a timestamp from the last few minutes — the exact "materialize a bound, don't scan the whole
    /// history" mistake fixed elsewhere today (pg_statement_stats #2691, pg_wait_stats #2695). The window is
    /// 48 hours, not the OfflineThreshold this feeds: a server genuinely offline for HOURS must still
    /// report its true last-seen time (age computed correctly, still bands Offline) rather than falling out of
    /// the result entirely and being treated as having no history at all.
    ///
    /// <para>Excludes <c>server_id = 0</c>, the fleet-maintenance run-record sentinel
    /// (<c>DarlingObservability.FleetServerId</c>) — the retention purge and the oversized-plan backlog sweep
    /// write their per-run records there because they are fleet-wide and have no one server to attribute a
    /// run to. It is not a real server, so it must not appear as a phantom group a key-iterating consumer
    /// could render as "server 0"; the Viewer's twin of this read
    /// (<c>ViewerDataService.ServerFreshnessSql</c>) already carries the same clause. The rollup happens to
    /// read this map only by <c>TryGetValue</c> on a registry id today, so the phantom is currently inert —
    /// which is exactly why the guard belongs in the SQL rather than in that reading habit.</para>
    ///
    /// <para><b>A bound is not a limit, and the 48 hours alone still read two days of the fleet's biggest
    /// table</b> (#3895). As a <c>GROUP BY</c> the window aggregated every collector run of every server in it
    /// — 490,940 rows and 103 MB on DARLING01's nine servers, for eleven timestamps — so it is now a
    /// per-server <c>LIMIT 1</c> driven from the enabled registry, an index-only descent per server (0.25 ms
    /// there; 160 ms to 1 ms on a 43-server rig). The window is KEPT, for the paragraph above, and the planner
    /// still excludes every chunk older than two days before it starts.</para>
    ///
    /// <para><b>Nothing in the window is not "never collected"</b> (#3935). A server dark for longer than the
    /// window reached the card as a null and read "Awaiting first collection", banded Warning, while the WPF
    /// viewer, whose per-server read has no window, called the same server Offline. Dropping the window would
    /// have fixed the word at a price paid on every call: on DARLING01's 19 chunks the probe with no window
    /// plans in 89–101 ms cold and 3.1–3.3 ms warm (8,937 and 273 planning buffers), against 9.8–13.1 ms and
    /// 0.6–0.8 ms here (894 and 43), and it grows with the 60-day retention. So the window stays and the row
    /// says what the window cannot: it is a LEFT JOIN, one row for EVERY enabled registry server, carrying
    /// the registry's <c>created_date</c> — the server's first successful connect, written once by the
    /// upsert — beside a newest collection that is null when the window holds none.
    /// <see cref="ClassifyWindowedFreshness"/> turns that pair into Offline or never-collected. A null the
    /// read positively reported is the only miss that can become Offline: a server absent from the result
    /// altogether (disabled between <see cref="FleetServersSql"/> and this read) keeps the no-claim reading,
    /// which is the lesson of the rotating false-Offlines this read's null fallback was written for.</para></summary>
    public const string FleetLastCollectionSql = $@"
SELECT
    s.server_id,
    latest.collection_time AS last_collection_time,
    s.created_date,
    {CollectionAttemptSql.Attempted} AS attempted
FROM servers AS s
LEFT JOIN LATERAL
(
    SELECT collection_time
    FROM v_collection_log
    WHERE server_id = s.server_id
    AND   collection_time >= $1
    AND   {CollectionRunSql.SuccessfulCollectorRun}
    ORDER BY collection_time DESC
    LIMIT 1
) AS latest ON TRUE
WHERE s.is_enabled
AND   s.server_id <> 0";

    /// <summary>W1b: the real last collection of the servers <see cref="FleetLastCollectionSql"/> found nothing for, so an
    /// offline card shows how long it has been dark instead of "more than 2 days". $1 the server ids (those the window held
    /// none for), $2 the window start. The shape of the Viewer's <c>ServerFreshnessSql</c> (a per-server LATERAL ...
    /// ORDER BY collection_time DESC LIMIT 1, an index descent on (server_id, collection_time)), bounded ABOVE by the window
    /// start because everything newer is already known to be empty, which also lets TimescaleDB leave the newest chunks out.</summary>
    public const string FleetOlderCollectionSql = $@"
SELECT
    s.server_id,
    latest.collection_time
FROM servers AS s
CROSS JOIN LATERAL
(
    SELECT collection_time
    FROM v_collection_log
    WHERE server_id = s.server_id
    AND   collection_time < $2
    AND   {CollectionRunSql.SuccessfulCollectorRun}
    ORDER BY collection_time DESC
    LIMIT 1
) AS latest
WHERE s.server_id = ANY($1)
AND   s.server_id <> 0";

    /// <summary>How far back <see cref="FleetLastCollectionSql"/> looks for a server's newest collection: two
    /// days, deliberately far wider than <see cref="ServerHealthThresholds.OfflineThreshold"/> (the statement
    /// says why).</summary>
    internal static readonly TimeSpan LastCollectionWindow = TimeSpan.FromHours(48);

    /// <summary>The instant <see cref="FleetLastCollectionSql"/>'s $1 is bound to for a roll-up at
    /// <paramref name="now"/>, as naive UTC. ONE derivation for the bind and for
    /// <see cref="ClassifyWindowedFreshness"/>, so the window the read searched and the window the card reasons
    /// about cannot drift apart.</summary>
    internal static DateTime LastCollectionWindowStart(DateTime now) =>
        DateTime.SpecifyKind(now - LastCollectionWindow, DateTimeKind.Unspecified);

    /// <summary>
    /// A card's collection freshness from <see cref="FleetLastCollectionSql"/>'s row (#3935): the shared
    /// registration rule (<see cref="ServerHealthClassifier"/>'s <c>ClassifyFreshness</c> overload, #3967) with
    /// this read's window as what it could see. A newest collection inside the window bands on the ladder; with
    /// none, a server first connected BEFORE the window reads Offline and one first connected inside it reads
    /// awaiting its first collection, which is exact because the worker collects only after connecting (on
    /// DARLING01 every one of the 17 registry rows has its first retained collection after its
    /// <c>created_date</c>).
    ///
    /// <para><b>The window, not the retention, is what this read could see.</b> So a server that connected more
    /// than two days ago and has never written a SUCCESS row reads Offline here, while the viewer and
    /// <c>list_servers</c>, whose reads have no window, still read it as awaiting its first collection until the
    /// retention horizon passes its registration (#8464 names the case: a login that connects but whose every
    /// collector fails). A server dark past the retention reads Offline on every surface.</para>
    ///
    /// <para><b>A null registration keeps the ladder's reading.</b> The service writes <c>created_date</c> on
    /// every registry insert; a row without one was inserted by hand. The same holds for a server the read did
    /// not report at all, which the caller passes as two nulls.</para>
    /// </summary>
    /// <param name="lastCollection">The newest collection inside the window, or null when the window holds
    /// none.</param>
    /// <param name="registeredAt">The registry's <c>created_date</c> from the same row, or null.</param>
    /// <param name="now">The roll-up's reference instant, the one the window was cut from.</param>
    internal static ServerFreshness ClassifyWindowedFreshness(
        DateTime? lastCollection, DateTime? registeredAt, DateTime now, DateTime? connectDownSince = null, bool attempted = false) =>
        ServerHealthClassifier.ClassifyFreshness(lastCollection, registeredAt, LastCollectionWindowStart(now), now, connectDownSince, attempted);

    /// <summary>Cross-server per-collector 7-day health aggregate — one row per (server, collector) pair carrying
    /// the columns the shared <c>CollectorHealth.HealthStatus</c> banding needs, so the caller counts each
    /// server's FAILING collectors exactly as the per-server Collection Health tab does. $1 window start (the
    /// trailing 7 days, naive UTC). <c>last_run_time</c> (any status, not just success) feeds the STOPPED band
    /// — a collector that has gone dark entirely (its AppliesTo gate flipped off, say) must not read as
    /// FAILING just because its last SUCCESS is old; a collector still being invoked and erroring every cycle
    /// has a recent last_run_time and correctly stays FAILING.
    ///
    /// <para>Excludes the <c>server_id = 0</c> fleet-maintenance sentinel for the reason
    /// <see cref="FleetLastCollectionSql"/> gives, and one further one that is specific to this read: the
    /// rows there are NOT collector runs, so banding them through <c>CollectorHealth.HealthStatus</c> would
    /// apply a staleness ladder built for a per-server cadence to a fleet-wide maintenance pass that has
    /// none.</para>
    ///
    /// <para>The statement itself, its two-level form and the reasons for each aggregate (#8570) are
    /// <see cref="CollectionHealthRollupSupport.FleetCollectionHealthRawSql"/>, which the viewer's
    /// <c>FleetCollectionHealthByServerSql</c> shares.</para></summary>
    public const string FleetCollectionHealthSql = CollectionHealthRollupSupport.FleetCollectionHealthRawSql;

    /* ─────────── #3893 arm 2: the same read, composed from the hourly aggregate + a raw head slice ───────────
       Moved to CollectionHealthRollupSupport in Storage (#4226) so the viewer's ViewerDataService reads the
       SAME guard and composer instead of carrying its own raw-only fleet scan. The members below are thin
       wrappers — same names, same values, same behavior — so this file's own pins (FreshStoreWatermarkTests,
       CollectionHealthAggregateTests, FleetCollectionHealthMemoTests) needed no rewrite beyond the one
       source-text scan for the guard's catch clause, which moved to Storage with the method it guards. */

    /// <summary>See <see cref="CollectionHealthRollupSupport.RollupProbeSql"/>.</summary>
    internal const string CollectionHealthRollupProbeSql = CollectionHealthRollupSupport.RollupProbeSql;

    /// <summary>See <see cref="CollectionHealthRollupSupport.MaterializedWatermarkFloor"/>.</summary>
    internal static readonly DateTime MaterializedWatermarkFloor = CollectionHealthRollupSupport.MaterializedWatermarkFloor;

    /// <summary>See <see cref="CollectionHealthRollupSupport.WatermarkSql"/>.</summary>
    internal const string CollectionHealthWatermarkSql = CollectionHealthRollupSupport.WatermarkSql;

    /// <summary>See <see cref="CollectionHealthRollupSupport.MissingHoursSql"/>.</summary>
    internal const string CollectionHealthMissingHoursSql = CollectionHealthRollupSupport.MissingHoursSql;

    /// <summary>The raw read restricted to the partial head hour [$1, $2): <see cref="FleetCollectionHealthSql"/>
    /// itself with one predicate inserted (<see cref="CollectionHealthRollupSupport.InsertHeadBound"/>), DERIVED
    /// rather than restated, so the head slice can never drift from the raw read's eleven aggregates (a pin
    /// holds the insertion to exactly one place).</summary>
    internal static readonly string FleetCollectionHealthHeadSliceSql =
        CollectionHealthRollupSupport.InsertHeadBound(FleetCollectionHealthSql);

    /// <summary>
    /// <see cref="FleetCollectionHealthSql"/>'s result, served from <c>collect.collection_health_hourly</c>
    /// (<see cref="CollectionHealthRollupSupport.ComposeFleetSql(string)"/>): every WHOLE hour bucket from $2
    /// (the first hour boundary at or after the window start $1) UNION ALL the raw head slice [$1, $2),
    /// re-aggregated per (server, collector). Same fourteen ordinals, same names, same types (the SUMs cast
    /// back to bigint), so the reader below cannot tell which statement it ran. The aggregate is
    /// <c>materialized_only = false</c>: buckets above its watermark are computed real-time from raw, so the
    /// result is current to the second.
    /// <para>No hole hours (#4477): callers that need those add a <c>$3</c> array parameter and compose
    /// through <see cref="CollectionHealthRollupSupport.ComposeFleetSql(string, System.Collections.Generic.IReadOnlyList{DateTime})"/>
    /// directly instead of this fixed constant.</para>
    /// </summary>
    internal static readonly string FleetCollectionHealthComposedSql =
        CollectionHealthRollupSupport.ComposeFleetSql(FleetCollectionHealthSql);

    /// <summary>The first hour boundary at or after <paramref name="windowStart"/> — where whole buckets begin.
    /// See <see cref="CollectionHealthRollupSupport.CeilingHour"/>.</summary>
    internal static DateTime CeilingHour(DateTime windowStart) => CollectionHealthRollupSupport.CeilingHour(windowStart);

    /// <summary>
    /// Chooses the statement for the seven-day collection-health read: the composed one — with any hole hours
    /// read raw alongside it (#4477) — unless the guard says unusable, in which case the exact raw scan. See
    /// <see cref="CollectionHealthRollupSupport.RollupPlanAsync"/> for (a) the ABSENT guard and (b) the
    /// CONTINUITY guard.
    /// </summary>
    internal static Task<CollectionHealthRollupSupport.RollupPlan> CollectionHealthRollupPlanAsync(
        NpgsqlDataSource postgres, DateTime headEnd, CancellationToken cancellationToken) =>
        CollectionHealthRollupSupport.RollupPlanAsync(postgres, headEnd, cancellationToken);

    /// <summary>The usable/not verdict alone, for existing pins that predate #4477's hole-hours plan
    /// (<see cref="CollectionHealthAggregateTests"/>, <see cref="FreshStoreWatermarkTests"/>): still true for
    /// EVERY case those pins exercise, since none of them plant a repairable hole — they either have none, or
    /// exceed the repair cap on the same runs that expect unusable.</summary>
    internal static async Task<bool> CollectionHealthRollupUsableAsync(
        NpgsqlDataSource postgres, DateTime headEnd, CancellationToken cancellationToken) =>
        await CollectionHealthRollupPlanAsync(postgres, headEnd, cancellationToken);

    /// <summary>The default depth of the worst-first "Needs attention" ranking.</summary>
    public const int DefaultWorstCount = 5;

    /// <summary>How long a completed 7-day collection-health scan is served from memory before the next
    /// caller re-reads it (#3735) — 60 seconds. The floor of what the rollup could report differently: it
    /// counts per-collector RUNS over seven days, and the fastest collector cadence is one minute, so between
    /// two reads a minute apart at most one run per collector has landed and no band the shared
    /// <see cref="CollectorHealth.HealthStatus"/> ladder computes over a week of them can have moved. Shorter
    /// would re-run a 7-day aggregate to learn nothing; longer would make the fleet's collector dots lag
    /// behind <c>get_collection_health</c>, which reads the same rows uncached. See
    /// <see cref="CollectionHealthMemo"/> for what the memo is protecting against.</summary>
    internal static readonly TimeSpan CollectionHealthMemoLifetime = TimeSpan.FromSeconds(60);

    /// <summary>One <see cref="CollectionHealthMemo"/> per <see cref="NpgsqlDataSource"/>, weakly keyed so a
    /// disposed data source takes its memo with it. Per data source rather than a bare static for two reasons:
    /// the MCP host and the web host each build their OWN data source (<c>DarlingMcpHostService</c> /
    /// <c>DarlingWebHostService</c>, different roles, different pools), so each host holds its own memo and
    /// one scan per minute per HOST is the bound — not one per process, which would hand the web host a rollup
    /// the mcp role read; and gated-live tests spin several stores in one process, and a static shared across
    /// them would bleed one store's collection health into another's (the same reason
    /// <c>ComposeStoreAvailability</c> keys its cache this way).</summary>
    private static readonly ConditionalWeakTable<NpgsqlDataSource, CollectionHealthMemo> s_collectionHealthMemos = new();

    /// <summary>The memo the 7-day collection-health rollup for <paramref name="postgres"/> is served through
    /// (#3735). Internal so a live test can ask the memo how many scans three racing overview calls actually
    /// cost the store.</summary>
    internal static CollectionHealthMemo CollectionHealthMemoFor(NpgsqlDataSource postgres) =>
        s_collectionHealthMemos.GetOrCreateValue(postgres);

    /* ─────────────────────────── the read ─────────────────────────── */

    /// <summary>
    /// Rolls the whole enabled fleet up in a bounded set of cross-server reads: the pre-banded per-server cards,
    /// the band counts, the cross-server blocking / deadlock totals (summed from the cards), and the worst-first
    /// ranking. <paramref name="windowStartUtc"/>..<paramref name="windowEndUtc"/> bound the blocking / deadlock
    /// counts (the caller passes the same window the cards imply); <paramref name="nowUtc"/> is the freshness
    /// reference (defaults to <see cref="DateTime.UtcNow"/>).
    /// </summary>
    public static async Task<FleetOverviewResult> GetFleetOverviewAsync(
        NpgsqlDataSource postgres,
        DateTime windowStartUtc,
        DateTime windowEndUtc,
        DateTime? nowUtc = null,
        int worstCount = DefaultWorstCount,
        Func<int, CancellationToken, Task<IReadOnlyList<string>?>>? separatelyMonitored = null,
        ILogger? logger = null,
        IReadOnlyList<int>? allowedTagIds = null,
        CancellationToken cancellationToken = default)
    {
        var now = nowUtc ?? DateTime.UtcNow;

        var servers = await Stepped("fleet:servers", () => ReadServersAsync(postgres, cancellationToken));
        HashSet<int>? visibleTagIds = null;
        if (allowedTagIds is not null)
        {
            var store = new ServerTagStore(postgres, McpCommandDeadlines.ReadSeconds);
            var snapshot = await Stepped("fleet:tag_scope", () => store.ReadSnapshotAsync(consistent: true, cancellationToken));
            visibleTagIds = new HashSet<int>();
            var allowedServerIds = new HashSet<int>();
            foreach (var tagId in allowedTagIds)
            {
                if (!snapshot.Tags.Any(tag => tag.Id == tagId))
                {
                    continue;
                }

                visibleTagIds.Add(tagId);
                visibleTagIds.UnionWith(ServerTagRules.Descendants(snapshot.Tags, tagId));
                allowedServerIds.UnionWith(ServerTagCoverage.Members(snapshot, tagId));
            }

            servers.RemoveAll(server => !allowedServerIds.Contains(server.ServerId));
        }

        /* #12020: the reads below are independent of one another, and each is cheap warm but pays a cold buffer price after a
           restart or an idle stretch, so one after another their prices add up. They run as THREE groups side by side. Inside a
           group the reads stay one after another, so one fleet call holds at most three pooled connections at any moment (the
           pool is 24), and each read still closes its connection before it opens a second (see ReadLastCollectionAsync). The
           split is by cold cost, so no group holds two of the big reads: group A is the window-bound metric reads, group B holds
           the collection-health read (with its always-on flags statement) and the per-server probes, group C the capacity
           and state reads. azure_master changes the blocking and deadlock maps, so it stays after both in group A. Nothing
           else depends on another read. The tag filtering by visibleTagIds is in-memory and stays after the groups. */
        var ((cpu, pgCpu, memory, memoryPressure, threads, blocking, deadlocks, pgDeadlocks, pgBlocking),
            (lastCollection, collectionHealth, tags, agentAlertGaps, databaseProtection, tagForest, deadlockTiers, blockingTiers),
            (identityCapacity, databaseStates, agReplicaProblems, collectionState, pgInstance)) = await RunGroupsAsync(
            async groupToken =>
            {
                var cpuRead = await Stepped("fleet:cpu", () => ReadCpuAsync(postgres, now, groupToken));
                var pgCpuRead = await Stepped("fleet:pg_cpu", () => ReadPgCpuAsync(postgres, now, groupToken));
                var memoryRead = await Stepped("fleet:memory", () => ReadMemoryAsync(postgres, groupToken));
                var memoryPressureRead = await Stepped("fleet:memory_pressure", () => ReadMemoryPressureAsync(postgres, groupToken));
                var threadsRead = await Stepped("fleet:threads", () => ReadThreadsAsync(postgres, groupToken));
                var blockingRead = await Stepped("fleet:blocking", () => ReadBlockingAsync(postgres, windowStartUtc, windowEndUtc, groupToken));
                var deadlocksRead = await Stepped("fleet:deadlocks", () => ReadDeadlocksAsync(postgres, windowStartUtc, windowEndUtc, groupToken));
                var pgDeadlocksRead = await Stepped("fleet:pg_deadlocks", () => ReadPgDeadlocksAsync(postgres, windowStartUtc, windowEndUtc, groupToken));
                /* #7616: a PostgreSQL target's blocking, from the captures the Blocking tab and its MCP tool count, one read for the fleet. */
                var pgBlockingRead = await Stepped("fleet:pg_blocking", () => ReadPgBlockingAsync(postgres, servers, windowStartUtc, windowEndUtc, groupToken));
                if (separatelyMonitored is not null)
                {
                    await Stepped("fleet:azure_master", async () =>
                    {
                        await ScopeAzureMasterRowsAsync(
                            postgres, servers, blockingRead, deadlocksRead, windowStartUtc, windowEndUtc, separatelyMonitored, logger, groupToken);
                        return 0;
                    });
                }

                return (cpuRead, pgCpuRead, memoryRead, memoryPressureRead, threadsRead, blockingRead, deadlocksRead, pgDeadlocksRead, pgBlockingRead);
            },
            async groupToken =>
            {
                var lastCollectionRead = await Stepped("fleet:last_collection", () => ReadLastCollectionAsync(postgres, now, logger, groupToken));
                /* #3735: the ONE read in this fan-out that does not depend on the caller's window — the 7-day
                   collection-health aggregate is the same statement whatever hours_back was — and therefore the one
                   that is single-flighted and memoized. Every other read stays a per-call read: each
                   either carries the window (and, #3895, a partition-column floor for it) or is a per-server
                   newest-row probe that costs one index descent per collecting server. See CollectionHealthMemo for
                   the production photo this answers. The memo runs its scan under its own token and lets this group's token
                   release only this group's wait, so a group cancelled by a failing sibling never fails another caller. */
                var collectionHealthRead = await Stepped("fleet:collection_health", () => CollectionHealthMemoFor(postgres).GetAsync(
                    now,
                    (scanNow, scanToken) => ReadFailingCollectorCountsAsync(postgres, scanNow, scanToken),
                    groupToken));
                var tagsRead = await Stepped("fleet:tags", () => ReadTagsAsync(postgres, groupToken));
                var agentAlertGapsRead = await Stepped("fleet:agent_alerts", () => ReadAgentAlertGapsAsync(postgres, now, groupToken));
                var databaseProtectionRead = await Stepped("fleet:database_protection", () => ReadDatabaseProtectionOverdueAsync(postgres, now, groupToken));
                var tagForestRead = await Stepped("fleet:tag_forest", () => ReadTagForestAsync(postgres, groupToken));
                /* #3368: the deadlock band's tiers, read ONCE per roll-up rather than per card. A store reload can
                   hot-swap the settings row mid-read, and re-reading per server would let one roll-up band some
                   servers on the old pair and the rest on the new one — a mixed reading no configuration ever held,
                   and the band counts and the worst-first ranking would be derived from it. */
                var deadlockTiersRead = await Stepped("fleet:deadlock_tiers", () => ReadDeadlockRateThresholdsAsync(postgres, groupToken));
                /* #6927 (V228): the blocking band's tiers, read once per roll-up for the same reason. */
                var blockingTiersRead = await Stepped("fleet:blocking_tiers", () => BlockingBandStore.ReadAsync(postgres, McpCommandDeadlines.ReadSeconds, groupToken));
                return (lastCollectionRead, collectionHealthRead, tagsRead, agentAlertGapsRead, databaseProtectionRead, tagForestRead, deadlockTiersRead, blockingTiersRead);
            },
            async groupToken =>
            {
                var identityCapacityRead = await Stepped("fleet:identity_capacity", () => ReadIdentityCapacityAsync(postgres, now, groupToken, logger));
                var databaseStatesRead = await Stepped("fleet:database_states", () => ReadDatabaseStatesAsync(postgres, servers, now, groupToken));
                var agReplicaProblemsRead = await Stepped("fleet:ag_replica_problems", () => ReadAgReplicaProblemsAsync(postgres, now, groupToken));
                var collectionStateRead = allowedTagIds is null
                    ? await Stepped("fleet:collection_state", () => ReadCollectionStateAsync(postgres, logger, groupToken))
                    : null;
                /* #12094, #12095: the PostgreSQL targets' backend count, uptime and pending restarts, one read for the fleet. */
                var pgInstanceRead = await Stepped("fleet:pg_instance", () => DarlingPgInstanceReader.ReadAsync(
                    postgres, servers.Where(s => ClassifyEngineKind(s.EngineKind).IsPostgres).Select(s => s.ServerId).ToArray(), now, McpCommandDeadlines.ReadSeconds, groupToken));
                return (identityCapacityRead, databaseStatesRead, agReplicaProblemsRead, collectionStateRead, pgInstanceRead);
            },
            cancellationToken);
        var (failingCollectors, collectionHealthAgeSeconds) = collectionHealth;
        if (visibleTagIds is not null)
        {
            foreach (var serverTags in tags.Values)
            {
                serverTags.RemoveAll(tag => !visibleTagIds.Contains(tag.Id));
            }

            tagForest = tagForest.Where(tag => visibleTagIds.Contains(tag.Id))
                .Select(tag => new FleetTagNode
                {
                    Id = tag.Id,
                    Name = tag.Name,
                    ParentId = tag.ParentId is int parentId && visibleTagIds.Contains(parentId) ? parentId : null,
                    SortOrder = tag.SortOrder,
                    Colour = tag.Colour,
                }).ToList();
        }

        var cards = new List<FleetServerCard>(servers.Count);
        foreach (var server in servers)
        {
            cpu.TryGetValue(server.ServerId, out var c);
            /* A miss leaves default(PgCpuRow) — three nulls, which is the reading ("no current instance
               CPU, and no capacity sample") and not a measurement. TryGetValue into a double would have
               left 0.0, which is why the row is a struct of nullables rather than three plain doubles. */
            pgCpu.TryGetValue(server.ServerId, out var pg);
            memory.TryGetValue(server.ServerId, out var m);
            memoryPressure.TryGetValue(server.ServerId, out var mp);
            threads.TryGetValue(server.ServerId, out var t);
            blocking.TryGetValue(server.ServerId, out var b);
            deadlocks.TryGetValue(server.ServerId, out var deadlock);
            /* A miss leaves default(PgDeadlockRow) - zero count, no last-seen, ZERO intervals - which for
               a PostgreSQL target is "no difference was taken" (unmeasured, not quiet), and for a SQL
               Server is a row BuildCard never looks at. */
            pgDeadlocks.TryGetValue(server.ServerId, out var pgDeadlock);
            /* A miss is NO capture in the window, which BuildCard reads as not measured, never as zero blocking (#7616). */
            DarlingPgBlockingReader.PgBlockingCaptureCounts? serverPgBlocking = pgBlocking.TryGetValue(server.ServerId, out var pgb) ? pgb : null;
            /* The row is a struct of NULLABLES, so a miss is two nulls rather than a value. This map used
               to hold a bare DateTime, and `TryGetValue(..., out var lastColl)` then left default(DateTime)
               (0001-01-01) on a miss — not null, so ClassifyFreshness skipped its NeverCollected branch,
               computed an age of ~2000 years and banded Offline: the rotating false-Offlines on
               actively-collecting servers the null fallback was written for. #3935 keeps that lesson: a
               server the read reported with an empty window reads Offline or never-collected by its
               registration (ClassifyWindowedFreshness); a server the read did not report at all keeps the
               no-claim reading. */
            lastCollection.TryGetValue(server.ServerId, out var collected);
            failingCollectors.TryGetValue(server.ServerId, out var collectors);
            tags.TryGetValue(server.ServerId, out var serverTags);
            agentAlertGaps.TryGetValue(server.ServerId, out var serverAgentAlertGaps);
            identityCapacity.TryGetValue(server.ServerId, out var serverIdentityCapacity);

            databaseProtection.TryGetValue(server.ServerId, out var serverDatabaseProtection);
            databaseStates.TryGetValue(server.ServerId, out var serverDatabaseStates);
            agReplicaProblems.TryGetValue(server.ServerId, out var serverAgReplicaProblems);
            DarlingPgInstanceReader.Row? serverPgInstance = pgInstance.TryGetValue(server.ServerId, out var pgi) ? pgi : null;

            cards.Add(BuildCard(
                server, c, pg, m, mp, t, b, deadlock, pgDeadlock, collected.LastCollection, collectors, serverTags, now,
                windowEndUtc - windowStartUtc, deadlockTiers, collected.RegisteredAt, collected.OlderCollection, serverAgentAlertGaps, serverDatabaseProtection, serverIdentityCapacity, blockingTiers, serverPgBlocking, serverDatabaseStates,
                attempted: collected.Attempted, agReplicaProblems: serverAgReplicaProblems, pgInstance: serverPgInstance));
        }

        return BuildRollup(cards, now, windowStartUtc, windowEndUtc, worstCount, tagForest, collectionHealthAgeSeconds,
            collectionState);
    }

    /// <summary>#12020: runs three groups of reads side by side and returns what each produced. Each group is one flow, so the reads
    /// inside it stay one after another and the call holds at most three pooled connections. All three are started before any
    /// is awaited, each on its own pool thread (<see cref="Task.Run(Func{Task})"/>), so a group's synchronous start never holds back another and
    /// each group's <see cref="ReadScope"/> step label is its own (the label is an <see cref="AsyncLocal{T}"/>, copied into each
    /// started flow, while the scope's statement list is shared and takes its own lock).
    ///
    /// <para>When a group fails, the first failure is kept, the other groups are cancelled through a token linked to the
    /// caller's, and the method waits for every group to end before it returns. The one read that can outlive it is a
    /// <see cref="CollectionHealthMemo"/> scan a group started, which other callers share and which ends on its own. It then rethrows the
    /// kept exception itself, with its own type and stack, so the caller sees what the series read would have thrown, never the
    /// <see cref="OperationCanceledException"/> the cancel caused in a sibling and never an <see cref="AggregateException"/>. The
    /// cancel is signalled only after the failure is kept, so a sibling's cancel can never take its place. A cancel by the caller
    /// reaches every group through the linked token and surfaces as a cancellation.</para></summary>
    internal static async Task<(T1, T2, T3)> RunGroupsAsync<T1, T2, T3>(
        Func<CancellationToken, Task<T1>> groupA,
        Func<CancellationToken, Task<T2>> groupB,
        Func<CancellationToken, Task<T3>> groupC,
        CancellationToken cancellationToken)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var gate = new object();
        ExceptionDispatchInfo? failure = null;

        async Task<T> RunAsync<T>(Func<CancellationToken, Task<T>> group)
        {
            try
            {
                return await Task.Run(() => group(linked.Token), CancellationToken.None);
            }
            catch (Exception ex)
            {
                lock (gate)
                {
                    failure ??= ExceptionDispatchInfo.Capture(ex);
                }

                /* After the failure is kept, so the siblings' own cancel exceptions find the slot taken. */
                await linked.CancelAsync();
                return default!;
            }
        }

        var a = RunAsync(groupA);
        var b = RunAsync(groupB);
        var c = RunAsync(groupC);
        await Task.WhenAll(a, b, c);
        failure?.Throw();
        return (a.Result, b.Result, c.Result);
    }

    /// <summary>#12020: runs one step of the fleet roll-up with its statements named in the read's slow-read record
    /// (<see cref="ReadScope.Step"/>), so a slow roll-up shows which read took the time. The name is a fixed string.</summary>
    private static async Task<T> Stepped<T>(string label, Func<Task<T>> read)
    {
        using (ReadScope.Step(label))
        {
            return await read();
        }
    }

    /// <summary>Builds one pre-banded card from a server's raw cross-server reads (pure — the reduction the WPF
    /// <c>ServerSummaryItem</c> does, minus the brushes, over the shared classifier).
    ///
    /// <para><b>Internal, not private</b>, for the reason <see cref="BuildRollup"/> is public: this is the
    /// step that decides what a card CLAIMS, so it is worth asserting without a store. #3267 was a defect in
    /// exactly this reduction — a whole engine's cards carrying null where a reading existed — and the only
    /// tests that could see it before were the live-Postgres ones. A caller with no interest in a given
    /// metric passes <c>default</c> for its row, which is why those types never have to be NAMED in a test
    /// — they are internal only because CS0051 requires every parameter type of an internal method to be
    /// at least as accessible as it.</para></summary>
    /// <param name="deadlock">The SQL Server extended-event count for the window (<see cref="FleetDeadlockSql"/>);
    /// structurally zero for a PostgreSQL target and ignored for one.</param>
    /// <param name="pgDeadlock">The PostgreSQL counter-difference count for the window
    /// (<see cref="FleetPgDeadlockSql"/>, #3539), with how many differences it was summed from;
    /// structurally empty for a SQL Server and ignored for one. Two parameters rather than one pre-merged
    /// row so this method — the step that decides what a card CLAIMS — is where the engine picks, and a
    /// test can hand a card BOTH rows and assert which one it believed.</param>
    /// <param name="lastCollection">The newest collection inside <see cref="FleetLastCollectionSql"/>'s
    /// window, or null when it holds none.</param>
    /// <param name="registeredAt">The registry's <c>created_date</c> off the same row (#3935), which tells a
    /// null <paramref name="lastCollection"/> apart: registered before the window is Offline, registered
    /// inside it is awaiting its first collection. Trailing and defaulted to null, which keeps the shared
    /// ladder's reading, so a caller that only exercises the metric rows need not invent a registration.</param>
    /// <summary>The window a server's identity capacity scans count in (#6875): seven days, the one the tool and the alert read, so a database the pass
    /// budget has not reached again keeps its last scan.</summary>
    internal static readonly TimeSpan IdentityCapacityWindow = TimeSpan.FromHours(168);

    /// <summary>
    /// Each database's newest scan in the window, and its columns at the warning bar or past it, one statement for the fleet (#6875). Shaped like the
    /// other per-server reads in this file: <c>servers</c> drives a lateral that range-scans the marker index (<c>idx_identity_capacity_markers</c>,
    /// <c>server_id, database_name, collection_time</c>, markers only) on the server_id prefix and keeps each database's newest marker, then the
    /// column rows at that same instant are read through <c>idx_identity_capacity_time</c> (<c>server_id, collection_time</c>). A time-only predicate
    /// over the whole table is never used, so a fleet load does not walk the 90-day table. Like <see cref="FleetCpuSql"/> and its siblings it
    /// skips a disabled server and a PostgreSQL target, which never write this table, so they get no probe (the filter sits after the lateral, the
    /// form the siblings use, and the planner applies it to <c>servers</c> before the lateral runs). A skip row (<c>skip_reason</c> set) is not a
    /// scan marker. $1 is the window start.
    ///
    /// <para><b>#8818.</b> Every kept column comes back, not only those at the warning percent: a column filling fast is graded warning or critical on
    /// its days left (<see cref="IdentityCapacityMath.Grade"/>) whatever its percent. The oldest sample of each column in the window (<c>f</c>, the
    /// first row of the server's <c>idx_identity_capacity_time</c> range that matches the column) gives the rate, as <see cref="DarlingIdentityCapacityReader.ScanSql"/>
    /// does for the tool.</para>
    ///
    /// <para><b>Measured (EXPLAIN (ANALYZE, BUFFERS), PostgreSQL 18.6 scratch store, 60 registered servers of which 41 enabled SQL Server targets wrote rows,
    /// 265,680 rows over 90 days, six databases each).</b> Without the filter the lateral ran 60 times (19 probes for servers that never write this
    /// table), with it 41. The window predicate on the column rows (<c>c.collection_time &gt;= $1</c>, implied by the join to the marker but not visible to
    /// the planner) matters more: without it the planner hashed every column row of a server over all 90 days (a bitmap scan of
    /// <c>idx_identity_capacity_time</c>, 2,160 rows and about 3,200 buffers per server) and the statement took 111 to 115 ms and 138,700 buffers. With it
    /// the plan is a nested loop of a seq scan of <c>servers</c> (41 rows after the filter), the marker index bitmap scan with a unique sort per server,
    /// and one index scan of <c>idx_identity_capacity_time</c> per kept marker (246 loops): 9 to 11.5 ms and 10,800 buffers, the same 246 rows.</para>
    /// </summary>
    internal const string FleetIdentityCapacitySql = $@"
SELECT c.server_id, c.percent_used, c.database_name, c.schema_name, c.table_name, c.column_name, c.data_type, c.type_precision,
       c.last_value::text, c.seed_value::text, c.increment_value::text, c.collection_time, f.collection_time, f.last_value
FROM servers AS s
CROSS JOIN LATERAL
(
    SELECT DISTINCT ON (x.database_name) x.database_name, x.collection_time
    FROM collect.identity_capacity AS x
    WHERE x.server_id = s.server_id
    AND   x.column_name IS NULL
    AND   x.skip_reason IS NULL
    AND   x.collection_time >= $1
    ORDER BY x.database_name, x.collection_time DESC
) AS n
JOIN collect.identity_capacity AS c
  ON c.server_id = s.server_id AND c.collection_time = n.collection_time AND c.database_name = n.database_name
  AND c.collection_time >= $1
LEFT JOIN LATERAL
(
    SELECT w.collection_time, w.last_value::text AS last_value
    FROM collect.identity_capacity AS w
    WHERE w.server_id = s.server_id AND w.collection_time >= $1
    AND   w.database_name = c.database_name AND w.schema_name = c.schema_name AND w.table_name = c.table_name AND w.column_name = c.column_name
    ORDER BY w.collection_time
    LIMIT 1
) AS f ON true
WHERE s.is_enabled
AND   {SqlServerCollectedTargetSql}
AND   c.column_name IS NOT NULL";

    /// <summary>The worst band and the count of columns at warning or critical per server, for the servers that have any (#6875). The band is
    /// <see cref="IdentityColumnFact.Graded"/>: the worse of the percent grade and the days-left grade (#8818). A column an Identity Capacity exclusion
    /// covers (#10154) is not counted.</summary>
    internal static async Task<Dictionary<int, FleetIdentityCapacity>> ReadIdentityCapacityAsync(
        NpgsqlDataSource postgres, DateTime nowUtc, CancellationToken cancellationToken, ILogger? logger = null)
    {
        var counts = new Dictionary<int, (int Columns, int CriticalColumns, int ExhaustedColumns, IdentityColumnFact? Worst, double WorstPercent, int WorstRank)>();
        var rows = new List<(int ServerId, double Percent, string Band, IdentityColumnFact Column, DateTime ScannedAt)>();
        await using (var command = postgres.CreateCommand(FleetIdentityCapacitySql))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - IdentityCapacityWindow, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (reader.IsDBNull(1))
                {
                    continue;
                }

                var percent = reader.GetDouble(1);
                var column = ColumnOf(reader, percent);
                var band = column.Band ?? IdentityCapacityMath.BandOk;
                if (band == IdentityCapacityMath.BandOk)
                {
                    continue;
                }

                rows.Add((reader.GetInt32(0), percent, band, column, reader.GetDateTime(11)));
            }
        }

        /* #7547: a column on a database the server no longer has stays in its last scan for the whole window, so it is left out here the way the
           tool, the alert and the Viewer leave it out (DarlingIdentityCapacityReader). A server with no current database list keeps every row. */
        rows = await CurrentDatabaseScope.OmitDroppedAsync(
            postgres, rows, r => r.ServerId, r => r.Column.DatabaseName, DatabaseFilter.All, r => r.ScannedAt, asOfUtc: nowUtc, logger: logger, cancellationToken: cancellationToken);
        /* #10247: and a column on a database the newest state snapshot records as OFFLINE (set so after its last scan). The collector never
           scans it again, so its last scan would otherwise keep the server banded for the whole window. */
        rows = await CurrentDatabaseScope.OmitOfflineAsync(
            postgres, rows, r => r.ServerId, r => r.Column.DatabaseName, DatabaseFilter.All, nowUtc, r => r.ScannedAt, logger, cancellationToken);
        /* #10154: and a column an Identity Capacity exclusion covers: it is managed by hand, so it bands no server. One read of the whole (small) table
           for the fleet, and only when a column is at a band. */
        if (rows.Count > 0)
        {
            var exclusions = await IdentityCapacityExclusionStore.ReadAsync(postgres, null, McpCommandDeadlines.ReadSeconds, cancellationToken);
            rows = rows.Where(r => IdentityCapacityExclusionStore.Find(
                exclusions, r.ServerId, r.Column.DatabaseName, r.Column.SchemaName, r.Column.TableName, r.Column.ColumnName) is null).ToList();
        }

        foreach (var (serverId, percent, band, column, _) in rows)
        {
            counts.TryGetValue(serverId, out var seen);
            /* #7416: the fullest column, so the tile can name it. #8818: a column at the critical band outranks a fuller one at warning, so the tile
               names the column that bands the server. The first of a tie wins, as the order of the rows decides. */
            var rank = IdentityCapacityMath.Rank(band);
            var isWorst = seen.Worst is null || rank > seen.WorstRank || (rank == seen.WorstRank && percent > seen.WorstPercent);
            counts[serverId] = (seen.Columns + 1, seen.CriticalColumns + (band == IdentityCapacityMath.BandCritical ? 1 : 0),
                seen.ExhaustedColumns + (band == IdentityCapacityMath.BandCritical && column.AtLimit ? 1 : 0),
                isWorst ? column : seen.Worst, isWorst ? percent : seen.WorstPercent, isWorst ? rank : seen.WorstRank);
        }

        return counts.ToDictionary(
            c => c.Key,
            c => FleetIdentityCapacity.Of(c.Value.CriticalColumns > 0 ? IdentityCapacityMath.BandCritical : IdentityCapacityMath.BandWarning, c.Value.Columns, c.Value.CriticalColumns, c.Value.Worst, c.Value.ExhaustedColumns));
    }

    /// <summary>#7647: each SQL Server target's database states, through the Database State alert's own statement
    /// (<see cref="DarlingDatabaseStateDeviations.ReadAsync"/>), one bounded probe per server on one connection. A PostgreSQL target has no such snapshot and is
    /// left out of the map. A server whose read finds no snapshot inside <see cref="DarlingDatabaseStateDeviations.Freshness"/> maps to "not collected".</summary>
    internal static Task<Dictionary<int, FleetDatabaseStates>> ReadDatabaseStatesAsync(
        NpgsqlDataSource postgres, IReadOnlyList<FleetServerRow> servers, DateTime nowUtc, CancellationToken cancellationToken) =>
        ReadDatabaseStatesAsync(postgres, servers.Where(s => !MonitoredEngineKind.IsPostgres(s.EngineKind)).Select(s => s.ServerId), nowUtc, cancellationToken);

    /// <summary>#10161: each server's unhealthy AG replicas, by the one banding the AG health read and the Viewer share (<see cref="DarlingAgReplicaBands"/>). One fleet read of the fresh AG samples only.</summary>
    internal static Task<Dictionary<int, FleetAgReplicaProblems>> ReadAgReplicaProblemsAsync(
        NpgsqlDataSource postgres, DateTime nowUtc, CancellationToken cancellationToken) =>
        DarlingAgReplicaBands.ReadAsync(postgres, null, nowUtc, cancellationToken);

    /// <summary>The same read for a list of server ids (the sweep has no engine kind to hand). An id with no snapshot, a PostgreSQL target included, maps to "not collected".</summary>
    internal static async Task<Dictionary<int, FleetDatabaseStates>> ReadDatabaseStatesAsync(
        NpgsqlDataSource postgres, IEnumerable<int> serverIds, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var map = new Dictionary<int, FleetDatabaseStates>();
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        foreach (var serverId in serverIds)
        {
            var read = await DarlingDatabaseStateDeviations.ReadAsync(connection, serverId, nowUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
            map[serverId] = FleetDatabaseStates.Of(read);
        }

        return map;
    }

    private static IdentityColumnFact ColumnOf(NpgsqlDataReader reader, double percent)
    {
        string? Text(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
        System.Numerics.BigInteger? Big(int i) => reader.IsDBNull(i) ? null : System.Numerics.BigInteger.Parse(reader.GetString(i), CultureInfo.InvariantCulture);
        return new IdentityColumnFact(
            Text(2) ?? "", Text(3), Text(4), Text(5), Text(6), reader.IsDBNull(7) ? null : reader.GetInt32(7),
            Big(8), Big(9), Big(10), percent, reader.GetDateTime(11), Big(13), reader.IsDBNull(12) ? null : reader.GetDateTime(12));
    }

    internal static FleetServerCard BuildCard(
        FleetServerRow server,
        CpuRow cpu,
        PgCpuRow pgCpu,
        MemoryRow memory,
        MemoryPressureRow pressure,
        ThreadsRow threads,
        BlockingRow blocking,
        DeadlockRow deadlock,
        PgDeadlockRow pgDeadlock,
        DateTime? lastCollection,
        CollectorCounts collectors,
        List<FleetTag>? tags,
        DateTime now,
        TimeSpan deadlockWindow,
        DeadlockRateThresholds deadlockTiers,
        DateTime? registeredAt = null,
        DateTime? olderCollection = null,
        IReadOnlyList<FleetAgentAlertGap>? agentAlertGaps = null,
        IReadOnlyList<FleetDatabaseProtectionOverdue>? databaseProtectionOverdue = null,
        FleetIdentityCapacity? identityCapacity = null,
        BlockingBandThresholds? blockingTiers = null,
        DarlingPgBlockingReader.PgBlockingCaptureCounts? pgBlocking = null,
        FleetDatabaseStates? databaseStates = null,
        bool attempted = false,
        FleetAgReplicaProblems? agReplicaProblems = null,
        DarlingPgInstanceReader.Row? pgInstance = null)
    {

        /* #7028: the band and the card read ONE count, the blocking waits (#5644) of the source the alerts would
           choose in each hour of the window (the alert's XE-preferred / DMV-fallback rule, applied per hour by the
           read). A row built without the per-hour read (a test that constructs the old shape) falls back to the
           whole-window XE-preferred pair, as it always did. */
        var blockingCount = blocking.BandCount ?? (blocking.XeCount > 0 ? blocking.XeCount : blocking.DmvCount);
        var maxBlockingWaitMs = blocking.BandMaxWait ?? (blocking.XeCount > 0 ? blocking.XeMaxWait : blocking.DmvMaxWait);

        var cpuPercent = cpu.SqlCpu;
        var otherCpu = cpu.OtherCpu;

        /* Per-server target ENGINE (#2530), the axis the platform flags below cannot express: they are all
           derived from a SQL Server SERVERPROPERTY, which a PostgreSQL target does not have. Read up here
           rather than beside ClassifyPlatform because the CPU source classification needs it. */
        var (isPostgres, isAurora) = ClassifyEngineKind(server.EngineKind);

        /* The engine's OWN deadlock reading (#3539): the extended-event graph count for a SQL Server, the
           pg_stat_database counter difference for a PostgreSQL target. Chosen by engine rather than summed,
           because the other engine's row is a structural zero and a sum would hide which instrument
           answered; the card says which through deadlock_source. The collector band travels with the
           count for the same reason - coverage asks about the collector that produced THIS number. */
        var deadlockCount = isPostgres ? pgDeadlock.Count : deadlock.Count;
        var deadlockLastSeen = isPostgres ? pgDeadlock.LastSeen : deadlock.LastSeen;
        var deadlockCollectorBand = isPostgres ? collectors.PgDeadlockBand : collectors.DeadlockBand;
        /* Whether the count is a MEASUREMENT. On SQL Server it always is: COUNT(*) over the graph table is
           an observation even at zero (#3272's engine-not-collector rule). On PostgreSQL the count is a
           counter DIFFERENCE, and a difference of fewer than two samples is not zero deadlocks, it is no
           reading - see FleetPgDeadlockSql's intervals paragraph. */
        var deadlockMeasured = !isPostgres || pgDeadlock.Intervals > 0;

        /* One expression for "total non-idle host CPU, from whichever collector has it" (#3267), shared with
           the viewer's card so the two cannot drift on the fallback. cpuPercent stays the SQL-Server-process
           share and is NOT filled from the PostgreSQL arm: Performance Insights publishes only the host
           total, so there is no per-process split to claim, and cpu_source says which arm answered rather
           than leaving a consumer to infer it from which fields are null. */
        var instanceCpuPercent = pgCpu.InstanceCpuPercent;
        var totalCpu = FleetCpuProvenance.TotalNonIdleCpuPercent(cpuPercent, otherCpu, instanceCpuPercent ?? (isPostgres ? pgCpu.HostCpuPercent : null));
        var cpuSource = FleetCpuProvenance.ClassifyCpuSource(
            cpuPercent, instanceCpuPercent, isPostgres, isAurora, isPostgres ? pgCpu.HostCpuPercent : null,
            MonitoredEngineKind.IsAzurePostgres(server.EngineKind), server.HasAzureResourceId);
        var cpuForAlert = totalCpu ?? cpuPercent;
        /* #12274: a plain RDS target has a Performance Insights reading and no ACU figure, and bands on the reading itself. */
        var bandCapacityPercent = FleetCpuProvenance.CapacityInputPercent(pgCpu.AcuUtilizationPercent, cpuForAlert, cpuSource, isAurora || pgCpu.HasCapacityHistory);

        /* Never below 0: current workers include idle pooled workers and the workers of system tasks, which the
           ceiling leaves out, so the count can pass it on a server where nothing waits (#8778). */
        var availableThreads = threads.TotalThreads.HasValue
            ? Math.Max(0, threads.TotalThreads.Value - (threads.CurrentWorkers ?? 0))
            : (int?)null;

        var hasMemoryPressure = pressure.WaiterCount > 0 || pressure.TimeoutCount > 0 || pressure.ForcedCount > 0;
        var maxBlockedSeconds = maxBlockingWaitMs / 1000.0;

        /* The two DMV-sourced readings, with "not measured" expressed as null for an engine that has no
           row in the views behind them (#3272). The reads above produced zeros for such a target, and a
           zero here argued Healthy — a green dot for a metric nothing measured. The published COUNTS are
           left exactly as they are: the fleet coverage block explains a total built out of those zeros, and
           nulling them would make the total's own denominator unreadable. It is the BAND that stops
           claiming health.

           Deadlocks left this set in #3539: both engines now have a source behind the reading (the graph
           capture or the server counter). The SQL Server arm keeps the engine-not-collector rule
           ServerMetricSources states - a silent deadlocks collector reads zero and bands Healthy, with
           deadlock_source and the coverage block disclosing the gap. The PostgreSQL arm is gated on the
           instrument instead: its count is a difference, and a window with fewer than two samples per
           series has had no difference taken, so the band reads Unknown there rather than a Healthy
           computed from an empty set. That is also what keeps #3539 A6's card - an online PostgreSQL
           target nothing has collected from - measuring nothing. */
        var memoryPressureForBand = ServerMetricSources.DmvSourced(hasMemoryPressure, isPostgres);
        /* #7616: a PostgreSQL target's blocking is the number of its per-minute captures that saw any blocking, read from the capture
           and banded by ServerHealthClassifier.PostgresBlockingSeverity. No capture in the window is not measured: Unknown, shown
           as n/a, never a 0 (#7654). SQL Server keeps its waits. */
        var pgBlockingMeasured = isPostgres && pgBlocking is { CapturesTotal: > 0 };
        int? blockingForBand = isPostgres
            ? (pgBlockingMeasured ? (int)Math.Min(pgBlocking!.CapturesWithBlocking, int.MaxValue) : null)
            : blockingCount;
        if (isPostgres)
        {
            blockingCount = blockingForBand ?? 0;
            maxBlockingWaitMs = 0;
            maxBlockedSeconds = 0;
        }
        int? deadlocksForBand = deadlockMeasured ? deadlockCount : null;

        var metrics = new ServerHealthMetrics
        {
            CpuPercentForAlert = cpuForAlert,
            /* #3281: the band reads percent of the CONFIGURED ceiling on the Performance Insights arm,
               because cpuForAlert there is percent of an allocation that moves. The source is what decides
               which, so it travels with the two numbers rather than being re-derived. */
            CapacityUtilizationPercent = bandCapacityPercent,
            CpuSource = cpuSource,
            HasMemoryPressure = memoryPressureForBand,
            BlockingCount = blockingForBand,
            BlockingCapturesTaken = isPostgres ? pgBlocking?.CapturesTotal ?? 0 : null,
            MaxBlockedSeconds = maxBlockedSeconds,
            /* #3539 A3: the blocking count's own denominator — the same card window the deadlock count was
               read over, because one pair of bounds windowed both reads. */
            BlockingWindow = deadlockWindow,
            DeadlockCount = deadlocksForBand,
            /* #3368: the count's own denominator and the store's tiers travel WITH it, because the band is
               a rate. Omitting either would leave the deadlock dot banded on one pair of numbers while the
               overall band and the fleet score used another — the contradiction #3281 fixed on the CPU
               arm, one metric over. */
            DeadlockWindow = deadlockWindow,
            DeadlockRateThresholds = deadlockTiers,
            /* #6927: the blocking tiers travel with the count and the window, for the reason the deadlock ones do. */
            BlockingBandThresholds = blockingTiers,
            TotalThreads = threads.TotalThreads,
            AvailableThreads = availableThreads,
            ThreadsWaitingForCpu = threads.RunnableTasks,
            RequestsWaitingForThreads = threads.WorkQueue,
            FailedCollectorCount = collectors.Failing,
            /* #3539 A8d: the denominator that grades the failing count into a share. */
            CollectorCount = collectors.Total,
            /* #7561: a column at its critical bar is a failing insert, so it bands the server Critical (the same rule ToHealthMetrics hands the re-band). */
            IdentityCapacityCritical = FleetServerCard.IsIdentityCritical(identityCapacity),
            /* #7647: a database in a state the alert grades Critical bands the server Critical. Not collected leaves it false: no reading, and the card says so. */
            DatabaseStateCritical = databaseStates is { CriticalCount: > 0 },
            /* #10161: an unhealthy replica under this primary bands the server at least Warning, never Critical. */
            AgReplicaUnhealthy = agReplicaProblems is { Count: > 0 },
        };

        /* Freshness -> the card's collection state, through the SAME mapping the WPF card and the sidebar
           row use (#2473). It was a hand-written copy of ApplyFreshness that happened to agree; the copy on
           the sidebar row happened not to, which is the argument for none of them writing it out. #3935: the
           band itself comes from the shared ladder too, with the one departure a windowed read needs — an
           empty window on a server registered before it is Offline, not "never collected". */
        /* #7590: a server whose connect has failed is Offline at once, whatever the age of its last collection. */
        /* A collection newer than the first failure proves a later connect worked, so a flag whose clearing write was lost does not hold the card
           Offline for the session. The card carries the resolved value, which is also what the web page reads. */
        var connectDownSince = ServerHealthClassifier.EffectiveConnectDownSince(lastCollection ?? olderCollection, server.ConnectDownSince);
        var freshness = ClassifyWindowedFreshness(lastCollection, registeredAt, now, connectDownSince, attempted);
        var flags = ServerCollectionStatusRules.FlagsFor(freshness);
        var isOnline = flags.IsOnline;
        var awaitingFirstCollection = flags.AwaitingFirstCollection;
        var collectionStale = flags.CollectionStale;

        var overall = ServerHealthClassifier.OverallMetricSeverity(metrics);
        var band = ServerHealthClassifier.ClassifyBand(isOnline, awaitingFirstCollection, collectionStale, overall);
        /* #3528: the fold above skips Unknown, so an online server with five of six metrics structurally
           Unknown still bands Healthy. The counts ride the card so every consumer of the band label can
           qualify it ("Healthy — 1 of 6 measured") instead of rendering an unqualified green. */
        var (measuredMetrics, totalMetrics) = ServerHealthClassifier.MeasuredMetricCounts(metrics);

        /* Per-server platform (design D4): the reliable signal the composer's measure auto-greying matches a
           measure's appliesTo against — see ClassifyPlatform for the edition mapping and why AWS RDS / msdb are
           deliberately not surfaced. */
        var (isAzureSqlDb, isAzureManagedInstance) = ClassifyPlatform(server.EngineEdition);

        return new FleetServerCard
        {
            ServerId = server.ServerId,
            DisplayName = server.DisplayName,
            ServerName = server.ServerName,
            EngineEdition = server.EngineEdition,
            EngineKind = server.EngineKind,
            IsPostgres = isPostgres,
            IsAurora = isAurora,
            HasCapacityHistory = pgCpu.HasCapacityHistory,
            IsAzureSqlDb = isAzureSqlDb,
            IsAzureManagedInstance = isAzureManagedInstance,
            IsSilenced = server.IsSilenced,
            Tags = tags ?? (IReadOnlyList<FleetTag>)Array.Empty<FleetTag>(),
            Band = band,
            Status = StatusLabel(isOnline, awaitingFirstCollection, collectionStale),
            IsOnline = isOnline,
            AwaitingFirstCollection = awaitingFirstCollection,
            CollectionStale = collectionStale,
            ConnectDownSince = connectDownSince,
            LastConnectError = connectDownSince.HasValue ? server.LastConnectError : null,
            /* W1b: the windowed read's newest collection, else (offline past the window) the real last one, display only. */
            LastCollectionTime = lastCollection ?? olderCollection,
            CpuPercent = cpuPercent,
            OtherProcessCpuPercent = otherCpu,
            TotalCpuPercent = totalCpu,
            CpuSeverity = ServerHealthClassifier.CpuSeverity(
                cpuForAlert, bandCapacityPercent, cpuSource),
            InstanceCpuPercent = instanceCpuPercent,
            AcuUtilizationPercent = pgCpu.AcuUtilizationPercent,
            MaxConfiguredAcu = pgCpu.MaxConfiguredAcu,
            CpuSource = cpuSource,
            /* #12100: a self-hosted target's host memory, where no SQL Server DMV figure exists. */
            MemoryMb = memory.MemoryMb ?? (isPostgres ? pgCpu.HostMemoryMb : null),
            BufferPoolMb = memory.BufferPoolMb,
            GrantedMemoryMb = pressure.GrantedMemoryMb,
            MemoryWaiterCount = ServerMetricSources.DmvSourced(pressure.WaiterCount, isPostgres),
            MemoryTimeoutCount = ServerMetricSources.DmvSourced(pressure.TimeoutCount, isPostgres),
            MemoryForcedCount = ServerMetricSources.DmvSourced(pressure.ForcedCount, isPostgres),
            HasMemoryPressure = memoryPressureForBand,
            MemorySeverity = ServerHealthClassifier.MemorySeverity(memoryPressureForBand),
            BlockingCount = blockingCount,
            BlockingCaptures = isPostgres ? pgBlocking?.CapturesTotal ?? 0 : null,
            MaxBlockingWaitMs = maxBlockingWaitMs,
            /* #7028: the largest gated DMV snapshot total in the window, the Blocking Wait Time alert's measure. Null
               when the read found no snapshot. blockingForBand below, not the raw count, for the reason
               DeadlockRatePerHour gives: a PostgreSQL target's raw count is a structural zero, and a rate derived
               from it would publish 0.0/hr against a severity that reads Unknown (#3539 A3). */
            MaxSnapshotWaitMs = blocking.PeakSnapshotWaitMs,
            /* #8572: rounded by the one rate rule (two places, and two significant digits for a rare rate), as the health reads round the same rate. Nothing reads this field back, so no band sees the rounding. */
            BlockingRatePerHour = TrendPayloads.RoundRate(isPostgres
                ? ServerHealthClassifier.PostgresBlockingRatePerHour(blockingForBand, pgBlocking?.CapturesTotal ?? 0)
                : blockingForBand.HasValue
                ? ServerHealthClassifier.BlockingRatePerHour(blockingForBand.Value, deadlockWindow)
                : null, 2),
            BlockingWindow = deadlockWindow,
            BlockingSeverity = isPostgres
                ? ServerHealthClassifier.PostgresBlockingSeverity(blockingForBand, pgBlocking?.CapturesTotal ?? 0, blockingTiers)
                : ServerHealthClassifier.BlockingSeverity(
                    blockingForBand, maxBlockedSeconds, deadlockWindow, blockingTiers,
                    blocking.PeakSnapshotWaitMs.HasValue ? blocking.PeakSnapshotWaitMs.Value / 1000.0 : null),
            DeadlockCount = deadlockCount,
            DeadlockLastSeen = deadlockLastSeen,
            DeadlockMeasured = deadlockMeasured,
            /* Through deadlocksForBand rather than the raw int so the rate and the severity below are
               derived from ONE value: the chip and the viewer detail line render this on non-null alone,
               and a rate published for a count the band did not see is the #3017 confusion one field
               over. Null exactly when the PostgreSQL arm took no difference (#3539). */
            DeadlockRatePerHour = deadlocksForBand.HasValue
                ? ServerHealthClassifier.DeadlockRatePerHour(deadlocksForBand.Value, deadlockWindow)
                : null,
            DeadlockWindow = deadlockWindow,
            DeadlockRateThresholds = deadlockTiers,
            BlockingBandThresholds = blockingTiers,
            /* #6875: set only when a column is at the warning bar or past it. #7561: a CRITICAL column raises the Band (OverallMetricSeverity reads it
               through the metrics above); a WARN one stays a tile and is listed in Needs attention through HasAdvisoryTile. */
            IdentityCapacity = identityCapacity,
            AdvisoryTiles = ServerHealthClassifier.AdvisoryTiles(
                agentAlertGaps?.Count ?? 0, databaseProtectionOverdue?.Count ?? 0,
                identityCapacity?.ColumnsAtBar ?? 0, FleetServerCard.IsIdentityCritical(identityCapacity),
                databaseStates?.DeviationCount ?? 0, databaseStates is { CriticalCount: > 0 }),
            DatabaseStates = databaseStates,
            AgReplicaProblems = agReplicaProblems,
            DeadlockSeverity = ServerHealthClassifier.DeadlockSeverity(
                deadlocksForBand, deadlockWindow, deadlockTiers),
            DeadlockCollectorBand = deadlockCollectorBand,
            TotalThreads = threads.TotalThreads,
            CurrentWorkers = threads.CurrentWorkers,
            AvailableThreads = availableThreads,
            /* #7195: a target with no scheduler snapshot (every PostgreSQL target, or a SQL Server whose
               scheduler collector has not run) gets a default ThreadsRow, whose zeros are not readings.
               The whole threads block is null there, as the tool description says. */
            ThreadsWaitingForCpu = threads.TotalThreads.HasValue ? threads.RunnableTasks : null,
            RequestsWaitingForThreads = threads.TotalThreads.HasValue ? threads.WorkQueue : null,
            ThreadsSeverity = ServerHealthClassifier.ThreadsSeverity(threads.TotalThreads, threads.RunnableTasks, threads.WorkQueue),
            /* #12094, #12095: the PostgreSQL-only tiles, null on a SQL Server card (and left out of its JSON). */
            PgConnections = isPostgres ? pgInstance?.Connections : null,
            PgMaxConnections = isPostgres ? pgInstance?.MaxConnections : null,
            PgConnectionPercent = isPostgres ? DarlingPgInstanceReader.ConnectionPercent(pgInstance?.Connections, pgInstance?.MaxConnections) : null,
            PgUptimeSeconds = isPostgres && pgInstance?.PostmasterStartTime is { } postmasterStart
                ? (long)Math.Max(0, (now - postmasterStart).TotalSeconds)
                : null,
            PgPendingRestartCount = isPostgres ? pgInstance?.PendingRestartCount : null,
            PgPendingRestartSettings = isPostgres && pgInstance is { PendingRestartCount: > 0 } pending && pending.PendingRestartSettings.Count > 0
                ? pending.PendingRestartSettings
                : null,
            PgPendingRestartAdvisory = isPostgres ? DarlingPgInstanceReader.PendingRestartAdvisory(pgInstance?.PendingRestartCount, pgInstance?.PendingRestartSettings) : null,
            /* #6874: set only when the Agent alert setup has a gap. The Band below is not read from it. */
            AgentAlertGaps = agentAlertGaps is { Count: > 0 } ? agentAlertGaps : null,
            /* #6873: set only when something is overdue. The Band below is not read from it. */
            DatabaseProtectionOverdue = databaseProtectionOverdue is { Count: > 0 } ? databaseProtectionOverdue : null,
            HealthyCollectorCount = collectors.Healthy,
            WarningCollectorCount = collectors.Warning,
            NotCollectedCollectorCount = collectors.NotCollected,
            NoPermissionCollectorCount = collectors.NoPermission,
            FailedCollectorCount = collectors.Failing,
            RegressedCollectorCount = collectors.Regressed,
            CollectorCount = collectors.Total,
            CollectorSeverity = ServerHealthClassifier.CollectorSeverity(collectors.Failing, collectors.Total),
            OverallMetricSeverity = overall,
            MeasuredMetricCount = measuredMetrics,
            MetricCount = totalMetrics,
        };
    }

    /// <summary>Whether a card is on the needs-attention list: its band is Warning or worse, or it is Healthy and
    /// carries an advisory tile (#7561).</summary>
    internal static bool NeedsAttention(FleetServerCard card) =>
        card.Band != FleetHealthBand.Healthy || card.HasAdvisoryTile;

    /// <summary>
    /// The cards worst first (#8654), the one order <c>worst_servers</c> and a budgeted cards page share: the
    /// needs-attention cards lead, then <see cref="ServerHealthClassifier.FleetHealthScore"/> descending (band first,
    /// Offline over Critical over Warning over Healthy), then display name. <c>worst_servers</c> is the head of this
    /// list, so a page cut anywhere in it keeps every card that ranks above the first one it leaves out.
    /// </summary>
    internal static List<FleetServerCard> WorstFirst(IEnumerable<FleetServerCard> cards) => cards
        .OrderByDescending(NeedsAttention)
        .ThenByDescending(c => ServerHealthClassifier.FleetHealthScore(c.Band, c.ToHealthMetrics()))
        .ThenBy(c => c.DisplayName, StringComparer.OrdinalIgnoreCase)
        .ToList();

    /// <summary>Reduces the pre-banded cards to the fleet rollup — band counts, cross-server totals (summed from
    /// the cards), and the worst-first ranking. Pure so the reduction is unit-testable without a store.</summary>
    /// <param name="collectionHealthAgeSeconds">How old the collection-health half of the cards is (#3735) —
    /// 0 when the 7-day scan ran for this roll-up, else the memo's age; published as
    /// <c>collection_health_age_seconds</c>. Trailing and defaulted so the pure-reduction tests that hand this
    /// method cards they built themselves keep reading as fresh.</param>
    public static FleetOverviewResult BuildRollup(
        IReadOnlyList<FleetServerCard> cards,
        DateTime now,
        DateTime windowStartUtc,
        DateTime windowEndUtc,
        int worstCount = DefaultWorstCount,
        IReadOnlyList<FleetTagNode>? tags = null,
        int collectionHealthAgeSeconds = 0,
        FleetCollectionState? collection = null)
    {
        var healthy = 0;
        var warning = 0;
        var critical = 0;
        var offline = 0;
        var failures = 0;
        long totalBlocking = 0;
        long totalDeadlocks = 0;
        /* #6927: each totals tile takes the worst band among the cards for that signal, the classification the cards already show.
           A fleet total is not a per-server rate: ten servers at 3 an hour each would otherwise band the sum of 30 against the
           per-server tiers and turn Critical with no card even Warning. */
        var blockingTileSeverity = HealthSeverity.Healthy;
        var deadlockTileSeverity = HealthSeverity.Healthy;
        var deadlockSourcesRead = 0;
        var deadlockPostgresTargets = 0;
        var deadlockCollectorsSilent = 0;
        var deadlockCollectorsDenied = 0;

        foreach (var card in cards)
        {
            switch (card.Band)
            {
                case FleetHealthBand.Offline: offline++; break;
                case FleetHealthBand.Critical: critical++; break;
                case FleetHealthBand.Warning: warning++; break;
                default: healthy++; break;
            }

            if (card.FailedCollectorCount > 0)
            {
                failures++;
            }

            /* #3017's denominator, reduced from the CARDS for the same reason the totals above are: the
               coverage figure and the total it qualifies then reconcile by construction rather than by two
               queries agreeing. Only the arms FleetDeadlockCoverage.IsCovered names count as read — every
               other arm, INCLUDING an enum value a later build adds and this switch has never heard of,
               lands in the silent bucket. A new source kind that inflated the read count would restore
               exactly the defect this exists to fix, where one that lands in an uncovered bucket merely
               attributes a real gap imprecisely. The PostgreSQL arm is covered AND tallied on its own
               (#3539): the sub-count names the instrument, the read count names the coverage. */
            if (FleetDeadlockCoverage.IsCovered(card.DeadlockSource))
            {
                deadlockSourcesRead++;
            }

            switch (card.DeadlockSource)
            {
                case FleetDeadlockSource.Read: break;
                case FleetDeadlockSource.PostgresTarget: deadlockPostgresTargets++; break;
                case FleetDeadlockSource.CollectorDenied: deadlockCollectorsDenied++; break;
                default: deadlockCollectorsSilent++; break;
            }

            /* #7654: a server nothing measured adds nothing, where it used to add a structural 0. */
            if (card.BlockingMeasured) totalBlocking += card.BlockingCount;
            totalDeadlocks += card.DeadlockCount;
            if (card.BlockingSeverity > blockingTileSeverity) blockingTileSeverity = card.BlockingSeverity;
            if (card.DeadlockSeverity > deadlockTileSeverity) deadlockTileSeverity = card.DeadlockSeverity;
        }

        var problems = WorstFirst(cards.Where(NeedsAttention));

        var worst = problems
            .Take(worstCount)
            .Select(c => new FleetRankedServer
            {
                ServerId = c.ServerId,
                DisplayName = c.DisplayName,
                Band = c.Band,
                Score = ServerHealthClassifier.FleetHealthScore(c.Band, c.ToHealthMetrics()),
                Reason = BuildReason(c),
                AdvisoryTiles = c.AdvisoryTiles,
            })
            .ToList();

        return new FleetOverviewResult
        {
            /* The properties carry UtcInstantJsonConverter (#11216), so these instants are written as UTC with the
               trailing Z whatever their Kind. A reader that treats an offset-less time as local time was off by its
               own offset. The browser still localizes them (#1562 R5): util.js parseUtc passes a Z through. */
            GeneratedAt = DateTime.SpecifyKind(now, DateTimeKind.Unspecified),
            WindowStart = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified),
            WindowEnd = DateTime.SpecifyKind(windowEndUtc, DateTimeKind.Unspecified),
            TotalServers = cards.Count,
            HealthyCount = healthy,
            WarningCount = warning,
            CriticalCount = critical,
            OfflineCount = offline,
            ServersWithCollectionFailures = failures,
            TotalBlockingEvents = totalBlocking,
            TotalBlockingDetail = ServerHealthClassifier.BlockingTotalUnitsDetail(cards.Any(c => !c.IsPostgres), cards.Any(c => c.IsPostgres)),
            TotalDeadlocks = totalDeadlocks,
            TotalBlockingSeverity = blockingTileSeverity,
            TotalDeadlockSeverity = deadlockTileSeverity,
            DeadlockCoverage = new FleetDeadlockCoverage
            {
                ServersRead = deadlockSourcesRead,
                ServersTotal = cards.Count,
                PostgresServers = deadlockPostgresTargets,
                ServersCollectorSilent = deadlockCollectorsSilent,
                ServersCollectorDenied = deadlockCollectorsDenied,
            },
            WorstServers = worst,
            AdditionalProblemCount = Math.Max(0, problems.Count - worst.Count),
            Cards = cards,
            Tags = tags ?? Array.Empty<FleetTagNode>(),
            CollectionHealthAgeSeconds = collectionHealthAgeSeconds,
            Collection = collection,
        };
    }

    /// <summary>A short "why it needs attention" line for a ranked server, from the card's own banded metrics —
    /// mirrors the WPF <c>FleetRollup.BuildReason</c> content over the pre-banded card.
    ///
    /// <para>Internal so the prose can be asserted against the card it describes. The clause a flag produces
    /// is the plainest statement of what that flag means, and #3098 is a field whose name and whose clause
    /// said different things for long enough that four readings of the name were wrong.</para></summary>
    internal static string BuildReason(FleetServerCard c, bool includeProtection = true)
    {
        if (c.IsOnline == false)
        {
            /* #7590: the service's own connect failed, so the reason is that and its error, not an age. */
            if (c.ConnectDownSince.HasValue)
            {
                return ServerHealthClassifier.UnreachableReason(c.ConnectDownSince.Value, c.LastConnectError);
            }

            return "Offline - no recent collection";
        }

        if (c.AwaitingFirstCollection)
        {
            /* The word itself, not a copy of it — this was one of five spellings of the phrase across four
               files, which is the duplication #2473's pin now forbids. */
            return ServerCollectionStatus.AwaitingFirstCollection.Word();
        }

        var parts = new List<string>();

        /* The figure that DECIDED the band, not the one beside it (#3281). On a serverless PostgreSQL
           target the band comes from percent of the configured ACU ceiling, so naming the raw CPU here
           would put "CPU 100%" against a card banded off 96% capacity — two numbers, neither explaining
           the other. The capacity clause is shared with the viewer's own reason line so the two surfaces
           cannot say it differently. */
        if (c.CpuSeverity >= HealthSeverity.Warning)
        {
            var clause = FleetCpuProvenance.CapacityBandClause(c.AcuUtilizationPercent, c.CpuSource);

            if (clause is not null)
            {
                parts.Add(clause);
            }
            else if (c.TotalCpuPercent.HasValue)
            {
                parts.Add($"CPU {c.TotalCpuPercent.Value:F0}%");
            }
            else if (c.CpuPercent.HasValue && c.CpuSource == FleetCpuSource.RingBuffer)
            {
                /* #7682: no host figure (SQL Server on Linux before 2025 CU1), so the reason names the SQL figure the band used. */
                parts.Add($"SQL CPU {c.CpuPercent.Value:F0}%");
            }
        }

        if (c.ThreadsSeverity >= HealthSeverity.Warning)
        {
            /* #8825: the figure that set the band, in the chip's words. Starved requests set Critical, 20 or more
               runnable tasks set Warning (ServerHealthClassifier.ThreadsSeverity), so a Warning here is the runnable count. */
            parts.Add(c.RequestsWaitingForThreads > 0
                ? $"Threads {c.RequestsWaitingForThreads} starved"
                : $"Threads {c.ThreadsWaitingForCpu ?? 0} runnable");
        }

        if (c.MemorySeverity >= HealthSeverity.Warning && c.HasMemoryPressure == true)
        {
            parts.Add($"Memory {c.MemoryWaiterCount} grant waiter{(c.MemoryWaiterCount == 1 ? "" : "s")}");
        }

        if (c.BlockingSeverity >= HealthSeverity.Warning && c.BlockingCount > 0)
        {
            /* #7444: the count, then the arm that fired the band (the longest block, the peak snapshot or the rate),
               from the classifier's own arms so the text cannot drift from the band. #3539 A3: an unrateable window
               with no wait fired prints the count alone. */
            /* #7616: the classifier names the unit and the per-hour rate a PostgreSQL card banded on. */
            parts.Add(ServerHealthClassifier.BlockingReason(c.ToHealthMetrics()));
        }

        if (c.DeadlockSeverity >= HealthSeverity.Warning && c.DeadlockCount > 0)
        {
            /* #3368: the RATE is what banded, so the reason names it. "Deadlocks 1" against a Critical band
               was the reading #3368 was filed about, and the count alone cannot say which tier it crossed —
               1 in an hour and 1 in a day are the same string. The count stays because it is the countable
               fact; the rate is added because it is the banded one. An unrateable window prints the count
               alone, which is exactly what the band had to go on. */
            parts.Add(c.DeadlockRatePerHour.HasValue
                ? $"Deadlocks {c.DeadlockCount} ({DailyHealthBandCalculator.RatePerHourText(c.DeadlockRatePerHour.Value)}/hr)"
                : $"Deadlocks {c.DeadlockCount}");
        }

        if (c.CollectorSeverity >= HealthSeverity.Warning)
        {
            /* #3539 A8d: the share is what grades the band, so the denominator is named when there is one
               — "3 of 40 collectors failing" — and the bare count stands when none was declared. */
            parts.Add(c.CollectorCount > 0
                ? $"{c.FailedCollectorCount} of {c.CollectorCount} collectors failing"
                : $"{c.FailedCollectorCount} collector{(c.FailedCollectorCount == 1 ? "" : "s")} failing");
        }

        if (c.CollectionStale)
        {
            parts.Add("collection stale");
        }

        /* #7561: the identity tile's own words. A critical column bands the server; a warning one and the two setup tiles only list it. */
        if (c.IdentityCapacity is { ColumnsAtBar: > 0 } identity)
        {
            parts.Add(ServerHealthClassifier.IdentityCapacityReason(identity.ColumnsAtBar, identity.CriticalColumns, identity.ExhaustedColumns));
        }

        /* #7647: the database-state tile's own words. A Critical state bands the server (and says so), any other deviation only lists it. */
        if (c.DatabaseStates is { DeviationCount: > 0 } databaseStates)
        {
            parts.Add(databaseStates.Reason);
        }

        if (c.AgReplicaProblems is { Count: > 0 } agProblems)
        {
            parts.Add(agProblems.Reason);
        }

        if (c.AgentAlertGaps is { Count: > 0 } gaps)
        {
            parts.Add($"Agent alerts {gaps.Count} gap{(gaps.Count == 1 ? "" : "s")}");
        }

        if (c.DatabaseProtectionOverdue is { Count: > 0 } overdue)
        {
            /* #7561: the daily email prints the same items in its own Protection section, so it leaves this clause out of its reason line. */
            if (includeProtection)
            {
                parts.Add(ServerHealthClassifier.ProtectionReason(overdue.Count));
            }
        }

        if (c.MetricCount > 0 && c.MeasuredMetricCount == 0)
        {
            /* #3539 A6: the card banded Warning because NOTHING on it was measured (OverallMetricSeverity's
               nothing-measured arm), and no per-metric clause above can fire for a card whose every band is
               Unknown — so without this the ranking would show "Needs attention" against a card that
               cannot say why. The same words the viewer's reason uses. */
            parts.Add(NoMetricMeasuredReason);
        }

        return parts.Count > 0 ? string.Join(", ", parts) : "Needs attention";
    }

    /// <summary>The reason clause for a card on which no metric was measured (#3539 A6) — the viewer's
    /// <c>FleetRollup.BuildReason</c> spells it identically, so the two surfaces read alike.</summary>
    internal const string NoMetricMeasuredReason = "no metric measured yet";

    /// <summary>The card's status word. Delegates to the one ladder every Darling surface renders (#2473):
    /// this file's own copy agreed with the WPF card, but the WPF sidebar row's copy did not, and three
    /// agreeing copies plus one that does not is still four places where the answer is decided.</summary>
    private static string StatusLabel(bool? isOnline, bool awaitingFirstCollection, bool collectionStale) =>
        ServerCollectionStatusRules.Classify(isOnline, collectionStale, awaitingFirstCollection).Word();

    /// <summary>
    /// Classifies a server's raw SERVERPROPERTY('EngineEdition') into the RELIABLE per-server platform flags the
    /// composer's D4 measure auto-greying keys on: <c>5</c> = Azure SQL Database, <c>8</c> = Azure Managed
    /// Instance (the same 5/8 classification <see cref="!:DarlingServerConnector"/> applies at connect). Any other
    /// edition — a box edition (2/3/4…), or <c>null</c> (a server the worker has not yet connected/probed) — is
    /// neither, so the composer keeps the measure badge (no signal rather than a wrong one).
    ///
    /// <para>AWS RDS and msdb access are deliberately NOT returned: unlike engine edition they are not persisted on
    /// the <c>servers</c> registry (RDS reports as an ordinary box edition, and <c>HAS_DBACCESS('msdb')</c> is
    /// probed but never stored), so there is no reliable stored signal to derive them from here.</para>
    /// </summary>
    internal static (bool IsAzureSqlDb, bool IsAzureManagedInstance) ClassifyPlatform(int? engineEdition) =>
        (engineEdition == 5, engineEdition == 8);

    /// <summary>
    /// Classifies the stored engine-kind token (V82, #2530) into the two booleans a browser actually branches
    /// on, so no consumer has to know the vocabulary's spelling. The raw token still rides on the card beside
    /// them — a UI that wants to LABEL the engine needs the word, and a UI that wants to choose a tab set
    /// needs the boolean.
    ///
    /// <para><c>null</c> — a pre-V82 row, or a server that has not connected since the rung landed — is
    /// neither, so a card with no signal renders exactly as it did before this column existed rather than
    /// claiming SQL Server on the strength of an absence. Same discipline as
    /// <see cref="ClassifyPlatform"/>'s null edition.</para>
    /// </summary>
    internal static (bool IsPostgres, bool IsAurora) ClassifyEngineKind(string? engineKind) =>
        (MonitoredEngineKind.IsPostgres(engineKind), MonitoredEngineKind.IsAurora(engineKind));

    /* ─────────────────────────── per-query readers ─────────────────────────── */

    /// <summary>The service's pause flag, and who paused collection and when when the command queue still holds that (a pause queued
    /// through the command plane, newer than any resume; the queue keeps finished commands for the command-history retention).
    /// Display only: a store that cannot answer leaves it null and the roll-up is unchanged.</summary>
    internal const string CollectionStateSql = """
        SELECT s.paused, c.command_type, c.requested_by, c.completed_at
        FROM config.config_service s
        LEFT JOIN LATERAL (
            SELECT command_type, requested_by, COALESCE(completed_at, claimed_at, created_at) AS completed_at
            FROM config.config_command
            WHERE command_type IN ('pause', 'resume') AND status = 'succeeded'
            ORDER BY command_id DESC
            LIMIT 1) c ON TRUE
        WHERE s.id = 1
        """;

    private static async Task<FleetCollectionState?> ReadCollectionStateAsync(NpgsqlDataSource postgres, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand(CollectionStateSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            var paused = !reader.IsDBNull(0) && reader.GetBoolean(0);
            if (!paused)
            {
                return new FleetCollectionState { Paused = false };
            }

            var lastWasPause = !reader.IsDBNull(1) && string.Equals(reader.GetString(1), "pause", StringComparison.Ordinal);
            return new FleetCollectionState
            {
                Paused = true,
                PausedBy = lastWasPause && !reader.IsDBNull(2) ? reader.GetString(2) : null,
                PausedUtc = lastWasPause && !reader.IsDBNull(3) ? DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Unspecified) : null,
            };
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "Fleet overview: the collection pause state could not be read; the roll-up carries none");
            return null;
        }
    }

    private static async Task<List<FleetServerRow>> ReadServersAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var rows = new List<FleetServerRow>();
        await using var command = postgres.CreateCommand(FleetServersSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new FleetServerRow(
                reader.GetInt32(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? "" : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                !reader.IsDBNull(5) && reader.GetBoolean(5),
                reader.IsDBNull(6) ? null : DateTime.SpecifyKind(reader.GetDateTime(6), DateTimeKind.Unspecified),
                reader.IsDBNull(7) ? null : reader.GetString(7),
                !reader.IsDBNull(8) && reader.GetBoolean(8)));
        }

        return rows;
    }

    private static async Task<Dictionary<int, List<FleetTag>>> ReadTagsAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var map = new Dictionary<int, List<FleetTag>>();
        await using var command = postgres.CreateCommand(FleetTagsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            if (!map.TryGetValue(serverId, out var list))
            {
                list = new List<FleetTag>();
                map[serverId] = list;
            }

            list.Add(new FleetTag
            {
                Id = reader.GetInt32(1),
                Name = reader.IsDBNull(2) ? "" : reader.GetString(2),
                Colour = reader.IsDBNull(3) ? null : reader.GetString(3),
            });
        }

        return map;
    }

    private static async Task<List<FleetTagNode>> ReadTagForestAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var forest = new List<FleetTagNode>();
        await using var command = postgres.CreateCommand(FleetTagForestSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            forest.Add(new FleetTagNode
            {
                Id = reader.GetInt32(0),
                Name = reader.IsDBNull(1) ? "" : reader.GetString(1),
                ParentId = reader.IsDBNull(2) ? null : reader.GetInt32(2),
                SortOrder = reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                Colour = reader.IsDBNull(4) ? null : reader.GetString(4),
            });
        }

        return forest;
    }

    /// <summary>The newest Agent alert capture per server in the last two hours (the collector runs every 15 minutes), one statement for the
    /// fleet (#6874): the latest capture's rows. Shaped like the other per-server reads in this file: <c>servers</c> drives a lateral that
    /// seeks <c>idx_agent_alerts_time</c> (<c>server_id, collection_time</c>) once per server for the newest capture time, then the capture's
    /// rows are read by the same index, so a fleet load never walks the 30-day table. A server whose newest capture is the all-NULL marker
    /// row has no alert_id, which is "collected, none defined". Like <see cref="FleetCpuSql"/>, it skips disabled servers and the
    /// PostgreSQL and Aurora targets (<see cref="SqlServerCollectedTargetSql"/>): they never write this table, so a lateral probe for
    /// them would be spent on every fleet read for nothing. $1 is the window start.</summary>
    internal const string FleetAgentAlertsSql = $@"
SELECT a.server_id, a.alert_id, a.alert_name, a.enabled, a.message_id, a.severity, a.has_notification, a.operator_count
FROM servers AS s
CROSS JOIN LATERAL
(
    SELECT MAX(x.collection_time) AS collection_time
    FROM collect.agent_alerts AS x
    WHERE x.server_id = s.server_id
    AND   x.collection_time >= $1
) AS n
JOIN collect.agent_alerts AS a ON a.server_id = s.server_id AND a.collection_time = n.collection_time
WHERE s.is_enabled
AND   {SqlServerCollectedTargetSql}";

    /// <summary>The Agent alert setup's gaps per server, for the servers that have any (#6874). The status itself is
    /// <see cref="AgentAlertStatus.Evaluate"/>; this only batches the read.</summary>
    internal static async Task<Dictionary<int, IReadOnlyList<FleetAgentAlertGap>>> ReadAgentAlertGapsAsync(
        NpgsqlDataSource postgres, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var facts = new Dictionary<int, List<AgentAlertFact>>();
        await using var command = postgres.CreateCommand(FleetAgentAlertsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc - AgentAlertCaptureFreshness, DateTimeKind.Unspecified));
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                var serverId = reader.GetInt32(0);
                if (!facts.TryGetValue(serverId, out var list))
                {
                    facts[serverId] = list = new List<AgentAlertFact>();
                }

                if (reader.IsDBNull(1))
                {
                    continue; // the marker row: a capture with no alert
                }

                int? OptInt(int i) => reader.IsDBNull(i) ? null : reader.GetInt32(i);
                list.Add(new AgentAlertFact(
                    reader.GetInt32(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.IsDBNull(3) ? null : reader.GetBoolean(3),
                    null, OptInt(4), OptInt(5), null, null, null, null, null, null, null, null, OptInt(6), OptInt(7), null, null));
            }
        }

        /* #11361: the servers the Severe Error alert covers now, from the one resolver the tab, the chip and get_agent_alerts use. */
        var covered = facts.Count == 0
            ? new HashSet<int>()
            : await SevereErrorCoverage.ReadCoveredServerIdsAsync(postgres, nowUtc, null, McpCommandDeadlines.ReadSeconds, cancellationToken);
        var map = new Dictionary<int, IReadOnlyList<FleetAgentAlertGap>>();
        foreach (var (serverId, list) in facts)
        {
            var status = AgentAlertStatus.Evaluate(list, covered.Contains(serverId));
            if (status.Gaps.Count > 0)
            {
                map[serverId] = status.Gaps.Select(g => new FleetAgentAlertGap(g.Code, g.Message)).ToList();
            }
        }

        return map;
    }

    /// <summary>How old the newest Agent alert capture may be and still count (#6874): eight passes of the 15-minute collector.</summary>
    internal static readonly TimeSpan AgentAlertCaptureFreshness = DarlingAgentAlertReader.FreshCaptureWindow;

    /// <summary>The newest database protection capture per server inside <see cref="DatabaseProtectionBands.CaptureFreshness"/>, one statement for the
    /// fleet (#6873). Shaped like the other per-server reads in this file: <c>servers</c> drives a lateral that seeks
    /// <c>idx_database_protection_time</c> (<c>server_id, collection_time</c>) once per server for the newest capture time, then the capture's
    /// rows are read by the same index. The table is a plain table with <c>server_id</c> leading its index, so a predicate on <c>collection_time</c>
    /// alone has no range seek on it and, on a runtime without index skip scan, walks every retained row on each fleet roll-up. Measured on
    /// PostgreSQL 18 over 3.24M rows (50 servers, 30 databases, hourly for 90 days): 50 index-only seeks for the newest times plus 50 seeks for the
    /// capture rows, about 1.0 to 1.4 ms and 1,516 buffer hits. The time-only shape was 1.9 to 2.7 ms there, and only that fast because PostgreSQL 18
    /// skips ahead through the leading column. The <c>WHERE</c> after the lateral is the one the other per-server laterals carry
    /// (<see cref="SqlServerCollectedTargetSql"/>, #3895): it skips PostgreSQL and Aurora targets, which never write this SQL Server-only table,
    /// and disabled servers, so neither pays a lateral probe on each fleet read. #10163: the window function takes the newest backup across the rows of one
    /// group database id (the newest capture of each replica, so a replica older than $1 is not in it), see <see cref="DarlingDatabaseProtectionReader.RolledColumnsSql"/>;
    /// a row with no group id gets NULL there and keeps its own times. $1 is the window start.</summary>
    internal const string FleetDatabaseProtectionSql = $@"
SELECT r.server_id, r.collection_time,{DarlingDatabaseProtectionReader.RolledColumnsSql}
FROM (
    SELECT d.*,
           CASE WHEN d.group_database_id IS NOT NULL THEN MAX(d.last_full_backup_time) OVER (PARTITION BY d.group_database_id) END AS group_full_time,
           CASE WHEN d.group_database_id IS NOT NULL THEN MAX(d.last_log_backup_time) OVER (PARTITION BY d.group_database_id) END AS group_log_time
    FROM servers AS s
    CROSS JOIN LATERAL
    (
        SELECT MAX(x.collection_time) AS collection_time
        FROM collect.database_protection AS x
        WHERE x.server_id = s.server_id
        AND   x.collection_time >= $1
    ) AS n
    JOIN collect.database_protection AS d ON d.server_id = s.server_id AND d.collection_time = n.collection_time
    WHERE s.is_enabled
    AND   {SqlServerCollectedTargetSql}
) AS r";

    /// <summary>The overdue facts per server, for the servers that have any (#6873). The judgment is
    /// <see cref="DatabaseProtectionBands.OverdueFacts"/>, the one the alerts, the tool and the Viewer use; this only batches the read.
    /// A platform-managed server has none, by that judgment.</summary>
    internal static async Task<Dictionary<int, IReadOnlyList<FleetDatabaseProtectionOverdue>>> ReadDatabaseProtectionOverdueAsync(
        NpgsqlDataSource postgres, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var captures = await ReadDatabaseProtectionCapturesAsync(postgres, nowUtc, cancellationToken);
        var map = new Dictionary<int, IReadOnlyList<FleetDatabaseProtectionOverdue>>();
        /* #7611: each database is judged against its own ages, the same resolution the alerts, the tool and the Viewer use. */
        var resolverFor = captures.Count > 0
            ? await DatabaseProtectionThresholdSettings.ReadFleetAsync(postgres, McpCommandDeadlines.ReadSeconds, cancellationToken)
            : null;
        foreach (var (serverId, (at, facts)) in captures)
        {
            var overdue = DatabaseProtectionBands.OverdueFacts(facts, at, resolverFor!(serverId).ForDatabase);
            if (overdue.Count > 0)
            {
                map[serverId] = overdue.Select(o => new FleetDatabaseProtectionOverdue(
                    o.Kind, o.Database, o.State, o.Age is { } age ? (long)age.TotalSeconds : null, o.Label + ": " + o.Text)).ToList();
            }
        }

        return map;
    }

    /// <summary>The newest capture per server and its facts, as stored (#8865: split from the banding so a test can see what the fleet read carries),
    /// without the databases on each server's Excluded Databases list (#10465, <see cref="DarlingDatabaseProtectionReader.WithoutExcluded"/>, the
    /// filter the one-server read applies). A server whose list leaves none of its databases keeps its entry with no facts.</summary>
    internal static async Task<Dictionary<int, (DateTime At, List<DatabaseProtectionFact> Facts)>> ReadDatabaseProtectionCapturesAsync(
        NpgsqlDataSource postgres, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var captures = new Dictionary<int, (DateTime At, List<DatabaseProtectionFact> Facts)>();
        await using var command = postgres.CreateCommand(FleetDatabaseProtectionSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp,
            DateTime.SpecifyKind(nowUtc - DatabaseProtectionBands.CaptureFreshness, DateTimeKind.Unspecified));
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                var serverId = reader.GetInt32(0);
                if (!captures.TryGetValue(serverId, out var capture))
                {
                    captures[serverId] = capture = (DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc), new List<DatabaseProtectionFact>());
                }

                string? Text(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
                DateTime? Time(int i) => reader.IsDBNull(i) ? null : reader.GetDateTime(i);
                bool? Flag(int i) => reader.IsDBNull(i) ? null : reader.GetBoolean(i);
                int? Count(int i) => reader.IsDBNull(i) ? null : reader.GetInt32(i);
                /* #8865: the error log facts (V278), NULL on a row written before it. */
                capture.Facts.Add(new DatabaseProtectionFact(
                    Text(2) ?? string.Empty, Text(3), Text(4), Time(5), Text(6), Text(7),
                    Time(8), Text(9), Time(10), Text(11), Time(12), Text(13),
                    Text(14), Text(15), Text(16), Flag(17), Text(18), Count(19), Time(20), Text(21), Count(22), Flag(23)));
            }
        }

        if (captures.Count == 0)
        {
            return captures;
        }

        var excluded = await DarlingDatabaseProtectionReader.ReadFleetExcludedAsync(postgres, McpCommandDeadlines.ReadSeconds, cancellationToken);
        foreach (var (serverId, list) in excluded)
        {
            if (captures.TryGetValue(serverId, out var capture))
            {
                captures[serverId] = (capture.At, DarlingDatabaseProtectionReader.WithoutExcluded(capture.Facts, list));
            }
        }

        return captures;
    }

    private static async Task<Dictionary<int, CpuRow>> ReadCpuAsync(NpgsqlDataSource postgres, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var map = new Dictionary<int, CpuRow>();
        await using var command = postgres.CreateCommand(FleetCpuSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        /* Naive UTC at the bind, as ReadPgCpuAsync does (#7196). The cutoff is now minus the larger of the
           freshness floor and twice the server's own cpu_utilization interval, worked out in the statement. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(nowUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(CpuReadingFreshnessSql.FloorMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            map[reader.GetInt32(0)] = new CpuRow(
                reader.IsDBNull(1) ? null : Convert.ToDouble(reader.GetValue(1)),
                reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2)));
        }

        return map;
    }

    /// <summary>The newest current Performance Insights reading per PostgreSQL/Aurora target (#3267/#3281)
    /// — the raw CPU and, from the same row, the capacity headroom the band reads. No entry for a server
    /// without one, so the caller's miss is an absent key rather than a zero; within an entry each figure
    /// is independently nullable, so a card can have a current CPU reading and no capacity sample.</summary>
    private static async Task<Dictionary<int, PgCpuRow>> ReadPgCpuAsync(NpgsqlDataSource postgres, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var map = new Dictionary<int, PgCpuRow>();
        /* One connection for both reads: every fleet read holds one pooled connection, so a pool of one still answers. */
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using (var command = new NpgsqlCommand(FleetPgCpuSql, connection))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            /* Naive UTC at the bind, matching every other comparison against the store's naive `timestamp`
               columns: Kind=Utc is not rejected, Npgsql infers `timestamptz` and PostgreSQL zone-shifts it. */
            command.Parameters.AddWithValue(
                DateTime.SpecifyKind(nowUtc - DarlingPgCpuUtilizationReader.Freshness, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                map[reader.GetInt32(0)] = new PgCpuRow(
                    reader.IsDBNull(1) ? null : Convert.ToDouble(reader.GetValue(1)),
                    reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2)),
                    reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3)),
                    HasCapacityHistory: reader.GetBoolean(4));
            }
        }

        /* #12100: a self-hosted target has no Performance Insights row; its host CPU and memory come from pg_host_stats. */
        await using var hostCommand = new NpgsqlCommand(FleetPgHostSql, connection);
        hostCommand.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        hostCommand.Parameters.AddWithValue(
            DateTime.SpecifyKind(nowUtc - DarlingPgCpuUtilizationReader.Freshness, DateTimeKind.Unspecified));
        await using var hostReader = await hostCommand.ExecuteReaderAsync(cancellationToken);
        while (await hostReader.ReadAsync(cancellationToken))
        {
            var serverId = hostReader.GetInt32(0);
            if (map.ContainsKey(serverId)) continue;
            map[serverId] = new PgCpuRow(
                null, null, null,
                hostReader.IsDBNull(1) ? null : Convert.ToDouble(hostReader.GetValue(1)),
                hostReader.IsDBNull(2) ? null : Convert.ToDouble(hostReader.GetValue(2)) / (1024.0 * 1024.0));
        }

        return map;
    }

    private static async Task<Dictionary<int, MemoryRow>> ReadMemoryAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var map = new Dictionary<int, MemoryRow>();
        await using var command = postgres.CreateCommand(FleetMemorySql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            map[reader.GetInt32(0)] = new MemoryRow(
                reader.IsDBNull(1) ? null : Convert.ToDouble(reader.GetValue(1)),
                reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2)));
        }

        return map;
    }

    private static async Task<Dictionary<int, MemoryPressureRow>> ReadMemoryPressureAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var map = new Dictionary<int, MemoryPressureRow>();
        await using var command = postgres.CreateCommand(FleetMemoryPressureSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            map[reader.GetInt32(0)] = new MemoryPressureRow(
                reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
                reader.IsDBNull(4) ? null : Convert.ToDouble(reader.GetValue(4)));
        }

        return map;
    }

    private static async Task<Dictionary<int, ThreadsRow>> ReadThreadsAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        var map = new Dictionary<int, ThreadsRow>();
        await using var command = postgres.CreateCommand(FleetThreadsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            map[reader.GetInt32(0)] = new ThreadsRow(
                reader.IsDBNull(1) ? null : Convert.ToInt32(reader.GetValue(1)),
                reader.IsDBNull(2) ? null : Convert.ToInt32(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0 : Convert.ToInt32(reader.GetValue(3)),
                reader.IsDBNull(4) ? 0 : Convert.ToInt64(reader.GetValue(4)));
        }

        return map;
    }

    /// <summary>An Azure SQL Database <c>master</c> target sees every database on the logical server, and the ones
    /// monitored as their own targets show the same events on their own cards. For those masters only, this replaces
    /// the extended-event blocking count and max wait and the deadlock count with the scoped reads the analysis and
    /// the alert sweep use, so the header totals, the bands and the needs-attention list count each event once.
    /// The deadlock <c>last_seen</c> is scoped the same way, to the newest deadlock the count includes, so a
    /// master with none of its own shows none instead of a separately monitored database's time. The DMV fields are
    /// left alone (the DMV arm and the extended-event fallback rule are unchanged). Servers that are not edition 5,
    /// and masters with no separately monitored database, keep the counts and times the fleet reads gave them.
    /// The resolver is asked once per edition-5 server, not once per fleet server.
    ///
    /// <para><b>A failed lookup leaves that master's row unscoped.</b> The scope is a refinement of counts the
    /// fleet reads already produced, so a throw from the resolver or from a scoped read keeps the master's own
    /// unscoped row (and logs which server) instead of failing the whole roll-up; the analysis service degrades
    /// the same way. Both scoped reads finish before either row is replaced, so a master is never left half
    /// scoped. A cancellation still propagates.</para></summary>
    private static async Task ScopeAzureMasterRowsAsync(
        NpgsqlDataSource postgres,
        IReadOnlyList<FleetServerRow> servers,
        Dictionary<int, BlockingRow> blocking,
        Dictionary<int, DeadlockRow> deadlocks,
        DateTime startUtc,
        DateTime endUtc,
        Func<int, CancellationToken, Task<IReadOnlyList<string>?>> separatelyMonitored,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        foreach (var server in servers)
        {
            if (server.EngineEdition != 5 || MonitoredEngineKind.IsPostgres(server.EngineKind)) continue;

            try
            {
                var separate = await separatelyMonitored(server.ServerId, cancellationToken);
                if (separate is null || separate.Count == 0) continue;

                await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
                var (deadlockCount, deadlockLastSeen) = await PgFactCollector.CountAndNewestDeadlocksSkippingSeparateAsync(
                    connection, server.ServerId, startUtc, endUtc, separate, cancellationToken, McpCommandDeadlines.ReadSeconds);

                /* #7028: the band row comes from its own scoped statement (the per-hour choice and the snapshot arm
                   cannot be rebuilt from the analysis fact's whole-window XE totals, which stay as they are). */
                var scopedBand = await ReadAzureMasterBandRowAsync(
                    connection, server.ServerId, startUtc, endUtc, separate, cancellationToken);
                blocking[server.ServerId] = scopedBand;
                deadlocks.TryGetValue(server.ServerId, out var currentDeadlock);
                deadlocks[server.ServerId] = currentDeadlock with
                {
                    Count = (int)Math.Min(deadlockCount, int.MaxValue),
                    LastSeen = deadlockLastSeen,
                };
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(ex,
                    "Could not scope the blocking and deadlock counts of server {ServerId} to its own databases; using the unscoped counts",
                    server.ServerId);
            }
        }
    }

    /// <summary>One Azure master's extended-event blocking count and max wait, and deadlock count, for
    /// <paramref name="startUtc"/>..<paramref name="endUtc"/>, skipping the events of the databases in
    /// <paramref name="separate"/>. <paramref name="DeadlockLastSeen"/> is the newest of the deadlocks that count, or
    /// null when none does.</summary>
    internal readonly record struct AzureMasterScopedCounts(
        int XeCount, long XeMaxWait, int DeadlockCount, DateTime? DeadlockLastSeen);

    /// <summary>The scoped reads behind <see cref="ScopeAzureMasterRowsAsync"/>, shared with the per-server summary
    /// (<c>get_server_summary</c>) so the two surfaces count a master's events with the same statements.</summary>
    internal static async Task<AzureMasterScopedCounts> ReadAzureMasterScopedCountsAsync(
        NpgsqlDataSource postgres,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        IReadOnlyList<string> separate,
        CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);

        var xeCount = 0;
        long xeMaxWait = 0;
        await using (var command = new NpgsqlCommand(PgFactCollector.BlockingSqlSkippingSeparate, connection)
        { CommandTimeout = McpCommandDeadlines.ReadSeconds })
        {
            command.Parameters.AddWithValue(serverId);
            AddTimestamp(command, startUtc);
            AddTimestamp(command, endUtc);
            command.Parameters.AddWithValue(separate.ToArray());
            AddTimestamp(command, EventWindowFloor.For(startUtc));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                xeCount = reader.IsDBNull(0) ? 0 : (int)Math.Min(Convert.ToInt64(reader.GetValue(0)), int.MaxValue);
                xeMaxWait = reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2));
            }
        }

        var (deadlockCount, deadlockLastSeen) = await PgFactCollector.CountAndNewestDeadlocksSkippingSeparateAsync(
            connection, serverId, startUtc, endUtc, separate, cancellationToken, McpCommandDeadlines.ReadSeconds);
        return new AzureMasterScopedCounts(xeCount, xeMaxWait, (int)Math.Min(deadlockCount, int.MaxValue), deadlockLastSeen);
    }

    private static async Task<Dictionary<int, BlockingRow>> ReadBlockingAsync(
        NpgsqlDataSource postgres, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var map = new Dictionary<int, BlockingRow>();
        await using var command = postgres.CreateCommand(FleetBlockingSqlFor(endUtc - startUtc));
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddTimestamp(command, EventWindowFloor.For(startUtc));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            map[reader.GetInt32(0)] = ReadBandRow(reader);
        }

        return map;
    }

    /// <summary>The columns of <see cref="FleetBlockingSql"/> as a card's blocking row (#7028): server_id, band_count,
    /// band_max_wait, peak_snapshot_wait_ms.</summary>
    private static BlockingRow ReadBandRow(NpgsqlDataReader reader) => new(
        0, 0, 0, 0,
        BandCount: reader.IsDBNull(1) ? 0 : (int)Math.Min(Convert.ToInt64(reader.GetValue(1)), int.MaxValue),
        BandMaxWait: reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
        PeakSnapshotWaitMs: reader.IsDBNull(3) ? null : (long)Math.Round(Convert.ToDouble(reader.GetValue(3))));

    /// <summary>One Azure master's blocking row for the band, with the blocked-process reports of the databases
    /// monitored as their own targets left out (#7028, <see cref="AzureMasterBlockingBandSql"/>). A server with no
    /// blocking in the window gets an empty row, not the unscoped one. It runs on the caller's open connection, so the step
    /// holds one pooled connection (#12020).</summary>
    private static async Task<BlockingRow> ReadAzureMasterBandRowAsync(
        NpgsqlConnection connection, int serverId, DateTime startUtc, DateTime endUtc,
        IReadOnlyList<string> separate, CancellationToken cancellationToken)
    {
        var sql = AzureMasterBlockingBandSql(endUtc - startUtc <= TimeSpan.FromHours(1));
        await using var command = new NpgsqlCommand(sql, connection)
        { CommandTimeout = McpCommandDeadlines.ReadSeconds };
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddTimestamp(command, EventWindowFloor.For(startUtc));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(separate.ToArray());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? ReadBandRow(reader)
            : new BlockingRow(0, 0, 0, 0, BandCount: 0, BandMaxWait: 0, PeakSnapshotWaitMs: null);
    }

    /// <summary>
    /// The store's deadlock-rate tiers (#3368, V120), or the shipped pair when the row is absent.
    ///
    /// <para><b>A missing row falls back rather than failing.</b> <c>config_alert_settings</c> is a
    /// singleton seeded on first worker start, so a store read before that has no row — and the fleet
    /// roll-up is a READ that must still answer. The shipped pair is what such a store would seed anyway,
    /// so the fallback is the store's own future value, not a guess.</para>
    ///
    /// <para>Values come back RAW; <see cref="DeadlockRateThresholds"/> clamps on read, so a hand-edited
    /// row cannot drive a nonsense threshold and the roll-up reports the tier it actually used.</para>
    /// </summary>
    private static async Task<DeadlockRateThresholds> ReadDeadlockRateThresholdsAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(FleetDeadlockRateThresholdSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (await reader.ReadAsync(cancellationToken))
        {
            return new DeadlockRateThresholds(reader.GetDouble(0), reader.GetDouble(1));
        }

        return DeadlockRateThresholds.Default;
    }

    private static async Task<Dictionary<int, DeadlockRow>> ReadDeadlocksAsync(
        NpgsqlDataSource postgres, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var map = new Dictionary<int, DeadlockRow>();
        await using var command = postgres.CreateCommand(FleetDeadlockSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddTimestamp(command, EventWindowFloor.For(startUtc));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            map[reader.GetInt32(0)] = new DeadlockRow(
                reader.IsDBNull(1) ? 0 : Convert.ToInt32(reader.GetValue(1)),
                reader.IsDBNull(2) ? null : reader.GetDateTime(2));
        }

        return map;
    }

    /// <summary>The PostgreSQL twin of <see cref="ReadDeadlocksAsync"/> (#3539) — same carrier, same window,
    /// the engine's own counter behind it. Read for the whole fleet in one pass like every other per-metric
    /// read here; a SQL Server has no row in <c>pg_database_stats</c> and simply does not appear.</summary>
    /// <summary>#7616: the blocking captures per PostgreSQL target in the window, through the one reader the Blocking tab and
    /// the PostgreSQL blocking tool use. A target with no capture has no entry.</summary>
    private static Task<Dictionary<int, DarlingPgBlockingReader.PgBlockingCaptureCounts>> ReadPgBlockingAsync(
        NpgsqlDataSource postgres, List<FleetServerRow> servers, DateTime windowStartUtc, DateTime windowEndUtc, CancellationToken cancellationToken)
    {
        var ids = servers.Where(s => ClassifyEngineKind(s.EngineKind).IsPostgres).Select(s => s.ServerId).ToArray();
        return DarlingPgBlockingReader.GetPgBlockingCaptureCountsByServerAsync(postgres, ids, windowStartUtc, windowEndUtc, cancellationToken);
    }

    private static async Task<Dictionary<int, PgDeadlockRow>> ReadPgDeadlocksAsync(
        NpgsqlDataSource postgres, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var map = new Dictionary<int, PgDeadlockRow>();
        await using var command = postgres.CreateCommand(FleetPgDeadlockSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* The SUM comes back as bigint; the card's count is an int like the SQL Server arm's. A window
               whose clamped deadlock differences overflow int is not a reading this card can render either
               way, so saturate rather than wrap - a wrapped count could band a catastrophe Healthy. */
            var count = reader.IsDBNull(1) ? 0L : Convert.ToInt64(reader.GetValue(1));
            map[reader.GetInt32(0)] = new PgDeadlockRow(
                (int)Math.Min(count, int.MaxValue),
                reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                reader.IsDBNull(3) ? 0L : Convert.ToInt64(reader.GetValue(3)));
        }

        return map;
    }

    /// <summary>One <see cref="LastCollectionRow"/> per enabled registry server, INCLUDING the ones whose
    /// window holds nothing (#3935): their row is the read's positive report that it looked and found none,
    /// which is what <see cref="ClassifyWindowedFreshness"/> needs before it may call a server Offline.</summary>
    internal static async Task<Dictionary<int, LastCollectionRow>> ReadLastCollectionAsync(NpgsqlDataSource postgres, DateTime now, ILogger? logger, CancellationToken cancellationToken)
    {
        var map = new Dictionary<int, LastCollectionRow>();
        /* The first read is closed (reader, command, and with them its pooled connection) before the older-collection read opens
           its own, so one read never holds two pooled connections while it waits for the second: concurrent polls that each
           held one and waited for another could exhaust the pool and answer 503. The fleet overview runs three groups of reads
           side by side (#12020), so a call holds at most one connection per group, three in all, and this rule holds inside each. */
        {
            await using var command = postgres.CreateCommand(FleetLastCollectionSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            AddTimestamp(command, LastCollectionWindowStart(now));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                map[reader.GetInt32(0)] = new LastCollectionRow(
                    reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                    reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                    Attempted: reader.GetBoolean(3));
            }
        }

        /* W1b: a server the window held nothing for gets its real last collection from one more, index-backed read, run
           only when there is such a server. A failed read leaves the card as it was: the bound text, never a wrong age.
           The answer is cached per server for OlderCollectionCacheMinutes: while a server stays dark its older collection
           cannot change (the 48 h read takes over the moment rows return), so the read never runs on every poll. */
        var cache = OlderCollectionCache.GetOrCreateValue(postgres);
        foreach (var id in map.Where(kv => kv.Value.LastCollection is not null).Select(kv => kv.Key))
        {
            /* A server with rows is not dark: forget its entry, so a later dark spell reads fresh. */
            cache.TryRemove(id, out _);
        }

        var dark = map.Where(kv => kv.Value.LastCollection is null).Select(kv => kv.Key).ToList();
        var toRead = new List<int>();
        foreach (var id in dark)
        {
            if (cache.TryGetValue(id, out var cached) && now - cached.ReadAt < OlderCollectionCacheTtl)
            {
                if (cached.Older is { } older) map[id] = map[id] with { OlderCollection = older };
            }
            else
            {
                toRead.Add(id);
            }
        }

        if (toRead.Count > 0)
        {
            try
            {
                var found = new Dictionary<int, DateTime>();
                await using (var older = postgres.CreateCommand(FleetOlderCollectionSql))
                {
                    older.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                    older.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = toRead.ToArray() });
                    AddTimestamp(older, LastCollectionWindowStart(now));
                    await using var olderReader = await older.ExecuteReaderAsync(cancellationToken);
                    while (await olderReader.ReadAsync(cancellationToken))
                    {
                        var id = olderReader.GetInt32(0);
                        if (olderReader.IsDBNull(1) || !map.ContainsKey(id)) continue;
                        found[id] = olderReader.GetDateTime(1);
                    }
                }

                foreach (var id in toRead)
                {
                    DateTime? olderCollection = found.TryGetValue(id, out var value) ? value : null;
                    cache[id] = new OlderCollectionEntry(now, olderCollection);
                    if (olderCollection is { } at) map[id] = map[id] with { OlderCollection = at };
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* Display only: the card falls back to the bound sentence, and nothing is cached, so the next poll tries again. */
                logger?.LogWarning(ex, "Fleet overview: the last collection of {Count} offline server(s) could not be read; their cards keep the two-day bound", toRead.Count);
            }
        }

        return map;
    }

    /// <summary>How long a dark server's older-collection answer is reused (W1b). The value cannot change while the server stays
    /// dark; it is dropped as soon as the server shows rows again.</summary>
    internal const int OlderCollectionCacheMinutes = 15;

    private static readonly TimeSpan OlderCollectionCacheTtl = TimeSpan.FromMinutes(OlderCollectionCacheMinutes);

    private sealed record OlderCollectionEntry(DateTime ReadAt, DateTime? Older);

    /// <summary>Per store (the data source), then per server id: the cached older-collection answer. A table keyed on the data source
    /// object keeps two stores that reuse a server id (tests, a rebind) from sharing an answer.</summary>
    private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<NpgsqlDataSource, System.Collections.Concurrent.ConcurrentDictionary<int, OlderCollectionEntry>> OlderCollectionCache = new();

    /// <summary>Reads the cross-server 7-day collector health and counts each server's HEALTHY / FAILING
    /// collectors through the shared <see cref="CollectorHealth.HealthStatus"/> banding, plus (#3819) the
    /// ones that stopped producing, off <see cref="CollectorHealth.RegressedFromProductive"/> rather than
    /// off a band.</summary>
    private static async Task<Dictionary<int, CollectorCounts>> ReadFailingCollectorCountsAsync(
        NpgsqlDataSource postgres, DateTime now, CancellationToken cancellationToken)
    {
        var counts = new Dictionary<int, CollectorCounts>();
        /* #4999: every collector is banded against the interval it is scheduled at on ITS server, the one the
           per-server get_collection_health read judges it by, so the roll-up and that read cannot disagree about a
           collector an operator moved off its shipped cadence. The schedule table is sparse and read once here, before
           the health statement's reader opens, so one read never holds two connections; a server's rows are
           picked out of it once, the first time that server appears. A read that fails leaves every row on its
           shipped cadence, as the per-server read does. */
        var scheduleOverrides = await DarlingDataReader.ReadScheduleOverridesAsync(postgres, null, cancellationToken);
        var overridesByServer = new Dictionary<int, IReadOnlyList<ScheduleOverride>>();
        /* #6828: the servers that report Always On off, read once here for the same one-connection reason. get_collection_health lists
           a HEALTHY Always On collector there as not_collected, so the tally counts it there too and not as healthy. */
        var alwaysOnOffServers = await FleetAlwaysOnOff.ReadAsync(postgres, McpCommandDeadlines.ReadSeconds, cancellationToken);
        /* #6912: the collectors each server's engine does not run. Their older logged runs stay in the window, so they count as not
           collected here, as get_collection_health lists them. */
        var engineGatedServers = await FleetEngineGatedCollectors.ReadAsync(postgres, McpCommandDeadlines.ReadSeconds, cancellationToken);
        /* #3893 arm 2, #4477: the composed read (hourly aggregate + raw head slice + any hole hours read raw
           alongside it) when the guard passes, else the raw scan. Same fourteen ordinals either way, so
           everything below is shared. */
        var windowStart = DateTime.SpecifyKind(now.AddDays(-7), DateTimeKind.Unspecified);
        var headEnd = CeilingHour(windowStart);
        var plan = await CollectionHealthRollupPlanAsync(postgres, headEnd, cancellationToken);
        var composedSql = plan.Usable ? CollectionHealthRollupSupport.ComposeFleetSql(FleetCollectionHealthSql, plan.HoleHours) : null;
        var rows = new List<(int ServerId, CollectorHealth Health)>();
        {
            /* #8570: the read runs in a short transaction of its own with a larger work_mem (as #5812 does), so a store left at the
               4 MB default does not pick a sort-based aggregate for the grouping; the scope is disposed after the reader closes. */
            await using var workMemScope = await CollectionHealthRollupSupport.OpenWorkMemReadAsync(postgres, McpCommandDeadlines.ReadSeconds, cancellationToken);
            await using var command = workMemScope.CreateCommand(composedSql ?? FleetCollectionHealthSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            AddTimestamp(command, windowStart);
            if (plan.Usable)
            {
                AddTimestamp(command, headEnd);
                if (plan.HoleHours.Count > 0)
                {
                    command.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = plan.HoleHours as DateTime[] ?? plan.HoleHours.ToArray() });
                }
            }
            await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                while (await reader.ReadAsync(cancellationToken))
                {
                    var serverId = reader.GetInt32(0);
                    if (!overridesByServer.TryGetValue(serverId, out var serverOverrides))
                    {
                        serverOverrides = scheduleOverrides.Where(o => o.ServerId is null || o.ServerId == serverId).ToList();
                        overridesByServer[serverId] = serverOverrides;
                    }

                    rows.Add((serverId, MapFleetHealthRow(reader, serverId, serverOverrides)));
                }
            }
        }

        /* #5666: the plain aggregates above cannot see a collector's newest runs, so a collector that recovered
           would band WARNING here beside a server tab that says HEALTHY. The streak is read for only the rows whose
           band it could change, in ONE follow-up statement after the aggregate's reader has closed (one
           connection at a time), and not at all when no row needs it. The aggregate itself stays plain: no
           fleet-wide sort of a week of collection_log in front of its GROUP BY (#3735). */
        await ApplyTrailingSuccessRunsAsync(postgres, rows, windowStart, cancellationToken);
        await ApplyObservedQuietRunsAsync(postgres, rows, windowStart, now, cancellationToken);

        foreach (var (serverId, health) in rows)
        {
            counts.TryGetValue(serverId, out var existing);
            var engineGated = engineGatedServers.TryGetValue(serverId, out var gatedNames) && gatedNames.Contains(health.CollectorName);
            counts[serverId] = AddCollector(existing, health, alwaysOnOffServers.Contains(serverId), engineGated);
        }

        return counts;
    }

    /// <summary>
    /// One collector row added to a server's running counts: the band tally, the regression count and the two deadlock-source bands. The
    /// pure step of <see cref="ReadFailingCollectorCountsAsync"/>, so a test drives it without a store.
    /// </summary>
    /// <param name="existing">The server's counts so far (<c>default</c> for its first row).</param>
    /// <param name="health">The collector's 7-day aggregate.</param>
    /// <param name="alwaysOnOff">The server reports Always On off (#6828).</param>
    /// <param name="engineGated">#6912: the collector does not run on the server's engine.</param>
    internal static CollectorCounts AddCollector(CollectorCounts existing, CollectorHealth health, bool alwaysOnOff, bool engineGated)
    {
        var status = health.HealthStatus;
        /* #6828: one tally for every count surface (CollectorHealthClassifier.BandTally). A WARNING collector is not healthy, and a
           HEALTHY Always On collector on a server with Always On off is not collected. */
        var tally = new CollectorHealthClassifier.BandTally(existing.Healthy, existing.Warning, existing.Failing, existing.NotCollected, existing.NoPermission, existing.Total)
            .Add(health.CollectorName, status, alwaysOnOff, engineGated);
        return new CollectorCounts(
            tally.Healthy,
            tally.Failing,
            /* #3539 A8d: every banded row, whatever its band — the share's denominator. */
            tally.Total,
            /* #3819: counted off the PREDICATE rather than off the band, and the two are not the same
               population. The band floor only moves a row that would have read HEALTHY; a collector
               whose success clock has already run out reads FAILING and is regressed as well. Keyed
               on the band, this count would go quiet exactly when the regression got worse.

               #3885: the SAME count, now over both regression classes -- stopped SKIPPING and stopped
               PRODUCING -- through the row's one AnyRegression member. One number, because an install
               countersign reads it as "collectors that stopped doing what they used to do" and a second
               parallel count would have to be learned, added, and never confused with the first. The
               two predicates are disjoint by construction (one needs the newest run to be a skip, the
               other needs it to be a success), so nothing is double-counted. */
            existing.Regressed + (health.AnyRegression && !engineGated ? 1 : 0),
            /* #3017: the ONE collector per engine whose band the deadlock total's coverage turns on,
               kept alongside the Healthy/Failing tallies because it comes out of the same aggregate —
               no extra round trip, which is what keeps this reader's fan-out bounded. Named from the
               collector rather than as a literal so a rename cannot leave this silently matching
               nothing and reporting every server uncovered. Both engines' bands are kept on every
               server because this aggregate does not know the engine; BuildCard picks. */
            /* #6912: a deadlocks collector the engine does not run left its old rows in the window, and their stale band would read as a deadlock
               capture the card could trust. Gated, it reads as a target with no deadlock capture: no band, the same null a server with no
               row in the window has, which the card classifies as a silent collector rather than a read one. */
            string.Equals(health.CollectorName, DeadlocksCollector.Instance.Name, StringComparison.Ordinal)
                ? (engineGated ? null : status)
                : existing.DeadlockBand,
            string.Equals(health.CollectorName, PgDatabaseStatsCollector.Instance.Name, StringComparison.Ordinal)
                ? status
                : existing.PgDeadlockBand,
            tally.Warning,
            tally.NotCollected,
            tally.NoPermission);
    }

    /// <summary>
    /// #5666: sets <see cref="CollectorHealth.TrailingSuccessRuns"/> on the rows whose band the newest runs could change
    /// (<see cref="CollectorHealthClassifier.RecoveryCouldChangeBand"/>), through
    /// <see cref="CollectorTrailingRuns"/>, the one definition of the streak the per-server read shares. Runs no statement
    /// when no row needs it. A row left unset keeps 0, which is the right value for it: its band does not turn on the streak.
    /// </summary>
    internal static async Task ApplyTrailingSuccessRunsAsync(
        NpgsqlDataSource postgres,
        IReadOnlyList<(int ServerId, CollectorHealth Health)> rows,
        DateTime windowStart,
        CancellationToken cancellationToken)
    {
        var pairs = new List<(int ServerId, string CollectorName)>();
        foreach (var (serverId, h) in rows)
        {
            if (h.RecoveryCouldChangeBand)
            {
                pairs.Add((serverId, h.CollectorName));
            }
        }

        if (pairs.Count == 0)
        {
            return;
        }

        var streaks = await CollectorTrailingRuns.ReadAsync(
            postgres, pairs, windowStart, McpCommandDeadlines.ReadSeconds, cancellationToken);
        foreach (var (serverId, h) in rows)
        {
            if (streaks.TryGetValue((serverId, h.CollectorName), out var streak))
            {
                h.TrailingSuccessRuns = streak;
            }
        }
    }

    /// <summary>
    /// #7242: sets the EXACT <see cref="CollectorHealth.TrailingZeroRowSuccessRuns"/> and the <see cref="CollectorHealth.ObservedQuietGaps"/>
    /// on the rows the activity quiet bar turns on (<see cref="CollectorHealthClassifier.NeedsObservedQuietRuns"/>), through
    /// <see cref="CollectorObservedQuietRuns"/>. The estimate the aggregate allows divides elapsed time by the cadence, which hands the
    /// wall clock back, hours the service was stopped included, and the bar is measured in observed time. Also the per-server read's
    /// step, where the run count is already exact and a row with no break time has it looked up. Runs no statement when no row needs
    /// it, so a busy fleet pays nothing.
    /// </summary>
    internal static async Task ApplyObservedQuietRunsAsync(
        NpgsqlDataSource postgres,
        IReadOnlyList<(int ServerId, CollectorHealth Health)> rows,
        DateTime windowStart,
        DateTime nowUtc,
        CancellationToken cancellationToken)
    {
        var requests = new List<(int ServerId, string CollectorName, DateTime? BreakTime)>();
        foreach (var (serverId, h) in rows)
        {
            if (CollectorHealthClassifier.NeedsObservedQuietRuns(h.CollectorName, h.LastProductiveTime, nowUtc))
            {
                requests.Add((serverId, h.CollectorName, h.LastZeroRowStreakBreakTime));
            }
        }

        if (requests.Count == 0)
        {
            return;
        }

        var counts = await CollectorObservedQuietRuns.ReadAsync(
            postgres, requests, windowStart, McpCommandDeadlines.ReadSeconds, cancellationToken);
        foreach (var (serverId, h) in rows)
        {
            if (counts.TryGetValue((serverId, h.CollectorName), out var gaps))
            {
                h.ObservedQuietGaps = gaps;
                if (h.LastZeroRowStreakBreakTime is not null)
                {
                    h.TrailingZeroRowSuccessRuns = gaps.Runs;
                }
            }
        }
    }

    /// <summary>Maps one row of <see cref="FleetCollectionHealthSql"/> / its composed twin (fourteen columns,
    /// ordinals 0-13; <c>server_id</c> is read by the caller) to the <see cref="CollectorHealth"/> the shared
    /// banding reads. Its own method so a test can drive the banding through the same mapping the fleet read
    /// uses (#4812).</summary>
    internal static CollectorHealth MapFleetHealthRow(System.Data.Common.DbDataReader reader) =>
        MapFleetHealthRow(reader, serverId: null, overrides: null);

    /// <summary>
    /// #4999: <see cref="MapFleetHealthRow(System.Data.Common.DbDataReader)"/> for a row whose server's schedule
    /// overrides are known. The row is stamped with the interval its collector is scheduled at on that server
    /// (<see cref="DarlingDataReader.ApplyScheduledFrequency"/>, the per-server read's own step) BEFORE the
    /// trailing-run estimate is taken, because the estimate reads the cadence too. The band then judges an
    /// overridden collector against the interval it runs at, as get_collection_health does for the same server.
    /// With no <paramref name="serverId"/> or no <paramref name="overrides"/> the row keeps the shipped cadence.
    /// </summary>
    internal static CollectorHealth MapFleetHealthRow(
        System.Data.Common.DbDataReader reader, int? serverId, IReadOnlyList<ScheduleOverride>? overrides)
    {
        var health = new CollectorHealth
        {
            CollectorName = reader.GetString(1),
            TotalRuns = reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
            SuccessCount = reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
            ErrorCount = reader.IsDBNull(4) ? 0 : Convert.ToInt64(reader.GetValue(4)),
            LastSuccessTime = reader.IsDBNull(5) ? null : reader.GetDateTime(5),
            PermissionDeniedCount = reader.IsDBNull(6) ? 0 : Convert.ToInt64(reader.GetValue(6)),
            LastRunTime = reader.IsDBNull(7) ? null : reader.GetDateTime(7),
            AbandonedCount = reader.IsDBNull(8) ? 0 : Convert.ToInt64(reader.GetValue(8)),
            /* Appended (#3240) — the band this row computes must agree with the per-server reads. */
            ExtensionMissingCount = reader.IsDBNull(9) ? 0 : Convert.ToInt64(reader.GetValue(9)),
            /* Appended (#3819) — same reasoning as the two counts above. These feed
               CollectorHealth.RegressedFromProductive, which HealthStatus reads as its floor, so
               leaving them unset would band a regressed collector HEALTHY here while the per-server
               grid called it WARNING. That is the #2779/#2784 failure shape: one surface fixed, its
               sibling quietly left on the old reading, and it would COMPILE, because the default is
               silent. CurrentStatus is deliberately NOT read: it composes display prose this rollup
               never renders, and the predicate does not take it. */
            LastNonSkipTime = reader.IsDBNull(10) ? null : reader.GetDateTime(10),
            LastProductiveTime = reader.IsDBNull(11) ? null : reader.GetDateTime(11),
            /* Appended (#4812) - the newest run's partial-database-failure note, the one text input of
               the ladder. Unset, a collector that lost half its databases bands HEALTHY here. */
            LatestRunNote = reader.IsDBNull(13) ? null : reader.GetString(13),
        };

        /* #4999: the cadence is stamped before anything below reads it. */
        if (serverId is int scheduledServerId && overrides is not null)
        {
            DarlingDataReader.ApplyScheduledFrequency(health, scheduledServerId, overrides);
        }

        /* #3885: the produced-then-stopped arm's input, set AFTER construction because it is derived
           from two of this row's own members plus the cadence rather than read from a column. The
           per-server twin reads an exact count off its ranked subquery; this one estimates, for the
           statement-timeout reason FleetCollectionHealthSql gives. Left unset, the arm would read 0
           here and the card's regressed count would stay silent on a collector that stopped producing
           while get_collection_health called it WARNING -- the #2779/#2784 shape, and it would COMPILE,
           because the default is silent. */
        health.LastZeroRowStreakBreakTime = reader.IsDBNull(12) ? null : reader.GetDateTime(12);
        health.TrailingZeroRowSuccessRuns = CollectorHealthClassifier.EstimateTrailingZeroRowSuccessRuns(
            health.LastRunTime,
            health.LastZeroRowStreakBreakTime,
            health.TotalRuns,
            health.FrequencyMinutes);

        return health;
    }

    private static void AddTimestamp(NpgsqlCommand command, DateTime value) =>
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) });

    /* ─────────────────────────── raw-read carriers (internal) ─────────────────────────── */

    internal readonly record struct FleetServerRow(int ServerId, string DisplayName, string ServerName, int? EngineEdition, string? EngineKind, bool IsSilenced,
        DateTime? ConnectDownSince = null, string? LastConnectError = null, bool HasAzureResourceId = false);
    internal readonly record struct CpuRow(double? SqlCpu, double? OtherCpu);

    /// <summary>One PostgreSQL/Aurora target's newest current Performance Insights row (#3281). One struct
    /// rather than three maps so a call site cannot pick up the CPU and drop the capacity that qualifies
    /// it, and its <c>default</c> is three nulls — which classifies as "nothing was read".</summary>
    /// <param name="InstanceCpuPercent"><c>os.cpuUtilization.total.avg</c>, percent of the capacity
    /// CURRENTLY ALLOCATED.</param>
    /// <param name="AcuUtilizationPercent">Percent of the CONFIGURED ceiling — the figure the band
    /// reads.</param>
    /// <param name="MaxConfiguredAcu">The configured ACU ceiling, for the card's detail line.</param>
    /// <param name="HostCpuPercent">A self-hosted target's host busy percent from <c>pg_host_stats</c> (#12100), null for Aurora.</param>
    /// <param name="HostMemoryMb">That row's total host memory in MB, or null.</param>
    internal readonly record struct PgCpuRow(
        double? InstanceCpuPercent, double? AcuUtilizationPercent, double? MaxConfiguredAcu,
        double? HostCpuPercent = null, double? HostMemoryMb = null, bool HasCapacityHistory = false);
    internal readonly record struct MemoryRow(double? MemoryMb, double? BufferPoolMb);
    internal readonly record struct MemoryPressureRow(long WaiterCount, long TimeoutCount, long ForcedCount, double? GrantedMemoryMb);
    internal readonly record struct ThreadsRow(int? TotalThreads, int? CurrentWorkers, int RunnableTasks, long WorkQueue);
    /// <summary>One server's blocking in the window. <c>BandCount</c> / <c>BandMaxWait</c> are the blocking WAITS (#5644)
    /// of the source chosen in each hour of the window and their longest, the one count the card shows and bands on
    /// (#7028). <c>PeakSnapshotWaitMs</c> is the gated snapshot arm's value. When <c>BandCount</c> is null (a row built
    /// without the per-hour read) the card falls back to the whole-window <c>XeCount</c> / <c>DmvCount</c> pair, XE
    /// preferred.</summary>
    internal readonly record struct BlockingRow(
        int XeCount, long XeMaxWait, int DmvCount, long DmvMaxWait,
        int? BandCount = null, long? BandMaxWait = null, long? PeakSnapshotWaitMs = null);
    internal readonly record struct DeadlockRow(int Count, DateTime? LastSeen);

    /// <summary>One server's <see cref="FleetLastCollectionSql"/> row (#3935): its newest collection inside the
    /// window and the registry's <c>created_date</c>, either of which can be null. Its <c>default</c> — two
    /// nulls — is what a server the read did not report at all is handed, and it classifies exactly as a
    /// null did before #3935: never collected, the amber no-claim reading, never a red Offline built out of
    /// an absence.</summary>
    /// <param name="LastCollection">The newest collection at or after <see cref="LastCollectionWindowStart"/>,
    /// or null when the window holds none.</param>
    /// <param name="RegisteredAt">The server's first successful connect, as the registry recorded it.</param>
    /// <param name="OlderCollection">W1b: the newest collection BEFORE the window, read only for a server the window held
    /// none for, so an offline card can show its real age. Never an input to the freshness rule.</param>
    internal readonly record struct LastCollectionRow(DateTime? LastCollection, DateTime? RegisteredAt, DateTime? OlderCollection = null, bool Attempted = false);
    /// <summary>The PostgreSQL deadlock reading (#3539): the summed counter differences, the sample that
    /// showed the newest step, and <paramref name="Intervals"/> — how many differences the sum was taken
    /// over. Its <c>default</c> is zero intervals, which <see cref="BuildCard"/> reads as unmeasured: a
    /// PostgreSQL target that fell out of the read (no rows in the window) must band Unknown, and a
    /// struct whose default meant "measured zero" would make that the quiet outcome of a miss.</summary>
    internal readonly record struct PgDeadlockRow(int Count, DateTime? LastSeen, long Intervals);

    /// <param name="DeadlockBand">The <c>deadlocks</c> collector's own 7-day band for this server, or null
    /// when that collector left no row in the health window at all (#3017). Null and
    /// <see cref="CollectorHealthClassifier.NeverRun"/> mean the same thing to a reader and take the same
    /// action, but they arrive differently: null is the absent GROUP, NEVER_RUN would be a present group with
    /// no runs in it.</param>
    /// <param name="PgDeadlockBand">The <c>pg_database_stats</c> collector's band, same terms (#3539) — the
    /// deadlock-source collector on a PostgreSQL target, where <paramref name="DeadlockBand"/> is always
    /// null because that engine has no <c>deadlocks</c> collector.</param>
    /// <param name="Total">Every collector banded for this server in the health window, on any band (#3539
    /// A8d) — the denominator <see cref="ServerHealthClassifier.CollectorSeverity"/> grades the failing count
    /// against. Healthy + Failing is NOT it: STALE, WARNING, STOPPED, NO_PERMISSIONS and EXTENSION_MISSING rows
    /// are all banded collectors that are neither.</param>
    /// <param name="Regressed">Collectors on this server that WERE producing rows and now report a named
    /// skip every cycle (#3819) — <c>CollectorHealth.RegressedFromProductive</c>, counted off the
    /// predicate rather than off the band.
    ///
    /// <para><b>It is not disjoint from <paramref name="Failing"/> and the two must never be added.</b> A
    /// regression's first day reads HEALTHY on the staleness ladder (the last productive cycle is hours
    /// old), so the band floor moves it to WARNING; by the second day the success clock has run out and
    /// the same collector reads FAILING while still being regressed. Counting off the band would make
    /// this go quiet precisely as the regression got worse.</para></param>
    internal readonly record struct CollectorCounts(int Healthy, int Failing, int Total, int Regressed, string? DeadlockBand = null, string? PgDeadlockBand = null, int Warning = 0, int NotCollected = 0, int NoPermission = 0);

    /// <summary>One completed 7-day collection-health scan (#3735): the per-server counts
    /// <see cref="ReadFailingCollectorCountsAsync"/> produced and the <c>nowUtc</c> the scan was started with —
    /// which is both the instant its <c>$1 = now - 7 days</c> window was cut from and the instant
    /// <c>collection_health_age_seconds</c> is measured from. Read-only by type so a caller sharing the
    /// dictionary with every other caller of the next minute cannot mutate it under them; the reader only ever
    /// <c>TryGetValue</c>s it.</summary>
    internal sealed record CollectionHealthScan(IReadOnlyDictionary<int, CollectorCounts> Counts, DateTime ReadAtUtc);

    /// <summary>
    /// Single-flight plus a one-minute memo over the 7-day collection-health rollup (#3735). Concurrent callers
    /// share ONE in-flight scan; a completed scan younger than <see cref="CollectionHealthMemoLifetime"/> is
    /// served from memory. One instance per <see cref="NpgsqlDataSource"/>, through
    /// <see cref="CollectionHealthMemoFor"/>.
    ///
    /// <para><b>The production photo this answers.</b> 2026-09-19 13:36Z, the largest production store:
    /// <see cref="FleetCollectionHealthSql"/> was running THREE times concurrently — the identical statement,
    /// the same start, one per <c>get_fleet_overview</c> call a single caller had raced in parallel with three
    /// different <c>hours_back</c> values — each with two parallel workers, nine backends on
    /// <c>collection_log</c> in pure I/O waits while the collectors' flush band was mid-<c>COPY</c>. The slowest
    /// copy crossed the <c>mcp</c> role's server-side <c>statement_timeout</c> of 15 s; the caller's retry landed
    /// after the flush drained and succeeded. Solo, the same plan runs in 680 ms as a healthy parallel
    /// aggregate. The cap did its job — raising it would have hidden the fan-out — and the plan is not the
    /// problem, so neither is touched here. What was wrong is that the rollup is WINDOW-INDEPENDENT:
    /// <c>hours_back</c> bounds only the blocking and deadlock reads, and this read's <c>$1</c> is always
    /// <c>now - 7 days</c>, so three windows bought three copies of one answer. The web fleet page reaches the
    /// same read through <c>/api/fleet</c>, so a browser's auto-refresh and an agent's tick stack the same way.
    /// The fix is not to run the statement N times: one scan per minute per host, however many overview calls
    /// race.</para>
    ///
    /// <para><b>The caller's <c>nowUtc</c> is the memo's clock.</b> It is already the reader's freshness
    /// reference (the instant <c>generated_at</c> carries) and both production callers pass
    /// <c>DateTime.UtcNow</c>; using it rather than a private stopwatch means the age published beside the
    /// payload is measured from the instant the payload itself publishes, and a test can drive expiry without
    /// sleeping. A caller whose <c>nowUtc</c> is BEHIND the memo's is served the memo at age 0: the rollup is
    /// not older than that caller's reference and there is nothing newer to read. A hit's <c>$1</c> is up to a
    /// minute older than a fresh scan's would have been, which at a 7-day window is nothing.</para>
    ///
    /// <para><b>The shared scan runs on <see cref="CancellationToken.None"/>, bounded by the 20 s command
    /// deadline and the role's 15 s <c>statement_timeout</c>; a caller's own token releases only that
    /// caller.</b> Three reasons, in order of weight. The MCP surface never hands a token down at all —
    /// <see cref="McpCommandDeadlines"/> documents that every tool calls its reader without one — so on the
    /// surface the photo was taken the scan already ran to its deadline whatever the caller did. The web
    /// surface DOES thread <c>HttpContext.RequestAborted</c>, and a tab that navigates away mid-refresh must not
    /// discard a scan two other waiters, or the next tick, are about to use; the alternative — a linked token
    /// that cancels when the last waiter leaves — turns an auto-refreshing browser into cancel-and-restart
    /// churn, N sequential copies of the statement instead of N concurrent ones, the same pile-up in a
    /// different shape. And the worst case under <c>None</c> is bounded to ONE orphaned statement per host per
    /// minute, which is the bound this class promises anyway. So when the first caller cancels while two others
    /// wait: that caller's <see cref="Task.WaitAsync(CancellationToken)"/> throws to it at once, the statement
    /// keeps running for the two, and its result is memoized for everyone who arrives in the next minute.</para>
    ///
    /// <para><b>A failed scan is not memoized, and cannot become an unobserved exception.</b> The shared task
    /// carries its outcome rather than faulting: waiters present when a scan fails rethrow it with its original
    /// stack; the memo keeps whatever it last read successfully (still served while under a minute old), and
    /// the next caller past that starts a fresh scan. A scan every waiter had abandoned before it failed
    /// completes quietly — had the shared task faulted instead, that exception would have surfaced on the
    /// finalizer thread as <c>TaskScheduler.UnobservedTaskException</c>, from a read nobody was waiting on.</para>
    ///
    /// <para><b>What this does NOT do.</b> The other twelve reads in the overview are untouched: each carries the
    /// caller's window or is a latest-snapshot read that costs one index descent per server. The SQL text, the
    /// command deadline and the role's timeout are unchanged. And caller-side hygiene still applies: an agent
    /// that wants three windows should call once with the widest and derive, or sequence the three — the
    /// window-bound reads still cost what they cost, and the write band does not care about the caller's
    /// reasons.</para>
    /// </summary>
    internal sealed class CollectionHealthMemo
    {
        /// <summary>The scan's outcome as a VALUE — exactly one of the two is non-null — so the shared task
        /// completes successfully whether the statement did or not (see the class summary's last paragraph).
        /// The dispatch info, not the bare exception, so a waiter's rethrow keeps the statement's own stack
        /// rather than acquiring the waiter's.</summary>
        private sealed record ScanOutcome(CollectionHealthScan? Scan, ExceptionDispatchInfo? Failure);

        private readonly object _gate = new();

        /// <summary>The scan the current callers share. Non-null and incomplete while a statement is running;
        /// a COMPLETED task here is history (its success is in <c>_latest</c>, its failure is in
        /// nothing), and the next caller who finds the memo stale starts a new one over it.</summary>
        private Task<ScanOutcome>? _inFlight;

        /// <summary>The newest scan that SUCCEEDED, or null before the first one has. Served while younger than
        /// <see cref="CollectionHealthMemoLifetime"/>; a failed scan never replaces it.</summary>
        private CollectionHealthScan? _latest;

        private int _scansStarted;

        /// <summary>How many statements this memo has actually started, over its whole life — the figure a
        /// live test compares against the number of overview calls it raced. Diagnostic; nothing reads it in
        /// production.</summary>
        internal int ScansStarted
        {
            get
            {
                lock (_gate)
                {
                    return _scansStarted;
                }
            }
        }

        /// <summary>
        /// The 7-day collection-health counts as of <paramref name="nowUtc"/> — from memory when the memo is
        /// under a minute old, from the scan already in flight when there is one, else from a scan this call
        /// starts through <paramref name="scan"/> — with how many whole seconds older than
        /// <paramref name="nowUtc"/> the reading is (0 when this call's own scan produced it).
        /// </summary>
        /// <param name="scan">The statement, as a function of the instant to cut the window from and the token
        /// to run under. The memo, not the caller, decides the token (see the class summary), which is why the
        /// seam takes one rather than closing over the caller's. Substitutable so a test can count executions
        /// without a store.</param>
        /// <param name="cancellationToken">Releases THIS caller's wait. It does not reach the statement.</param>
        internal async Task<(IReadOnlyDictionary<int, CollectorCounts> Counts, int AgeSeconds)> GetAsync(
            DateTime nowUtc,
            Func<DateTime, CancellationToken, Task<Dictionary<int, CollectorCounts>>> scan,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(scan);

            Task<ScanOutcome> shared;
            TaskCompletionSource<ScanOutcome>? lead = null;
            lock (_gate)
            {
                if (_latest is { } latest && nowUtc - latest.ReadAtUtc < CollectionHealthMemoLifetime)
                {
                    return (latest.Counts, AgeSeconds(nowUtc, latest));
                }

                if (_inFlight is not { IsCompleted: false })
                {
                    /* RunContinuationsAsynchronously: the waiters' continuations — the rest of thirteen
                       overview reads each — must not run inline on whichever thread completes the statement,
                       or the leader's connection callback would carry every joiner's card assembly. */
                    lead = new TaskCompletionSource<ScanOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
                    _inFlight = lead.Task;
                    _scansStarted++;
                }

                shared = _inFlight;
            }

            if (lead is not null)
            {
                /* Started OUTSIDE the lock so the statement's synchronous prefix (command construction) never
                   runs under it, and deliberately not awaited here: this caller is one waiter among any
                   number, and its own cancellation below must not be the scan's. RunScanAsync completes the
                   source in both arms and never throws, so the discarded task cannot fault. */
                _ = RunScanAsync(lead, nowUtc, scan);
            }

            var outcome = await shared.WaitAsync(cancellationToken);
            outcome.Failure?.Throw();
            var read = outcome.Scan!;
            return (read.Counts, AgeSeconds(nowUtc, read));
        }

        private async Task RunScanAsync(
            TaskCompletionSource<ScanOutcome> lead,
            DateTime nowUtc,
            Func<DateTime, CancellationToken, Task<Dictionary<int, CollectorCounts>>> scan)
        {
            try
            {
                var counts = await scan(nowUtc, CancellationToken.None);
                var read = new CollectionHealthScan(counts, nowUtc);
                lock (_gate)
                {
                    _latest = read;
                }

                lead.SetResult(new ScanOutcome(read, null));
            }
            catch (Exception ex)
            {
                lead.SetResult(new ScanOutcome(null, ExceptionDispatchInfo.Capture(ex)));
            }
        }

        /// <summary>Whole seconds from the scan's reference instant to <paramref name="nowUtc"/>, floored at
        /// zero — a caller whose clock reads behind the scan's is not holding a reading from the future, it is
        /// holding the freshest one there is.</summary>
        private static int AgeSeconds(DateTime nowUtc, CollectionHealthScan read) =>
            (int)Math.Max(0, Math.Floor((nowUtc - read.ReadAtUtc).TotalSeconds));
    }
}

/// <summary>One gap in a server's SQL Server Agent alert setup, as the fleet card carries it (#6874): the stable <see cref="Code"/> and the sentence.</summary>
public sealed record FleetAgentAlertGap(
    [property: JsonPropertyName("code")] string Code,
    [property: JsonPropertyName("message")] string Message);

/// <summary>
/// One pre-banded Overview card in the fleet roll-up — every band already computed by the shared
/// <see cref="ServerHealthClassifier"/>, every instant a naive-UTC value the browser localizes. Serialized with
/// snake_case field names for both <c>/api/fleet</c> and the <c>get_fleet_overview</c> MCP tool.
/// </summary>
/// <summary>One overdue CHECKDB, full backup or log backup on a server's fleet card (#6873): the stable <see cref="Kind"/> (full_backup, log_backup,
/// checkdb), the database, its banded <see cref="State"/>, the age in seconds at the capture (null when nothing is recorded) and the <see cref="Text"/> to show.</summary>
public sealed record FleetDatabaseProtectionOverdue(
    [property: JsonPropertyName("kind")] string Kind,
    [property: JsonPropertyName("database")] string Database,
    [property: JsonPropertyName("state")] string State,
    [property: JsonPropertyName("age_seconds")] long? AgeSeconds,
    [property: JsonPropertyName("text")] string Text);

public sealed class FleetServerCard
{
    /// <summary>The identity columns at the warning bar or past it (#6875), from each database's newest scan in the last seven days: the worst band
    /// (<see cref="IdentityCapacityMath.Band(double)"/>, the one the tool and the alert use) and how many columns are at warning or critical. Null when
    /// no column is, and on every server that never scans. A chip on the card and nothing more: no band reads it.</summary>
    [JsonPropertyName("identity_capacity")] public FleetIdentityCapacity? IdentityCapacity { get; init; }

    /// <summary>#7647: the databases whose state deviates, read through the Database State alert's own statement (the two-sample rule, the expected states and
    /// the ignore setting carry over). A Critical state (SUSPECT, RECOVERY_PENDING, EMERGENCY) bands the server Critical. Any other deviation adds the "Database state"
    /// tile. <c>collected</c> false means no database-state snapshot is that fresh: not collected for this part, which is neither healthy nor zero. Null on a
    /// PostgreSQL target, which has no such snapshot.</summary>
    [JsonPropertyName("database_states")] public FleetDatabaseStates? DatabaseStates { get; init; }

    /// <summary>#10161: the replicas under this server, as an availability group primary, that the AG health read grades Warning or worse in its newest fresh sample.
    /// Null when there are none, when the server has no AGs or when its AG sample is stale. When set, the Band is at least Warning (never Critical for this alone).</summary>
    [JsonPropertyName("ag_replica_problems")] public FleetAgReplicaProblems? AgReplicaProblems { get; init; }

    [JsonPropertyName("server_id")] public int ServerId { get; init; }
    [JsonPropertyName("display_name")] public string DisplayName { get; init; } = "";
    [JsonPropertyName("server_name")] public string ServerName { get; init; } = "";

    /// <summary>The raw probed SERVERPROPERTY('EngineEdition') (5 = Azure SQL DB, 8 = Azure Managed Instance, a
    /// box edition otherwise); null when the server has not yet connected. The reliable per-server platform
    /// signal the composer's D4 measure auto-greying matches a measure's <c>appliesTo</c> against.</summary>
    [JsonPropertyName("engine_edition")] public int? EngineEdition { get; init; }

    /// <summary>The target's engine KIND as the registry recorded it on its last connect (#2530) —
    /// <c>sqlserver</c>, <c>postgres</c>, or <c>aurora-postgres</c>; null when no connect has stamped it (a
    /// pre-V82 store, or a server that has never connected).
    ///
    /// <para>This is the discriminator <c>engine_edition</c> cannot supply and never could: a PostgreSQL
    /// target has no <c>SERVERPROPERTY</c>, so it lands with edition 0, which is also what a SQL Server that
    /// has never connected lands with. Every surface that wants to show PostgreSQL panels to PostgreSQL
    /// targets and SQL Server tabs to SQL Server targets branches on THIS.</para></summary>
    [JsonPropertyName("engine_kind")] public string? EngineKind { get; init; }

    /// <summary>How <see cref="EngineKind"/> reads in a sentence — "SQL Server", "PostgreSQL", "Aurora
    /// PostgreSQL" — or null when the store has made no claim.
    ///
    /// <para>On the card because <see cref="MonitoredEngineKind.DescribeEngineKind"/> is deliberately the
    /// single copy of those words, and a browser mapping three tokens to three strings itself would be a
    /// second table in a language the first cannot be shared with. The web server page had exactly that for
    /// the length of one review round.</para>
    ///
    /// <para>DERIVED rather than assigned, so it cannot be forgotten: every card is built by an object
    /// initializer, and a settable field would be null on any card whose builder did not think of it —
    /// including one added later on a path nobody re-reads.</para>
    ///
    /// <para><b>Three answers, and the third is the interesting one.</b> An ABSENT kind is null: a surface has
    /// nothing to say about a server whose engine was never stamped, and no badge is better than a badge
    /// describing the store's silence as a property of the server. A RECOGNISED token gets
    /// <see cref="MonitoredEngineKind.DescribeEngineKind"/>'s words. A token this build has never heard of —
    /// a store written by a NEWER build — gets the token back verbatim, NOT the describer's
    /// "an unrecognised engine": that phrase is worded to sit mid-sentence in the capability messages, and as
    /// a label beside "SQL Server" and "Aurora PostgreSQL" it reads as the wrong part of speech. The raw token
    /// is also the more useful of the two, being the string an operator would search their own store for. It
    /// is deliberately not mapped onto a default, which is the whole reason the describer refuses to guess in
    /// the first place.</para>
    /// </summary>
    [JsonPropertyName("engine_description")]
    public string? EngineDescription =>
        string.IsNullOrWhiteSpace(EngineKind) ? null
        : MonitoredEngineKind.IsKnown(EngineKind) ? MonitoredEngineKind.DescribeEngineKind(EngineKind)
        : EngineKind.Trim();

    /// <summary>True when this server is PostgreSQL (Aurora or stock) — derived from
    /// <see cref="EngineKind"/>, so a consumer never has to know the token vocabulary. False when the kind is
    /// unknown: absence of a claim, not a claim of SQL Server.</summary>
    [JsonPropertyName("is_postgres")] public bool IsPostgres { get; init; }

    /// <summary>True when this server is Amazon Aurora PostgreSQL specifically — derived from
    /// <see cref="EngineKind"/>. Separate from <see cref="IsPostgres"/> because a large proprietary surface
    /// (the <c>aurora_stat_*</c> functions) exists only there, so a panel fed by an Aurora-only collector has
    /// to be able to tell the two apart.</summary>
    [JsonPropertyName("is_aurora")] public bool IsAurora { get; init; }

    /// <summary>True when this target's stored Performance Insights rows of the last 7 days carry an ACU figure (#12274). A target with no
    /// ACU figure on its newest row is banded on instance CPU as plain RDS only when this is false and <see cref="IsAurora"/> is false.
    /// Not published: it only lets the roll-up re-derive the same band input.</summary>
    [JsonIgnore] internal bool HasCapacityHistory { get; init; }

    /// <summary>True when this server is Azure SQL Database (engine edition 5) — reliable, derived from
    /// <see cref="EngineEdition"/>.</summary>
    [JsonPropertyName("is_azure_sql_db")] public bool IsAzureSqlDb { get; init; }

    /// <summary>True when this server is Azure SQL Managed Instance (engine edition 8) — reliable, derived from
    /// <see cref="EngineEdition"/>.</summary>
    [JsonPropertyName("is_azure_mi")] public bool IsAzureManagedInstance { get; init; }

    /// <summary>True when a whole-server alert silence (an enabled, unexpired mute rule scoped to this server
    /// with no narrowing pattern) is active (#2031) — so a silenced server stops looking like a
    /// healthy-quiet one. The fleet page's Silence / Unsilence button writes the rule.</summary>
    [JsonPropertyName("is_silenced")] public bool IsSilenced { get; init; }

    /// <summary>The server's tags for the read-only fleet pills (#2020) — id, name, and stored <c>#RRGGBB</c>
    /// colour (null = neutral pill). Empty when the server has none. Tagging stays with the Viewer / Lite; the
    /// web seat only reads them.</summary>
    [JsonPropertyName("tags")] public IReadOnlyList<FleetTag> Tags { get; init; } = Array.Empty<FleetTag>();

    [JsonPropertyName("band")] public FleetHealthBand Band { get; init; }
    [JsonPropertyName("status")] public string Status { get; init; } = "";
    [JsonPropertyName("is_online")] public bool? IsOnline { get; init; }
    [JsonPropertyName("awaiting_first_collection")] public bool AwaitingFirstCollection { get; init; }

    /// <summary>
    /// The newest collection has lagged past <see cref="ServerHealthThresholds.StaleThreshold"/> without being
    /// old enough to call the server dark — <see cref="ServerFreshness.Stale"/>, from
    /// <see cref="ServerCollectionStatusRules.FlagsFor"/>. It is what bands an otherwise-calm card Warning.
    ///
    /// <para><b>Derivable from this same payload, which is the point.</b> The flag is a function of
    /// <c>last_collection</c> against the roll-up's <c>generated_at</c>, and <c>status</c> reads
    /// <c>"Warning"</c> whenever it is true on a reachable server. A reader who cannot check a field's name
    /// against its population has to trust the name, and #3098 measured what that costs on this one: two
    /// agents drew four wrong conclusions from it in a single day, one of them a retracted claim about WHEN a
    /// cluster of collector errors happened. Every field on this card that cannot be recomputed from the card
    /// is one more that has to be trusted.</para>
    ///
    /// <para><b>Not an error signal, and there are two that are.</b> <c>failed_collector_count</c> counts
    /// collectors currently failing and <c>collector_severity</c> bands it. Those and this one disagree
    /// routinely and correctly: a server can collect on time with a collector failing, and can go quiet with
    /// every collector's last run a success.</para>
    /// </summary>
    [JsonPropertyName("collection_stale")] public bool CollectionStale { get; init; }

    /// <summary>When the service's connect to this server first failed in the current outage (UTC), or null while the last connect
    /// succeeded (#7590). Set, the card is Offline and its reason reads "Server unreachable since ...", and the last values on it are the
    /// last collected ones, not live readings. Read from the registry the service writes on every connect attempt.</summary>
    [JsonPropertyName("connect_down_since")] public DateTime? ConnectDownSince { get; init; }

    /// <summary>The last connect error text the service logged for this server while <c>connect_down_since</c> is set (#7590); null otherwise.</summary>
    [JsonPropertyName("last_connect_error")] public string? LastConnectError { get; init; }

    /// <summary>The newest collection inside the fleet read's two-day window
    /// (<see cref="DarlingFleetReader.LastCollectionWindow"/>); null when the window holds none. A null means
    /// one of two things and <c>status</c> says which (#3935): "Awaiting first collection" for a server
    /// registered inside the window that has not collected yet, "Offline" for one that went quiet before the
    /// window began. The WPF viewer and <c>list_servers</c> read this instant with no window, so for the
    /// second kind they show the older time this card leaves out; the band agrees.</summary>
    [JsonPropertyName("last_collection")] [JsonConverter(typeof(NullableUtcInstantJsonConverter))] public DateTime? LastCollectionTime { get; init; }

    /// <summary>SQL Server's OWN share of host CPU, from the ring buffer. Null on Azure SQL DB and on every
    /// PostgreSQL target: Performance Insights reports the host total and no per-process breakdown, so there
    /// is no value to put here and filling it from the total would claim an attribution nothing measured.
    /// <see cref="CpuSource"/> says which arm answered — do not infer it from this field being null.</summary>
    [JsonPropertyName("cpu_percent")] public double? CpuPercent { get; init; }

    /// <summary>Non-database CPU on the host, from the ring buffer. Null wherever <see cref="CpuPercent"/>
    /// is, and additionally on SQL Server on Linux before 2025 CU1 (<c>SystemIdle</c> reports 0 there, so
    /// the host share is not derivable).</summary>
    [JsonPropertyName("other_process_cpu_percent")] public double? OtherProcessCpuPercent { get; init; }

    /// <summary>Total non-idle host CPU, the one field populated on BOTH engines (#3267). SQL Server's ring
    /// buffer reaches it as <c>sqlserver + other_process</c>; a PostgreSQL/Aurora target's is Performance
    /// Insights' <c>os.cpuUtilization.total.avg</c> verbatim.
    ///
    /// <para><b>It is what <see cref="CpuSeverity"/> bands only on the SQL Server arm</b> (#3281). On the
    /// Performance Insights arm this figure is percent of the capacity CURRENTLY ALLOCATED, which on
    /// Aurora Serverless v2 moves — 100% here is routinely a scale-up rather than saturation — so the band
    /// reads <see cref="AcuUtilizationPercent"/> instead. This value stays published unchanged because it
    /// answers a real question ("was a core pinned"); it is just not the saturation signal.</para></summary>
    [JsonPropertyName("total_cpu_percent")] public double? TotalCpuPercent { get; init; }

    /// <summary>The Performance Insights instance reading on its own (#2719/#3267) — the same number
    /// <see cref="TotalCpuPercent"/> carries on a PostgreSQL target, published separately so a consumer can
    /// see the raw per-source value without unpicking the fallback. Null on every SQL Server target.</summary>
    [JsonPropertyName("instance_cpu_percent")] public double? InstanceCpuPercent { get; init; }

    /// <summary>Percent of the CONFIGURED capacity ceiling in use — Aurora Serverless v2's
    /// <c>os.general.acuUtilization.avg</c> (#3281), and the figure <see cref="CpuSeverity"/> bands on the
    /// Performance Insights arm. Null on every SQL Server target, and null on a PostgreSQL target
    /// Performance Insights returned no capacity sample for, where the band reads Unknown rather than
    /// claiming health it never measured.</summary>
    [JsonPropertyName("acu_utilization_percent")] public double? AcuUtilizationPercent { get; init; }

    /// <summary>The cluster's configured ACU ceiling at this reading —
    /// <c>os.general.maxConfiguredAcu.avg</c> (#3281). Published so a consumer can state the headroom in
    /// ACUs rather than only as a percentage, and because it is the answer to "so raise what": a serverless
    /// instance genuinely at its ceiling is fixed by the ceiling, not by the workload. Null wherever
    /// <see cref="AcuUtilizationPercent"/> is.</summary>
    [JsonPropertyName("max_configured_acu")] public double? MaxConfiguredAcu { get; init; }

    /// <summary>Which collector produced this card's CPU number, and when there is none, which of the two
    /// reasons (#3267). The default arm is <see cref="FleetCpuSource.NotCollected"/>, so a card built
    /// without either reading claims nothing rather than sitting at an arm that means "measured".</summary>
    [JsonPropertyName("cpu_source")] public FleetCpuSource CpuSource { get; init; }

    [JsonPropertyName("cpu_severity")] public HealthSeverity CpuSeverity { get; init; }

    [JsonPropertyName("memory_mb")] public double? MemoryMb { get; init; }
    [JsonPropertyName("buffer_pool_mb")] public double? BufferPoolMb { get; init; }
    [JsonPropertyName("granted_memory_mb")] public double? GrantedMemoryMb { get; init; }
    /* #7560: the four memory-grant readings below are null on a PostgreSQL target, as cpu_percent is when nothing measured
       it. PostgreSQL has no resource-semaphore view, so the old false and zeros read as "no memory pressure" when nothing
       was looked at. memory_severity already read Unknown there. */
    [JsonPropertyName("memory_waiter_count")] public long? MemoryWaiterCount { get; init; }
    [JsonPropertyName("memory_timeout_count")] public long? MemoryTimeoutCount { get; init; }
    [JsonPropertyName("memory_forced_count")] public long? MemoryForcedCount { get; init; }
    [JsonPropertyName("has_memory_pressure")] public bool? HasMemoryPressure { get; init; }
    [JsonPropertyName("memory_severity")] public HealthSeverity MemorySeverity { get; init; }

    /// <summary>Blocking WAITS in the window (#5644 W1: a blocked session, its blocker and the wait's start): what the
    /// card, the totals and the MCP counts show, and what <c>blocking_severity</c> bands on (#7028). In each hour of the
    /// window the waits are the XE blocked-process waits when the hour has any, else the DMV snapshot waits, as the
    /// blocking alerts choose for their rolling hour; the count is the sum over the hours.</summary>
    [JsonPropertyName("blocking_count")]
    public int BlockingCount { get; init; }

    /// <summary>#7028: the largest total blocked wait of one DMV snapshot in the window, milliseconds, after the
    /// persistence gate the <c>Blocking Wait Time</c> alert applies (3 adjacent snapshots at the bar, or one at 3 times
    /// it). The value <c>blocking.snapshot_wait_*</c> tiers compare against. Null when the window holds no snapshot.</summary>
    [JsonPropertyName("max_snapshot_wait_ms")]
    public long? MaxSnapshotWaitMs { get; init; }

    [JsonPropertyName("max_blocking_wait_ms")] public long MaxBlockingWaitMs { get; init; }
    /// <summary>Blocking waits per HOUR over the card's window — the figure the count arm of
    /// <c>blocking_severity</c> banded on (#3539 A3), or null when the window was too short to normalise.
    /// Published beside the raw count for <see cref="DeadlockRatePerHour"/>'s reason.</summary>
    [JsonPropertyName("blocking_rate_per_hour")] public double? BlockingRatePerHour { get; init; }
    [JsonPropertyName("blocking_severity")] public HealthSeverity BlockingSeverity { get; init; }

    /// <summary>#7616: on a PostgreSQL target, how many of its per-minute blocking captures ran in the window (the denominator
    /// <c>get_pg_blocking</c> reports beside its chains), and <see cref="BlockingCount"/> is how many of those saw any blocking.
    /// Null on SQL Server, whose count is blocked-session waits.</summary>
    [JsonPropertyName("blocking_captures")] public long? BlockingCaptures { get; init; }

    /// <summary>#7616 / #7654: whether <see cref="BlockingCount"/> is a measurement. Always true on SQL Server. On PostgreSQL it is true
    /// when at least one capture ran in the window, so a measured 0 reads 0 and a target with no capture reads not measured
    /// (<c>blocking_severity</c> is Unknown, and the fleet total leaves the server out).</summary>
    [JsonPropertyName("blocking_measured")] public bool BlockingMeasured => !IsPostgres || BlockingCaptures > 0;

    /// <summary>What <see cref="BlockingCount"/> counts: <c>waits</c> on SQL Server, <c>captures</c> on PostgreSQL.</summary>
    [JsonPropertyName("blocking_unit")] public string BlockingUnit => IsPostgres ? "captures" : "waits";

    /// <summary>#7616: why a PostgreSQL target that has some captures still bands Unknown, the one sentence every surface shows
    /// (the web chip reads this field). Null when the band is measured, and on SQL Server.</summary>
    [JsonPropertyName("blocking_detail")]
    public string? BlockingDetail => IsPostgres && BlockingCaptures > 0 && BlockingCaptures < ServerHealthClassifier.PostgresBlockingMinimumCaptures
        ? ServerHealthClassifier.PostgresBlockingTooFewCapturesDetail
        : null;

    /// <summary>The window <c>blocking_count</c> covers (#3539 A3) — carried, not serialized, for the reason
    /// <see cref="DeadlockWindow"/> is; the roll-up already publishes the bounds once.</summary>
    [JsonIgnore]
    public TimeSpan BlockingWindow { get; init; }

    /// <summary>Deadlocks in the card's window, from the engine's own instrument: captured deadlock graphs
    /// on SQL Server, the <c>pg_stat_database.deadlocks</c> counter differenced per database and summed on
    /// PostgreSQL (#3539). <see cref="DeadlockSource"/> says which, and whether the collector behind it was
    /// actually running.</summary>
    [JsonPropertyName("deadlock_count")] public int DeadlockCount { get; init; }

    /// <summary>The newest deadlock in the window — the graph's own timestamp on SQL Server; on PostgreSQL
    /// the sample that first showed the counter step, so "within the preceding minute". For an Azure master with
    /// separately monitored databases, the newest of the deadlocks its count includes.</summary>
    [JsonPropertyName("deadlock_last_seen")] [JsonConverter(typeof(NullableUtcInstantJsonConverter))] public DateTime? DeadlockLastSeen { get; init; }

    /// <summary>Whether <see cref="DeadlockCount"/> is a measurement this card banded on (#3539) — always
    /// on SQL Server (a graph count is an observation even at zero), and on PostgreSQL only when at least
    /// one counter difference was taken in the window (a difference of fewer than two samples is no
    /// reading). Carried, not serialized: <c>deadlock_rate_per_hour</c> is null and
    /// <c>deadlock_severity</c> is Unknown exactly when this is false on a rateable window, so the wire
    /// already says it; this is for <see cref="ToHealthMetrics"/>, which must hand the re-band the same
    /// null the card banded on. Defaults to false so a card built by a path that did not decide reads
    /// unmeasured — the direction that cannot claim health.</summary>
    [JsonIgnore]
    public bool DeadlockMeasured { get; init; }
    /// <summary>Deadlocks per HOUR over the card's window — the figure <c>deadlock_severity</c> banded on
    /// (#3368), or null when the window was too short to normalise. Published beside the raw count because a
    /// card that bands on a number it does not show leaves a reader unable to tell which tier was
    /// crossed.</summary>
    [JsonPropertyName("deadlock_rate_per_hour")] public double? DeadlockRatePerHour { get; init; }

    [JsonPropertyName("deadlock_severity")] public HealthSeverity DeadlockSeverity { get; init; }

    /// <summary>The window <c>deadlock_count</c> covers (#3368) — carried, not serialized, so
    /// <see cref="ToHealthMetrics"/> can re-band on the same denominator the card banded on. The window is
    /// already published on the roll-up as <c>window_start</c> / <c>window_end</c>, so a second copy on
    /// every card would be 43 restatements of one fact.</summary>
    [JsonIgnore]
    public TimeSpan DeadlockWindow { get; init; }

    /// <summary>The tiers this card banded on (#3368) — carried, not serialized, for
    /// <see cref="ToHealthMetrics"/>. <c>get_alert_settings</c> is where a reader asks what they are, and
    /// putting them on every card would invite reading two cards' copies as two configurations.</summary>
    [JsonIgnore]
    public DeadlockRateThresholds DeadlockRateThresholds { get; init; }

    /// <summary>The blocking tiers this card banded on (#6927), or null for today's constants. Carried, not serialized, for
    /// <see cref="ToHealthMetrics"/>, so the worst-first score re-bands on the card's own tiers.</summary>
    [JsonIgnore]
    public BlockingBandThresholds? BlockingBandThresholds { get; init; }

    /// <summary>This server's deadlock-source collector band over the trailing seven days of collection
    /// health (#3017) — the fact that explains a <see cref="DeadlockCount"/> of zero. The collector is
    /// <c>deadlocks</c> on SQL Server and <c>pg_database_stats</c> on PostgreSQL (#3539). Null when that
    /// collector left no row in the health window, which is itself the answer rather than the absence of
    /// one: nothing was read for this server.</summary>
    [JsonPropertyName("deadlock_collector_band")] public string? DeadlockCollectorBand { get; init; }

    /// <summary>Whether <see cref="DeadlockCount"/> read a deadlock source for this server, and when it did
    /// not, which cause (#3017) — see <see cref="FleetDeadlockCoverage.ClassifyDeadlockSource"/> for what each
    /// value means and what it asks an operator to do.
    ///
    /// <para>DERIVED rather than assigned, for the reason <see cref="EngineDescription"/> is: every card is
    /// built by an object initializer, and a settable field would sit at its enum default on any card whose
    /// builder did not think of it — including one added later on a path nobody re-reads. Derived, the
    /// unset case is <see cref="FleetDeadlockSource.CollectorSilent"/>, which is the honest reading of a
    /// card carrying no band and the only default that cannot inflate the fleet's coverage.</para></summary>
    [JsonPropertyName("deadlock_source")]
    public FleetDeadlockSource DeadlockSource =>
        FleetDeadlockCoverage.ClassifyDeadlockSource(IsPostgres, DeadlockCollectorBand);

    [JsonPropertyName("total_threads")] public int? TotalThreads { get; init; }
    [JsonPropertyName("current_workers")] public int? CurrentWorkers { get; init; }
    [JsonPropertyName("available_threads")] public int? AvailableThreads { get; init; }
    [JsonPropertyName("threads_waiting_for_cpu")] public int? ThreadsWaitingForCpu { get; init; }
    [JsonPropertyName("requests_waiting_for_threads")] public long? RequestsWaitingForThreads { get; init; }
    [JsonPropertyName("threads_severity")] public HealthSeverity ThreadsSeverity { get; init; }

    /* #12095: a PostgreSQL target has no worker-thread block, so the card carries its connection and uptime readings here. All seven
       PostgreSQL fields are null on a SQL Server card and left out of its JSON, so that card is unchanged. */

    /// <summary>PostgreSQL only: backends attached to a database at the newest <c>pg_database_stats</c> sample (the count
    /// <c>PG_CONNECTION_SATURATION</c> uses). Null when none was collected in the last 30 minutes.</summary>
    [JsonPropertyName("pg_connections")] [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] public long? PgConnections { get; init; }

    /// <summary>PostgreSQL only: the <c>max_connections</c> setting from the newest config snapshot (last 6 hours).</summary>
    [JsonPropertyName("pg_max_connections")] [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] public long? PgMaxConnections { get; init; }

    /// <summary>PostgreSQL only: <see cref="PgConnections"/> as a percent of <see cref="PgMaxConnections"/>, one decimal. Not the usable ceiling after reserved slots.</summary>
    [JsonPropertyName("pg_connection_percent")] [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] public double? PgConnectionPercent { get; init; }

    /// <summary>PostgreSQL only: seconds since the postmaster started, from the newest <c>pg_write_stats</c> row (last 2 hours) to the time of the read.</summary>
    [JsonPropertyName("pg_uptime_seconds")] [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] public long? PgUptimeSeconds { get; init; }

    /// <summary>PostgreSQL only: how many settings the newest config snapshot marks <c>pending_restart</c>. Null when no snapshot is in the last 6 hours, 0 when none are pending.</summary>
    [JsonPropertyName("pg_pending_restart_count")] [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] public int? PgPendingRestartCount { get; init; }

    /// <summary>PostgreSQL only: the names of those settings, set only when some are pending. The pending file value is not collected, so <c>get_pg_server_config</c> shows each one's running value.</summary>
    [JsonPropertyName("pg_pending_restart_settings")] [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] public IReadOnlyList<string>? PgPendingRestartSettings { get; init; }

    /// <summary>PostgreSQL only: one line for the card when settings wait for a restart, null otherwise.</summary>
    [JsonPropertyName("pg_pending_restart_advisory")] [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] public string? PgPendingRestartAdvisory { get; init; }

    [JsonPropertyName("healthy_collector_count")] public int HealthyCollectorCount { get; init; }

    /// <summary>#6828: collectors banded WARNING, so a footer or header that shows only healthy and failing does not leave them out or count them
    /// as healthy. <c>get_collection_health</c> lists the same collectors with status WARNING.</summary>
    [JsonPropertyName("warning_collector_count")] public int WarningCollectorCount { get; init; }

    /// <summary>#6828: Always On collectors on a server with Always On off, which <c>get_collection_health</c> lists as <c>not_collected</c> and
    /// the card does not count as healthy.</summary>
    [JsonPropertyName("not_collected_collector_count")] public int NotCollectedCollectorCount { get; init; }

    /// <summary>#6932: collectors the monitored server refused (NO_PERMISSIONS) or lacks an extension for (EXTENSION_MISSING), the two bands
    /// a person fixes at the monitored server. Healthy + warning + failed + not collected + this = <c>collector_count</c>. It does not move
    /// <c>collector_severity</c>, so an optional collector refused after an upgrade shows here without turning the card yellow.</summary>
    [JsonPropertyName("no_permission_collector_count")] public int NoPermissionCollectorCount { get; init; }
    [JsonPropertyName("failed_collector_count")] public int FailedCollectorCount { get; init; }

    /// <summary>
    /// Collectors on this server that WERE producing rows and now report a named skip every cycle
    /// (#3819) — the number an install countersign reads instead of a status word.
    ///
    /// <para><b>The reading it exists to end.</b> The <c>.453</c> install took <c>pg_statement_stats</c>
    /// from 85% productive to <c>EXTENSION_MISSING</c> every cycle on 23 of 50 PostgreSQL clusters. That
    /// status is a legitimate resting state for an optional module, so every surface read it as one — and
    /// for the first day the collectors' own band read HEALTHY besides, because their last productive
    /// cycle was hours old and the staleness ladder had nothing to fire on. The countersign accepted it
    /// for 24 hours. A named skip on a collector that had been producing is a different fact from the
    /// same status on one that never has, and this is the card's half of telling them apart.</para>
    ///
    /// <para><b>Deliberately NOT a component of <see cref="FailedCollectorCount"/>, and never to be added
    /// to it.</b> The two populations overlap: a regression reads HEALTHY-floored-to-WARNING on day one
    /// and FAILING on day two, regressed throughout. They are separate axes of the same rows, so a sum
    /// would double-count exactly the servers this is for. <see cref="CollectorSeverity"/> still grades
    /// the FAILING share alone, because widening a severity is a separate question with its own evidence
    /// bar.</para>
    /// </summary>
    [JsonPropertyName("regressed_collector_count")] public int RegressedCollectorCount { get; init; }

    /// <summary>Every collector banded for this server in the health window, on any band (#3539 A8d) — the
    /// denominator <c>collector_severity</c> grades <c>failed_collector_count</c> against. Not
    /// healthy + failed: STALE, WARNING, STOPPED and the permission bands are banded collectors that are
    /// neither. Zero with nothing failing bands <c>collector_severity</c> Unknown, not Healthy (#3539
    /// A6): no collector has been banded for this server, so there is no collection to call clean.</summary>
    [JsonPropertyName("collector_count")] public int CollectorCount { get; init; }

    /// <summary>The gaps in this server's SQL Server Agent alert setup (#6874), from the newest <c>agent_alerts</c> capture in the last
    /// two hours through <see cref="AgentAlertStatus.Evaluate"/> (the words come from there, so the page, the Viewer and the tool agree).
    /// Null when the setup has no gap, when no capture is that fresh, and on every server that never captures (Azure SQL Database, Azure SQL
    /// Managed Instance, Amazon RDS, PostgreSQL). A chip on the card and nothing more: no band reads it. A firing that told no operator is not
    /// here, because it needs two captures; <c>get_agent_alerts</c> reports that one.</summary>
    [JsonPropertyName("agent_alert_gaps")] public IReadOnlyList<FleetAgentAlertGap>? AgentAlertGaps { get; init; }
    /// <summary>The overdue full backups, log backups and CHECKDBs on this server (#6873), from the newest <c>database_protection</c> capture in the
    /// last three hours through <see cref="DatabaseProtectionBands.OverdueFacts"/> (the one judgment, so the page, the Viewer, the alerts and
    /// <c>get_database_protection</c> agree). Null when nothing is overdue, when no capture is that fresh, and on a platform-managed server (Azure SQL Database,
    /// Managed Instance, Amazon RDS), where the age is shown and never judged. A chip on the card and nothing more: no band reads it.</summary>
    [JsonPropertyName("database_protection_overdue")] public IReadOnlyList<FleetDatabaseProtectionOverdue>? DatabaseProtectionOverdue { get; init; }
    /// <summary>#7561: true when the card carries a tile that no band reads and that still wants a person: a Warning identity capacity tile, an Agent alert
    /// setup gap or an overdue backup or CHECKDB. The band, the dot and the strip counts ignore it. <c>worst_servers</c> and <c>additional_problem_count</c> count
    /// such a server (its <c>band</c> stays Healthy) and the web page sorts it above a server without one. A CRITICAL identity tile is not here: it bands the server Critical.</summary>
    [JsonPropertyName("has_advisory_tile")] public bool HasAdvisoryTile => AdvisoryTiles.Count > 0;
    /// <summary>#7561: the names of those tiles ("Identity capacity", "Agent alerts", "Protection"), from <see cref="ServerHealthClassifier.AdvisoryTiles"/>, the one
    /// rule the Viewer's Needs attention list reads too. Empty when the server has none.</summary>
    [JsonPropertyName("advisory_tiles")] public IReadOnlyList<string> AdvisoryTiles { get; init; } = Array.Empty<string>();
    [JsonPropertyName("collector_severity")] public HealthSeverity CollectorSeverity { get; init; }

    /// <summary>The worst per-metric band, or Unknown when NOT ONE metric on the card was measured (#3539
    /// A6) — which <c>band</c> then reads as Warning, the never-collected server's band, rather than
    /// Healthy.</summary>
    [JsonPropertyName("overall_metric_severity")] public HealthSeverity OverallMetricSeverity { get; init; }

    /// <summary>How many of the card's per-metric severities carried a real reading when it banded (#3528)
    /// — the band's fold skips Unknown, so a card can read Healthy off one measured metric of six. When
    /// this is below <see cref="MetricCount"/>, the band label deserves the qualifier ("Healthy — 1 of 6
    /// measured"); the web fleet page renders exactly that. Purely descriptive: it feeds neither the band
    /// nor the worst-first score, so rank-neutrality of Unknown is unchanged — with the one exception
    /// #3539 A6 draws at zero: a card measuring NOTHING is not Healthy (see <c>overall_metric_severity</c>),
    /// and its <c>reason</c> says so.</summary>
    [JsonPropertyName("measured_metric_count")] public int MeasuredMetricCount { get; init; }

    /// <summary>The denominator for <see cref="MeasuredMetricCount"/> — how many per-metric severities the
    /// card carries at all. Published rather than assumed at six so a consumer never hardcodes a figure the
    /// next metric row changes.</summary>
    [JsonPropertyName("metric_count")] public int MetricCount { get; init; }

    /// <summary>The card's raw per-metric inputs, for re-scoring in the rollup (not serialized).</summary>
    [JsonIgnore]
    public ServerHealthMetrics ToHealthMetricsValue => ToHealthMetrics();

    internal ServerHealthMetrics ToHealthMetrics() => new()
    {
        CpuPercentForAlert = TotalCpuPercent ?? CpuPercent,
        /* #3281: the three travel together, because the band reads the capacity figure on the Performance
           Insights arm and the source is what decides which. Omitting them here would leave the CPU DOT
           banded on the ceiling while the overall band and the fleet score fell back to
           percent-of-allocated — a card contradicting itself, and a routine scale-up ranked as maxed out. */
        CapacityUtilizationPercent = FleetCpuProvenance.CapacityInputPercent(AcuUtilizationPercent, TotalCpuPercent ?? CpuPercent, CpuSource, IsAurora || HasCapacityHistory),
        CpuSource = CpuSource,
        /* Re-derived from IsPostgres rather than read back off the published fields. On PostgreSQL the four
           memory fields are published as null (#7560) and HasMemoryPressure is already null on the card, so this
           guard is a safety net: the ranking must never get a memory measurement the card says it does not have.
           The blocking count below is a PostgreSQL target's captures that saw blocking (#7616), null when none ran. */
        HasMemoryPressure = IsPostgres ? null : HasMemoryPressure,
        /* The wait count the card shows and banded on (#7028). */
        BlockingCount = BlockingMeasured ? BlockingCount : null,
        BlockingCapturesTaken = IsPostgres ? BlockingCaptures ?? 0 : null,
        PeakSnapshotWaitSeconds = MaxSnapshotWaitMs.HasValue ? MaxSnapshotWaitMs.Value / 1000.0 : null,
        MaxBlockedSeconds = MaxBlockingWaitMs / 1000.0,
        /* #3539 A3: the count's denominator, for the same reason the deadlock window travels below. */
        BlockingWindow = BlockingWindow,
        /* The engine's own instrument's count since #3539, handed to the re-band exactly as the card
           banded it: measured on every SQL Server card, and on a PostgreSQL card only when a difference
           was taken - see DeadlockMeasured. */
        DeadlockCount = DeadlockMeasured ? DeadlockCount : null,
        /* #3368: the three travel together for the reason the CPU trio above does. Without the window the
           re-band would have no denominator and the worst-first score would rank every deadlocking server
           at Warning; without the tiers it would rank them against the shipped pair while the card's own
           dot used the store's. */
        DeadlockWindow = DeadlockWindow,
        DeadlockRateThresholds = DeadlockRateThresholds,
        BlockingBandThresholds = BlockingBandThresholds,
        TotalThreads = TotalThreads,
        AvailableThreads = AvailableThreads,
        ThreadsWaitingForCpu = ThreadsWaitingForCpu ?? 0,
        RequestsWaitingForThreads = RequestsWaitingForThreads ?? 0,
        FailedCollectorCount = FailedCollectorCount,
        /* #3539 A8d: the share's denominator, or the re-band would grade presence-flat again. */
        CollectorCount = CollectorCount,
        IdentityCapacityCritical = IsIdentityCritical(IdentityCapacity),
        DatabaseStateCritical = DatabaseStates is { CriticalCount: > 0 },
        AgReplicaUnhealthy = AgReplicaProblems is { Count: > 0 },
    };

    internal static bool IsIdentityCritical(FleetIdentityCapacity? identityCapacity) =>
        identityCapacity is { ColumnsAtBar: > 0 } && string.Equals(identityCapacity.WorstBand, IdentityCapacityMath.BandCritical, StringComparison.Ordinal);
}

/// <summary>One server's database states for the fleet card (#7647). <see cref="Collected"/> false is "not collected", with no counts to read as zero.
/// <see cref="CollectedAt"/> is the newest snapshot's time as UTC ISO text, null when not collected.</summary>
public sealed record FleetDatabaseStates(
    [property: JsonPropertyName("collected")] bool Collected,
    [property: JsonPropertyName("deviation_count")] int DeviationCount,
    [property: JsonPropertyName("critical_count")] int CriticalCount,
    [property: JsonPropertyName("deviations")] IReadOnlyList<DatabaseStateDeviation> Deviations,
    [property: JsonPropertyName("collected_at")] string? CollectedAt = null)
{
    internal static FleetDatabaseStates Of(DatabaseStateRead read)
    {
        if (!read.Collected)
        {
            return new FleetDatabaseStates(false, 0, 0, Array.Empty<DatabaseStateDeviation>(), null);
        }

        /* Critical states first, so the tile and the reason name the ones that band the server before any "and N more". */
        var critical = DarlingDatabaseStateDeviations.Critical(read.Deviations);
        var ordered = critical.Concat(read.Deviations.Where(d => !critical.Contains(d))).ToList();
        /* The newest snapshot's time (UTC ISO text), so a reader can tell a 2-minute-old state from a 119-minute-old one. */
        var collectedAt = read.NewestCollectionUtc?.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
        return new FleetDatabaseStates(true, ordered.Count, critical.Count, ordered, collectedAt);
    }

    /// <summary>The Needs attention clause (see <see cref="DarlingDatabaseStateDeviations.Reason"/>).</summary>
    [JsonIgnore] public string Reason => DarlingDatabaseStateDeviations.Reason(Deviations);
}

/// <summary>The identity columns at a bar on one server, as the fleet card carries them (#6875).</summary>
public sealed record FleetIdentityCapacity(
    [property: JsonPropertyName("worst_band")] string WorstBand,
    [property: JsonPropertyName("columns_at_bar")] int ColumnsAtBar,
    /* #7561: how many of those are at the critical bar, so the reason can say "1 at its limit, 4 near it" rather than call all five critical. */
    [property: JsonPropertyName("critical_columns")] int CriticalColumns,
    /* #8928: how many of the critical columns have no values left. Only those are "at their limit" in the reason. Required, so a site that forgets it does not
       compile and print "near it" for a full column. */
    [property: JsonPropertyName("exhausted_columns")] int ExhaustedColumns,
    /* #7416: the fullest column and its figures, so the tile names what to open. Table is schema.table. Remaining is digits (an identity bigint
       does not fit a JSON number) and null when the collector did not store the value. */
    [property: JsonPropertyName("worst_database")] string? WorstDatabase = null,
    [property: JsonPropertyName("worst_table")] string? WorstTable = null,
    [property: JsonPropertyName("worst_column")] string? WorstColumn = null,
    [property: JsonPropertyName("worst_percent_used")] double? WorstPercentUsed = null,
    [property: JsonPropertyName("worst_values_remaining")] string? WorstValuesRemaining = null,
    /* #8818: which grade set the worst column's band (percent or days) and its days left, null with one sample, so a column banded on days reads as intended. */
    [property: JsonPropertyName("worst_band_reason")] string? WorstBandReason = null,
    [property: JsonPropertyName("worst_days_to_exhaustion")] double? WorstDaysToExhaustion = null)
{
    internal static FleetIdentityCapacity Of(string band, int columns, int criticalColumns, IdentityColumnFact? worst, int exhaustedColumns) =>
        worst is null
            ? new FleetIdentityCapacity(band, columns, criticalColumns, exhaustedColumns)
            : new FleetIdentityCapacity(
                band, columns, criticalColumns, exhaustedColumns, worst.DatabaseName,
                string.IsNullOrEmpty(worst.SchemaName) ? worst.TableName : worst.SchemaName + "." + worst.TableName,
                worst.ColumnName, worst.StoredPercent,
                worst.ValuesRemaining?.ToString(CultureInfo.InvariantCulture),
                worst.BandReason, worst.Exhaustion?.DaysLeft is double days ? Math.Round(days, 1) : null);
}

/// <summary>One tag on a fleet card — read-only, for the web pills (#2020). Serialized snake_case like the card.
/// <c>colour</c> is the stored <c>#RRGGBB</c> or null (null renders as a neutral pill, matching the desktop
/// apps); tagging itself stays with the Viewer / Lite.</summary>
public sealed class FleetTag
{
    [JsonPropertyName("id")] public int Id { get; init; }
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("colour")] public string? Colour { get; init; }
}

/// <summary>One node in the fleet's tag forest — read-only, for the web tree/group rendering (#2020). Carries the
/// hierarchy (<c>parent_id</c>, null at a root) and the ordering the desktop FleetView projects with; a
/// <c>colour</c> of null renders as a neutral header, matching the pills.</summary>
public sealed class FleetTagNode
{
    [JsonPropertyName("id")] public int Id { get; init; }
    [JsonPropertyName("name")] public string Name { get; init; } = "";
    [JsonPropertyName("parent_id")] public int? ParentId { get; init; }
    [JsonPropertyName("sort_order")] public int SortOrder { get; init; }
    [JsonPropertyName("colour")] public string? Colour { get; init; }
}

/// <summary>One entry in the fleet's worst-first "Needs attention" ranking.</summary>
public sealed class FleetRankedServer
{
    [JsonPropertyName("server_id")] public int ServerId { get; init; }
    [JsonPropertyName("display_name")] public string DisplayName { get; init; } = "";
    [JsonPropertyName("band")] public FleetHealthBand Band { get; init; }
    [JsonPropertyName("band_label")] public string BandLabel => ServerHealthClassifier.BandLabel(Band);
    [JsonPropertyName("score")] public long Score { get; init; }
    [JsonPropertyName("reason")] public string Reason { get; init; } = "";
    /// <summary>#7561: the tiles that put this server in the list when its band alone would not. A <c>band</c> of Healthy with names here is a server listed for
    /// an Identity capacity warning, an Agent alerts gap or an overdue backup or CHECKDB. Empty when the server has none, whatever its band.</summary>
    [JsonPropertyName("advisory_tiles")] public IReadOnlyList<string> AdvisoryTiles { get; init; } = Array.Empty<string>();
}

/// <summary>The full fleet roll-up payload — the pre-banded per-server cards, the band counts, the cross-server
/// totals, and the worst-first ranking. The web dashboard's <c>/api/fleet</c> body and the
/// <c>get_fleet_overview</c> MCP tool's serialized result.</summary>
public sealed class FleetOverviewResult
{
    [JsonPropertyName("generated_at")] [JsonConverter(typeof(UtcInstantJsonConverter))] public DateTime GeneratedAt { get; init; }
    [JsonPropertyName("window_start")] [JsonConverter(typeof(UtcInstantJsonConverter))] public DateTime WindowStart { get; init; }
    [JsonPropertyName("window_end")] [JsonConverter(typeof(UtcInstantJsonConverter))] public DateTime WindowEnd { get; init; }
    [JsonPropertyName("total_servers")] public int TotalServers { get; init; }
    [JsonPropertyName("healthy_count")] public int HealthyCount { get; init; }
    [JsonPropertyName("warning_count")] public int WarningCount { get; init; }
    [JsonPropertyName("critical_count")] public int CriticalCount { get; init; }
    [JsonPropertyName("offline_count")] public int OfflineCount { get; init; }
    [JsonPropertyName("servers_with_collection_failures")] public int ServersWithCollectionFailures { get; init; }
    [JsonPropertyName("total_blocking_events")] public long TotalBlockingEvents { get; init; }

    /// <summary>#7616 / #3631: the unit(s) <see cref="TotalBlockingEvents"/> adds up. It sums SQL Server blocked waits and PostgreSQL blocking
    /// captures, so with both engines in the fleet this names both. Null when the fleet has no server.</summary>
    [JsonPropertyName("total_blocking_detail")] public string? TotalBlockingDetail { get; init; }
    [JsonPropertyName("total_deadlocks")] public long TotalDeadlocks { get; init; }

    /// <summary>The Blocking totals tile's band (#6927): the fleet's blocking waits per hour and longest block against the
    /// store's blocking tiers, through the same classifier the cards use. Unknown when no card has a blocking source.</summary>
    [JsonPropertyName("total_blocking_severity")] public HealthSeverity TotalBlockingSeverity { get; init; }

    /// <summary>The Deadlocks totals tile's band (#6927): the fleet's deadlocks per hour against the store's deadlock tiers.</summary>
    [JsonPropertyName("total_deadlock_severity")] public HealthSeverity TotalDeadlockSeverity { get; init; }

    /// <summary>How much of the fleet <see cref="TotalDeadlocks"/> actually read a deadlock source for, with
    /// the causes named (#3017). Never null — a total with no denominator beside it is the defect.</summary>
    [JsonPropertyName("deadlock_coverage")] public FleetDeadlockCoverage DeadlockCoverage { get; init; } = new();

    [JsonPropertyName("additional_problem_count")] public int AdditionalProblemCount { get; init; }
    [JsonPropertyName("worst_servers")] public IReadOnlyList<FleetRankedServer> WorstServers { get; init; } = Array.Empty<FleetRankedServer>();
    [JsonPropertyName("cards")] public IReadOnlyList<FleetServerCard> Cards { get; init; } = Array.Empty<FleetServerCard>();

    /// <summary>The full tag forest for the read-only web tree/group rendering (#2020) — every tag with its
    /// parent, ordering, and colour, so the fleet page can group cards under a nested tag tree even when a parent
    /// tag has no directly-assigned servers. Empty when no tags are defined. Assignment/editing stays desktop-only.</summary>
    [JsonPropertyName("tags")] public IReadOnlyList<FleetTagNode> Tags { get; init; } = Array.Empty<FleetTagNode>();

    /// <summary>How many whole seconds older than <see cref="GeneratedAt"/> the collection-health half of this
    /// roll-up is (#3735): 0 when the 7-day collector-health scan ran for this call, otherwise the age of the
    /// memoized scan it was served from — under 60 on a hit, because that is how long
    /// <c>DarlingFleetReader</c> serves one scan before re-reading. The half it qualifies is every card's
    /// <c>healthy_collector_count</c> / <c>failed_collector_count</c> / <c>collector_count</c> /
    /// <c>collector_severity</c> / <c>deadlock_collector_band</c> / <c>deadlock_source</c>, and the fleet's
    /// <c>servers_with_collection_failures</c> and <c>deadlock_coverage</c>; <c>generated_at</c> minus this is
    /// that half's own reference instant. Everything else on the payload was read for this call. Published
    /// so an agent that just watched a collector fail and re-reads the fleet a moment later knows why the dot
    /// has not moved yet, and because a roll-up that serves a memo without saying so is a roll-up whose
    /// freshness has to be trusted. Trailing and additive.</summary>
    [JsonPropertyName("collection_health_age_seconds")] public int CollectionHealthAgeSeconds { get; init; }

    /// <summary>Whether collection is paused (the service's pause flag), with who paused it and when if the command queue still
    /// holds that. Absent when the store could not be read for it.</summary>
    [JsonPropertyName("collection"), System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public FleetCollectionState? Collection { get; init; }
}

/// <summary>The pause flag on the fleet roll-up: <c>paused_by</c> and <c>paused_utc</c> (naive UTC) are present only when the store still holds the pause that set it.</summary>
public sealed class FleetCollectionState
{
    [JsonPropertyName("paused")] public bool Paused { get; init; }

    [JsonPropertyName("paused_by"), System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public string? PausedBy { get; init; }

    [JsonPropertyName("paused_utc"), System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public DateTime? PausedUtc { get; init; }
}
