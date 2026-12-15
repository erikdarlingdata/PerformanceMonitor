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
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>#11334: the Query Store plan fetch's pending set from a collection_log row. Each figure is null when the row recorded none (every row written before V356), never zero.</summary>
internal sealed record PlanFetchPendingFigures(int? Pending, int? OldestSeconds, int? LeftOut);

/// <summary>
/// Service-side reads for the core data-read MCP tools (<see cref="DarlingMcpDataTools"/>) — the
/// SAME collected data the viewer's <c>ViewerDataService.*</c> partials read, adapted here so the
/// MCP host never references the WPF viewer project. Each read is a STORED read (no live
/// monitored-server hit), keyed by <c>server_id</c> and windowed on the naive-UTC
/// <c>collection_time</c> prefix — the reliable clock every Darling read windows on, sent
/// <c>Kind=Unspecified</c> because the store's columns are <c>timestamp without time zone</c>
/// (a <c>Kind=Utc</c> DateTime maps to timestamptz and throws since Npgsql 6.0).
///
/// <para>
/// The result shapes mirror Lite's <c>Mcp*Tools</c> field-for-field (the same tool names the
/// Dashboard and Lite expose), because Darling's store is Lite's DuckDB schema column-for-column
/// (<see cref="Storage.PgSchemaGenerator"/>) — the same reason the existing
/// <see cref="DarlingMcpTools"/> mirror Lite's analysis tools. Every SQL string is a public const so
/// Darling.Tests can pin the dialect + columns without a live Postgres. Where a view exists the read
/// uses the <c>v_*</c> passthrough (the Darling-analysis convention); <c>server_properties</c> and
/// <c>procedure_stats</c> have NO <c>v_*</c> view (they are not in
/// <see cref="Storage.PgSchemaGenerator.AllPassthroughViews"/>) so those reads hit the base table, exactly
/// like the viewer's twins and the merged <see cref="DarlingStoredPlanReader"/>. Any read that projects
/// <c>query_text</c> or <c>query_plan_xml</c> MUST go through <c>v_query_stats</c>, which resolves the
/// #1767 payload dimensions — the base table's inline columns are NULL on every row written since.
/// </para>
/// </summary>
internal static partial class DarlingDataReader
{
    /* ─────────────────────────── result records ─────────────────────────── */

    /// <summary>One raw CPU ring-buffer sample: sample_time (naive UTC — the stored UTC twin since V134, else de-skewed) + the SQL and
    /// other-process CPU percentages. The tool buckets these to 1-minute averages.</summary>
    public sealed record CpuSample(DateTime SampleTime, int SqlServerCpu, int OtherProcessCpu);

    /// <summary>One aggregated wait type over the window — summed deltas; resource / signal-pct are
    /// computed by the tool (mirroring Lite's <c>WaitStatsRow</c>).</summary>
    public sealed record WaitStatRow(string WaitType, long TotalWaitingTasks, long TotalWaitTimeMs, long TotalSignalWaitTimeMs);

    /// <summary>One point of a single wait type's per-second trend.</summary>
    public sealed record WaitTrendPoint(DateTime CollectionTime, double WaitTimeMsPerSecond, double SignalWaitTimeMsPerSecond);

    /// <summary>The latest memory_stats snapshot (Lite's <c>MemoryStatsRow</c>); utilization is
    /// computed by the tool. The row carries NO engine edition: the tool reads the edition once from the registry
    /// (<c>DarlingEngineCapability.EngineEditionAsync</c>), the one every Darling MCP engine gate reads, and builds the payload
    /// from this row and that value. On an Azure SQL Database (5) <c>TotalPhysicalMemoryMb</c> is the database's memory limit and
    /// <c>AvailablePhysicalMemoryMb</c> the room left under it.</summary>
    public sealed record MemoryStatsRow(
        DateTime CollectionTime, double TotalPhysicalMemoryMb, double AvailablePhysicalMemoryMb,
        double TotalPageFileMb, double AvailablePageFileMb, string SystemMemoryState, string SqlMemoryModel,
        double TargetServerMemoryMb, double TotalServerMemoryMb, double BufferPoolMb, double PlanCacheMb);

    /// <summary>One memory clerk's footprint at the latest snapshot.</summary>
    public sealed record MemoryClerkRow(string ClerkType, double MemoryMb);

    /* #2484: the two series behind the viewer's Current Waits tab. Both read waiting_tasks, which the
       snapshot reads already expose row-by-row -- get_waiting_tasks answers "what is waiting now" and
       never "was it worse an hour ago", which is the question that decides whether anything is wrong. */

    /*
        One row of the RAW per-run collection log, as opposed to the CollectorHealth rollup above.
        The rollup answers "is this collector healthy over seven days"; this answers "what happened
        on each run", which is the question an operator actually has when collection looks wrong and
        the rollup says HEALTHY. Durations are split the way the collectors report them -- total, the
        part spent on the monitored server, and the part spent writing to the store -- because a
        collector that is slow because the target is slow needs a different fix from one that is slow
        because the store is.
    */
    public sealed record CollectionLogEntry(
        string CollectorName,
        DateTime CollectionTime,
        double? DurationMs,
        double? SqlDurationMs,
        double? StoreDurationMs,
        long? RowsCollected,
        string? Status,
        string? ErrorMessage,
        double? SqlOpenMs = null,
        double? SqlDrainMs = null,
        double? WatermarkMs = null,
        long? DrainRowsRead = null,
        long? DrainBytesRead = null,
        double? DrainLastReadMs = null,
        int? TargetSessionId = null,
        double? SweepPeerMaxMs = null,
        /* V110 (#2860): the per-database fetch split, SUMMED across the run's fan-out. Nullable per HALF -
           a run that fetched text but no plans has the five text figures and NULL plans. NULL means no
           fetch ran (see V110's doc comment for why that is the honest reading here and why it cannot be
           told apart from a sub-millisecond fetch). Never populated on the same row as SqlOpenMs above:
           these come from the ENUMERATED path, which never sets V108's measured flag, and those come from
           the server-scoped one, which performs no deferred fetch. The two are complementary, not
           alternatives. */
        double? PlanFetchProbeMs = null,
        double? PlanFetchTargetMs = null,
        double? PlanFetchWriteMs = null,
        long? PlanFetchIdsAttempted = null,
        long? PlanFetchProbeIds = null,
        double? TextFetchProbeMs = null,
        double? TextFetchTargetMs = null,
        double? TextFetchWriteMs = null,
        long? TextFetchIdsAttempted = null,
        long? TextFetchProbeIds = null,
        /* V213 (#6254): which host a Query Store run read from, e.g. "replica 12, primary 2 (redo_behind: Sales)". NULL on every run
           written before the setting existed and on every run of a server with the setting off: the tools then show nothing. */
        string? ReadSource = null)
    {
        /* The residual, derived rather than read (V108 stores no other_ms column on purpose): open + drain
           + this SUM to SqlDurationMs by construction, so a large value here is a real finding - cost in
           our own code between the phases, in neither database - and never a stale copy. NULL when the run
           recorded no split, so "not measured" stays distinct from "measured zero". Clamped at zero: the
           phases run on separate stopwatches and tiny skew must not surface as a negative. */
        public double? SqlOtherMs =>
            SqlDurationMs is null || SqlOpenMs is null || SqlDrainMs is null
                ? null
                : Math.Max(0, SqlDurationMs.Value - SqlOpenMs.Value - SqlDrainMs.Value);

        /// <summary>
        /// The milliseconds inside <see cref="SqlDurationMs"/> that were spent against the monitoring
        /// STORE rather than the monitored target (#3192). NULL when this run performed no deferred fetch,
        /// which is every collector but the plan/text-fetching ones and most runs of even those.
        ///
        /// <para><b>Why a target-side column contains store time at all.</b> On the ENUMERATED path the
        /// driver's per-item stopwatch wraps the whole <c>readItem</c> closure
        /// (<c>EnumeratedCollectorDriver.RunAsync</c>), and for <c>query_store</c> that closure calls
        /// <c>FetchAndStorePlansAsync</c> / <c>FetchAndStoreQueryTextAsync</c> — each of which round-trips
        /// the store to learn what content is already held and then writes back what came off the target.
        /// Two of those three steps are Postgres, and all three are billed to <c>sql_duration_ms</c>. The
        /// store probe is the largest single term in both: 55.4% of <c>plan_fetch</c> and 80.6% of
        /// <c>text_fetch</c> measured over 38.2 h on 42 members (V110), and on one production run 107,334 ms
        /// of a 124,972 ms "target-side" figure — 86% — against a plan-plus-text target time of 6,494 ms.</para>
        ///
        /// <para><b>Probe and write, not target.</b> <c>*FetchTargetMs</c> is genuinely the monitored
        /// server's work and belongs where it is; only the probe round trip and the write-back are ours.</para>
        ///
        /// <para><b>Derived, never stored</b> — the <see cref="SqlOtherMs"/> and #2859 rule: a persisted copy
        /// could drift from the parent it decomposes, and deriving it means it applies RETROACTIVELY to every
        /// row written since V110 rather than only to rows written after this change. Nothing about
        /// <c>sql_duration_ms</c> moves, so the 90-day <c>collector_cost</c> series and the rows already in
        /// the store stay comparable with each other and with what follows.</para>
        ///
        /// <para><b>A FLOOR on the store share, not the whole of it, and the gap is named rather than
        /// implied.</b> The enumerated path's per-item watermark refresh is also inside the same stopwatch and
        /// is also a store read — plus a store WRITE on the catch-up/adaptive path
        /// (<c>CollectorContext.PerItemWatermarkMs</c>) — but that path never sets V108's measured flag, so
        /// <c>watermark_ms</c> is NULL on precisely the rows this property is non-null on and the component is
        /// recorded nowhere. So <c>SqlDurationMs - SqlStoreMs</c> is an UPPER bound on target-side time, not
        /// the target-side time.</para>
        /// </summary>
        public double? SqlStoreMs =>
            PlanFetchProbeMs is null && TextFetchProbeMs is null
                ? null
                : (PlanFetchProbeMs ?? 0) + (PlanFetchWriteMs ?? 0)
                    + (TextFetchProbeMs ?? 0) + (TextFetchWriteMs ?? 0);
    }

    /// <summary>One database file's latest I/O snapshot; avg latency is computed by the tool.
    /// <para><paramref name="SampleIntervalSeconds"/> (#3540): the measured seconds the deltas accrued over;
    /// 0 is the calculator's "no delta knowable" marker (first sighting, counter reset, gap past the policy)
    /// and null is a pre-V127 row that never recorded one. The tool reports latency as null on a 0 rather than
    /// the "0.00 ms" a restart used to render.</para></summary>
    public sealed record FileIoRow(
        string DatabaseName, string FileName, string FileType, string PhysicalName, double? SizeMb,
        long DeltaReads, long DeltaWrites, long DeltaReadBytes, long DeltaWriteBytes,
        long DeltaStallReadMs, long DeltaStallWriteMs, int? SampleIntervalSeconds)
    {
        /// <summary>What to show in place of a size when <c>SizeMb</c> is null, else null. A null size is the log
        /// file of an Azure SQL Database Hyperscale database: the log lives in the log service, so the collector
        /// stores no size for it.</summary>
        public string? SizeNote => SizeMb is null ? PerformanceMonitor.Collectors.FileIoStatsCollector.NoSizeLabel : null;

        /// <summary>True when the row's deltas are the calculator's unknowable marker — a stored interval of
        /// exactly 0. NULL (pre-V127, interval never recorded) is NOT unknowable: those rows keep the
        /// pre-#3540 reading, because nothing about them can say otherwise.</summary>
        public bool IsUnknowable => SampleIntervalSeconds == 0;
    }

    /// <summary>One tempdb space-usage sample over the window.</summary>
    public sealed record TempDbSample(
        DateTime CollectionTime, double UserObjectReservedMb, double InternalObjectReservedMb,
        double VersionStoreReservedMb, double TotalReservedMb, double UnallocatedMb,
        long TotalSessionsUsingTempDb, int TopSessionId, double TopSessionTempDbMb);

    /// <summary>One perfmon counter at the latest snapshot. <c>DeltaValue</c> is null on a gauge row, which
    /// stores no delta (V132, #3653 A7); <c>CntrType</c> is the DMV's type id as stored, null on a row written
    /// before the rung. <c>SampleIntervalSeconds</c> is the seconds the delta covers under the three-state rule
    /// (0 = no delta knowable, null on a gauge), the denominator of the row's per-second figure.</summary>
    public sealed record PerfmonRow(
        string CounterName, string InstanceName, long Value, long? DeltaValue, int? CntrType = null, int? SampleIntervalSeconds = null, string? ObjectName = null);

    /// <summary>One (database, query_hash) group's summed query-stats deltas over the window. Time
    /// metrics are in microseconds (converted to ms by the tool, matching Lite).</summary>
    public sealed record TopQueryRow(
        string DatabaseName, string QueryHash,
        /* #2012 stage 2: the statement's host object (schema.name), part of the GROUPING key — proc-hosted
           INSERT...EXEC callers sharing a hash now land in separate rows; null = ad-hoc/prepared, whose
           literal-collapse grouping is unchanged. */
        string? HostObjectName,
        string QueryPlanHash, string SqlHandle, string PlanHandle,
        long TotalExecutions, long TotalCpuUs, long TotalElapsedUs, long TotalLogicalReads, long TotalLogicalWrites,
        long TotalPhysicalReads, long TotalRows, long TotalSpills, int MinDop, int MaxDop,
        long MinCpuUs, long MaxCpuUs, long MinElapsedUs, long MaxElapsedUs, string? QueryText,
        /* #2012: distinct statement texts merged into this group; with stage 2's host-object split this
           flags the remaining ad-hoc literal blends (proc-hosted groups converge to 1). */
        long DistinctTexts,
        /* #2235: how many DISTINCT query_hash values this row rolled up. Always 1 in the default
           per-hash grouping — it is only interesting under host-object rollup, where it IS the finding:
           a proc whose dynamic SQL fragments across 21 hashes reports 21 here, which is the number that
           explains why top-N-by-hash could never surface it. */
        long DistinctQueryHashes = 1,
        /* The desktop grid's remaining columns; null on the hourly tier, which does not carry them. */
        TopQueryDetail? Detail = null);

    /// <summary>The per-group extremes and identity fields the desktop Top Queries grid shows beyond the core
    /// ranking columns. Every field is null when the store has no value. <c>LastExecutionTime</c> and
    /// <c>CreationTime</c> are naive UTC, converted from the monitored server's clock at the read.</summary>
    public sealed record TopQueryDetail(
        DateTime? LastExecutionTime, DateTime? CreationTime,
        long? MinPhysicalReads, long? MaxPhysicalReads, long? MinRows, long? MaxRows,
        long? MinGrantKb, long? MaxGrantKb, long? MinUsedGrantKb, long? MaxUsedGrantKb,
        long? MinIdealGrantKb, long? MaxIdealGrantKb, long? MinSpills, long? MaxSpills,
        long? MinReservedThreads, long? MaxReservedThreads, long? MinUsedThreads, long? MaxUsedThreads,
        long? TotalClrTimeUs, long? PlanGenerationNum, double? WorkerTimePerSecond);

    /// <summary>One (database, schema, object) group's summed procedure-stats deltas over the window.</summary>
    public sealed record TopProcedureRow(
        string DatabaseName, string SchemaName, string ObjectName, string ObjectType, string SqlHandle, string PlanHandle,
        long TotalExecutions, long TotalCpuUs, long TotalElapsedUs, long TotalLogicalReads, long TotalLogicalWrites,
        long TotalPhysicalReads, long TotalSpills, long MinCpuUs, long MaxCpuUs, long MinElapsedUs, long MaxElapsedUs,
        /* The desktop grid's remaining columns; null on the hourly tier, which does not carry them. */
        TopProcedureDetail? Detail = null);

    /// <summary>The per-group extremes and times the desktop Top Procedures grid shows beyond the core ranking
    /// columns. Every field is null when the store has no value. <c>LastExecutionTime</c> and <c>CachedTime</c>
    /// are naive UTC, converted from the monitored server's clock at the read.</summary>
    public sealed record TopProcedureDetail(
        DateTime? LastExecutionTime, DateTime? CachedTime,
        long? MinLogicalReads, long? MaxLogicalReads, long? MinPhysicalReads, long? MaxPhysicalReads,
        long? MinLogicalWrites, long? MaxLogicalWrites, long? MinSpills, long? MaxSpills);

    /// <summary>
    /// One Query Store (database, query_id, plan_id, query_hash, replica_role) group's interval averages.
    /// <c>ReplicaRole</c> is part of the grouping key, not a decoration: on SQL 2022+ with Query Store for
    /// secondary replicas the primary holds one shared Query Store carrying every replica's rows, so
    /// omitting it would report primary and secondary workload blended into one row. NULL when the server
    /// did not attribute the row (pre-2022, or a 2022 standalone).
    /// </summary>
    public sealed record QueryStoreRow(
        string DatabaseName, long QueryId, long PlanId, string QueryHash, string QueryPlanHash, string ExecutionTypeDesc, string? ModuleName,
        long TotalExecutions, double AvgDurationMs, double AvgCpuTimeMs, double AvgLogicalReads,
        double AvgLogicalWrites, double AvgPhysicalReads, double AvgRowcount, DateTime? LastExecutionTime, string QueryText,
        string? ReplicaRole);

    /// <summary>One server-list entry — the registry row plus its newest collection instant (drives the
    /// freshness-derived status the tool assigns; the viewer has no live ping either).
    /// <para><c>EngineKind</c> and <c>PostgresMajorVersion</c> ride along because the row's version label is
    /// engine-aware (#3145): without the discriminator this read fed <c>SqlMajorVersion</c> — <c>0</c> at
    /// every PostgreSQL target — through a SQL-Server-only table and published "SQL Server v0".</para>
    /// <para><c>RegisteredAt</c> is the registry's <c>created_date</c>, the server's first successful connect
    /// (#3967). The newest-collection read has no window, but the collection log's retention bounds what it
    /// can see, and the registration is what tells a server whose history retention dropped (Offline) from
    /// one that has never collected.</para>
    /// <para><c>SqlEngineEdition</c> is <c>servers.sql_engine_edition</c>, read because the version label needs
    /// it: an Azure SQL Database reports major <c>12</c>, which the year table would publish as "SQL Server
    /// 2014". The two Azure editions (5 and 8) label as the platform instead; null, 0 and every other edition
    /// leave the label to <c>SqlMajorVersion</c>.</para></summary>
    public sealed record ServerListRow(
        int ServerId,
        string ServerName,
        string? DisplayName,
        int? SqlMajorVersion,
        DateTime? LastCollection,
        string? EngineKind = null,
        int? PostgresMajorVersion = null,
        DateTime? RegisteredAt = null,
        int? SqlEngineEdition = null,
        IReadOnlyList<string>? SameMachineAs = null,
        decimal MonthlyCostUsd = 0m,
        DateTime? ConnectDownSince = null,
        string? LastConnectError = null,
        bool Attempted = false,
        bool IsEnabled = true);

    /// <summary>The latest server_properties snapshot (Lite's <c>ServerPropertiesRow</c>).
    /// <paramref name="UtcOffsetMinutes"/> is the offset IN FORCE at that collection (V16; null on a pre-V16 row)
    /// and <paramref name="TimeZoneId"/> the engine's own zone name beside it (V134, #3653 item 13, Q8) — null
    /// where the engine cannot say, which is every SQL Server before 2022 and a real, common value rather than
    /// a miss. <paramref name="VcoreCount"/> is the vCore count the collector parses from an Azure SQL Database's
    /// service objective (null off Azure SQL Database, and for a DTU-model objective or an elastic pool, which name no vCores) — what
    /// the database is given there, where <paramref name="CpuCount"/> is the schedulers it can see (possibly more than its vCores) and
    /// the memory, socket, cores-per-socket and hyperthread figures beside it describe the HOST. <paramref name="SqlServerStartTime"/> is the instance start in the
    /// server's LOCAL wall clock (#11197), null where the engine did not report it; <c>get_server_properties</c> moves it to UTC with the offset and zone above.</summary>
    public sealed record ServerPropertiesReadRow(
        DateTime CollectionTime, string Edition, string ProductVersion, string ProductLevel, string? ProductUpdateLevel,
        int EngineEdition, int CpuCount, int HyperthreadRatio, long PhysicalMemoryMb, int SocketCount, int CoresPerSocket,
        bool IsHadrEnabled, bool IsClustered, string? EnterpriseFeatures, string? ServiceObjective,
        int? UtcOffsetMinutes = null, string? TimeZoneId = null, int? VcoreCount = null, DateTime? SqlServerStartTime = null);

    /* ─────────────────────────── CPU ─────────────────────────── */

    /// <summary>
    /// Raw per-sample CPU (the viewer's <c>CpuUtilizationSql</c>): every ring-buffer sample since the
    /// window start, its instant in naive UTC — the stored <c>sample_time_utc</c> where the row carries one
    /// (V134, #3653 item 13, Q7: the collector writes the same instant in UTC beside the unchanged local
    /// stamp), else <c>sample_time</c> de-skewed from the monitored server's LOCAL wall clock by subtracting
    /// the per-batch UTC offset (#1262). The COALESCE order is the ruling ("readers prefer the new column
    /// when present"): a post-rung row is placed by a measured UTC instant, exact across a DST transition;
    /// a pre-rung row keeps the derivation, which rounds a straddling batch to one side and is the hour-wrong
    /// placement the column retires — nothing is backfilled, because the offset a server had at a past
    /// sample's instant is what the store never recorded. Windows on <c>collection_time</c> (the reliable
    /// naive-UTC clock, not the server-local sample_time). Reads the base <c>cpu_utilization_stats</c> table
    /// (the de-skew window function needs collection_time alongside sample_time). The output alias stays
    /// <c>sample_time</c>, so <c>ORDER BY sample_time</c> orders on the projected UTC value and the payload
    /// field keeps its name while its value is UTC either way. $1 server_id, $2 window start, $3 window end
    /// (naive UTC).
    /// </summary>
    public const string CpuUtilizationSql = """
        SELECT
            COALESCE(
                sample_time_utc,
                sample_time
                    - INTERVAL '15 minutes'
                      * ROUND(EXTRACT(EPOCH FROM (
                            MAX(sample_time) OVER (PARTITION BY server_id, collection_time) - collection_time
                        )) / 900.0)::double precision) AS sample_time,
            sqlserver_cpu_utilization,
            other_process_cpu_utilization
        FROM cpu_utilization_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY sample_time
        """;

    public static async Task<List<CpuSample>> GetCpuUtilizationAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var samples = new List<CpuSample>();
        await using var command = postgres.CreateCommand(CpuUtilizationSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            samples.Add(new CpuSample(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt32(2)));
        }

        return samples;
    }

    /// <summary>
    /// CPU BUCKETED (#3960): <see cref="CpuUtilizationSql"/>'s de-skewed samples, byte for byte, averaged per bucket of
    /// <c>$4</c> minutes on the samples' own UTC instant — the tool used to bucket every sample to the minute in C#,
    /// after reading a week of them (40,000 rows on an Azure SQL DB source) — with the busiest sample's SQL and total
    /// CPU beside the averages and the sample count. A NULL SQL reading counts as 0, as the per-sample reader always read
    /// it. A NULL other-process reading (#7682: SQL Server on Linux before 2025 CU1 cannot report host CPU) is NOT 0: the other, total, idle and
    /// peak-total figures average or take the maximum over the rows that have one, so a bucket with none returns NULL for all four and a bucket
    /// that mixes both keeps what it can measure. Each point is stamped at its bucket's start, the first clamped to the window's start (#11218): a
    /// window that opens inside a bucket stamps that bucket at the window's start, the rule every other bucketed trend read uses
    /// (<c>GREATEST(date_bin(...), $2)</c>). The window is on collection_time and a collection can carry samples from before it, which
    /// join that first point. $1 server_id, $2/$3 window (naive UTC), $4 the bucket width in minutes.
    /// </summary>
    public const string CpuUtilizationBucketedSql = $"""
        SELECT
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', sample_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            AVG(COALESCE(sqlserver_cpu_utilization, 0)) AS sql_server_cpu,
            AVG(other_process_cpu_utilization) AS other_process_cpu,
            AVG(COALESCE(sqlserver_cpu_utilization, 0) + other_process_cpu_utilization) AS total_cpu,
            AVG(CASE WHEN other_process_cpu_utilization IS NOT NULL
                     THEN GREATEST(0, 100 - (COALESCE(sqlserver_cpu_utilization, 0) + other_process_cpu_utilization)) END) AS idle_cpu,
            MAX(COALESCE(sqlserver_cpu_utilization, 0)) AS peak_sql_server_cpu,
            MAX(COALESCE(sqlserver_cpu_utilization, 0) + other_process_cpu_utilization) AS peak_total_cpu,
            COUNT(*) AS samples
        FROM (
        {CpuUtilizationSql}
        ) AS samples
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>Runs <see cref="CpuUtilizationBucketedSql"/>.</summary>
    public static async Task<List<CpuBucketPoint>> GetCpuBucketsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var items = new List<CpuBucketPoint>();
        await using var command = postgres.CreateCommand(CpuUtilizationBucketedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new CpuBucketPoint(
                reader.GetDateTime(0),
                Convert.ToDouble(reader.GetValue(1)),
                reader.IsDBNull(2) ? null : Convert.ToDouble(reader.GetValue(2)),
                reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3)),
                reader.IsDBNull(4) ? null : Convert.ToDouble(reader.GetValue(4)),
                Convert.ToInt32(reader.GetValue(5)),
                reader.IsDBNull(6) ? null : Convert.ToInt32(reader.GetValue(6)),
                reader.GetInt64(7)));
        }

        return items;
    }

    public sealed record CpuWindowAggregate(int SampleCount, DateTime? FirstSample, DateTime? LastSample, double? AvgSqlCpuPercent);

    /// <summary>
    /// The attributed-CPU denominator's pieces (#2320): sample count, coverage bounds, and average SQL
    /// CPU% over the window. Windowed on collection_time — the SAME bounds the top-queries/procedures
    /// rankings use — so numerator and denominator share collection gaps; sample_time skew is irrelevant
    /// to an average. $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string CpuWindowAggregateSql = """
        SELECT
            COUNT(*),
            MIN(collection_time),
            MAX(collection_time),
            AVG(sqlserver_cpu_utilization)::double precision
        FROM cpu_utilization_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        """;

    public static async Task<CpuWindowAggregate> GetCpuWindowAggregateAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CpuWindowAggregateSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new CpuWindowAggregate(0, null, null, null);
        }

        return new CpuWindowAggregate(
            reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture),
            reader.IsDBNull(1) ? null : reader.GetDateTime(1),
            reader.IsDBNull(2) ? null : reader.GetDateTime(2),
            reader.IsDBNull(3) ? null : reader.GetDouble(3));
    }

    /* ─────────────────────────── wait stats ─────────────────────────── */

    /// <summary>
    /// Aggregated wait stats over the window — Lite's <c>GetWaitStatsAsync</c>: summed deltas per
    /// wait_type, heaviest first. The SUMs CAST to bigint for the typed GetInt64 reader (Postgres
    /// <c>SUM(bigint)</c> is numeric). Lite's per-user IgnoredWaitTypes exclusion is dropped (headless
    /// has no per-user ignore config — the viewer's wait reads drop it the same way). $1 server_id, $2/$3
    /// window (naive UTC), $4 row cap.
    ///
    /// <para>The cap is a PARAMETER, not a literal (#3541 A3). It was <c>LIMIT 50</c> while the tool advertised
    /// a <c>limit</c> up to 1,000 and applied it with <c>Take(limit)</c>, so a caller asking for every wait
    /// type on a server that had observed 80 silently got 50 — the same shape <c>DarlingPgWaitReader</c> fixed
    /// for the PostgreSQL twin. The tool passes <c>limit + 1</c> and reads the extra row as truncation.</para>
    ///
    /// <para>A wait stored under two spellings is one row with the summed values. Four wait names were stored with
    /// the trailing space <c>sys.dm_os_wait_stats</c> reports before the collector began trimming them (#4884), and a
    /// store upgraded across that change holds both spellings. The inner query is the per-spelling aggregation this
    /// read always ran, so the chunk scans keep their partial aggregation; the outer query merges the spellings on
    /// <c>rtrim(wait_type)</c>, once per group rather than once per row. Sums of sums are exact.</para>
    /// </summary>
    public const string WaitStatsSql = """
        SELECT
            rtrim(wait_type) AS wait_type,
            CAST(SUM(waiting_tasks) AS bigint) AS total_waiting_tasks,
            CAST(SUM(wait_time_ms) AS bigint) AS total_wait_time_ms,
            CAST(SUM(signal_wait_time_ms) AS bigint) AS total_signal_wait_time_ms
        FROM
        (
            SELECT
                wait_type,
                SUM(delta_waiting_tasks) AS waiting_tasks,
                SUM(delta_wait_time_ms) AS wait_time_ms,
                SUM(delta_signal_wait_time_ms) AS signal_wait_time_ms
            FROM v_wait_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY wait_type
        ) AS per_spelling
        GROUP BY rtrim(wait_type)
        ORDER BY SUM(wait_time_ms) DESC
        LIMIT $4
        """;

    /// <summary>The <paramref name="cap"/> heaviest wait types over the window. Callers detecting truncation
    /// pass <c>limit + 1</c> and read the extra row as the signal.</summary>
    public static async Task<List<WaitStatRow>> GetWaitStatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, CancellationToken cancellationToken = default)
    {
        var rows = new List<WaitStatRow>();
        await using var command = postgres.CreateCommand(WaitStatsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddWindow(command, serverId, startUtc, endUtc);
        AddInt(command, cap);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new WaitStatRow(
                reader.GetString(0),
                reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3)));
        }

        return rows;
    }

    /// <summary>
    /// The distinct wait types collected over the window, heaviest first — feeds the get_wait_trend
    /// "not_collected" hint (Lite's <c>GetDistinctWaitTypesAsync</c>). Like <see cref="WaitStatsSql"/>, it sums per
    /// stored spelling and then merges the spellings on <c>rtrim(wait_type)</c>, so a wait stored under two spellings
    /// is one clean name. $1 server_id, $2/$3 window.
    /// </summary>
    public const string DistinctWaitTypesSql = """
        SELECT rtrim(wait_type) AS wait_type
        FROM
        (
            SELECT
                wait_type,
                SUM(delta_wait_time_ms) AS total_delta
            FROM v_wait_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY wait_type
        ) AS per_spelling
        GROUP BY rtrim(wait_type)
        ORDER BY SUM(total_delta) DESC
        """;

    public static async Task<List<string>> GetDistinctWaitTypesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<string>();
        await using var command = postgres.CreateCommand(DistinctWaitTypesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddWindow(command, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(reader.GetString(0));
        }

        return items;
    }

    /// <summary>
    /// Whether this server has EVER recorded a wait sample, ignoring any window.
    /// <para>Lets an empty get_wait_types say WHICH kind of nothing it found. "No wait types in the last N
    /// hours" is true both of a quiet window and of a server nothing has been stored for, and those want
    /// opposite responses — widen the window, versus go find out why collection is not running. Reads
    /// <c>v_wait_stats</c>, the same source <see cref="DistinctWaitTypesSql"/> reads, so it can never
    /// report "collected" for rows the read cannot see. LIMIT 1, so it stops at the first row.</para>
    /// </summary>
    public const string HasAnyWaitStatSql = """
        SELECT 1
        FROM v_wait_stats
        WHERE server_id = $1
        LIMIT 1
        """;

    /// <summary>Runs <see cref="HasAnyWaitStatSql"/>.</summary>
    public static async Task<bool> HasAnyWaitStatAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(HasAnyWaitStatSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>
    /// A single wait type's per-second trend — Lite's <c>GetWaitStatsTrendAsync</c>: the interval rate is
    /// this collection's delta divided by the seconds the delta accrued over. $1 server_id, $2 wait_type,
    /// $3/$4 window (naive UTC).
    ///
    /// <para><b>The interval is the STORED one where the row has it (#3540).</b> <c>wait_stats</c> carries
    /// <c>sample_interval_seconds</c> since V127 — the calculator's measured seconds, 0 when no delta was
    /// knowable (first sighting, counter reset, a gap past the policy). A 0 maps to NULL through
    /// <c>NULLIF</c>, so the rate is NULL rather than the confident 0.00 ms/sec this read used to emit at
    /// exactly the moments (restarts) it was unknowable; the reader drops the row (a missing sample, never a
    /// fabricated idle one). A NULL interval is a pre-V127 row whose interval was never recorded, and for
    /// those the LAG over collection_time (the truncate-then-diff epoch idiom proven value-identical
    /// DuckDB↔Postgres) is what this read always did, so history keeps rendering. The first row of the
    /// window has no prior and no stored interval either way — NULL, not 0.</para>
    /// </summary>
    public const string WaitTrendSql = $"""
        WITH {WaitRawCte}
        SELECT
            collection_time,
            CASE WHEN interval_seconds > 0 THEN CAST(delta_wait_time_ms AS DOUBLE PRECISION) / interval_seconds END AS wait_time_ms_per_second,
            CASE WHEN interval_seconds > 0 THEN CAST(delta_signal_wait_time_ms AS DOUBLE PRECISION) / interval_seconds END AS signal_wait_time_ms_per_second
        FROM raw
        WHERE collection_time > $3
        ORDER BY collection_time
        """;

    /// <summary>The wait trend's per-row read (#3960): shared, so the per-collection statement and the bucketed one
    /// read the same rows with the same three-state interval.
    /// <para>The name matches both spellings a wait can be stored under: <c>$2</c> and <c>$2 || ' '</c>. Four wait
    /// names were stored with the trailing space <c>sys.dm_os_wait_stats</c> reports before the collector began
    /// trimming them (#4884), so a trend by the clean name would otherwise stop at the upgrade. <c>wait_type</c> stays
    /// bare, so the filter reads the column as stored. One wait per call, so the <c>LAG</c> needs no partition and
    /// runs across the spelling change.</para></summary>
    private const string WaitRawCte = """
        raw AS
        (
            SELECT
                collection_time,
                delta_wait_time_ms,
                delta_signal_wait_time_ms,
                CASE WHEN sample_interval_seconds IS NULL
                     THEN extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER (ORDER BY collection_time))))
                     ELSE NULLIF(sample_interval_seconds, 0)
                END AS interval_seconds
            FROM v_wait_stats
            WHERE server_id = $1
            AND   wait_type IN ($2, $2 || ' ')
            /* A pre-V127 row takes its interval from the row before it, so the row stamped on $3 is read as that predecessor only:
               the read below drops it, and every row it returns was collected in ($3, $4]. */
            AND   collection_time >= $3
            AND   collection_time <= $4
        )
        """;

    /// <summary>
    /// The wait trend BUCKETED (#3960): <see cref="WaitTrendSql"/>'s rows gathered into buckets of <c>$5</c> minutes.
    /// Only a collection whose rate is knowable counts — each one's wait, signal wait and seconds are NULL through a
    /// no-ELSE CASE otherwise, the same collections the per-collection reader drops — and a bucket holding none of
    /// them is left out, as the reader left such a collection out. A bucket's rate is its summed wait over the
    /// seconds its rated collections covered — time-weighted, never an average of per-collection rates — and its
    /// peak is the busiest single collection, so a one-minute pile-up survives a ten-minute bucket.
    /// $1 server_id, $2 wait_type, $3/$4 window (naive UTC), $5 the bucket width in minutes.
    /// </summary>
    public const string WaitTrendBucketedSql = $"""
        WITH {WaitRawCte},
        rated AS
        (
            SELECT
                collection_time,
                CASE WHEN interval_seconds > 0 THEN CAST(delta_wait_time_ms AS DOUBLE PRECISION) END AS rated_wait_ms,
                CASE WHEN interval_seconds > 0 THEN CAST(delta_signal_wait_time_ms AS DOUBLE PRECISION) END AS rated_signal_ms,
                CASE WHEN interval_seconds > 0 THEN interval_seconds END AS rated_seconds,
                CASE WHEN interval_seconds > 0 THEN CAST(delta_wait_time_ms AS DOUBLE PRECISION) / interval_seconds END AS wait_time_ms_per_second
            FROM raw
            WHERE collection_time > $3
        )
        SELECT
            GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $3) AS bucket_start,
            SUM(rated_wait_ms) / SUM(rated_seconds) AS wait_time_ms_per_second,
            SUM(rated_signal_ms) / SUM(rated_seconds) AS signal_wait_time_ms_per_second,
            MAX(wait_time_ms_per_second) AS peak_wait_time_ms_per_second
        FROM rated
        GROUP BY 1
        HAVING COUNT(rated_seconds) > 0
        ORDER BY 1
        """;

    /// <summary>Runs <see cref="WaitTrendBucketedSql"/>: only buckets holding a rated collection come back.</summary>
    public static async Task<List<WaitBucketPoint>> GetWaitBucketsAsync(
        NpgsqlDataSource postgres, int serverId, string waitType, DateTime startUtc, DateTime endUtc, int bucketMinutes,
        CancellationToken cancellationToken = default)
    {
        var items = new List<WaitBucketPoint>();
        await using var command = postgres.CreateCommand(WaitTrendBucketedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddText(command, waitType);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new WaitBucketPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : Convert.ToDouble(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0 : Convert.ToDouble(reader.GetValue(2)),
                reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3))));
        }

        return items;
    }

    public static async Task<List<WaitTrendPoint>> GetWaitTrendAsync(
        NpgsqlDataSource postgres, int serverId, string waitType, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<WaitTrendPoint>();
        await using var command = postgres.CreateCommand(WaitTrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddText(command, waitType);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* A NULL rate is an unknowable interval (#3540) — the row is dropped rather than read as 0. Both
               rates share one interval, so they are NULL together; the first is the test. */
            if (reader.IsDBNull(1))
            {
                continue;
            }

            items.Add(new WaitTrendPoint(
                reader.GetDateTime(0),
                reader.GetDouble(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2)));
        }

        return items;
    }

    /* ─────────────────────────── memory ─────────────────────────── */

    /// <summary>
    /// The latest memory_stats snapshot — the viewer's <c>LatestMemoryStatsSql</c>. The eight MB metrics
    /// are <c>numeric(18,2)</c> and CAST to double precision for the typed reader. $1 server_id.
    /// </summary>
    public const string LatestMemoryStatsSql = """
        SELECT
            collection_time,
            CAST(total_physical_memory_mb AS double precision),
            CAST(available_physical_memory_mb AS double precision),
            CAST(total_page_file_mb AS double precision),
            CAST(available_page_file_mb AS double precision),
            system_memory_state,
            sql_memory_model,
            CAST(target_server_memory_mb AS double precision),
            CAST(total_server_memory_mb AS double precision),
            CAST(buffer_pool_mb AS double precision),
            CAST(plan_cache_mb AS double precision)
        FROM v_memory_stats
        WHERE server_id = $1
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    public static async Task<MemoryStatsRow?> GetLatestMemoryStatsAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(LatestMemoryStatsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new MemoryStatsRow(
            reader.GetDateTime(0),
            reader.IsDBNull(1) ? 0 : reader.GetDouble(1),
            reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
            reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
            reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
            reader.IsDBNull(5) ? "" : reader.GetString(5),
            reader.IsDBNull(6) ? "" : reader.GetString(6),
            reader.IsDBNull(7) ? 0 : reader.GetDouble(7),
            reader.IsDBNull(8) ? 0 : reader.GetDouble(8),
            reader.IsDBNull(9) ? 0 : reader.GetDouble(9),
            reader.IsDBNull(10) ? 0 : reader.GetDouble(10));
    }

    /// <summary>
    /// The latest memory-clerk breakdown — Lite's <c>GetLatestMemoryClerksAsync</c>: every clerk at the
    /// newest collection, heaviest first. memory_mb is <c>numeric(18,2)</c> → double precision. $1 server_id.
    /// <c>collection_time</c> rides along on every row (#3541 A10) so the tool can say WHEN the snapshot it
    /// serves was taken — the same statement as the rows, never a second read that could stamp the next one.
    /// </summary>
    public const string LatestMemoryClerksSql = """
        SELECT clerk_type, CAST(memory_mb AS double precision), collection_time
        FROM v_memory_clerks
        WHERE server_id = $1
        AND   collection_time = (SELECT MAX(collection_time) FROM v_memory_clerks WHERE server_id = $1)
        ORDER BY memory_mb DESC
        """;

    public static async Task<LatestSnapshot<MemoryClerkRow>> GetLatestMemoryClerksAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        var rows = new List<MemoryClerkRow>();
        DateTime? capturedAt = null;
        await using var command = postgres.CreateCommand(LatestMemoryClerksSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new MemoryClerkRow(
                reader.GetString(0),
                reader.IsDBNull(1) ? 0 : reader.GetDouble(1)));
            capturedAt ??= reader.GetDateTime(2);
        }

        return new LatestSnapshot<MemoryClerkRow>(capturedAt, rows);
    }

    /* ─────────────────────────── file I/O ─────────────────────────── */

    /// <summary>
    /// The latest file-I/O snapshot per database file — Lite's <c>GetLatestFileIoStatsAsync</c>, ordered
    /// by total stall descending; avg latency (stall/op) is computed by the tool. size_mb is
    /// <c>numeric</c> → double precision, and NULL for the log file of an Azure SQL Database Hyperscale database;
    /// the delta columns are bigint. $1 server_id, $2 the chosen databases (#5244: one text[], NULL for every database; the
    /// anchor subquery is NOT filtered). <c>collection_time</c>
    /// is the trailing column (#3541 A10): the snapshot's stamp, read once and published as <c>captured_at</c>.
    /// </summary>
    public const string LatestFileIoStatsSql = """
        SELECT
            database_name,
            file_name,
            file_type,
            physical_name,
            CAST(size_mb AS double precision),
            delta_reads,
            delta_writes,
            delta_read_bytes,
            delta_write_bytes,
            delta_stall_read_ms,
            delta_stall_write_ms,
            sample_interval_seconds,
            collection_time
        FROM v_file_io_stats
        WHERE server_id = $1
        AND   collection_time = (SELECT MAX(collection_time) FROM v_file_io_stats WHERE server_id = $1)
        AND   ($2::text[] IS NULL OR database_name = ANY($2))
        ORDER BY (delta_stall_read_ms + delta_stall_write_ms) DESC, database_name, file_name
        """;

    /// <summary>
    /// When the newest file-I/O snapshot was taken, whatever databases it holds (#5244). A snapshot read filters ROWS and
    /// never moves its anchor, so a filtered read that finds no row asks this to tell "the chosen databases are not in the
    /// newest capture" (a true negative, <c>empty</c>) from "nothing was ever collected" (<c>unavailable</c>). NULL when no
    /// file I/O row exists for the server. $1 server_id.
    /// </summary>
    public const string LatestFileIoCaptureSql = """
        SELECT MAX(collection_time) FROM v_file_io_stats WHERE server_id = $1
        """;

    /// <summary>Runs <see cref="LatestFileIoCaptureSql"/>: the newest file-I/O capture's stamp, or null when none exists.</summary>
    public static async Task<DateTime?> GetLatestFileIoCaptureAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(LatestFileIoCaptureSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DateTime stamp ? stamp : null;
    }

    /// <summary>
    /// The newest file-I/O snapshot (#5244: <paramref name="databases"/> keeps the rows of the chosen databases; the default
    /// is every database). The filter is on the rows only: the capture the rows come from is the server's newest whatever the
    /// filter, so a filtered and an unfiltered call show the same capture.
    /// </summary>
    public static async Task<LatestSnapshot<FileIoRow>> GetLatestFileIoStatsAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases = default, CancellationToken cancellationToken = default)
    {
        var rows = new List<FileIoRow>();
        DateTime? capturedAt = null;
        await using var command = postgres.CreateCommand(LatestFileIoStatsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        command.Parameters.Add(databases.Parameter());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new FileIoRow(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? "" : reader.GetString(2),
                reader.IsDBNull(3) ? "" : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetDouble(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                reader.IsDBNull(11) ? null : reader.GetInt32(11)));
            capturedAt ??= reader.GetDateTime(12);
        }

        return new LatestSnapshot<FileIoRow>(capturedAt, rows);
    }

    /* ─────────────────────────── tempdb ─────────────────────────── */

    /// <summary>
    /// tempdb space-usage samples over the window — the viewer's <c>TempDbTrendSql</c>. MB columns are
    /// <c>numeric(18,2)</c> → double precision; total_sessions_using_tempdb is bigint, top_session_id is
    /// integer. $1 server_id, $2 window start, $3 window end (naive UTC).
    /// </summary>
    public const string TempDbTrendSql = """
        SELECT
            collection_time,
            CAST(user_object_reserved_mb AS double precision),
            CAST(internal_object_reserved_mb AS double precision),
            CAST(version_store_reserved_mb AS double precision),
            CAST(total_reserved_mb AS double precision),
            CAST(unallocated_mb AS double precision),
            total_sessions_using_tempdb,
            top_session_id,
            CAST(top_session_tempdb_mb AS double precision),
            CAST(log_total_mb AS double precision) AS log_total_mb,
            CAST(log_used_percent AS double precision) AS log_used_percent,
            log_reuse_wait_desc,
            log_truncation_holdup_reason,
            holder_session_id,
            holder_login_name,
            CAST(log_used_mb AS double precision) AS log_used_mb
        FROM v_tempdb_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY collection_time
        """;

    public static async Task<List<TempDbSample>> GetTempDbTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var samples = new List<TempDbSample>();
        await using var command = postgres.CreateCommand(TempDbTrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            samples.Add(new TempDbSample(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : reader.GetDouble(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetDouble(3),
                reader.IsDBNull(4) ? 0 : reader.GetDouble(4),
                reader.IsDBNull(5) ? 0 : reader.GetDouble(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt32(7),
                reader.IsDBNull(8) ? 0 : reader.GetDouble(8)));
        }

        return samples;
    }

    /// <summary>
    /// tempdb BUCKETED (#3960): <see cref="TempDbTrendSql"/>'s samples, byte for byte, gathered into buckets of
    /// <c>$4</c> minutes — each space figure averaged, the fullest collection's reserved and version-store space as
    /// the peaks, the most sessions any collection saw, and the single largest consumer (its session and its MB,
    /// the earliest on a tie). A NULL reading counts as 0, as the per-sample reader always read it. $1 server_id,
    /// $2/$3 window (naive UTC), $4 the bucket width in minutes.
    /// </summary>
    public const string TempDbTrendBucketedSql = $"""
        SELECT
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start,
            AVG(COALESCE(user_object_reserved_mb, 0)) AS user_objects_mb,
            AVG(COALESCE(internal_object_reserved_mb, 0)) AS internal_objects_mb,
            AVG(COALESCE(version_store_reserved_mb, 0)) AS version_store_mb,
            AVG(COALESCE(total_reserved_mb, 0)) AS total_reserved_mb,
            AVG(COALESCE(unallocated_mb, 0)) AS unallocated_mb,
            MAX(COALESCE(total_reserved_mb, 0)) AS peak_total_reserved_mb,
            MAX(COALESCE(version_store_reserved_mb, 0)) AS peak_version_store_mb,
            MAX(COALESCE(total_sessions_using_tempdb, 0)) AS sessions_using_tempdb,
            (array_agg(COALESCE(top_session_id, 0) ORDER BY COALESCE(top_session_tempdb_mb, 0) DESC, collection_time))[1] AS top_consumer_session_id,
            MAX(COALESCE(top_session_tempdb_mb, 0)) AS top_consumer_mb,
            MAX(log_used_percent) AS peak_log_used_percent,
            MAX(log_used_mb) AS peak_log_used_mb
        FROM (
        {TempDbTrendSql}
        ) AS samples
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>Runs <see cref="TempDbTrendBucketedSql"/>.</summary>
    public static async Task<List<TempDbBucketPoint>> GetTempDbBucketsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var items = new List<TempDbBucketPoint>();
        await using var command = postgres.CreateCommand(TempDbTrendBucketedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new TempDbBucketPoint(
                reader.GetDateTime(0),
                Convert.ToDouble(reader.GetValue(1)),
                Convert.ToDouble(reader.GetValue(2)),
                Convert.ToDouble(reader.GetValue(3)),
                Convert.ToDouble(reader.GetValue(4)),
                Convert.ToDouble(reader.GetValue(5)),
                Convert.ToDouble(reader.GetValue(6)),
                Convert.ToDouble(reader.GetValue(7)),
                Convert.ToInt64(reader.GetValue(8)),
                Convert.ToInt32(reader.GetValue(9)),
                Convert.ToDouble(reader.GetValue(10)),
                reader.IsDBNull(11) ? null : Convert.ToDouble(reader.GetValue(11)),
                reader.IsDBNull(12) ? null : Convert.ToDouble(reader.GetValue(12))));
        }

        return items;
    }

    /// <summary>
    /// The newest tempdb collection in the window, as far as the log's holder goes (#8881): the row the chart's last point comes from, so the
    /// web page can say who holds the oldest open tempdb transaction. The holder columns are NULL below 50 percent of the log used. $1 server_id,
    /// $2/$3 the window (naive UTC).
    /// </summary>
    public const string TempDbLogHolderSql = """
        SELECT
            collection_time,
            holder_session_id,
            holder_login_name,
            holder_program_name,
            holder_begin_time,
            holder_log_bytes_used,
            log_truncation_holdup_reason,
            log_total_mb,
            log_reuse_wait_desc,
            log_used_percent
        FROM v_tempdb_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>Runs <see cref="TempDbLogHolderSql"/>; null when the window has no collection.</summary>
    public static async Task<TempDbLogHolder?> GetNewestTempDbLogHolderAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(TempDbLogHolderSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new TempDbLogHolder(
            DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
            reader.IsDBNull(1) ? null : reader.GetInt32(1),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc),
            reader.IsDBNull(5) ? null : reader.GetInt64(5),
            reader.IsDBNull(6) ? null : reader.GetString(6),
            reader.IsDBNull(7) ? null : Convert.ToDouble(reader.GetValue(7)),
            reader.IsDBNull(8) ? null : reader.GetString(8),
            reader.IsDBNull(9) ? null : Convert.ToDouble(reader.GetValue(9)));
    }

    /// <summary>
    /// The worst tempdb log-pressure sample inside the window (#10350, #10369), gated by the #9247 predicate so
    /// a reusable log with no holder (Log Reuse Wait NOTHING, no captured holder) never invents noise. An unknown
    /// (NULL) wait is not reusable, the same as <c>AlertEngine.IsTempDbLogReusableWithNoHolder</c> judges it, so a
    /// no-holder row at the holder floor with a NULL wait still counts. Ranks by <c>log_used_percent DESC</c> FIRST so a
    /// 97 percent spike with no holder columns is the peak and a 60 percent row with a holder cannot hide it, then a
    /// captured holder, <c>holder_log_bytes_used DESC, collection_time DESC</c>. $1 server_id, $2/$3 the window (naive UTC).
    /// </summary>
    public static readonly string TempDbPeakLogHolderSql = $$"""
        SELECT
            collection_time,
            holder_session_id,
            holder_login_name,
            holder_program_name,
            holder_begin_time,
            holder_log_bytes_used,
            log_truncation_holdup_reason,
            log_total_mb,
            log_reuse_wait_desc,
            log_used_percent
        FROM v_tempdb_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND (
            holder_session_id IS NOT NULL
            OR holder_begin_time IS NOT NULL
            OR holder_log_bytes_used IS NOT NULL
            OR (log_used_percent >= {{TempDbLogHolderLine.MinLogUsedPercent}} AND UPPER(TRIM(COALESCE(log_reuse_wait_desc, ''))) <> 'NOTHING')
        )
        ORDER BY
            COALESCE(log_used_percent, -1) DESC,
            CASE WHEN holder_session_id IS NOT NULL OR holder_begin_time IS NOT NULL OR holder_log_bytes_used IS NOT NULL THEN 0 ELSE 1 END,
            COALESCE(holder_log_bytes_used, -1) DESC,
            collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// The worst row that carries a captured holder inside the window (#10369), the second result beside
    /// <see cref="TempDbPeakLogHolderSql"/>: when the peak is a spike with no holder columns, this is the row that names who held the log.
    /// Ranks by <c>log_used_percent DESC, holder_log_bytes_used DESC, collection_time DESC</c>. $1 server_id, $2/$3 the window (naive UTC).
    /// </summary>
    public const string TempDbWorstHolderSql = """
        SELECT
            collection_time,
            holder_session_id,
            holder_login_name,
            holder_program_name,
            holder_begin_time,
            holder_log_bytes_used,
            log_truncation_holdup_reason,
            log_total_mb,
            log_reuse_wait_desc,
            log_used_percent
        FROM v_tempdb_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND (holder_session_id IS NOT NULL OR holder_begin_time IS NOT NULL OR holder_log_bytes_used IS NOT NULL)
        ORDER BY
            COALESCE(log_used_percent, -1) DESC,
            COALESCE(holder_log_bytes_used, -1) DESC,
            collection_time DESC
        LIMIT 1
        """;

    /// <summary>Runs <see cref="TempDbPeakLogHolderSql"/>; null when the window saw no log pressure or holder.</summary>
    public static Task<TempDbLogHolder?> GetPeakTempDbLogHolderAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        ReadTempDbLogRowAsync(postgres, TempDbPeakLogHolderSql, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>Runs <see cref="TempDbWorstHolderSql"/>; null when no collection in the window carried a holder.</summary>
    public static Task<TempDbLogHolder?> GetWorstTempDbLogHolderAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        ReadTempDbLogRowAsync(postgres, TempDbWorstHolderSql, serverId, startUtc, endUtc, cancellationToken);

    private static async Task<TempDbLogHolder?> ReadTempDbLogRowAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new TempDbLogHolder(
            DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
            reader.IsDBNull(1) ? null : reader.GetInt32(1),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetString(3),
            reader.IsDBNull(4) ? null : DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc),
            reader.IsDBNull(5) ? null : reader.GetInt64(5),
            reader.IsDBNull(6) ? null : reader.GetString(6),
            reader.IsDBNull(7) ? null : Convert.ToDouble(reader.GetValue(7)),
            reader.IsDBNull(8) ? null : reader.GetString(8),
            reader.IsDBNull(9) ? null : Convert.ToDouble(reader.GetValue(9)));
    }

    /* ─────────────────────────── perfmon ─────────────────────────── */

    /// <summary>
    /// The latest perfmon counters — Lite's <c>GetLatestPerfmonStatsAsync</c>: counter_name /
    /// instance_name / cntr_value / delta_cntr_value at the newest collection, with that collection's
    /// <c>collection_time</c> trailing (#3541 A10, published once as <c>captured_at</c>), the row's
    /// stored <c>cntr_type</c> after it (V132), and last the <c>sample_interval_seconds</c> a rate row's
    /// per-second figure divides by. $1 server_id.
    /// </summary>
    public const string LatestPerfmonStatsSql = """
        SELECT
            counter_name,
            instance_name,
            cntr_value,
            delta_cntr_value,
            collection_time,
            cntr_type,
            sample_interval_seconds,
            object_name
        FROM v_perfmon_stats
        WHERE server_id = $1
        AND   collection_time = (SELECT MAX(collection_time) FROM v_perfmon_stats WHERE server_id = $1)
        ORDER BY lower(counter_name), counter_name, instance_name
        """;

    public static async Task<LatestSnapshot<PerfmonRow>> GetLatestPerfmonStatsAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        var rows = new List<PerfmonRow>();
        DateTime? capturedAt = null;
        await using var command = postgres.CreateCommand(LatestPerfmonStatsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PerfmonRow(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                /* NULL stays NULL: a gauge row stores no delta (V132); 0 here would be a fabricated zero. */
                reader.IsDBNull(3) ? null : reader.GetInt64(3),
                reader.IsDBNull(5) ? null : reader.GetInt32(5),
                reader.IsDBNull(6) ? null : reader.GetInt32(6),
                reader.IsDBNull(7) ? null : reader.GetString(7)));
            capturedAt ??= reader.GetDateTime(4);
        }

        return new LatestSnapshot<PerfmonRow>(capturedAt, rows);
    }

    /* ─────────────────────────── top queries ─────────────────────────── */

    /// <summary>
    /// Top query-stats groups over the window — a focused projection of the viewer's <c>TopQueriesSql</c>
    /// (the columns Lite's get_top_queries_by_cpu returns): group by (database, query_hash), sum the
    /// deltas + carry min/max spreads, rank by summed <c>delta_worker_time</c> (CPU — the tool's promise;
    /// #3523, the viewer's duration grid keeps its elapsed ranking) descending, over-fetch
    /// candidates (top + 5, refilled by <c>TopFill</c>, #5313) to drop WAITFOR shells via the one latest-text lookup (#5309), cap at top. Summed bigints CAST back to bigint
    /// for the typed reader. The aggregate reads the base <c>query_stats</c> table (it projects no text);
    /// the text lookup reads <c>query_stats</c> plus <c>query_text_dim</c> for the newest row only, which resolves the #1767 payload dimension — the plan
    /// tools read it the same way. $1 server_id, $2/$3 window (naive UTC), $4 top, $5 database filter (NULL = all),
    /// $6 lifetime max_dop floor (0 = no parallelism filter; #3541 A13).
    /// $7 the candidate limit for pass 1 (#5313: top + 5 first, larger when the WAITFOR trim leaves a short page),
    /// $8 the databases to leave out (#7725: the ones the server dropped, ranked after the listed ones by a second read; NULL = none).
    /// </summary>
    public static readonly string TopQueriesSql = $"""
        WITH winners AS MATERIALIZED (
            /* #5226 pass 1 of 2: rank every group of the window on NARROW columns. The wide row (forty
               aggregates and the distinct-text count) forces a sort of wide rows when it shares the
               GROUP BY that ranks, so the ranking runs here without it and pass 2 builds the wide row for the
               winners only. Everything that decides which groups exist or survive is repeated from the shipped
               statement unchanged: the window, the database filter and the interval filter, the grouping key,
               both HAVING predicates and the parallelism floor below. The rank anchor below is the chosen ranking's sum (the
               anchor TopRankings.Apply replaces, exactly once), rank_cpu the CPU tie-break. Both sort NULLS LAST
               (PostgreSQL leads a DESC sort with NULL), and the group key ends the ORDER BY so the order is
               total: ties no longer fall to plan order. */
            SELECT
                database_name AS win_database_name,
                query_hash AS win_query_hash,
                host_object_name AS win_host_object_name,
                $RANK$ AS rank_metric,
                SUM(delta_worker_time) AS rank_cpu
            FROM query_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
           {DatabaseFilter.ExcludeClause("database_name", 8)}
            /*TAG:hash:query_hash*/
            /* #4394: excludes zero-interval rows (sample_interval_seconds = 0) through
               TimescaleSupport.IntervalHonestSourceFilter, the same filter the hourly successors
               bake into their CREATE, so a raw-served and an hourly-served read of the same window
               agree by construction. The collector writes a zero-interval row with zero deltas
               (CollectorDeltaCalculator's first-sighting, reset and gap cases), so this changes no
               total in practice. It keeps the two tiers from disagreeing if that ever stops holding. */
            AND   {TimescaleSupport.IntervalHonestSourceFilter}
            /* #2012 stage 2: host_object_name splits INSERT...EXEC callers that share a query_hash
               (each proc-hosted statement groups under its own host object), while ad-hoc rows carry
               NULL and keep collapsing into one group per hash exactly as before. */
            GROUP BY database_name, query_hash, host_object_name
            HAVING (SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0)
            /* #3541 A13: the parallelism filter is part of the QUERY, applied to the grouped population
               BEFORE the CPU ranking and the cap. It used to run in C# over the returned top-N page, so
               parallel_only=true on a box whose twenty hottest plans were serial answered an empty page while
               the window held parallel plans further down — and the engine's own CXPACKET advice sends agents
               to exactly that call. $6 is the group's lifetime max_dop floor: 0 admits every group (the
               unfiltered read, byte-identical in result to before), 2 is parallel_only, min_dop is itself. The
               COALESCE keeps a group whose max_dop was never captured (NULL) out of a filtered page, which is
               what the C# arm did too (null read as 0, and 0 > 1 is false). */
            AND COALESCE(MAX(max_dop), 0) >= $6
            ORDER BY rank_metric DESC NULLS LAST, rank_cpu DESC NULLS LAST, win_database_name, win_query_hash, win_host_object_name
            /* #5313: $7 is the candidate limit, not a fixed over-fetch of five. The caller starts at top plus five and, when the
               WAITFOR trim below leaves fewer than top rows while more candidates exist, asks again with a larger
               $7 (TopFill, at most three rounds). The final LIMIT stays $4. */
            LIMIT $7
        ),
        ranked AS (
            /* #5226 pass 2 of 2: the wide row, built only for pass 1's winners. It re-scans the SAME window
               with the SAME server, database and interval filters, or the distinct counts, the MAX handles and
               the min/max extremes would change. The key match is NULL-safe: host_object_name is NULL on every
               ad-hoc row (the majority), and a plain equality or IN would silently drop those groups. The
               COALESCE equality is only a hashable pre-filter (PostgreSQL cannot hash or merge an IS NOT
               DISTINCT FROM, so alone it would nested-loop every window row against every winner); the IS NOT
               DISTINCT FROM terms make the match exact. A winner is unique per key, so no row repeats. */
            /* #4394 and #8139: the interval filter sits on each measure, not on the pass, so the text pick below sees
               every row of the group as the lookup it replaced did, a first-sighting, reset or gap row (interval 0)
               included, while no measure takes such a row into a sum, an extreme, a handle or a count;
               last_execution_time is an observation and stays over every row. */
            SELECT
                database_name,
                query_hash,
                host_object_name,
                CAST(SUM(delta_execution_count) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_executions,
                CAST(SUM(delta_worker_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_cpu_us,
                CAST(SUM(delta_elapsed_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_elapsed_us,
                CAST(SUM(delta_logical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_reads,
                CAST(SUM(delta_logical_writes) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_writes,
                CAST(SUM(delta_physical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_physical_reads,
                CAST(SUM(delta_rows) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_rows,
                CAST(SUM(delta_spills) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_spills,
                MIN(min_dop) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_dop,
                MAX(max_dop) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_dop,
                MIN(min_worker_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_worker_time,
                MAX(max_worker_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_worker_time,
                MIN(min_elapsed_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_elapsed_time,
                MAX(max_elapsed_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_elapsed_time,
                MAX(query_plan_hash) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS query_plan_hash,
                MAX(sql_handle) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS sql_handle,
                MAX(plan_handle) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS plan_handle,
                /* An observation, not a measure: the newest time the plan ran, read over every row of the group, a
                   zero-interval row included, as the Viewer reads it. */
                MAX(last_execution_time) AS last_execution_time,
                MAX(creation_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS creation_time,
                MIN(min_physical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_physical_reads,
                MAX(max_physical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_physical_reads,
                MIN(min_rows) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_rows,
                MAX(max_rows) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_rows,
                MIN(min_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_grant_kb,
                MAX(max_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_grant_kb,
                MIN(min_used_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_used_grant_kb,
                MAX(max_used_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_used_grant_kb,
                MIN(min_ideal_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_ideal_grant_kb,
                MAX(max_ideal_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_ideal_grant_kb,
                MIN(min_spills) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_spills,
                MAX(max_spills) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_spills,
                MIN(min_reserved_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_reserved_threads,
                MAX(max_reserved_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_reserved_threads,
                MIN(min_used_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_used_threads,
                MAX(max_used_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_used_threads,
                MAX(total_clr_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS total_clr_time,
                MAX(plan_generation_num) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS plan_generation_num,
                MAX(CAST(delta_worker_time AS double precision) / NULLIF(sample_interval_seconds, 0) / 1000.0) AS worker_time_per_second,
                /* #2012: how many DISTINCT statement texts this hash group merged. query_hash is a
                   SHAPE hash — INSERT...EXEC statements naming DIFFERENT callee procs share one
                   (reproduced live), and ad-hoc literal variants collapse too — so a group with
                   distinct_texts > 1 is a BLEND whose representative text below is one member, not
                   the statement. Counted over the #1767 content digest already on every row (~free);
                   COUNT(DISTINCT) skips NULLs, so 0 means only pre-dimension legacy rows, which age
                   out with raw retention. */
                COUNT(DISTINCT query_text_digest) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS distinct_texts,
                /* #8136: the group's newest text-bearing row, picked in this pass over the winners' rows so latest_text
                   below is a lookup on the capped rows and not a third read of the window. The pick is a MAX over a byte
                   key that sorts the way the lookup used to: collection_time first (timestamp_send is its microseconds,
                   big-endian, positive for any collection date), then collection_id (the row collected last wins a tie;
                   int8send of a positive id), then the row's text as a flag byte and payload: 0x00 and the inline text
                   when the row carries one (pre-dimension rows only; v_query_stats' COALESCE prefers it), else 0x01 and
                   the 32-byte digest. Only rows that carry a text or a digest take part, which is the row the view gives
                   a text for. A MAX keeps one value per group and has a combine step, so the aggregate stays partial and
                   parallel where the planner wants it; an ordered array aggregate loses both. ByteaMaxSql writes the MAX in the
                   form PostgreSQL 16 and 17 run too, which have no max(bytea) (#9802). */
                {ByteaMaxSql.LatestTextKey("q.")} AS latest_text_key,
                MAX(w.rank_metric) AS rank_metric,
                MAX(w.rank_cpu) AS rank_cpu
            FROM (
                /* #8570: the window's rows of the winners' query hashes only, through idx_query_stats_server_hash_time
                   (server_id, query_hash, collection_time) where a store has it. The join below used to be the only thing that
                   narrowed this pass to the winners, so a 24-hour window scanned every row it had a second time (360,000 rows
                   and 36,700 pages to build 25 wide rows; 37,700 pages in all against 73,100 here). The equality is plain (an
                   IN semi-join, so a hash shared by two winners is read once, not once a winner) and cannot match a NULL
                   hash, so the second arm reads the NULL-hash rows, and only when a winner has a NULL hash. The join below stays
                   the exact NULL-safe match, so the groups and every figure are unchanged. */
                SELECT * FROM query_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   ($5::text[] IS NULL OR database_name = ANY($5))
                AND   query_hash IN (SELECT win_query_hash FROM winners)
                UNION ALL
                SELECT * FROM query_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   ($5::text[] IS NULL OR database_name = ANY($5))
                AND   query_hash IS NULL
                AND   EXISTS (SELECT 1 FROM winners WHERE win_query_hash IS NULL)
            ) AS q
            JOIN winners AS w
                ON  COALESCE(query_hash, '') = COALESCE(w.win_query_hash, '')
                AND database_name IS NOT DISTINCT FROM w.win_database_name
                AND query_hash IS NOT DISTINCT FROM w.win_query_hash
                AND host_object_name IS NOT DISTINCT FROM w.win_host_object_name
            GROUP BY database_name, query_hash, host_object_name
        ),
        latest_text AS MATERIALIZED (
            /* #5309, #8136: the representative text of EVERY ranked group, resolved for the capped rows only. Pass 2
               carries each group's newest text-bearing row out of its read of the winners' rows (latest_text_key: 8
               bytes of time, 8 of collection id, a flag byte at offset 16, then the payload from byte 18), so this reads
               at most $7 rows and the dimension: the inline text when that row has one (flag 0x00, pre-dimension rows
               only), else its digest (flag 0x01) resolved from query_text_dim, the rule v_query_stats' COALESCE gives.
               A digest resolves here unless its dimension row is missing, which the collector allows (#7419: a
               fact row is committed before its dimension row, and a failed dimension write is not retried);
               orphans and fallback_text below cover that key the way the lookup did. The group's own host object
               keeps one caller's text from labelling another's (#2012). MATERIALIZED, because the join to it below is
               NULL-safe (IS NOT DISTINCT FROM), which PostgreSQL cannot hash: left plain, it inlines this CTE into a
               nested loop and re-runs it per ranked row (a 120-candidate round scanned the 20,000-row query_text_dim
               10,000 times, 9,975 ms; materialized, 805 ms, same rows). The CTE is read once and the join probes its
               result. */
            SELECT
                k.database_name,
                k.query_hash,
                k.host_object_name,
                COALESCE(CASE WHEN get_byte(k.latest_text_key, 16) = 0 THEN convert_from(substring(k.latest_text_key FROM 18), 'UTF8') END, d.query_text) AS query_text
            FROM ranked AS k
            LEFT JOIN query_text_dim AS d ON d.digest = CASE WHEN get_byte(k.latest_text_key, 16) = 1 THEN substring(k.latest_text_key FROM 18) END
        ),
        orphans AS MATERIALIZED (
            /* #7419: the collector commits a fact row whose text digest has no dimension row (the dimension write follows
               the facts, and a failed one is not retried), so a pick can carry a digest the dimension cannot resolve.
               These are the capped rows whose pick did not resolve: a key that has a pick but no text. */
            SELECT k.database_name, k.query_hash, k.host_object_name
            FROM ranked AS k
            JOIN latest_text AS t
                ON  t.database_name IS NOT DISTINCT FROM k.database_name
                AND t.query_hash IS NOT DISTINCT FROM k.query_hash
                AND t.host_object_name IS NOT DISTINCT FROM k.host_object_name
            WHERE k.latest_text_key IS NOT NULL
            AND   t.query_text IS NULL
        ),
        fallback_text AS MATERIALIZED (
            /* The lookup latest_text replaced, run for the orphan keys only: the newest row of each whose inline text or
               dimension row exists, the rule v_query_stats' COALESCE gives. The EXISTS over orphans is an init plan that
               gates the window scan (a one-time filter in the plan), so with no orphans the window is not read at all;
               with one, this reads the window for that key's rows, as every read did before #8136. MATERIALIZED for
               the same reason latest_text is. */
            SELECT
                l.database_name,
                l.query_hash,
                l.host_object_name,
                COALESCE(l.query_text, d.query_text) AS query_text
            FROM
            (
                SELECT DISTINCT ON (q.database_name, q.query_hash, q.host_object_name)
                    q.database_name,
                    q.query_hash,
                    q.host_object_name,
                    q.query_text,
                    q.query_text_digest
                FROM query_stats AS q
                JOIN orphans AS o
                    ON  COALESCE(q.query_hash, '') = COALESCE(o.query_hash, '')
                    AND q.database_name IS NOT DISTINCT FROM o.database_name
                    AND q.query_hash IS NOT DISTINCT FROM o.query_hash
                    AND q.host_object_name IS NOT DISTINCT FROM o.host_object_name
                WHERE q.server_id = $1
                AND   q.collection_time > $2
                AND   q.collection_time <= $3
                AND   EXISTS (SELECT 1 FROM orphans)
                AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                ORDER BY q.database_name, q.query_hash, q.host_object_name, q.collection_time DESC, q.collection_id DESC
            ) AS l
            LEFT JOIN query_text_dim AS d ON d.digest = l.query_text_digest
        ),
        page AS (
        SELECT
            r.database_name,
            r.query_hash,
            r.host_object_name,
            r.query_plan_hash,
            r.sql_handle,
            r.plan_handle,
            r.total_executions,
            r.total_cpu_us,
            r.total_elapsed_us,
            r.total_reads,
            r.total_writes,
            r.total_physical_reads,
            r.total_rows,
            r.total_spills,
            r.min_dop,
            r.max_dop,
            r.min_worker_time,
            r.max_worker_time,
            r.min_elapsed_time,
            r.max_elapsed_time,
            COALESCE(t.query_text, f.query_text) AS query_text,
            r.distinct_texts,
            CAST(1 AS bigint) AS distinct_query_hashes,
            r.last_execution_time,
            r.creation_time,
            r.min_physical_reads,
            r.max_physical_reads,
            r.min_rows,
            r.max_rows,
            r.min_grant_kb,
            r.max_grant_kb,
            r.min_used_grant_kb,
            r.max_used_grant_kb,
            r.min_ideal_grant_kb,
            r.max_ideal_grant_kb,
            r.min_spills,
            r.max_spills,
            r.min_reserved_threads,
            r.max_reserved_threads,
            r.min_used_threads,
            r.max_used_threads,
            r.total_clr_time,
            r.plan_generation_num,
            r.worker_time_per_second,
            /* #5313: how many candidates pass 1 produced, so the caller can tell a short page that has more
               candidates behind it from one that has run out. Last column: every earlier ordinal is unchanged. */
            ROW_NUMBER() OVER (ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.query_hash, r.host_object_name) AS page_ord
        FROM ranked AS r
        LEFT JOIN latest_text AS t
            ON  t.database_name IS NOT DISTINCT FROM r.database_name
            AND t.query_hash IS NOT DISTINCT FROM r.query_hash
            AND t.host_object_name IS NOT DISTINCT FROM r.host_object_name
        LEFT JOIN fallback_text AS f
            ON  f.database_name IS NOT DISTINCT FROM r.database_name
            AND f.query_hash IS NOT DISTINCT FROM r.query_hash
            AND f.host_object_name IS NOT DISTINCT FROM r.host_object_name
        WHERE COALESCE(t.query_text, f.query_text) IS NULL OR COALESCE(t.query_text, f.query_text) NOT LIKE 'WAITFOR%'
        ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.query_hash, r.host_object_name
        LIMIT $4
        )
        /* The candidate count rides on its own row, joined to the page, so a round whose candidates were
           ALL trimmed still reports it (an empty page used to read as exhausted). page_ord is NULL on that
           row, which is how the caller tells it from a page row. */
        SELECT p.*, c.candidate_count
        FROM (SELECT COUNT(*) AS candidate_count FROM winners) AS c
        LEFT JOIN page AS p ON TRUE
        ORDER BY p.page_ord
        """;

    /// <summary>
    /// The same top-queries read, rolled up so proc-hosted dynamic SQL ranks as its PARENT (#2235).
    ///
    /// <para><b>The defect this answers.</b> <c>query_hash</c> is a shape hash, so dynamic SQL built with
    /// per-value literals fragments one logical statement across as many hashes as there are literal sets —
    /// measured at 21 for one <c>API.GetInventoryWithLabsV5</c> statement. Ranking by hash therefore
    /// STRUCTURALLY cannot surface it: two of its fragments together were 58-65% of the instance's
    /// worker_time in every window sampled, while the hash itself never entered the 168-hour top 20. The
    /// ranking looked healthy and explained roughly a tenth of the box.</para>
    ///
    /// <para><b>Why this is a sibling const rather than a parameter.</b> Postgres cannot parameterize
    /// <c>GROUP BY</c>, and every read here is a public const precisely so the suite can pin its dialect and
    /// columns without a live store. Building the clause by string concatenation would trade both of those
    /// for one saved copy.</para>
    ///
    /// <para><b>Ad-hoc rows keep their per-hash grouping, and that is load-bearing.</b> A bare
    /// <c>GROUP BY host_object_name</c> would pool EVERY unrelated ad-hoc statement in a database into one
    /// meaningless row, because ad-hoc rows carry <c>host_object_name = NULL</c> — turning the fix into a
    /// worse attribution bug than the one it fixes. The <c>CASE</c> in the grouping key keys ad-hoc rows on
    /// their own <c>query_hash</c> (identical to the default read) and collapses only rows that actually name
    /// a host object.</para>
    ///
    /// <para>The per-hash grouping (#2012 stage 2) stays the DEFAULT. Two procedures sharing a hash genuinely
    /// are different work, which is why that split exists; this is an additional lens, not a replacement.
    /// <c>query_hash</c> in a rolled-up row is one member of the group, exactly as <c>query_text</c> already
    /// is when <c>distinct_texts &gt; 1</c> — <c>distinct_query_hashes</c> is what says so.</para>
    /// </summary>
    public static readonly string TopQueriesByHostObjectSql = $"""
        WITH winners AS MATERIALIZED (
            /* #5226 pass 1 of 2: rank every group of the window on NARROW columns. The wide row (forty
               aggregates and the distinct-text count) forces a sort of wide rows when it shares the
               GROUP BY that ranks, so the ranking runs here without it and pass 2 builds the wide row for the
               winners only. Everything that decides which groups exist or survive is repeated from the shipped
               statement unchanged: the window, the database filter and the interval filter, the grouping key,
               both HAVING predicates and the parallelism floor below. The rank anchor below is the chosen ranking's sum (the
               anchor TopRankings.Apply replaces, exactly once), rank_cpu the CPU tie-break. Both sort NULLS LAST
               (PostgreSQL leads a DESC sort with NULL), and the group key (database, host object, then the CASE key below) ends the ORDER BY so the order is
               total: ties no longer fall to plan order. */
            SELECT
                database_name AS win_database_name,
                host_object_name AS win_host_object_name,
                CASE WHEN host_object_name IS NULL THEN query_hash END AS win_group_hash,
                $RANK$ AS rank_metric,
                SUM(delta_worker_time) AS rank_cpu
            FROM query_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
           {DatabaseFilter.ExcludeClause("database_name", 8)}
            /*TAG:hash:query_hash*/
            /* #4394: same first-collection exclusion as TopQueriesSql — see its note. */
            AND   {TimescaleSupport.IntervalHonestSourceFilter}
            /* #2235: proc-hosted rows collapse to one row per (database, host object) — every literal
               fragment of one statement lands together. Ad-hoc rows (host_object_name NULL) fall to the
               CASE and stay keyed on their OWN query_hash, so they group exactly as the default read does;
               without that arm every unrelated ad-hoc statement in a database would pool into one row. */
            GROUP BY database_name, host_object_name,
                     CASE WHEN host_object_name IS NULL THEN query_hash END
            HAVING (SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0)
            /* #3541 A13: same in-query parallelism floor as TopQueriesSql — see its note. Under the rollup
               the group's max_dop is the max across every fragment, so a procedure whose dynamic SQL went
               parallel in ANY fragment passes parallel_only, which is the question being asked. */
            AND COALESCE(MAX(max_dop), 0) >= $6
            ORDER BY rank_metric DESC NULLS LAST, rank_cpu DESC NULLS LAST, win_database_name, win_host_object_name, win_group_hash
            /* #5313: $7 is the candidate limit — see TopQueriesSql. The final LIMIT stays $4. */
            LIMIT $7
        ),
        ranked AS (
            /* #5226 pass 2 of 2: the wide row for pass 1's winners, over the same window and filters. The match
               is on the grouping key, NULL-safe, with the CASE key computed the way pass 1 grouped it: a proc-hosted
               group matches on (database, host object) and EVERY fragment hash, an ad-hoc group on its own hash
               (NULL host object and NULL hash included). The COALESCE equalities are only the hashable pre-filter
               (see TopQueriesSql); the IS NOT DISTINCT FROM terms make the match exact. */
            /* #4394 and #8138: the interval filter sits on each measure, not on the pass, so the text pick below sees
               every row of the group as the lookup it replaced did, a first-sighting, reset or gap row (interval 0)
               included, while no measure takes such a row into a sum, an extreme, a handle or a count;
               last_execution_time is an observation and stays over every row. */
            SELECT
                database_name,
                MAX(query_hash) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS query_hash,
                host_object_name,
                CAST(SUM(delta_execution_count) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_executions,
                CAST(SUM(delta_worker_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_cpu_us,
                CAST(SUM(delta_elapsed_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_elapsed_us,
                CAST(SUM(delta_logical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_reads,
                CAST(SUM(delta_logical_writes) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_writes,
                CAST(SUM(delta_physical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_physical_reads,
                CAST(SUM(delta_rows) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_rows,
                CAST(SUM(delta_spills) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_spills,
                MIN(min_dop) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_dop,
                MAX(max_dop) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_dop,
                MIN(min_worker_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_worker_time,
                MAX(max_worker_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_worker_time,
                MIN(min_elapsed_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_elapsed_time,
                MAX(max_elapsed_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_elapsed_time,
                MAX(query_plan_hash) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS query_plan_hash,
                MAX(sql_handle) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS sql_handle,
                MAX(plan_handle) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS plan_handle,
                /* An observation, not a measure: the newest time the plan ran, read over every row of the group, a
                   zero-interval row included, as the Viewer reads it. */
                MAX(last_execution_time) AS last_execution_time,
                MAX(creation_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS creation_time,
                MIN(min_physical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_physical_reads,
                MAX(max_physical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_physical_reads,
                MIN(min_rows) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_rows,
                MAX(max_rows) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_rows,
                MIN(min_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_grant_kb,
                MAX(max_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_grant_kb,
                MIN(min_used_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_used_grant_kb,
                MAX(max_used_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_used_grant_kb,
                MIN(min_ideal_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_ideal_grant_kb,
                MAX(max_ideal_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_ideal_grant_kb,
                MIN(min_spills) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_spills,
                MAX(max_spills) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_spills,
                MIN(min_reserved_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_reserved_threads,
                MAX(max_reserved_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_reserved_threads,
                MIN(min_used_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_used_threads,
                MAX(max_used_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_used_threads,
                MAX(total_clr_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS total_clr_time,
                MAX(plan_generation_num) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS plan_generation_num,
                MAX(CAST(delta_worker_time AS double precision) / NULLIF(sample_interval_seconds, 0) / 1000.0) AS worker_time_per_second,
                COUNT(DISTINCT query_text_digest) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS distinct_texts,
                /* #2235: the fragment count IS the finding — 21 here is why a per-hash ranking missed it. */
                COUNT(DISTINCT query_hash) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS distinct_query_hashes,
                /* #8138: the group's newest text-bearing row, picked in this pass over the winners' rows so latest_text
                   below is a lookup on the capped rows and not a third read of the window: the same byte-key MAX as
                   TopQueriesSql's pass 2 (collection time, collection id, then a flag byte and the inline text or the
                   digest; see its note). This pass groups by the lens's key, so a proc-hosted group's pick is the newest
                   text of ANY of its fragments and an ad-hoc group's the newest of its own hash. The pick sits inside
                   this pass's tag filter (#5984), so under a tag it is the newest text of the group's TAGGED fragments,
                   the rows the row's measures come from; fallback_text below carries the same token. */
                {ByteaMaxSql.LatestTextKey("q.")} AS latest_text_key,
                MAX(w.rank_metric) AS rank_metric,
                MAX(w.rank_cpu) AS rank_cpu
            FROM query_stats AS q
            JOIN winners AS w
                ON  COALESCE(host_object_name, '') = COALESCE(w.win_host_object_name, '')
                AND COALESCE(CASE WHEN host_object_name IS NULL THEN query_hash END, '') = COALESCE(w.win_group_hash, '')
                AND database_name IS NOT DISTINCT FROM w.win_database_name
                AND host_object_name IS NOT DISTINCT FROM w.win_host_object_name
                AND CASE WHEN host_object_name IS NULL THEN query_hash END IS NOT DISTINCT FROM w.win_group_hash
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            /*TAG:hash:query_hash*/
            GROUP BY database_name, host_object_name,
                     CASE WHEN host_object_name IS NULL THEN query_hash END
        ),
        latest_text AS MATERIALIZED (
            /* #5309, #8138: the representative text of EVERY ranked group, resolved for the capped rows only, as in
               TopQueriesSql. Pass 2 carries each group's newest text-bearing row (latest_text_key: 8 bytes of time, 8 of
               collection id, a flag byte at offset 16, then the payload from byte 18), so this reads at most $7 rows and
               the dimension: the inline text when that row has one (flag 0x00), else its digest (flag 0x01) resolved from
               query_text_dim. The key is the grouping key: a proc-hosted group carries its host object and a NULL group
               hash, an ad-hoc group its own hash, so the page's NULL-safe join below finds each. */
            SELECT
                k.database_name,
                k.host_object_name,
                CASE WHEN k.host_object_name IS NULL THEN k.query_hash END AS group_hash,
                COALESCE(CASE WHEN get_byte(k.latest_text_key, 16) = 0 THEN convert_from(substring(k.latest_text_key FROM 18), 'UTF8') END, d.query_text) AS query_text
            FROM ranked AS k
            LEFT JOIN query_text_dim AS d ON d.digest = CASE WHEN get_byte(k.latest_text_key, 16) = 1 THEN substring(k.latest_text_key FROM 18) END
        ),
        orphans AS MATERIALIZED (
            /* #7419: the collector commits a fact row whose text digest has no dimension row (the dimension write follows
               the facts, and a failed one is not retried), so a pick can carry a digest the dimension cannot resolve.
               These are the capped rows whose pick did not resolve: a key that has a pick but no text. */
            SELECT k.database_name, k.host_object_name, CASE WHEN k.host_object_name IS NULL THEN k.query_hash END AS group_hash
            FROM ranked AS k
            JOIN latest_text AS t
                ON  t.database_name IS NOT DISTINCT FROM k.database_name
                AND t.host_object_name IS NOT DISTINCT FROM k.host_object_name
                AND t.group_hash IS NOT DISTINCT FROM CASE WHEN k.host_object_name IS NULL THEN k.query_hash END
            WHERE k.latest_text_key IS NOT NULL
            AND   t.query_text IS NULL
        ),
        fallback_text AS MATERIALIZED (
            /* The lookup latest_text replaced, run for the orphan keys only: the newest row of each whose inline text or
               dimension row exists, the rule v_query_stats' COALESCE gives, keyed as the lens groups (a proc-hosted group
               takes the newest text of ANY of its fragments). It carries the tag token pass 2 carries, so under a tag it
               reads the group's tagged fragments only, the rows the pick and the measures read. The EXISTS over orphans is
               an init plan that gates the window scan (a one-time filter in the plan), so with no orphans the window is not
               read at all; with one, this reads the window for that key's rows, as every read did before #8138.
               MATERIALIZED for the same reason latest_text is. */
            SELECT
                l.database_name,
                l.host_object_name,
                l.group_hash,
                COALESCE(l.query_text, d.query_text) AS query_text
            FROM
            (
                SELECT DISTINCT ON (q.database_name, q.host_object_name, CASE WHEN q.host_object_name IS NULL THEN q.query_hash END)
                    q.database_name,
                    q.host_object_name,
                    CASE WHEN q.host_object_name IS NULL THEN q.query_hash END AS group_hash,
                    q.query_text,
                    q.query_text_digest
                FROM query_stats AS q
                JOIN orphans AS o
                    ON  COALESCE(q.host_object_name, '') = COALESCE(o.host_object_name, '')
                    AND COALESCE(CASE WHEN q.host_object_name IS NULL THEN q.query_hash END, '') = COALESCE(o.group_hash, '')
                    AND q.database_name IS NOT DISTINCT FROM o.database_name
                    AND q.host_object_name IS NOT DISTINCT FROM o.host_object_name
                    AND CASE WHEN q.host_object_name IS NULL THEN q.query_hash END IS NOT DISTINCT FROM o.group_hash
                WHERE q.server_id = $1
                AND   q.collection_time > $2
                AND   q.collection_time <= $3
                /*TAG:hash:q.query_hash*/
                AND   EXISTS (SELECT 1 FROM orphans)
                AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                ORDER BY q.database_name, q.host_object_name, CASE WHEN q.host_object_name IS NULL THEN q.query_hash END, q.collection_time DESC, q.collection_id DESC
            ) AS l
            LEFT JOIN query_text_dim AS d ON d.digest = l.query_text_digest
        ),
        page AS (
        SELECT
            r.database_name,
            r.query_hash,
            r.host_object_name,
            r.query_plan_hash,
            r.sql_handle,
            r.plan_handle,
            r.total_executions,
            r.total_cpu_us,
            r.total_elapsed_us,
            r.total_reads,
            r.total_writes,
            r.total_physical_reads,
            r.total_rows,
            r.total_spills,
            r.min_dop,
            r.max_dop,
            r.min_worker_time,
            r.max_worker_time,
            r.min_elapsed_time,
            r.max_elapsed_time,
            COALESCE(t.query_text, f.query_text) AS query_text,
            r.distinct_texts,
            r.distinct_query_hashes,
            r.last_execution_time,
            r.creation_time,
            r.min_physical_reads,
            r.max_physical_reads,
            r.min_rows,
            r.max_rows,
            r.min_grant_kb,
            r.max_grant_kb,
            r.min_used_grant_kb,
            r.max_used_grant_kb,
            r.min_ideal_grant_kb,
            r.max_ideal_grant_kb,
            r.min_spills,
            r.max_spills,
            r.min_reserved_threads,
            r.max_reserved_threads,
            r.min_used_threads,
            r.max_used_threads,
            r.total_clr_time,
            r.plan_generation_num,
            r.worker_time_per_second,
            /* #5313: candidates pass 1 produced (last column) - see TopQueriesSql. */
            ROW_NUMBER() OVER (ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.host_object_name, r.query_hash) AS page_ord
        FROM ranked AS r
        LEFT JOIN latest_text AS t
            ON  t.database_name IS NOT DISTINCT FROM r.database_name
            AND t.host_object_name IS NOT DISTINCT FROM r.host_object_name
            AND t.group_hash IS NOT DISTINCT FROM CASE WHEN r.host_object_name IS NULL THEN r.query_hash END
        LEFT JOIN fallback_text AS f
            ON  f.database_name IS NOT DISTINCT FROM r.database_name
            AND f.host_object_name IS NOT DISTINCT FROM r.host_object_name
            AND f.group_hash IS NOT DISTINCT FROM CASE WHEN r.host_object_name IS NULL THEN r.query_hash END
        WHERE COALESCE(t.query_text, f.query_text) IS NULL OR COALESCE(t.query_text, f.query_text) NOT LIKE 'WAITFOR%'
        ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.host_object_name, r.query_hash
        LIMIT $4
        )
        /* The candidate count rides on its own row, joined to the page, so a round whose candidates were
           ALL trimmed still reports it (an empty page used to read as exhausted). page_ord is NULL on that
           row, which is how the caller tells it from a page row. */
        SELECT p.*, c.candidate_count
        FROM (SELECT COUNT(*) AS candidate_count FROM winners) AS c
        LEFT JOIN page AS p ON TRUE
        ORDER BY p.page_ord
        """;

    /// <summary>The FROM-clause placeholder <see cref="TopQueriesHourlySql"/> carries — replaced with
    /// <see cref="RollupCoverage.StitchedRelationSql"/>'s answer at call time. Never hardcode
    /// <c>query_stats_interval_hourly</c> or <c>query_stats_hourly</c> in its place; see
    /// <see cref="GetTopQueriesByCpuHourlyAsync"/>.</summary>
    public const string TopQueriesHourlyFromPlaceholder = RollupCoverage.HourlyFromPlaceholder;

    /// <summary>#5329: the placeholder <see cref="TopQueriesHourlySql"/> carries for the three reads/writes sums —
    /// <see cref="TopRankings.HourlyIoSums"/> on <c>query_stats_io_hourly</c>, <see cref="TopRankings.HourlyNoIoSums"/>
    /// (typed NULLs) on the stitched shape, which has no such columns.</summary>
    public const string TopQueriesHourlyIoSumsPlaceholder = "$IOSUMS$";

    /// <summary>
    /// #4231 stage 3: the hourly-tier twin of <see cref="TopQueriesSql"/>, over <c>query_stats_hourly</c> /
    /// <c>query_stats_interval_hourly</c> — routed here ONLY through <see cref="RollupCoverage.StitchedRelationSql"/>
    /// (never by naming either relation directly). The rollup carries neither <c>host_object_name</c> nor
    /// <c>query_text</c> (see <c>s_stitchColumnsByLegacy[QueryStatsHourlyView]</c>, <c>TimescaleSupport.cs</c>),
    /// so this groups by <c>(database_name, query_hash)</c> only — a proc-hosted statement that raw would keep
    /// split by host object COLLAPSES across host objects at this tier (a real precision loss, disclosed by
    /// the MCP tool's <c>precision_note</c>, not hidden). Ranks by <c>SUM(worker_time_sum) DESC</c> — the same
    /// CPU promise <see cref="TopQueriesSql"/> makes, over the rollup's pre-summed bucket columns rather than
    /// per-collection deltas. <c>query_text</c> is resolved in the same statement by ONE lookup over the raw
    /// rows (#5309; the same shape as <see cref="TopQueriesSql"/> minus the host-object predicate the rollup has
    /// nothing to match): the window's newest text first, then, for a key the window holds none for, the newest
    /// text raw holds at all. WAITFOR shells are dropped after the same candidate over-fetch and refill (#5313)
    /// as raw; a hash raw no longer holds yields a null text. <c>host_object_name</c>/<c>distinct_texts</c> are NOT projected.
    /// The rollup's min/max columns are per-collection sums, not per-execution extremes, so none are selected. <c>$FROM$</c> is a
    /// PLACEHOLDER, substituted (string.Replace, not string.Format — the SQL text otherwise contains braces)
    /// with the FROM-clause item <see cref="RollupCoverage.StitchedRelationSql"/> returns for this window at
    /// call time — never a literal relation name. $1 server_id, $2/$3 window (naive UTC; $3 is EXCLUSIVE — a
    /// bucket is stamped at its START, so the bucket that begins at $3 lies after the window and is not read),
    /// $4 top, $5 database
    /// filter (NULL = all), $6 the candidate limit (#5313: top + 5 first, larger on a refill round), $7 the databases to leave out
    /// (#7725: the ones the server dropped; NULL = none), $8 the materialization ceiling (naive UTC), bound only when the ceiling is known.
    /// <c>$CEIL$</c> becomes <c>AND f.bucket &lt; $8</c> or nothing. <c>$IOSUMS$</c> (#5329) is the three reads/writes
    /// sums on <c>query_stats_io_hourly</c> and typed NULLs on the stitched relation. <c>min_dop</c> and host-object grouping need columns only raw carries, so
    /// a read that sets either never reaches this const (it is forced to raw) and it takes no $6, $7 or $8.
    /// <para>#10111: every sum in the ranking pass is added as double precision, as <c>ViewerDataService.BuildTopQueriesHourlySql</c>'s are
    /// (the rollup's sum columns are numeric, and a wide window groups hundreds of thousands of keys, so the numeric states made the
    /// aggregate's rows wide enough to spill). A double holds every whole number to 2^53 exactly, so a total at or under it equals the numeric
    /// sum's, and the casts back to bigint keep the page's column types. The reader passes <c>floatSums: true</c> to
    /// <see cref="TopRankings.Apply"/> and <see cref="TopRankings.HourlyIoFloatSums"/> for the same reason.</para>
    /// </summary>
    public static readonly string TopQueriesHourlySql = $"""
        WITH ranked AS MATERIALIZED (
            SELECT
                database_name,
                query_hash,
                CAST(SUM(CAST(execution_count_sum AS double precision)) AS bigint) AS total_executions,
                CAST(SUM(CAST(worker_time_sum AS double precision)) AS bigint) AS total_cpu_us,
                CAST(SUM(CAST(elapsed_time_sum AS double precision)) AS bigint) AS total_elapsed_us,
                MAX(sql_handle) AS sql_handle,
                $IOSUMS$,
                $RANK$ AS rank_metric,
                SUM(CAST(worker_time_sum AS double precision)) AS rank_cpu
            FROM $FROM$
            WHERE server_id = $1
            AND   bucket >= $2
            AND   bucket < $3$CEIL$
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
           {DatabaseFilter.ExcludeClause("database_name", 7)}
            /*TAG:hash:query_hash*/
            GROUP BY database_name, query_hash
            HAVING (SUM(CAST(execution_count_sum AS double precision)) > 0 OR SUM(CAST(elapsed_time_sum AS double precision)) > 0)
            ORDER BY rank_metric DESC NULLS LAST, rank_cpu DESC NULLS LAST, database_name, query_hash
            /* #5313: $6 is the candidate limit (top plus five on the first round, larger when the WAITFOR trim left
               the page short) - see TopQueriesSql. The final LIMIT stays $4. */
            LIMIT $6
        ),
        latest_in_window AS (
            /* #5309: the representative text of EVERY ranked hash, one index probe per ranked key. This used
               to read every raw row of the window and hash join it to the ranked keys (1,439,400 rows at 168 h
               to find 25 texts, 3.7 of 4.4 seconds), which puts the raw scan back into the tier whose point is
               not to touch raw. Now each ranked key takes its newest row in the window from
               idx_query_stats_server_hash_time (server_id, query_hash, collection_time DESC), stopping at the
               first row that has a text, so the rows read are bounded by the ranked keys, not by the window. The
               hash match is the indexable equality; the NULL-hash key (IS NOT DISTINCT FROM, as before) has its
               own arm, so a NULL-keyed group still gets its text. The text is resolved from query_text_dim for
               that one row afterwards (see TopQueriesSql). Raw collection_time is stamped per collection, the
               rollup's bucket at its start, so the window is [$2, $3) as the rollup reads it. */
            SELECT
                rk.database_name,
                rk.query_hash,
                COALESCE(l.query_text, d.query_text) AS query_text
            FROM ranked AS rk
            CROSS JOIN LATERAL
            (
                (
                    SELECT q.query_text, q.query_text_digest, q.collection_time, q.collection_id
                    FROM query_stats AS q
                    WHERE rk.query_hash IS NOT NULL
                    AND   q.server_id = $1
                    AND   q.query_hash = rk.query_hash
                    AND   q.database_name IS NOT DISTINCT FROM rk.database_name
                    AND   q.collection_time >= $2
                    AND   q.collection_time < $3
                    AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                    ORDER BY q.collection_time DESC, q.collection_id DESC
                    LIMIT 1
                )
                UNION ALL
                (
                    SELECT q.query_text, q.query_text_digest, q.collection_time, q.collection_id
                    FROM query_stats AS q
                    WHERE rk.query_hash IS NULL
                    AND   q.server_id = $1
                    AND   q.query_hash IS NULL
                    AND   q.database_name IS NOT DISTINCT FROM rk.database_name
                    AND   q.collection_time >= $2
                    AND   q.collection_time < $3
                    AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                    ORDER BY q.collection_time DESC, q.collection_id DESC
                    LIMIT 1
                )
                ORDER BY collection_time DESC, collection_id DESC
                LIMIT 1
            ) AS l
            LEFT JOIN query_text_dim AS d ON d.digest = l.query_text_digest
        ),
        missing AS MATERIALIZED (
            /* The rollup outlives raw, so a window past raw retention holds no raw row of its own. The old
               lookup was not bounded by the window and still found a text from raw's newer rows; this keeps
               that, for the ranked keys the window pass found nothing for. When none are missing the next CTE
               joins an empty set and reads nothing. */
            SELECT rk.database_name, rk.query_hash
            FROM ranked AS rk
            WHERE NOT EXISTS
            (
                SELECT 1
                FROM latest_in_window AS lw
                WHERE lw.database_name IS NOT DISTINCT FROM rk.database_name
                AND   lw.query_hash IS NOT DISTINCT FROM rk.query_hash
            )
        ),
        latest_any AS MATERIALIZED (
            /* #5299 round 2 (N1): the same per-key probe as latest_in_window, with no window bound - the newest row
               of the key that has a text, wherever it lies. This used to be one scan of every raw row of the
               server, joined to the missing keys, which no index can serve (1,440,000 rows at 168 h to find a few
               texts, once per round, and the refill rounds of #5313 make a missing key near-certain on a window past
               raw retention). Now each missing key is one probe of idx_query_stats_server_hash_time, so the rows read
               are bounded by the missing keys, not by the table. MATERIALIZED for the reason latest_text is: the
               NULL-safe join to the ranked rows cannot hash, and an inlined lookup re-runs once per ranked row. */
            SELECT
                m.database_name,
                m.query_hash,
                COALESCE(l.query_text, d.query_text) AS query_text
            FROM missing AS m
            CROSS JOIN LATERAL
            (
                (
                    SELECT q.query_text, q.query_text_digest, q.collection_time, q.collection_id
                    FROM query_stats AS q
                    WHERE m.query_hash IS NOT NULL
                    AND   q.server_id = $1
                    AND   q.query_hash = m.query_hash
                    AND   q.database_name IS NOT DISTINCT FROM m.database_name
                    AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                    ORDER BY q.collection_time DESC, q.collection_id DESC
                    LIMIT 1
                )
                UNION ALL
                (
                    SELECT q.query_text, q.query_text_digest, q.collection_time, q.collection_id
                    FROM query_stats AS q
                    WHERE m.query_hash IS NULL
                    AND   q.server_id = $1
                    AND   q.query_hash IS NULL
                    AND   q.database_name IS NOT DISTINCT FROM m.database_name
                    AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                    ORDER BY q.collection_time DESC, q.collection_id DESC
                    LIMIT 1
                )
                ORDER BY collection_time DESC, collection_id DESC
                LIMIT 1
            ) AS l
            LEFT JOIN query_text_dim AS d ON d.digest = l.query_text_digest
        ),
        page AS (
        SELECT
            r.database_name,
            r.query_hash,
            r.total_executions,
            r.total_cpu_us,
            r.total_elapsed_us,
            r.sql_handle,
            COALESCE(w.query_text, a.query_text) AS query_text,
            /* #5329: the three sums only query_stats_io_hourly keeps (typed NULLs on the stitched shape, so the
               page has one layout). */
            r.total_logical_reads,
            r.total_physical_reads,
            r.total_logical_writes,
            /* #5313: candidates pass 1 produced (last column) - see TopQueriesSql. */
            ROW_NUMBER() OVER (ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.query_hash) AS page_ord
        FROM ranked AS r
        LEFT JOIN latest_in_window AS w
            ON  w.database_name IS NOT DISTINCT FROM r.database_name
            AND w.query_hash IS NOT DISTINCT FROM r.query_hash
        LEFT JOIN latest_any AS a
            ON  a.database_name IS NOT DISTINCT FROM r.database_name
            AND a.query_hash IS NOT DISTINCT FROM r.query_hash
        WHERE COALESCE(w.query_text, a.query_text) IS NULL OR COALESCE(w.query_text, a.query_text) NOT LIKE 'WAITFOR%'
        ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.query_hash
        LIMIT $4
        )
        /* The candidate count rides on its own row, joined to the page, so a round whose candidates were
           ALL trimmed still reports it (an empty page used to read as exhausted). page_ord is NULL on that
           row, which is how the caller tells it from a page row. */
        SELECT p.*, c.candidate_count
        FROM (SELECT COUNT(*) AS candidate_count FROM ranked) AS c
        LEFT JOIN page AS p ON TRUE
        ORDER BY p.page_ord
        """;

    /* #5329: HourlyFirstBucketSql, HourlyFirstBucketSingleRelationSql and the probe itself live in Storage
       (RollupCoverage.GetHourlyFirstBucketAsync), so the Viewer's grids run the same per-server probe. */

    /// <summary>The placeholder the hourly reads carry where the materialization-ceiling bound goes. It is replaced
    /// with <see cref="CeilingClause"/> when the ceiling is known and with the empty string when it is not.</summary>
    private const string CeilingPlaceholder = RollupCoverage.HourlyCeilingPlaceholder;

    /// <summary>The ceiling bound: a bucket at or after the relation's materialization ceiling is never read, so
    /// "nothing after the ceiling was read" holds by construction. <paramref name="ordinal"/> is the bound
    /// parameter's position; the value is bound, never computed in SQL.</summary>
    private static string CeilingClause(int ordinal) => RollupCoverage.HourlyCeilingClause(ordinal);

    /// <summary>Awaits a probe task whose result is no longer wanted so its fault is observed, never thrown over
    /// the exception already in flight.</summary>
    private static async Task ObserveAsync(Task task)
    {
        try { await task; }
        catch (Exception) { /* the ranked read's own exception is the one that propagates. */ }
    }

    /// <summary>The materialization ceiling of the relation that serves the END of an hourly window: the
    /// successor when the read is stitched (the successor serves everything from the stitch floor on), otherwise
    /// the one relation the splice names. Null when that relation has no measured ceiling (nothing materialized,
    /// or an unknown coverage).</summary>
    private static DateTime? HourlyEndCeiling(RollupCoverage coverage, string legacy, DateTime startUtc)
        => coverage.HourlyEndCeiling(legacy, startUtc);

    /// <summary>
    /// #10226: the hourly relation a ranked top-queries read names, for the splice (<see cref="RollupCoverage.StitchedRelationSql"/>), the ceiling
    /// (<see cref="RollupCoverage.HourlyEndCeiling"/>) and the first-bucket probe (<see cref="RollupCoverage.GetHourlyFirstBucketAsync"/>) alike: the io hourly
    /// on the io route; otherwise the io hourly where the interval hourly alone serves the window and the io hourly reaches as far back into it
    /// (<see cref="RollupCoverage.IoServedHourlyFor"/>); otherwise the legacy hourly, whose stitch is unchanged. The io hourly holds the interval hourly's
    /// buckets and columns, so the rows and the page are the same whichever is named, and the ceiling and first bucket are the named relation's own.
    /// </summary>
    internal static string TopQueriesHourlyRelation(RollupCoverage coverage, bool io, DateTime startUtc) =>
        io ? TimescaleSupport.QueryStatsIoHourlyView : coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, startUtc);

    /// <summary><see cref="TopQueriesHourlyRelation"/> for the top-procedures read.</summary>
    internal static string TopProceduresHourlyRelation(RollupCoverage coverage, bool io, DateTime startUtc) =>
        io ? TimescaleSupport.ProcedureStatsIoHourlyView : coverage.IoServedHourlyFor(TimescaleSupport.ProcedureStatsHourlyView, startUtc);

    /// <summary>
    /// The top-N groups by CPU, ranked over the population that passes every filter. <paramref name="minMaxDop"/>
    /// is the lifetime <c>max_dop</c> floor a group must reach to be ranked at all (#3541 A13): 0 for no
    /// parallelism filter, 2 for <c>parallel_only</c>, the caller's <c>min_dop</c> otherwise — see
    /// <see cref="TopQueriesSql"/>'s HAVING note. The filter is IN the statement so the page is the top-N of the
    /// filtered population, not the filtered remainder of an unfiltered top-N.
    ///
    /// <para>#4231 stage 3: when the window has aged past raw's floor, this routes to the hourly rollup via
    /// <see cref="RetentionTierRouter.Resolve(DateTime,DateTime,bool,bool,TierCoverage)"/> over
    /// <see cref="RollupCoverage.For"/>'s <c>(QueryStatsHourlyView, QueryStatsDailyView)</c> pair — Daily is out
    /// of scope for this lane, so a Daily verdict is clamped to Hourly (a top-N-by-CPU daily rollup answer is a
    /// separate ask). The parallelism filter (<paramref name="minMaxDop"/>) and <paramref name="rollUpByHostObject"/>
    /// are Raw-tier-only refinements the rollup cannot answer (no per-group DOP, no host_object_name); a read
    /// that sets either is forced to raw and reports <see cref="TopQueriesReadResult.RawForced"/>.</para>
    /// </summary>
    public static Task<List<TopQueryRow>> GetTopQueriesByCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        bool rollUpByHostObject = false, int minMaxDop = 0, TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default) =>
        GetTopQueriesByCpuAsync(
            postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), rollUpByHostObject, minMaxDop, ranking, cancellationToken);

    /// <summary>#5245: <see cref="GetTopQueriesByCpuAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,bool,int,TopRanking,CancellationToken)"/>
    /// over a SET of databases (<see cref="DatabaseFilter.All"/> is every database).</summary>
    public static async Task<List<TopQueryRow>> GetTopQueriesByCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        bool rollUpByHostObject = false, int minMaxDop = 0, TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default)
    {
        var result = await GetTopQueriesByCpuRoutedAsync(
            postgres, serverId, startUtc, endUtc, top, databases, rollUpByHostObject, minMaxDop, ranking, cancellationToken);
        return result.Rows;
    }

    /// <summary>#4231 stage 3: which tier <see cref="GetTopQueriesByCpuRoutedAsync"/> actually read —
    /// <see cref="RetentionTier.Raw"/> or <see cref="RetentionTier.Hourly"/> (Daily is clamped to Hourly);
    /// the MCP tool's <c>tier_used</c> comes from here. <paramref name="RawForced"/> is true when the age alone
    /// would have routed to the rollup but a raw-only filter kept the read on raw.
    /// <paramref name="HourlyFirstBucket"/> is the first rollup bucket this server holds inside the window on
    /// the hourly tier (null when none, or on raw).</summary>
    public sealed record TopQueriesReadResult(
        List<TopQueryRow> Rows, RetentionTier Tier, bool RawForced = false, DateTime? HourlyFirstBucket = null, DateTime? HourlyCeiling = null,
        string? RetentionNotice = null,
        /* #5329: the hourly rows came from query_stats_io_hourly, so they carry logical reads, physical reads and
           logical writes (the stitched rollups carry none of them). */
        bool IoRoute = false,
        /* #5329: true only when the reads ranking itself sent the read to raw, because the io rollup was absent, empty or
           reached no further back than raw. A raw read forced by parallel_only / min_dop / host_object grouping leaves it
           false: those filters are the reason, and the io rollup was never consulted. */
        bool ReadsForcedRaw = false)
    {
        /// <summary>#9164: true when the raw-tier page was served by the hourly host rollup plus the raw edges, false when the raw statement
        /// served it (no whole hours, a hole in the rollup, or a store below V287). Internal: a test reads it, and neither the MCP tool nor
        /// the web mirror carries it in a reply.</summary>
        internal bool ServedByHostHourly { get; init; }
    }

    /// <summary>
    /// #4231 stage 3: <see cref="GetTopQueriesByCpuAsync"/>'s routed form, exposing the tier it read so a
    /// caller can disclose it. Tier is decided over the LEGACY pair's coverage
    /// (<see cref="RollupCoverage.For"/>, the deeper of the legacy/successor floors); Daily is out of scope for
    /// this lane (query_stats_db_hourly's successor and a daily top-N answer are both separate asks) and is
    /// clamped to Hourly. <paramref name="rollUpByHostObject"/> and <paramref name="minMaxDop"/> are Raw-tier-
    /// only refinements the rollup cannot answer (no per-group DOP, no host_object_name) — a read that sets either
    /// stays on raw.
    /// </summary>
    public static Task<TopQueriesReadResult> GetTopQueriesByCpuRoutedAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        bool rollUpByHostObject = false, int minMaxDop = 0, TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default) =>
        GetTopQueriesByCpuRoutedAsync(
            postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), rollUpByHostObject, minMaxDop, ranking, cancellationToken);

    /// <summary>
    /// #5245: <see cref="GetTopQueriesByCpuRoutedAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,bool,int,TopRanking,CancellationToken)"/>
    /// over a SET of databases. The list predicate (<c>$5::text[] IS NULL OR database_name = ANY($5)</c>, the shape of
    /// <see cref="DatabaseFilter.Clause"/>) is in every statement of every tier: the ranking pass, the candidate lookups
    /// and the <see cref="TopFill"/> refill rounds (each round re-runs the whole statement with a larger candidate
    /// limit), so a refill can never pull a row from a database the caller did not choose.
    /// </summary>
    #pragma warning disable CA1068 // #5984: tag trails the token on purpose; putting it before would shift every positional caller
    public static async Task<TopQueriesReadResult> GetTopQueriesByCpuRoutedAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        bool rollUpByHostObject = false, int minMaxDop = 0, TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default,
        QueryTagFilter? tags = null, DateTime? nowUtc = null)
    {
    #pragma warning restore CA1068
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken);
        var tier = RetentionTierRouter.Resolve(
            DateTime.UtcNow, startUtc, rollups.QueryGrainHourly, dailyAvailable: false,
            coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView));
        if (tier == RetentionTier.Daily)
        {
            tier = RetentionTier.Hourly;
        }

        var rawForced = false;
        if (tier == RetentionTier.Hourly && (minMaxDop > 0 || rollUpByHostObject))
        {
            tier = RetentionTier.Raw;
            rawForced = true;
        }

        /* #5329: the stitched rollups keep no per-query logical reads (#5226), but collect.query_stats_io_hourly keeps
           them beside every column the interval sibling has. When its floor reaches the window's start, EVERY ranking
           reads it (one route; the shared columns equal the interval sibling's, and the rows carry reads, physical
           reads and writes). Otherwise a reads ranking is a raw-only ask like the parallelism filter: raw when raw
           reaches the start, else whichever of raw and a partial io reaches further back, each with its own notice.
           Any other ranking keeps today's stitched route untouched. A store without io, or with it empty, answers
           a null floor, which never covers. */
        var ioRoute = false;
        var readsForcedRaw = false;
        if (tier == RetentionTier.Hourly)
        {
            switch (ChooseQueriesHourlyRoute(rollups, coverage, ranking, startUtc))
            {
                case HourlyRoute.Io:
                    ioRoute = true;
                    break;
                case HourlyRoute.Raw:
                    tier = RetentionTier.Raw;
                    rawForced = true;
                    readsForcedRaw = true;
                    break;
            }
        }

        /* #5226: a reads ranking that reads raw is partial on a window past what raw keeps, and the answer
           says so with the raw route's retention notice, the one the composed panels carry (BuildRetentionNotice,
           judged by the store's measured raw floor). Null when raw reaches the window's start, on a store with no
           rollups, for every other ranking, and (#5329) when the rows come from the io rollup, whose own partial
           window is disclosed by the hourly effective_start and HourlyWindowEdges.Note instead. */
        var retentionNotice = ranking != TopRanking.Reads || ioRoute
            ? null
            : ComposeStoreAvailability.BuildRetentionNotice("query_stats", ComposeRoute.Raw, startUtc, DateTime.UtcNow, rollups, coverage);

        Debug.Assert(!(tier == RetentionTier.Hourly && (minMaxDop > 0 || rollUpByHostObject)));
        if (tier == RetentionTier.Hourly)
        {
            var ceiling = HourlyEndCeiling(coverage, TopQueriesHourlyRelation(coverage, ioRoute, startUtc), startUtc);
            var (hourlyRows, firstBucket) = await GetTopQueriesByCpuHourlyAsync(postgres, coverage, serverId, startUtc, endUtc, top, databases, ceiling, ranking, ioRoute, tags, cancellationToken);
            return new TopQueriesReadResult(hourlyRows, RetentionTier.Hourly, HourlyFirstBucket: firstBucket, HourlyCeiling: ceiling, IoRoute: ioRoute);
        }

        /* The two detail timestamps are stored on the monitored server's own clock; they are converted to naive
           UTC per row through the server's clock, as every other server-local column on the MCP surface is. */
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);
        /* #2235: same parameters, same columns, different GROUP BY — see TopQueriesByHostObjectSql. */
        /* #5984: the query tag filter sits in the ranking pass (and, rolled up, in the wide pass), ahead of the cap. */
        var rawSql = QueryTagReadJoin.Apply(
            TopRankings.Apply(rollUpByHostObject ? TopQueriesByHostObjectSql : TopQueriesSql, ranking, hourly: false), serverId, tags);
        /* #9164: a window with whole hours the hourly host rollup holds ranks them from the rollup and reads raw only for the edges.
           The answer is the raw answer, row for row; a hole in the rollup (or a store below V287) reads the raw statement below. */
        var hostMid = PlanTopQueriesHostHourlyMid(startUtc, endUtc, nowUtc ?? DateTime.UtcNow);
        if (hostMid is not null)
        {
            var hostHourlySql = QueryTagReadJoin.Apply(
                TopRankings.ApplyHostHourly(rollUpByHostObject ? TopQueriesByHostObjectHostHourlySql : TopQueriesHostHourlySql, ranking), serverId, tags);
            var routedRows = await TryReadTopQueriesHostHourlyAsync(
                postgres, hostMid, hostHourlySql, serverId, startUtc, endUtc, top, databases, minMaxDop, clock, cancellationToken);
            if (routedRows is not null)
            {
                return new TopQueriesReadResult(routedRows, RetentionTier.Raw, rawForced, RetentionNotice: retentionNotice, ReadsForcedRaw: readsForcedRaw) { ServedByHostHourly = true };
            }
        }

        /* #5313: the WAITFOR trim can leave the page short; TopFill asks again with a larger candidate limit ($7)
           while more candidates exist, under its bound. */
        var rows = await TopFill.RunAsync(top, async candidates =>
        {
        await using var command = postgres.CreateCommand(rawSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        BindTopQueriesParameters(command, serverId, startUtc, endUtc, top, databases, minMaxDop, candidates);
        return await ReadTopQueryPageAsync(command, clock, cancellationToken);
        });

        return new TopQueriesReadResult(rows, RetentionTier.Raw, rawForced, RetentionNotice: retentionNotice, ReadsForcedRaw: readsForcedRaw);
    }

    /// <summary>
    /// #5329: <see cref="TopRankings.ChooseHourlyRoute"/> over what the store measured. The io floor counts only when
    /// <paramref name="rollups"/> says the relation exists (an absent relation has no floor, and is never named in
    /// SQL); an empty one answers a null floor, which never covers.
    /// </summary>
    public static HourlyRoute ChooseQueriesHourlyRoute(RollupAvailability rollups, RollupCoverage coverage, TopRanking ranking, DateTime startUtc)
    {
        var ioFloor = rollups.Has(TimescaleSupport.QueryStatsIoHourlyView)
            ? coverage.FloorOf(TimescaleSupport.QueryStatsIoHourlyView)
            : null;
        var rawOldest = RollupCoverage.RawTableFor(TimescaleSupport.QueryStatsHourlyView) is string rawTable
            ? coverage.RawOldestOf(rawTable)
            : null;
        return TopRankings.ChooseHourlyRoute(ranking, startUtc, ioFloor, rawOldest);
    }

    /// <summary>
    /// #5329: <see cref="ChooseQueriesHourlyRoute"/>'s procedure_stats twin. The same route table
    /// (<see cref="TopRankings.ChooseHourlyRoute"/>) over <c>procedure_stats_io_hourly</c>'s floor and
    /// <c>procedure_stats</c>'s oldest row.
    /// </summary>
    public static HourlyRoute ChooseProceduresHourlyRoute(RollupAvailability rollups, RollupCoverage coverage, TopRanking ranking, DateTime startUtc)
    {
        var ioFloor = rollups.Has(TimescaleSupport.ProcedureStatsIoHourlyView)
            ? coverage.FloorOf(TimescaleSupport.ProcedureStatsIoHourlyView)
            : null;
        var rawOldest = RollupCoverage.RawTableFor(TimescaleSupport.ProcedureStatsHourlyView) is string rawTable
            ? coverage.RawOldestOf(rawTable)
            : null;
        return TopRankings.ChooseHourlyRoute(ranking, startUtc, ioFloor, rawOldest);
    }

    /// <summary>Binds the eight parameters the raw top-queries statements share: $1 to $3 the window, $4 the page size, $5 the databases,
    /// $6 the parallelism floor, $7 the candidate limit and $8 the databases left out (#7725).</summary>
    private static void BindTopQueriesParameters(
        NpgsqlCommand command, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases, int minMaxDop, int candidates)
    {
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddWindow(command, serverId, startUtc, endUtc);
        AddInt(command, top);
        AddDatabases(command, databases);
        AddInt(command, minMaxDop);
        AddInt(command, candidates);
        /* #7725: $8, the databases this ranking leaves out (NULL = none), in the ranking pass of both raw statements. */
        command.Parameters.Add(databases.ExcludeParameter());
    }

    /// <summary>Runs a top-queries statement (raw or host-hourly: the same columns) and reads its page and its candidate count.</summary>
    private static async Task<(List<TopQueryRow> Page, int CandidateCount)> ReadTopQueryPageAsync(NpgsqlCommand command, ServerClock clock, CancellationToken cancellationToken)
    {
        var page = new List<TopQueryRow>();
        var candidateCount = 0;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* #5313: the count rides on a row of its own too; page_ord (44) is NULL on that one, so it is not a page row. */
            candidateCount = reader.IsDBNull(45) ? 0 : Convert.ToInt32(reader.GetValue(45), CultureInfo.InvariantCulture);
            if (reader.IsDBNull(44))
            {
                continue;
            }

            page.Add(new TopQueryRow(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),   /* host_object_name (#2012 stage 2) */
                reader.IsDBNull(3) ? "" : reader.GetString(3),
                reader.IsDBNull(4) ? "" : reader.GetString(4),
                reader.IsDBNull(5) ? "" : reader.GetString(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
                reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
                reader.IsDBNull(14) ? 0 : Convert.ToInt32(reader.GetValue(14)),
                reader.IsDBNull(15) ? 0 : Convert.ToInt32(reader.GetValue(15)),
                reader.IsDBNull(16) ? 0 : reader.GetInt64(16),
                reader.IsDBNull(17) ? 0 : reader.GetInt64(17),
                reader.IsDBNull(18) ? 0 : reader.GetInt64(18),
                reader.IsDBNull(19) ? 0 : reader.GetInt64(19),
                reader.IsDBNull(20) ? "" : reader.GetString(20),
                reader.IsDBNull(21) ? 0 : reader.GetInt64(21),
                reader.IsDBNull(22) ? 1 : reader.GetInt64(22),
                ReadTopQueryDetail(reader, 23, clock)));
        }

        return (page, candidateCount);
    }

    /// <summary>The detail columns of <see cref="TopQueriesSql"/> / <see cref="TopQueriesByHostObjectSql"/>, 21
    /// consecutive fields from <paramref name="first"/>: two timestamps (converted to naive UTC through
    /// <paramref name="clock"/>), sixteen integer extremes, CLR time, the
    /// plan generation and the peak CPU rate.</summary>
    private static TopQueryDetail ReadTopQueryDetail(NpgsqlDataReader reader, int first, ServerClock clock)
    {
        DateTime? Time(int i) => DarlingServerClockReader.ToUtc(clock, reader, first + i);
        long? Long(int i) => reader.IsDBNull(first + i) ? null : Convert.ToInt64(reader.GetValue(first + i), CultureInfo.InvariantCulture);
        return new TopQueryDetail(
            Time(0), Time(1),
            Long(2), Long(3), Long(4), Long(5), Long(6), Long(7), Long(8), Long(9),
            Long(10), Long(11), Long(12), Long(13), Long(14), Long(15), Long(16), Long(17),
            Long(18), Long(19),
            reader.IsDBNull(first + 20) ? null : reader.GetDouble(first + 20));
    }

    /// <summary>
    /// #4231 stage 3: the hourly-rollup arm of <see cref="GetTopQueriesByCpuRoutedAsync"/> — builds
    /// <see cref="TopQueriesHourlySql"/>'s FROM clause ONLY through
    /// <see cref="RollupCoverage.StitchedRelationSql"/> (the standing gate: a raw-vs-rollup reader never names
    /// <c>query_stats_interval_hourly</c> or <c>query_stats_hourly</c> directly) and runs the ranked read, which
    /// resolves each row's representative <c>query_text</c> in the same statement. The first-bucket coverage
    /// probe runs concurrently over the same FROM clause. Rows carry <c>host_object_name = null</c>; the columns
    /// the rollup does not have are zero here and null on the MCP payload.
    /// </summary>
    private static async Task<(List<TopQueryRow> Rows, DateTime? FirstBucket)> GetTopQueriesByCpuHourlyAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, int serverId, DateTime startUtc, DateTime endUtc,
        int top, DatabaseFilter databases, DateTime? ceiling, TopRanking ranking, bool io, QueryTagFilter? tags, CancellationToken cancellationToken)
    {
        /* #5329: the io route names collect.query_stats_io_hourly itself — one relation, no successor, no stitch — and
           selects the three sums; every other read splices the stitched relation as before and projects typed NULLs.
           #10226: a read that is not on the io route names the io hourly too where the interval hourly alone serves the window and the io
           hourly reaches as far back into it (TopQueriesHourlyRelation); its columns stay the stitched shape's. */
        var relation = TopQueriesHourlyRelation(coverage, io, startUtc);
        /* #10226: the io route can start before the io hourly's floor (it is taken where the io hourly reaches further back than raw), and the
           stitch below that floor reads the frozen interval hourly, which has no I/O sums. The io route reads the io hourly alone and discloses
           its first bucket. */
        var fromClause = io
            ? $"collect.{relation} AS f"
            : coverage.StitchedRelationSql(relation, "f", startUtc, RollupCoverage.StitchTier.Hourly);
        var sql = TopRankings.Apply(TopQueriesHourlySql, ranking, hourly: true, io: io, floatSums: true)
            .Replace(TopQueriesHourlyFromPlaceholder, fromClause, StringComparison.Ordinal)
            .Replace(TopQueriesHourlyIoSumsPlaceholder, io ? TopRankings.HourlyIoFloatSums : TopRankings.HourlyNoIoSums, StringComparison.Ordinal)
            .Replace(CeilingPlaceholder, ceiling is null ? "" : CeilingClause(8), StringComparison.Ordinal);
        sql = QueryTagReadJoin.Apply(sql, serverId, tags);

        var firstBucketTask = coverage.GetHourlyFirstBucketAsync(
            postgres, relation,
            serverId, startUtc, endUtc, ceiling, McpCommandDeadlines.ReadSeconds, cancellationToken, alone: io);
        List<TopQueryRow> rows;
        try
        {
        /* #5313: the WAITFOR trim can leave the page short; TopFill asks again with a larger $6 while more
           candidates exist, under its bound. $6 is the candidate limit, $7 the databases left out (#7725), $8 the ceiling when there is one. */
        rows = await TopFill.RunAsync(top, async candidates =>
        {
            var page = new List<TopQueryRow>();
            var candidateCount = 0;
            /* #10111: the planner over-counts the rows through the Gather on a wide window and keeps a serial plan, so the read runs in a
               short transaction at a lower parallel_tuple_cost (never lower than the store's own, and work_mem is left alone). One per
               round, on the connection the read uses, ended after the reader closes. */
            await using var parallelScope = await CollectionHealthRollupSupport.OpenParallelTupleCostReadAsync(postgres, McpCommandDeadlines.ReadSeconds, cancellationToken);
            await using var command = parallelScope.CreateCommand(sql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            AddWindow(command, serverId, startUtc, endUtc);
            AddInt(command, top);
            AddDatabases(command, databases);
            AddInt(command, candidates);
            /* #7725: $7, the databases this ranking leaves out (NULL = none); the ceiling, when there is one, is $8. */
            command.Parameters.Add(databases.ExcludeParameter());
            if (ceiling is not null)
            {
                AddTimestamp(command, ceiling.Value);
            }

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                /* #5329: the page is database, hash, executions, cpu, elapsed, handle, text (0-6), the three io sums (7-9),
                   page_ord (10), then the candidate count (11). */
                candidateCount = reader.IsDBNull(11) ? 0 : Convert.ToInt32(reader.GetValue(11), CultureInfo.InvariantCulture);
                if (reader.IsDBNull(10))
                {
                    continue;
                }

                page.Add(new TopQueryRow(
                    reader.IsDBNull(0) ? "" : reader.GetString(0),
                    reader.IsDBNull(1) ? "" : reader.GetString(1),
                    HostObjectName: null,   /* the rollup has no host_object_name column. */
                    QueryPlanHash: "",
                    SqlHandle: reader.IsDBNull(5) ? "" : reader.GetString(5),
                    PlanHandle: "",
                    TotalExecutions: reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                    TotalCpuUs: reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                    TotalElapsedUs: reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                    /* zero on the stitched shape (typed NULLs), the sums on the io route (#5329). */
                    TotalLogicalReads: reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                    TotalLogicalWrites: reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                    TotalPhysicalReads: reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                    TotalRows: 0, TotalSpills: 0,
                    MinDop: 0, MaxDop: 0,
                    MinCpuUs: 0, MaxCpuUs: 0, MinElapsedUs: 0, MaxElapsedUs: 0,
                    /* null = no raw row still holds this hash's text; the raw tier keeps "" for the same case. */
                    QueryText: reader.IsDBNull(6) ? null : reader.GetString(6),
                    DistinctTexts: 0,
                    DistinctQueryHashes: 1));
            }

            return (page, candidateCount);
        });
        }
        catch
        {
            await ObserveAsync(firstBucketTask);
            throw;
        }

        return (rows, await firstBucketTask);
    }

    /* ─────────────────────────── top procedures ─────────────────────────── */

    /// <summary>
    /// Top procedure-stats groups over the window — a focused projection of the viewer's
    /// <c>TopProceduresSql</c> (the columns Lite's get_top_procedures_by_cpu returns): group by
    /// (database, schema, object, type), sum the deltas + carry min/max spreads, rank by summed
    /// <c>delta_worker_time</c> (CPU — the tool's promise; #3523) descending, cap at top. Reads the base <c>procedure_stats</c> table
    /// (no v_ view). $1 server_id, $2/$3 window (naive UTC), $4 top, $5 database list (NULL = all), $6 databases to leave out (NULL = none;
    /// #5633 review: the ones the server dropped, see CurrentDatabaseScope.NarrowAsync).
    /// </summary>
    public const string TopProceduresSql = TopProceduresRawWinnersSql + "\n" + TopProceduresWideSql;

    /// <summary>Pass 1 of <see cref="TopProceduresSql"/>: the winners ranked over raw <c>procedure_stats</c>.</summary>
    private const string TopProceduresRawWinnersSql = $"""
        WITH winners AS MATERIALIZED (
            /* #5226 pass 1 of 2: rank every group of the window on NARROW columns. The wide row (forty
               aggregates and the distinct-text count) forces a sort of wide rows when it shares the
               GROUP BY that ranks, so the ranking runs here without it and pass 2 builds the wide row for the
               winners only. Everything that decides which groups exist or survive is repeated from the shipped
               statement unchanged: the window, the database filter and the interval filter, the grouping key,
               and the HAVING predicate. The rank anchor below is the chosen ranking's sum (the
               anchor TopRankings.Apply replaces, exactly once), rank_cpu the CPU tie-break. Both sort NULLS LAST
               (PostgreSQL leads a DESC sort with NULL), and the group key ends the ORDER BY so the order is
               total: ties no longer fall to plan order. */
            SELECT
                database_name AS win_database_name,
                schema_name AS win_schema_name,
                object_name AS win_object_name,
                object_type AS win_object_type,
                $RANK$ AS rank_metric,
                SUM(delta_worker_time) AS rank_cpu
            FROM procedure_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
            /*TAG:object:database_name,schema_name,object_name*/
            /* #4394: same first-collection exclusion as TopQueriesSql — see its note. */
            AND   {TimescaleSupport.IntervalHonestSourceFilter}
            GROUP BY database_name, schema_name, object_name, object_type
            HAVING SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0
            ORDER BY rank_metric DESC NULLS LAST, rank_cpu DESC NULLS LAST, win_database_name, win_schema_name, win_object_name, win_object_type
            LIMIT $4
        )
        """;

    /// <summary>
    /// #9147: pass 1 of <see cref="TopProceduresSql"/> with the window's settled whole hours read from the interval-honest hourly
    /// rollup and only the two edges from raw. <c>$HOURLY$</c> is the FROM item <see cref="RollupCoverage.StitchedRelationSql"/>
    /// returned (the successor alone, see <see cref="PlanProceduresHourlyMid"/>). $7/$8 are the mid's whole hours <c>[$7, $8)</c>:
    /// raw keeps <c>($2, $7)</c> and <c>[$8, $3]</c>, so the three parts split the raw window <c>($2, $3]</c> with no overlap.
    /// The rollup sums the same deltas under the same interval filter, so each part's sums add up to the raw sums.
    /// The rollup has no <c>object_type</c>, so this ranks (database, schema, object). Pass 2 then groups the winners' raw rows by
    /// the full key: when a winner holds two object types the caller reads the raw statement instead
    /// (<see cref="GetTopProceduresByCpuRoutedAsync(NpgsqlDataSource,int,DateTime,DateTime,int,DatabaseFilter,TopRanking,CancellationToken,QueryTagFilter)"/>).
    /// </summary>
    internal const string TopProceduresMidWinnersSql = $"""
        WITH parts AS (
            SELECT
                database_name,
                schema_name,
                object_name,
                worker_time_sum,
                elapsed_time_sum,
                execution_count_sum
            FROM $HOURLY$
            WHERE server_id = $1
            AND   f.bucket >= $7
            AND   f.bucket < $8
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
            /*TAG:object:database_name,schema_name,object_name*/
            UNION ALL
            SELECT
                database_name,
                schema_name,
                object_name,
                delta_worker_time,
                delta_elapsed_time,
                delta_execution_count
            FROM procedure_stats
            WHERE server_id = $1
            AND   ((collection_time > $2 AND collection_time < $7) OR (collection_time >= $8 AND collection_time <= $3))
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
            /*TAG:object:database_name,schema_name,object_name*/
            AND   {TimescaleSupport.IntervalHonestSourceFilter}
        ),
        winners AS MATERIALIZED (
            SELECT
                database_name AS win_database_name,
                schema_name AS win_schema_name,
                object_name AS win_object_name,
                $RANK$ AS rank_metric,
                SUM(worker_time_sum) AS rank_cpu
            FROM parts
            GROUP BY database_name, schema_name, object_name
            HAVING SUM(execution_count_sum) > 0 OR SUM(elapsed_time_sum) > 0
            ORDER BY rank_metric DESC NULLS LAST, rank_cpu DESC NULLS LAST, win_database_name, win_schema_name, win_object_name
            LIMIT $4
        )
        """;

    /// <summary>#9280: the wide row's aggregate columns after the four group keys, shared by the one-statement wide pass and the per-winner seek.</summary>
    private const string TopProceduresWideAggregates = """
        MAX(sql_handle) AS sql_handle,
        MAX(plan_handle) AS plan_handle,
        CAST(SUM(delta_execution_count) AS bigint) AS total_executions,
        CAST(SUM(delta_worker_time) AS bigint) AS total_cpu_us,
        CAST(SUM(delta_elapsed_time) AS bigint) AS total_elapsed_us,
        CAST(SUM(delta_logical_reads) AS bigint) AS total_reads,
        CAST(SUM(delta_logical_writes) AS bigint) AS total_writes,
        CAST(SUM(delta_physical_reads) AS bigint) AS total_physical_reads,
        CAST(SUM(delta_spills) AS bigint) AS total_spills,
        MIN(min_worker_time) AS min_worker_time,
        MAX(max_worker_time) AS max_worker_time,
        MIN(min_elapsed_time) AS min_elapsed_time,
        MAX(max_elapsed_time) AS max_elapsed_time,
        MAX(last_execution_time) AS last_execution_time,
        MAX(cached_time) AS cached_time,
        MIN(min_logical_reads) AS min_logical_reads,
        MAX(max_logical_reads) AS max_logical_reads,
        MIN(min_physical_reads) AS min_physical_reads,
        MAX(max_physical_reads) AS max_physical_reads,
        MIN(min_logical_writes) AS min_logical_writes,
        MAX(max_logical_writes) AS max_logical_writes,
        MIN(min_spills) AS min_spills,
        MAX(max_spills) AS max_spills
        """;

    /// <summary>Pass 2 of <see cref="TopProceduresSql"/> and of <see cref="TopProceduresMidWinnersSql"/>: the wide row for the
    /// winners, from raw. On the mid route <c>win_object_type</c> does not exist, so the caller drops that one match line
    /// (<see cref="MidObjectTypeMatch"/>).</summary>
    private const string MidObjectTypeMatch = "AND object_type IS NOT DISTINCT FROM w.win_object_type";
    private const string TopProceduresWideSql = $"""
        /* #5226 pass 2 of 2: the wide row for pass 1's winners, over the same window and filters, matched on the
           full key NULL-safely (any of the four can be NULL; a plain equality would drop that group). The
           COALESCE equality is only the hashable pre-filter (see TopQueriesSql); IS NOT DISTINCT FROM makes the
           match exact. This ORDER BY is the page's final order: the same keys as pass 1, group key last. */
        SELECT
            database_name,
            schema_name,
            object_name,
            object_type,
            {TopProceduresWideAggregates}
        FROM procedure_stats
        JOIN winners AS w
            ON  COALESCE(object_name, '') = COALESCE(w.win_object_name, '')
            AND database_name IS NOT DISTINCT FROM w.win_database_name
            AND schema_name IS NOT DISTINCT FROM w.win_schema_name
            AND object_name IS NOT DISTINCT FROM w.win_object_name
            AND object_type IS NOT DISTINCT FROM w.win_object_type
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($5::text[] IS NULL OR database_name = ANY($5))
        AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
        AND   {TimescaleSupport.IntervalHonestSourceFilter}
        GROUP BY database_name, schema_name, object_name, object_type
        ORDER BY MAX(w.rank_metric) DESC NULLS LAST, MAX(w.rank_cpu) DESC NULLS LAST, database_name, schema_name, object_name, object_type
        """;

    /// <summary>The seek arm's name match: the expression <see cref="ProcedureStatsNameIndex"/> keys, so each winner's rows are an index range.</summary>
    internal const string MidSeekNameMatch = "AND " + DurationTrendRouting.ProcedureFullNameSql + " = COALESCE(NULLIF(w.win_schema_name, '') || '.', '') || w.win_object_name";

    /// <summary>
    /// #9280: <see cref="TopProceduresWideSql"/> for the mid route on a store that has <see cref="ProcedureStatsNameIndex"/>. The
    /// one-statement wide pass joins the winners to every raw row of the server in the window and keeps the winners' rows, so on the
    /// uncompressed chunks (a bitmap scan of the heap, which holds every server's rows) its cost follows the server's row count. $9 splits
    /// the window: rows before it (the compressed chunks, which hold no B-tree) keep today's join; rows from it on (the uncompressed
    /// chunks, <see cref="SeekBoundary"/>) are read per winner through the index (a LATERAL, so each winner is an index range), and
    /// a winner with a NULL database or object keeps the NULL-safe join there. The three arms are partial sums of disjoint rows, so the
    /// outer group adds them up to the one-statement pass's own row: same sums, same extremes, same order.
    /// </summary>
    internal const string TopProceduresMidSeekWideSql = $"""
        /* #9280: the winners' wide rows, the uncompressed part by index seek (see TopProceduresWideSql for the columns). */
        SELECT
            database_name,
            schema_name,
            object_name,
            object_type,
            MAX(sql_handle) AS sql_handle,
            MAX(plan_handle) AS plan_handle,
            CAST(SUM(total_executions) AS bigint) AS total_executions,
            CAST(SUM(total_cpu_us) AS bigint) AS total_cpu_us,
            CAST(SUM(total_elapsed_us) AS bigint) AS total_elapsed_us,
            CAST(SUM(total_reads) AS bigint) AS total_reads,
            CAST(SUM(total_writes) AS bigint) AS total_writes,
            CAST(SUM(total_physical_reads) AS bigint) AS total_physical_reads,
            CAST(SUM(total_spills) AS bigint) AS total_spills,
            MIN(min_worker_time) AS min_worker_time,
            MAX(max_worker_time) AS max_worker_time,
            MIN(min_elapsed_time) AS min_elapsed_time,
            MAX(max_elapsed_time) AS max_elapsed_time,
            MAX(last_execution_time) AS last_execution_time,
            MAX(cached_time) AS cached_time,
            MIN(min_logical_reads) AS min_logical_reads,
            MAX(max_logical_reads) AS max_logical_reads,
            MIN(min_physical_reads) AS min_physical_reads,
            MAX(max_physical_reads) AS max_physical_reads,
            MIN(min_logical_writes) AS min_logical_writes,
            MAX(max_logical_writes) AS max_logical_writes,
            MIN(min_spills) AS min_spills,
            MAX(max_spills) AS max_spills
        FROM (
            SELECT
                database_name,
                schema_name,
                object_name,
                object_type,
                {TopProceduresWideAggregates},
                MAX(w.rank_metric) AS seek_rank_metric,
                MAX(w.rank_cpu) AS seek_rank_cpu
            FROM procedure_stats
            JOIN winners AS w
                ON  COALESCE(object_name, '') = COALESCE(w.win_object_name, '')
                AND database_name IS NOT DISTINCT FROM w.win_database_name
                AND schema_name IS NOT DISTINCT FROM w.win_schema_name
                AND object_name IS NOT DISTINCT FROM w.win_object_name
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   collection_time < $9
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
            AND   {TimescaleSupport.IntervalHonestSourceFilter}
            GROUP BY database_name, schema_name, object_name, object_type
            UNION ALL
            SELECT s.*, w.rank_metric AS seek_rank_metric, w.rank_cpu AS seek_rank_cpu
            FROM winners AS w
            CROSS JOIN LATERAL (
                SELECT
                    database_name,
                    schema_name,
                    object_name,
                    object_type,
                    {TopProceduresWideAggregates}
                FROM procedure_stats
                WHERE server_id = $1
                AND   database_name = w.win_database_name
                {MidSeekNameMatch}
                AND   schema_name IS NOT DISTINCT FROM w.win_schema_name
                AND   object_name = w.win_object_name
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   collection_time >= $9
                AND   ($5::text[] IS NULL OR database_name = ANY($5))
                AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
                AND   {TimescaleSupport.IntervalHonestSourceFilter}
                GROUP BY database_name, schema_name, object_name, object_type
            ) AS s
            WHERE w.win_database_name IS NOT NULL
            AND   w.win_object_name IS NOT NULL
            UNION ALL
            SELECT
                database_name,
                schema_name,
                object_name,
                object_type,
                {TopProceduresWideAggregates},
                MAX(w.rank_metric) AS seek_rank_metric,
                MAX(w.rank_cpu) AS seek_rank_cpu
            FROM procedure_stats
            JOIN (SELECT * FROM winners WHERE win_database_name IS NULL OR win_object_name IS NULL) AS w
                ON  COALESCE(object_name, '') = COALESCE(w.win_object_name, '')
                AND database_name IS NOT DISTINCT FROM w.win_database_name
                AND schema_name IS NOT DISTINCT FROM w.win_schema_name
                AND object_name IS NOT DISTINCT FROM w.win_object_name
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   collection_time >= $9
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
            AND   {TimescaleSupport.IntervalHonestSourceFilter}
            GROUP BY database_name, schema_name, object_name, object_type
        ) AS u
        GROUP BY database_name, schema_name, object_name, object_type
        ORDER BY MAX(seek_rank_metric) DESC NULLS LAST, MAX(seek_rank_cpu) DESC NULLS LAST, database_name, schema_name, object_name, object_type
        """;

    /// <summary>
    /// #9280: the time from which the rows of <c>procedure_stats</c> are surely in uncompressed chunks: the compression policy's own
    /// delay (<see cref="TimescaleSupport.CompressAfterFor"/>) before <paramref name="nowUtc"/>. A chunk is compressed only once its whole
    /// range is older than that, so every row at or after the boundary has a B-tree to seek; a row before it may be in either kind.
    /// </summary>
    internal static DateTime SeekBoundary(DateTime nowUtc) =>
        DateTime.SpecifyKind(nowUtc.AddDays(-TimescaleSupport.CompressAfterDays).AddHours(-TimescaleSupport.HeavyOffsetHoursFor("procedure_stats")), DateTimeKind.Unspecified);

    /// <summary>The FROM-clause placeholder <see cref="TopProceduresHourlySql"/> carries — replaced with
    /// <see cref="RollupCoverage.StitchedRelationSql"/>'s answer at call time. Never hardcode
    /// <c>procedure_stats_interval_hourly</c> or <c>procedure_stats_hourly</c> in its place; see
    /// <see cref="GetTopProceduresByCpuHourlyAsync"/>.</summary>
    public const string TopProceduresHourlyFromPlaceholder = "$FROM$";

    /// <summary>#5329: the placeholder <see cref="TopProceduresHourlySql"/> carries for the three reads/writes sums, the
    /// twin of <see cref="TopQueriesHourlyIoSumsPlaceholder"/>: <see cref="TopRankings.HourlyIoSums"/> on
    /// <c>procedure_stats_io_hourly</c>, <see cref="TopRankings.HourlyNoIoSums"/> (typed NULLs) on the stitched shape.</summary>
    public const string TopProceduresHourlyIoSumsPlaceholder = "$IOSUMS$";

    /// <summary>
    /// #4231 stage 3b: the hourly-tier twin of <see cref="TopProceduresSql"/>, over <c>procedure_stats_hourly</c> /
    /// <c>procedure_stats_interval_hourly</c> — routed here ONLY through <see cref="RollupCoverage.StitchedRelationSql"/>
    /// (never by naming either relation directly). The rollup carries neither <c>object_type</c> nor
    /// <c>sql_handle</c>/<c>plan_handle</c> (see <c>s_stitchColumnsByLegacy[ProcedureStatsHourlyView]</c>,
    /// <c>TimescaleSupport.cs</c>), so this groups by <c>(database_name, schema_name, object_name)</c> only —
    /// <c>object_type</c> is disclosed as null by the MCP tool's <c>precision_note</c>, not hidden. Ranks by
    /// <c>SUM(worker_time_sum) DESC</c> — the same CPU promise <see cref="TopProceduresSql"/> makes, over the
    /// rollup's pre-summed bucket columns rather than per-collection deltas. <c>$FROM$</c> is a PLACEHOLDER,
    /// substituted (string.Replace, not string.Format) with the FROM-clause item
    /// <see cref="RollupCoverage.StitchedRelationSql"/> returns for this window at call time — never a literal
    /// relation name. $1 server_id, $2/$3 window (naive UTC; $3 is EXCLUSIVE — a bucket is stamped at its
    /// START, so the bucket that begins at $3 lies after the window and is not read), $4 top, $5 database
    /// filter (NULL = all), $6 databases to leave out (NULL = none; #5633 review), then the ceiling when there is one at $7. <c>$IOSUMS$</c> (#5329) is the three reads/writes sums on <c>procedure_stats_io_hourly</c>
    /// and typed NULLs on the stitched relation.
    /// </summary>
    public const string TopProceduresHourlySql = """
        WITH ranked AS (
            SELECT
                database_name,
                schema_name,
                object_name,
                CAST(SUM(execution_count_sum) AS bigint) AS total_executions,
                CAST(SUM(worker_time_sum) AS bigint) AS total_cpu_us,
                CAST(SUM(elapsed_time_sum) AS bigint) AS total_elapsed_us,
                $IOSUMS$,
                $RANK$ AS rank_metric,
                SUM(worker_time_sum) AS rank_cpu
            FROM $FROM$
            WHERE server_id = $1
            AND   bucket >= $2
            AND   bucket < $3$CEIL$
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            AND   ($6::text[] IS NULL OR database_name IS NULL OR database_name <> ALL($6))
            /*TAG:object:database_name,schema_name,object_name*/
            GROUP BY database_name, schema_name, object_name
            HAVING (SUM(execution_count_sum) > 0 OR SUM(elapsed_time_sum) > 0)
            ORDER BY rank_metric DESC NULLS LAST, rank_cpu DESC NULLS LAST, database_name, schema_name, object_name
            LIMIT $4
        )
        SELECT
            r.database_name,
            r.schema_name,
            r.object_name,
            r.total_executions,
            r.total_cpu_us,
            r.total_elapsed_us,
            r.total_logical_reads,
            r.total_physical_reads,
            r.total_logical_writes
        FROM ranked AS r
        ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.schema_name, r.object_name
        """;

    /// <summary>
    /// #4231 stage 3b: which tier <see cref="GetTopProceduresByCpuRoutedAsync"/> actually read —
    /// <see cref="RetentionTier.Raw"/> or <see cref="RetentionTier.Hourly"/> (Daily is clamped to Hourly);
    /// the MCP tool's <c>tier_used</c> comes from here.</summary>
    public sealed record TopProceduresReadResult(
        List<TopProcedureRow> Rows, RetentionTier Tier, DateTime? HourlyFirstBucket = null, DateTime? HourlyCeiling = null, bool RawForced = false,
        string? RetentionNotice = null, bool IoRoute = false)
    {
        /// <summary>#9147: true when the raw-tier page was served by the hourly mid statement, false when the raw statement served it
        /// (no mid planned, a hole in the mid, or a winner with two object types). Internal: a test reads it, and neither the MCP tool
        /// nor the web mirror carries it in a reply.</summary>
        internal bool ServedByHourlyMid { get; init; }

        /// <summary>#11775: true when the hourly-tier page took the whole days of its window from the io daily rollup. Internal: a test reads it, and
        /// neither the MCP tool nor the web mirror carries it in a reply.</summary>
        internal bool ServedByDailyMid { get; init; }
    }

    public static Task<List<TopProcedureRow>> GetTopProceduresByCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default) =>
        GetTopProceduresByCpuAsync(postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), ranking, cancellationToken);

    /// <summary>#5245: <see cref="GetTopProceduresByCpuAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,TopRanking,CancellationToken)"/>
    /// over a SET of databases (<see cref="DatabaseFilter.All"/> is every database).</summary>
    public static async Task<List<TopProcedureRow>> GetTopProceduresByCpuAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default)
    {
        var result = await GetTopProceduresByCpuRoutedAsync(postgres, serverId, startUtc, endUtc, top, databases, ranking, cancellationToken);
        return result.Rows;
    }

    /// <summary>
    /// #4231 stage 3b: <see cref="GetTopProceduresByCpuAsync"/>'s routed form, exposing the tier it read so a
    /// caller can disclose it. Tier is decided over the LEGACY pair's coverage (<see cref="RollupCoverage.For"/>);
    /// Daily is clamped to Hourly (#4231).
    /// </summary>
    public static Task<TopProceduresReadResult> GetTopProceduresByCpuRoutedAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default) =>
        GetTopProceduresByCpuRoutedAsync(postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), ranking, cancellationToken);

    /// <summary>#5245: <see cref="GetTopProceduresByCpuRoutedAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,TopRanking,CancellationToken)"/>
    /// over a SET of databases. The list predicate is in the raw statement and in the hourly one (one pass each).</summary>
    #pragma warning disable CA1068 // #5984: tag trails the token on purpose; putting it before would shift every positional caller
    public static async Task<TopProceduresReadResult> GetTopProceduresByCpuRoutedAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        TopRanking ranking = TopRanking.Cpu, CancellationToken cancellationToken = default, QueryTagFilter? tags = null)
    {
    #pragma warning restore CA1068
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken);
        var tier = RetentionTierRouter.Resolve(
            DateTime.UtcNow, startUtc, rollups.ProcedureGrainHourly, dailyAvailable: false,
            coverage.For(TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsDailyView));
        if (tier == RetentionTier.Daily)
        {
            tier = RetentionTier.Hourly;
        }

        /* #5329: procedure_stats_hourly keeps no logical reads (#5226), but collect.procedure_stats_io_hourly keeps them
           beside every column the interval sibling has. The same route table as the queries read
           (TopRankings.ChooseHourlyRoute): when its floor reaches the window's start EVERY ranking reads it, and the rows
           carry reads, physical reads and writes; otherwise a reads ranking reads raw, or a partial io rollup that
           reaches further back than raw does; any other ranking keeps today's stitched route untouched. A store without
           io, or with it empty, answers a null floor, which never covers. RawForced says a reads ranking was sent to raw. */
        var rawForced = false;
        var ioRoute = false;
        if (tier == RetentionTier.Hourly)
        {
            switch (ChooseProceduresHourlyRoute(rollups, coverage, ranking, startUtc))
            {
                case HourlyRoute.Io:
                    ioRoute = true;
                    break;
                case HourlyRoute.Raw:
                    tier = RetentionTier.Raw;
                    rawForced = true;
                    break;
            }
        }

        /* #5226: the raw route's retention notice for a reads ranking, as on the queries read. Null when the rows come
           from the io rollup (#5329): its own partial window is disclosed by the hourly effective_start and
           HourlyWindowEdges.Note instead. */
        var retentionNotice = ranking != TopRanking.Reads || ioRoute
            ? null
            : ComposeStoreAvailability.BuildRetentionNotice("procedure_stats", ComposeRoute.Raw, startUtc, DateTime.UtcNow, rollups, coverage);

        if (tier == RetentionTier.Hourly)
        {
            var ceiling = HourlyEndCeiling(coverage, TopProceduresHourlyRelation(coverage, ioRoute, startUtc), startUtc);
            var (hourlyRows, firstBucket, dailyMid) = await GetTopProceduresByCpuHourlyAsync(postgres, coverage, serverId, startUtc, endUtc, top, databases, ceiling, ranking, ioRoute, tags, cancellationToken);
            return new TopProceduresReadResult(hourlyRows, RetentionTier.Hourly, firstBucket, ceiling, IoRoute: ioRoute) { ServedByDailyMid = dailyMid };
        }

        /* The two detail timestamps are stored on the monitored server's own clock; they are converted to naive
           UTC per row through the server's clock, as every other server-local column on the MCP surface is. */
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);

        /* #9147: a raw window whose whole hours the interval-honest hourly rollup has settled ranks those hours from the rollup
           and reads raw only for the edges, then builds the winners' rows from raw as before. The totals are the raw totals:
           the rollup sums the same deltas under the same interval filter. A winner that holds two object types (the rollup ranks
           without object_type) reads the raw statement instead, so the page is the raw page. */
        var mid = tier == RetentionTier.Raw ? PlanProceduresHourlyMid(rollups, coverage, ranking, startUtc, endUtc) : null;
        if (mid is not null && await ProceduresMidHasNoHoleAsync(postgres, serverId, mid, cancellationToken))
        {
            var (chosenSql, seekFrom) = await ChooseProceduresMidSqlAsync(postgres, ranking, mid, DateTime.UtcNow, cancellationToken);
            var midSql = QueryTagReadJoin.Apply(chosenSql, serverId, tags);
            var midRows = await ReadTopProcedureRowsAsync(postgres, midSql, serverId, startUtc, endUtc, top, databases, mid, clock, cancellationToken, seekFrom);
            if (midRows.Select(r => (r.DatabaseName, r.SchemaName, r.ObjectName)).Distinct().Count() == midRows.Count)
            {
                return new TopProceduresReadResult(midRows, RetentionTier.Raw, RawForced: rawForced, RetentionNotice: retentionNotice) { ServedByHourlyMid = true };
            }
        }

        var rows = await ReadTopProcedureRowsAsync(
            postgres, QueryTagReadJoin.Apply(TopRankings.Apply(TopProceduresSql, ranking, hourly: false), serverId, tags),
            serverId, startUtc, endUtc, top, databases, mid: null, clock, cancellationToken);
        return new TopProceduresReadResult(rows, RetentionTier.Raw, RawForced: rawForced, RetentionNotice: retentionNotice);
    }

    /// <summary>The FROM-item placeholder of <see cref="TopProceduresMidWinnersSql"/>.</summary>
    internal const string HourlyMidRelationPlaceholder = "$HOURLY$";

    /// <summary>#9147: the mid route's statement: <see cref="TopProceduresMidWinnersSql"/> over the mid's relation, then the raw
    /// wide pass matched on (database, schema, object), the key the rollup ranks. The query tag token is still in it.</summary>
    internal static string BuildProceduresMidSql(TopRanking ranking, HourlyMid mid, bool seek = false) =>
        TopRankings.Apply(TopProceduresMidWinnersSql, ranking, hourly: true).Replace(HourlyMidRelationPlaceholder, mid.Relation, StringComparison.Ordinal)
        + "\n" + (seek ? TopProceduresMidSeekWideSql : TopProceduresWideSql.Replace(MidObjectTypeMatch, "", StringComparison.Ordinal));

    /// <summary>#9280: the mid route's statement for this store, and the boundary it binds at $9 (null for today's statement, which has no $9): the per-winner
    /// seek when <see cref="ProcedureStatsNameIndex"/> is present and valid, today's one-statement wide pass when it is not (a store whose
    /// start has not built it yet, or a probe that failed).</summary>
    internal static async Task<(string Sql, DateTime? SeekFrom)> ChooseProceduresMidSqlAsync(
        NpgsqlDataSource postgres, TopRanking ranking, HourlyMid mid, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var seek = await ProcedureStatsNameIndex.IsPresentAsync(postgres, cancellationToken);
        return (BuildProceduresMidSql(ranking, mid, seek), seek ? SeekBoundary(nowUtc) : null);
    }

    /// <summary>#9147: the whole hours <c>[MidStart, MidEnd)</c> a raw top-procedures read takes from <c>Relation</c>.</summary>
    internal sealed record HourlyMid(string Relation, string View, DateTime MidStart, DateTime MidEnd);

    /// <summary>#9147: the fewest whole hours worth reading from the rollup. A shorter mid saves little.</summary>
    internal static readonly TimeSpan MinHourlyMid = TimeSpan.FromHours(2);

    /// <summary>
    /// #9147: the rollup mid of a raw top-procedures window, or null to read raw alone. The mid is the whole hours that start after
    /// <paramref name="startUtc"/> (a bucket stamped at the window's start would hold a row the raw bound excludes) and end at or
    /// before both <paramref name="endUtc"/> and the rollup's materialization ceiling. Only the interval-honest successor serves it,
    /// or its io hourly sibling where that reaches as far back into the mid (<see cref="RollupCoverage.IoHourlyFor"/>, #10226):
    /// the legacy rollup keeps the first-collection rows raw leaves out, so a stitch that names it, or a successor floor after the
    /// mid's start, reads raw. Reads has no column in that rollup, so a reads ranking reads raw as before.
    /// </summary>
    internal static HourlyMid? PlanProceduresHourlyMid(RollupAvailability rollups, RollupCoverage coverage, TopRanking ranking, DateTime startUtc, DateTime endUtc)
    {
        const string interval = TimescaleSupport.ProcedureStatsIntervalHourlyView;
        if (ranking == TopRanking.Reads || !rollups.ProcedureGrainIntervalHourly)
        {
            return null;
        }

        var midStart = new DateTime(startUtc.Year, startUtc.Month, startUtc.Day, startUtc.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(1);

        /* #10226: the io hourly holds the same buckets and the same columns as the interval view, so the mid reads it where it reaches as far
           back into the mid as the interval view does. Its floor, its ceiling and its hole scan are its own. */
        var view = coverage.IoHourlyFor(interval, midStart);
        if (coverage.FloorOf(view) is not DateTime floor || coverage.CeilingOf(view) is not DateTime ceiling)
        {
            return null;
        }

        /* #10226: a mid on the frozen interval hourly ends at the freeze while its io hourly holds the hours after it, so raw reads the window alone
           rather than a mid that stops at the freeze. */
        if (coverage.FrozenBehindIo(view))
        {
            return null;
        }

        var limit = endUtc < ceiling ? endUtc : ceiling;
        var midEnd = new DateTime(limit.Year, limit.Month, limit.Day, limit.Hour, 0, 0, DateTimeKind.Unspecified);
        if (floor > midStart || midEnd - midStart < MinHourlyMid)
        {
            return null;
        }

        var relation = coverage.StitchedRelationSql(TimescaleSupport.ProcedureStatsHourlyView, "f", midStart, RollupCoverage.StitchTier.Hourly);
        return string.Equals(relation, $"collect.{interval} AS f", StringComparison.Ordinal)
            ? new HourlyMid($"collect.{view} AS f", view, midStart, midEnd)
            : null;
    }

    /// <summary>#9147: true when every whole hour of the mid where raw holds rows of this server has rollup rows of this server. A hole
    /// (a refresh that never ran over an hour raw holds, or a materialization lost for this server) would drop that hour's work, so
    /// the read takes raw instead. #10563: the check is bound to the server the read ranks (<see cref="TimescaleSupport.ServerHoleFreeThroughAsync"/>):
    /// the store-wide scan reads every server's rows of each hour through the (server_id, collection_time) index.</summary>
    private static async Task<bool> ProceduresMidHasNoHoleAsync(NpgsqlDataSource postgres, int serverId, HourlyMid mid, CancellationToken cancellationToken)
    {
        var targets = TimescaleSupport.RollupCoverageProbeTargets.Where(t => string.Equals(t.View, mid.View, StringComparison.Ordinal)).ToArray();
        if (targets.Length != 1)
        {
            return false;
        }

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        return await TimescaleSupport.ServerHoleFreeThroughAsync(
            connection, targets[0], ("collect", mid.View), serverId, mid.MidStart, mid.MidEnd, cancellationToken);
    }

    /// <summary>Runs a top-procedures statement (<see cref="TopProceduresSql"/>, or the mid route's) and reads its rows. The mid's
    /// two hours bind at $7 and $8, and the seek statement's boundary (#9280) at $9.</summary>
    private static async Task<List<TopProcedureRow>> ReadTopProcedureRowsAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        HourlyMid? mid, ServerClock clock, CancellationToken cancellationToken, DateTime? seekFrom = null)
    {
        var rows = new List<TopProcedureRow>();
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddWindow(command, serverId, startUtc, endUtc);
        AddInt(command, top);
        AddDatabases(command, databases);
        command.Parameters.Add(databases.ExcludeParameter());
        if (mid is not null)
        {
            AddTimestamp(command, mid.MidStart);
            AddTimestamp(command, mid.MidEnd);
        }

        if (seekFrom is not null)
        {
            AddTimestamp(command, seekFrom.Value);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new TopProcedureRow(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? "" : reader.GetString(2),
                reader.IsDBNull(3) ? "" : reader.GetString(3),
                reader.IsDBNull(4) ? "" : reader.GetString(4),
                reader.IsDBNull(5) ? "" : reader.GetString(5),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                reader.IsDBNull(12) ? 0 : reader.GetInt64(12),
                reader.IsDBNull(13) ? 0 : reader.GetInt64(13),
                reader.IsDBNull(14) ? 0 : reader.GetInt64(14),
                reader.IsDBNull(15) ? 0 : reader.GetInt64(15),
                reader.IsDBNull(16) ? 0 : reader.GetInt64(16),
                ReadTopProcedureDetail(reader, 17, clock)));
        }

        return rows;
    }

    /// <summary>The detail columns of <see cref="TopProceduresSql"/>, ten consecutive fields from
    /// <paramref name="first"/>: two timestamps (converted to naive UTC through <paramref name="clock"/>) and eight
    /// integer extremes.</summary>
    private static TopProcedureDetail ReadTopProcedureDetail(NpgsqlDataReader reader, int first, ServerClock clock)
    {
        DateTime? Time(int i) => DarlingServerClockReader.ToUtc(clock, reader, first + i);
        long? Long(int i) => reader.IsDBNull(first + i) ? null : Convert.ToInt64(reader.GetValue(first + i), CultureInfo.InvariantCulture);
        return new TopProcedureDetail(
            Time(0), Time(1),
            Long(2), Long(3), Long(4), Long(5), Long(6), Long(7), Long(8), Long(9));
    }

    /// <summary>
    /// #4231 stage 3b: the hourly-rollup arm of <see cref="GetTopProceduresByCpuRoutedAsync"/> — builds
    /// <see cref="TopProceduresHourlySql"/>'s FROM clause ONLY through <see cref="RollupCoverage.StitchedRelationSql"/>
    /// (the standing gate: a raw-vs-rollup reader never names <c>procedure_stats_interval_hourly</c> or
    /// <c>procedure_stats_hourly</c> directly). Rows carry <c>ObjectType = ""</c>, <c>SqlHandle = ""</c> and
    /// <c>PlanHandle = ""</c>, zero I/O totals (the sums on the io route, #5329) and zero min/max — the stitched rollup has none of
    /// those columns, and the MCP tool reports them as null with a <c>precision_note</c>. The first-bucket coverage probe runs concurrently
    /// over the same FROM clause.
    /// </summary>
    private static async Task<(List<TopProcedureRow> Rows, DateTime? FirstBucket, bool DailyMid)> GetTopProceduresByCpuHourlyAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, int serverId, DateTime startUtc, DateTime endUtc,
        int top, DatabaseFilter databases, DateTime? ceiling, TopRanking ranking, bool io, QueryTagFilter? tags, CancellationToken cancellationToken)
    {
        /* #5329: the io route names collect.procedure_stats_io_hourly itself (one relation, no successor, no stitch) and
           selects the three sums; every other read splices the stitched relation as before and projects typed NULLs.
           #10226: a read that is not on the io route names the io hourly too where the interval hourly alone serves the window and the io
           hourly reaches as far back into it (TopProceduresHourlyRelation); its columns stay the stitched shape's. */
        var relation = TopProceduresHourlyRelation(coverage, io, startUtc);
        /* #10226: the io route reads the io hourly alone, the way the queries arm does: a stitch below its floor reads the frozen interval
           hourly, which has no I/O sums. */
        var fromClause = io
            ? $"collect.{relation} AS f"
            : coverage.StitchedRelationSql(relation, "f", startUtc, RollupCoverage.StitchTier.Hourly);

        /* #11775: a read that names the io hourly as one relation takes the whole days of its window from the io daily, and the hourly buckets
           outside them from the io hourly. The window, the ceiling, the first bucket and the tier are the hourly read's own. */
        var dailyMid = await ChooseProceduresDailyMidAsync(postgres, coverage, serverId, startUtc, endUtc, ceiling, fromClause, cancellationToken);
        if (dailyMid is not null)
        {
            fromClause = ProceduresDailyMidFromSql(ceiling is null ? 7 : 8);
        }

        var sql = TopRankings.Apply(TopProceduresHourlySql, ranking, hourly: true, io: io)
            .Replace(TopProceduresHourlyFromPlaceholder, fromClause, StringComparison.Ordinal)
            .Replace(TopProceduresHourlyIoSumsPlaceholder, io ? TopRankings.HourlyIoSums : TopRankings.HourlyNoIoSums, StringComparison.Ordinal)
            .Replace(CeilingPlaceholder, ceiling is null ? "" : CeilingClause(7), StringComparison.Ordinal);
        sql = QueryTagReadJoin.Apply(sql, serverId, tags);

        var firstBucketTask = coverage.GetHourlyFirstBucketAsync(
            postgres, relation,
            serverId, startUtc, endUtc, ceiling, McpCommandDeadlines.ReadSeconds, cancellationToken, alone: io);
        var rows = new List<TopProcedureRow>();
        try
        {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddWindow(command, serverId, startUtc, endUtc);
        AddInt(command, top);
        AddDatabases(command, databases);
        command.Parameters.Add(databases.ExcludeParameter());
        if (ceiling is not null)
        {
            AddTimestamp(command, ceiling.Value);
        }

        if (dailyMid is not null)
        {
            AddTimestamp(command, dailyMid.From);
            AddTimestamp(command, dailyMid.To);
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new TopProcedureRow(
                DatabaseName: reader.IsDBNull(0) ? "" : reader.GetString(0),
                SchemaName: reader.IsDBNull(1) ? "" : reader.GetString(1),
                ObjectName: reader.IsDBNull(2) ? "" : reader.GetString(2),
                /* #4231 stage 3b: the rollup has no object_type column. */
                ObjectType: "",
                SqlHandle: "", PlanHandle: "",
                TotalExecutions: reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                TotalCpuUs: reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                TotalElapsedUs: reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                /* zero on the stitched shape (typed NULLs), the sums on the io route (#5329). */
                TotalLogicalReads: reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                TotalLogicalWrites: reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                TotalPhysicalReads: reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                TotalSpills: 0,
                MinCpuUs: 0, MaxCpuUs: 0, MinElapsedUs: 0, MaxElapsedUs: 0));
        }
        }
        catch
        {
            await ObserveAsync(firstBucketTask);
            throw;
        }

        return (rows, await firstBucketTask, dailyMid is not null);
    }

    /// <summary>#11775: the whole days <c>[From, To)</c> of an hourly top-procedures window that <c>procedure_stats_io_daily</c> serves. Both are
    /// on a day boundary and <c>From &lt; To</c>.</summary>
    internal sealed record ProceduresDailyMid(DateTime From, DateTime To);

    /// <summary>#11775: test seam. True in the current async flow makes the hourly arm read the io hourly alone, the reference a daily mid is compared with.</summary>
    internal static readonly AsyncLocal<bool> ProceduresDailyMidOffForTests = new();

    /// <summary>
    /// #11775: where the io daily can stand in for the io hourly's buckets over the days of an hourly window. Null (read the io hourly alone)
    /// unless the io hourly has a measured floor and the io daily a measured floor and ceiling. <c>From</c> is the first day boundary at or after
    /// the first bucket the statement admits (the window's start, the io hourly's floor and the io daily's floor, whichever is latest), so no day
    /// begins before an hourly bucket the read holds. <c>To</c> is the last day boundary at or before the statement's own upper bucket bound
    /// (the window's end and <paramref name="ceiling"/>, which <see cref="CeilingClause"/> applies) and the io daily's own ceiling, so a day
    /// is read from the io daily only when all of it lies inside the hourly read and the io daily has built it. A day inside the io daily's
    /// refresh policy window before <paramref name="nowUtc"/> stays on the io hourly: the policy re-reads it at its next runs, and a late hourly
    /// change to it is not in the io daily until then. Null when no whole day lies between the two.
    /// </summary>
    internal static ProceduresDailyMid? PlanProceduresDailyMid(RollupCoverage coverage, DateTime startUtc, DateTime endUtc, DateTime? ceiling, DateTime nowUtc)
    {
        if (coverage.FloorOf(TimescaleSupport.ProcedureStatsIoHourlyView) is not DateTime hourlyFloor
            || coverage.FloorOf(TimescaleSupport.ProcedureStatsIoDailyView) is not DateTime dailyFloor
            || coverage.CeilingOf(TimescaleSupport.ProcedureStatsIoDailyView) is not DateTime dailyCeiling)
        {
            return null;
        }

        var lower = startUtc;
        lower = hourlyFloor > lower ? hourlyFloor : lower;
        lower = dailyFloor > lower ? dailyFloor : lower;
        var upper = endUtc;
        upper = ceiling is DateTime hourlyCeiling && hourlyCeiling < upper ? hourlyCeiling : upper;
        upper = dailyCeiling < upper ? dailyCeiling : upper;
        var settled = nowUtc - TimescaleSupport.DailyRefreshStartSpanFor(TimescaleSupport.ProcedureStatsIoDailyView);
        upper = settled < upper ? settled : upper;

        var from = DayAtOrBefore(lower);
        if (from < lower)
        {
            from = from.AddDays(1);
        }

        var to = DayAtOrBefore(upper);
        return to > from ? new ProceduresDailyMid(from, to) : null;
    }

    private static DateTime DayAtOrBefore(DateTime instant) =>
        new(instant.Ticks - (instant.Ticks % TimeSpan.TicksPerDay), DateTimeKind.Unspecified);

    /// <summary>
    /// #11775: the daily mid <see cref="PlanProceduresDailyMid"/> plans for a hourly read whose FROM item is <paramref name="fromClause"/>, kept only
    /// when that item is the io hourly as one relation (a stitch below its floor reads another relation) and no day in <c>[From, To)</c> is a hole
    /// for this server in the io daily. Null means the io hourly alone serves the window.
    /// </summary>
    private static async Task<ProceduresDailyMid?> ChooseProceduresDailyMidAsync(
        NpgsqlDataSource postgres, RollupCoverage coverage, int serverId, DateTime startUtc, DateTime endUtc, DateTime? ceiling,
        string fromClause, CancellationToken cancellationToken)
    {
        if (ProceduresDailyMidOffForTests.Value
            || !string.Equals(fromClause, $"collect.{TimescaleSupport.ProcedureStatsIoHourlyView} AS f", StringComparison.Ordinal)
            || PlanProceduresDailyMid(coverage, startUtc, endUtc, ceiling, DateTime.UtcNow) is not { } mid)
        {
            return null;
        }

        return await TimescaleSupport.RollupServerHoleFreeAsync(
            postgres, TimescaleSupport.ProcedureStatsIoDailyView, serverId, mid.From, mid.To, fromRawFloor: false, cancellationToken)
            ? mid
            : null;
    }

    /// <summary>The columns of the io rollups that <see cref="TopProceduresHourlySql"/> reads, in both arms of a daily mid's FROM item.</summary>
    private static readonly string[] s_proceduresDailyMidColumns =
    [
        "server_id", "database_name", "schema_name", "object_name", "bucket", "worker_time_sum", "elapsed_time_sum",
        "execution_count_sum", "logical_reads_sum", "physical_reads_sum", "logical_writes_sum",
    ];

    private static string ProceduresDailyMidColumnList(string alias) =>
        string.Join(", ", s_proceduresDailyMidColumns.Select(c => alias + "." + c));

    /// <summary>
    /// #11775: the FROM item of an hourly read over a daily mid: the io hourly's buckets before <c>$from</c> and from <c>$to</c> on, and the io
    /// daily's buckets in <c>[$from, $to)</c>, with the columns <see cref="TopProceduresHourlySql"/> reads. <paramref name="fromOrdinal"/> is the
    /// position of the <c>From</c> parameter and the next one is <c>To</c>.
    /// </summary>
    private static string ProceduresDailyMidFromSql(int fromOrdinal)
    {
        var from = "$" + fromOrdinal.ToString(CultureInfo.InvariantCulture);
        var to = "$" + (fromOrdinal + 1).ToString(CultureInfo.InvariantCulture);
        var hourly = $"collect.{TimescaleSupport.ProcedureStatsIoHourlyView}";
        var daily = $"collect.{TimescaleSupport.ProcedureStatsIoDailyView}";
        return "(SELECT " + ProceduresDailyMidColumnList("h")
            + $" FROM {hourly} AS h WHERE h.server_id = $1 AND h.bucket < {from}"
            + " UNION ALL SELECT " + ProceduresDailyMidColumnList("d")
            + $" FROM {daily} AS d WHERE d.server_id = $1 AND d.bucket >= {from} AND d.bucket < {to}"
            + " UNION ALL SELECT " + ProceduresDailyMidColumnList("h")
            + $" FROM {hourly} AS h WHERE h.server_id = $1 AND h.bucket >= {to}) AS f";
    }

    /* ─────────────────────────── query store ─────────────────────────── */

    /// <summary>
    /// The oldest <c>collection_time</c> this server actually has inside the requested window (#2364).
    ///
    /// <para><b>Why a separate probe rather than reading the returned rows.</b> <see cref="QueryStoreTopSql"/>
    /// returns the top N by COST, not by time, so the timestamps on those rows say nothing about how far back
    /// the window reaches — the most expensive query in a month might have run this morning. The window floor is
    /// a property of the tier, not of the result set, and has to be asked for separately.</para>
    ///
    /// <para>Bounded on both sides, so it prunes chunks and answers from an ordered scan that stops at the first
    /// row rather than reading the window. $1 server_id, $2/$3 window (naive UTC).</para>
    ///
    /// <para>#4231 generalized this single-table probe into <see cref="RawWindowFloor"/>, which
    /// <c>query_stats</c> and <c>procedure_stats</c> now share rather than each carrying its own copy; this
    /// constant is <see cref="RawWindowFloor.FloorSql"/> for <see cref="RawWindowFloor.Table.QueryStoreStats"/>,
    /// kept under its original name because <c>DarlingMcpQueryStoreClutterTools</c> and the #2364 tests still
    /// reach it by this one.</para>
    /// </summary>
    public static readonly string QueryStoreWindowFloorSql = RawWindowFloor.FloorSql(RawWindowFloor.Table.QueryStoreStats);

    /// <summary>
    /// Reads <see cref="QueryStoreWindowFloorSql"/> through the shared <see cref="RawWindowFloor.GetAsync"/>, at
    /// this surface's own MCP read deadline. Null when the window holds nothing at all, which the caller reports
    /// as "nothing was read" rather than as an absence of activity. Deliberately unfiltered: the floor is a
    /// property of the tier, so a database or module filter on the top read does not narrow it.
    /// </summary>
    public static Task<DateTime?> GetQueryStoreWindowFloorAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default) =>
        RawWindowFloor.GetAsync(postgres, RawWindowFloor.Table.QueryStoreStats, serverId, startUtc, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);

    /// <summary>
    /// #4231's <c>query_stats</c> arm of the same probe: <c>get_top_queries_by_cpu</c> reads the raw table only,
    /// which on a store with the rollups armed is dropped at 4 days, and its top-N-by-CPU rows say nothing about
    /// how far back the window reached (the same reasoning as <see cref="GetQueryStoreWindowFloorAsync"/>).
    /// </summary>
    public static Task<DateTime?> GetQueryStatsWindowFloorAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default) =>
        RawWindowFloor.GetAsync(postgres, RawWindowFloor.Table.QueryStats, serverId, startUtc, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);

    /// <summary>What an empty top-queries ranking over raw <c>query_stats</c> left unsaid (#6127): how many snapshots the window
    /// stored, and where the newest one that carries a measured delta sits.</summary>
    public sealed record QueryStatsSnapshotProbe(long SnapshotsInWindow, DateTime? NewestMeasuredDeltaAt);

    /// <summary>
    /// #6127: the ranking above reads only rows that carry a measured delta (an honest interval and an execution or elapsed
    /// delta), and answered "no query stats" when the window held only snapshots that do not: a plan sighted once, or sighted
    /// again with unmoved counters, stores zero deltas. This counts the window's snapshots regardless of delta, and finds the
    /// newest snapshot at or before the window's end that DOES carry one (the same predicate as <see cref="TopQueriesSql"/>'s
    /// interval filter and HAVING, so the answer names a window the ranking would serve). Same database filter as the
    /// ranking, so a database the caller chose is not diluted by another's snapshots.
    /// </summary>
    public static async Task<QueryStatsSnapshotProbe> GetQueryStatsSnapshotProbeAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases,
        CancellationToken cancellationToken = default)
    {
        var sql = $"""
            SELECT
                (SELECT COUNT(*) FROM query_stats
                 WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
                 AND   ($4::text[] IS NULL OR database_name = ANY($4))) AS snapshots,
                (SELECT MAX(collection_time) FROM query_stats
                 WHERE server_id = $1 AND collection_time <= $3
                 AND   ($4::text[] IS NULL OR database_name = ANY($4))
                 AND   {TimescaleSupport.IntervalHonestSourceFilter}
                 AND   (delta_execution_count > 0 OR delta_elapsed_time > 0)) AS newest_measured
            """;
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddWindow(command, serverId, startUtc, endUtc);
        AddDatabases(command, databases);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new QueryStatsSnapshotProbe(
            reader.IsDBNull(0) ? 0 : reader.GetInt64(0),
            reader.IsDBNull(1) ? null : DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc));
    }

    /// <summary>
    /// #4231's <c>procedure_stats</c> arm of the same probe, for <c>get_top_procedures_by_cpu</c>.
    /// </summary>
    public static Task<DateTime?> GetProcedureStatsWindowFloorAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default) =>
        RawWindowFloor.GetAsync(postgres, RawWindowFloor.Table.ProcedureStats, serverId, startUtc, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);

    /// <summary>
    /// Top Query Store groups over the window — a focused projection of the viewer's
    /// <c>QueryStoreTopSql</c> (the columns Lite's get_query_store_top returns): group by
    /// (database, query_id, plan_id, query_hash, execution_type_desc, replica_role), average the per-interval
    /// metrics weighted by each interval's execution count (#7169, <see cref="QueryStoreWeightedAverage"/>), rank by
    /// total duration (<c>SUM(avg_duration_us * execution_count)</c>) descending,
    /// over-fetch by 5 for the WAITFOR trim, cap at top. The avg columns are bigint (per-interval averages) →
    /// double precision before the weighted sum/scale. Reads the base <c>query_store_stats</c> table (no v_ view).
    /// $1 server_id, $2/$3 window (naive UTC), $4 top, $5 database (NULL = all), $6 execution outcome
    /// (NULL = all; Regular, Aborted or Exception otherwise, one row per outcome either way), $7 module_name
    /// (NULL = every module; applied to the deduplicated interval rows, before the ranking and the cap).
    /// <see cref="QueryStoreTopRawPrefix"/> + <see cref="QueryStoreTopSuffix"/>, byte-identical to this
    /// constant's prior single-string form (#3953 split it off so <see cref="QueryStoreTopTableSql"/> can
    /// share <see cref="QueryStoreTopSuffix"/>).
    /// </summary>
    public const string QueryStoreTopSql = QueryStoreTopRawPrefix + QueryStoreTopSuffix;

    /// <summary>
    /// The raw read's head (#3953 split it off <see cref="QueryStoreTopSql"/>'s prior single-string form,
    /// byte-identical — the split itself changes nothing about the text a raw call sends): the interval dedupe
    /// over the server's raw Query Store slice, plus the $6 execution-outcome filter (kept here, before the
    /// ROW_NUMBER partition, exactly where it sat before the split). <see cref="QueryStoreTopSuffix"/> is
    /// shared with <see cref="QueryStoreTopTableSql"/>, so the two reads cannot drift above <c>ranked</c>.
    /// $1 server_id, $2 window start, $3 window end (naive UTC), $4 top, $5 database, $6 execution outcome.
    /// </summary>
    private const string QueryStoreTopRawPrefix = $$"""
        WITH deduped AS (
            /* LOAD-BEARING (correctness, not just perf) — #1841. query_store_stats rows are CUMULATIVE
               per-Query-Store-interval snapshots, and the collector re-fetches the OPEN interval every
               cycle as its last_execution_time advances, so the SAME interval (same first_execution_time)
               is stored repeatedly with a growing execution_count. SUM(execution_count) over the raw rows
               reports 10 + 25 + 40 for an interval that reached 40, and the execution-weighted
               averages would count a re-collected interval again at its own execution count. This surface feeds
               BOTH the MCP tool and the REST route, so un-deduped numbers reach an agent's reasoning as
               readily as the web dashboard. Twins the viewer's QueryStoreTopSql.

               replica_role and execution_type_desc are in the partition because the aggregate below is
               grouped (or MAXed) on them: the dedup key must be at least as fine as the read's own row
               identity, or dedup would drop a row the read must return rather than de-duplicate one. */
            SELECT
                *,
                ROW_NUMBER() OVER
                (
                    PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                    ORDER BY collection_time DESC, execution_count DESC
                ) AS rn
            FROM query_store_stats
            WHERE server_id = $1
            /* #7814: the window is the interval's own start, the expression the web duration strip's bars are keyed on
               (get_query_store_duration_trend, #1892), so a window's rows are the intervals its bars draw. It was collection_time,
               which trails the interval's start by up to its length: an interval collected inside the window but started before it
               was returned with no bar, and the window's last interval, collected after its end, was missing. Legacy rows have no
               interval start and keep collection_time. The collection_time bounds below are chunk exclusion, not filters, as in the
               Viewer's read (#7776): the floor is implied by the predicate (an interval is collected after it starts; the hour is
               clock-skew slack) and the ceiling is the longest a row's collection trails its interval's start
               (QueryStoreIntervalWide.CollectionCeiling). They keep
               idx_query_store_stats_time (server_id, collection_time) and the hypertable's chunk pruning; the start predicate is a
               residual filter on the rows they bring back. */
        {{QueryStoreTopRawWindowSql}}
            /* Filtered HERE, before the ROW_NUMBER, not after it: execution_type_desc is in the partition,
               so dropping the other outcomes first cannot change which row wins any partition, and the window
               sort then sees only the outcome asked for. */
            AND   ($6::text IS NULL OR execution_type_desc = $6)
        ),
        """;

    /// <summary>
    /// The raw read's window, collection-time and database predicates, shared by <see cref="QueryStoreTopRawPrefix"/> and
    /// <see cref="QueryStoreWindowProbeRawRowsSql"/>, so the existence probe reads the rows the top read ranks. Each line
    /// carries the indentation it renders with inside the top read, which interpolates it at its literal's left margin.
    /// $2/$3 window (naive UTC), $5 databases (NULL = all). The window is the half-open range <c>[$2, $3)</c> by the interval's
    /// start: the interval that starts at $3 belongs to the next window, so back-to-back windows share no interval.
    /// #10959: the collection-time floor is the hour of slack plus the skew <see cref="QueryStoreClockAhead.ApplyAsync"/> set in the read's
    /// transaction, so a monitored server whose clock runs ahead keeps the rows it collected before their interval started. With no skew set it
    /// is the hour alone.
    /// </summary>
    private const string QueryStoreTopRawWindowSql = $$"""
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} >= $2
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} < $3
            AND   collection_time >= $2 - {{QueryStoreClockAhead.CollectionFloorSql}}
            AND   collection_time <= $3 + {{QueryStoreIntervalWide.CollectionCeilingSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        """;

    /// <summary>
    /// The interval-table read's window, <c>first_execution_time</c> range and database predicates, shared by
    /// <see cref="QueryStoreTopTablePrefix"/> and <see cref="QueryStoreWindowProbeTableRowsSql"/>. The floor carries
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>, which <see cref="QueryStoreIntervalWide.WithEdgeMargin"/>
    /// narrows in both. Indented as <see cref="QueryStoreTopRawWindowSql"/> is. $2 the gate's <c>ReadStart</c>, $3 window
    /// end (exclusive, as the raw read's is), $5 databases. A static readonly declared above its users: static initializers run in textual order.
    /// </summary>
    private static readonly string QueryStoreTopTableWindowSql = $$"""
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} >= $2
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} < $3
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.IntervalStartFirstExecMarginSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        """;

    /// <summary>
    /// The table read's head (#3953): <c>query_store_interval_wide</c> already holds the latest snapshot per
    /// interval — the raw prefix's ROW_NUMBER dedupe above, maintained as the table is written — so this reads
    /// it directly and sets <c>rn</c> to a literal 1 rather than computing a rank. $2 is the gate's <c>ReadStart</c>:
    /// <c>max(window start, raw's chunk floor)</c> at and above the floor, and the exact below-floor start beneath it.
    /// The clamp is a <c>collection_time</c>, while the window is placed by the interval's start (#7814), so at the
    /// clamp itself this read differs from raw's answer by the intervals that started before the floor and were collected
    /// after it: raw still holds them and this read starts past them. They are the one interval straddling the floor,
    /// which sits at the edge of what raw retains, so the table read answers for the window from the floor on. $3 is bound the same way
    /// raw's own $3 is (a plain lower bound, never NULL): the MCP surface has no concept of an open/preset end.
    /// $6 is repeated here, before this CTE's own GROUP BY-eligible rows reach <c>ranked</c>, mirroring the raw
    /// prefix's placement — <c>execution_type_desc</c> is a <c>ranked</c> GROUP BY key, not filtered again
    /// there, so an unfiltered table CTE would silently ignore the outcome filter.
    /// <para><b>The <c>first_execution_time</c> floor (#4605).</b> Neither the unique key (it leads with
    /// <c>server_id</c>) nor <c>idx_query_store_interval_wide_first_exec</c> serves <c>collection_time</c>, so
    /// this read walked all of the server's rows. <c>first_execution_time</c> is a key column of that unique key, so
    /// <c>first_execution_time &gt;= $2 - </c><see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/> filters its
    /// entries before the heap, and it drops no row: every stored row has
    /// <c>first_execution_time &gt; collection_time - (IntervalSpanMargin + MaxCatchup + MaxLookBack)</c>, and
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/> is that bound plus an hour (the argument is in
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>'s summary). A static readonly rather than a const
    /// because the interval literal is derived from that TimeSpan; <c>$$"""</c> keeps <c>$1</c> literal.</para>
    /// <para><b>The upper bound (#5523, #7814).</b> <c>first_execution_time &lt;= $3 + </c>
    /// <see cref="QueryStoreIntervalWide.IntervalStartFirstExecMarginSql"/> closes the range that
    /// <c>ix_query_store_interval_wide_server_first_exec</c> scans. The floor alone ran from the window start to now, so
    /// a window that ended days ago walked every newer row of the server (109,362 blocks a call on a 43-server
    /// store). The window is placed by the interval's start (<c>COALESCE(interval_start_time_utc, collection_time)</c>,
    /// #7814), so the margin is the start-placed one the duration trend's arm 1 uses: an interval that starts before $3 can
    /// hold a first execution up to its own length (a day) after it. It was <see cref="QueryStoreIntervalWide.FirstExecUpperSlackSql"/>
    /// while the window was placed by <c>collection_time</c>.</para>
    /// </summary>
    private static readonly string QueryStoreTopTablePrefix = $$"""
        WITH deduped AS (
            SELECT
                *,
                1 AS rn
            FROM query_store_interval_wide
            WHERE server_id = $1
            /* #7814: placed by the interval's start, as the raw read is (QueryStoreTopRawPrefix). The first_execution_time range
               below is what ix_query_store_interval_wide_server_first_exec serves; this is a residual filter, and no collection_time
               bound is added because none could drop a row here (an interval is collected after it starts). */
        {{QueryStoreTopTableWindowSql}}
            AND   ($6::text IS NULL OR execution_type_desc = $6)
        ),
        """;

    /// <summary>The select list both arms of <see cref="QueryStoreTopTableSplitPrefix"/> project: the columns <c>ranked</c>
    /// (<see cref="QueryStoreTopRankedHead"/>, with the self-statement and tag slots) reads from <c>deduped</c>, and the literal <c>rn</c> of
    /// <see cref="QueryStoreTopTablePrefix"/> (#10417). Naming them keeps the query text and the other wide columns out of the UNION ALL and the
    /// CTE. The WHERE of each arm reads its own columns whatever this list holds.</summary>
    private const string QueryStoreTopTableSplitSelect =
        "database_name, query_id, plan_id, query_hash, execution_type_desc, module_name, replica_role, execution_count, avg_duration_us, "
        + "avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads, avg_rowcount, last_execution_time, query_plan_hash, 1 AS rn";

    /// <summary>The predicates both arms repeat: the database list ($5) and the execution outcome ($6).</summary>
    private const string QueryStoreTopTableSplitTrailing =
        "            AND   ($5::text[] IS NULL OR database_name = ANY($5))\n"
        + "            AND   ($6::text IS NULL OR execution_type_desc = $6)";

    /// <summary>
    /// <see cref="QueryStoreTopTablePrefix"/> with the window as two arms (#9276), for a store whose
    /// <see cref="QueryStoreBackgroundIndexes.WideNullStartFirstExec"/> is built: rows with an interval start take the one hour
    /// <c>first_execution_time</c> floor, rows without one keep the <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/> floor
    /// and read through the partial index (<see cref="QueryStoreIntervalWide.IntervalStartSplitSql"/>). One floor for both was the
    /// 26 hours, because a row placed by <c>collection_time</c> needs it, and half the heap pages a first call read were rows the
    /// window dropped. The same rows, columns and parameters as <see cref="QueryStoreTopTablePrefix"/>.
    /// </summary>
    private static readonly string QueryStoreTopTableSplitPrefix = $$"""
        WITH deduped AS (
        {{QueryStoreIntervalWide.IntervalStartSplitSql(QueryStoreTopTableSplitSelect, QueryStoreTopTableSplitTrailing)}}
        ),
        """;

    /// <summary>
    /// <see cref="QueryStoreTopTableSql"/> over <see cref="QueryStoreTopTableSplitPrefix"/>, chosen per call when
    /// <see cref="QueryStoreBackgroundIndexes.WideNullStartFirstExec"/> is built (#9276); same parameters, rows and order.
    /// </summary>
    public static readonly string QueryStoreTopTableSplitSql = QueryStoreTopTableSplitPrefix + QueryStoreTopSuffix;

    /// <summary>
    /// The table twin of <see cref="QueryStoreTopSql"/> (#3953): <see cref="QueryStoreTopTablePrefix"/> reads
    /// <c>query_store_interval_wide</c> instead of the raw dedupe, sharing <see cref="QueryStoreTopSuffix"/> so
    /// the two reads cannot drift below <c>ranked</c>. Chosen per call by
    /// <see cref="QueryStoreIntervalWide.ReadsTableAsync"/>; every unfiltered/filtered combination this read
    /// supports must agree with <see cref="QueryStoreTopSql"/> over the same window.
    /// $1 server_id, $2 the gate's <c>ReadStart</c> (<c>max(window start, raw's chunk floor)</c> at and above the floor, or the exact below-floor start), $3 window end (naive
    /// UTC — the MCP surface always supplies a literal instant here, never an open/preset end), $4 top,
    /// $5 database, $6 execution outcome.
    /// <para>A static readonly (#4605), declared AFTER <see cref="QueryStoreTopTablePrefix"/> on purpose: static
    /// initializers run in textual order, so declared above it this would concatenate a null prefix.</para>
    /// </summary>
    public static readonly string QueryStoreTopTableSql = QueryStoreTopTablePrefix + QueryStoreTopSuffix;

    /// <summary>Everything from <c>ranked</c> down, shared by <see cref="QueryStoreTopSql"/> and
    /// <see cref="QueryStoreTopTableSql"/> — both prefixes above produce the same "one row per identity, every
    /// column deduped's dedupe/the table's own upsert already kept" shape, so this aggregates either one
    /// identically. $7 (module_name) lives here, unchanged from the pre-split statement's own position
    /// (<c>QueryStoreSql_AppliesModuleFilterAfterDedupAndBeforeRankingLimit</c> pins it: after <c>WHERE rn = 1</c>,
    /// before <c>LIMIT $8</c>, the round's candidate limit) — module_name is not a GROUP BY key here (<c>MAX(module_name)</c> is the
    /// aggregate), so it has to filter the deduplicated rows before the GROUP BY rather than after it, and
    /// living in the shared suffix means both the raw and the table CTE inherit that same placement.</summary>
    private const string QueryStoreTopRankedHead = $$"""
        ranked AS (
            SELECT
                database_name,
                query_id,
                plan_id,
                query_hash,
                /* A GROUP BY key, like replica_role below: Query Store keeps Regular, Aborted and Exception
                   executions of one plan in separate runtime-stats rows, and averaging them together would
                   blend a timeout's duration into the plan's normal cost. One row per outcome instead. */
                execution_type_desc,
                MAX(module_name) AS module_name,
                /* A GROUP BY key, not MAX(): an AG's Query Store for secondary replicas (2022+) keeps ONE
                   shared store on the primary holding every replica's rows, so grouping without it would
                   average primary and secondary workload into a single blended row. No-op on a
                   standalone/non-AG server, where every row shares one value. */
                replica_role,
                CAST(SUM(execution_count) AS bigint) AS total_executions,
                {{QueryStoreWeightedAverage.DurationUs}} / 1000.0 AS avg_duration_ms,
                {{QueryStoreWeightedAverage.CpuTimeUs}} / 1000.0 AS avg_cpu_time_ms,
                {{QueryStoreWeightedAverage.LogicalReads}} AS avg_logical_reads,
                {{QueryStoreWeightedAverage.LogicalWrites}} AS avg_logical_writes,
                {{QueryStoreWeightedAverage.PhysicalReads}} AS avg_physical_reads,
                {{QueryStoreWeightedAverage.Rowcount}} AS avg_rowcount,
                MAX(last_execution_time) AS last_execution_time,
                MAX(query_plan_hash) AS query_plan_hash
            FROM deduped
            WHERE rn = 1
            AND   ($7::text IS NULL OR module_name = $7)
            /*SELFKEY:deduped*/
            /*TAG:hash:query_hash*/
            GROUP BY database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
            ORDER BY {{QueryStoreWeightedAverage.RankByDuration}} DESC, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
            LIMIT $8
        ),

        """;

    /// <summary><see cref="QueryStoreTopTail"/> for the interval-start-hour read (#10929, <see cref="QueryStoreTopStartHours.BuildSql"/>), which shares it.</summary>
    internal const string QueryStoreTopTailSql = QueryStoreTopTail;

    /// <summary>The outer read from <c>txt AS</c> (#10417) down: the batch text lookup, the WAITFOR self-exclusion,
    /// the final <c>ORDER BY</c> and <c>LIMIT $4</c>. It reads only <c>ranked</c>'s column list, so
    /// <see cref="QueryStoreTopSuffix"/> (the raw and the interval-table reads) and <see cref="QueryStoreTopDailyTableSql"/>
    /// (the daily-summary read) share this one text and cannot drift apart below <c>ranked</c>.</summary>
    private const string QueryStoreTopTail = $$"""
        /* #10417: the text of every candidate key, resolved once for the whole set, not once for each row the page reaches.
           txt is the collect.query_store_text row by key (one row per query_id, where the collector lands text once the separate fetch
           is on), and fb is the newest inline text collected inside the read's own window ($2 through $3) for the keys txt has none for,
           which is where text lived before the cutover. Both are MATERIALIZED so each runs once. A key with neither stays NULL. */
        txt AS MATERIALIZED (
            SELECT k.database_name, k.query_id, x.query_sql_text AS t1
            FROM (SELECT DISTINCT database_name, query_id FROM ranked) AS k
            LEFT JOIN query_store_text AS x
                   ON x.server_id = $1
                  AND x.database_name = k.database_name
                  AND x.query_id = k.query_id
        ),
        fb AS MATERIALIZED (
            SELECT DISTINCT ON (s.database_name, s.query_id) s.database_name, s.query_id, s.query_text
            FROM query_store_stats AS s
            WHERE s.server_id = $1
            /* #5420: bounded to the read's own window ($2 through $3, the same bound the fact rows above were read with). A query whose
               only inline text is older than the window shows none, as a query with no text at all does. Twins the Viewer's tail. */
            AND   s.collection_time > $2
            AND   s.collection_time <= $3
            AND   s.query_text IS NOT NULL
            AND   (s.database_name, s.query_id) IN (SELECT database_name, query_id FROM txt WHERE t1 IS NULL)
            ORDER BY s.database_name, s.query_id, s.collection_time DESC, s.collection_id DESC
        ),
        page AS (
        SELECT
            p.database_name,
            p.query_id,
            p.plan_id,
            p.query_hash,
            p.query_plan_hash,
            p.execution_type_desc,
            p.module_name,
            p.total_executions,
            p.avg_duration_ms,
            p.avg_cpu_time_ms,
            p.avg_logical_reads,
            p.avg_logical_writes,
            p.avg_physical_reads,
            p.avg_rowcount,
            p.last_execution_time,
            p.query_text,
            p.replica_role,
            ROW_NUMBER() OVER (ORDER BY p.sort_cost DESC, p.database_name, p.query_id, p.plan_id, p.query_hash, p.execution_type_desc, p.replica_role) AS page_ord
        FROM (
            /* #5815: the candidates are sorted BEFORE the text join and the page keeps that order, so the LIMIT $4 below stops at the
               row that fills the page. The order is page_ord's
               own, so the rows, their order and page_ord are the same for every candidate limit. sort_cost is the page_ord sort
               expression, projected so the outer ORDER BY matches the inner sort and the planner adds no second sort above the join. */
            SELECT r.*, t.query_text
            FROM (
                SELECT k.*, k.total_executions * k.avg_duration_ms AS sort_cost
                FROM ranked AS k
                ORDER BY k.total_executions * k.avg_duration_ms DESC, k.database_name, k.query_id, k.plan_id, k.query_hash, k.execution_type_desc, k.replica_role
            ) AS r
            /* #2150, #10417: the text is resolved in one place so the projection and the WAITFOR and self-statement tests below all read
               one t.query_text: the query_store_text row first, else the newest inline text (txt and fb above). A key with a NULL
               database or query id matches nothing in either, so its text is NULL. */
            LEFT JOIN (
                SELECT txt.database_name, txt.query_id, COALESCE(txt.t1, fb.query_text) AS query_text
                FROM txt
                LEFT JOIN fb
                       ON fb.database_name = txt.database_name
                      AND fb.query_id = txt.query_id
            ) AS t
                   ON t.database_name = r.database_name
                  AND t.query_id = r.query_id
            /* #6665: the monitor's own statement is left out here too, before the LIMIT, by the shared read-side predicate
               (QueryStoreSelfStatement): on Darling its row is stored, because the collector's drop tests an inline text column
               that the separate text fetch leaves empty, and the marker is only in the text resolved above. */
        {{QueryStoreTopShowableTextSql}}
            ORDER BY r.sort_cost DESC, r.database_name, r.query_id, r.plan_id, r.query_hash, r.execution_type_desc, r.replica_role
            LIMIT $4
        ) AS p
        ORDER BY page_ord
        )
        /* #5313: the candidate count rides on its own row, joined to the page, so a round whose candidates were
           ALL trimmed (every one a WAITFOR statement) still reports it; an empty page used to read as
           exhausted. page_ord is NULL on that row, which is how the caller tells it from a page row. */
        SELECT p.*, c.candidate_count
        FROM (SELECT COUNT(*) AS candidate_count FROM ranked) AS c
        LEFT JOIN page AS p ON TRUE
        ORDER BY p.page_ord
        """;

    /// <summary>
    /// The text lookup of one key, keyed on <c>r</c> (database, query id): the <c>query_store_text</c> row by key, else the newest
    /// inline text collected inside <c>$2</c> through <c>$3</c>. Used by <see cref="QueryStoreWindowProbeTextTestSql"/> alone:
    /// <see cref="QueryStoreTopTail"/> resolves the same text for its whole candidate set with its <c>txt</c> and <c>fb</c> CTEs,
    /// and the probe tests a few keys and stops at the first showable one, so it keeps the per-key lookup: a batch would read the text
    /// of keys its EXISTS never reaches. The batch and this lookup return the same text for a key. Each line carries the indentation
    /// it renders with inside the probe, which interpolates it at its literal's left margin.
    /// </summary>
    private const string QueryStoreTopTextLookupSql = $$"""
                SELECT COALESCE(
                           (
                               SELECT x.query_sql_text
                               FROM query_store_text AS x
                               WHERE x.server_id = $1
                               AND   x.database_name = r.database_name
                               AND   x.query_id = r.query_id
                           ),
                           (
                               SELECT s.query_text
                               FROM query_store_stats AS s
                               WHERE s.server_id = $1
                               AND   s.query_id = r.query_id
                               AND   s.database_name = r.database_name
                               /* #5420: bounded to the read's own window ($2 through $3, the same bound the fact rows
                                  above were read with). Without it a query with no inline text anywhere walked every
                                  retained chunk of query_store_stats on the time index looking for one. A query whose
                                  only inline text is older than the window now shows none, as a query with no text
                                  at all already did. Twins the other copy of this tail; keep them matching. */
                               AND   s.collection_time > $2
                               AND   s.collection_time <= $3
                               AND   s.query_text IS NOT NULL
                               ORDER BY s.collection_time DESC, s.collection_id DESC
                               LIMIT 1
                           )
                       ) AS query_text
        """;

    /// <summary>
    /// The two text tests over the text the tail resolves (its <c>t.query_text</c>), shared by <see cref="QueryStoreTopTail"/> and
    /// <see cref="QueryStoreWindowProbeTextTestSql"/>: a statement with no known text passes, one whose text starts with
    /// WAITFOR or carries the monitor's marker (<see cref="QueryStoreSelfStatement.NotSelfOfLateralText"/>) does not.
    /// Indented as <see cref="QueryStoreTopTextLookupSql"/> is.
    /// </summary>
    private const string QueryStoreTopShowableTextSql = $$"""
            WHERE (t.query_text IS NULL OR t.query_text NOT LIKE 'WAITFOR%')
            AND   {{QueryStoreSelfStatement.NotSelfOfLateralText}}
        """;

    /// <summary><see cref="QueryStoreTopRankedHead"/> + <see cref="QueryStoreTopTail"/>: byte-identical to the single
    /// string it was before the tail was split off for <see cref="QueryStoreTopDailyTableSql"/>.</summary>
    private const string QueryStoreTopSuffix = QueryStoreTopRankedHead + QueryStoreTopTail;

    /// <summary>
    /// <see cref="QueryStoreTopDailyTableSql"/>'s leading edge, <c>[$2, S)</c> of the wide table by <c>collection_time</c>
    /// with the <c>first_execution_time</c> range, through the database predicate. Shared with
    /// <see cref="QueryStoreWindowProbeDailyRowsSql"/>. Indented as <see cref="QueryStoreTopRawWindowSql"/> is.
    /// $1 server_id, $2 the gate's <c>ReadStart</c>, $5 databases, $8 <c>S</c>. A static readonly declared above its users.
    /// </summary>
    internal static readonly string QueryStoreTopDailyLeadingEdgeSql = $$"""
            FROM query_store_interval_wide
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time < $8::date
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time < $8::date + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        """;

    /// <summary>
    /// <see cref="QueryStoreTopDailyTableSql"/>'s trailing edge, <c>[E, $3)</c> of the wide table, as
    /// <see cref="QueryStoreTopDailyLeadingEdgeSql"/> is for the leading one. $3 window end, $9 <c>E</c>.
    /// </summary>
    internal static readonly string QueryStoreTopDailyTrailingEdgeSql = $$"""
            FROM query_store_interval_wide
            WHERE server_id = $1
            AND   collection_time >= $9::date
            AND   collection_time < $3
            AND   first_execution_time >= $9::date - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        """;

    /// <summary>
    /// <see cref="QueryStoreTopDailyTableSql"/>'s days, <c>[S, E)</c> of <c>query_store_top_daily</c>, as
    /// <see cref="QueryStoreTopDailyLeadingEdgeSql"/> is for the leading edge. $8 <c>S</c>, $9 <c>E</c>.
    /// </summary>
    private const string QueryStoreTopDailyDaysSql = $"""
            FROM query_store_top_daily
            WHERE server_id = $1
            AND   {QueryStoreTopDailyDayRangeSql}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        """;

    /// <summary>The days predicate of <see cref="QueryStoreTopDailyDaysSql"/>: the one range <c>[$8, $9)</c>. It is the form a span past
    /// <see cref="QueryStoreTopDailyMaxDayArms"/> days keeps, and the text <see cref="WithDayArms"/> replaces.</summary>
    internal const string QueryStoreTopDailyDayRangeSql = "day >= $8::date AND day < $9::date";

    /// <summary>
    /// The most whole days <see cref="WithDayArms"/> writes as one arm each: two months of day arms. A longer span keeps the one range,
    /// because the OR arms are planned together and a span that long is read from the daily table by a plan the single range serves.
    /// </summary>
    internal const int QueryStoreTopDailyMaxDayArms = 62;

    /// <summary>
    /// The days predicate as one half-open range arm per whole day of <c>[$8, $9)</c>, <c>(day &gt;= $8 + i AND day &lt; $8 + i + 1)</c>.
    /// PostgreSQL 18 folds <c>day = d1 OR day = d2</c> into <c>day = ANY(...)</c> and reads that with one plain index scan in index
    /// order, which visits the heap pages of a wide unique index in key order and re-reads them. A range arm is not folded, so the planner
    /// builds a bitmap OR of the arms' index scans and a single bitmap heap scan that reads the heap pages once, in page order. The
    /// arms select the same rows as the one range for the span <c>[$8, $8 + dayCount)</c>. A <paramref name="dayCount"/> of 0 or past
    /// <see cref="QueryStoreTopDailyMaxDayArms"/> leaves the statement as it is.
    /// </summary>
    internal static string WithDayArms(string sql, int dayCount)
    {
        if (dayCount < 1 || dayCount > QueryStoreTopDailyMaxDayArms)
        {
            return sql;
        }

        var arms = string.Join(" OR ", Enumerable.Range(0, dayCount).Select(i =>
            string.Create(CultureInfo.InvariantCulture, $"day >= $8::date + {i} AND day < $8::date + {i + 1}")));
        return sql.Replace(QueryStoreTopDailyDayRangeSql, "(" + arms + ")", StringComparison.Ordinal);
    }

    /// <summary>
    /// The ranking of <see cref="QueryStoreTopDailyTableSql"/>, in two steps over <c>parts</c> (#10102). A long window on a large Query
    /// Store unions the part rows of far more keys than the answer keeps, which is the candidate limit ($10) of them.
    /// <c>top_keys</c> groups every part row by the read's keys with the duration sum alone, which is all the rank reads,
    /// and keeps the limit's keys in the rank's own order (the key columns break ties). <c>ranked</c> then reads <c>parts</c> again and
    /// computes the answer's columns for the rows of those keys only, so the six other weighted sums, the execution total and the three
    /// maxima are held for the limit's keys and not for every key of the window. The duration sum is the same exact <c>numeric</c> sum
    /// in both steps, so the kept keys, their values and their order are those of a single aggregate over every key.
    /// <para><b>The filters.</b> The module test ($7) is a row test (<c>module_name</c> is not a key), so both steps carry it. The
    /// monitor's own statements (<see cref="QueryStoreSelfStatement.RankedPartsSlot"/>) and the tag filter test key columns
    /// (database, query id and query hash), so every row of a key passes or fails together and the slots stand in <c>top_keys</c>
    /// alone, ahead of its limit.</para>
    /// <para><b>The key match.</b> A key column can be NULL and two NULLs are one group, so the match is
    /// <c>IS NOT DISTINCT FROM</c> on every key column. That operator cannot be hashed, so the first test repeats the query id match
    /// as an equality the planner can hash on. It is implied by the query id's own test and drops no row.</para>
    /// <para><c>parts</c> is <c>NOT MATERIALIZED</c> because it is read twice: materialized, every part row would be written to a
    /// work file before the first step. A call with a module is the exception (#10416, <see cref="QueryStoreTopModuleParts"/>): the module's
    /// rows are few, so it materializes <c>parts</c> filtered to them and reads the arms once. <c>ranked</c> has no ORDER BY or LIMIT of its own: it holds at most the limit's keys, and the
    /// tail orders them.</para>
    /// </summary>
    internal const string QueryStoreTopDailyRankedSql = """
        top_keys AS (
            SELECT database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
            FROM parts
            WHERE ($7::text IS NULL OR module_name = $7)
            /*SELFKEY:parts*/
            /*TAG:hash:query_hash*/
            GROUP BY database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
            ORDER BY CAST(SUM(duration_wsum) AS double precision) DESC, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
            LIMIT $10
        ),
        ranked AS (
            SELECT
                database_name,
                query_id,
                plan_id,
                query_hash,
                execution_type_desc,
                MAX(module_name) AS module_name,
                replica_role,
                CAST(SUM(ec) AS bigint) AS total_executions,
                CAST(SUM(duration_wsum) AS double precision) / NULLIF(SUM(ec), 0) / 1000.0 AS avg_duration_ms,
                CAST(SUM(cpu_wsum) AS double precision) / NULLIF(SUM(ec), 0) / 1000.0 AS avg_cpu_time_ms,
                CAST(SUM(reads_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_logical_reads,
                CAST(SUM(writes_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_logical_writes,
                CAST(SUM(physical_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_physical_reads,
                CAST(SUM(rowcount_wsum) AS double precision) / NULLIF(SUM(ec), 0) AS avg_rowcount,
                MAX(last_execution_time) AS last_execution_time,
                MAX(query_plan_hash) AS query_plan_hash
            FROM parts
            WHERE ($7::text IS NULL OR module_name = $7)
            AND   EXISTS
                  (
                      SELECT 1
                      FROM top_keys AS k
                      WHERE COALESCE(k.query_id, -1) = COALESCE(parts.query_id, -1)
                      AND   k.query_id IS NOT DISTINCT FROM parts.query_id
                      AND   k.plan_id IS NOT DISTINCT FROM parts.plan_id
                      AND   k.database_name IS NOT DISTINCT FROM parts.database_name
                      AND   k.query_hash IS NOT DISTINCT FROM parts.query_hash
                      AND   k.execution_type_desc IS NOT DISTINCT FROM parts.execution_type_desc
                      AND   k.replica_role IS NOT DISTINCT FROM parts.replica_role
                  )
            GROUP BY database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role
        ),

        """;

    /// <summary>
    /// The long-window read (#5094): <see cref="QueryStoreTopTableSql"/>'s answer, with a run of whole UTC days taken
    /// from <c>collect.query_store_top_daily</c> instead of the wide table. $1 server_id, $2 the gate's
    /// <c>ReadStart</c>, $3 the window end (exclusive, as in the table read), $4 top, $5 database, $6 execution
    /// outcome, $7 module, $8 <c>S</c> and $9 <c>E</c> (dates): the days <c>[S, E)</c> come from the summary, and the
    /// edges <c>[$2, S)</c> and <c>[E, $3)</c> from the wide table by <c>collection_time</c> with the table read's
    /// predicates (the exclusive $3, the <c>first_execution_time</c> floor of <see cref="QueryStoreTopTablePrefix"/> per range, and its
    /// upper bound too (#5523): each edge range ends at its own window end plus
    /// <see cref="QueryStoreIntervalWide.FirstExecUpperSlack"/>, so an edge reads about a day of the server's rows, not
    /// every row newer than it), so a partial first or last day, and any day without a built row, is exact.
    /// <para><b>Every arm is projected as recombinable parts</b>: the execution count, and for each averaged column its
    /// execution-weighted sum <c>avg * execution_count</c> as <c>numeric</c> (the summary stores the same thing as
    /// <c>&lt;col&gt;_wsum</c>, V240, #7169). <c>ranked</c> then groups the unioned rows by the table read's own
    /// keys and computes <c>SUM(wsum) / NULLIF(SUM(ec), 0)</c>, which is the table read's execution-weighted mean of interval
    /// averages, and ranks on <c>SUM(duration_wsum)</c>, the plan's total duration (in two steps,
    /// <see cref="QueryStoreTopDailyRankedSql"/>). In the clean case it equals the table read bit for
    /// bit: the weighted sum of the bigint-valued columns is a sum of integer products, exact in a double while it stays below
    /// 2^53; here it is an exact <c>numeric</c> sum that is converted to a double once and divided by the same
    /// execution total, so both are one correctly rounded division of the same two numbers. $7 filters the unioned rows before
    /// the GROUP BY, where the table read puts it (<c>module_name</c> is part of the summary's key). The text join,
    /// the WAITFOR exclusion and the ordering are <see cref="QueryStoreTopTail"/>, shared with the table read.</para>
    /// <para><b>The window's placement (#7814).</b> The raw read and the interval-table read place a window by the interval's
    /// start (<c>COALESCE(interval_start_time_utc, collection_time)</c>). This read does not: its two edge arms and the days
    /// summary stay on <c>collection_time</c> and whole UTC days. A continuous aggregate buckets on the one column it was built
    /// on and cannot be re-bucketed on the interval start, and this read only runs when the window holds at least one whole
    /// built UTC day inside <c>[ReadStart, end)</c>, so the offset is at the two outer edges and is under one interval
    /// (an hour on the default cadence), small beside a window of a day or more.</para>
    /// <para><b>Approximate only through the summary's documented staleness</b>: a row written into a day after that day
    /// was built is missed, and a row whose <c>collection_time</c> moves into the next day is counted twice until the
    /// second pass. Those residuals, and why the summary has them, are in the V161 comment in <c>PgMigrations</c> and
    /// the <see cref="QueryStoreTopDaily"/> header. A static readonly for the same reason as
    /// <see cref="QueryStoreTopTableSql"/>.</para>
    /// </summary>
    public static readonly string QueryStoreTopDailyTableSql = $$"""
        WITH parts AS NOT MATERIALIZED (
            SELECT
                database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name,
                CAST(execution_count AS numeric) AS ec,
                CAST(avg_duration_us AS numeric) * execution_count AS duration_wsum,
                CAST(avg_cpu_time_us AS numeric) * execution_count AS cpu_wsum,
                CAST(avg_logical_io_reads AS numeric) * execution_count AS reads_wsum,
                CAST(avg_logical_io_writes AS numeric) * execution_count AS writes_wsum,
                CAST(avg_physical_io_reads AS numeric) * execution_count AS physical_wsum,
                CAST(avg_rowcount AS numeric) * execution_count AS rowcount_wsum,
                last_execution_time, query_plan_hash
        {{QueryStoreTopDailyLeadingEdgeSql}}
            AND   ($6::text IS NULL OR execution_type_desc = $6)
            UNION ALL
            SELECT
                database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name,
                CAST(execution_count AS numeric) AS ec,
                CAST(avg_duration_us AS numeric) * execution_count,
                CAST(avg_cpu_time_us AS numeric) * execution_count,
                CAST(avg_logical_io_reads AS numeric) * execution_count,
                CAST(avg_logical_io_writes AS numeric) * execution_count,
                CAST(avg_physical_io_reads AS numeric) * execution_count,
                CAST(avg_rowcount AS numeric) * execution_count,
                last_execution_time, query_plan_hash
        {{QueryStoreTopDailyTrailingEdgeSql}}
            AND   ($6::text IS NULL OR execution_type_desc = $6)
            UNION ALL
            SELECT
                database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name,
                execution_count_sum,
                avg_duration_us_wsum,
                avg_cpu_time_us_wsum,
                avg_logical_io_reads_wsum,
                avg_logical_io_writes_wsum,
                avg_physical_io_reads_wsum,
                avg_rowcount_wsum,
                last_execution_time_max, query_plan_hash_max
        {{QueryStoreTopDailyDaysSql}}
            AND   ($6::text IS NULL OR execution_type_desc = $6)
        ),

        """ + QueryStoreTopDailyRankedSql + QueryStoreTopTail;

    /// <summary>
    /// The days of <c>[$2, $3)</c> that have a built summary row for server $1 AND were built by a V240-or-newer builder
    /// (#7169, <see cref="QueryStoreTopDaily.DayIsWeightedSql"/>). A day built before V240 has NULL weighted sums, which would
    /// sum to a wrong average beside a non-NULL execution count, so it counts as not built and is read from the wide table until
    /// the service rebuilds it. $2 and $3 are dates. The weighted test reads one probe row for each day, not every row of the day
    /// (#7379), so a long window over days built before V240 does not read the wide summary.
    /// </summary>
    private const string QueryStoreTopBuiltDaysSql = """
        SELECT b.day
        FROM query_store_top_daily_built AS b
        WHERE b.server_id = $1
        AND   b.day >= $2::date
        AND   b.day < $3::date
        AND   
        """ + QueryStoreTopDaily.DayIsWeightedSql + """

        ORDER BY b.day
        """;

    /// <summary>
    /// The longest contiguous run of <paramref name="builtDays"/> (ascending, distinct) as <c>[Start, EndExclusive)</c>;
    /// a tie goes to the latest run, the newer days being the more expensive to read from the wide table. Null when
    /// there is no built day.
    /// </summary>
    internal static (DateOnly Start, DateOnly EndExclusive)? LongestBuiltRun(IReadOnlyList<DateOnly> builtDays)
    {
        (DateOnly Start, DateOnly EndExclusive)? best = null;
        var bestLength = 0;
        var i = 0;
        while (i < builtDays.Count)
        {
            var j = i;
            while (j + 1 < builtDays.Count && builtDays[j + 1] == builtDays[j].AddDays(1))
            {
                j++;
            }

            var length = j - i + 1;
            if (length >= bestLength)
            {
                best = (builtDays[i], builtDays[j].AddDays(1));
                bestLength = length;
            }

            i = j + 1;
        }

        return best;
    }

    /// <summary>The whole UTC days <c>[First, EndExclusive)</c> inside <c>[readStart, endUtc)</c>: the first midnight at
    /// or after <paramref name="readStart"/> up to the midnight at or before <paramref name="endUtc"/>. Empty (First
    /// &gt;= EndExclusive) for a window that holds no whole day.</summary>
    internal static (DateOnly First, DateOnly EndExclusive) WholeDays(DateTime readStart, DateTime endUtc)
    {
        var first = DateOnly.FromDateTime(readStart.Date);
        if (readStart.TimeOfDay != TimeSpan.Zero)
        {
            first = first.AddDays(1);
        }

        return (first, DateOnly.FromDateTime(endUtc.Date));
    }

    /// <summary>
    /// #3953's own threshold for this read (ruling issuecomment-5836972848 item 5): below this window the
    /// table's extra round trips cost more than they save, so the gate reads raw regardless of coverage. It is
    /// <see cref="QueryStoreIntervalWide.TopMinWindow"/>, the one value shared with the by-tag rollup (#5971); the
    /// measurement that raised it from 12 to 24 hours (lane B4t, rig-d4, end-to-end through
    /// <see cref="GetQueryStoreTopAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,CancellationToken)"/>)
    /// is written there. Not <see cref="QueryStoreIntervalWide.GridWideMinWindow"/> (the grid's).
    /// </summary>
    public static readonly TimeSpan QueryStoreTopMinWindow = QueryStoreIntervalWide.TopMinWindow;

    /// <summary>The store schema version <see cref="TryGetQueryStoreTopFromTableAsync"/> requires (#3953 gate
    /// clause 6, ruling issuecomment-5836972848) before it will even attempt the table. Unlike the viewer —
    /// a separately-versioned desktop app that can connect to an older remote store, so it probes the live
    /// connection via <c>GetStoreSchemaVersionAsync</c> — this headless service always applies its own pending
    /// migrations up to <see cref="StorageVersion.SchemaVersion"/> before it starts serving MCP/web reads
    /// (<see cref="StorageVersion"/>: "a store at this version is fully migrated"), so the compiled constant IS
    /// the connected store's version for this surface; no extra round trip earns its keep here.</summary>
    private const int QueryStoreTopTableMinSchemaVersion = 145;

    /// <summary>
    /// The first half of the grid's tier choice (#3953), shared so the Query Store History read (#5234) follows the grid
    /// and cannot drift from it: the store must be at schema version 145 or later, and the window at least
    /// <see cref="QueryStoreTopMinWindow"/>. The second half is the gate, <see cref="QueryStoreIntervalWide.ResolveReadAsync"/>.
    /// </summary>
    internal static bool QueryStoreTopMayReadTable(DateTime startUtc, DateTime endUtc) =>
        StorageVersion.SchemaVersion >= QueryStoreTopTableMinSchemaVersion && endUtc - startUtc >= QueryStoreTopMinWindow;

    /// <summary>
    /// The first half of the tier choice of <c>get_query_store_top</c> and its window probe (#8570): for every database it is
    /// <see cref="QueryStoreTopMayReadTable"/>, and for a read that names its databases it is the schema version alone, at any
    /// window length (<see cref="QueryStoreTopTableMinWindow"/>). The interval table holds one row per interval and its key leads
    /// with the server and the database, so a named read finds its rows there directly, where raw reads every snapshot the
    /// window's batches hold for the server. An exclusion list counts as every database (<see cref="DatabaseFilter.IsAll"/>): it
    /// leaves nearly the whole server in the read, and over a short window of the whole server raw reads fewer buffers.
    /// </summary>
    internal static bool QueryStoreTopMayReadTableFor(DateTime startUtc, DateTime endUtc, DatabaseFilter databases) =>
        databases.IsAll ? QueryStoreTopMayReadTable(startUtc, endUtc) : StorageVersion.SchemaVersion >= QueryStoreTopTableMinSchemaVersion;

    /// <summary>The shortest window the gate lets <see cref="QueryStoreTopMayReadTableFor"/>'s reads take from the interval
    /// table: <see cref="QueryStoreTopMinWindow"/> for every database, none for a read that names its databases.</summary>
    internal static TimeSpan QueryStoreTopTableMinWindow(DatabaseFilter databases) =>
        databases.IsAll ? QueryStoreTopMinWindow : TimeSpan.Zero;

    public static Task<List<QueryStoreRow>> GetQueryStoreTopAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        CancellationToken cancellationToken = default) =>
        GetQueryStoreTopAsync(postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), executionType: null, moduleName: null, cancellationToken);

    /// <summary>#5245: the unfiltered-by-outcome top rows over a SET of databases. The tools tell a measured zero from
    /// missing data with <see cref="QueryStoreWindowHasRowsAsync"/>, which answers whether this read returns a row at an
    /// unlimited candidate limit.</summary>
    public static Task<List<QueryStoreRow>> GetQueryStoreTopAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        CancellationToken cancellationToken = default) =>
        GetQueryStoreTopAsync(postgres, serverId, startUtc, endUtc, top, databases, executionType: null, moduleName: null, cancellationToken);

    /// <summary>The rows, and the table read's plan when the interval table served them.</summary>
    /// <param name="Rows">The top rows.</param>
    /// <param name="Table">The read's <see cref="QueryStoreIntervalWide.WideReadPlan"/> when the interval table
    /// served; null when the raw tier did.</param>
    /// <param name="DailyDaysUsed">How many whole UTC days came from the daily summary
    /// (<c>collect.query_store_top_daily</c>); 0 when the whole window was read from the wide table or raw.</param>
    /// <param name="DailySpan">The days <c>[Start, EndExclusive)</c> read from the summary; null when
    /// <see cref="DailyDaysUsed"/> is 0.</param>
    /// <param name="ClockAhead">#10959: how far the server's clock runs ahead of the store's when that sent the read to the split statement
    /// instead of the interval-start-hour summary; null otherwise.</param>
    public readonly record struct QueryStoreTopRead(
        List<QueryStoreRow> Rows,
        QueryStoreIntervalWide.WideReadPlan? Table,
        int DailyDaysUsed = 0,
        (DateOnly Start, DateOnly EndExclusive)? DailySpan = null,
        TimeSpan? ClockAhead = null);

    /// <summary>
    /// #3953: reads <c>query_store_interval_wide</c> when the gate (<see cref="QueryStoreIntervalWide.ResolveReadAsync"/>)
    /// says its coverage holds the window; any fault or a "no" reads <see cref="QueryStoreTopSql"/>. The gate is asked with
    /// no literal end, whatever <c>as_of</c> resolved <paramref name="endUtc"/> to: raw places the window by the interval's
    /// start and reads every snapshot up to the collection ceiling, so for an end before <c>applied_through</c> raw and the
    /// table give the same newest snapshot of each interval. A read that names its databases has no minimum window
    /// (<see cref="QueryStoreTopMayReadTableFor"/>).
    /// </summary>
    public static Task<List<QueryStoreRow>> GetQueryStoreTopAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        string? executionType, string? moduleName, CancellationToken cancellationToken = default) =>
        GetQueryStoreTopAsync(postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), executionType, moduleName, cancellationToken);

    /// <summary>#5245: <see cref="GetQueryStoreTopAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,string,string,CancellationToken)"/>
    /// over a SET of databases.</summary>
    public static async Task<List<QueryStoreRow>> GetQueryStoreTopAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        string? executionType, string? moduleName, CancellationToken cancellationToken = default) =>
        (await GetQueryStoreTopWithReachAsync(postgres, serverId, startUtc, endUtc, top, databases, executionType, moduleName, cancellationToken)).Rows;

    /// <summary>
    /// <see cref="GetQueryStoreTopAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,string,string,CancellationToken)"/>
    /// plus which tier served it: when the interval table did, <see cref="QueryStoreTopRead.Table"/> carries the
    /// bound it read from so the caller can say how far back the answer reaches.
    /// </summary>
    public static Task<QueryStoreTopRead> GetQueryStoreTopWithReachAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, string? databaseName,
        string? executionType, string? moduleName, CancellationToken cancellationToken = default) =>
        GetQueryStoreTopWithReachAsync(postgres, serverId, startUtc, endUtc, top, DatabaseFilter.One(databaseName), executionType, moduleName, cancellationToken);

    /// <summary>
    /// #5245: <see cref="GetQueryStoreTopWithReachAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,string,string,CancellationToken)"/>
    /// over a SET of databases. The list predicate is in the raw statement, the interval-table statement and the daily
    /// statement, and each runs again under <see cref="TopFill"/>'s refill rounds, so no round reads an unchosen database.
    /// </summary>
    #pragma warning disable CA1068 // #5984: tag trails the token on purpose; putting it before would shift every positional caller
    public static async Task<QueryStoreTopRead> GetQueryStoreTopWithReachAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        string? executionType, string? moduleName, CancellationToken cancellationToken = default, QueryTagFilter? tags = null)
    {
    #pragma warning restore CA1068
        /* Review D4R H1: the window check first, before the gate's own round trips even open: a read over every database
           under QueryStoreTopMinWindow can only land on raw (UseTable's clause 5), so it skips the second connection, the
           transaction, ReadSourceInputsSql and PlainTableFloorSql. A read that names its databases has no minimum window
           (QueryStoreTopMayReadTableFor), so it always asks the gate. */
        if (QueryStoreTopMayReadTableFor(startUtc, endUtc, databases))
        {
            var table = await TryGetQueryStoreTopFromTableAsync(
                postgres, serverId, startUtc, endUtc, top, databases, executionType, moduleName, tags, cancellationToken);
            if (table is var (tableRows, tablePlan, dailyDays, dailySpan, tableSource, clockAhead))
            {
                /* #9310: the statement that answered, so a slow read names its SQL (the hourly-edges and the whole-window
                   statements both open WITH parts AS). */
                ReadScope.NoteSource(tableSource.Source, tableSource.Reason);
                ReadScope.NoteRows(tableRows.Count);
                return new QueryStoreTopRead(tableRows, tablePlan, dailyDays, dailySpan, clockAhead);
            }
        }

        /* #5313: the WAITFOR trim can leave the page short, so the candidate limit ($8) runs past top (page_ord is
           column 17, candidate_count 18). #5815: one run at TopFill's final limit, not up to three rounds that each
           re-read the window; the tail looks up text only until the page is full, so the answer and the lookups
           are the rounds' own (TopFill.FinalCandidates). */
        List<QueryStoreRow> rows;
        TimeSpan? rawClockAhead;
        /* #7736: the monitor's own statements leave ranked before its candidate limit once the key backfill has run, so the gate and
           the read are one snapshot: one read-only REPEATABLE READ transaction, as the interval-table read below runs in. */
        await using (var connection = await postgres.OpenConnectionAsync(cancellationToken))
        await using (var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken))
        {
            await using (var readOnly = new NpgsqlCommand(SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            /* #10959: a server whose clock runs more than an hour ahead of the store's writes rows collected before their interval started,
               under this read's collection-time floor. The floor moves down by the measured skew, in this transaction, and the answer says so.
               A server with no skew pays the one probe and reads the statement as it was. */
            rawClockAhead = await QueryStoreClockAhead.ApplyAsync(
                connection, transaction, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken);

            var rawSql = await WithSelfKeysBeforeCandidateLimitAsync(connection, transaction, QueryTagReadJoin.Apply(QueryStoreTopSql, serverId, tags), cancellationToken);
            await using var command = new NpgsqlCommand(rawSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds };
            AddWindow(command, serverId, startUtc, endUtc);
            AddInt(command, top);
            AddDatabases(command, databases);
            AddNullableText(command, executionType);
            AddNullableText(command, moduleName);
            AddInt(command, TopFill.FinalCandidates(top));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            (rows, _) = await TopFill.ReadPageAsync(reader, QueryStorePageOrdinal, ReadQueryStoreTopRow, cancellationToken);
        }

        ReadScope.NoteSource(ReadScope.SourceRaw);
        ReadScope.NoteRows(rows.Count);
        return new QueryStoreTopRead(rows, null, ClockAhead: rawClockAhead);
    }

    /// <summary>#7736: <paramref name="sql"/> with the self-statement test on the key table in <c>ranked</c>, ahead of its candidate limit,
    /// once its backfill has run (<see cref="QueryStoreSelfKeys.ReadyAsync"/>, read in this read's snapshot), else as it is: the
    /// tail's text test still removes the monitor's own statements from a store the backfill has not reached.</summary>
    private static async Task<string> WithSelfKeysBeforeCandidateLimitAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, CancellationToken cancellationToken) =>
        await QueryStoreSelfKeys.ReadyAsync(connection, transaction, McpCommandDeadlines.ReadSeconds, cancellationToken)
            ? QueryStoreSelfStatement.WithRankedKeyTest(sql)
            : sql;

    /// <summary>The transaction's own read-only statement (#3953). Named, not inline, so this store-only
    /// construction keeps the receiver shape <c>McpReadCommandTimeoutTests</c>' census recognizes: a
    /// two-argument <c>NpgsqlCommand(sqlIdentifier, connection)</c> with <c>Transaction</c> set through the
    /// object initializer rather than threaded positionally. A three-argument
    /// <c>NpgsqlCommand(sql, connection, transaction)</c> is also the shape the HypoPG experiment's
    /// monitored-TARGET command uses, so the census deliberately does not auto-accept it here.</summary>
    internal const string SetTransactionReadOnlySql = "SET TRANSACTION READ ONLY";

    /// <summary>Test-only fault injection: when set, <see cref="TryGetQueryStoreTopFromTableAsync"/>, the gated probe's table tier
    /// (<see cref="TryQueryStoreWindowHasRowsFromTableAsync"/>) and the aborts reader's table read (<c>DarlingQueryStoreAbortsReader</c>) throw
    /// the returned exception right after the gate chose the interval table. <see cref="QueryStoreWindowHasRowsOnTierAsync"/> runs no gate and
    /// does not read it. Never set by product code.</summary>
    internal static readonly System.Threading.AsyncLocal<Func<Exception>?> TestOnlyTableReadFault = new();

    /// <summary>Test seam (#10929): the clock the interval-start-hour read compares the current hour against, so a live test can read a window
    /// that reaches "now" (the open last wide run) over seeded rows in the past. Null reads <see cref="DateTime.UtcNow"/>. Never set by product code.</summary>
    internal static readonly System.Threading.AsyncLocal<Func<DateTime>?> TestOnlyStartHoursNow = new();

    /// <summary>
    /// #3953's gate and table read for the MCP/web top-queries surface, on ONE connection in ONE read-only
    /// REPEATABLE READ transaction (M1, ruling issuecomment-5836972848), mirroring the viewer's
    /// <c>TryGetQueryStoreTopQueriesFromTableAsync</c> so the gate's decision and the read it authorizes see the
    /// same snapshot. Returns null (never an empty list) when the gate says raw, so the caller can tell "read
    /// raw instead" from "the table legitimately has nothing" — an empty list from the table IS a valid answer.
    /// Any fault opening the connection, starting the transaction, running the gate, or reading the table also
    /// returns null (except cancellation, which propagates): the gate already does this for its own statements,
    /// and the table read must fail the same way rather than surface to the caller as an error.
    /// </summary>
    private static async Task<(List<QueryStoreRow> Rows, QueryStoreIntervalWide.WideReadPlan Plan, int DailyDays, (DateOnly Start, DateOnly EndExclusive)? DailySpan, (string Source, string Reason) Statement, TimeSpan? ClockAhead)?> TryGetQueryStoreTopFromTableAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int top, DatabaseFilter databases,
        string? executionType, string? moduleName, QueryTagFilter? tags, CancellationToken cancellationToken)
    {
        var gateDecided = false;
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);

            await using (var readOnly = new NpgsqlCommand(SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            /* No literal end (UseTable's clause 4 is skipped): this read places its window by the interval's start and reads
               every snapshot up to the collection ceiling, so for an end before applied_through it already shows each
               interval's newest snapshot, the row the table holds. */
            var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, serverId, startUtc, endUtc, literalWindowEnd: null, QueryStoreTopTableMinWindow(databases),
                McpCommandDeadlines.ReadSeconds, ReadScope.Current?.Logger, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken, inTransaction: true);
            if (!plan.UseTable)
            {
                if (plan.DecisionFailed)
                {
                    ReadScope.Note(ReadFallback.GateFailed);
                }

                return null;
            }

            gateDecided = true;
            if (TestOnlyTableReadFault.Value is { } injectFault)
            {
                throw injectFault();
            }

            /* The longest run of built whole days inside [ReadStart, end), read in this same snapshot. With no built day
               the interval-table statement reads the whole window. */
            var (dailySpan, validHours) = await ReadQueryStoreTopDailyBuiltAsync(connection, transaction, serverId, plan.ReadStart, endUtc, withHours: true, cancellationToken);

            /* #9280: the whole hours of the two edges that the ledger says the hourly table holds exactly are read from it, the rest from the
               wide table. No valid hour leaves the daily statement as it is. */
            var hourly = dailySpan is var (hourlyStart, hourlyEnd)
                ? QueryStoreTopHourlyEdges.Segment(plan.ReadStart, endUtc, hourlyStart, hourlyEnd, validHours)
                : null;
            if (hourly is { UsesSummary: false })
            {
                hourly = null;
            }

            /* #9276: the window as two arms, each with the floor that holds for its rows, once the partial index for the NULL-start
               arm is built. The daily read is placed by collection_time and keeps its statement. */
            var splitBuilt = dailySpan is null && await QueryStoreBackgroundIndexes.IsBuiltAsync(
                connection, transaction, QueryStoreBackgroundIndexes.WideNullStartFirstExec, McpCommandDeadlines.ReadSeconds, cancellationToken);

            /* #5882: the first_execution_time floor of both reads reaches PurgeEdgeMargin (26 hours) before the window,
               because an interval may span a day. When the server's own intervals are shorter, the floor shrinks to what
               they need (three hours at 60-minute intervals), so the day before the window is no longer read whole. The
               planner is left alone: a narrower range may flip it to a plain scan of first_execution_time_idx, and that is
               a separate change if the field shows it (slow, never wrong). The resolve is one extra round trip per
               table-served read, including the ones it cannot narrow. #10929: resolved before the statement is chosen, with
               the longest span from the same statement, because the interval-start-hour read takes its collection hours from
               the margin and bounds its leading edge by the span. */
            var (edgeMargin, longestSpan) = await QueryStoreIntervalWide.ResolveEdgeMarginAndLongestSpanAsync(
                connection, serverId, plan.ReadStart, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);

            /* #10929: a window with no whole built day reads its whole interval-start hours from the hourly summary, for each collection hour the
               ledger says holds them exactly, and the rest from the wide table. With no such hour the split statement is read as it is. */
            var startHours = splitBuilt ? await ReadQueryStoreTopStartHoursAsync(connection, transaction, serverId, plan.ReadStart, endUtc, edgeMargin, longestSpan, cancellationToken) : null;

            /* #10959: a server whose clock runs more than an hour ahead of the store's writes rows the summary route's collection hours do not
               reach, so its part of the window is read by the split statement, which has no collection-hour bound. */
            TimeSpan? clockAhead = null;
            if (startHours is not null)
            {
                clockAhead = await QueryStoreClockAhead.ReadAsync(connection, transaction, serverId, edgeMargin, McpCommandDeadlines.ReadSeconds, cancellationToken);
                if (clockAhead is not null)
                {
                    startHours = null;
                }
            }

            var topSql = hourly is not null ? QueryStoreTopHourlyEdges.BuildSql(hourly)
                : dailySpan is not null ? QueryStoreTopDailyTableSql
                : startHours is not null ? QueryStoreTopStartHours.BuildSql(startHours)
                : splitBuilt ? QueryStoreTopTableSplitSql : QueryStoreTopTableSql;

            /* #10102: the days of the summary as one range arm per whole day, so the daily table is read by a bitmap heap scan in page order. */
            if (dailySpan is var (armStart, armEnd))
            {
                topSql = WithDayArms(topSql, armEnd.DayNumber - armStart.DayNumber);
            }

            if (edgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin)
            {
                topSql = QueryStoreIntervalWide.WithEdgeMargin(topSql, QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin));
            }

            /* #5984: the query tag filter, ahead of the ranking and the cap. */
            topSql = QueryTagReadJoin.Apply(topSql, serverId, tags);

            /* #7736: the monitor's own statements leave ranked before its candidate limit, once the key backfill has run. */
            topSql = await WithSelfKeysBeforeCandidateLimitAsync(connection, transaction, topSql, cancellationToken);

            /* #10416: with a module, the arms of the daily and the hourly edge forms are read once, into the module's rows, not once per rank step.
               Last, so it sees the statement every other edit has finished. A call without a module keeps its statement. */
            if (moduleName is not null)
            {
                topSql = QueryStoreTopModuleParts.Apply(topSql);
            }

            /* #5313: the same candidate limit as the raw read, bound LAST ($8 on the interval table read, $10 on the
               daily read, after its two dates). #5815: one run at TopFill's final limit; each fill round used to
               re-read the server's whole window from the wide table. */
            List<QueryStoreRow> rows;
            await using (var command = new NpgsqlCommand(topSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
            {
                AddInt(command, serverId);
                AddTimestamp(command, plan.ReadStart);
                AddTimestamp(command, endUtc);
                AddInt(command, top);
                AddDatabases(command, databases);
                AddNullableText(command, executionType);
                AddNullableText(command, moduleName);
                if (dailySpan is var (spanStart, spanEnd))
                {
                    command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = spanStart, NpgsqlDbType = NpgsqlDbType.Date });
                    command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = spanEnd, NpgsqlDbType = NpgsqlDbType.Date });
                }
                else if (startHours is not null)
                {
                    AddTimestamp(command, startHours.S);
                    AddTimestamp(command, startHours.E);
                }

                AddInt(command, TopFill.FinalCandidates(top));
                if (startHours is not null)
                {
                    command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = QueryStoreTopStartHours.HourValues(startHours) });
                    foreach (var bound in QueryStoreTopStartHours.RangeValues(startHours))
                    {
                        AddTimestamp(command, bound);
                    }
                }

                if (hourly is not null)
                {
                    command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = QueryStoreTopHourlyEdges.HourValues(hourly) });
                    foreach (var bound in QueryStoreTopHourlyEdges.RangeValues(hourly))
                    {
                        AddTimestamp(command, bound);
                    }
                }

                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                (rows, _) = await TopFill.ReadPageAsync(reader, QueryStorePageOrdinal, ReadQueryStoreTopRow, cancellationToken);
            }

            var spanDays = dailySpan is var (ds, de) ? de.DayNumber - ds.DayNumber : 0;
            var statement = hourly is not null
                ? (ReadScope.SourceHourlyEdges, $"{hourly.SummaryHours.Count} summary hours, {spanDays} days")
                : dailySpan is not null ? (ReadScope.SourceIntervalTable, $"daily table, {spanDays} days")
                : startHours is not null ? (ReadScope.SourceHourlySummary, QueryStoreTopStartHours.Reason(startHours))
                : splitBuilt ? (ReadScope.SourceIntervalTable, "split arms")
                : (ReadScope.SourceIntervalTable, "whole window");
            return (rows, plan, spanDays, dailySpan, statement, clockAhead);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ReadScope.NoteFallback(gateDecided ? ReadFallback.FallbackRaw : ReadFallback.GateFailed, "#3953 MCP top-queries table read", ex);
            return null;
        }
    }

    /// <summary>
    /// #10929: the interval-start-hour plan for a window with no built whole day, or null when the window holds no whole hour or none of the
    /// collection hours it needs is valid (<see cref="QueryStoreTopStartHours.ValidHoursSql"/>), so the caller reads the split statement. "Now" is
    /// the service's clock: it only decides whether the needed hours reach the current one, which leaves the last wide run open, so a skew reads
    /// more wide hours and never fewer. Read in the caller's snapshot.
    /// </summary>
    private static async Task<QueryStoreTopStartHours.Plan?> ReadQueryStoreTopStartHoursAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime readStart, DateTime endUtc, TimeSpan edgeMargin,
        TimeSpan longestSpan, CancellationToken cancellationToken)
    {
        var now = TestOnlyStartHoursNow.Value?.Invoke() ?? DateTime.UtcNow;
        if (QueryStoreTopStartHours.Needed(readStart, endUtc, now, edgeMargin) is not var (_, _, neededStart, neededEnd, _))
        {
            return null;
        }

        var valid = new List<DateTime>();
        await using (var command = new NpgsqlCommand(QueryStoreTopStartHours.ValidHoursSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
        {
            AddInt(command, serverId);
            AddTimestamp(command, neededStart);
            AddTimestamp(command, neededEnd);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                valid.Add(reader.GetDateTime(0));
            }
        }

        var startPlan = QueryStoreTopStartHours.Segment(readStart, endUtc, now, edgeMargin, longestSpan, valid);
        return startPlan is { UsesSummary: true } ? startPlan : null;
    }

    /// <summary>The longest run of built whole days inside <c>[readStart, endUtc)</c> (<see cref="QueryStoreTopBuiltDaysSql"/>,
    /// <see cref="LongestBuiltRun"/>), read in the caller's snapshot. Null when the window holds no whole day or none of its
    /// days is built. The top read and <see cref="QueryStoreWindowHasRowsAsync"/> both take their daily span from here, so
    /// they choose the same tier.</summary>
    private static async Task<(DateOnly Start, DateOnly EndExclusive)?> ReadQueryStoreTopDailySpanAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime readStart, DateTime endUtc, CancellationToken cancellationToken) =>
        (await ReadQueryStoreTopDailyBuiltAsync(connection, transaction, serverId, readStart, endUtc, withHours: false, cancellationToken)).Span;

    /// <summary>
    /// <see cref="QueryStoreTopBuiltDaysSql"/> and, in the same statement and round trip, the whole hours of <c>[ceil(readStart), floor(endUtc))</c>
    /// the hourly table holds exactly (#9280): an hour the builder has done whose pair for server $1 has a <c>top_built_seq</c> level with its
    /// <c>late_seq</c>. A pair that does not exist is valid with no rows, as in <see cref="QueryTagRollupHashRoute"/>: any later write
    /// would have created it, stale. At most the retained hours, a few hundred small rows. Read in the caller's snapshot, so a late write
    /// committed before it has its <c>late_seq</c> bump committed with it and that hour reads raw.
    /// </summary>
    private const string QueryStoreTopBuiltDaysAndHoursSql = """
        SELECT 0 AS kind, w.day::timestamp AS t
        FROM (
        """ + QueryStoreTopBuiltDaysSql + """

        ) AS w
        UNION ALL
        SELECT 1 AS kind, h.hour AS t
        FROM collect.query_store_compose_stamp_hours AS h
        WHERE h.hour >= $4::timestamp
        AND   h.hour < $5::timestamp
        AND   NOT EXISTS
              (
                  SELECT 1
                  FROM collect.query_store_compose_stamp_built AS b
                  WHERE b.server_id = $1
                  AND   b.hour = h.hour
                  AND   b.top_built_seq IS DISTINCT FROM b.late_seq
              )
        ORDER BY 1, 2
        """;

    private static async Task<((DateOnly Start, DateOnly EndExclusive)? Span, List<DateTime> ValidHours)> ReadQueryStoreTopDailyBuiltAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime readStart, DateTime endUtc, bool withHours, CancellationToken cancellationToken)
    {
        var validHours = new List<DateTime>();
        var (firstDay, endDay) = WholeDays(readStart, endUtc);
        if (firstDay >= endDay)
        {
            return (null, validHours);
        }

        var builtDays = new List<DateOnly>();
        var builtSql = withHours ? QueryStoreTopBuiltDaysAndHoursSql : QueryStoreTopBuiltDaysSql;
        await using (var built = new NpgsqlCommand(builtSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
        {
            AddInt(built, serverId);
            built.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = firstDay, NpgsqlDbType = NpgsqlDbType.Date });
            built.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = endDay, NpgsqlDbType = NpgsqlDbType.Date });
            if (withHours)
            {
                AddTimestamp(built, QueryStoreTopHourlyEdges.CeilHour(readStart));
                AddTimestamp(built, QueryStoreTopHourlyEdges.FloorHour(endUtc));
            }

            await using var builtReader = await built.ExecuteReaderAsync(cancellationToken);
            while (await builtReader.ReadAsync(cancellationToken))
            {
                if (!withHours)
                {
                    builtDays.Add(DateOnly.FromDateTime(builtReader.GetDateTime(0)));
                }
                else if (builtReader.GetInt32(0) == 0)
                {
                    builtDays.Add(DateOnly.FromDateTime(builtReader.GetDateTime(1)));
                }
                else
                {
                    validHours.Add(builtReader.GetDateTime(1));
                }
            }
        }

        return (LongestBuiltRun(builtDays), validHours);
    }

    /// <summary>How many of the window's rows <see cref="QueryStoreWindowProbeSql"/> tests one by one before it tests the
    /// window's distinct statements. A window with ordinary activity answers from these rows without reading the rest, and a
    /// window that holds fewer rows than this is answered by them alone.</summary>
    internal const int QueryStoreWindowProbeSampleRows = 64;

    /// <summary>
    /// The raw tier's rows for <see cref="QueryStoreWindowHasRowsAsync"/>: <see cref="QueryStoreTopRawWindowSql"/>, the
    /// predicates of <see cref="QueryStoreTopRawPrefix"/>, as the statement key (database, query id) of each row. No interval
    /// dedupe: a re-collected interval has a newest row exactly when it has any row. The parameters are the top read's:
    /// $1 server_id, $2/$3 window (naive UTC), $4 the sample size, $5 databases (NULL = all).
    /// </summary>
    internal const string QueryStoreWindowProbeRawRowsSql = $$"""
        SELECT database_name, query_id
        FROM query_store_stats
        WHERE server_id = $1
        {{QueryStoreTopRawWindowSql}}
        """;

    /// <summary>
    /// The interval-table tier's rows for <see cref="QueryStoreWindowHasRowsAsync"/>: <see cref="QueryStoreTopTableWindowSql"/>,
    /// the predicates of <see cref="QueryStoreTopTablePrefix"/>. $1 server_id, $2 the gate's <c>ReadStart</c>, $3 window end,
    /// $4 the sample size, $5 databases. The <c>first_execution_time</c> floor carries
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>, which <see cref="QueryStoreIntervalWide.WithEdgeMargin"/>
    /// narrows as it does for the top read.
    /// </summary>
    internal static readonly string QueryStoreWindowProbeTableRowsSql = $$"""
        SELECT database_name, query_id
        FROM query_store_interval_wide
        WHERE server_id = $1
        {{QueryStoreTopTableWindowSql}}
        """;

    /// <summary>
    /// The daily tier's rows for <see cref="QueryStoreWindowHasRowsAsync"/>: the three arms of
    /// <see cref="QueryStoreTopDailyTableSql"/>'s <c>parts</c> (<see cref="QueryStoreTopDailyLeadingEdgeSql"/>,
    /// <see cref="QueryStoreTopDailyTrailingEdgeSql"/> and <see cref="QueryStoreTopDailyDaysSql"/>). $1 server_id, $2 the
    /// gate's <c>ReadStart</c>, $3 window end, $4 the sample size, $5 databases, $6 and $7 unused (the top read's outcome and
    /// module, bound as NULL text), $8 <c>S</c> and $9 <c>E</c> (dates).
    /// </summary>
    internal static readonly string QueryStoreWindowProbeDailyRowsSql = $$"""
        SELECT database_name, query_id
        {{QueryStoreTopDailyLeadingEdgeSql}}
        UNION ALL
        SELECT database_name, query_id
        {{QueryStoreTopDailyTrailingEdgeSql}}
        UNION ALL
        SELECT database_name, query_id
        {{QueryStoreTopDailyDaysSql}}
        """;

    /// <summary>
    /// The showable test of one statement key <c>r</c> (database, query id): <see cref="QueryStoreTopTextLookupSql"/> and
    /// <see cref="QueryStoreTopShowableTextSql"/>, the text lookup and the two text tests of <see cref="QueryStoreTopTail"/>.
    /// <para><c>OFFSET 0</c> keeps the lookup a subquery of its own, run once for each key. Without it the planner copies the
    /// lookup into every test that reads the text and runs it once for each.</para>
    /// </summary>
    private const string QueryStoreWindowProbeTextTestSql = $$"""
        LEFT JOIN LATERAL (
        {{QueryStoreTopTextLookupSql}}
            OFFSET 0
        ) AS t ON TRUE
        {{QueryStoreTopShowableTextSql}}
        """;

    /// <summary>
    /// The statement <see cref="QueryStoreWindowHasRowsAsync"/> runs over one tier's rows (<paramref name="rowsSql"/>, a
    /// SELECT of <c>database_name, query_id</c>): TRUE when any statement of the window is showable. A statement is
    /// showable when it passes <see cref="QueryStoreWindowProbeTextTestSql"/> and, when <paramref name="selfKeysReady"/>,
    /// the key-table test of <see cref="QueryStoreSelfStatement.NotSelfOfKey"/>. The key-table test filters the window's
    /// rows ahead of either text test, so a statement of the monitor's own costs no text lookup.
    /// <para>One CASE, which stops at its first true WHEN, over three steps:</para>
    /// <para>1. <c>sample</c> holds the first <c>$4</c> (<see cref="QueryStoreWindowProbeSampleRows"/>) rows of the window as the scan
    /// produces them (rows of the monitor's own by key left out), and each is tested. A window with ordinary activity
    /// answers TRUE after a few rows.</para>
    /// <para>2. A sample of fewer rows than that holds every such row of the window, so the answer is FALSE with no second
    /// read. An empty window is read once.</para>
    /// <para>3. Otherwise every sampled row is a WAITFOR or a statement of the monitor's own that only its text shows, and
    /// each DISTINCT statement key of the window is tested once: one pass over the window's rows and one text lookup for
    /// each statement, not one for each interval row.</para>
    /// </summary>
    internal static string QueryStoreWindowProbeSql(string rowsSql, bool selfKeysReady)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(rowsSql);
        var rows = "FROM (\n" + rowsSql + "\n) AS r"
            + (selfKeysReady ? "\nWHERE " + QueryStoreSelfStatement.NotSelfOfKey("$1", "r.database_name", "r.query_id") : "");
        string AnyShowable(string keysSql) =>
            "EXISTS (\nSELECT 1\nFROM " + keysSql + " AS r\n" + QueryStoreWindowProbeTextTestSql + "\n)";
        return "WITH sample AS MATERIALIZED (\nSELECT r.database_name, r.query_id\n" + rows + "\nLIMIT $4\n)\n"
            + "SELECT CASE\nWHEN " + AnyShowable("sample") + " THEN TRUE\n"
            + "WHEN (SELECT count(*) FROM sample) < $4 THEN FALSE\n"
            + "ELSE " + AnyShowable("(\nSELECT DISTINCT r.database_name, r.query_id\n" + rows + "\n)") + "\nEND";
    }

    /// <summary>
    /// Whether the window holds any row <c>get_query_store_top</c> can show, with no ranking cut. It answers for the tier the
    /// top read serves the window from: the same tier choice (<see cref="QueryStoreTopMayReadTableFor"/>, then
    /// <see cref="QueryStoreIntervalWide.ResolveReadAsync"/> and the built-days span in one read-only REPEATABLE READ
    /// transaction, raw when the gate says raw or the table path faults), the same window bounds, edge margin and database
    /// list, and the same exclusions (the monitor's own statements by the key table once
    /// <see cref="QueryStoreSelfKeys.ReadyAsync"/> says it is filled and by the marker in the text in every case, and
    /// statements whose text starts with WAITFOR).
    /// <para>It is true exactly when the top read returns a row at an unlimited candidate limit. The top read ranks before it
    /// trims, and keeps <see cref="TopFill.FinalCandidates"/> candidates, so a window whose highest-duration groups are all
    /// WAITFOR or the monitor's own, more of them than candidates, gives the top read an empty page while this answers true:
    /// the window holds other runs. It is never false where the top read returns a row.</para>
    /// <para>It builds no aggregate and no ranking (<see cref="QueryStoreWindowProbeSql"/>), which is why a caller that only
    /// needs "does the window hold anything" asks here and not for a top-1 page. No execution-outcome, module or tag filter.</para>
    /// </summary>
    public static async Task<bool> QueryStoreWindowHasRowsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases,
        CancellationToken cancellationToken = default)
    {
        if (QueryStoreTopMayReadTableFor(startUtc, endUtc, databases)
            && await TryQueryStoreWindowHasRowsFromTableAsync(postgres, serverId, startUtc, endUtc, databases, cancellationToken) is { } fromTable)
        {
            ReadScope.NoteSource(ReadScope.SourceIntervalTable);
            return fromTable;
        }

        return await QueryStoreWindowHasRowsFromRawAsync(postgres, serverId, startUtc, endUtc, databases, cancellationToken);
    }

    /// <summary>
    /// #10565: <see cref="QueryStoreWindowHasRowsAsync"/> over the tier a caller's own read already served, with no gate of its own:
    /// raw when <paramref name="servedTable"/> is null, else the interval table alone from that plan's <c>ReadStart</c> with the
    /// window's edge margin (the bounds of a table read that counts interval rows and never the daily summary). A fresh gate can
    /// choose another tier than the read did (a pending batch cleared by its replay between the two), and then answers for rows the
    /// read never counted. A fault surfaces to the caller: falling back to raw would be that other tier.
    /// </summary>
    public static async Task<bool> QueryStoreWindowHasRowsOnTierAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases,
        QueryStoreIntervalWide.WideReadPlan? servedTable, CancellationToken cancellationToken = default)
    {
        if (servedTable is not { } plan)
        {
            return await QueryStoreWindowHasRowsFromRawAsync(postgres, serverId, startUtc, endUtc, databases, cancellationToken);
        }

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        await using (var readOnly = new NpgsqlCommand(SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
        {
            await readOnly.ExecuteNonQueryAsync(cancellationToken);
        }

        var rowsSql = QueryStoreWindowProbeTableRowsSql;
        var edgeMargin = await QueryStoreIntervalWide.ResolveEdgeMarginAsync(
            connection, serverId, plan.ReadStart, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
        if (edgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin)
        {
            rowsSql = QueryStoreIntervalWide.WithEdgeMargin(rowsSql, QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin));
        }

        var selfKeysReady = await QueryStoreSelfKeys.ReadyAsync(connection, transaction, McpCommandDeadlines.ReadSeconds, cancellationToken);
        var probeSql = QueryStoreWindowProbeSql(rowsSql, selfKeysReady);
        await using var command = new NpgsqlCommand(probeSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds };
        AddInt(command, serverId);
        AddTimestamp(command, plan.ReadStart);
        AddTimestamp(command, endUtc);
        AddInt(command, QueryStoreWindowProbeSampleRows);
        AddDatabases(command, databases);
        var any = await command.ExecuteScalarAsync(cancellationToken) is true;
        ReadScope.NoteSource(ReadScope.SourceIntervalTable);
        return any;
    }

    /// <summary>The raw tier of <see cref="QueryStoreWindowHasRowsAsync"/>, in one read-only REPEATABLE READ transaction.</summary>
    private static async Task<bool> QueryStoreWindowHasRowsFromRawAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        await using (var readOnly = new NpgsqlCommand(SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
        {
            await readOnly.ExecuteNonQueryAsync(cancellationToken);
        }

        /* #10959: the existence probe reads the rows the raw top read ranks, so it moves the same floor by the same skew. */
        await QueryStoreClockAhead.ApplyAsync(
            connection, transaction, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken);

        var selfKeysReady = await QueryStoreSelfKeys.ReadyAsync(connection, transaction, McpCommandDeadlines.ReadSeconds, cancellationToken);
        var probeSql = QueryStoreWindowProbeSql(QueryStoreWindowProbeRawRowsSql, selfKeysReady);
        await using var command = new NpgsqlCommand(probeSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds };
        AddWindow(command, serverId, startUtc, endUtc);
        AddInt(command, QueryStoreWindowProbeSampleRows);
        AddDatabases(command, databases);
        var any = await command.ExecuteScalarAsync(cancellationToken) is true;
        ReadScope.NoteSource(ReadScope.SourceRaw);
        return any;
    }

    /// <summary>
    /// <see cref="QueryStoreWindowHasRowsAsync"/>'s gate and table tiers, the steps of
    /// <see cref="TryGetQueryStoreTopFromTableAsync"/> in its order on one connection in one read-only REPEATABLE READ
    /// transaction: the gate, the built-days span, the edge margin, the self-key readiness, then the probe over the interval
    /// table alone or over the daily summary with the interval table's edges. Null when the gate says raw or anything but a
    /// cancellation faults, so the caller reads raw, as the top read does.
    /// </summary>
    private static async Task<bool?> TryQueryStoreWindowHasRowsFromTableAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases, CancellationToken cancellationToken)
    {
        var gateDecided = false;
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);

            await using (var readOnly = new NpgsqlCommand(SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            /* No literal end (UseTable's clause 4 is skipped): this read places its window by the interval's start and reads
               every snapshot up to the collection ceiling, so for an end before applied_through it already shows each
               interval's newest snapshot, the row the table holds. */
            var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, serverId, startUtc, endUtc, literalWindowEnd: null, QueryStoreTopTableMinWindow(databases),
                McpCommandDeadlines.ReadSeconds, ReadScope.Current?.Logger, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken, inTransaction: true);
            if (!plan.UseTable)
            {
                if (plan.DecisionFailed)
                {
                    ReadScope.Note(ReadFallback.GateFailed);
                }

                return null;
            }

            gateDecided = true;
            if (TestOnlyTableReadFault.Value is { } injectFault)
            {
                throw injectFault();
            }

            var dailySpan = await ReadQueryStoreTopDailySpanAsync(connection, transaction, serverId, plan.ReadStart, endUtc, cancellationToken);
            var rowsSql = dailySpan is null ? QueryStoreWindowProbeTableRowsSql : QueryStoreWindowProbeDailyRowsSql;

            var edgeMargin = await QueryStoreIntervalWide.ResolveEdgeMarginAsync(
                connection, serverId, plan.ReadStart, endUtc, McpCommandDeadlines.ReadSeconds, cancellationToken);
            if (edgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin)
            {
                rowsSql = QueryStoreIntervalWide.WithEdgeMargin(rowsSql, QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin));
            }

            var selfKeysReady = await QueryStoreSelfKeys.ReadyAsync(connection, transaction, McpCommandDeadlines.ReadSeconds, cancellationToken);
            var probeSql = QueryStoreWindowProbeSql(rowsSql, selfKeysReady);
            await using var command = new NpgsqlCommand(probeSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds };
            AddInt(command, serverId);
            AddTimestamp(command, plan.ReadStart);
            AddTimestamp(command, endUtc);
            AddInt(command, QueryStoreWindowProbeSampleRows);
            AddDatabases(command, databases);
            if (dailySpan is var (spanStart, spanEnd))
            {
                AddNullableText(command, null);
                AddNullableText(command, null);
                command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = spanStart, NpgsqlDbType = NpgsqlDbType.Date });
                command.Parameters.Add(new NpgsqlParameter<DateOnly> { TypedValue = spanEnd, NpgsqlDbType = NpgsqlDbType.Date });
            }

            return await command.ExecuteScalarAsync(cancellationToken) is true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ReadScope.NoteFallback(gateDecided ? ReadFallback.FallbackRaw : ReadFallback.GateFailed, "#8570 MCP Query Store window probe table read", ex);
            return null;
        }
    }

    /// <summary>The ordinal of <c>page_ord</c>, the column after <c>replica_role</c> (#5313): <c>candidate_count</c>
    /// follows it. <see cref="TopFill.ReadPageAsync{T}"/> reads both.</summary>
    private const int QueryStorePageOrdinal = 17;

    /// <summary>Shared by <see cref="GetQueryStoreTopAsync(NpgsqlDataSource,int,DateTime,DateTime,int,string,string,string,CancellationToken)"/>'s
    /// raw and table paths: both <see cref="QueryStoreTopSql"/> and <see cref="QueryStoreTopTableSql"/> project
    /// the same <see cref="QueryStoreTopSuffix"/> column list, in the same order.</summary>
    private static QueryStoreRow ReadQueryStoreTopRow(System.Data.Common.DbDataReader reader) => new(
        reader.IsDBNull(0) ? "" : reader.GetString(0),
        reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
        reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
        reader.IsDBNull(3) ? "" : reader.GetString(3),
        reader.IsDBNull(4) ? "" : reader.GetString(4),
        reader.IsDBNull(5) ? "" : reader.GetString(5),
        reader.IsDBNull(6) ? null : reader.GetString(6),
        reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
        reader.IsDBNull(8) ? 0 : reader.GetDouble(8),
        reader.IsDBNull(9) ? 0 : reader.GetDouble(9),
        reader.IsDBNull(10) ? 0 : reader.GetDouble(10),
        reader.IsDBNull(11) ? 0 : reader.GetDouble(11),
        reader.IsDBNull(12) ? 0 : reader.GetDouble(12),
        reader.IsDBNull(13) ? 0 : reader.GetDouble(13),
        reader.IsDBNull(14) ? null : reader.GetDateTime(14),
        reader.IsDBNull(15) ? "" : reader.GetString(15),
        reader.IsDBNull(16) ? null : reader.GetString(16));

    /* ─────────────────────────── discovery / health ─────────────────────────── */

    /// <summary>
    /// The names of the OTHER enabled registrations whose <c>machine_identity</c> equals the one on the row aliased <c>s</c> (#6351), as
    /// a text array (empty when none). Worked out when a list is read and never stored, so when an address moves back the flag is gone
    /// with nothing to clear. NULL never matches: <c>=</c> on NULL is not true, so a registration that reported none (or whose row does
    /// not exist yet) has no peers. An agent-scoped notification route on one registration does not cover the other. $-free.
    /// </summary>
    internal const string SameMachineAsColumnSql = """
        COALESCE((SELECT array_agg(COALESCE(NULLIF(m.display_name, ''), m.server_name) ORDER BY m.server_name)
                  FROM servers m
                  WHERE m.machine_identity = s.machine_identity AND m.server_id <> s.server_id
                    AND EXISTS (SELECT 1 FROM config.config_monitored_servers mc WHERE mc.server_id = m.server_id AND mc.is_enabled)), ARRAY[]::text[]) AS same_machine_as
        """;

    /// <summary>
    /// Every configured server plus its newest successful collection instant — the list_servers read. #9087: a server whose collection is
    /// turned off is a row too (<c>is_enabled</c> false), which the tool lists as Disabled; the read used to leave it out without saying so. #8464: only a
    /// <c>SUCCESS</c> row counts (<see cref="CollectionRunSql.SuccessfulCollectorRun"/>). Every attempt writes a row, a
    /// failed one included, so a read over every row moved a dark server's <c>last_collection</c> forward on each failed
    /// attempt, and the freshness-derived status with it. Drives the
    /// freshness-derived status the tool assigns (the headless viewer has no live ping either — see
    /// <c>ServerSummaryItem.ClassifyFreshness</c>). <c>created_date</c> rides on the same registry row for the
    /// retention rule <see cref="ServerListRow"/> describes (#3967). $-free (no parameters, no bare now()) so a
    /// test can pin the dialect ungated.
    ///
    /// <para><b>#6454: the definition is the truth for name and enabled.</b> The registry row (<c>servers</c>) is mirrored
    /// from <c>config.config_monitored_servers</c> only on the service's next reload, and its display name only on the next
    /// connect, so an <c>edit_server</c> or <c>remove_server</c> read stale here for 40 to 60 seconds while
    /// <c>get_collection_state</c> (which reads the definition) was current. The read now takes the display name and the
    /// enabled flag from the definition and lists only a registry row that still has one: the reload's own
    /// <c>DisableOrphanedServersSql</c> rule, applied at once. A server that never connected has no registry row and is
    /// still not listed.</para>
    ///
    /// <para><b>#3976: a per-server LATERAL probe, not a correlated <c>MAX(collection_time)</c>.</b> The two
    /// read the SAME value — the newest collection per server — but a bound cannot make the old shape cheap:
    /// <c>collection_log</c> keeps <c>DarlingRetentionHorizons.CollectionLogRetentionDays</c> days, so any
    /// bound wide enough to keep the answer identical is the retention horizon itself, and every retained
    /// chunk falls inside it (measured: 172.8 ms of cold planning and 9,694 buffers over 19 daily chunks on
    /// DARLING01, several times that at the 60-day production retention). <c>ViewerDataService.ServerFreshnessSql</c>
    /// already carries this exact <c>ORDER BY collection_time DESC LIMIT 1</c> shape for the SAME table
    /// (#3895) and measures 2.5-6.4 ms there — an ordered per-chunk descent that stops at the newest chunk
    /// with a row, which a plan built to prove a MAX over the whole retained history cannot do regardless of
    /// any WHERE clause. No <c>collection_time</c> bound is added; a dark-past-retention server still reads
    /// Offline through <see cref="ServerHealthClassifier.ClassifyFreshness(DateTime?, DateTime?, DateTime, DateTime)"/>
    /// exactly as it did before this fix (<c>DarkPastRetentionReadsOfflineTests</c> pins that rule unchanged)
    /// — this is a plan-shape fix, not a semantic one, and the rows are identical.</para>
    /// </summary>
    public const string ServerListSql = $"""
        SELECT
            s.server_id,
            s.server_name,
            COALESCE(NULLIF(c.name, ''), s.display_name) AS display_name,
            s.sql_major_version,
            latest.collection_time AS last_collection,
            s.engine_kind,
            s.postgres_major_version,
            s.created_date,
            s.sql_engine_edition,
            {SameMachineAsColumnSql},
            COALESCE(c.monthly_cost_usd, 0) AS monthly_cost_usd,
            {ConnectDownSinceSql.Healed} AS connect_down_since,
            s.last_connect_error,
            {CollectionAttemptSql.Attempted} AS attempted,
            c.is_enabled
        FROM servers s
        JOIN config.config_monitored_servers c ON c.server_id = s.server_id
        LEFT JOIN LATERAL
        (
            SELECT cl.collection_time
            FROM v_collection_log cl
            WHERE cl.server_id = s.server_id
            AND   {CollectionRunSql.SuccessfulCollectorRun}
            ORDER BY cl.collection_time DESC
            LIMIT 1
        ) AS latest ON TRUE
        ORDER BY s.server_name
        """;

    public static async Task<List<ServerListRow>> GetServerListAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        var rows = new List<ServerListRow>();
        await using var command = postgres.CreateCommand(ServerListSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ServerListRow(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetDateTime(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetInt32(6),
                reader.IsDBNull(7) ? null : reader.GetDateTime(7),
                reader.IsDBNull(8) ? null : reader.GetInt32(8),
                reader.IsDBNull(9) ? null : reader.GetFieldValue<string[]>(9),
                reader.GetDecimal(10),
                reader.IsDBNull(11) ? null : reader.GetDateTime(11),
                reader.IsDBNull(12) ? null : reader.GetString(12),
                reader.GetBoolean(13),
                reader.GetBoolean(14)));
        }

        return rows;
    }

    /// <summary>
    /// Per-collector 7-day health aggregate — Lite's <c>GetCollectionHealthAsync</c>: one row per
    /// collector with run/success/error counts, the average / maximum / p95 single-run duration, last
    /// success/run/error timestamps, and the permission-denied count for the banding. SKIPPED counts as
    /// a healthy run. $1 server_id, $2 window start (naive UTC — the trailing 7 days).
    ///
    /// <para>32 columns since #5646 (16 at #2460, plus #2472's four fan-out columns, #2804's
    /// abandoned_count, #3010's last_denied_time, #3017's rows_stored/runs_with_rows, #3240's
    /// extension_missing_count, #3754's session_missing_count, #3819's current_status /
    /// last_non_skip_time / last_productive_time, #3885's trailing_zero_row_success_runs, #4748's
    /// latest_run_note and #5646's trailing_success_runs) — every addition APPENDED, never inserted, because both MCP surfaces read
    /// this result set positionally. No longer column-identical to the WPF viewer's own
    /// <c>CollectionHealthSql</c>: the two duration statistics feed the MCP tool's sweep-pressure
    /// arithmetic, which the viewer's health grid does not serve. Lite's DuckDB read carries them at
    /// the SAME ordinals, which is the parity that matters here — both MCP surfaces read positionally.</para>
    ///
    /// <para><b>Keyed lookups, not ranks (#4955).</b> The newest-row columns — last_error, last_note, the four
    /// fan-out columns, current_status, latest_run_note and the trailing zero-row count — used to come from four
    /// <c>ROW_NUMBER()</c> ranks over every run of the window, which sorted the whole seven days to read one row
    /// per collector (about half a second of a cold call over 196,000 rows). They are lookups now: the plain
    /// aggregate finds the instant each one needs, and a LATERAL join reads the winning row of that collector at
    /// that instant through <c>idx_collection_log_watermark (server_id, collector_name, collection_time DESC)</c>.
    /// The columns, their order, their types and their values are the ranks' own, tie-breaks included
    /// (<c>CollectionHealthKeyedLookupParityTests</c> holds each to the pre-change statement). The aggregates
    /// still read the window's raw columns: p95 is an exact <c>PERCENTILE_DISC</c>, which the hourly rollup
    /// cannot give.</para>
    ///
    /// <para><b>p95 from a duration histogram, not an ordered-set aggregate (#5810).</b> A
    /// <c>PERCENTILE_DISC ... WITHIN GROUP</c> in <c>health</c> made the whole aggregate a serial GroupAggregate
    /// that fed every row of the window into a per-collector tuplesort: over a planted week (TimescaleDB, 1-day
    /// chunks, compressed after a day, warm cache) 1.69 s for a 1,030,000-row server, where the same aggregate
    /// without it is a parallel HashAggregate at about 0.5 s. <c>p95</c> below is the same exact value from a narrow
    /// GROUP BY (collector, duration) count, itself a parallel HashAggregate, and a running sum over the much smaller
    /// histogram: 0.85 s on that server (medians of seven alternating runs), about 0.25 s either way on a
    /// 117,000-row one, every column identical (<c>CollectionHealthP95HistogramLiveTests</c>). The floor left is one
    /// scan of the window's rows, which only an hourly rollup removes.</para>
    /// </summary>
    public const string CollectionHealthSql = $"""
        WITH p95 AS
        (
            -- #5810: PERCENTILE_DISC(0.95) over the collector's non-NULL durations, computed from their
            -- histogram. PERCENTILE_DISC returns the value at 1-based sorted position ceil(0.95 * n), which is the
            -- smallest duration whose running count reaches 95% of n; "running * 20 >= timed * 19" is that test
            -- in integers, so no float rounding can move it off the exact answer. A collector with no timed run
            -- has no row here and reads NULL through the LEFT JOIN, as the aggregate did.
            SELECT
                collector_name,
                MIN(duration_ms) FILTER (WHERE running_runs * 20 >= timed_runs * 19) AS p95_duration_ms
            FROM
            (
                SELECT
                    collector_name,
                    duration_ms,
                    SUM(runs) OVER (PARTITION BY collector_name ORDER BY duration_ms) AS running_runs,
                    SUM(runs) OVER (PARTITION BY collector_name) AS timed_runs
                FROM
                (
                    SELECT
                        collector_name,
                        duration_ms,
                        COUNT(*) AS runs
                    FROM v_collection_log
                    WHERE server_id = $1
                    AND   collection_time >= $2
                    AND   {CollectionCycleRow.NotCycleRowSql}
                    AND   duration_ms IS NOT NULL
                    GROUP BY collector_name, duration_ms
                ) histogram
            ) running
            GROUP BY collector_name
        ),
        health AS
        (
            SELECT
                collector_name,
                COUNT(*) AS total_runs,
                -- #2926: SUCCESS excludes an abandonment that predates #2803, so the Success column beside
                -- Abandoned cannot count the same run twice. Post-#2803 rows need no exclusion - ABANDONED
                -- is not SUCCESS - and an ordinary empty run stays counted, which is what the COALESCE in
                -- the shared predicate is for: NULL under this NOT would have dropped it.
                SUM(CASE WHEN status = 'SUCCESS'
                          AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql}
                         THEN 1 ELSE 0 END) AS success_count,
                SUM(CASE WHEN status = 'ERROR' THEN 1 ELSE 0 END) AS error_count,
                AVG(duration_ms) AS avg_duration_ms,
                -- #2460: the mean above describes a collector whose runs all cost about the same, and
                -- says nothing true about one whose runs come in two sizes. query_store on a dense shard
                -- reported a 13,834 ms average over 1,155 runs where 958 of them yielded nothing and cost
                -- ~36 ms, which puts the other 197 at ~80,900 ms EACH — each one on its own larger than
                -- the whole 60,000 ms sweep budget. duration_ms has been written per run since V2;
                -- nothing had ever read it as anything but a mean.
                --
                -- p95 rather than the max for the number a decision is made from: a max is one run, so a
                -- single pathological cycle would make a collector look permanently terrible for the rest
                -- of the window. p95 also scales itself to the sample — over 3,500 runs it discards the
                -- one bad cycle, and over the six runs a daily collector gets in a week it lands on the
                -- max, which is right, because with six samples there is no outlier anyone can afford to
                -- throw away. DISC rather than CONT so the answer is a duration some run actually took
                -- instead of an interpolation between the two modes, which would be a number describing
                -- no run at all — the exact defect this column exists to end. Both engines ignore NULL
                -- duration_ms here, as AVG already does. The same value as Lite's DuckDB read, which still
                -- calls PERCENTILE_DISC; here it comes from the p95 CTE above (#5810).
                MAX(duration_ms) AS max_duration_ms,
                MAX(CASE WHEN status IN ('SUCCESS', 'SKIPPED') THEN collection_time END) AS last_success_time,
                MAX(collection_time) AS last_run_time,
                -- The newest failure OUTRIGHT, text or not — "when did this last fail" means the run, not
                -- the message.
                MAX(CASE WHEN status IN ('ERROR', 'PERMISSIONS', 'EXTENSION_MISSING') THEN collection_time END) AS last_error_time,
                -- #4955: the instant the last_error lookup below starts from — the newest failure that
                -- CARRIED text. It can be older than last_error_time when a later failure was written with
                -- none, and it is the class (a failing status AND a message), not the status alone, so a
                -- SUCCESS row's note at the same instant cannot be the row the lookup lands on.
                MAX(CASE WHEN status IN ('ERROR', 'PERMISSIONS', 'EXTENSION_MISSING')
                          AND error_message IS NOT NULL
                         THEN collection_time END) AS last_failure_text_time,
                SUM(CASE WHEN status = 'PERMISSIONS' THEN 1 ELSE 0 END) AS permission_denied_count,
                SUM(CASE WHEN status = 'YIELDED' THEN 1 ELSE 0 END) AS yield_count,
                -- #4955: the instant the last_note lookup below starts from — the newest SUCCESS run that
                -- CARRIED a note (see last_note).
                MAX(CASE WHEN status = 'SUCCESS' AND error_message IS NOT NULL THEN collection_time END) AS last_note_time,
                COUNT(CASE WHEN status = 'SUCCESS' THEN error_message END) AS note_count,
                -- #1852: the one thing that makes a persistently-empty enumeration interesting — does this
                -- target actually HAVE user databases? Zero items on a server with none is legitimate and
                -- stays quiet; zero items on a server that HAS them is a login that cannot enter any, or a
                -- filter that swallowed everything. database_size_stats rather than database_config for
                -- three reasons: it runs on the scheduled loop (60 min) where database_config is on-load
                -- and can age past this window on a long-running service; it is indexed on
                -- (server_id, collection_time) where database_config has no index at all; and it reads
                -- sys.master_files, so it still sees databases the monitoring login cannot ENTER — exactly
                -- the case being diagnosed. database_id > 4 excludes the system databases, tempdb
                -- included: the size collector takes every ONLINE database, so a bare row check
                -- would be true on every server alive. A NULL database_id is an Azure sibling row
                -- (#2643/#3262): sys.resource_stats carries no id, and it bills only USER databases,
                -- so those rows are inventory too — without the IS NULL arm a master-connected Azure
                -- target with fifty user databases would read as having none.
                --
                -- The inventory window is the health read's OWN ($2) — no second parameter, and an
                -- inventory that aged out says nothing rather than something stale. Uncorrelated, so both
                -- engines evaluate it once per query (a Postgres InitPlan) instead of per row, and it
                -- needs no GROUP BY entry and no join. Feeds display text only, through the shared
                -- formatter; the banding never sees it.
                CASE
                    WHEN EXISTS
                         (
                             SELECT 1
                             FROM v_database_size_stats
                             WHERE server_id = $1
                             AND   collection_time >= $2
                             AND   (database_id > 4 OR database_id IS NULL)
                         )
                    THEN 1
                    ELSE 0
                END AS has_user_databases,
                -- #4955: the window's dearest single ITEM, whose run the fan-out lookup below reads
                -- (#2472). NULL when no run of the collector ever fanned out, which is most of them.
                MAX(slowest_item_ms) AS dearest_item_ms,
                -- #2804: runs the #2673 wall-clock budget abandoned. Appended LAST rather than placed beside
                -- yield_count, which is where it belongs by meaning: both MCP surfaces read this result set
                -- POSITIONALLY and Lite's DuckDB read mirrors these ordinals, so inserting mid-list would
                -- silently re-map every column after it in whichever surface was not edited in the same
                -- breath. An ABANDONED run was previously counted by total_runs and by nothing else, so it
                -- grew the failure-rate denominator while contributing nothing to the numerator.
                --
                -- #2926: keyed on the ROW, not on the status alone. collection_log is append-only, so a
                -- window can still hold cycles written before #2803 gave abandonment its own status:
                -- status = 'SUCCESS' beside rows_collected = 0 and the budget note. Counted by status
                -- alone this read 0 for them, and the collector banded HEALTHY while losing cycles - a
                -- filter correct against current writes and silently wrong against older ones, failing in
                -- the reassuring direction. The pattern is one LIKE because the budget is INTERPOLATED and
                -- the shipped values differ (120 s for procedure_stats/query_stats/plan_correction, 600 s
                -- for query_store), so equality against one rendered sentence matches one collector.
                SUM(CASE WHEN {EnumeratedCollectorDriver.AbandonedRunPredicateSql}
                         THEN 1 ELSE 0 END) AS abandoned_count,
                -- #3010: the newest DENIAL on its own, which is what dates the last_error slot above.
                -- last_error_time cannot stand in for it: that column is a MAX over ERROR and PERMISSIONS
                -- together, so on a collector carrying both it hands a reader an error's instant and lets
                -- them call it a denial. Compared against last_success_time this separates a collector
                -- still being refused from one whose refusals all predate a later success -- the exact
                -- distinction pg_deadlocks needed and no surface could make.
                --
                -- Appended LAST, like abandoned_count before it: both MCP surfaces read this result set
                -- POSITIONALLY and Lite's DuckDB read mirrors these ordinals, so a mid-list insert would
                -- silently re-map every column after it in whichever surface was not edited in the same
                -- breath.
                MAX(CASE WHEN status = 'PERMISSIONS' THEN collection_time END) AS last_denied_time,
                -- #3017: what the spend BOUGHT. Every other statistic on a health row describes cost --
                -- total_runs, the three durations, and the sweep-pressure roll-up built from them -- and the
                -- rows figure lived on get_collector_cost, a different tool over a different (hourly, fleet-
                -- wide) series. Correlating spend against output was a join a reader had to know to make.
                -- Measured: pg_deadlocks was the dearest collector on a managed store, 49,258,335 ms over
                -- 79,333 runs in seven days, and stored zero rows.
                --
                -- Read from THIS query's own window so cost and output cannot describe different runs. That
                -- is the same reason #3010's two instants come out of one aggregate: a rows figure taken
                -- from one window beside a duration taken from another composes into a ratio describing no
                -- collector that ever ran.
                --
                -- COALESCE so a zero is unambiguous at the STORE. Without it a collector whose every
                -- rows_collected is NULL returns NULL here, which a reader would have to guess between "this
                -- read did not measure output" and "it stored nothing" -- and the whole point of the column
                -- is that the second of those becomes a fact rather than an absence.
                COALESCE(SUM(rows_collected), 0) AS rows_stored,
                -- The DENOMINATOR's partner, and the honest half of a cost/output pair: 12 rows over 3 of
                -- 79,333 runs is a different collector from 12 rows over all of them. get_pg_blocking already
                -- reports captures_with_blocking beside captures_total for exactly this reason, off this same
                -- rows_collected > 0 test. total_runs above is the denominator; this is the numerator.
                --
                -- APPENDED, like every column since #2472: both MCP surfaces read this result set
                -- POSITIONALLY and Lite's DuckDB read mirrors these ordinals, so a mid-list insert would
                -- silently re-map every column after it in whichever surface was not edited in the same
                -- breath.
                SUM(CASE WHEN rows_collected > 0 THEN 1 ELSE 0 END) AS runs_with_rows,
                -- #3240: runs skipped because a PostgreSQL extension the collector DECLARES is not installed
                -- — the EXTENSION_MISSING status the fault mapper split out of PERMISSIONS, counted apart so
                -- the banding stops calling an uninstalled optional extension NO_PERMISSIONS. APPENDED, like
                -- every column since #2472, because this result set is read positionally.
                SUM(CASE WHEN status = 'EXTENSION_MISSING' THEN 1 ELSE 0 END) AS extension_missing_count,
                -- #3754: runs whose XE session was missing or could not be created - the SESSION_MISSING status
                -- the tolerant XE readers write for a permission-denied session read and, since #3754, the
                -- long-query reconcile writes for a session refused in every database. Until now this status
                -- reached this surface as total_runs and NOTHING else: not an error, not a success, not a
                -- denial, so a collector whose every run was SESSION_MISSING banded FAILING on the never-
                -- succeeded clock while the row said errors 0 and the output finding said it had read and
                -- found nothing. Counted apart from error_count on purpose - it is not fed to the band, whose
                -- capture-down story belongs to the self-alert - and fed with error_count to the output
                -- finding as the runs that could not read. APPENDED, like every column since #2472, because
                -- this result set is read positionally and Lite's DuckDB read mirrors the ordinals.
                SUM(CASE WHEN status = 'SESSION_MISSING' THEN 1 ELSE 0 END) AS session_missing_count,
                -- #3819: the instants that tell a collector which STOPPED producing apart from one that
                -- never produced here. The same named skip carries opposite meanings on those two rows, and
                -- until now the surface read both as the benign resting state -- which is how an install that
                -- took pg_statement_stats from 85% productive to EXTENSION_MISSING on 23 of 50 clusters was
                -- accepted by the countersign for 24 hours. APPENDED, like every column since #2472, because
                -- this result set is read positionally and Lite's DuckDB read mirrors the ordinals.
                --
                -- The instant the current skip streak began AFTER: the newest run that was NOT a named skip.
                -- The vocabulary is interpolated from CollectorRuntimePrecondition, which is where each of
                -- those statuses is declared, so this cannot ask about three of four after a fourth is split
                -- out. A NULL status counts as non-skip: it is not one of the declared skip words, and reading
                -- it as one would let an unwritten status manufacture a streak.
                MAX(CASE WHEN status IS NULL
                          OR status NOT IN ({CollectorRuntimePrecondition.NamedSkipStatusSqlList})
                         THEN collection_time END) AS last_non_skip_time,
                -- The newest run that stored anything. Off the same rows_collected > 0 test as runs_with_rows
                -- above, so productive means one thing on this row. Compared against last_non_skip_time it
                -- says the productivity sits BEFORE the streak rather than inside it, which is the ORDER that
                -- makes this a regression rather than two unrelated facts.
                MAX(CASE WHEN rows_collected > 0 THEN collection_time END) AS last_productive_time,
                -- #4955: the instant the trailing zero-row lookup below starts from — the newest run that
                -- BREAKS the streak #3885 counts, which is the negation of the zero-row success test that
                -- count is made of (see trailing_zero_row_success_runs). Inside a CASE WHEN so a run whose
                -- test is NULL (a NULL status) is no break, exactly as it never was one under MIN(CASE ...).
                MAX(CASE WHEN NOT (status = 'SUCCESS'
                                   AND COALESCE(rows_collected, 0) = 0
                                   AND NOT {EnumeratedCollectorDriver.AbandonedByNotePredicateSql})
                         THEN collection_time END) AS last_streak_break_time
            FROM v_collection_log
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   {CollectionCycleRow.NotCycleRowSql}
            GROUP BY collector_name
        )
        """ + "\n" + CollectionHealthFinalSelectSql;

    private const string CollectionHealthFinalSelectSql = CollectionHealthStatements.FinalSelectSql;


    /// <summary>The 7-day health read served from the hourly rollup (V186, #5810): the production statement behind
    /// <see cref="GetCollectionHealthAsync"/>. Its text moved to <see cref="CollectionHealthStatements.ComposedSql"/> (#6384) so the viewer
    /// reads the same statement; same parameters, columns, order and types as <see cref="CollectionHealthSql"/>, every column but
    /// <c>p95_duration_ms</c> (the upper bound of a duration bucket here) with the same value.</summary>
    public static readonly string CollectionHealthComposedSql = CollectionHealthStatements.ComposedSql;

    /// <summary>How long a completed per-server collection-health read is served from memory before the next
    /// caller re-reads it (#3856) — 60 seconds, the SAME figure as the fleet rollup's
    /// <see cref="DarlingFleetReader.CollectionHealthMemoLifetime"/> and deliberately not an independent
    /// constant: both memos cover reads of <c>collection_log</c> over the same trailing seven days, and the
    /// floor of what either could report differently is one collector cadence (a minute). Two lifetimes would
    /// let <c>get_collection_health</c> and <c>get_fleet_overview</c>'s collector dots disagree about the same
    /// rows for up to the difference between them, which is exactly the drift #3735 memoized the rollup to
    /// avoid. Read through the fleet reader's declaration so a change to the cadence reasoning moves both.</summary>
    internal static TimeSpan CollectionHealthMemoLifetime => DarlingFleetReader.CollectionHealthMemoLifetime;

    /// <summary>One <see cref="PerServerCollectionHealthMemo"/> per <see cref="NpgsqlDataSource"/>, weakly
    /// keyed so a disposed data source takes its memo with it — the shape and the reasons are
    /// <see cref="DarlingFleetReader.CollectionHealthMemoFor"/>'s: the MCP host and the web host build their
    /// OWN data source (different roles, different pools), so the bound this buys is one scan per minute per
    /// HOST per server, and gated-live tests spin several stores in one process where a bare static would
    /// bleed one store's collection health into another's.</summary>
    private static readonly ConditionalWeakTable<NpgsqlDataSource, PerServerCollectionHealthMemo> s_collectionHealthMemos = new();

    /// <summary>The memo the per-server 7-day collection-health read for <paramref name="postgres"/> is served
    /// through (#3856). Internal so a live test can ask the memo how many statements N racing
    /// <c>get_collection_health</c> calls actually cost the store.</summary>
    internal static PerServerCollectionHealthMemo CollectionHealthMemoFor(NpgsqlDataSource postgres) =>
        s_collectionHealthMemos.GetOrCreateValue(postgres);

    /// <summary>
    /// The per-collector 7-day health rows for one server, through the single-flight memo (#3856) —
    /// <paramref name="nowUtc"/> is the freshness reference AND the instant the trailing-7-day window is cut
    /// from, and the returned age is how many whole seconds older than it the reading is (0 when this call's
    /// own statement produced it).
    ///
    /// <para><b>Why a second memo rather than a filter over the fleet rollup's.</b> #3856 preferred deriving
    /// this from the scan #3735 already memoizes, gated on the two windows being the same fixed
    /// <c>now - 7 days</c>. They ARE (this method's caller and
    /// <see cref="DarlingFleetReader.GetFleetOverviewAsync"/>'s both cut it that way), and the window is not
    /// what makes the derivation unavailable: the RESULTS are different reads of the same rows.
    /// <see cref="DarlingFleetReader.FleetCollectionHealthSql"/> is twelve plain aggregates reduced to four
    /// per-server COUNTS plus two band words — every per-collector fact this payload publishes is already
    /// summed away by the time the fleet memo holds it — while <see cref="CollectionHealthSql"/> is
    /// twenty-nine columns per collector over a subquery carrying four window functions. Widening the fleet
    /// statement to carry them is what its own comment refuses in terms: putting a fleet-wide sort of a week of
    /// <c>collection_log</c> in front of a GROUP BY that hashes today would spend the very headroom #3735
    /// bought. So the honest shape here is #3856's first: the same primitive, the same lifetime, keyed per
    /// server.</para>
    ///
    /// <para>The memo is keyed on (server, window LENGTH) — the window is part of the key rather than an
    /// argument the memo ignores, which is the guard #3856 asked for in the derivation's place, but it is the
    /// length and not the start. #3894 is why: this method's production caller cuts
    /// <c>DateTime.UtcNow.AddDays(-7)</c>, so the START moved by however many ticks had elapsed on every
    /// call, the key differed every time, and the memo never hit once in production while its dictionary grew
    /// a permanent entry per call. The doc that used to sit here asserted the opposite — "one key per server
    /// and the memo holds" — and that sentence was the bug's alibi: the LENGTH is what every caller fixes,
    /// the start is what every caller moves. The always-zero <c>collection_health_age_seconds</c> on the
    /// payload was the tell, and nobody (this author included) read it.</para>
    ///
    /// <para>Keying on the length is honest because the age stamp is the disclosure: two calls a few seconds
    /// apart asking for the same seven days are served one scan, and the payload says how many seconds old
    /// that reading is. A caller asking for a genuinely DIFFERENT window still gets its own key and its own
    /// statement rather than a reading cut from someone else's span — the fall-through the issue required.
    /// This is the shape the fleet twin already had by keeping a single slot for its one fixed window.
    /// Cited: #3735 / #3738 (the fleet twin), #3856 (this one), #3894 (the key).</para>
    /// </summary>
    internal static async Task<(List<CollectorHealth> Rows, int AgeSeconds)> GetCollectionHealthMemoizedAsync(
        NpgsqlDataSource postgres,
        int serverId,
        DateTime windowStartUtc,
        DateTime nowUtc,
        CancellationToken cancellationToken = default) =>
        await CollectionHealthMemoFor(postgres).GetAsync(
            serverId,
            windowStartUtc,
            nowUtc,
            (scanServerId, scanWindowStart, scanToken) =>
                GetCollectionHealthAsync(postgres, scanServerId, scanWindowStart, scanToken),
            cancellationToken);

    /// <summary>
    /// #6254: the newest Query Store run's <c>read_source</c> on this server in the window, which collection health shows beside that
    /// collector. The newest run, not the newest run that had one: a server whose setting was turned off must stop showing a source
    /// the moment its runs stop writing one. One keyed index walk that stops at the first row.
    /// </summary>
    internal const string CollectionHealthReadSourceSql = @"
SELECT read_source
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = $3
AND   collection_time >= $2
ORDER BY collection_time DESC, log_id DESC
LIMIT 1";

    /// <summary>
    /// #11334: the newest Query Store run's plan fetch pending figures in the window. The same keyed walk as
    /// <see cref="CollectionHealthReadSourceSql"/>, which stops at the first row.
    /// </summary>
    internal const string CollectionHealthPlanFetchPendingSql = @"
SELECT plan_fetch_pending, plan_fetch_pending_oldest_s, plan_fetch_left_out
FROM v_collection_log
WHERE server_id = $1
AND   collector_name = $3
AND   collection_time >= $2
ORDER BY collection_time DESC, log_id DESC
LIMIT 1";

    /// <summary>
    /// #11334: the newest Query Store run's plan fetch pending set on this server in the window, which collection health shows on that collector's row. Null when the
    /// window holds no run of the collector, or the read failed (a warning, and the health read answers without the fields). A run that recorded nothing, which is every
    /// run written before the pending columns existed, comes back with null figures, never zeros. A cancellation is not swallowed.
    /// </summary>
    internal static async Task<PlanFetchPendingFigures?> ReadCollectionHealthPlanFetchPendingAsync(
        NpgsqlDataSource postgres, int serverId, DateTime windowStartUtc, CancellationToken cancellationToken)
    {
        try
        {
            await using var command = postgres.CreateCommand(CollectionHealthPlanFetchPendingSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            AddInt(command, serverId);
            AddTimestamp(command, windowStartUtc);
            command.Parameters.Add(new NpgsqlParameter { Value = QueryStoreWideReadGuard.QueryStoreRawCollector });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            return new PlanFetchPendingFigures(
                reader.IsDBNull(0) ? null : reader.GetInt32(0),
                reader.IsDBNull(1) ? null : reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetInt32(2));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ReadScope.Warn($"Collection health could not read the Query Store plan fetch pending set for server {serverId}, so it is shown without it. The cause is logged with this entry.", ex);
            return null;
        }
    }

    /// <summary>
    /// #11334: adds the plan fetch's pending set to the <c>query_store</c> row of a <c>get_collection_health</c> reply. A null <paramref name="figures"/> (no run in the window, or a failed
    /// read) leaves the reply as it is. Figures that are themselves null (a newest run written before the columns existed) are written as JSON null, never as 0.
    /// </summary>
    internal static string WithPlanFetchPending(string json, PlanFetchPendingFigures? figures)
    {
        if (figures is null)
        {
            return json;
        }

        var root = System.Text.Json.Nodes.JsonNode.Parse(json)!;
        if (root["collectors"] is not System.Text.Json.Nodes.JsonArray collectors)
        {
            return json;
        }

        foreach (var node in collectors)
        {
            if (node is System.Text.Json.Nodes.JsonObject row
                && row["collector"] is System.Text.Json.Nodes.JsonValue name
                && name.TryGetValue<string>(out var collector)
                && string.Equals(collector, QueryStoreWideReadGuard.QueryStoreRawCollector, StringComparison.Ordinal))
            {
                row["plan_fetch_pending"] = figures.Pending;
                row["plan_fetch_pending_oldest_s"] = figures.OldestSeconds;
                row["plan_fetch_left_out"] = figures.LeftOut;
            }
        }

        return root.ToJsonString(McpHelpers.JsonOptions);
    }

    /// <summary>
    /// #6254: collector name to <c>read_source</c> for the collectors whose newest run has one. Empty when none does (every server with the
    /// Query Store replica setting off), and then collection health is exactly what it was. A failed read is empty too, with a warning: the
    /// health read answers without the extra field. A cancellation is not swallowed.
    /// </summary>
    internal static async Task<Dictionary<string, string>> ReadCollectionHealthReadSourcesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime windowStartUtc, CancellationToken cancellationToken)
    {
        var sources = new Dictionary<string, string>(StringComparer.Ordinal);
        try
        {
            await using var command = postgres.CreateCommand(CollectionHealthReadSourceSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            AddInt(command, serverId);
            AddTimestamp(command, windowStartUtc);
            command.Parameters.Add(new NpgsqlParameter { Value = QueryStoreWideReadGuard.QueryStoreRawCollector });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken) && !reader.IsDBNull(0))
            {
                var source = reader.GetString(0);
                if (source.Length > 0)
                {
                    sources[QueryStoreWideReadGuard.QueryStoreRawCollector] = source;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ReadScope.Warn($"Collection health could not read the Query Store read source for server {serverId}, so it is shown without one. The cause is logged with this entry.", ex);
            return new Dictionary<string, string>(StringComparer.Ordinal);
        }

        return sources;
    }

    public static async Task<List<CollectorHealth>> GetCollectionHealthAsync(
        NpgsqlDataSource postgres, int serverId, DateTime windowStartUtc, CancellationToken cancellationToken = default)
    {
        var rows = new List<CollectorHealth>();
        /* #4999: the schedule read finishes before the health statement's reader opens, so one call never holds two. */
        var scheduleOverrides = await ReadScheduleOverridesAsync(postgres, serverId, cancellationToken);
        /* #5810: the rollup-backed statement; it reads every hour the rollup does not hold from the raw log. */
        await using var command = postgres.CreateCommand(CollectionHealthComposedSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, windowStartUtc);
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new CollectorHealth
            {
                CollectorName = reader.GetString(0),
                TotalRuns = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
                SuccessCount = reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                ErrorCount = reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
                AvgDurationMs = reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
                MaxDurationMs = reader.IsDBNull(5) ? 0 : Convert.ToDouble(reader.GetValue(5)),
                P95DurationMs = reader.IsDBNull(6) ? 0 : Convert.ToDouble(reader.GetValue(6)),
                /* #5810 review: CollectionHealthComposedSql's p95 is always the upper bound of a duration bucket. */
                P95Bucketed = true,
                LastSuccessTime = reader.IsDBNull(7) ? null : reader.GetDateTime(7),
                LastRunTime = reader.IsDBNull(8) ? null : reader.GetDateTime(8),
                LastError = reader.IsDBNull(9) ? null : reader.GetString(9),
                LastErrorTime = reader.IsDBNull(10) ? null : reader.GetDateTime(10),
                PermissionDeniedCount = reader.IsDBNull(11) ? 0 : Convert.ToInt64(reader.GetValue(11)),
                YieldCount = reader.IsDBNull(12) ? 0 : Convert.ToInt64(reader.GetValue(12)),
                LastNote = reader.IsDBNull(13) ? null : reader.GetString(13),
                NoteCount = reader.IsDBNull(14) ? 0 : Convert.ToInt64(reader.GetValue(14)),
                TargetHasUserDatabases = !reader.IsDBNull(15) && Convert.ToInt64(reader.GetValue(15)) != 0,
                /* Ordinals are positional and these four were APPENDED (#2472) — never inserted. */
                FanoutItems = reader.IsDBNull(16) ? null : Convert.ToInt32(reader.GetValue(16)),
                SlowestItem = reader.IsDBNull(17) ? null : reader.GetString(17),
                SlowestItemMs = reader.IsDBNull(18) ? null : Convert.ToInt32(reader.GetValue(18)),
                SlowestRunDurationMs = reader.IsDBNull(19) ? null : Convert.ToInt32(reader.GetValue(19)),
                /* Appended (#2804), for the same reason the four above were. */
                AbandonedCount = reader.IsDBNull(20) ? 0 : Convert.ToInt64(reader.GetValue(20)),
                /* Appended (#3010), for the same reason every column before it was. */
                LastDeniedTime = reader.IsDBNull(21) ? null : reader.GetDateTime(21),
                /* Appended (#3017), for the same reason every column before it was. */
                RowsStored = reader.IsDBNull(22) ? 0 : Convert.ToInt64(reader.GetValue(22)),
                RunsWithRows = reader.IsDBNull(23) ? 0 : Convert.ToInt64(reader.GetValue(23)),
                /* Appended (#3240), for the same reason every column before it was. */
                ExtensionMissingCount = reader.IsDBNull(24) ? 0 : Convert.ToInt64(reader.GetValue(24)),
                /* Appended (#3754), for the same reason every column before it was. */
                SessionMissingCount = reader.IsDBNull(25) ? 0 : Convert.ToInt64(reader.GetValue(25)),
                /* Appended (#3819), for the same reason every column before it was. */
                CurrentStatus = reader.IsDBNull(26) ? null : reader.GetString(26),
                LastNonSkipTime = reader.IsDBNull(27) ? null : reader.GetDateTime(27),
                LastProductiveTime = reader.IsDBNull(28) ? null : reader.GetDateTime(28),
                /* Appended (#3885), for the same reason every column before it was. The EXACT trailing
                   width, off the subquery's existing recency_rank -- the fleet twin estimates the same
                   quantity from two instants and the cadence because it has no ranked subquery to read
                   and will not grow one (see FleetCollectionHealthSql). */
                TrailingZeroRowSuccessRuns = reader.IsDBNull(29) ? 0 : Convert.ToInt64(reader.GetValue(29)),
                /* #4748: the newest run's note, the band's text input. */
                LatestRunNote = reader.IsDBNull(30) ? null : reader.GetString(30),
                /* #5646: the newest runs' success streak, the band's recovery input. */
                TrailingSuccessRuns = reader.IsDBNull(31) ? 0 : Convert.ToInt64(reader.GetValue(31)),
            });
        }

        ApplyScheduledFrequencies(rows, serverId, scheduleOverrides);

        /* #7242: the activity quiet bar is observed time, which the ranked subquery's run count cannot give: the gaps between the
           streak's runs, read for just the rows the bar decides, after the health reader has closed (one connection at a time). */
        await DarlingFleetReader.ApplyObservedQuietRunsAsync(
            postgres, rows.Select(r => (serverId, r)).ToList(), windowStartUtc, DateTime.UtcNow, cancellationToken);
        return rows;
    }

    /// <summary>
    /// #4999: this server's collector schedule overrides, its own rows and the fleet-wide ones, the two levels
    /// the worker layers over the shipped defaults. The table is sparse (an absent row is the default), so this
    /// is usually empty. Only the frequency matters here: the retention, enabled and databases columns ride along because
    /// <see cref="ScheduleOverride"/> carries them (column selectivity's status reads the enabled switches and the database scopes, #8798).
    /// </summary>
    internal const string ScheduleOverridesSql = @"
SELECT server_id, collector_name, frequency_minutes, retention_days, enabled, databases
FROM config.config_collector_schedules
WHERE server_id = $1
OR    server_id IS NULL";

    /// <summary>
    /// #4999: every collector schedule override row, the fleet-wide ones and every server's own, for the fleet
    /// roll-up (<see cref="DarlingFleetReader"/>), which bands the collectors of every server in one read and so
    /// needs each server's rows. The same columns as <see cref="ScheduleOverridesSql"/>, read the same way.
    /// </summary>
    internal const string AllScheduleOverridesSql = @"
SELECT server_id, collector_name, frequency_minutes, retention_days, enabled, databases
FROM config.config_collector_schedules";

    /// <summary>
    /// #4999: reads <see cref="ScheduleOverridesSql"/> for one server, or <see cref="AllScheduleOverridesSql"/> when
    /// <paramref name="serverId"/> is null. A failure to read costs the roll-up nothing but the
    /// overrides: every row then keeps the shipped cadence it was judged by before, and the health read still
    /// answers. The warning goes through <see cref="ReadScope"/>: the recorder's logger when a scope is open,
    /// Trace otherwise. A cancellation is not swallowed. <paramref name="throwOnFailure"/> (#8798) lets a caller for whom an empty list would
    /// be a wrong answer, not a degraded one, see the failure instead. The rows carry the collector run times (#11009),
    /// read from their own table and layered on by <see cref="StoreConfigProvider.MergeRunTimes"/> as the scheduler's load does:
    /// a second command, on the same read deadline, in its own try. A run-time read that fails (a timeout, say) warns once and
    /// returns the schedule rows without run times, and with <paramref name="throwOnFailure"/> it throws as the schedule read does.
    /// </summary>
    internal static async Task<IReadOnlyList<ScheduleOverride>> ReadScheduleOverridesAsync(
        NpgsqlDataSource postgres, int? serverId, CancellationToken cancellationToken, bool throwOnFailure = false)
    {
        var overrides = new List<ScheduleOverride>();
        try
        {
            await using (var command = postgres.CreateCommand(serverId is null ? AllScheduleOverridesSql : ScheduleOverridesSql))
            {
                command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                if (serverId is int scopedServerId)
                {
                    AddInt(command, scopedServerId);
                }

                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    overrides.Add(new ScheduleOverride(
                        reader.IsDBNull(0) ? null : reader.GetInt32(0),
                        reader.GetString(1),
                        reader.IsDBNull(2) ? null : reader.GetInt32(2),
                        reader.IsDBNull(3) ? null : reader.GetInt32(3),
                        reader.IsDBNull(4) ? null : reader.GetBoolean(4),
                        reader.IsDBNull(5) ? null : reader.GetFieldValue<string[]>(5)));
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !throwOnFailure)
        {
            ReadScope.Warn($"Collection health could not read the collector schedule overrides for server {serverId}, so its collectors are judged by their shipped cadences. The cause is logged with this entry.", ex);
            return Array.Empty<ScheduleOverride>();
        }

        /* #11009: a run time lives in its own table, and a schedule row with a run time and no frequency resolves to a daily
           run (CollectorScheduleDefaults.ResolveScheduledFrequencyMinutes reads RunAtMinute off the rows). The scheduler is
           handed the run times by StoreConfigProvider.MergeRunTimes, so every read of these rows layers them the same way,
           or a run-time-only server_config row would read here as hourly and be called late for most of the day. A store
           below V160 has no table and a role that may not read it gets one warning: both mean no run times, and the reader
           answers that itself. Any other failure (a timeout, say) is its own try, so it costs the run times and never the
           schedule rows already read: a collector with a frequency override keeps judging by it. */
        try
        {
            var runTimes = await DarlingCollectorRunTimeReader.ReadRunTimesAsync(
                postgres, serverId, logger: null, cancellationToken);
            return StoreConfigProvider.MergeRunTimes(overrides, runTimes);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !throwOnFailure)
        {
            ReadScope.Warn($"Collection health could not read the collector run times for server {serverId}, so a collector that runs at a time of day is judged by its schedule row's frequency or its shipped cadence. The cause is logged with this entry.", ex);
            return overrides;
        }
    }

    /// <summary>
    /// #4999: stamps each catalog collector's row with the interval the worker schedules it at on
    /// <paramref name="serverId"/>. The resolution is <see cref="StoreConfigProvider.ResolveSchedule"/>, the call
    /// the worker's dispatch makes (a per-server override, else the fleet-wide one, else the shipped default,
    /// with an override that cannot be honoured falling through), then
    /// <see cref="CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes"/> exactly as the dispatch does,
    /// so an on-load collector reads as its daily recapture. A name the catalog does not know is left unstamped:
    /// <c>ResolveSchedule</c> indexes the catalog and would throw on it. Pure, so a test applies a set of
    /// overrides without a store.
    /// </summary>
    internal static void ApplyScheduledFrequencies(
        IEnumerable<CollectorHealth> rows, int serverId, IReadOnlyList<ScheduleOverride> overrides)
    {
        foreach (var row in rows)
        {
            ApplyScheduledFrequency(row, serverId, overrides);
        }
    }

    /// <summary>
    /// #4999: <see cref="ApplyScheduledFrequencies"/> for one row. The fleet roll-up
    /// (<see cref="DarlingFleetReader"/>) stamps each (server, collector) row it reads through this, so its band
    /// and the per-server read's come from the one resolution.
    /// </summary>
    internal static void ApplyScheduledFrequency(
        CollectorHealth row, int serverId, IReadOnlyList<ScheduleOverride> overrides)
    {
        if (!CollectorScheduleDefaults.All.ContainsKey(row.CollectorName))
        {
            return;
        }

        row.EffectiveFrequencyMinutes = CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
            StoreConfigProvider.ResolveSchedule(row.CollectorName, serverId, overrides).FrequencyMinutes);
    }

    /// <summary>One completed per-server collection-health read (#3856): the rows
    /// <see cref="GetCollectionHealthAsync"/> produced and the <c>nowUtc</c> the scan was started with — both
    /// the instant its window was cut from and the instant <c>collection_health_age_seconds</c> is measured
    /// from. The list is handed to every caller of the next minute and none of them may mutate it under the
    /// others, so the payload projection only ever enumerates it; the fleet twin says the same thing by giving
    /// its dictionary a read-only type, which a <c>List&lt;T&gt;</c> has no equivalent of without copying the
    /// rows this memo exists to avoid re-reading.</summary>
    internal sealed record PerServerCollectionHealthScan(List<CollectorHealth> Rows, DateTime ReadAtUtc);

    /// <summary>
    /// Single-flight plus a one-minute memo over the per-server 7-day collection-health read (#3856) —
    /// <see cref="DarlingFleetReader.CollectionHealthMemo"/>'s primitive, keyed per (server, window start).
    /// Concurrent callers asking the same key share ONE in-flight statement; a completed scan younger than
    /// <see cref="CollectionHealthMemoLifetime"/> is served from memory.
    ///
    /// <para><b>The production photo this answers.</b> 2026-09-21 21:3xZ, the largest production store:
    /// <see cref="CollectionHealthSql"/> was cancelled by the <c>mcp</c> role's 15 s server-side
    /// <c>statement_timeout</c> (SQLSTATE 57014) for the first time on record, during a store-busy minute —
    /// the hourly successor materializations' write burst and the checkpoint sync tail behind it, the same
    /// write-IO band that produced #3735's photo on this read's fleet twin — alongside an out-of-band overview
    /// timeout in the same hour. The sequential retry succeeded. Solo on a quiet store this statement runs in
    /// well under a second, and neither the plan nor the role's cap is the problem: the exposure is the band,
    /// and with one caller there is no fan-out amplifier, which is why it took a week to appear once. What is
    /// wrong is that the read was UNMEMOIZED while its twin was not — #3738 gave the rollup one scan per minute
    /// per host and left the per-server read of the same table running on every call.</para>
    ///
    /// <para><b>Keyed on (server, window start), and the window start is in the key.</b> #3856 preferred
    /// deriving this read from the fleet memo's scan if and only if the two windows were the same fixed
    /// <c>now - 7 days</c>; they are, but the fleet memo holds per-server COUNTS off a twelve-column plain
    /// aggregate and this payload needs twenty-nine columns per collector, so there is nothing to filter (the
    /// long reasoning is on <see cref="GetCollectionHealthMemoizedAsync"/>). The window still belongs in the
    /// key rather than being ignored: a reading cut from a different window is not this caller's answer, and a
    /// memo that served it anyway would answer a question nobody asked. Both production callers pass the fixed
    /// seven days, so production holds one key per server; anything else falls through to its own statement,
    /// which is the direct read staying alive.</para>
    ///
    /// <para>Everything else — the caller's <c>nowUtc</c> as the memo's clock, the shared scan running on
    /// <see cref="CancellationToken.None"/> so one caller's token releases only that caller, a failed scan
    /// never memoized and never an unobserved exception, the last good reading surviving a failed re-read —
    /// is <see cref="DarlingFleetReader.CollectionHealthMemo"/>'s behaviour for
    /// <see cref="DarlingFleetReader.CollectionHealthMemo"/>'s reasons, deliberately copied rather than
    /// re-derived. The one thing this class adds is the dictionary of per-key state, and its entries are
    /// bounded by the servers a host reads: a key whose reading has aged out is REPLACED by the next caller's
    /// scan, and the fixed window start means a server contributes one entry, not one per call.</para>
    /// </summary>
    internal sealed class PerServerCollectionHealthMemo
    {
        /// <summary>The scan's outcome as a VALUE — exactly one of the two is non-null — so the shared task
        /// completes successfully whether the statement did or not, and a scan every waiter abandoned before it
        /// failed cannot surface on the finalizer thread as an unobserved exception. The dispatch info rather
        /// than the bare exception so a waiter's rethrow keeps the statement's own stack.</summary>
        private sealed record ScanOutcome(PerServerCollectionHealthScan? Scan, ExceptionDispatchInfo? Failure);

        /// <summary>One key's state: the scan its current callers share (non-null and incomplete while a
        /// statement is running) and the newest scan that SUCCEEDED. Separate fields for the same reason the
        /// fleet memo keeps them apart — a failure must not evict a good reading that is still inside its
        /// minute, or one timed-out statement becomes a burst of retries from every caller of the next
        /// minute.</summary>
        private sealed class KeyState
        {
            public Task<ScanOutcome>? InFlight;
            public PerServerCollectionHealthScan? Latest;

            /// <summary>When this key was last ASKED for — the axis eviction runs on (#3894). Deliberately
            /// not the reading's own age: a reading that has aged past the lifetime is still the thing a
            /// failed re-read must not destroy, which is a contract
            /// <c>AFailedReRead_DoesNotEvictTheLastGoodReading</c> pins and which the first version of this
            /// sweep broke.</summary>
            public DateTime LastTouchedUtc;
        }

        private readonly object _gate = new();

        /// <summary>Per (server, window LENGTH) — see <see cref="GetCollectionHealthMemoizedAsync"/> for why
        /// the length rather than the start (#3894: a moving start made every call its own key, so the memo
        /// never hit and this dictionary never stopped growing). Guarded by <c>_gate</c>, like every field on
        /// the fleet twin — nothing here is read or written outside it, so a plain Dictionary is correct and a
        /// concurrent one would buy nothing but the illusion that the compound check-and-start below was
        /// atomic without it.</summary>
        private readonly Dictionary<(int ServerId, TimeSpan WindowLength), KeyState> _byKey = new();

        private int _scansStarted;

        /// <summary>How many statements this memo has actually started, over its whole life and across every
        /// key — the figure a live test compares against the number of <c>get_collection_health</c> calls it
        /// raced. Diagnostic; nothing reads it in production.</summary>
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

        /// <summary>How many keys this memo is currently holding — the figure #3894's eviction pin reads,
        /// because "the dictionary grows forever" is otherwise only observable as host memory. Diagnostic;
        /// nothing reads it in production.</summary>
        internal int TrackedKeys
        {
            get
            {
                lock (_gate)
                {
                    return _byKey.Count;
                }
            }
        }

        /// <summary>
        /// One server's per-collector health rows as of <paramref name="nowUtc"/> — from memory when this key's
        /// reading is under a minute old, from the scan already in flight for it when there is one, else from a
        /// scan this call starts through <paramref name="scan"/> — with how many whole seconds older than
        /// <paramref name="nowUtc"/> the reading is (0 when this call's own scan produced it).
        /// </summary>
        /// <param name="scan">The statement, as a function of the server, the window start and the token to run
        /// under. The memo, not the caller, decides the token (a departing caller must not tear down a
        /// statement two others are waiting on), which is why the seam takes one rather than closing over the
        /// caller's. Substitutable so a test can count executions without a store.</param>
        /// <param name="cancellationToken">Releases THIS caller's wait. It does not reach the statement.</param>
        internal async Task<(List<CollectorHealth> Rows, int AgeSeconds)> GetAsync(
            int serverId,
            DateTime windowStartUtc,
            DateTime nowUtc,
            Func<int, DateTime, CancellationToken, Task<List<CollectorHealth>>> scan,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(scan);

            /* #3894: the LENGTH, at the grain callers specify it — never a raw instant.

               A START key misses on every production call: the tool cuts its window from a fresh UtcNow, so
               the start moves by ticks each time, and that is the defect this issue was filed for. But the
               RAW length (nowUtc - windowStartUtc) fails the mirror-image way: a caller that holds its window
               start while its clock advances drifts the length by the elapsed seconds and misses too. Both are
               the same mistake — keying on an instant — applied to the two ends of the window.

               What identifies "the same question" is the span the caller ASKED for, and every caller asks in
               whole hours: the tool for a trailing seven days, the endpoints for an integer hours_back. So the
               length is rounded to the nearest hour, which absorbs any clock-read drift inside the 60 s
               lifetime (worst case well under a minute) while keeping every genuinely different window its own
               key — a one-day window and a seven-day window are 144 hours apart and cannot round together. */
            var key = (serverId, WindowLength: RoundToWholeHours(nowUtc - windowStartUtc));

            Task<ScanOutcome> shared;
            TaskCompletionSource<ScanOutcome>? lead = null;
            lock (_gate)
            {
                PruneUntouched(nowUtc);

                if (!_byKey.TryGetValue(key, out var state))
                {
                    state = new KeyState();
                    _byKey[key] = state;
                }

                state.LastTouchedUtc = nowUtc;

                if (state.Latest is { } latest && nowUtc - latest.ReadAtUtc < CollectionHealthMemoLifetime)
                {
                    return (latest.Rows, AgeSeconds(nowUtc, latest));
                }

                if (state.InFlight is not { IsCompleted: false })
                {
                    /* RunContinuationsAsynchronously: the waiters' continuations — a whole payload projection,
                       the sweep-pressure arithmetic and the JSON write each — must not run inline on whichever
                       thread completes the statement, or the leader's connection callback would carry every
                       joiner's work. */
                    lead = new TaskCompletionSource<ScanOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
                    state.InFlight = lead.Task;
                    _scansStarted++;
                }

                shared = state.InFlight;
            }

            if (lead is not null)
            {
                /* Started OUTSIDE the lock so the statement's synchronous prefix (command construction) never
                   runs under it, and deliberately not awaited here: this caller is one waiter among any
                   number, and its own cancellation below must not be the scan's. RunScanAsync completes the
                   source in both arms and never throws, so the discarded task cannot fault. */
                _ = RunScanAsync(lead, key, windowStartUtc, nowUtc, scan);
            }

            var outcome = await shared.WaitAsync(cancellationToken);
            outcome.Failure?.Throw();
            var read = outcome.Scan!;
            return (read.Rows, AgeSeconds(nowUtc, read));
        }

        /// <summary>A window length at the grain its callers ask in (#3894). Nearest rather than floor, so a
        /// length that drifted a few seconds either side of a whole hour still lands on that hour instead of
        /// splitting one question across two keys at the boundary.</summary>
        private static TimeSpan RoundToWholeHours(TimeSpan length) =>
            TimeSpan.FromHours(Math.Round(length.TotalHours, MidpointRounding.AwayFromZero));

        /// <summary>How long a key nobody has asked for is kept before it is dropped — ten times the reading
        /// lifetime, so a key in any kind of active use is never yanked out from under a caller and the
        /// dictionary still cannot accumulate history.</summary>
        private static TimeSpan KeyRetention => CollectionHealthMemoLifetime * 10;

        /// <summary>Drops keys that NOBODY HAS ASKED FOR inside <see cref="KeyRetention"/> and that have no
        /// statement in flight.
        ///
        /// <para>#3894: this dictionary had no eviction of any kind — no Remove, no cap, no sweep — which was
        /// survivable only while the key space was believed to be one entry per server. It was not: a moving
        /// window start made every call its own key, so a long-lived MCP host accumulated one KeyState, and
        /// the rows list it holds, per call forever. Length-keying alone bounds the space to (servers ×
        /// distinct windows asked); this sweep bounds it in TIME as well, so a window asked for once never
        /// occupies the host for its lifetime.</para>
        ///
        /// <para><b>On the axis, which the first version of this sweep got wrong.</b> Evicting on the
        /// READING's age looks equivalent and is not: an aged-out reading is still the last good one, and the
        /// memo's documented contract is that a failed re-read must not destroy it — a caller whose clock
        /// lands back inside the lifetime is still served it. Sweeping on staleness deleted exactly that, and
        /// <c>AFailedReRead_DoesNotEvictTheLastGoodReading</c> caught it by hanging. Eviction is therefore
        /// about whether the KEY is in use, never about whether its reading is servable.</para></summary>
        private void PruneUntouched(DateTime nowUtc)
        {
            if (_byKey.Count == 0)
            {
                return;
            }

            /* Materialized before removing: a Dictionary cannot be mutated while it is being enumerated, and
               the count here is bounded by the live key space rather than by history. */
            var untouched = new List<(int ServerId, TimeSpan WindowLength)>();
            foreach (var (key, state) in _byKey)
            {
                var scanning = state.InFlight is { IsCompleted: false };
                var idleFor = nowUtc - state.LastTouchedUtc;

                if (!scanning && idleFor >= KeyRetention)
                {
                    untouched.Add(key);
                }
            }

            foreach (var key in untouched)
            {
                _byKey.Remove(key);
            }
        }

        private async Task RunScanAsync(
            TaskCompletionSource<ScanOutcome> lead,
            (int ServerId, TimeSpan WindowLength) key,
            DateTime windowStartUtc,
            DateTime nowUtc,
            Func<int, DateTime, CancellationToken, Task<List<CollectorHealth>>> scan)
        {
            try
            {
                /* The window start comes from the caller that LED this scan, not from the key: the key
                   carries the length, and the rows are honestly the leader's span. A joiner a few seconds
                   later is served these rows with collection_health_age_seconds saying how old they are. */
                var rows = await scan(key.ServerId, windowStartUtc, CancellationToken.None);
                var read = new PerServerCollectionHealthScan(rows, nowUtc);
                lock (_gate)
                {
                    /* The key's state, not a fresh one: a scan that outlived every waiter still belongs to the
                       key it was started for, and the entry is always present because GetAsync created it
                       before starting this scan. */
                    if (_byKey.TryGetValue(key, out var state))
                    {
                        state.Latest = read;
                    }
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
        private static int AgeSeconds(DateTime nowUtc, PerServerCollectionHealthScan read) =>
            (int)Math.Max(0, Math.Floor((nowUtc - read.ReadAtUtc).TotalSeconds));
    }

    /// <summary>
    /// The latest server_properties snapshot — Lite's <c>GetLatestServerPropertiesAsync</c>. Reads the
    /// base <c>server_properties</c> table (the store has NO <c>v_server_properties</c> view — the viewer
    /// reads the base table for its UTC-offset read too). $1 server_id.
    /// </summary>
    public const string LatestServerPropertiesSql = """
        SELECT
            collection_time,
            edition,
            product_version,
            product_level,
            product_update_level,
            engine_edition,
            cpu_count,
            hyperthread_ratio,
            physical_memory_mb,
            socket_count,
            cores_per_socket,
            is_hadr_enabled,
            is_clustered,
            enterprise_features,
            service_objective,
            utc_offset_minutes,
            time_zone_id,
            vcore_count,
            sqlserver_start_time
        FROM server_properties
        WHERE server_id = $1
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    public static async Task<ServerPropertiesReadRow?> GetLatestServerPropertiesAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(LatestServerPropertiesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new ServerPropertiesReadRow(
            reader.GetDateTime(0),
            reader.IsDBNull(1) ? "" : reader.GetString(1),
            reader.IsDBNull(2) ? "" : reader.GetString(2),
            reader.IsDBNull(3) ? "" : reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
            reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
            reader.IsDBNull(7) ? 0 : reader.GetInt32(7),
            reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
            reader.IsDBNull(9) ? 0 : reader.GetInt32(9),
            reader.IsDBNull(10) ? 0 : reader.GetInt32(10),
            !reader.IsDBNull(11) && reader.GetBoolean(11),
            !reader.IsDBNull(12) && reader.GetBoolean(12),
            reader.IsDBNull(13) ? null : reader.GetString(13),
            reader.IsDBNull(14) ? null : reader.GetString(14),
            /* V16 / V134 (#3653 item 13): both nullable in the store and both read null-or-value — a 0 offset
               would claim UTC of a row that never recorded one, and an empty zone would claim a name. */
            reader.IsDBNull(15) ? null : reader.GetInt32(15),
            reader.IsDBNull(16) ? null : reader.GetString(16),
            reader.IsDBNull(17) ? null : reader.GetInt32(17),
            /* #11197: the instance start in the server's LOCAL wall clock; null where the engine did not report it. */
            reader.IsDBNull(18) ? null : reader.GetDateTime(18));
    }

    /* ─────────────────────────── parameter helpers ─────────────────────────── */

    private static void AddWindow(NpgsqlCommand command, int serverId, DateTime startUtc, DateTime endUtc)
    {
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
    }

    /// <summary>
    /// The SELECT and the window for the raw per-run collection log — everything both orderings share, so the
    /// twenty-six columns and the five predicates exist once. Not executable on its own: the two consts below
    /// close it with an <c>ORDER BY</c> and the cap.
    ///
    /// <para>Bounded on BOTH sides rather than by a single now-relative lower bound, matching how the
    /// viewer's Collection Log tab windows this read: a caller asking about a past incident wants the
    /// rows from THEN, and an hours-back-from-now span cannot express that.</para>
    ///
    /// <para>Reads <c>v_collection_log</c>, the same view the viewer uses, so the web dashboard and the
    /// MCP surface cannot drift from what the desktop shows. $1 server_id, $2 window start, $3 window
    /// end (naive UTC), $4 row cap, $5 collector name or NULL, $6 duration floor in ms or NULL, $7 run
    /// status or NULL.</para>
    ///
    /// <para>The status arm (#3869) compares <c>UPPER($7)</c> rather than the raw parameter, so the stored
    /// vocabulary's own casing is what matches whatever spelling the caller sent. The tool validates the
    /// value against <c>EnumeratedCollectorDriver.CollectionLogStatuses</c> before reaching here, so this
    /// predicate can never quietly match nothing on a typo — an unknown status is refused up there, not
    /// filtered to an empty page down here.</para>
    ///
    /// <para>The three filters are NULL-tolerant predicates against always-bound parameters rather than
    /// conditionally appended text, which is the shape a dozen sibling readers already use
    /// (<c>DarlingStoredPlanReader</c>, <c>DarlingObjectStatsReader</c>, <c>DarlingAgReader</c>). It keeps
    /// every parameter at a FIXED position, which is what makes a renumbering bug impossible rather than
    /// merely unlikely. The casts are load-bearing: an untyped NULL parameter has no type to compare with.</para>
    ///
    /// <para>Filtering here rather than after the cap is the whole point of #3287, and it is what keeps the
    /// truncation signal meaningful: the caller's <c>limit</c> is applied to the MATCHING rows, so
    /// <c>truncated</c> reports that more matches exist. A filter applied to an already-capped page would
    /// report truncation of the UNFILTERED window instead — a different claim wearing the same field name.</para>
    /// </summary>
    private const string CollectionLogBody = """
        SELECT
            collector_name,
            collection_time,
            duration_ms,
            sql_duration_ms,
            duckdb_duration_ms,
            rows_collected,
            status,
            error_message,
            sql_open_ms,
            sql_drain_ms,
            watermark_ms,
            drain_rows_read,
            drain_bytes_read,
            drain_last_read_ms,
            target_session_id,
            sweep_peer_max_ms,
            plan_fetch_probe_ms,
            plan_fetch_target_ms,
            plan_fetch_write_ms,
            plan_fetch_ids_attempted,
            plan_fetch_probe_ids,
            text_fetch_probe_ms,
            text_fetch_target_ms,
            text_fetch_write_ms,
            text_fetch_ids_attempted,
            text_fetch_probe_ids,
            read_source
        FROM v_collection_log
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($5::text IS NULL OR collector_name = $5::text)
        AND   ($6::double precision IS NULL OR duration_ms >= $6::double precision)
        AND   ($7::text IS NULL OR status = UPPER($7::text))
        """;

    /// <summary>
    /// The DEFAULT ordering: newest first, which is what a caller asking "what has this server been doing"
    /// wants and what every shipped caller gets.
    ///
    /// <para>A whole statement rather than a spliced <c>ORDER BY</c> so the leading sort key stays a bare
    /// column. TimescaleDB's ordered <c>ChunkAppend</c> can walk chunks newest-first and stop as soon as the
    /// cap is met on <c>ORDER BY collection_time DESC LIMIT $4</c>; wrap that key in the CASE expression a
    /// single-statement form would need and it cannot, so the common unfiltered read would pay for a
    /// capability only the filtered one uses.</para>
    ///
    /// <para><c>duration_ms</c> is a tiebreak, not a ranking: runs inside one sweep share a
    /// <c>collection_time</c> to the second, and breaking those ties by cost puts the interesting one first
    /// instead of leaving the order to the scan.</para>
    /// </summary>
    public const string CollectionLogSql = CollectionLogBody + """

        ORDER BY collection_time DESC, duration_ms DESC NULLS LAST
        LIMIT $4
        """;

    /// <summary>
    /// The ordering a duration floor implies: slowest first.
    ///
    /// <para>#3287's third defect. A floor under newest-first ordering still cannot surface the tail — the
    /// cap takes the most RECENT matches, and the slow runs a caller is hunting are precisely the ones that
    /// are not recent. The filter and the ordering are therefore one decision, which is why
    /// <see cref="GetCollectionLogAsync"/> derives this from whether the floor was supplied rather than
    /// taking a separate flag a caller could set the wrong way.</para>
    ///
    /// <para><c>NULLS LAST</c> is belt-and-braces: a NULL <c>duration_ms</c> cannot satisfy the floor
    /// predicate, so no unmeasured run reaches this ordering. It is written anyway because Postgres sorts
    /// NULLs FIRST under <c>DESC</c>, so a later change that decoupled the two knobs would otherwise lead
    /// the slowest-first page with the rows that have no duration at all.</para>
    /// </summary>
    public const string CollectionLogSlowestFirstSql = CollectionLogBody + """

        ORDER BY duration_ms DESC NULLS LAST, collection_time DESC
        LIMIT $4
        """;

    /// <summary>
    /// Whether this server has EVER recorded a collector run, ignoring any window.
    /// <para>Exists so an empty log read can say which kind of nothing it found. "No runs in the last
    /// 24 hours" is true both of a quiet window and of a server that has never collected, and those
    /// need opposite responses from the caller -- widen the window, versus go find out why collection
    /// is not running. LIMIT 1 with no ordering, so it stops at the first row rather than scanning.</para>
    /// </summary>
    public const string HasAnyCollectionLogSql = $"""
        SELECT 1
        FROM v_collection_log
        WHERE server_id = $1
        AND   {CollectionCycleRow.NotCycleRowSql}
        LIMIT 1
        """;

    /// <summary>Runs <see cref="HasAnyCollectionLogSql"/>.</summary>
    public static async Task<bool> HasAnyCollectionLogAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(HasAnyCollectionLogSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>
    /// #8571: whether one collector has EVER recorded a run for this server, ignoring any window. An event-list tool that finds no rows
    /// asks it to tell a collector that never ran (not_collected, with the enable step) from one that ran and found nothing (empty).
    /// LIMIT 1 on <c>idx_collection_log_watermark (server_id, collector_name, collection_time DESC)</c>, so it stops at the first row.
    /// </summary>
    public const string CollectorEverRanSql = """
        SELECT 1
        FROM v_collection_log
        WHERE server_id = $1
        AND   collector_name = $2
        LIMIT 1
        """;

    /// <summary>Runs <see cref="CollectorEverRanSql"/>.</summary>
    public static async Task<bool> CollectorEverRanAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CollectorEverRanSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddNullableText(command, collectorName);
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>
    /// #11044: whether one collector has EVER recorded a <c>SUCCESS</c> run for this server, ignoring any window. A read with nothing stored asks
    /// it after <see cref="CollectorEverRanSql"/> found a run, to tell a collector whose every run failed (a timeout, an error) from one that ran
    /// and stored nothing. The plan: the inner query holds only the equality on (server_id, collector_name) and the ORDER BY collection_time
    /// DESC, the leading columns and the order of <c>idx_collection_log_watermark (server_id, collector_name, collection_time DESC)</c>, so each
    /// uncompressed chunk is an index scan of this one collector's rows newest first, and the chunks are appended newest first. OFFSET 0 keeps
    /// the status test out of the inner query, so no chunk can take <c>idx_collection_log_status_time (server_id, status, collection_time
    /// DESC)</c>, which walks every SUCCESS row of the server's other collectors. The outer LIMIT 1 stops at the first success, a healthy
    /// collector's newest row. A compressed chunk is segmented by (server_id, collector_name), so only this collector's segment is decompressed
    /// and no other collector's rows are read.
    /// </summary>
    public const string CollectorEverSucceededSql = """
        SELECT 1
        FROM
        (
            SELECT
                cl.status
            FROM v_collection_log AS cl
            WHERE cl.server_id = $1
            AND   cl.collector_name = $2
            ORDER BY
                cl.collection_time DESC
            OFFSET 0
        ) AS runs
        WHERE runs.status = 'SUCCESS'
        LIMIT 1
        """;

    /// <summary>Runs <see cref="CollectorEverSucceededSql"/>.</summary>
    public static async Task<bool> CollectorEverSucceededAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CollectorEverSucceededSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddNullableText(command, collectorName);
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>
    /// #8571: the number of log rows that match <see cref="GetCollectionLogAsync"/>'s filters in the window, uncapped, for the page's
    /// <c>runs_total</c>. Asked only when the over-fetch saw more rows than the limit, so a page that holds everything never pays for it.
    /// </summary>
    public const string CollectionLogCountSql = """
        SELECT COUNT(*)
        FROM v_collection_log
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   ($4::text IS NULL OR collector_name = $4::text)
        AND   ($5::double precision IS NULL OR duration_ms >= $5::double precision)
        AND   ($6::text IS NULL OR status = UPPER($6::text))
        """;

    /// <summary>Runs <see cref="CollectionLogCountSql"/>.</summary>
    public static async Task<long> CountCollectionLogAsync(
        NpgsqlDataSource postgres, int serverId, DateTime windowStartUtc, DateTime windowEndUtc,
        string? collectorName, double? minDurationMs, string? status, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CollectionLogCountSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, windowStartUtc);
        AddTimestamp(command, windowEndUtc);
        AddNullableText(command, string.IsNullOrWhiteSpace(collectorName) ? null : collectorName.Trim());
        AddNullableDouble(command, minDurationMs);
        AddNullableText(command, string.IsNullOrWhiteSpace(status) ? null : status.Trim());
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// Runs <see cref="CollectionLogSql"/>, or <see cref="CollectionLogSlowestFirstSql"/> when
    /// <paramref name="minDurationMs"/> is supplied. See <see cref="CollectionLogBody"/> for the window and
    /// filter semantics.
    ///
    /// <para>The ordering is DERIVED from the floor here rather than passed in. Two callers on two SKUs would
    /// each have to remember the coupling, and a caller that filtered without switching the order would get a
    /// page that looks like an answer and cannot contain the tail — so the coupling is structural.</para>
    ///
    /// <para><paramref name="collectorName"/> is matched EXACTLY, not by prefix or pattern. A name the store
    /// has never seen therefore returns zero rows, which the caller cannot distinguish from a quiet window on
    /// the row list alone; the tool's empty branch is what separates those two.</para>
    ///
    /// <para><paramref name="status"/> (#3869) is matched exactly too, case-insensitively, against the closed
    /// vocabulary in <c>EnumeratedCollectorDriver.CollectionLogStatuses</c>. Unlike the collector name, an
    /// unknown value is NOT this reader's problem: the tool refuses it by name before calling, because a
    /// closed set whose members the caller cannot see makes "no rows" an unreadable answer. Appended after
    /// the floor, like every filter before it, so no existing positional caller moved.</para>
    /// </summary>
    public static async Task<List<CollectionLogEntry>> GetCollectionLogAsync(
        NpgsqlDataSource postgres,
        int serverId,
        DateTime windowStartUtc,
        DateTime windowEndUtc,
        int maxRows,
        string? collectorName = null,
        double? minDurationMs = null,
        string? status = null,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<CollectionLogEntry>();
        await using var command = postgres.CreateCommand(
            minDurationMs is null ? CollectionLogSql : CollectionLogSlowestFirstSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, windowStartUtc);
        AddTimestamp(command, windowEndUtc);
        AddInt(command, maxRows);
        AddNullableText(command, string.IsNullOrWhiteSpace(collectorName) ? null : collectorName.Trim());
        AddNullableDouble(command, minDurationMs);
        AddNullableText(command, string.IsNullOrWhiteSpace(status) ? null : status.Trim());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(MapCollectionLogEntry(reader, 0));
        }

        return rows;
    }

    /// <summary>
    /// Maps one <see cref="CollectionLogBody"/> / <see cref="CollectionLogFleetBody"/> row to a
    /// <see cref="CollectionLogEntry"/>, starting at column <paramref name="i"/> — 0 for the per-server SELECT,
    /// whose 26 columns start at the first ordinal, and 1 for the fleet-wide SELECT (#4199), which reads
    /// <c>server_name</c> as its own leading column ahead of the same 26. Factored out of
    /// <see cref="GetCollectionLogAsync"/> so the fleet form (<see cref="GetCollectionLogFleetAsync"/>) cannot
    /// drift from the per-server column mapping by so much as one ordinal — the two SELECTs were kept
    /// column-for-column identical after the leading name for exactly this reason.
    /// </summary>
    private static CollectionLogEntry MapCollectionLogEntry(NpgsqlDataReader reader, int i) =>
        new(
            reader.GetString(i),
            reader.GetDateTime(i + 1),
            reader.IsDBNull(i + 2) ? null : Convert.ToDouble(reader.GetValue(i + 2)),
            reader.IsDBNull(i + 3) ? null : Convert.ToDouble(reader.GetValue(i + 3)),
            reader.IsDBNull(i + 4) ? null : Convert.ToDouble(reader.GetValue(i + 4)),
            reader.IsDBNull(i + 5) ? null : Convert.ToInt64(reader.GetValue(i + 5)),
            reader.IsDBNull(i + 6) ? null : reader.GetString(i + 6),
            reader.IsDBNull(i + 7) ? null : reader.GetString(i + 7),
            /* NULL on every row written before V108, and on every run whose path emits no split -
               both genuinely "not recorded", which is why these stay nullable rather than defaulting
               to zero. A zero here would claim a measured instant open. */
            reader.IsDBNull(i + 8) ? null : Convert.ToDouble(reader.GetValue(i + 8)),
            reader.IsDBNull(i + 9) ? null : Convert.ToDouble(reader.GetValue(i + 9)),
            reader.IsDBNull(i + 10) ? null : Convert.ToDouble(reader.GetValue(i + 10)),
            /* V109 (#2864). NULL means NOT RECORDED and no more: a row written before the rung, a path
               that emits no forensics (every per-database ENUMERATED collector - query_store, the
               Pg*Stats family - never sets the measured flag), or an abandon that fired before the
               counting reader was constructed. Do NOT read a NULL as 'old row'. DrainLastReadMs beside
               a 0 DrainRowsRead does mean nothing arrived; that pairing is the one safe inference. */
            reader.IsDBNull(i + 11) ? null : Convert.ToInt64(reader.GetValue(i + 11)),
            reader.IsDBNull(i + 12) ? null : Convert.ToInt64(reader.GetValue(i + 12)),
            reader.IsDBNull(i + 13) ? null : Convert.ToDouble(reader.GetValue(i + 13)),
            reader.IsDBNull(i + 14) ? null : Convert.ToInt32(reader.GetValue(i + 14)),
            reader.IsDBNull(i + 15) ? null : Convert.ToDouble(reader.GetValue(i + 15)),
            /* V110 (#2860). NULL means the run performed no deferred fetch - which is every collector
               but the plan/text-fetching ones, and ~78% of even those runs, since a fetch only runs when
               the probe finds something missing. Read raw rather than pre-divided into ms-per-id: the
               rate is the interesting number (31.65 ms/id measured on production's cold plans against
               ~1.6 on #2806's hot ones), but there are three useful rates over these five figures and
               blessing one in the record would hide the others. The consumer divides. */
            reader.IsDBNull(i + 16) ? null : Convert.ToDouble(reader.GetValue(i + 16)),
            reader.IsDBNull(i + 17) ? null : Convert.ToDouble(reader.GetValue(i + 17)),
            reader.IsDBNull(i + 18) ? null : Convert.ToDouble(reader.GetValue(i + 18)),
            reader.IsDBNull(i + 19) ? null : Convert.ToInt64(reader.GetValue(i + 19)),
            reader.IsDBNull(i + 20) ? null : Convert.ToInt64(reader.GetValue(i + 20)),
            reader.IsDBNull(i + 21) ? null : Convert.ToDouble(reader.GetValue(i + 21)),
            reader.IsDBNull(i + 22) ? null : Convert.ToDouble(reader.GetValue(i + 22)),
            reader.IsDBNull(i + 23) ? null : Convert.ToDouble(reader.GetValue(i + 23)),
            reader.IsDBNull(i + 24) ? null : Convert.ToInt64(reader.GetValue(i + 24)),
            reader.IsDBNull(i + 25) ? null : Convert.ToInt64(reader.GetValue(i + 25)),
            reader.IsDBNull(i + 26) ? null : reader.GetString(i + 26));

    /// <summary>One <see cref="CollectionLogEntry"/> plus which server it came from — the fleet-wide row shape
    /// (#4199), needed only because <see cref="GetCollectionLogFleetAsync"/> merges runs across every enabled
    /// server into one ranked page and the per-server record carries no server identity of its own.</summary>
    public sealed record FleetCollectionLogEntry(string ServerName, CollectionLogEntry Entry);

    /// <summary>
    /// The FLEET-WIDE form of <see cref="CollectionLogBody"/> (#4199): the same per-run log, across EVERY
    /// ENABLED server at once, each row carrying which server it came from. $1 window start, $2 window end
    /// (naive UTC), $3 row cap, $4 collector name or NULL, $5 duration floor or NULL, $6 status or NULL.
    ///
    /// <para>Scoped to enabled servers by joining <c>servers</c> — the SAME population
    /// <see cref="DarlingServerResolver"/> resolves a name against — rather than adding a predicate of its own,
    /// so the two can never disagree about which servers are in scope. That join is also what excludes the
    /// fleet-MAINTENANCE sentinel row (<c>server_id = 0</c>), which the registry deliberately never contains
    /// (see <see cref="DarlingServerResolver.ResolveOrErrorWithFleetSentinelAsync"/>): a fleet-wide page of
    /// ordinary collector runs is not that sentinel's maintenance run-records, and no extra predicate is needed
    /// to keep the two apart.</para>
    ///
    /// <para>Column-for-column identical to <see cref="CollectionLogBody"/> after its own leading
    /// <c>server_name</c>, so <see cref="MapCollectionLogEntry"/> reads both with one mapping.</para>
    /// </summary>
    private const string CollectionLogFleetBody = """
        SELECT
            cl.server_name,
            cl.collector_name,
            cl.collection_time,
            cl.duration_ms,
            cl.sql_duration_ms,
            cl.duckdb_duration_ms,
            cl.rows_collected,
            cl.status,
            cl.error_message,
            cl.sql_open_ms,
            cl.sql_drain_ms,
            cl.watermark_ms,
            cl.drain_rows_read,
            cl.drain_bytes_read,
            cl.drain_last_read_ms,
            cl.target_session_id,
            cl.sweep_peer_max_ms,
            cl.plan_fetch_probe_ms,
            cl.plan_fetch_target_ms,
            cl.plan_fetch_write_ms,
            cl.plan_fetch_ids_attempted,
            cl.plan_fetch_probe_ids,
            cl.text_fetch_probe_ms,
            cl.text_fetch_target_ms,
            cl.text_fetch_write_ms,
            cl.text_fetch_ids_attempted,
            cl.text_fetch_probe_ids,
            cl.read_source
        FROM v_collection_log cl
        JOIN servers s ON s.server_id = cl.server_id AND s.is_enabled
        WHERE cl.collection_time > $1
        AND   cl.collection_time <= $2
        AND   ($4::text IS NULL OR cl.collector_name = $4::text)
        AND   ($5::double precision IS NULL OR cl.duration_ms >= $5::double precision)
        AND   ($6::text IS NULL OR cl.status = UPPER($6::text))
        """;

    /// <summary>Fleet-wide newest-first — see <see cref="CollectionLogSql"/>, its per-server twin.</summary>
    public const string CollectionLogFleetSql = CollectionLogFleetBody + """

        ORDER BY cl.collection_time DESC, cl.duration_ms DESC NULLS LAST
        LIMIT $3
        """;

    /// <summary>Fleet-wide slowest-first, when a duration floor is supplied — see
    /// <see cref="CollectionLogSlowestFirstSql"/>, its per-server twin.</summary>
    public const string CollectionLogFleetSlowestFirstSql = CollectionLogFleetBody + """

        ORDER BY cl.duration_ms DESC NULLS LAST, cl.collection_time DESC
        LIMIT $3
        """;

    /// <summary>
    /// #8571: the fleet twin of <see cref="CollectionLogCountSql"/>: the log rows that match <see cref="CollectionLogFleetBody"/>'s
    /// filters in the window across the same enabled servers (the same <c>servers</c> join), uncapped, for the fleet page's
    /// <c>runs_total</c>. Asked only when the over-fetch saw more rows than the limit. $1 window start, $2 window end, $3 collector
    /// name or NULL, $4 duration floor or NULL, $5 status or NULL.
    /// </summary>
    public const string CollectionLogFleetCountSql = """
        SELECT COUNT(*)
        FROM v_collection_log cl
        JOIN servers s ON s.server_id = cl.server_id AND s.is_enabled
        WHERE cl.collection_time > $1
        AND   cl.collection_time <= $2
        AND   ($3::text IS NULL OR cl.collector_name = $3::text)
        AND   ($4::double precision IS NULL OR cl.duration_ms >= $4::double precision)
        AND   ($5::text IS NULL OR cl.status = UPPER($5::text))
        """;

    /// <summary>Runs <see cref="CollectionLogFleetCountSql"/>.</summary>
    public static async Task<long> CountCollectionLogFleetAsync(
        NpgsqlDataSource postgres, DateTime windowStartUtc, DateTime windowEndUtc,
        string? collectorName, double? minDurationMs, string? status, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(CollectionLogFleetCountSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddTimestamp(command, windowStartUtc);
        AddTimestamp(command, windowEndUtc);
        AddNullableText(command, string.IsNullOrWhiteSpace(collectorName) ? null : collectorName.Trim());
        AddNullableDouble(command, minDurationMs);
        AddNullableText(command, string.IsNullOrWhiteSpace(status) ? null : status.Trim());
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>Whether ANY enabled server has EVER recorded a collector run — the fleet-wide
    /// <see cref="HasAnyCollectionLogSql"/>, used the same way: to tell a genuinely quiet fleet-wide window
    /// from a fleet that has never once collected (every server newly added, or the service never started).
    /// #5735: the skipped-slots row is not a collector run, so the predicate leaves it out; <c>NotCycleRowSql</c> starts with
    /// the column name, so the <c>cl.</c> in front qualifies it. The walk stops at the first collector row, which a fleet
    /// that has ever collected has, so the added filter does not lengthen it in practice.
    /// </summary>
    public const string HasAnyCollectionLogFleetSql = $"""
        SELECT 1
        FROM v_collection_log cl
        JOIN servers s ON s.server_id = cl.server_id AND s.is_enabled
        WHERE cl.{CollectionCycleRow.NotCycleRowSql}
        LIMIT 1
        """;

    /// <summary>Runs <see cref="HasAnyCollectionLogFleetSql"/>.</summary>
    public static async Task<bool> HasAnyCollectionLogFleetAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(HasAnyCollectionLogFleetSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>
    /// Runs <see cref="CollectionLogFleetSql"/>, or <see cref="CollectionLogFleetSlowestFirstSql"/> when
    /// <paramref name="minDurationMs"/> is supplied — the fleet-wide twin of <see cref="GetCollectionLogAsync"/>,
    /// same filter and ordering rules, merged across every enabled server instead of scoped to one.
    /// </summary>
    public static async Task<List<FleetCollectionLogEntry>> GetCollectionLogFleetAsync(
        NpgsqlDataSource postgres,
        DateTime windowStartUtc,
        DateTime windowEndUtc,
        int maxRows,
        string? collectorName = null,
        double? minDurationMs = null,
        string? status = null,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<FleetCollectionLogEntry>();
        await using var command = postgres.CreateCommand(
            minDurationMs is null ? CollectionLogFleetSql : CollectionLogFleetSlowestFirstSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddTimestamp(command, windowStartUtc);
        AddTimestamp(command, windowEndUtc);
        AddInt(command, maxRows);
        AddNullableText(command, string.IsNullOrWhiteSpace(collectorName) ? null : collectorName.Trim());
        AddNullableDouble(command, minDurationMs);
        AddNullableText(command, string.IsNullOrWhiteSpace(status) ? null : status.Trim());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverName = reader.GetString(0);
            rows.Add(new FleetCollectionLogEntry(serverName, MapCollectionLogEntry(reader, 1)));
        }

        return rows;
    }

    /// <summary>
    /// Waiting-task total wait duration per wait type, bucketed (#7877, #7904, #7974). The inner CTE keeps the per-collection total
    /// exactly as the un-bucketed read computed it (the wait type's summed duration in ONE collection); the outer read averages those
    /// per-collection totals over EVERY collection that ran in the bucket, a collection in which the wait type was absent counting as 0, so
    /// a wait type present in 1 of 60 collections reads 1/60 of one present in all 60. The run count M is the bucket's SUCCESS runs of the
    /// <c>waiting_tasks</c> collector in <c>v_collection_log</c> (a collector that ran and found nothing waiting writes no row but does log
    /// a run); where the log holds fewer runs than the series has rows (a log older than the data, a run stamped a moment into the next
    /// bucket) M is the rows' own count, so a mean is never taken over fewer collections than it was seen in. The largest single collection
    /// is the peak and <c>collection_count</c> is M. Grouped on <c>rtrim(wait_type)</c>, so a wait stored with and without the
    /// trailing space the collector trimmed from #4884 on is one series under the clean name.
    /// $1 server_id, $2 window start, $3 window end (naive UTC), $4 bucket width minutes, $5 the ignored wait types as one <c>text[]</c>
    /// (<see cref="AddIgnoredWaitTypes"/>). The first bucket is clamped to $2.
    /// </summary>
    public const string WaitingTaskTrendSql = $$"""
        WITH per_collection AS
        (
            SELECT
                collection_time,
                rtrim(wait_type) AS wait_type,
                CAST(SUM(wait_duration_ms) AS bigint) AS total_wait_ms
            FROM waiting_tasks
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   wait_type IS NOT NULL
            AND   upper(rtrim(wait_type)) <> ALL($5)
            AND   wait_type NOT LIKE '%SP_SERVER_DIAGNOSTICS%'
            GROUP BY
                collection_time,
                rtrim(wait_type)
        ),
        bucketed AS
        (
            SELECT
                GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                wait_type,
                SUM(total_wait_ms) AS sum_wait_ms,
                MAX(total_wait_ms) AS peak_wait_ms,
                COUNT(*) AS present_count
            FROM per_collection
            GROUP BY
                1, wait_type
        ),
        runs AS
        (
            SELECT
                GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                COUNT(*) AS run_count
            FROM v_collection_log
            WHERE server_id = $1
            AND   collector_name = 'waiting_tasks'
            AND   status = 'SUCCESS'
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY
                1
        )
        SELECT
            b.bucket_start,
            b.wait_type,
            CAST(ROUND(b.sum_wait_ms / GREATEST(COALESCE(r.run_count, 0), b.present_count)) AS bigint) AS avg_wait_ms,
            b.peak_wait_ms,
            CAST(GREATEST(COALESCE(r.run_count, 0), b.present_count) AS bigint) AS collection_count
        FROM bucketed AS b
        LEFT JOIN runs AS r
            ON r.bucket_start = b.bucket_start
        ORDER BY
            b.bucket_start, b.wait_type
        """;

    /// <summary>How many wait types the window holds: the series count the bucket width is sized for (#7904). Same filters as <see cref="WaitingTaskTrendSql"/>.
    /// $1 server_id, $2 start, $3 end (naive UTC), $4 the ignored wait types as one <c>text[]</c> (<see cref="AddIgnoredWaitTypes"/>).</summary>
    public const string WaitingTaskSeriesCountSql = """
        SELECT COUNT(DISTINCT rtrim(wait_type))
        FROM waiting_tasks
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   wait_type IS NOT NULL
        AND   upper(rtrim(wait_type)) <> ALL($4)
        AND   wait_type NOT LIKE '%SP_SERVER_DIAGNOSTICS%'
        """;

    /// <summary>#11474: the idle waits the trend leaves out, bound as one <c>text[]</c> (upper case, as the clean wait names are stored). It is
    /// <see cref="IgnoredWaitDefaults.All"/>, the list wait statistics ignores at collection, so a row stored before an entry was added is
    /// still hidden, and the two reads cannot drift. The sp_server_diagnostics match is in the SQL text.</summary>
    private static readonly string[] TrendIgnoredWaitTypes = IgnoredWaitDefaults.All.Select(w => w.ToUpperInvariant()).ToArray();

    private static void AddIgnoredWaitTypes(NpgsqlCommand command) =>
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = TrendIgnoredWaitTypes });

    /// <summary>
    /// Whether the waiting-task collector has EVER sampled this server, ignoring any window.
    /// <para>Separates an all-clear from missing data. Of the two, the wrong answer here is the
    /// REASSURING one: "nothing was waiting" stops a caller looking, where "never collected" sends them
    /// to check the collector. LIMIT 1, so it stops at the first row.</para>
    /// </summary>
    public const string HasAnyWaitingTaskSampleSql = """
        SELECT 1
        FROM waiting_tasks
        WHERE server_id = $1
        LIMIT 1
        """;

    /// <summary>Runs <see cref="HasAnyWaitingTaskSampleSql"/>.</summary>
    public static async Task<bool> HasAnyWaitingTaskSampleAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(HasAnyWaitingTaskSampleSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is not null;
    }

    /// <summary>Runs <see cref="WaitingTaskSeriesCountSql"/>.</summary>
    public static async Task<int> CountWaitingTaskSeriesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(WaitingTaskSeriesCountSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddIgnoredWaitTypes(command);
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken) ?? 0);
    }

    /// <summary>Runs <see cref="WaitingTaskTrendSql"/> at <paramref name="bucketMinutes"/>.</summary>
    public static async Task<List<CurrentWaitsWaitPoint>> GetWaitingTaskTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<CurrentWaitsWaitPoint>();
        await using var command = postgres.CreateCommand(WaitingTaskTrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddInt(command, bucketMinutes);
        AddIgnoredWaitTypes(command);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new CurrentWaitsWaitPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.GetInt64(4)));
        }

        return rows;
    }

    /// <summary>
    /// Blocked-session count per database per collection, for one server over an explicit window.
    /// <para>A session is blocked when a waiting task of it has <c>blocking_session_id > 0</c> AND
    /// <c>blocking_session_id &lt;> session_id</c>: a parallel query's exchange threads wait on their OWN session
    /// (<c>intra_query_parallelism</c>), which is not blocking (#7577). The count is DISTINCT sessions, not tasks, so a
    /// session with several blocked threads is one blocked session. The optional database filter is kept from the viewer's read
    /// rather than dropped for a simpler signature: on a busy instance one database usually owns the
    /// blocking, and a series that cannot be narrowed to it answers a different question from the one the
    /// viewer answers. $1 server_id, $2 start, $3 end (naive UTC), $4 the databases as one <c>text[]</c> (#5244): SQL NULL
    /// is every database, otherwise the series is limited to the named ones (<see cref="DatabaseFilter.Clause"/>, so one name
    /// and several are the same statement text).</para>
    /// <para>#7974: bucketed, the figure is the database's blocked sessions summed over the bucket and divided by EVERY collection that ran
    /// in it (a collection with nothing blocked for the database counts 0), by the same run count <see cref="WaitingTaskTrendSql"/> uses
    /// and with the same floor. $5 is the bucket width in minutes.</para>
    /// </summary>
    public static readonly string BlockedSessionTrendSql = $$"""
        WITH per_collection AS
        (
            SELECT
                collection_time,
                database_name,
                COUNT(DISTINCT session_id) AS blocked_count
            FROM waiting_tasks
            WHERE server_id = $1
            AND   blocking_session_id > 0
            AND   blocking_session_id <> session_id
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   database_name IS NOT NULL
            {{DatabaseFilter.All.Clause("database_name", 4)}}
            GROUP BY
                collection_time,
                database_name
        ),
        bucketed AS
        (
            SELECT
                GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                database_name,
                SUM(blocked_count) AS sum_blocked_count,
                MAX(blocked_count) AS peak_blocked_count,
                COUNT(*) AS present_count
            FROM per_collection
            GROUP BY
                1, database_name
        ),
        runs AS
        (
            SELECT
                GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                COUNT(*) AS run_count
            FROM v_collection_log
            WHERE server_id = $1
            AND   collector_name = 'waiting_tasks'
            AND   status = 'SUCCESS'
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY
                1
        )
        SELECT
            b.bucket_start,
            b.database_name,
            CAST(b.sum_blocked_count AS double precision) / GREATEST(COALESCE(r.run_count, 0), b.present_count) AS avg_blocked_count,
            b.peak_blocked_count,
            CAST(GREATEST(COALESCE(r.run_count, 0), b.present_count) AS bigint) AS collection_count
        FROM bucketed AS b
        LEFT JOIN runs AS r
            ON r.bucket_start = b.bucket_start
        ORDER BY
            b.bucket_start, b.database_name
        """;

    /// <summary>How many databases have blocked sessions in the window under the same filter: the blocked series' share of the series count the
    /// bucket width is sized for (#7904). $1 server_id, $2 start, $3 end (naive UTC), $4 the databases.</summary>
    public static readonly string BlockedSessionSeriesCountSql = $$"""
        SELECT COUNT(DISTINCT database_name)
        FROM waiting_tasks
        WHERE server_id = $1
        AND   blocking_session_id > 0
        AND   blocking_session_id <> session_id
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   database_name IS NOT NULL
        {{DatabaseFilter.All.Clause("database_name", 4)}}
        """;

    /// <summary>Runs <see cref="BlockedSessionSeriesCountSql"/>.</summary>
    public static async Task<int> CountBlockedSessionSeriesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(BlockedSessionSeriesCountSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddDatabases(command, databases);
        return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken) ?? 0);
    }

    /// <summary>
    /// <see cref="BlockedSessionTrendSql"/> over a SET of databases (#5244): <paramref name="databases"/> empty
    /// (<see cref="DatabaseFilter.All"/>) is every database, otherwise only the named databases' blocked sessions are counted,
    /// bucketed to <paramref name="bucketMinutes"/> (#7877, #7904).
    /// </summary>
    public static async Task<List<CurrentWaitsBlockedPoint>> GetBlockedSessionTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        DatabaseFilter databases, int bucketMinutes, CancellationToken cancellationToken = default)
    {
        var rows = new List<CurrentWaitsBlockedPoint>();
        await using var command = postgres.CreateCommand(BlockedSessionTrendSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddDatabases(command, databases);
        AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new CurrentWaitsBlockedPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? 0 : reader.GetDouble(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.GetInt64(4)));
        }

        return rows;
    }

    /// <summary>
    /// Blocking-duration aggregate per minute, the viewer's Blocking Stats read verbatim.
    /// <para>XE blocked-process reports are the primary source and the DMV snapshot is the fallback, and
    /// the fallback contributes ONLY when the XE source has no rows in the window (for the chosen databases, when filtered). Mixing them
    /// would double-count the same incident from two captures, so it is a fallback and never a union.
    /// $1 server_id, $2 start, $3 end (naive UTC). $4 is the <see cref="EventWindowFloor"/> for $2 — both
    /// tables are hypertables partitioned on <c>collection_time</c>, which this event-time window alone
    /// gives the planner nothing to exclude a chunk on (#4229); the floor lets it skip every chunk older
    /// than the window, without being able to drop a row (an event is collected after it happens).</para>
    /// <para>$5 is the databases as one <c>text[]</c> (#5244, <see cref="DatabaseFilter.Clause"/>): SQL NULL is every database,
    /// otherwise BOTH arms count only the named databases' rows, and the rule above is read over those rows: the DMV fallback
    /// is taken only when the XE source has no row for the CHOSEN databases (<c>NOT EXISTS (SELECT 1 FROM bpr)</c> over the
    /// filtered <c>bpr</c>), exactly as the desktop's blocking reads and <c>get_blocking_trend</c> choose, so the tools answer
    /// from one source for one filter and the two sources are never mixed. The unfiltered series is exactly what it was.</para>
    /// <para>Both arms leave out a parallel query waiting on itself (<see cref="BlockingWaits.NotSelfWaitSql"/>, #6645, #6705),
    /// as <c>get_blocking_trend</c> does, so the count and the severity reconcile; the DMV fallback is taken when the FILTERED XE
    /// arm is empty.</para>
    /// </summary>
    public static readonly string BlockingDurationStatsSql = $$"""
        WITH bpr AS (
            SELECT
                DATE_TRUNC('minute', event_time) AS bucket,
                COUNT(*) AS event_count,
                CAST(SUM(wait_time_ms) AS bigint) AS total_duration_ms,
                MAX(wait_time_ms) AS max_duration_ms,
                CAST(AVG(wait_time_ms) AS double precision) AS avg_duration_ms,
                'blocked-process-report' AS source
            FROM v_blocked_process_reports
            WHERE server_id = $1 AND event_time > $2 AND event_time <= $3
            AND   collection_time >= $4
            {{DatabaseFilter.All.Clause("database_name", 5)}}
            AND   {{BlockingWaits.NotSelfWaitSql}}
            GROUP BY DATE_TRUNC('minute', event_time)
        ),
        dmv AS (
            SELECT
                DATE_TRUNC('minute', event_time) AS bucket,
                COUNT(*) AS event_count,
                CAST(SUM(wait_time_ms) AS bigint) AS total_duration_ms,
                MAX(wait_time_ms) AS max_duration_ms,
                CAST(AVG(wait_time_ms) AS double precision) AS avg_duration_ms,
                'DMV snapshot' AS source
            FROM v_dmv_blocking_snapshots
            WHERE server_id = $1 AND event_time > $2 AND event_time <= $3
            AND   collection_time >= $4
            {{DatabaseFilter.All.Clause("database_name", 5)}}
            AND   {{BlockingWaits.NotSelfWaitSql}}
            GROUP BY DATE_TRUNC('minute', event_time)
        )
        SELECT bucket, event_count, total_duration_ms, max_duration_ms, avg_duration_ms, source FROM bpr
        UNION ALL
        SELECT bucket, event_count, total_duration_ms, max_duration_ms, avg_duration_ms, source FROM dmv WHERE NOT EXISTS (SELECT 1 FROM bpr)
        ORDER BY bucket
        """;

    /// <param name="Source">Which arm answered (#5244): "blocked-process-report" or "DMV snapshot", the tags <c>get_blocking</c> rows carry.</param>
    public sealed record BlockingDurationStatsRow(
        DateTime Time, long EventCount, long TotalDurationMs, long MaxDurationMs, double AvgDurationMs, string? Source = null);

    /// <summary>Runs <see cref="BlockingDurationStatsSql"/> over every database.</summary>
    public static Task<List<BlockingDurationStatsRow>> GetBlockingDurationStatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default) =>
        GetBlockingDurationStatsAsync(postgres, serverId, startUtc, endUtc, DatabaseFilter.All, cancellationToken);

    /// <summary>
    /// <see cref="BlockingDurationStatsSql"/> over a SET of databases (#5244): <paramref name="databases"/> empty
    /// (<see cref="DatabaseFilter.All"/>) is every database, otherwise only the named databases' blocking events are bucketed.
    /// </summary>
    public static async Task<List<BlockingDurationStatsRow>> GetBlockingDurationStatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        var rows = new List<BlockingDurationStatsRow>();
        await using var command = postgres.CreateCommand(BlockingDurationStatsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddTimestamp(command, EventWindowFloor.For(startUtc));
        AddDatabases(command, databases);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new BlockingDurationStatsRow(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
                reader.IsDBNull(2) ? 0 : Convert.ToInt64(reader.GetValue(2)),
                reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
                reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
                reader.IsDBNull(5) ? null : reader.GetString(5)));
        }

        return rows;
    }

    /// <summary>
    /// The raw deadlock graphs in the window, for severity aggregation.
    /// <para>Windowed, ordered and bucketed on deadlock_time -- when the deadlock happened, not when we picked
    /// it up -- so it reconciles with the deadlock count trend. $1 server_id, $2 start, $3 end (naive UTC),
    /// $4 the <see cref="EventWindowFloor"/> for $2 (no upper bound, so a late-collected deadlock still counts).</para>
    /// </summary>
    public const string DeadlockSeverityGraphsSql = """
        SELECT
            deadlock_time,
            deadlock_graph_xml
        FROM v_deadlocks
        WHERE server_id = $1
        AND   deadlock_time > $2
        AND   deadlock_time <= $3
        AND   collection_time >= $4
        ORDER BY deadlock_time
        """;

    /// <summary>Runs <see cref="DeadlockSeverityGraphsSql"/>, returning graphs for the shared aggregator.</summary>
    public static async Task<List<(DateTime? DeadlockTime, string? Xml)>> GetDeadlockGraphsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<(DateTime? DeadlockTime, string? Xml)>();
        await using var command = postgres.CreateCommand(DeadlockSeverityGraphsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
        AddTimestamp(command, EventWindowFloor.For(startUtc));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add((
                reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                reader.IsDBNull(1) ? null : reader.GetString(1)));
        }

        return rows;
    }

    private static void AddInt(NpgsqlCommand command, int value) =>
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = value });

    private static void AddText(NpgsqlCommand command, string value) =>
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = value ?? "" });

    /// <summary>#5245: binds the chosen databases as the ONE <c>text[]</c> parameter the list predicate
    /// (<c>$n::text[] IS NULL OR database_name = ANY($n)</c>) reads: SQL NULL for every database.</summary>
    private static void AddDatabases(NpgsqlCommand command, DatabaseFilter databases) =>
        command.Parameters.Add(databases.Parameter());

    /// <summary>Binds a nullable text filter (a null value binds SQL NULL, activating the read's
    /// <c>$N::text IS NULL OR ...</c> "no filter" branch).</summary>
    private static void AddNullableText(NpgsqlCommand command, string? value) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)value ?? DBNull.Value });

    /// <summary>Binds a nullable numeric floor (a null value binds SQL NULL, activating the read's
    /// <c>$N::double precision IS NULL OR ...</c> "no filter" branch).</summary>
    private static void AddNullableDouble(NpgsqlCommand command, double? value) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Double, Value = (object?)value ?? DBNull.Value });

    /// <summary>Binds a naive-UTC timestamp: Kind=Unspecified maps to the store's <c>timestamp without
    /// time zone</c> columns (a Kind=Utc DateTime maps to timestamptz and throws since Npgsql 6.0).</summary>
    private static void AddTimestamp(NpgsqlCommand command, DateTime value) =>
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) });
}

/// <summary>
/// One collector's 7-day health roll-up with its health band — a faithful service-side port of the
/// viewer's <c>CollectorHealthRow</c> (itself Lite's), carrying just the fields the MCP
/// get_collection_health tool surfaces plus the computed <see cref="HealthStatus"/> / failure rate.
/// <see cref="HealthStatus"/> delegates to the shared <see cref="CollectorHealthClassifier"/> in
/// PerformanceMonitor.Common (#1573), so this service, Lite, and the viewer band identically and cannot
/// drift; it resolves the collector's cadence from the shared <see cref="CollectorScheduleDefaults"/> so a
/// healthy DAILY collector is no longer flagged stale/failing on the frequent-collector thresholds.
/// <see cref="DateTime.UtcNow"/> arithmetic is correct against the store's naive-UTC timestamps because
/// both are UTC instants (tick subtraction ignores Kind).
/// </summary>
internal sealed class CollectorHealth
{
    public string CollectorName { get; set; } = "";
    public long TotalRuns { get; set; }
    public long SuccessCount { get; set; }
    public long ErrorCount { get; set; }
    public double AvgDurationMs { get; set; }

    /// <summary>
    /// The single worst run in the window (#2460). A FACT, never a decision input: one pathological
    /// cycle would otherwise make a collector read as permanently terrible for seven days. Its job is
    /// to sit beside <see cref="P95DurationMs"/> — when the two agree the tail is routine, and when the
    /// max towers over the p95 the max was a one-off.
    /// </summary>
    public double MaxDurationMs { get; set; }

    /// <summary>
    /// The 95th-percentile run in the window (#2460) — what a HEAVY run of this collector costs, as
    /// opposed to what its runs cost on average. The number the sweep's peak-cycle arithmetic is built
    /// from (via <see cref="SweepPressureClassifier.PeakRunMs"/>), because a mean over a bimodal
    /// collector describes neither of its populations.
    /// </summary>
    public double P95DurationMs { get; set; }

    /// <summary>
    /// #5810: true when <see cref="P95DurationMs"/> is the upper bound of a log-spaced duration bucket (the rollup read's
    /// histogram, up to about 47% above the exact p95) rather than the exact value. The peak-cycle arithmetic then charges
    /// the bucket's lower bound (<see cref="CollectionLogHourly.P95FloorMs"/>), the smallest value the exact p95 can have.
    /// </summary>
    public bool P95Bucketed { get; set; }

    /// <summary>#5810 review: the p95 the sweep's peak-cycle arithmetic charges: <see cref="P95DurationMs"/> when exact,
    /// its bucket's lower bound when <see cref="P95Bucketed"/>.</summary>
    public double P95ChargedMs => P95Bucketed ? CollectionLogHourly.P95FloorMs(P95DurationMs) : P95DurationMs;

    public DateTime? LastSuccessTime { get; set; }
    public DateTime? LastRunTime { get; set; }
    public string? LastError { get; set; }
    public DateTime? LastErrorTime { get; set; }
    public long PermissionDeniedCount { get; set; }

    /// <summary>
    /// The newest PERMISSIONS instant in the window (#3010) — what dates <see cref="LastError"/>.
    /// Distinct from <see cref="LastErrorTime"/>, a MAX over ERROR and PERMISSIONS together, which
    /// therefore cannot answer whether the last thing that happened here was a refusal. Null when the
    /// window holds no denial.
    /// </summary>
    public DateTime? LastDeniedTime { get; set; }
    /// <summary>1s lock-timeout yields (#1805) — deliberate, benign, counted apart from errors.</summary>
    public long YieldCount { get; set; }

    /// <summary>
    /// Runs skipped because a PostgreSQL extension the collector declares is not installed (#3240) — the
    /// <c>EXTENSION_MISSING</c> status split out of PERMISSIONS so an uninstalled optional extension bands
    /// apart from a grant problem. Deliberately NOT part of <see cref="PermissionDeniedCount"/> or
    /// <see cref="LastDeniedTime"/>: those feed <see cref="DeniedSinceLastSuccess"/>, whose sentence is
    /// about grants, and folding these in would resurrect the exact conflation the status split ends.
    /// Always 0 for SQL Server collectors.
    /// </summary>
    public long ExtensionMissingCount { get; set; }

    /// <summary>
    /// Runs recorded <c>SESSION_MISSING</c> (#3754): the XE session the collector reads was missing or could
    /// not be created, so nothing was read. Counted apart from <see cref="ErrorCount"/> because it is not
    /// an input to <see cref="HealthStatus"/> - the capture-down story belongs to the self-alert - and
    /// apart from <see cref="PermissionDeniedCount"/> because a missing session is not a grant. Fed with
    /// the error count to <see cref="OutputFinding"/> as the runs that could not read; before this the
    /// status reached this surface as <see cref="TotalRuns"/> and nothing else. Always 0 for a collector
    /// that reads no XE session.
    /// </summary>
    public long SessionMissingCount { get; set; }

    /* ── Regressed from productive (#3819) ────────────────────────────────────────────────────────
       A named skip on a collector that had been producing is a different fact from the same status on
       one that never has. These three columns are what tells them apart; the predicate and the
       sentence below are composed from the shared classifier so no surface can answer differently. */

    /// <summary>
    /// The status the collector is reporting NOW — its newest run's (<c>current_status</c>). Display
    /// text for <see cref="RegressedFinding"/> and nothing else: <see cref="HealthStatus"/> reads the
    /// window's COUNTS, never one row's word. Null on a surface that does not project it, which makes
    /// the finding null rather than a sentence with a hole in it.
    /// </summary>
    public string? CurrentStatus { get; set; }

    /// <summary>
    /// The newest run whose status was NOT one of <c>CollectorRuntimePrecondition.NamedSkipStatuses</c>
    /// (<c>last_non_skip_time</c>) — the instant the current skip streak began after. Null when every
    /// run in the window was a skip, which is the never-produced-here case the benign band already
    /// describes correctly.
    /// </summary>
    public DateTime? LastNonSkipTime { get; set; }

    /// <summary>
    /// The newest run that stored anything (<c>last_productive_time</c>) — off the same
    /// <c>rows_collected > 0</c> test as <see cref="RunsWithRows"/>, so productive means one thing on
    /// this row. Its ORDER against <see cref="LastNonSkipTime"/> is what makes a regression a
    /// regression rather than two unrelated facts.
    /// </summary>
    public DateTime? LastProductiveTime { get; set; }

    /// <summary>
    /// Whether this collector WAS producing rows and now reports a named skip every cycle (#3819) — the
    /// distinction <see cref="HealthStatus"/> could not make on its own, because the benign skip bands
    /// are gated on the window holding no success and a regressed collector's window holds its
    /// productive days. Its own member rather than an expression at the call site for the reason
    /// <see cref="DeniedSinceLastSuccess"/> is one: every surface derives it from the one shared
    /// predicate instead of each writing the comparison out.
    /// </summary>
    public bool RegressedFromProductive => CollectorHealthClassifier.RegressedFromProductive(
        LastRunTime, LastNonSkipTime, LastProductiveTime);

    /// <summary>
    /// The sentence a regressed collector carries, or null when it is not one (#3819). Composed from
    /// the shared formatter, like <see cref="OutputFinding"/> above, so no consumer re-derives it
    /// differently. <see cref="RowsStored"/> is the count it reports: on a regressed row that figure is
    /// entirely pre-regression, because a named skip stores nothing.
    /// </summary>
    public string? RegressedFinding => RegressedFromProductive
        ? CollectorHealthClassifier.FormatRegressedFromProductiveFinding(
            RowsStored, LastNonSkipTime, CurrentStatus)
        : null;

    /* ── Produced then stopped (#3885) ────────────────────────────────────────────────────────────
       The second regression class, and the one #3819 could not see: not a skip word but a SUCCESS
       storing nothing, run after run, on a collector that had been productive. job_history sat
       HEALTHY like that on 41 of 43 servers of the largest production store for up to a fortnight. */

    /// <summary>
    /// How many runs, counting back from the newest, were SUCCESS with zero rows and nothing else
    /// (<c>trailing_zero_row_success_runs</c>). EXACT on this per-server read, which resolves it off the
    /// ranked subquery #3819 already added; the fleet twin sets it from
    /// <see cref="CollectorHealthClassifier.EstimateTrailingZeroRowSuccessRuns"/> instead, because that
    /// statement has no subquery to rank and #3735's statement-timeout headroom is not spent on one.
    /// 0 on a surface that does not project it, which keeps <see cref="ProducedThenStopped"/> false
    /// rather than making a claim from an absence.
    /// </summary>
    public long TrailingZeroRowSuccessRuns { get; set; }

    /// <summary>
    /// #7242: the newest run that was NOT a zero-row SUCCESS (<c>last_zero_row_streak_break_time</c>), the instant the quiet streak
    /// began after. Set by the fleet read only, where it is the lower bound of the exact run count taken for an activity collector
    /// whose last productive run is older than the quiet bar (<see cref="CollectorHealthClassifier.NeedsObservedQuietRuns"/>).
    /// </summary>
    internal DateTime? LastZeroRowStreakBreakTime { get; set; }

    /// <summary>
    /// #7242: the gaps between the runs of the trailing zero-row streak, set for the rows the activity quiet bar turns on
    /// (<see cref="CollectorHealthClassifier.NeedsObservedQuietRuns"/>) and null for every other. The observed quiet time the bar is
    /// measured in is read off it at the cadence this row is banded against, so a schedule edit changes it without another read.
    /// </summary>
    internal ObservedQuietGaps? ObservedQuietGaps { get; set; }

    /// <summary>
    /// Whether this collector WAS producing rows and is now recording SUCCESS with zero rows every cycle
    /// (#3885) — the regression class whose status word is the most reassuring one the vocabulary has,
    /// which is why nothing on any health surface could see it. Event collectors and on-load collectors
    /// are excluded inside the shared predicate, so a fortnight of zeros from a deadlock capture at rest
    /// stays HEALTHY.
    /// </summary>
    public bool ProducedThenStopped => CollectorHealthClassifier.ProducedThenStopped(
        CollectorName, TrailingZeroRowSuccessRuns, LastProductiveTime, FrequencyMinutes,
        ObservedQuietGaps?.Minutes(FrequencyMinutes));

    /// <summary>
    /// The sentence a produced-then-stopped collector carries, or null when it is not one (#3885).
    /// Composed from the shared formatter for the same reason <see cref="RegressedFinding"/> is.
    /// </summary>
    public string? ProducedThenStoppedFinding => ProducedThenStopped
        ? CollectorHealthClassifier.FormatProducedThenStoppedFinding(
            RowsStored, LastProductiveTime, TrailingZeroRowSuccessRuns)
        : null;

    /// <summary>
    /// EITHER regression class — stopped skipping (#3819) or stopped producing (#3885). What the band
    /// floor, the <c>regressed_from_productive</c> field and the fleet's one regressed count all read, so
    /// widening the definition did not fork any of the three. The two predicates are disjoint by
    /// construction: one requires the newest run to be a named skip, the other requires the newest runs
    /// to be successes, so this is an OR over populations that cannot overlap.
    /// </summary>
    public bool AnyRegression => RegressedFromProductive || ProducedThenStopped;

    /// <summary>
    /// Whichever regression sentence applies, or null on a row that is neither (#3885). One slot rather
    /// than two on the payload, because the two classes are disjoint and a reader asking "why is this
    /// WARNING" wants the answer, not a pair of fields of which one is always null.
    /// </summary>
    public string? AnyRegressionFinding => RegressedFinding ?? ProducedThenStoppedFinding;

    /// <summary>
    /// Runs the #2673 whole-server wall-clock budget gave up on (#2804). Counted apart from errors for the
    /// same reason <see cref="YieldCount"/> is — a guard firing is not a fault — but unlike a yield it is
    /// data LOSS: the cycle stored nothing and advanced no watermark. Feeds
    /// <see cref="CollectorHealthClassifier.WarningAbandonRatePercent"/>, and reaches the surface as its own
    /// number so a WARNING can always be attributed to abandonment rather than to errors.
    /// </summary>
    public long AbandonedCount { get; set; }

    /// <summary>
    /// The note a non-failing run left behind (#1837): an enumeration that yielded 0 items, items whose
    /// enumeration probe failed. Null for the ordinary run. Informational — never an input to
    /// <see cref="HealthStatus"/>.
    /// </summary>
    public string? LastNote { get; set; }

    /// <summary>How many of <see cref="TotalRuns"/> carried a <see cref="LastNote"/>.</summary>
    public long NoteCount { get; set; }

    /// <summary>
    /// The note the collector's NEWEST run left (#4748), or null when that run left none. Unlike
    /// <see cref="LastNote"/>, which is the newest note in the window whatever run wrote it, this is the
    /// newest RUN's, so a clean run after a partial-failure cycle clears it. It is the one note the band reads
    /// (<see cref="CollectorHealthClassifier.Classify"/>): a cycle that lost half or more of its databases
    /// still records SUCCESS, and the note is the only record of the loss.
    /// </summary>
    public string? LatestRunNote { get; set; }

    /// <summary>
    /// #5646: how many of the collector's newest runs in a row succeeded, counted to
    /// <see cref="CollectorHealthClassifier.RecoveryTrailingSuccessRuns"/> and no further. The per-server read
    /// sets it from the newest runs (full timestamp precision, then the unique log id, newest first). A row
    /// built from plain aggregates (the fleet roll-up) starts at 0 and the roll-up sets it (#5666) for the rows whose band it could change, so the fleet card and the server's tab band alike.
    /// </summary>
    public long TrailingSuccessRuns { get; set; }

    /// <summary>#5666: whether the newest-runs streak could move this row's band
    /// (<see cref="CollectorHealthClassifier.RecoveryCouldChangeBand"/>), over the same inputs <see cref="HealthStatus"/> reads.</summary>
    internal bool RecoveryCouldChangeBand => CollectorHealthClassifier.RecoveryCouldChangeBand(
        TotalRuns, LadderSuccessCount, ErrorCount, PermissionDeniedCount, ExtensionMissingCount, AbandonedCount,
        HoursSinceLastSuccess, HoursSinceLastRun, FrequencyMinutes, LatestRunNote);

    /// <summary>#5646: the "recovered" sentence for a collector the recovery rule kept off WARNING, or null. Only
    /// a row whose displayed <see cref="HealthStatus"/> is HEALTHY carries it, so a row another rung bands
    /// (abandon rate, lost databases, stopped, regression) never does. Display text only; it carries the last
    /// failure time.</summary>
    public string? RecoveredNote => CollectorHealthClassifier.FormatRecoveredNote(
        HealthStatus, TotalRuns, ErrorCount, TrailingSuccessRuns, LastErrorTime, FrequencyMinutes);

    /// <summary>
    /// #1852: whether the store saw user databases on this target inside the health window
    /// (<c>has_user_databases</c>) — what tells a legitimately empty server apart from one that is
    /// enumerating nothing despite having databases. False also covers "no inventory to go on", which
    /// deliberately reads the same as "nothing to say". Informational, like <see cref="LastNote"/>:
    /// <see cref="HealthStatus"/> never sees it.
    /// </summary>
    public bool TargetHasUserDatabases { get; set; }

    /* ── The per-database fan-out rollup (#2472) ─────────────────────────────────────────────────────
       Four parts of ONE run — the window's dearest single item and the run that carried it. NULL on
       every collector that does not fan out, which is 36 of the 41: the columns are only written by a
       productive per-database run.

       They exist because the tail statistics above cannot answer this. MaxDurationMs and P95DurationMs
       aggregate over RUNS, and each run is one blended row, so the two shapes an operator has to tell
       apart — an even fan-out and one dominated by a single database — produce identical values in
       both. Worse on this fleet: query_store's runs are 84% empty enumerations on a busy shard and
       100% on a quiet one, so its p95/avg ratio is already saturated by empty-versus-productive and
       says nothing at all about which database is expensive. */

    /// <summary>How many items that run fanned out over, or null when it did not fan out. The
    /// denominator of <see cref="FanoutDominance"/>: without it a slowest-item duration is a number with
    /// no baseline, because "62 seconds" means something different across 2 databases and across 12.</summary>
    public int? FanoutItems { get; set; }

    /// <summary>The dearest item in the window — a database name, for every fan-out that exists today.</summary>
    public string? SlowestItem { get; set; }

    /// <summary>What that item cost, SQL plus storage.</summary>
    public int? SlowestItemMs { get; set; }

    /// <summary>The whole run that item came from, so the share is against the number the operator sees
    /// on the collection_log row rather than against a sum of item slices.</summary>
    public int? SlowestRunDurationMs { get; set; }

    /// <summary>
    /// The slowest item against the MEAN item: 1.0 is a perfectly even fan-out and it rises with
    /// concentration. Eight databases at 10.1s each gives 1.0; one at 62s beside seven at 2.7s gives 6.1 —
    /// the same 80,900 ms run either way. NOT a concentration verdict (#3502): its ceiling is
    /// <see cref="FanoutItems"/>, so at width it reads well above the "one database dominates" bar with no
    /// concentration behind it — the decision belongs to <see cref="FanoutSlowestSharePercent"/>, which is
    /// this same ratio put against the whole pass instead of the mean. Kept because it still answers how
    /// EVEN the fan-out is; it just cannot say whether one database is worth chasing.
    ///
    /// <para>Null when the collector does not fan out, and also when the run's duration is zero — a
    /// ratio against nothing is not a smaller answer, it is a wrong one.</para>
    /// </summary>
    public double? FanoutDominance =>
        FanoutItems is > 0 && SlowestItemMs.HasValue && SlowestRunDurationMs is > 0
            ? (double)SlowestItemMs.Value * FanoutItems.Value / SlowestRunDurationMs.Value
            : null;

    /// <summary>
    /// The slowest item's share of its whole pass, as a percentage: slowest_ms / run_ms, the one division
    /// the width-versus-concentration decision actually turns on (#3502). Dominance is against the mean
    /// item, so what it means depends on the width: 3.58 over 72 items is a 4.97% share — width, no single
    /// database worth chasing — while the near-neighbour 4.20 over 15 items is 27.98%, one database owning
    /// over a quarter of the pass. Two scores that read as the same shape carry shares 5.6x apart wanting
    /// opposite remedies, which is why the share is published instead of left as one more division for
    /// every reader to skip.
    ///
    /// <para>Derived from <see cref="FanoutDominance"/> — share = dominance / items, the same algebra that
    /// exposed the misreading — rather than recomputed from the columns, so the two figures can never
    /// describe different runs: null exactly when dominance is null, by construction.</para>
    /// </summary>
    public double? FanoutSlowestSharePercent => FanoutDominance / FanoutItems * 100;

    public double FailureRatePercent => TotalRuns > 0 ? (double)ErrorCount / TotalRuns * 100 : 0;

    /// <summary>
    /// Whether <see cref="LastError"/> describes the collector's CURRENT state or a fault from a code
    /// path it no longer takes (#3010). Its own member rather than an expression at the call site so
    /// both SKUs' tools derive it from the one shared predicate instead of each writing the comparison
    /// out. Reported, never banded: <see cref="HealthStatus"/> does not read it.
    /// </summary>
    public bool DeniedSinceLastSuccess => CollectorHealthClassifier.DeniedSinceLastSuccess(
        PermissionDeniedCount, ErrorCount, LastSuccessTime, LastDeniedTime);

    /* ── What the spend bought (#3017) ──────────────────────────────────────────────────────────────
       Populated by the per-server health read ALONE. The fleet rollup builds its own CollectorHealth
       from FleetCollectionHealthSql to band it, and deliberately leaves these at their default 0 —
       which is why nothing but get_collection_health's own tool row is allowed to render them. A
       defaulted zero reaching a surface as "stored nothing" is the #2804 hazard exactly. */

    /// <summary>
    /// Rows the window's runs stored (<c>rows_stored</c>) — the output half of the cost/output pair, over
    /// the SAME window as <see cref="TotalRuns"/> and the durations beside it. Never
    /// <c>get_collector_cost</c>'s <c>total_rows</c>, which is Darling's own separate hourly series over
    /// that caller's window and across every server: see
    /// <see cref="CollectorHealthClassifier.OutputWindowNote"/> for what this figure is and is not.
    /// </summary>
    public long RowsStored { get; set; }

    /// <summary>
    /// How many of <see cref="TotalRuns"/> stored anything (<c>runs_with_rows</c>) — the numerator whose
    /// denominator is <see cref="TotalRuns"/>, on <c>get_pg_blocking</c>'s
    /// <c>captures_with_blocking</c>/<c>captures_total</c> pattern: a rows total with no run count behind
    /// it cannot tell a collector that is productive occasionally from one that is productive throughout.
    /// </summary>
    public long RunsWithRows { get; set; }

    /// <summary>Share of runs that stored anything. 0 with a large <see cref="TotalRuns"/> is the reading
    /// #3017 exists to surface; 0 runs gives 0 rather than a divide, matching every sibling rate here.</summary>
    public double ProductiveRunPercent => TotalRuns > 0 ? (double)RunsWithRows / TotalRuns * 100 : 0;

    /// <summary>
    /// The sentence a collector that spent and stored NOTHING gets, or null when it stored something
    /// (#3017). Its own member rather than an expression at the call site for the reason
    /// <see cref="DeniedSinceLastSuccess"/> is one: both SKUs' tools compose it from the one shared
    /// formatter instead of each writing the branch out, so the two cannot answer differently.
    ///
    /// <para>This is where <see cref="DeniedSinceLastSuccess"/> becomes the third term,
    /// <see cref="NoteCount"/> the fourth, and (#3754) the faulted-run count and the collector's category
    /// the fifth and sixth. Zero output with a current denial is a collector that could not read; zero
    /// output with faulted runs (<see cref="ErrorCount"/> plus <see cref="SessionMissingCount"/>) is one
    /// that could not read on those runs and the finding says so instead of offering the resting-state
    /// reading; zero output whose runs recorded a note is one that already said why, and the finding defers
    /// to <see cref="LastNote"/> rather than asserting the event-collector reading over it (#3160); zero
    /// output with none of those is the event collector at rest - if it IS an event collector
    /// (<see cref="CollectorHealthClassifier.IsEventCollector"/>), and a snapshot whose source came back
    /// empty if it is not. Every predicate is READ here and still not banded — <c>HealthStatus</c> does not
    /// call this, and this returns display text.</para>
    /// </summary>
    public string? OutputFinding =>
        /* #3240: an all-extension-missing window read NOTHING, so both of the formatter's zero-output
           readings would be false for it — "being refused NOW" points at a grant, and "read and found
           nothing" claims a read that never happened. The band plus the last_error sentence already
           carry the whole story, extension named. */
        string.Equals(HealthStatus, CollectorHealthClassifier.ExtensionMissing, StringComparison.Ordinal)
            ? null
            : CollectorHealthClassifier.FormatOutputFinding(
                    RowsStored, TotalRuns, DeniedSinceLastSuccess, NoteCount,
                    faultedRuns: ErrorCount + SessionMissingCount,
                    isEventCollector: CollectorHealthClassifier.IsEventCollector(CollectorName),
                    isZeroNormal: CollectorHealthClassifier.IsZeroNormalCollector(CollectorName),
                    bandedNoPermissions: string.Equals(HealthStatus, CollectorHealthClassifier.NoPermissions, StringComparison.Ordinal))
                is { Length: > 0 } finding
                ? finding
                : null;

    /// <summary>
    /// Share of runs the #2673 budget abandoned (#2804). Its own rate rather than part of
    /// <see cref="FailureRatePercent"/>: the two carry very different thresholds (0.5 against 20) because
    /// they mean different things, and merging them would report a 2%-abandoning collector as a
    /// 2%-erroring one — a rate no run of this collector actually produced.
    /// </summary>
    public double AbandonRatePercent => TotalRuns > 0 ? (double)AbandonedCount / TotalRuns * 100 : 0;

    public double HoursSinceLastSuccess => LastSuccessTime.HasValue
        ? (DateTime.UtcNow - LastSuccessTime.Value).TotalHours
        : 999;

    /// <summary>Hours since the newest run of ANY status — the input <see cref="CollectorHealthClassifier"/>'s
    /// STOPPED band reads. Distinct from <see cref="HoursSinceLastSuccess"/>: a collector that keeps being
    /// invoked and keeps failing has a small value here even while its success clock runs out; a collector
    /// whose gate flipped off and stopped being invoked entirely has a large value here too, which is what
    /// tells the two apart. Falls back to <see cref="HoursSinceLastSuccess"/> rather than the bare 999
    /// sentinel when the column is unset: a run can never be MORE certain than a known success, so absent
    /// better information this must not read more dormant than the success clock alone already says.</summary>
    public double HoursSinceLastRun => LastRunTime.HasValue
        ? (DateTime.UtcNow - LastRunTime.Value).TotalHours
        : HoursSinceLastSuccess;

    /// <summary>The collector's cadence, routed through <c>EffectiveRecurringIntervalMinutes</c> (#4000) so an
    /// on-load collector's catalog 0 reads as the daily recapture interval, which is what lets
    /// <see cref="CollectorHealthClassifier.Classify"/> band it on the SAME ladder as any other. A name the
    /// catalog doesn't know keeps 0 and the classifier's floor thresholds, as before #4000: resolving it to
    /// daily too would leave a collector that went dark HEALTHY for a day and a half. Internal since #2296:
    /// the tool's sweep-pressure roll-up amortizes each collector's average duration by this same cadence, so
    /// both readers of it share one resolution.
    ///
    /// <para>#4999: the cadence the collector RUNS at on this server, when the read that built the row stamped
    /// it (<see cref="EffectiveFrequencyMinutes"/>): the per-server schedule override, else the fleet-wide one,
    /// else the shipped default, the order the worker's dispatch resolves it in. The band, the roll-up and the
    /// roll-up's test for what runs in the sweep body therefore judge a collector scheduled every 720 minutes
    /// against 720, not against the cadence it shipped with. The fleet roll-up builds its own rows and stamps them
    /// the same way (<c>DarlingFleetReader.MapFleetHealthRow</c>); a row nothing stamped keeps the shipped
    /// default.</para></summary>
    internal int FrequencyMinutes =>
        EffectiveFrequencyMinutes
        ?? (CollectorScheduleDefaults.All.TryGetValue(CollectorName, out var schedule)
            ? CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes)
            : 0);

    /// <summary>
    /// #4999: the interval, in minutes, this collector is scheduled at on the server the row was read for, as
    /// <see cref="DarlingDataReader.ApplyScheduledFrequencies"/> resolves it, or null when nothing resolved one
    /// (an unknown collector name, a row built outside the per-server health read). Set once, inside the read
    /// that builds the row, because that read is memoized and its rows are shared between callers.
    /// </summary>
    internal int? EffectiveFrequencyMinutes { get; set; }

    /// <summary>
    /// #9101: the success count the ladder reads (<see cref="CollectorHealthClassifier.SuccessCountForLadder"/>):
    /// zero when the window's successes all stored nothing and every run since is EXTENSION_MISSING, so the row
    /// bands EXTENSION_MISSING, and <see cref="SuccessCount"/> otherwise.
    /// </summary>
    internal long LadderSuccessCount => CollectorHealthClassifier.SuccessCountForLadder(
        TotalRuns, SuccessCount, ExtensionMissingCount, LastRunTime, LastNonSkipTime, LastProductiveTime);

    /// <summary>
    /// The row's band: the shared ladder's verdict, with #3819's regression FLOOR applied over it —
    /// WARNING where the ladder said HEALTHY and this collector stopped producing, the ladder's own
    /// answer everywhere else.
    ///
    /// <para>The floor is applied outside <c>Classify</c> rather than as a further parameter, and
    /// deliberately: that signature takes RUN-CLASS COUNTS (plus, since #4748, the newest run's
    /// partial-failure note - the run's own outcome, still a run-class fact) and nothing about output or
    /// currency, a discipline both SKUs' suites pin off the type. A regression is a fact about rows stored and the
    /// order of two instants, so feeding it in would be exactly the leak those pins refuse. The ladder
    /// stays a function of the counts; the floor is a separate, strictly-louder decision composed on
    /// top of it.</para>
    /// </summary>
    public string HealthStatus => CollectorHealthClassifier.BandWithRegression(
        CollectorHealthClassifier.Classify(
            TotalRuns, LadderSuccessCount, ErrorCount, PermissionDeniedCount, ExtensionMissingCount, AbandonedCount,
            HoursSinceLastSuccess, HoursSinceLastRun, FrequencyMinutes, LatestRunNote, TrailingSuccessRuns),
        /* #3885: both regression classes reach the floor. A produced-then-stopped collector is the one
           that most needs it — its successes are FRESH, so the staleness ladder has nothing to say and
           would return HEALTHY forever. */
        AnyRegression);
}
