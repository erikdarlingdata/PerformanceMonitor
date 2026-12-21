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

/* #12489: the result records the core data reads return. */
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

    /// <summary>The latest memory_stats snapshot (Lite's <c>MemoryStatsRow</c>). The row has no engine edition: the tool reads it
    /// from <c>DarlingEngineCapability.EngineEditionAsync</c>. On an Azure SQL Database (5) <c>TotalPhysicalMemoryMb</c> is the
    /// database's memory limit and <c>AvailablePhysicalMemoryMb</c> the room left under it.</summary>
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
        /// Milliseconds of <see cref="SqlDurationMs"/> spent against the monitoring store, not the target (#3192). NULL when the run did
        /// no deferred fetch. Derived, never stored (the <see cref="SqlOtherMs"/> and #2859 rule).
        /// <para>For <c>query_store</c> the driver's per-item stopwatch includes the store-side plan and text fetches. The per-item
        /// watermark refresh is also store work but its <c>watermark_ms</c> is NULL on these rows, so the share is a floor and
        /// <c>SqlDurationMs - SqlStoreMs</c> an upper bound on target time.</para>
        /// </summary>
        public double? SqlStoreMs =>
            PlanFetchProbeMs is null && TextFetchProbeMs is null
                ? null
                : (PlanFetchProbeMs ?? 0) + (PlanFetchWriteMs ?? 0)
                    + (TextFetchProbeMs ?? 0) + (TextFetchWriteMs ?? 0);
    }

    /// <summary>One database file's latest I/O snapshot; avg latency is computed by the tool.
    /// <para><paramref name="SampleIntervalSeconds"/> (#3540): the seconds the deltas accrued over. 0 means no delta was knowable
    /// (first sighting, counter reset, gap past the policy), and null is a pre-V127 row. The tool reports latency as null on a 0.</para></summary>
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
    /// One Query Store (database, query_id, plan_id, query_hash, replica_role) group's interval averages. <c>ReplicaRole</c> is in the
    /// key because on SQL 2022+ with Query Store for secondary replicas the primary holds every replica's rows. NULL when unattributed.
    /// </summary>
    public sealed record QueryStoreRow(
        string DatabaseName, long QueryId, long PlanId, string QueryHash, string QueryPlanHash, string ExecutionTypeDesc, string? ModuleName,
        long TotalExecutions, double AvgDurationMs, double AvgCpuTimeMs, double AvgLogicalReads,
        double AvgLogicalWrites, double AvgPhysicalReads, double AvgRowcount, DateTime? LastExecutionTime, string QueryText,
        string? ReplicaRole);

    /// <summary>One server-list entry: the registry row plus its newest collection instant (drives the freshness-derived status).
    /// <para><c>EngineKind</c> and <c>PostgresMajorVersion</c> make the version label engine-aware (#3145).</para>
    /// <para><c>RegisteredAt</c> is the registry's <c>created_date</c> (#3967): it tells an Offline server from one never collected.</para>
    /// <para><c>SqlEngineEdition</c> is <c>servers.sql_engine_edition</c>: Azure SQL Database reports major <c>12</c>, which the year
    /// table would label "SQL Server 2014". Editions 5 and 8 label as the platform, the rest use <c>SqlMajorVersion</c>.</para></summary>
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
    /// <paramref name="UtcOffsetMinutes"/> is the offset at that collection (V16), <paramref name="TimeZoneId"/> the engine's zone
    /// name (V134, #3653), null before SQL Server 2022. <paramref name="VcoreCount"/> is parsed from an Azure SQL Database service
    /// objective (null for DTU or elastic pool objectives, where <paramref name="CpuCount"/> is the visible schedulers).
    /// <paramref name="SqlServerStartTime"/> is server-local wall clock (#11197), <c>get_server_properties</c> moves it to UTC.</summary>
    public sealed record ServerPropertiesReadRow(
        DateTime CollectionTime, string Edition, string ProductVersion, string ProductLevel, string? ProductUpdateLevel,
        int EngineEdition, int CpuCount, int HyperthreadRatio, long PhysicalMemoryMb, int SocketCount, int CoresPerSocket,
        bool IsHadrEnabled, bool IsClustered, string? EnterpriseFeatures, string? ServiceObjective,
        int? UtcOffsetMinutes = null, string? TimeZoneId = null, int? VcoreCount = null, DateTime? SqlServerStartTime = null);
}
