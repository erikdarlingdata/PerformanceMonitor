/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Optional TimescaleDB setup at runtime, not a versioned migration, because the store must work without the extension.
/// <see cref="TryEnableAsync"/> runs after migration and hourly while the answer is no (#3815). Idempotent.
/// <para>Scope is the collector tables (<see cref="HypertableTables"/>). <c>collection_log</c> is converted by V23
/// (<see cref="PgMigrations"/>). Partition columns are naive-UTC <c>timestamp</c>, so create_hypertable's
/// use-TIMESTAMPTZ WARNING is expected.</para>
/// </summary>
public static partial class TimescaleSupport
{
    /// <summary>
    /// Compress chunks older than this many days. 1, because a chunk compresses only after it closes and ages past this.
    /// <para>Fixed at 1 day even where <see cref="RawChunkIntervalPlanner"/> narrows a raw table's interval (#4211,
    /// issuecomment-5836205190, decision 1): a delay below <see cref="HourlyRefreshStartOffset"/> removes the gap the lock safety
    /// relies on. <c>TimescaleSupportTests</c> pins it.</para>
    /// </summary>
    public const int CompressAfterDays = 1;

    /// <summary>
    /// How often each compression policy wakes up (#1778). Passed explicitly because the <c>add_compression_policy</c> default is half
    /// the chunk interval capped at 12 hours, so a table narrowed by #4211 would get 6h or 3h. Not a config knob.
    /// </summary>
    public const string CompressScheduleInterval = "1 hour";

    /// <summary><see cref="TimeSpan"/> twin of <see cref="CompressScheduleInterval"/>: <c>01:00:00</c> and <c>1 hour</c> must not read
    /// as a difference. A test parses the literal to cross-check. <see cref="ConvergeCompressionScheduleAsync(NpgsqlConnection, ILogger, CancellationToken)"/>
    /// takes its seconds from this one.</summary>
    public static readonly TimeSpan CompressScheduleSpan = TimeSpan.FromHours(1);

    /// <summary>
    /// Hypertable chunk width in days at creation. TimescaleDB's 7-day default left nothing compressed for ~2 weeks, because a chunk is
    /// uncompressible while open.
    /// <para>The ladder's ceiling: <see cref="RawChunkIntervalPlanner"/> may narrow a raw table to 12 or 6 hours (#4211), so dependents
    /// read it as an upper bound. <see cref="EventWindowFloor.SkewAllowance"/> has its own constant because it is a clock-skew tolerance.</para>
    /// </summary>
    public const int ChunkIntervalDays = 1;

    /* The first conversion of a long-collected plain-PG store rewrites every row into chunks
       (migrate_data); Npgsql's default 30-second command timeout would abandon it halfway.
       Same budget reasoning as DarlingRetention's first-purge DELETE. */
    private const int SetupTimeoutSeconds = 300;

    /// <summary>
    /// Timeout for a one-time bulk aggregate materialization, longer than <see cref="SetupTimeoutSeconds"/>. TimescaleDB commits the
    /// refresh in per-batch transactions, so an abort keeps its progress and the coverage gate resumes on the next start.
    /// </summary>
    private const int BackfillTimeoutSeconds = 6 * 60 * 60;

    /// <summary>
    /// The tables on the hypertable grid: the collector catalog less <see cref="ICollectorSchemaInfo.StaysPlainTable"/> (#5640) and
    /// <see cref="ICollectorSchemaInfo.CompressionOffGrid"/> (the attention table, #8967, compressed by
    /// <see cref="EnsureAttentionEventsCompressionAsync"/>, #9216). <c>AttentionPlainTableTests</c> pins it.
    /// </summary>
    public static IReadOnlyList<ICollectorSchemaInfo> HypertableTables { get; } =
        CollectorCatalog.All.Where(c => !c.StaysPlainTable && !c.CompressionOffGrid).ToArray();

    /// <summary>
    /// Every table <see cref="ConvertToHypertablesAsync"/> converts: <see cref="HypertableTables"/> plus the off-grid
    /// ones (#8967), which are hypertables that have no phase slot.
    /// </summary>
    public static IReadOnlyList<ICollectorSchemaInfo> ConvertedTables { get; } =
        CollectorCatalog.All.Where(c => !c.StaysPlainTable).ToArray();

    /// <summary>
    /// Hypertable count for worker sizing: <see cref="HypertableTables"/> plus <c>collection_log</c> (V23), outside the catalog. A test
    /// pins the <c>+ 1</c>. The off-grid attention table (#8967, #9216) is not counted: <c>DarlingManagedPostgres.WorkerSlotHeadroom</c>
    /// covers its job.
    /// </summary>
    public static int HypertableCount => HypertableTables.Count + 1;

    /// <summary>
    /// Distinct continuous aggregate views <see cref="EnsureContinuousAggregatesAsync"/> creates, for worker sizing (each carries up to
    /// three policy jobs, #5633 item 14). A live test pins it.
    /// </summary>
    public static int ContinuousAggregateCount =>
        HourlyAggregates.Select(a => a.View)
            .Concat(DailyAggregates.Select(a => a.View))
            .Concat(BaselineAggregates.Select(a => a.View))
            .Concat(OffGridAggregates.Select(a => a.View))
            .Concat(FrozenRollupAggregates.Select(a => a.View))
            .Distinct(StringComparer.Ordinal)
            .Count();

    /// <summary>Whether the timescaledb extension is created in this database (per-database, so pg_extension is authoritative).
    /// Callers cache the answer per data source.</summary>
    public static async Task<bool> DetectAsync(NpgsqlConnection connection, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        using var command = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb')", connection) { CommandTimeout = SetupTimeoutSeconds };
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>
    /// Attempts <c>CREATE EXTENSION IF NOT EXISTS timescaledb</c> and reports whether it is usable. A missing library or privilege
    /// degrades to false, logged once at Information.
    /// <para>A <c>false</c> return may mean <paramref name="connection"/> is dead (#1922): with the library missing from
    /// <c>shared_preload_libraries</c> the backend terminates and the next statement throws <c>Connection is not open</c>. Callers
    /// gate every later call on the flag and use a dedicated connection, as <c>DarlingWorker</c> does.</para>
    /// </summary>
    public static async Task<bool> TryEnableAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            using var create = new NpgsqlCommand("CREATE EXTENSION IF NOT EXISTS timescaledb", connection) { CommandTimeout = SetupTimeoutSeconds };
            await create.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogInformation("TimescaleDB not available — running in plain-PostgreSQL mode ({Message})", ex.Message);
            return false;
        }

        /* Belt-and-suspenders: CREATE EXTENSION IF NOT EXISTS succeeding means present, but
           pg_extension stays the single source of truth for "installed AND created". */
        var present = await DetectAsync(connection, cancellationToken);
        if (present)
        {
            logger?.LogInformation("TimescaleDB detected — hypertables, chunk-based retention, and compression enabled");
        }
        else
        {
            logger?.LogInformation("TimescaleDB not available — running in plain-PostgreSQL mode");
        }

        return present;
    }

    /// <summary>
    /// Delay before the attention_events policy first runs (#9267). Without <c>initial_start</c> TimescaleDB starts a new policy at
    /// once, which on upgrade is the restart warm-up. <c>initial_start</c> also fixes the schedule (measured on 2.32.1), and dropping
    /// it later would reset <c>next_start</c> to the past and run at once.
    /// </summary>
    public static readonly TimeSpan AttentionEventsCompressionFirstRunDelay = TimeSpan.FromHours(1);

    /// <summary>
    /// Extra hours past <see cref="CompressAfterDays"/> before each heavy raw hypertable is eligible to compress, by
    /// bare table name (#4510). Others get 0. <see cref="CompressionPhaseMinutes"/> spreads only the start minute, and
    /// heavy tables (<see cref="HeaviestCompressionTables"/>) run for minutes, so the longest-running takes the
    /// smallest delay.
    /// <para>With 12-hour chunks (<see cref="RawChunkIntervalPlanner"/>) eligibility falls at hours N and N+12
    /// (<see cref="CompressAfterFor"/>), so the values keep those sets disjoint and off hour 0.
    /// <see cref="WarnIfHeavyTableOnNarrowChunksAsync"/> logs a 6-hour collision. A test pins the maximum at 11.</para>
    /// </summary>
    public static readonly IReadOnlyDictionary<string, int> HeavyCompressAfterOffsetHours =
        new Dictionary<string, int>(StringComparer.Ordinal)
        {
            ["query_store_stats"] = 1,
            ["query_stats"] = 2,
            ["perfmon_stats"] = 3,
            ["plan_correction"] = 4,
            ["query_snapshots"] = 5,
            ["spinlock_stats"] = 6,
            ["job_history"] = 7,
            ["latch_stats"] = 8,
            ["wait_stats"] = 9,
        };

    /// <summary><see cref="TimeSpan"/> twin of <see cref="BaselineRetentionInterval"/>, pinned equal by test.</summary>
    public static readonly TimeSpan BaselineRetentionSpan = TimeSpan.FromDays(35);

    /// <summary>
    /// Baseline relations retired by #2007: the CPU and IO anomaly arms read the raw hypertables since #1743/#1995, because medians
    /// cannot be computed from these aggregates' sufficient statistics. Named so <see cref="DropRetiredBaselineAggregatesAsync"/>
    /// removes both implementations and no future aggregate reuses the names.
    /// </summary>
    public static readonly string[] RetiredBaselineRelations =
    {
        "cpu_utilization_baseline",
        "file_io_baseline",
    };

    /// <summary>
    /// Baseline relations superseded by an interval-honest successor (#3653). A legacy aggregate drops only once its
    /// successor reaches back <see cref="BaselineRetentionSpan"/> (host clock bound as a parameter, never store
    /// <c>now()</c>), or it holds no rows (#4289). Backfill takes days (#3527), and <c>PgBaselineProvider</c> reads
    /// whichever covers its window. A legacy plain view drops as soon as its successor exists.
    /// <para>Legacy refresh jobs stay until the drop, or the legacy watermark freezes.</para>
    /// <para>The successors replace the legacy pair in <see cref="BaselineAggregates"/>, because two more members would
    /// move the grid from <see cref="HourlyRefreshPhaseOrder"/>.</para>
    /// </summary>
    public static readonly (string Legacy, string Successor)[] SupersededBaselineRelations =
    {
        (LegacyPerfmonBaselineView,   PerfmonIntervalBaselineView),
        (LegacyWaitStatsBaselineView, WaitStatsIntervalBaselineView),
        /* #8106: the interval-honest wait supply is itself superseded by the cadence supply. The chain is walked in this order on
           every start, so a store that still carries wait_stats_baseline judges it against wait_stats_interval_baseline while that
           relation stands; once it is gone and no longer registered, the legacy is judged against the cadence supply, the newest
           registered successor (SuccessorToJudgeAgainstAsync), so it retires on coverage rather than waiting for a relation never made. */
        (WaitStatsIntervalBaselineView, WaitStatsCadenceBaselineView),
    };

    /// <summary>
    /// How long <see cref="BackfillDailyAsync"/> waits before retrying a slice whose refresh raised <c>55P03</c>, and its total bound
    /// per slice (#8549). The policy created with the aggregate holds the lock for a long time, and giving up inside it left most days
    /// out of the rollup until the next restart.
    /// </summary>
    internal static readonly TimeSpan DailyBackfillLockRetryDelay = TimeSpan.FromSeconds(15);

    /// <inheritdoc cref="DailyBackfillLockRetryDelay"/>
    internal static readonly TimeSpan DailyBackfillLockRetryBound = TimeSpan.FromMinutes(10);

    /// <summary>The view comment and the fleet <c>blocked_process_report</c> retention in force, in one row. A view that does not exist reads NULL.</summary>
    private static readonly string BlockedBaselineSupplyFloorProbeSql =
        $"SELECT obj_description(to_regclass('collect.{BlockedProcessBaselineView}'), 'pg_class'), "
        + DarlingRetentionHorizons.FleetRetentionDaysSql("blocked_process_report");

    /// <summary>The longest a resume of stopped jobs may take, on its own token: shutdown or the pass's budget may
    /// already have cancelled the caller's.</summary>
    private static readonly TimeSpan s_resumeGrace = TimeSpan.FromSeconds(10);

    /// <summary>
    /// The non-baseline hourly continuous aggregates in creation order. Order is load-bearing:
    /// <see cref="CreateQueryStoreStatsCorrectedHourlySql"/> needs <see cref="CreateQueryStoreStatsIntervalHourlySql"/>
    /// first, and <see cref="HourlyRefreshPhaseOrder"/> derives each phase slot from position (#3012).
    /// </summary>
    public static readonly (string CreateSql, string View)[] HourlyAggregates =
    {
        (CreateQueryStoreStatsHourlySql, QueryStoreStatsHourlyView),
        /* The corrected Query Store rollups (#1849): L1 is raw-sourced and MUST precede the corrected view,
           which is hierarchical from it. */
        (CreateQueryStoreStatsIntervalHourlySql,  QueryStoreStatsIntervalHourlyView),
        (CreateQueryStoreStatsCorrectedHourlySql, QueryStoreStatsCorrectedHourlyView),
        /* The interval-honest successors of the legacy trio (#3653, Q12) that FROZE it (#3653, LC): this list
           held all nine from Q12 until LC moved the three legacy members — query_stats_hourly,
           procedure_stats_hourly, query_stats_db_hourly — into FrozenRollupAggregates, off the phase grid and
           the compression band for good (see that list, and SupersededHourlyRollups for the coverage/stitch
           story the legacy trio still plays). Six again, exactly as before Q12 added the successors, because
           the successors REPLACE the legacy trio's grid membership rather than merely joining it now. The query and
           procedure successors are frozen in their turn (#10226): their io hourlies below hold the same rows plus
           the I/O sums, so they moved to FrozenRollupAggregates and only the db-grain successor, which has no io
           sibling, stays here. */
        (CreateQueryStatsDbIntervalHourlySql,     QueryStatsDbIntervalHourlyView),
        /* The two hourly rollups that CARRY LOGICAL READS (#5329), appended after the interval pair they copy.
           The query one groups by statement (query_hash, sql_handle), so it is an UNBOUNDED-cardinality refresh
           like its sibling; the procedure one has no per-statement column and is deployment-bounded. The
           phase grid RE-DERIVES from this list (LightHourlyRefreshCount 12 -> 14 and the rest),
           and because the compression band is keyed on registry position,
           APPENDING here moves the compression hour of every DAILY and BASELINE member after these by +2:
           ConvergeCompressionScheduleAsync re-phases them on an existing store (the same proven path as every
           earlier registration; TimescaleAggregateCompressionTests pins the re-phase). The band is 22 of 23. */
        (CreateQueryStatsIoHourlySql,             QueryStatsIoHourlyView),
        (CreateProcedureStatsIoHourlySql,         ProcedureStatsIoHourlyView),
    };

    /// <summary>
    /// The hourly rollups superseded for hourly-tier reads by an interval-honest successor (#3653): legacy, successor
    /// and the daily built on the legacy. Readers resolve through <see cref="RollupCoverage.HourlyRelationNameFor"/>.
    /// <para>A legacy is never dropped, since <c>DROP ... CASCADE</c> would take its indefinite daily. It is frozen
    /// instead (<see cref="FrozenRollupAggregates"/>).</para>
    /// <para>The raw purge gate keys on the successors (<see cref="RawTierCoverage"/>): a frozen legacy's floor stops
    /// advancing, so a gate on it would hold the purge forever. The successor dailies must be backfilled first.</para>
    /// <para>The legacy dailies keep the legacy hourlies' restart contamination for history before the freeze.</para>
    /// </summary>
    public static readonly (string Legacy, string Successor, string DependentDaily)[] SupersededHourlyRollups =
    {
        (QueryStatsHourlyView,     QueryStatsIntervalHourlyView,     QueryStatsDailyView),
        (ProcedureStatsHourlyView, ProcedureStatsIntervalHourlyView, ProcedureStatsDailyView),
        (QueryStatsDbHourlyView,   QueryStatsDbIntervalHourlyView,   QueryStatsDbDailyView),
    };

    /// <summary>
    /// The daily rollups superseded for the daily-tier read by an interval-honest successor daily (#3653): each legacy daily, its
    /// successor daily, and the successor hourly it is hierarchical from. Read for routing by the stitched reads and for retirement by
    /// the freeze: <see cref="FrozenRollupAggregates"/> takes its <c>LegacyDaily</c> names from here, and
    /// <see cref="RetentionPolicies"/> takes the successor hourlies' coverage relation from the matching <c>SuccessorDaily</c>.
    /// </summary>
    public static readonly (string LegacyDaily, string SuccessorDaily, string SuccessorHourly)[] SupersededDailyRollups =
    {
        (QueryStatsDailyView,     QueryStatsIntervalDailyView,     QueryStatsIntervalHourlyView),
        (ProcedureStatsDailyView, ProcedureStatsIntervalDailyView, ProcedureStatsIntervalHourlyView),
        (QueryStatsDbDailyView,   QueryStatsDbIntervalDailyView,   QueryStatsDbIntervalHourlyView),
    };

    /// <summary>
    /// The interval-honest hourlies whose read can move to the io hourly sibling (#10226). <see cref="CreateQueryStatsIoHourlySql"/>
    /// and <see cref="CreateProcedureStatsIoHourlySql"/> repeat every column of the interval hourlies plus the I/O sums, so a reader
    /// moves by relation name only. Both materializations refresh until every reader and the daily tier follow.
    /// <see cref="RollupCoverage.IoHourlyFor"/> answers the io relation only where it holds as much of the window as the interval view
    /// (<see cref="PrefersSuccessor"/>).
    /// </summary>
    public static readonly (string IntervalHourly, string IoHourly)[] IoSupersededHourlyRollups =
    {
        (QueryStatsIntervalHourlyView,     QueryStatsIoHourlyView),
        (ProcedureStatsIntervalHourlyView, ProcedureStatsIoHourlyView),
    };

    /// <summary>
    /// #10226: each interval daily and the io daily built from the io hourly. <see cref="RollupCoverage.IoDailyFor"/> answers the io
    /// daily where it reaches as far back into the window as the interval daily.
    /// </summary>
    public static readonly (string IntervalDaily, string IoDaily)[] IoSupersededDailyRollups =
    {
        (QueryStatsIntervalDailyView,     QueryStatsIoDailyView),
        (ProcedureStatsIntervalDailyView, ProcedureStatsIoDailyView),
    };

    /// <summary>The baseline-tier aggregates in creation order, named once for the ensure sweep, the retention list and the tests.
    /// <para>The perfmon and wait-stats entries are the interval-honest pair (#3653) in the legacy pair's positions, because
    /// <see cref="HourlyRefreshPhaseOrder"/>, <see cref="AggregateCompressionTargets"/> and <see cref="RetentionPolicies"/> derive from
    /// position and count (see <see cref="SupersededBaselineRelations"/>).</para></summary>
    public static readonly (string CreateSql, string View)[] BaselineAggregates =
    {
        (CreatePerfmonIntervalBaselineSql,   PerfmonIntervalBaselineView),
        (CreateWaitStatsCadenceBaselineSql,     WaitStatsCadenceBaselineView),
        (CreateSessionStatsBaselineSql,   SessionStatsBaselineView),
        (CreateQueryStatsBaselineSql,     QueryStatsBaselineView),
        (CreateBlockedProcessBaselineSql, BlockedProcessBaselineView),
        (CreateDeadlockBaselineSql,       DeadlockBaselineView),
        (CreateMemoryBaselineSql,         MemoryBaselineView),
    };

    /// <summary>
    /// #7588: baseline relations that are ordinary views on every store, created by <see cref="EnsureBaselineFallbackViewsAsync"/> (it
    /// skips what exists). Not in <see cref="BaselineAggregates"/>, so they take no refresh slot, compression target or retention
    /// policy. The raw table is purged at the collector's retention, and the baseline read clamps its window to that
    /// (<c>PgBaselineProvider.EventSupplyFor</c>).
    /// </summary>
    public static readonly (string CreateSql, string View)[] PlainBaselineViews =
    {
        (CreateDmvBlockingBaselineSql, DmvBlockingBaselineView),
    };

    /// <summary>
    /// The daily continuous aggregates in creation order, each hierarchical from an hourly. Order is load-bearing: the
    /// day-grain corrected daily is three levels deep (#1869), so <see cref="QueryStoreStatsIntervalDailyView"/>
    /// precedes its child. The legacy dailies are in <see cref="FrozenRollupAggregates"/> (#3653).
    /// </summary>
    public static readonly (string CreateSql, string View)[] DailyAggregates =
    {
        (CreateQueryStoreStatsDailySql,           QueryStoreStatsDailyView),
        (CreateQueryStoreStatsCorrectedDailySql,  QueryStoreStatsCorrectedDailyView),
        /* The DAY-grain corrected daily (#1869), THREE levels deep: L1 (an hourly) -> L2 interval_daily ->
           daygrain_daily. Both must follow L1 and L2 must precede its own child, which this ordered list
           gives — the same requirement the daily tier has, one level longer. */
        (CreateQueryStoreStatsIntervalDailySql,   QueryStoreStatsIntervalDailyView),
        (CreateQueryStoreStatsDayGrainDailySql,   QueryStoreStatsDayGrainDailyView),
        /* The interval-honest successor DAILIES (#3653, A6/LC), hierarchical from the interval-honest hourly
           successors above (which must therefore precede these three) rather than from the legacy trio.
           SupersededDailyRollups names the legacy each one replaced on this list. Compression-registered like
           any other member here now that LC has removed the deferral that used to hold them back (see
           SupersededDailyRollups). The query and procedure successor dailies are frozen with their hourlies
           (#10226, FrozenRollupAggregates). The io dailies take their two places here, built from the io hourlies
           above, so they hold the band hours and the daily-tier policy the interval dailies held. */
        (CreateQueryStatsIoDailySql,               QueryStatsIoDailyView),
        (CreateProcedureStatsIoDailySql,           ProcedureStatsIoDailyView),
        (CreateQueryStatsDbIntervalDailySql,       QueryStatsDbIntervalDailyView),
    };

    /// <summary>
    /// The six frozen rollups (#3653): three legacy hourlies and the dailies built on them. They are outside
    /// <see cref="HourlyAggregates"/> and <see cref="DailyAggregates"/>, whose counts set the phase and compression
    /// plans.
    /// <para>Still created when missing, but with no refresh policy (an older one is detached by
    /// <see cref="RemoveFrozenRollupRefreshPolicySql"/>). They stay in <see cref="RollupViews"/> and out of
    /// <see cref="RollupBackfill.Targets"/> and the repair targets. Retention is in <see cref="RetentionPolicies"/>,
    /// and daily compression drains through <see cref="DrainFrozenDailyCompressionPoliciesAsync"/>.</para>
    /// </summary>
    public static readonly (string CreateSql, string View)[] FrozenRollupAggregates =
    {
        (CreateQueryStatsHourlySql,     QueryStatsHourlyView),
        (CreateProcedureStatsHourlySql, ProcedureStatsHourlyView),
        (CreateQueryStatsDbHourlySql,   QueryStatsDbHourlyView),
        (CreateQueryStatsDailySql,      QueryStatsDailyView),
        (CreateProcedureStatsDailySql,  ProcedureStatsDailyView),
        (CreateQueryStatsDbDailySql,    QueryStatsDbDailyView),
        /* #10226: the query and procedure interval hourlies, their hourly sample-count children and their interval dailies. The io hourlies
           (IoSupersededHourlyRollups) hold the same rows plus the I/O sums, their own sample-count children (IoHourlySampleCounts) serve the hour
           ledger guard, and the io dailies serve the daily tier, so these six get no refresh policy. Each parent precedes what is built from it. */
        (CreateQueryStatsIntervalHourlySql,               QueryStatsIntervalHourlyView),
        (CreateProcedureStatsIntervalHourlySql,           ProcedureStatsIntervalHourlyView),
        (IntervalHourlySampleCounts.CreateQueryStatsSql,     IntervalHourlySampleCounts.QueryStatsView),
        (IntervalHourlySampleCounts.CreateProcedureStatsSql, IntervalHourlySampleCounts.ProcedureStatsView),
        (CreateQueryStatsIntervalDailySql,                QueryStatsIntervalDailyView),
        (CreateProcedureStatsIntervalDailySql,            ProcedureStatsIntervalDailyView),
    };

    /// <summary>
    /// Rollups reading a raw table directly that are exempt from holding its purge (#1661): none.
    /// <para>A reader names an io hourly on floor and ceiling alone (<see cref="RollupCoverage.PrefersSuccessor"/>), so
    /// a middle hole would silently drop rows and could not be rebuilt once raw ages out. The purge's hole gate walks
    /// <see cref="MaterializationHoleTargets"/>. An io view starts WITH NO DATA, so raw is held until filled.</para>
    /// </summary>
    public static readonly IReadOnlyList<string> RawPurgeUngatedRollups = Array.Empty<string>();

    /// <summary>
    /// The two group indexes #4503 keeps on <see cref="CreateQueryStoreStatsHourlySql"/>'s materialization, since
    /// <c>create_group_indexes = false</c> stops TimescaleDB building all five: <c>(server_id, bucket)</c> (every reader filters server
    /// and a time range) and <c>(server_name, bucket)</c> (the only other group index a read used). <see cref="KeptIndexesSql"/> builds
    /// them in TimescaleDB's own shape: same key order, <c>bucket DESC</c>, PostgreSQL's default name.
    /// </summary>
    public static readonly string CreateQueryStoreStatsHourlyKeptIndexesSql =
        KeptIndexesSql(QueryStoreStatsHourlyView, "server_id", "server_name");

    /// <summary>
    /// The one group index #4503 keeps on <see cref="CreateQueryStoreStatsDailySql"/>'s materialization: <c>(server_id, bucket)</c>,
    /// since no read used <c>server_name</c> on the daily tier. Built by <see cref="KeptIndexesSql"/>.
    /// </summary>
    public static readonly string CreateQueryStoreStatsDailyKeptIndexesSql =
        KeptIndexesSql(QueryStoreStatsDailyView, "server_id");

    /// <summary>
    /// The group index #4503 keeps on <see cref="CreateQueryStoreStatsCorrectedHourlySql"/>'s materialization: <c>(server_name, bucket)</c>
    /// for a scoped composer read. <c>database_name</c>'s group index is dropped even though
    /// <see cref="QueryStoreTrendRouting.BuildRollupTrendSql"/> can filter on it: that read also filters <c>server_id = $1</c> plus the
    /// bucket range and is served by the <c>(server_id, bucket)</c> index (#9215: the covering
    /// <see cref="QueryStoreCorrectedHourlyServerCoveringIndexName"/>).
    /// </summary>
    public static readonly string CreateQueryStoreStatsCorrectedHourlyKeptIndexesSql =
        KeptIndexesSql(QueryStoreStatsCorrectedHourlyView, "server_name");

    /// <summary>
    /// The <c>(query_hash, bucket DESC)</c> index <c>get_query_fleet_summary</c> reads on the corrected hourly rollup
    /// (#7609, V246). The Viewer's schema probe finds it by name. It reads <c>pg_index</c> before <c>CREATE INDEX</c>
    /// because <c>IF NOT EXISTS</c> takes a ShareLock first, which conflicts with the refresh. The lock timeout waits
    /// out one refresh and fails retryably (#7667).
    /// </summary>
    public static readonly string CreateQueryStoreCorrectedHourlyHashIndexSql = @"
SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20) + @"s';
DO $$
DECLARE
    v_mat_oid regclass;
BEGIN
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NULL THEN
        RETURN;
    END IF;

    EXECUTE 'SELECT format(''%I.%I'', materialization_hypertable_schema, materialization_hypertable_name)::regclass
             FROM timescaledb_information.continuous_aggregates
             WHERE view_schema = ''collect'' AND view_name = ''" + QueryStoreStatsCorrectedHourlyView + @"'''
    INTO v_mat_oid;

    IF v_mat_oid IS NULL THEN
        RETURN;
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        WHERE i.indrelid = v_mat_oid
        AND   c.relname = '" + QueryStoreCorrectedHourlyHashIndexName + @"'
    ) THEN
        RETURN;
    END IF;

    EXECUTE format('CREATE INDEX IF NOT EXISTS " + QueryStoreCorrectedHourlyHashIndexName + @" ON %I.%I (query_hash, bucket DESC)', 'collect', '" + QueryStoreStatsCorrectedHourlyView + @"');
END $$;";

    /// <summary>
    /// The one server index on the corrected hourly rollup's materialization (#9215, V291): a covering
    /// <c>(server_id, bucket DESC)</c> so <c>get_query_store_duration_trend</c> does not read the heap per row. The
    /// plain index is dropped only after this one exists, so readers always have one. Same lock behaviour as
    /// <see cref="CreateQueryStoreCorrectedHourlyHashIndexSql"/> (#7609, #7667).
    /// </summary>
    public static readonly string CreateQueryStoreCorrectedHourlyServerCoveringIndexSql = @"
SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20) + @"s';
DO $$
DECLARE
    v_mat_oid regclass;
    v_has_covering boolean;
    v_plain regclass;
BEGIN
    IF to_regclass('timescaledb_information.continuous_aggregates') IS NULL THEN
        RETURN;
    END IF;

    EXECUTE 'SELECT format(''%I.%I'', materialization_hypertable_schema, materialization_hypertable_name)::regclass
             FROM timescaledb_information.continuous_aggregates
             WHERE view_schema = ''collect'' AND view_name = ''" + QueryStoreStatsCorrectedHourlyView + @"'''
    INTO v_mat_oid;

    IF v_mat_oid IS NULL THEN
        RETURN;
    END IF;

    SELECT EXISTS (
        SELECT 1
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        WHERE i.indrelid = v_mat_oid
        AND   c.relname = '" + QueryStoreCorrectedHourlyServerCoveringIndexName + @"'
        AND   i.indnatts > i.indnkeyatts
    ) INTO v_has_covering;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_index i
        JOIN pg_attribute a1 ON a1.attrelid = i.indrelid AND a1.attnum = i.indkey[0]
        JOIN pg_attribute a2 ON a2.attrelid = i.indrelid AND a2.attnum = i.indkey[1]
        WHERE i.indrelid = v_mat_oid
        AND   i.indnatts = 2
        AND   a1.attname = 'server_id'
        AND   a2.attname = 'bucket'
    ) AND v_has_covering THEN
        RETURN;
    END IF;

    IF NOT v_has_covering THEN
        EXECUTE format('CREATE INDEX IF NOT EXISTS " + QueryStoreCorrectedHourlyServerCoveringIndexName + @" ON %I.%I (server_id, bucket DESC) INCLUDE (" + QueryStoreTrendIncludeColumns + @")', 'collect', '" + QueryStoreStatsCorrectedHourlyView + @"');
    END IF;

    FOR v_plain IN
        SELECT i.indexrelid::regclass
        FROM pg_index i
        JOIN pg_attribute a1 ON a1.attrelid = i.indrelid AND a1.attnum = i.indkey[0]
        JOIN pg_attribute a2 ON a2.attrelid = i.indrelid AND a2.attnum = i.indkey[1]
        WHERE i.indrelid = v_mat_oid
        AND   i.indnatts = 2
        AND   a1.attname = 'server_id'
        AND   a2.attname = 'bucket'
    LOOP
        EXECUTE format('DROP INDEX %s', v_plain);
    END LOOP;
END $$;";

    /// <summary>
    /// #9149 (V284): the Query Store arm's covering hash index. It replaces V246's narrow
    /// <see cref="QueryStoreCorrectedHourlyHashIndexName"/> in place (same name, so the Viewer's V246 sentinel holds). Run by V284 on
    /// an upgraded store and by <see cref="QueryStoreRollupKeptIndexesSql"/> in place of V246's block, so a rebuilt view never gets the
    /// narrow one back. Lock behaviour: <see cref="FleetSummaryCoveringIndexBlock"/>.
    /// </summary>
    public static readonly string CreateQueryStoreCorrectedHourlyHashCoveringIndexSql =
        "SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20) + "s';"
        + FleetSummaryCoveringIndexBlock(QueryStoreStatsCorrectedHourlyView, QueryStoreCorrectedHourlyHashIndexName, QueryStoreFleetSummaryIncludeColumns);

    /// <summary>
    /// #9223 (V292): the hourly rollup's covering hash index (<see cref="CreateQueryStoreCorrectedHourlyHashCoveringIndexSql"/>) on the
    /// corrected daily rollup's materialization. The <c>mid</c> arm of <c>get_query_fleet_summary</c>'s Query Store statement filters
    /// the daily rollup on the hash alone, and the newest daily chunks are uncompressed with a bucket index only, so the plan read
    /// every row of them. Same block and lock behaviour as the hourly one. There is no narrower index of this name to drop.
    /// </summary>
    public static readonly string CreateQueryStoreCorrectedDailyHashCoveringIndexSql =
        "SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20) + "s';"
        + FleetSummaryCoveringIndexBlock(QueryStoreStatsCorrectedDailyView, QueryStoreCorrectedDailyHashIndexName, QueryStoreFleetSummaryIncludeColumns);

    /// <summary>
    /// #9149 (V284): the covering hash indexes under the plan cache arms of <c>get_query_fleet_summary</c>, one per hourly rollup the
    /// read can name (the interval-honest one, and the legacy one while the stitched read reaches it). They keep the newest days, which
    /// the daily rollup cannot serve without changing the answer, from costing a heap page per row.
    /// </summary>
    public static readonly string CreateQueryStatsHourlyHashCoveringIndexesSql =
        "SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20) + "s';"
        + FleetSummaryCoveringIndexBlock(QueryStatsIntervalHourlyView, QueryStatsIntervalHourlyHashCoveringIndexName, PlanCacheFleetSummaryIncludeColumns)
        + "\n" + FleetSummaryCoveringIndexBlock(QueryStatsHourlyView, QueryStatsHourlyHashCoveringIndexName, PlanCacheFleetSummaryIncludeColumns);

    /// <summary>
    /// #10226 (V331): the covering hash index under the plan cache arms of <c>get_query_fleet_summary</c>, the per-query trend walk and
    /// the heat map, on the io hourly those reads name where it holds the window. Same block and <c>SET LOCAL lock_timeout</c> as
    /// V284's rung, with the same include list because the io hourly carries every column the interval hourly does.
    /// </summary>
    public static readonly string CreateQueryStatsIoHourlyHashCoveringIndexSql =
        "SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20) + "s';"
        + FleetSummaryCoveringIndexBlock(QueryStatsIoHourlyView, QueryStatsIoHourlyHashCoveringIndexName, PlanCacheFleetSummaryIncludeColumns);

    /// <summary>
    /// The covering index under the plan_risk two-pass rank, on the io hourly and daily materializations (#11206,
    /// V353). Built like <see cref="CreateQueryStatsIoHourlyHashCoveringIndexSql"/>, never CONCURRENTLY (TimescaleDB
    /// refuses it on a hypertable). Returns early without TimescaleDB or the view.
    /// </summary>
    public static readonly string CreateQueryStatsIoHashBucketCoveringIndexesSql =
        "SET LOCAL lock_timeout = '" + (PgMigrations.MigrationCommandTimeoutSeconds - 20) + "s';"
        + FleetSummaryCoveringIndexBlock(QueryStatsIoHourlyView, QueryStatsIoHourlyHashBucketCoveringIndexName, IoHashBucketIncludeColumns, IoHashBucketKeyColumns)
        + "\n" + FleetSummaryCoveringIndexBlock(QueryStatsIoDailyView, QueryStatsIoDailyHashBucketCoveringIndexName, IoHashBucketIncludeColumns, IoHashBucketKeyColumns);

    /// <summary>
    /// #9149: the plan cache hourly rollups' covering hash indexes by view, run right after each view is created and on every
    /// convergence pass, next to <see cref="QueryStoreRollupKeptIndexesSql"/>. The io hourly's entry (#10226) is the same block, and the
    /// io hourly and io daily also get the plan_risk rank's covering index (<see cref="CreateQueryStatsIoHashBucketCoveringIndexesSql"/>,
    /// #11206), so a fresh store matches a migrated one.
    /// </summary>
    public static readonly IReadOnlyDictionary<string, string> QueryStatsHourlyCoveringIndexSql = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        [QueryStatsIntervalHourlyView] = FleetSummaryCoveringIndexBlock(QueryStatsIntervalHourlyView, QueryStatsIntervalHourlyHashCoveringIndexName, PlanCacheFleetSummaryIncludeColumns),
        [QueryStatsHourlyView] = FleetSummaryCoveringIndexBlock(QueryStatsHourlyView, QueryStatsHourlyHashCoveringIndexName, PlanCacheFleetSummaryIncludeColumns),
        [QueryStatsIoHourlyView] = FleetSummaryCoveringIndexBlock(QueryStatsIoHourlyView, QueryStatsIoHourlyHashCoveringIndexName, PlanCacheFleetSummaryIncludeColumns)
            + "\n" + FleetSummaryCoveringIndexBlock(QueryStatsIoHourlyView, QueryStatsIoHourlyHashBucketCoveringIndexName, IoHashBucketIncludeColumns, IoHashBucketKeyColumns),
        [QueryStatsIoDailyView] = FleetSummaryCoveringIndexBlock(QueryStatsIoDailyView, QueryStatsIoDailyHashBucketCoveringIndexName, IoHashBucketIncludeColumns, IoHashBucketKeyColumns),
    };

    /// <summary>
    /// The one group index #4503 keeps on <see cref="CreateQueryStoreStatsCorrectedDailySql"/>'s materialization:
    /// <c>(server_id, bucket)</c>. No <c>server_name</c> pair, since no read used it on the daily tier.
    /// </summary>
    public static readonly string CreateQueryStoreStatsCorrectedDailyKeptIndexesSql =
        KeptIndexesSql(QueryStoreStatsCorrectedDailyView, "server_id");

    /// <summary>
    /// The one group index #4503 keeps on <see cref="CreateQueryStoreStatsIntervalDailySql"/>'s materialization:
    /// <c>(server_id, bucket)</c>. L2 is not a read target and none of its default group indexes were read, so <c>server_id</c> stays
    /// only as the universal dimension.
    /// </summary>
    public static readonly string CreateQueryStoreStatsIntervalDailyKeptIndexesSql =
        KeptIndexesSql(QueryStoreStatsIntervalDailyView, "server_id");

    /// <summary>
    /// The one group index #4503 KEEPS on <see cref="CreateQueryStoreStatsDayGrainDailySql"/>'s
    /// materialization: <c>(server_id, bucket)</c>, same reasoning as the other daily rollups above.
    /// </summary>
    public static readonly string CreateQueryStoreStatsDayGrainDailyKeptIndexesSql =
        KeptIndexesSql(QueryStoreStatsDayGrainDailyView, "server_id");

    /// <summary><see cref="TimeSpan"/> twin of <see cref="HourlyRefreshStartOffset"/> for callers doing
    /// arithmetic against it — <c>QueryStoreBackfill.Horizon</c> is derived from this, so the backdating depth
    /// cannot be left behind when the window moves. Pinned equal to the string by
    /// TimescaleContinuousAggregateTests.</summary>
    public static readonly TimeSpan HourlyRefreshStartSpan = TimeSpan.FromDays(1);

    /// <summary><see cref="TimeSpan"/> twin of <see cref="HourlyRefreshScheduleInterval"/>. The refresh window
    /// slides forward by exactly this much between runs, which is why anything relying on "the next run will
    /// re-materialize what I just wrote" has to subtract it from
    /// <see cref="HourlyRefreshStartSpan"/> rather than using the span itself.</summary>
    public static readonly TimeSpan HourlyRefreshScheduleSpan = TimeSpan.FromHours(1);

    /// <summary><see cref="TimeSpan"/> twin of <see cref="QueryStatsIoHourlyEndOffset"/>.</summary>
    public static readonly TimeSpan QueryStatsIoHourlyEndSpan = TimeSpan.FromMinutes(15);

    /// <summary><see cref="TimeSpan"/> twin of <see cref="DailyRefreshStartOffset"/>, pinned equal to the
    /// string and pinned STRICTLY BELOW <see cref="HourlyRetentionSpan"/> by
    /// TimescaleContinuousAggregateTests.</summary>
    public static readonly TimeSpan DailyRefreshStartSpan = TimeSpan.FromDays(4);

    /// <summary><see cref="TimeSpan"/> twin of <see cref="DailyChildRefreshStartOffset"/>.</summary>
    public static readonly TimeSpan DailyChildRefreshStartSpan = TimeSpan.FromDays(5);

    /// <summary>
    /// The hourly refresh policies in phase order, keyed on the VIEW name. Never on a job id: TimescaleDB assigns
    /// those per deployment, so #3012's ids name different jobs on any other store.
    ///
    /// <para>Order is asserted: policies sharing a hypertable must land on different slots, which is the lock
    /// adjacency the convoy formed on. Baseline aggregates come from <see cref="BaselineAggregates"/> so the two
    /// lists cannot drift apart.</para>
    /// </summary>
    public static readonly IReadOnlyList<string> HourlyRefreshPhaseOrder =
        HourlyAggregates.Concat(BaselineAggregates).Select(a => a.View).ToArray();

    /// <summary>
    /// Every hourly continuous aggregate with its CREATE, in the order <see cref="HourlyRefreshPhaseOrder"/>
    /// derives from. It lets the grid's invariant be checked against the shipped definitions: policies
    /// contending for the same relation (the one each CREATE selects <c>FROM</c>) must start at different
    /// minutes, so a new aggregate is covered when registered.
    /// </summary>
    public static readonly IReadOnlyList<(string CreateSql, string View)> HourlyRefreshDefinitions =
        HourlyAggregates.Concat(BaselineAggregates).ToArray();

    /// <summary>
    /// The grouping columns that identify a single statement or plan, whose distinct count follows the workload. They
    /// decide the light band's spacing (#3185, #3183), since a refresh's cost follows its reduction ratio, not its row
    /// count. <see cref="LogLightRefreshSpacingBreach"/> reports a light view that is slow for another reason.
    /// </summary>
    public static readonly IReadOnlyList<string> PerStatementGroupingColumns = new[]
    {
        "query_hash",
        "sql_handle",
        "query_id",
        "plan_id",
        "runtime_stats_interval_id",
        "first_execution_time",
    };

    /// <summary>
    /// The hourly views whose GROUP BY reaches a <see cref="PerStatementGroupingColumns"/> column.
    /// <para>MUST stay declared after <see cref="HourlyRefreshDefinitions"/> and before
    /// <see cref="CompressionPhaseMinutes"/>, else it is empty during that initializer and nothing goes red.</para>
    /// </summary>
    private static readonly HashSet<string> UnboundedCardinalityRefreshViews =
        HourlyRefreshDefinitions
            .Where(definition => GroupKeyIsUnboundedCardinality(definition.CreateSql))
            .Select(definition => definition.View)
            .ToHashSet(StringComparer.Ordinal);

    /// <summary>
    /// The hourly aggregates whose source is another hourly aggregate (#8053), found from each CREATE's
    /// <c>FROM collect.&lt;relation&gt;</c>. Both are <c>materialized_only</c>, so the child must run after its parent
    /// or every bucket arrives an hour late. They take the tail of the hour
    /// (<see cref="HierarchicalRefreshTailStartMinute"/>), so the light band's first positions must hold no
    /// unbounded-cardinality member (<see cref="UnboundedLightBandOffset"/>).
    /// <para>Declared after <see cref="HourlyRefreshDefinitions"/> and before <see cref="CompressionPhaseMinutes"/>
    /// for static-initializer order.</para>
    /// </summary>
    private static readonly HashSet<string> HierarchicalHourlyRefreshViews =
        HourlyRefreshDefinitions
            .Where(definition => HourlyRefreshDefinitions.Any(parent =>
                string.Equals(parent.View, RefreshSourceRelationFor(definition.CreateSql), StringComparison.Ordinal)))
            .Select(definition => definition.View)
            .ToHashSet(StringComparer.Ordinal);

    /// <summary>
    /// Every minute of the hour a compression policy may start on: past every refresh start by at least its band
    /// (<see cref="CompressionPhaseGuardMinutes"/> for a light refresh, the whole
    /// <see cref="HeaviestRefreshWindowMinutes"/> for <see cref="HeaviestHourlyRefreshView"/>, #3174).
    /// <para>Policies spread over the band because every newest chunk becomes eligible at the same UTC midnight
    /// (#4211).</para>
    /// <para>Declared after <see cref="HourlyRefreshPhaseOrder"/> for static-initializer order.</para>
    /// </summary>
    public static readonly IReadOnlyList<int> CompressionPhaseMinutes = BuildCompressionPhaseMinutes();

    /// <summary>
    /// The hypertables that carry a compression policy, in phase order: the collector catalog, then
    /// <c>collection_log</c>, a hypertable outside that catalog (the same <c>+ 1</c> <see cref="HypertableCount"/>
    /// accounts for).
    ///
    /// <para>Keyed on the hypertable, never a job id, because TimescaleDB assigns job ids per deployment. An
    /// unrecognised name is a foreign hypertable (a bring-your-own store's table or a fixture) and is left unphased
    /// instead of throwing.</para>
    /// </summary>
    public static readonly IReadOnlyList<string> CompressionPhaseOrder =
        HypertableTables.Select(t => t.TargetTable).Append(CollectionLogTable).ToArray();

    /// <summary>
    /// The hypertables whose compression runs are long enough to spread across the band
    /// (<see cref="s_compressionPhaseSlots"/>, #3678), longest first because clearance falls a minute per minute
    /// (<see cref="CompressionMinuteClearanceMinutes"/>).
    /// <para>Membership is measured. A member leaving the catalog is caught by a test, since throwing in this static
    /// initializer would take down every retention and compression statement.</para>
    /// </summary>
    public static readonly IReadOnlyList<string> HeaviestCompressionTables = new[]
    {
        "query_store_stats",
        "query_stats",
        "query_snapshots",
    };

    /// <summary>
    /// Which slot of <see cref="CompressionPhaseMinutes"/> each hypertable's policy starts on: the heavy tables
    /// (<see cref="HeaviestCompressionTables"/>) spread evenly, the rest fill the other seats in registry order. A
    /// catalog past the seats wraps instead of throwing (#3174).
    /// <para>Declared after <see cref="CompressionPhaseMinutes"/> and <see cref="CompressionPhaseOrder"/> for
    /// static-initializer order.</para>
    /// </summary>
    private static readonly Dictionary<string, int> s_compressionPhaseSlots = BuildCompressionPhaseSlots();

    /// <summary><see cref="TimeSpan"/> twin of <see cref="PolicyJobRetryPeriod"/>, pinned equal to the string and
    /// inside the floor and the hourly reload by TimescaleJobRetryAndDailyWindowTests.</summary>
    public static readonly TimeSpan PolicyJobRetrySpan = TimeSpan.FromMinutes(15);

    /// <summary>The scheduler's floor on a crashed job's wait: it re-runs the job no sooner than this after a job-list
    /// reload, so no job alteration anywhere in this product may recur more often than this (#8302).</summary>
    public static readonly TimeSpan PolicyJobListReloadFloorSpan = TimeSpan.FromMinutes(5);

    /// <summary>A chunk whose last vacuum (manual or automatic) is younger than this is left alone (#9274), so a vacuum that could set no
    /// page because an old snapshot was open is retried at most once an hour.</summary>
    public static readonly TimeSpan RollupVacuumMinAge = TimeSpan.FromHours(1);

    /// <summary>How long <see cref="EnsureRollupChunkVisibilityAsync"/> keeps starting vacuums (#9274): once this much time has passed since
    /// the step began it starts no new one, and a vacuum already running finishes. The chunks it did not reach wait for the next hourly pass,
    /// worst lag first. The step is the last in the hourly list and runs inside its five-minute budget, so this bounds how much of that budget it
    /// can take.</summary>
    public static readonly TimeSpan RollupVacuumStepBudget = TimeSpan.FromSeconds(60);

    /// <summary><see cref="TimeSpan"/> twin of <see cref="RawRetentionInterval"/> for callers doing arithmetic
    /// (the #1665 partial-window notice). RetentionTierRouterTests pins the two equal, as does the all-five
    /// sweep in TimescaleContinuousAggregateTests (#1905), so they can't drift.</summary>
    public static readonly TimeSpan RawRetentionSpan = TimeSpan.FromDays(4);

    /// <summary><see cref="TimeSpan"/> twin of <see cref="IntervalRetentionInterval"/>, pinned equal by
    /// TimescaleContinuousAggregateTests. The ORDERING that keeps the raw arming gate satisfiable — this
    /// strictly greater than <see cref="RawRetentionSpan"/> — is no longer pinned here by hand: it is one pair
    /// in the walk over <see cref="RetentionPolicies"/> (#1905).</summary>
    public static readonly TimeSpan IntervalRetentionSpan = TimeSpan.FromDays(7);

    /// <summary><see cref="TimeSpan"/> twin of <see cref="IntervalDailyRetentionInterval"/>, pinned equal by
    /// TimescaleContinuousAggregateTests. A consumer that expires before its source holds its source's purge forever (#1877),
    /// so the walk over <see cref="RetentionPolicies"/> checks the ordering against <see cref="IntervalRetentionSpan"/> (#1905).</summary>
    public static readonly TimeSpan IntervalDailyRetentionSpan = TimeSpan.FromDays(12);

    /// <summary><see cref="TimeSpan"/> twin of <see cref="HourlyRetentionInterval"/>; pinned equal by
    /// RetentionTierRouterTests and by the all-five sweep in TimescaleContinuousAggregateTests (#1905).
    /// <see cref="RetentionTierRouter.HourlyMaxAge"/> is derived from this, so the read side cannot be left
    /// behind when the horizon moves (#1937).</summary>
    public static readonly TimeSpan HourlyRetentionSpan = TimeSpan.FromDays(90);

    /// <summary>
    /// The raw tables and every aggregate that must cover each before a purge, shared by
    /// <see cref="EnsureRetentionPoliciesAsync"/> and the catalog sweep's drop (#1784). Coverage is a list because a
    /// raw table can have several consumers (#1849).
    /// </summary>
    public static readonly IReadOnlyList<(string Relation, string TimeColumn, IReadOnlyList<string> Coverage)> RawTierCoverage =
        new (string, string, IReadOnlyList<string>)[]
    {
        /* LC (#3653): named through RequireSuccessorOf rather than the legacy hourlies directly. A gate still
           keyed on query_stats_hourly/procedure_stats_hourly would eventually find them EMPTY — their OWN
           retention policy (RetentionPolicies, unchanged by LC) keeps trimming their chunks at
           HourlyRetentionInterval while the freeze stops anything from refilling them past that point — and
           hold the raw purge forever with no self-release. See SupersededHourlyRollups for the full story.
           query_stats has TWO consumers, same #1849 reason query_store_stats does below: the query-grain
           successor AND query_stats_db_interval_hourly (CreateQueryStatsDbIntervalHourlySql), the db-grain
           successor, both read raw collect.query_stats directly, so raw cannot purge over history either is
           missing. #10226: the query and procedure successors are frozen too (FrozenRollupAggregates), so each raw table's query-grain
           consumer is its io hourly, the one relation per grain that still refreshes. A gate keyed on a frozen interval hourly would hold the purge
           once its retention trimmed it, the LC reason above. */
        ("query_stats", "collection_time", new[] { QueryStatsIoHourlyView, RequireSuccessorOf(QueryStatsDbHourlyView) }),
        ("procedure_stats", "collection_time", new[] { ProcedureStatsIoHourlyView }),
        /* query_store_stats is not one of #3653's legacy six (see FrozenRollupAggregates) — both consumers
           below go on refreshing, so their coverage is still named directly. A store at the legacy hourly's freeze point
           (LegacyQueryStoreHourlyFreezes) stops waiting on the first one: MeasureRetentionCoverageAsync leaves it out of
           the slots it measures, at the same read that detaches its refresh policy. */
        ("query_store_stats", "collection_time", new[] { QueryStoreStatsHourlyView, QueryStoreStatsIntervalHourlyView }),
    };

    /// <summary>
    /// #4299: the raw relation names from <see cref="RawTierCoverage"/>, the set the sweep checks a policy against to
    /// decide whether it is one of the three raw jobs that never run on TimescaleDB's own scheduler
    /// (<see cref="ConvergeRawArmedStateSql"/>, <see cref="RawArmedReadExpression"/>).
    /// </summary>
    public static readonly IReadOnlyList<string> RawRelations =
        RawTierCoverage.Select(t => t.Relation).ToArray();

    /// <summary>
    /// Every retention policy this store attaches, each naming the tiers that must cover it before arming (#1680).
    /// <para>A consumer must outlive its entry, or it would hold its source's purge forever (#1877, #1905). A leaf
    /// baseline tier is covered by the baseline computation (#1757).</para>
    /// <para>Declared after <see cref="RawTierCoverage"/> and <see cref="BaselineAggregates"/> for static-initializer
    /// order.</para>
    /// </summary>
    public static readonly IReadOnlyList<(string Relation, string DropAfter, string TimeColumn, IReadOnlyList<string> Coverage)> RetentionPolicies =
        RawTierCoverage
            .Select(t => (Relation: t.Relation, DropAfter: RawRetentionInterval, TimeColumn: t.TimeColumn, Coverage: t.Coverage))
            .Concat(new (string Relation, string DropAfter, string TimeColumn, IReadOnlyList<string> Coverage)[]
        {
            (Relation: QueryStatsHourlyView,      DropAfter: HourlyRetentionInterval, TimeColumn: "bucket",          Coverage: new[] { QueryStatsDailyView }),
            (Relation: ProcedureStatsHourlyView,  DropAfter: HourlyRetentionInterval, TimeColumn: "bucket",          Coverage: new[] { ProcedureStatsDailyView }),
            (Relation: QueryStoreStatsHourlyView, DropAfter: HourlyRetentionInterval, TimeColumn: "bucket",          Coverage: new[] { QueryStoreStatsDailyView }),
            (Relation: QueryStatsDbHourlyView,    DropAfter: HourlyRetentionInterval, TimeColumn: "bucket",          Coverage: new[] { QueryStatsDbDailyView }),

            /* The interval-honest hourly successors (#3653, Q12) took the LEAF RULE (#1757) at Q12: nothing was
               hierarchical from them yet, so their consumer was the routed READ, which past HourlyMaxAge went to
               the LEGACY daily — the same relation SupersededHourlyRollups' legacy hourly fed, over the same raw
               rows. #3653's LB gave each successor its own successor DAILY, hierarchical from it exactly the way
               the legacy trio's own daily is hierarchical from the legacy hourly (SupersededDailyRollups); LC's
               freeze retired the leaf shape along with the legacy trio itself. Coverage now names that successor
               daily — derived through RequireSuccessorDailyOf rather than the legacy daily, because the legacy
               daily is the one relation LC already froze off the refresh grid
               (RemoveFrozenRollupRefreshPolicySql): its own coverage floor stopped advancing at the freeze, so
               gating the successor's drop_chunks on it would never actually ask whether the RIGHT consumer — the
               successor daily — has materialized the bucket about to be dropped, which is precisely the "never
               drop what your consumer has not captured yet" failure this whole list exists to prevent (see the
               summary above). What the gate protects is unchanged: the coarsened history a successor bucket
               summarizes once it is purged at 90 days. */
            (Relation: QueryStatsIntervalHourlyView,     DropAfter: HourlyRetentionInterval, TimeColumn: "bucket", Coverage: new[] { RequireSuccessorDailyOf(QueryStatsIntervalHourlyView) }),
            (Relation: ProcedureStatsIntervalHourlyView, DropAfter: HourlyRetentionInterval, TimeColumn: "bucket", Coverage: new[] { RequireSuccessorDailyOf(ProcedureStatsIntervalHourlyView) }),
            (Relation: QueryStatsDbIntervalHourlyView,   DropAfter: HourlyRetentionInterval, TimeColumn: "bucket", Coverage: new[] { RequireSuccessorDailyOf(QueryStatsDbIntervalHourlyView) }),

            /* #5329: the two io hourlies are LEAVES (#1757's rule): Coverage names the aggregate itself. The leaf
               rule's one assumption is that NOTHING is built from io -- no daily, no hierarchical view -- so no
               consumer's floor has to be waited on. The day a daily is built from either, that daily belongs
               in Coverage here (as RequireSuccessorDailyOf does for the interval pair) or this purge could
               drop buckets the new daily has not captured. They are in RawTierCoverage (#10226): the readers that
               name them answer from them, so the raw purge waits for each to hold the window it drops. #10226: each io
               daily is built from its io hourly, so Coverage names that daily, as it names the interval daily for the
               interval pair: the io hourly drops only the buckets its daily has captured. */
            (Relation: QueryStatsIoHourlyView,           DropAfter: HourlyRetentionInterval, TimeColumn: "bucket", Coverage: new[] { QueryStatsIoDailyView }),
            (Relation: ProcedureStatsIoHourlyView,       DropAfter: HourlyRetentionInterval, TimeColumn: "bucket", Coverage: new[] { ProcedureStatsIoDailyView }),

            /* #9960: the hourly sample-count children are LEAVES (#1757's rule): their one reader is the hour ledger guard, so Coverage names
               the aggregate itself, and each keeps its parent's horizon. */
            (Relation: IntervalHourlySampleCounts.QueryStatsView,     DropAfter: HourlyRetentionInterval, TimeColumn: "bucket", Coverage: new[] { IntervalHourlySampleCounts.QueryStatsView }),
            (Relation: IntervalHourlySampleCounts.ProcedureStatsView, DropAfter: HourlyRetentionInterval, TimeColumn: "bucket", Coverage: new[] { IntervalHourlySampleCounts.ProcedureStatsView }),

            /* #10226: the io hourlies' sample-count children are leaves too, with their parents' horizon. */
            (Relation: IoHourlySampleCounts.QueryStatsView,     DropAfter: HourlyRetentionInterval, TimeColumn: "bucket", Coverage: new[] { IoHourlySampleCounts.QueryStatsView }),
            (Relation: IoHourlySampleCounts.ProcedureStatsView, DropAfter: HourlyRetentionInterval, TimeColumn: "bucket", Coverage: new[] { IoHourlySampleCounts.ProcedureStatsView }),

            /* The corrected Query Store tier (#1849, extended by #1869).

               L1 has THREE consumers. Two because the corrected daily is its SIBLING rather than the corrected
               hourly's child (identity-width hierarchical CAGGs are leaves — see
               CreateQueryStoreStatsCorrectedDailySql), and a third because #1869 hung the interval-grain DAILY
               layer off it as well. All three are named, so L1 cannot purge over history ANY of them is still
               missing — and the third is the load-bearing one on a store taking this build, because that store
               has a fully-caught-up L1 and an empty interval_daily, which is precisely the state where a gate
               reading only the older two would drop the only copy of history the day-grain daily has never
               seen. That store's L1 policy was ALREADY ARMED under #1849, and until #1877 the gate could only
               arm — so it kept purging while the new consumer held nothing, capping how deep the day-grain
               daily could ever be backfilled. The sweep now RE-HOLDS it on the measured shortfall.

               The corrected HOURLY is a leaf, so the leaf rule applies (#1757): its consumer is the composed
               READ, which routes past HourlyRouteMaxAge to the corrected DAILY — exactly the relationship the
               original hourly has to the original daily, so it takes the same horizon and the same coverage
               tier.

               The interval-grain DAILY (#1869) mirrors L1 one level down: one consumer (the day-grain daily it
               feeds), and a short horizon that must still EXCEED L1's, since it is what L1's own gate waits on.
               Both composer-grain dailies are kept indefinitely and get no policy. */
            (Relation: QueryStoreStatsIntervalHourlyView,  DropAfter: IntervalRetentionInterval,      TimeColumn: "bucket", Coverage: new[] { QueryStoreStatsCorrectedHourlyView, QueryStoreStatsCorrectedDailyView, QueryStoreStatsIntervalDailyView }),
            (Relation: QueryStoreStatsCorrectedHourlyView, DropAfter: HourlyRetentionInterval,        TimeColumn: "bucket", Coverage: new[] { QueryStoreStatsCorrectedDailyView }),
            (Relation: QueryStoreStatsIntervalDailyView,   DropAfter: IntervalDailyRetentionInterval, TimeColumn: "bucket", Coverage: new[] { QueryStoreStatsDayGrainDailyView }),

            /* #3893: the fleet collection-health rollup is a LEAF (#1757's rule): its consumer is the seven-day
               fleet read, so Coverage names the aggregate itself, the baseline tier's shape. 8 days - the
               arithmetic is on CollectionHealthRetentionInterval. */
            (Relation: CollectionHealthHourlyView, DropAfter: CollectionHealthRetentionInterval, TimeColumn: "bucket", Coverage: new[] { CollectionHealthHourlyView }),

            /* #8549: the daily wait totals are a LEAF (#1757's rule): their consumer is the Daily Summary's 30-day read, so Coverage names
               the aggregate itself. 35 days, the baseline tier's span, five days past the 30-day window. */
            (Relation: WaitStatsDailyView, DropAfter: BaselineRetentionInterval, TimeColumn: "bucket", Coverage: new[] { WaitStatsDailyView }),

            /* #8824: the hourly wait totals are a LEAF too: the open-day read is their only consumer, and the daily rollup above holds
               everything older, so Coverage names the aggregate itself. 5 days, one past the four days its refresh policy re-materializes. */
            (Relation: WaitStatsHourlyView, DropAfter: WaitStatsHourlyRetentionInterval, TimeColumn: "bucket", Coverage: new[] { WaitStatsHourlyView }),

            /* #10530: the hourly CPU rollups are LEAVES: the CPU lookback past raw retention is their only consumer, so Coverage names each
               aggregate itself. 13 months, so a lookback holds a year and the same weeks of the year before. */
            (Relation: CpuHourlyRollup.SqlServerView, DropAfter: CpuHourlyRollupRetentionInterval, TimeColumn: "bucket", Coverage: new[] { CpuHourlyRollup.SqlServerView }),
            (Relation: CpuHourlyRollup.PostgresView, DropAfter: CpuHourlyRollupRetentionInterval, TimeColumn: "bucket", Coverage: new[] { CpuHourlyRollup.PostgresView }),

            /* #11213: the grant-only hourly rollup is a LEAF: the high-impact read's memory rank is its only consumer, so Coverage names the aggregate itself. 3 days, two past the one day its refresh policy re-materializes. */
            (Relation: GrantHourlyRollup.View, DropAfter: GrantHourlyRollupRetentionInterval, TimeColumn: "bucket", Coverage: new[] { GrantHourlyRollup.View }),

            /* #11213: the pick hourly rollup is a LEAF too: the high-impact sample lookup is its only consumer, so Coverage names the aggregate itself. 3 days, two past the one day its refresh policy re-materializes. */
            (Relation: PickHourlyRollup.View, DropAfter: PickHourlyRollupRetentionInterval, TimeColumn: "bucket", Coverage: new[] { PickHourlyRollup.View }),
        })
        /* The seven baseline-tier policies (#1757; nine until #2007). Coverage is the tier ITSELF: see the leaf rule in the
           summary above -- their consumer is the baseline computation, whose capture requirement is the
           30-day window, and BaselineRetentionSpan (35d) exceeds it by construction. */
        .Concat(BaselineAggregates.Select(a =>
            (Relation: a.View, DropAfter: BaselineRetentionInterval, TimeColumn: "bucket", Coverage: (IReadOnlyList<string>)new[] { a.View })))
        .ToArray();

    /// <summary>
    /// #9695: how far past its horizon a held relation's oldest row may be and still count as having just crossed it. Two hourly
    /// passes wide, so a skipped pass still sees the crossing. A held policy purges nothing, so the oldest row stays put while the
    /// cutoff moves past it.
    /// </summary>
    internal static readonly TimeSpan HorizonCrossingWindow = TimeSpan.FromHours(2);

    /// <summary>
    /// The margin a continuous aggregate's <c>compress_after</c> keeps above its refresh <c>start_offset</c>: one raw
    /// chunk. A refresh into a compressed chunk does not fail on 2.28.1: it decompresses it and leaves it partial until
    /// the next run. So <c>compress_after &gt;= start_offset + bucket</c> keeps the ranges disjoint. Only the baseline
    /// and <c>--backfill-rollups</c> refreshes reach past the window (#3581).
    /// </summary>
    public static readonly TimeSpan AggregateCompressMarginSpan = TimeSpan.FromDays(ChunkIntervalDays);

    /// <summary>
    /// <c>compress_after</c> for every aggregate whose refresh policy is HOURLY: <see cref="HourlyRefreshStartSpan"/> plus
    /// <see cref="AggregateCompressMarginSpan"/>. That covers <see cref="HourlyAggregates"/> and <see cref="BaselineAggregates"/>,
    /// including the interval-identity layers with the shortest retention (<see cref="IntervalRetentionInterval"/>). See the chunk-width
    /// paragraph on <see cref="EnsureAggregateCompressionAsync"/>.
    /// </summary>
    public static readonly TimeSpan HourlyAggregateCompressAfterSpan = HourlyRefreshStartSpan + AggregateCompressMarginSpan;

    /// <summary>
    /// <c>compress_after</c> for every aggregate whose refresh policy is DAILY: <see cref="DailyRefreshStartSpan"/> plus
    /// <see cref="AggregateCompressMarginSpan"/> (6 days for the daily-parented child). That covers <see cref="DailyAggregates"/>. Their
    /// refresh keeps finish-to-start scheduling (<see cref="AddDailyRefreshPolicySql"/>), so it drifts, and the separation from
    /// compression is carried by the WINDOW arithmetic, not by where either job starts.
    /// </summary>
    public static readonly TimeSpan DailyAggregateCompressAfterSpan = DailyRefreshStartSpan + AggregateCompressMarginSpan;

    /// <summary><see cref="TimeSpan"/> twin of <see cref="AggregateCompressionScheduleInterval"/>, pinned equal
    /// by test; <see cref="EnsureAggregateCompressionAsync"/> compares a live job's cadence against this in
    /// seconds, the same way the raw converge does, so <c>1 day</c> and <c>24:00:00</c> never read as a
    /// difference.</summary>
    public static readonly TimeSpan AggregateCompressionScheduleSpan = TimeSpan.FromDays(1);

    /// <summary>
    /// Every continuous aggregate this product owns, in the order that sets each one's hour on the daily band
    /// (<see cref="AggregateCompressionBandHourFor"/>). Derived from <see cref="HourlyAggregates"/>,
    /// <see cref="DailyAggregates"/> and <see cref="BaselineAggregates"/>, and declared after them for
    /// static-initializer order.
    /// </summary>
    public static readonly IReadOnlyList<(string CreateSql, string View, bool Hourly)> AggregateCompressionTargets =
        HourlyAggregates.Select(a => (a.CreateSql, a.View, Hourly: true))
            .Concat(DailyAggregates.Select(a => (a.CreateSql, a.View, Hourly: false)))
            .Concat(BaselineAggregates.Select(a => (a.CreateSql, a.View, Hourly: true)))
            .ToArray();

    /// <summary>
    /// One catalog round trip answering "which retention rollups exist in THIS store?", the availability input to
    /// <see cref="RetentionTierRouter.Resolve(DateTime, DateTime, bool, bool)"/>. <c>to_regclass</c> needs no table
    /// privilege and returns NULL for a missing relation, so it is safe under the viewer's least-privilege role.
    /// Column order matches <see cref="RollupAvailability"/>'s constructor.
    /// </summary>
    public static readonly string RollupProbeSql =
        "SELECT " +
        $"to_regclass('collect.{QueryStatsHourlyView}') IS NOT NULL, " +
        $"to_regclass('collect.{QueryStatsDailyView}') IS NOT NULL, " +
        $"to_regclass('collect.{QueryStatsDbHourlyView}') IS NOT NULL, " +
        $"to_regclass('collect.{QueryStatsDbDailyView}') IS NOT NULL, " +
        $"to_regclass('collect.{ProcedureStatsHourlyView}') IS NOT NULL, " +
        $"to_regclass('collect.{ProcedureStatsDailyView}') IS NOT NULL, " +
        $"to_regclass('collect.{QueryStoreStatsHourlyView}') IS NOT NULL, " +
        $"to_regclass('collect.{QueryStoreStatsDailyView}') IS NOT NULL, " +
        /* The corrected Query Store rollups (#1849). A store on an older service has none of them and reads
           fall back to the pair above — the same per-tier degrade #1664/#1665 built, which is why these need
           no schema migration or version gate: existence IS the probe. */
        $"to_regclass('collect.{QueryStoreStatsIntervalHourlyView}') IS NOT NULL, " +
        $"to_regclass('collect.{QueryStoreStatsCorrectedHourlyView}') IS NOT NULL, " +
        $"to_regclass('collect.{QueryStoreStatsCorrectedDailyView}') IS NOT NULL, " +
        /* The day-grain daily and its dedup layer (#1869) — the same existence-is-the-probe degrade, so a
           store on a #1849-era service keeps reading the corrected daily and needs no version gate either. */
        $"to_regclass('collect.{QueryStoreStatsIntervalDailyView}') IS NOT NULL, " +
        $"to_regclass('collect.{QueryStoreStatsDayGrainDailyView}') IS NOT NULL, " +
        /* The interval-honest hourly successors (#3653, Q12) — existence-is-the-probe once more: a store on an
           older service has none of them, and RollupCoverage.HourlyRelationNameFor keeps every hourly-tier read on
           the legacy relation for exactly that store, with no version gate. */
        $"to_regclass('collect.{QueryStatsIntervalHourlyView}') IS NOT NULL, " +
        $"to_regclass('collect.{ProcedureStatsIntervalHourlyView}') IS NOT NULL, " +
        $"to_regclass('collect.{QueryStatsDbIntervalHourlyView}') IS NOT NULL, " +
        /* The interval-honest successor DAILIES (#3653, A6) — existence-is-the-probe once more: a store whose
           service predates this build has none of them, and reads route to the legacy daily for exactly that
           store, with no version gate. */
        $"to_regclass('collect.{QueryStatsIntervalDailyView}') IS NOT NULL, " +
        $"to_regclass('collect.{ProcedureStatsIntervalDailyView}') IS NOT NULL, " +
        $"to_regclass('collect.{QueryStatsDbIntervalDailyView}') IS NOT NULL, " +
        /* The two hourly rollups that carry logical reads (#5329) — existence-is-the-probe once more: a store
           whose ensure sweep has not made them yet has none, and a reads ranking stays on raw for exactly that
           store, with no version gate. */
        $"to_regclass('collect.{QueryStatsIoHourlyView}') IS NOT NULL, " +
        $"to_regclass('collect.{ProcedureStatsIoHourlyView}') IS NOT NULL, " +
        /* #8549: the daily wait totals. Existence is the probe once more: a store on an older service, or one whose sweep has not
           made the aggregate yet, has none (or the plain view on a store without TimescaleDB), and the Daily Summary reads raw
           wait_stats for exactly that store. */
        $"to_regclass('collect.{WaitStatsDailyView}') IS NOT NULL, " +
        /* #8824: the hourly wait totals. Existence is the probe once more: a store on an older service has none, and the Daily Summary
           reads its open day from raw wait_stats for exactly that store. */
        $"to_regclass('collect.{WaitStatsHourlyView}') IS NOT NULL, " +
        /* #10226: the io dailies. Existence is the probe once more: a store whose sweep has not made them has none, and its daily readers keep the
           interval daily (RollupCoverage.IoDailyFor). */
        $"to_regclass('collect.{QueryStatsIoDailyView}') IS NOT NULL, " +
        $"to_regclass('collect.{ProcedureStatsIoDailyView}') IS NOT NULL";

    /// <summary>The hourly rollups' bucket width.
    /// <para>Declared BEFORE <see cref="RollupViews"/>: static field initializers run in declaration order, so a list
    /// declared above would capture <c>default(TimeSpan)</c> for every width and divide backfill bucket counts by zero.</para></summary>
    public static readonly TimeSpan HourlyBucket = TimeSpan.FromHours(1);

    /// <summary>The daily rollups' bucket width. See <see cref="HourlyBucket"/> on declaration order.</summary>
    public static readonly TimeSpan DailyBucket = TimeSpan.FromDays(1);

    /// <summary>
    /// Every rollup view in probe order, so the coverage probe's columns, <see cref="RollupCoverage"/>'s constructor
    /// and <see cref="RollupCoverage.RawTableFor"/> cannot drift.
    /// <para><c>RawTable</c> is where a read falls back. <c>Source</c> is what the rollup is built from: raw for
    /// hourlies, the hourly view for dailies (conflating them was #1798).</para>
    /// <para><c>BucketWidth</c> is explicit because <see cref="QueryStoreStatsCorrectedHourlyView"/> is hierarchical
    /// with hour buckets (#1849).</para>
    /// </summary>
    public static readonly (string View, string RawTable, string Source, string SourceTimeColumn, TimeSpan BucketWidth)[] RollupViews =
    {
        (QueryStatsHourlyView, "query_stats", "query_stats", "collection_time", HourlyBucket),
        (QueryStatsDailyView, "query_stats", QueryStatsHourlyView, "bucket", DailyBucket),
        (QueryStatsDbHourlyView, "query_stats", "query_stats", "collection_time", HourlyBucket),
        (QueryStatsDbDailyView, "query_stats", QueryStatsDbHourlyView, "bucket", DailyBucket),
        (ProcedureStatsHourlyView, "procedure_stats", "procedure_stats", "collection_time", HourlyBucket),
        (ProcedureStatsDailyView, "procedure_stats", ProcedureStatsHourlyView, "bucket", DailyBucket),
        (QueryStoreStatsHourlyView, "query_store_stats", "query_store_stats", "collection_time", HourlyBucket),
        (QueryStoreStatsDailyView, "query_store_stats", QueryStoreStatsHourlyView, "bucket", DailyBucket),

        /* The corrected Query Store rollups (#1849). L1 is raw-sourced; BOTH corrected views read L1 — the
           daily is L1's second child, not the corrected hourly's, so it converges to L1 like its sibling. */
        (QueryStoreStatsIntervalHourlyView, "query_store_stats", "query_store_stats", "collection_time", HourlyBucket),
        (QueryStoreStatsCorrectedHourlyView, "query_store_stats", QueryStoreStatsIntervalHourlyView, "bucket", HourlyBucket),
        (QueryStoreStatsCorrectedDailyView, "query_store_stats", QueryStoreStatsIntervalHourlyView, "bucket", DailyBucket),

        /* The day-grain daily and its dedup layer (#1869) — L1's THIRD child, and the first rollup in this
           list whose own source is itself hierarchical. Both are DAY-bucketed, which is why the explicit
           BucketWidth above is what keeps the backfill honest here as well. */
        (QueryStoreStatsIntervalDailyView, "query_store_stats", QueryStoreStatsIntervalHourlyView, "bucket", DailyBucket),
        (QueryStoreStatsDayGrainDailyView, "query_store_stats", QueryStoreStatsIntervalDailyView, "bucket", DailyBucket),

        /* The interval-honest hourly successors (#3653, Q12): raw-sourced, so depth 0 in the backfill order and
           probed for coverage like any other hourly. Registering them HERE is what puts them on the
           --backfill-rollups plan (RollupBackfill.Targets derives from this list), in the coverage probe every
           hourly-tier reader routes on, and under RollupCoverage.HourlyRelationNameFor's supply choice. */
        (QueryStatsIntervalHourlyView, "query_stats", "query_stats", "collection_time", HourlyBucket),
        (ProcedureStatsIntervalHourlyView, "procedure_stats", "procedure_stats", "collection_time", HourlyBucket),
        (QueryStatsDbIntervalHourlyView, "query_stats", "query_stats", "collection_time", HourlyBucket),

        /* The two hourly rollups that carry logical reads (#5329): raw-sourced, depth 0 in the backfill order,
           hourly-bucketed. Registering them HERE puts them on --backfill-rollups, in the coverage probe and in
           MaterializationHoleTargets. They are named in RawTierCoverage (readers name them on floors and
           ceilings alone, so raw is held until a hole in them is repaired) and NOT in SupersededHourlyRollups
           (nothing older is stitched to them). */
        (QueryStatsIoHourlyView, "query_stats", "query_stats", "collection_time", HourlyBucket),
        (ProcedureStatsIoHourlyView, "procedure_stats", "procedure_stats", "collection_time", HourlyBucket),

        /* The interval-honest successor DAILIES (#3653, A6): hierarchical from the interval-honest hourly
           successors just above, so RawTable is still the raw table two hops down and Source is the successor
           HOURLY (not the legacy). Registering them here puts them on the --backfill-rollups plan
           (RollupBackfill.Targets derives from this list, ordered after their hourly source by SourceDepth),
           in the coverage probe, and under the eventual daily-tier routing. */
        (QueryStatsIntervalDailyView, "query_stats", QueryStatsIntervalHourlyView, "bucket", DailyBucket),
        (ProcedureStatsIntervalDailyView, "procedure_stats", ProcedureStatsIntervalHourlyView, "bucket", DailyBucket),
        (QueryStatsDbIntervalDailyView, "query_stats", QueryStatsDbIntervalHourlyView, "bucket", DailyBucket),

        /* #10226: the io dailies, hierarchical from the io hourlies. Registered here so the coverage probe measures their floors and ceilings
           (RollupCoverage.IoDailyFor reads them), the backfill verb orders them after their hourly source, and the hole scan sees them. */
        (QueryStatsIoDailyView, "query_stats", QueryStatsIoHourlyView, "bucket", DailyBucket),
        (ProcedureStatsIoDailyView, "procedure_stats", ProcedureStatsIoHourlyView, "bucket", DailyBucket),
    };

    /// <summary>
    /// The raw-sourced <see cref="OffGridAggregates"/> that <c>--backfill-rollups</c> and the hole scan walk (#10530),
    /// in <see cref="RollupViews"/> row shape. Kept out of <see cref="RollupViews"/> because no reader routes on their
    /// floors.
    /// </summary>
    public static readonly (string View, string RawTable, string Source, string SourceTimeColumn, TimeSpan BucketWidth)[] OffGridBackfillRollups =
    {
        (CpuHourlyRollup.SqlServerView, "cpu_utilization_stats", "cpu_utilization_stats", "collection_time", HourlyBucket),
        (CpuHourlyRollup.PostgresView, "pg_cpu_utilization", "pg_cpu_utilization", "collection_time", HourlyBucket),
    };

    /// <summary>The three raw tables the rollups roll up, in coverage-probe order (deduplicated
    /// <see cref="RollupViews"/>).</summary>
    public static readonly string[] RolledRawTables = { "query_stats", "procedure_stats", "query_store_stats" };

    /// <summary>
    /// The rollup floor cache, one per store (<see cref="RollupStoreKey"/>: host, port, database), not per
    /// <see cref="NpgsqlDataSource"/>, because several data sources on one store would each pay the cold
    /// <c>min(bucket)</c> sort (#4957). Entries record the database OID (<see cref="RollupChunkIdentity"/>), and each
    /// cache is lock-guarded since timer and on-demand calls race.
    /// </summary>
    private static readonly ConcurrentDictionary<string, RollupFloorCache> RollupFloorCaches = new(StringComparer.Ordinal);

    /// <summary>
    /// Bounds how long a cached rollup floor is reused while its oldest chunk is unchanged (#4553): a retention DELETE
    /// inside that chunk moves the true floor later with no catalog signal.
    /// <para>Past this age, or when only the oldest chunk changed, the caller gets the cached floor at once while the
    /// store's background drain re-measures (#5808). The changed-chunk answer is
    /// <see cref="RollupCoverage.FloorsPending"/>, so no caller caches it. A changed hypertable or database is never
    /// served the old floor.</para>
    /// </summary>
    internal static readonly TimeSpan RollupFloorMaxReuse = TimeSpan.FromHours(1);

    /// <summary>
    /// Consecutive busy results per object across hourly passes, for the process lifetime. A reset clears EVERY key, so a test
    /// that counts passes gives <see cref="TryRunBoundedDdlAsync(NpgsqlConnection, IReadOnlyList{string}, ILogger, string, CancellationToken, BoundedDdlBusyStreaks)"/>
    /// its own registry (#5672).
    /// </summary>
    internal static readonly BoundedDdlBusyStreaks BusyStreaks = new();

    /// <summary>
    /// #11955: the TimescaleDB release from which the lists below work. An explicit <c>timescaledb.sparse_index</c> list exists from 2.22, blooms
    /// over several columns from 2.26, and 2.27 changed how those are stored, so it does not read the ones 2.26 wrote.
    /// </summary>
    public static readonly Version RestartRowSparseIndexMinVersion = new(2, 27);

    /// <summary><see cref="TimeSpan"/> twin of <see cref="CollectionHealthRefreshStartOffset"/>, pinned equal
    /// by test.</summary>
    public static readonly TimeSpan CollectionHealthRefreshStartSpan = TimeSpan.FromDays(8);

    /// <summary>The one consumer's window (<c>DarlingFleetReader</c>'s seven-day fleet collection-health read).
    /// <see cref="CollectionHealthRefreshStartSpan"/> must be at least this plus a bucket (pinned).</summary>
    public static readonly TimeSpan CollectionHealthConsumerWindow = TimeSpan.FromDays(7);

    /// <summary><see cref="TimeSpan"/> twin of <see cref="CollectionHealthRefreshScheduleInterval"/>, pinned
    /// equal by test.</summary>
    public static readonly TimeSpan CollectionHealthRefreshScheduleSpan = TimeSpan.FromHours(1);

    /// <summary>What one refresh run is allowed to take in the tail-age bound below — one hour, far above
    /// what a steady-state run takes (0.12 s for a whole fleet hour, measured in the #3893 PR).</summary>
    public static readonly TimeSpan CollectionHealthRefreshRunAllowance = TimeSpan.FromHours(1);

    /// <summary><see cref="TimeSpan"/> twin of <see cref="CollectionHealthRetentionInterval"/>, pinned equal by
    /// test.</summary>
    public static readonly TimeSpan CollectionHealthRetentionSpan = TimeSpan.FromDays(8);

    /// <summary>
    /// Continuous aggregates that are on no registry list (no grid minute or compression target), each with its policy
    /// builder (#3893). The sweep appends them last so a member built from one finds its parent (#9960).
    /// </summary>
    public static readonly (string CreateSql, string View, Func<string> PolicySql)[] OffGridAggregates =
    {
        (CreateCollectionHealthHourlySql, CollectionHealthHourlyView, AddCollectionHealthRefreshPolicySql),
        /* #8549: the daily wait totals, off the grid for the reason the entry above is: a grid member costs the heaviest refresh
           window lead time, and its refresh only works once a day. The daily policy has no grid minute. */
        (CreateWaitStatsDailySql, WaitStatsDailyView, AddWaitStatsDailyRefreshPolicySql),
        /* #8824: the hourly wait totals under the Daily Summary's open-day read, off the grid for the same reason as the daily ones. */
        (CreateWaitStatsHourlySql, WaitStatsHourlyView, AddWaitStatsHourlyRefreshPolicySql),
        /* #8549: the oldest-run rollup under the Job History note, off the grid for the same reason as the daily wait totals. */
        (CreateJobHistoryOldestDailySql, JobHistoryOldestDailyView, AddJobHistoryOldestDailyRefreshPolicySql),
        /* #10530: the hourly CPU rollups kept 13 months, off the grid for the same reason as the hourly wait totals. Raw-sourced. */
        (CpuHourlyRollup.CreateSqlServerSql, CpuHourlyRollup.SqlServerView, CpuHourlyRollup.AddSqlServerRefreshPolicySql),
        (CpuHourlyRollup.CreatePostgresSql, CpuHourlyRollup.PostgresView, CpuHourlyRollup.AddPostgresRefreshPolicySql),
        /* #10226: the hourly sample-count children of the two io hourlies, read by the hour ledger guard. Hierarchical, so they follow their parents,
           which HourlyAggregates creates first. Each policy names its own minute after its parent's slot (IoHourlySampleCounts), so they move no grid,
           compression or tail minute. The interval hourlies' children are frozen with their parents (FrozenRollupAggregates). */
        (IoHourlySampleCounts.CreateQueryStatsSql, IoHourlySampleCounts.QueryStatsView, IoHourlySampleCounts.AddQueryStatsRefreshPolicySql),
        (IoHourlySampleCounts.CreateProcedureStatsSql, IoHourlySampleCounts.ProcedureStatsView, IoHourlySampleCounts.AddProcedureStatsRefreshPolicySql),
        /* #11213: the grant-only hourly rollup under the high-impact read's memory rank, raw-sourced. Off the grid with the io hourly's window, and not compressed: it holds three days. */
        (GrantHourlyRollup.CreateSql, GrantHourlyRollup.View, GrantHourlyRollup.AddRefreshPolicySql),
        /* #11213: the pick hourly rollup under the high-impact sample lookup, raw-sourced. Off the grid with the grant rollup's window, and not compressed: it holds three days. */
        (PickHourlyRollup.CreateSql, PickHourlyRollup.View, PickHourlyRollup.AddRefreshPolicySql),
    };

    /// <summary>
    /// #4503: the six Query Store rollups whose <c>Create...Sql</c> carries <c>create_group_indexes = false</c>, mapped
    /// to the <c>KeptIndexesSql</c> blocks that give a fresh store the index shape a V152 upgrade keeps. Read by
    /// <see cref="EnsureContinuousAggregatesAsync"/> after each view's CREATE
    /// (<see cref="PgSchemaGeneratorTests"/> compares fresh and upgraded key order, <c>bucket DESC</c> and name).
    /// </summary>
    public static readonly IReadOnlyDictionary<string, string> QueryStoreRollupKeptIndexesSql = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        [QueryStoreStatsHourlyView] = CreateQueryStoreStatsHourlyKeptIndexesSql,
        [QueryStoreStatsCorrectedHourlyView] = CreateQueryStoreStatsCorrectedHourlyKeptIndexesSql + "\n" + CreateQueryStoreCorrectedHourlyHashCoveringIndexSql + "\n" + CreateQueryStoreCorrectedHourlyServerCoveringIndexSql,
        [QueryStoreStatsDailyView] = CreateQueryStoreStatsDailyKeptIndexesSql,
        [QueryStoreStatsCorrectedDailyView] = CreateQueryStoreStatsCorrectedDailyKeptIndexesSql + "\n" + CreateQueryStoreCorrectedDailyHashCoveringIndexSql,
        [QueryStoreStatsIntervalDailyView] = CreateQueryStoreStatsIntervalDailyKeptIndexesSql,
        [QueryStoreStatsDayGrainDailyView] = CreateQueryStoreStatsDayGrainDailyKeptIndexesSql,
    };

    /// <summary>
    /// The TimescaleDB release from which compression settings can change while compressed chunks exist (#4951): 2.14.0
    /// ("Ability to change compression settings on existing compressed hypertables at any time", upstream #6513 and
    /// #6545). Before it the ALTER is refused while any chunk is compressed. Two parts on purpose: an <c>extversion</c>
    /// of <c>2.14</c> parses as <c>2.14</c>, which a three-part <c>2.14.0</c> would rank below.
    /// </summary>
    public static readonly Version CompressionSettingsChangeWithCompressedChunksFrom = new(2, 14);

    /// <summary>
    /// The least the re-group drain waits after a chunk (#5574). It waits as long as the chunk took, so the rewrite keeps
    /// the store busy at most half the time, and never less than this, so a small chunk cannot make back-to-back rewrites.
    /// </summary>
    public static readonly TimeSpan PerfmonRegroupMinPause = TimeSpan.FromSeconds(15);

    /// <summary>perfmon_stats's wanted segmentby as <c>timescaledb_information.chunk_compression_settings</c> spells it
    /// (comma, no space), which is not how the hypertable-level view spells it.</summary>
    internal static readonly string PerfmonStatsChunkSegmentBy = PerfmonStatsSegmentBy.Replace(", ", ",", StringComparison.Ordinal);

    /// <summary>file_io_stats's wanted segmentby in the per-chunk view's spelling (#11222), as <see cref="PerfmonStatsChunkSegmentBy"/> is for perfmon_stats.</summary>
    internal static readonly string FileIoStatsChunkSegmentBy = FileIoStatsSegmentBy.Replace(", ", ",", StringComparison.Ordinal);

    /// <summary>The first TimescaleDB release with <c>timescaledb_information.chunk_compression_settings</c> (#5574).
    /// Settings can change with compressed chunks from 2.14.0 (<see cref="CompressionSettingsChangeWithCompressedChunksFrom"/>),
    /// but the per-chunk view arrived in 2.14.1. Without it the re-group cannot tell an old chunk from a new one,
    /// so the gate reads the view's presence, not a version.</summary>
    public static readonly Version PerChunkCompressionSettingsViewFrom = new(2, 14, 1);

    /// <summary>The wait between two tries of the compress half (see <see cref="PerfmonRegroupCompressAttempts"/>).</summary>
    internal static readonly TimeSpan PerfmonRegroupCompressRetryDelay = TimeSpan.FromSeconds(5);

    /// <summary>How many days back the query_stats recompress reaches (#11404): <see cref="RawRetentionSpan"/> (the raw tier's retention, 4 days, which the
    /// gated raw purge applies to query_stats) less <see cref="QueryStatsRegroupRetentionMarginDays"/>. Every read of the raw tier is inside the retention, so
    /// a chunk older than that is never read in the old order for long and ages out untouched.</summary>
    public static readonly int QueryStatsRegroupReachDays = (int)RawRetentionSpan.TotalDays - QueryStatsRegroupRetentionMarginDays;

    /// <summary>The version, whether the per-chunk and per-hypertable settings views exist, and query_stats's own orderby as
    /// <see cref="CompressionEnabledStateSql"/> spells it, in one round trip.</summary>
    private static readonly string QueryStatsRegroupStateSql = $@"
SELECT (SELECT e.extversion FROM pg_extension AS e WHERE e.extname = 'timescaledb'),
       to_regclass('timescaledb_information.chunk_compression_settings') IS NOT NULL,
       to_regclass('timescaledb_information.hypertable_compression_settings') IS NOT NULL,
       (SELECT {HypertableOrderBySpellingSql}
        FROM timescaledb_information.compression_settings AS cs
        WHERE cs.hypertable_schema = 'collect'
        AND   cs.hypertable_name = '{QueryStatsTable}'
        AND   cs.orderby_column_index IS NOT NULL)";

    /// <summary>
    /// The TimescaleDB release from which the scheduler recovers a persisted <c>next_start = -infinity</c> (#3591,
    /// upstream #9360). Older releases never run the job again (#1581). From 2.26.4 a persistent <c>-infinity</c> is a
    /// worker killed mid-run, held in a crash backoff of at least five minutes (#8302). An unreadable version counts as
    /// old. <see cref="SchedulerRecoversNegativeInfinity"/> is the test.
    /// </summary>
    public static readonly Version TimescaleNextStartSanitizedFrom = new(2, 26, 4);

    /* The stuck-Running bound floor: a compression run on a single day-chunk of 1-minute-cadence data
       finishes in seconds-to-minutes, so a run still 'Running' past this floor (when it dominates
       2x the schedule interval) has hung. Kept generous so a genuinely long first-compression of a
       large adopted store is not false-flagged; next_start = -infinity (the dominant failure mode) is
       caught immediately regardless of this.

       RAISED 2h -> 6h WITH THE TICK (#1778), and the floor is now the only thing holding this bound up.
       The bound is max(2x schedule_interval, floor). While the interval was TimescaleDB's 12-hour default
       the first term dominated at 24h and the floor never bound anything; shortening the tick to 1 hour
       collapses that term to 2h, so without this the bound would silently tighten 24h -> 2h. That would be
       a regression rather than a fix: the SAME field box that reported #1778 measured a query_stats
       compression still running at 1h33m and characterized compressions as hours-long at ~16 MB/s, so a 2h
       bound would start flagging legitimately-running compressions as stuck and the #1581 self-heal would
       re-arm a job that was doing its job. 6h clears every legitimately long run observed in the field with
       real headroom while still detecting a hung run four times sooner than the accidental 24h did. */
    private static readonly TimeSpan s_stuckRunningFloor = TimeSpan.FromHours(6);

    /// <summary>
    /// The wait before a tripped <c>-infinity</c> arm is re-read (#3575). TimescaleDB's <c>job_stats</c> view (2.28.1)
    /// takes <c>job_status</c> from <c>pg_stat_activity</c> and <c>next_start</c> from the stat row, so the start and
    /// end of a run can read as dead. The row alone looks like a dead worker's, so only a re-read separates them. Five
    /// seconds outlasts the edges and is far below the crash backoff of at least five minutes.
    /// </summary>
    public static readonly TimeSpan StuckPolicyJobConfirmDelay = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The margin a daily rollup's staleness threshold keeps below its <c>start_offset</c> (#8302): half a day under
    /// the window, so the warning comes before the next bucket falls out of it
    /// (<see cref="DailyRollupStaleAfterSpanFor"/>).
    /// <para>A source that stops producing rows leaves nothing to materialize, so a daily at or past its source's
    /// newest bucket is never stale (<see cref="IsDailyRollupStale"/>).</para>
    /// </summary>
    public static readonly TimeSpan DailyRollupStaleMarginSpan = TimeSpan.FromHours(12);

    /// <summary>
    /// The job-cadence catalog read (#2136). <see cref="StoreJobCadenceReading.JobName"/> is built <c>proc_name</c>
    /// first, which <see cref="ScheduleIntervalDoublesAsEndOffset"/> depends on. It reads <c>job_stats</c>, since the
    /// history table is empty without job-execution logging, and judges only successful runs.
    /// </summary>
    public static readonly string JobCadenceReadSql = $@"
SELECT
    j.job_id,
    j.proc_name || coalesce(' ' || j.hypertable_name, ''),
    (EXTRACT(EPOCH FROM js.last_run_duration) * 1000)::bigint,
    (EXTRACT(EPOCH FROM j.schedule_interval) * 1000)::bigint
FROM timescaledb_information.job_stats AS js
JOIN timescaledb_information.jobs AS j USING (job_id)
WHERE js.last_run_status = 'Success'
  AND NOT (
      j.hypertable_schema = 'collect'
      AND j.proc_name = 'policy_retention'
      AND j.hypertable_name = ANY(ARRAY[{string.Join(", ", RawRelations.Select(r => $"'{r}'"))}])
  )";
}

/// <summary>
/// A policy job flagged as stuck (#1581): job id, hypertable (null on an odd catalog) and the reason.
/// <para><see cref="SchedulerRetries"/> (#3591) is <c>true</c> for a <c>-infinity</c> row on a release that recovers it
/// (<see cref="TimescaleSupport.TimescaleNextStartSanitizedFrom"/>). Do not re-arm it: <c>alter_job(next_start =&gt;
/// now())</c> resets the backoff and reports "Recovered" before the job runs.</para>
/// <para><see cref="Scheduled"/> (#3816) is a second gate keeping <c>alter_job</c> off a held retention policy
/// (<see cref="TimescaleSupport.IsPolicyJobHeld"/>). <see cref="Arm"/> defaults to
/// <see cref="StuckPolicyJobArm.None"/>.</para>
/// </summary>
public sealed record StuckPolicyJob(
    long JobId,
    string? HypertableName,
    string Reason,
    bool SchedulerRetries = false,
    TimescaleSupport.StorePolicyJobFamily Family = TimescaleSupport.StorePolicyJobFamily.Compression,
    bool Scheduled = true,
    StuckPolicyJobArm Arm = StuckPolicyJobArm.None);

/// <summary>
/// One row of <see cref="TimescaleSupport.StuckPolicyJobsSql"/>, flagged or not (#3816).
/// <list type="bullet">
/// <item>The per-pass summary (#3756).</item>
/// <item>The <c>total_failures</c> arm: a job failing repeatedly without going <c>-infinity</c> is invisible to the
/// stuck arms, the #2136 cadence read and the #2813 hold check.</item>
/// </list>
/// <see cref="RelationName"/> is the user view's name for a continuous aggregate's policy.
/// </summary>
public sealed record PolicyJobRunReading(
    long JobId,
    TimescaleSupport.StorePolicyJobFamily Family,
    string? RelationName,
    bool Held,
    string? LastRunStatus,
    long TotalFailures);

/// <summary>
/// One pass of <see cref="TimescaleSupport.ReadStuckPolicyJobsAsync(NpgsqlConnection, DateTime, ILogger, CancellationToken)"/>
/// (#3816): the jobs the predicate flagged and every job it looked at.
///
/// <para><see cref="Jobs"/> is the first read's result set even when a confirm read was taken, since the confirm
/// only ratifies the <c>-infinity</c> arm. A pass that could not read yields <see cref="Unread"/>. "Nothing read" and
/// "read, and nothing flagged" are two answers (#12628): the second ends alerts, the first leaves them.</para>
/// </summary>
public sealed record StorePolicyJobHealth(
    IReadOnlyList<StuckPolicyJob> Stuck,
    IReadOnlyList<PolicyJobRunReading> Jobs)
{
    /// <summary>The unreadable pass: nothing flagged, nothing censused, and nothing may be concluded from either.</summary>
    public static StorePolicyJobHealth Unread { get; } =
        new(Array.Empty<StuckPolicyJob>(), Array.Empty<PolicyJobRunReading>()) { Read = false, StaleRollupsRead = false };

    /// <summary>False when the job statistics could not be read.</summary>
    public bool Read { get; init; } = true;

    /// <summary>False when the daily rollup watermarks could not be read, so a missing stale row does not mean caught up.</summary>
    public bool StaleRollupsRead { get; init; } = true;

    /// <summary>Jobs that read <c>-infinity</c> but whose confirm read failed: neither stuck nor clear on this pass.</summary>
    public IReadOnlyList<long> Unjudged { get; init; } = Array.Empty<long>();
}

/// <summary>
/// Which arm of <see cref="TimescaleSupport.IsPolicyJobStuck"/> fired (#3575), from
/// <see cref="TimescaleSupport.ClassifyPolicyJob"/>. <see cref="NextStartNegativeInfinity"/> reads two inputs from
/// independent sources, so a second read confirms it before it is reported. <see cref="RunningPastBound"/> is
/// judged on elapsed hours and is reported from the first read.
/// </summary>
public enum StuckPolicyJobArm
{
    /// <summary>Healthy — neither arm fired.</summary>
    None,

    /// <summary><c>next_start = -infinity</c> while the job is not reporting <c>Running</c>: the dead-job arm,
    /// and the one that races the run instant.</summary>
    NextStartNegativeInfinity,

    /// <summary><c>Running</c> since before <see cref="TimescaleSupport.StuckRunningBound"/>: the hung-run
    /// arm.</summary>
    RunningPastBound,

    /// <summary>A daily rollup whose newest materialized bucket ended more than
    /// <see cref="TimescaleSupport.DailyRollupStaleAfterSpanFor"/> ago while its source holds a newer bucket (#8302):
    /// a daily run was missed. Judged from the two aggregates' watermarks and the clock, and reported under the
    /// rollup's refresh job. The evaluator gives it its own Warning, never a re-arm.</summary>
    DailyRollupStale,
}

/// <summary>
/// One row of <see cref="TimescaleSupport.StuckPolicyJobsSql"/> as the predicate consumes it (#3575), with the two
/// <c>-infinity</c> tests applied in SQL and the #1760 sentinel NULLIFed. Internal as the seam the confirm-read
/// pins use. The product's type is <see cref="StuckPolicyJob"/>.
///
/// <para>The last four members (#3816) are defaulted, so older constructions compile and mean an armed
/// compression job with no failure history.</para>
/// </summary>
internal sealed record PolicyJobStatRow(
    long JobId,
    bool NextStartIsNegativeInfinity,
    string? JobStatus,
    DateTime? LastRunStartedAtUtc,
    TimeSpan? ScheduleInterval,
    string? HypertableName,
    string? ProcName = null,
    bool Scheduled = true,
    string? LastRunStatus = null,
    long TotalFailures = 0,
    long ConsecutiveCrashes = 0)
{
    /// <summary>This row's family (#3816), from <see cref="TimescaleSupport.ClassifyPolicyJobFamily"/>. A row with
    /// no <c>proc_name</c> reads Compression, matching the default on <see cref="StuckPolicyJob.Family"/>.</summary>
    public TimescaleSupport.StorePolicyJobFamily Family =>
        ProcName is null
            ? TimescaleSupport.StorePolicyJobFamily.Compression
            : TimescaleSupport.ClassifyPolicyJobFamily(ProcName);

    /// <summary>Whether this row is a deliberately paused policy rather than an abandoned job —
    /// <see cref="TimescaleSupport.IsPolicyJobHeld"/> over this row's two inputs.</summary>
    public bool Held => TimescaleSupport.IsPolicyJobHeld(Scheduled, JobStatus);

    /// <summary>This row as the census and the failure arm consume it.</summary>
    public PolicyJobRunReading ToReading() =>
        new(JobId, Family, HypertableName, Held, LastRunStatus, TotalFailures);
}

/// <summary>
/// A <see cref="PolicyJobStatRow"/> the predicate flagged, with the arm that fired and its reason, the unit
/// <see cref="TimescaleSupport.ConfirmStuckPolicyJobs"/> merges (#3575). <see cref="SchedulerRetries"/> is
/// <see cref="StuckPolicyJob.SchedulerRetries"/> (#3591): the <c>-infinity</c> arm on a scheduler with upstream
/// #9360.
/// </summary>
internal sealed record ClassifiedPolicyJob(PolicyJobStatRow Row, StuckPolicyJobArm Arm, string Reason, bool SchedulerRetries = false)
{
    /// <summary>The product-facing shape of this flag, carrying the row's family and its armed state
    /// (#3816). <c>Scheduled</c> is always <c>true</c> here — a held row never becomes a
    /// <see cref="ClassifiedPolicyJob"/> — and is projected rather than hard-coded so the evaluator's
    /// second gate is reading the catalog's answer and not this method's assumption.</summary>
    public StuckPolicyJob ToJob() =>
        new(Row.JobId, Row.HypertableName, Reason, SchedulerRetries, Row.Family, Row.Scheduled, Arm);
}

/// <summary>
/// One job's cadence reading (#2136): the last successful run's duration against its schedule interval, from
/// <see cref="TimescaleSupport.ReadJobCadenceReadingsAsync"/>. <see cref="JobName"/> is <c>proc_name</c> plus the
/// hypertable or aggregate it serves, as the V56 telemetry names it without the <c>[job_id]</c> suffix (the id
/// is the alert key).
/// </summary>
public sealed record StoreJobCadenceReading(long JobId, string JobName, long? LastRunDurationMs, long ScheduleIntervalMs);

/// <summary>
/// One live reading of the heaviest hourly refresh's runtime against its slot (#3044), from
/// <see cref="TimescaleSupport.ReadHeaviestRefreshRuntimeAsync"/>. It carries the classification so a consumer
/// cannot log the seconds and drop it. <see cref="View"/> is the aggregate's user-view name, which keys the phase
/// grid, since a job id differs per deployment.
/// </summary>
public sealed record HeaviestRefreshSlotReading(string View, double LastRunSeconds)
{
    /// <summary>Where this reading sits against the slot — see
    /// <see cref="TimescaleSupport.ClassifyRefreshSlotHeadroom"/>.</summary>
    public TimescaleSupport.RefreshSlotHeadroom Headroom =>
        TimescaleSupport.ClassifyRefreshSlotHeadroom(LastRunSeconds);

    /// <summary>How many seconds of the slot were left unused. Goes NEGATIVE past the slot width rather than
    /// clamping at zero: how far THROUGH the wall a run went is the number that sizes the re-derivation, and
    /// clamping would report every breach as a dead heat.</summary>
    public double ClearOfSlotSeconds => TimescaleSupport.RefreshPhaseSlotSeconds - LastRunSeconds;

    /// <summary>This reading as a percentage of the slot — 71.1% for the recorded ceiling
    /// (<see cref="TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds"/>) against the window the
    /// hour can spare (<see cref="TimescaleSupport.HeaviestRefreshWindowMinutes"/>), which is the margin the
    /// #3044 watch is stated against.</summary>
    public double PercentOfSlot => 100.0 * LastRunSeconds / TimescaleSupport.RefreshPhaseSlotSeconds;
}

/// <summary>
/// One live reading of an hourly refresh policy's runtime, keyed on the aggregate's user-view name (#3182), from
/// <see cref="TimescaleSupport.ReadOtherHourlyRefreshRuntimesAsync"/> for the views other than
/// <see cref="TimescaleSupport.HeaviestHourlyRefreshView"/>. Unlike <see cref="HeaviestRefreshSlotReading"/> it
/// carries no verdict, since a light refresh has only the guard band after its start. The classifier asks whether
/// one overtook <see cref="TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds"/>.
/// </summary>
public sealed record HourlyRefreshRuntimeReading(string View, double LastRunSeconds);

/// <summary>
/// The rate limiter for <see cref="TimescaleSupport.LogRefreshCeilingStaleness"/> (#3182): a high-water mark per
/// ceiling constant for the instance's lifetime. It reports the first falsifying reading, then only larger ones.
/// <para>Keyed on the constant's name, not the view, because the light ceiling covers many views. Locked because
/// several sweeps call it.</para>
/// </summary>
public sealed class RefreshCeilingStalenessWatch
{
    private readonly Dictionary<string, double> _reportedHighWaterMark = new(StringComparer.Ordinal);

    /// <summary>
    /// Whether to report <paramref name="observedSeconds"/> for <paramref name="constantName"/>: the first falsifying
    /// reading, then only larger ones. Records the mark when true.
    /// <para>A non-finite reading is refused: a NaN would pass <c>&lt;=</c>, become the mark and disable the rate
    /// limit.</para>
    /// </summary>
    public bool ShouldReport(string constantName, double observedSeconds)
    {
        if (constantName is null)
        {
            throw new ArgumentNullException(nameof(constantName));
        }

        if (!double.IsFinite(observedSeconds))
        {
            return false;
        }

        lock (_reportedHighWaterMark)
        {
            if (_reportedHighWaterMark.TryGetValue(constantName, out var mark)
                && observedSeconds <= mark)
            {
                return false;
            }

            _reportedHighWaterMark[constantName] = observedSeconds;
            return true;
        }
    }

    /// <summary>
    /// The largest reading already reported for <paramref name="constantName"/>, or null when none has been. Lets a
    /// test assert the sequence directly instead of through log lines.
    /// </summary>
    public double? ReportedHighWaterMark(string constantName)
    {
        if (constantName is null)
        {
            throw new ArgumentNullException(nameof(constantName));
        }

        lock (_reportedHighWaterMark)
        {
            return _reportedHighWaterMark.TryGetValue(constantName, out var mark) ? mark : null;
        }
    }
}

/// <summary>
/// One retention policy's armed state and hold consequence (#2813).
/// <para><see cref="Armed"/> is the job's <c>scheduled</c>, except the raw relations (#4299,
/// <see cref="TimescaleSupport.RawRelations"/>), whose <c>scheduled</c> is always false, so it reads
/// <c>config-&gt;&gt;'darling_armed'</c> (<see cref="TimescaleSupport.RawArmedReadExpression"/>).</para>
/// <para><see cref="OverHorizonRatio"/> is depth held over <c>drop_after</c>, not a hold duration.</para>
/// </summary>
public sealed record RetentionHoldReading(
    long JobId,
    string HypertableName,
    bool Armed,
    string DropAfter,
    long ChunkCount,
    long? SpanSeconds,
    long? HorizonSeconds)
{
    /// <summary>
    /// How many times its configured horizon this tier holds. Null when either side is unknown or the horizon is
    /// non-positive, since a ratio over an unmeasurable denominator is false precision.
    /// </summary>
    public double? OverHorizonRatio =>
        SpanSeconds is > 0 && HorizonSeconds is > 0
            ? SpanSeconds.Value / (double)HorizonSeconds.Value
            : null;
}

/// <summary>
/// #4299: one raw relation's last purge-trigger outcome, from
/// <see cref="TimescaleSupport.ReadRawLastPurgeOutcomeAsync"/>, as
/// <see cref="TimescaleSupport.RecordRawLastPurgeOutcomeAsync"/> writes it at each decision point in
/// <see cref="DarlingWorker.TriggerRawPurgeCoreAsync"/>. <see cref="Outcome"/> is one of <c>not_covered</c>,
/// <c>epoch_stale</c>, <c>hole</c>, <c>run_failed</c>, <c>no_chunks</c> or <c>ran</c>, named in the over-horizon
/// alert text so it says why the purge did not run.
/// </summary>
public sealed record RawLastPurgeRecord(DateTime At, string Outcome, string? SqlState, long? ElapsedMs);

/// <summary>
/// #4299: one raw relation's over-horizon measure plus its last purge-trigger outcome, the reading
/// <see cref="DarlingSelfAlertEvaluator.ApplyRawPurgeOverHorizonAsync"/> judges. Built by
/// <see cref="TimescaleSupport.ReadRawPurgeOverHorizonReadingsAsync"/> from a <see cref="RetentionHoldReading"/>
/// for a raw relation (<see cref="TimescaleSupport.RawRelations"/>) and
/// <see cref="TimescaleSupport.ReadRawLastPurgeOutcomeAsync"/>.
/// </summary>
public sealed record RawPurgeOverHorizonReading(
    long JobId, string HypertableName, string DropAfter, double? OverHorizonRatio, RawLastPurgeRecord? LastPurge,
    bool LastPurgeReadFailed = false);

/// <summary>
/// One hypertable's compression-policy activity (#1778).
/// <para><see cref="CompressAfter"/> is the job's delay the backlog count used (#3581), null falls back to
/// <see cref="TimescaleSupport.CompressAfterDays"/>. <see cref="NextStartSentinel"/> is <c>infinity</c> (parked) or
/// <c>-infinity</c> (crash backoff), which <see cref="NextStartUtc"/> reads as null (#9428).
/// <see cref="JobOnFixedSchedule"/> is null when the catalog lacks the column (#3112, #10264).</para>
/// </summary>
public sealed record CompressionActivity(
    string? HypertableName,
    string? JobStatus,
    DateTime? LastRunStartedAtUtc,
    TimeSpan? LastRunDuration,
    long EligibleUncompressedChunks,
    TimeSpan? CompressAfter = null,
    DateTime? OldestEligibleRangeEndUtc = null,
    DateTime? NewestCompressedRangeEndUtc = null,
    DateTime? LastSuccessfulFinishUtc = null,
    DateTime? NextStartUtc = null,
    string? LastRunStatus = null,
    int? JobId = null,
    bool ErrorsVisible = false,
    string? NextStartSentinel = null,
    bool? JobOnFixedSchedule = null)
{
    /// <summary>Is a compression run in progress right now?</summary>
    public bool IsRunning => string.Equals(JobStatus, "Running", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// How long the in-progress run has been going, or null when nothing is running or no start was recorded.
    /// Clamped at zero against clock skew between the store and the service.
    ///
    /// <para>A <see cref="LastRunStartedAtUtc"/> of <see cref="DateTime.MinValue"/> counts as never ran (#1760).
    /// <see cref="TimescaleSupport.CompressionActivitySql"/> NULLIFs the <c>-infinity</c> sentinel already, so this
    /// is the second defence, and the zero clamp does not cover it: the sentinel gives a huge positive
    /// elapsed.</para>
    /// </summary>
    public TimeSpan? RunningFor(DateTime nowUtc)
    {
        if (!IsRunning || LastRunStartedAtUtc is not DateTime startedUtc || startedUtc == DateTime.MinValue)
        {
            return null;
        }

        var elapsed = nowUtc - startedUtc;
        return elapsed > TimeSpan.Zero ? elapsed : TimeSpan.Zero;
    }

    /// <summary>
    /// The minute <see cref="TimescaleSupport.CompressionPhaseMinutes"/> assigns this hypertable, or null when this
    /// product does not own it. Also null for aggregate compression jobs (#3581), whose daily band the clearance text
    /// does not describe (#4211). The #1778 backlog count still covers them.
    /// </summary>
    public int? AssignedPhaseMinute =>
        HypertableName is not null
        && TimescaleSupport.TryCompressionPhaseMinutesFor(HypertableName, out var assigned)
            ? assigned
            : null;

    /// <summary>
    /// The minute of the hour the last run actually STARTED on, or null when the store recorded no start (or
    /// recorded the never-ran sentinel, which <see cref="RunningFor"/> documents).
    /// </summary>
    public int? ObservedStartMinute =>
        LastRunStartedAtUtc is DateTime startedUtc && startedUtc != DateTime.MinValue
            ? startedUtc.Minute
            : null;

    /// <summary>
    /// The minute clearance is measured from: the observed start, else the assigned minute. Observed comes first
    /// because without <c>fixed_schedule</c> the next start is finish plus interval, so jobs drift (#3112).
    /// <para>Exception (#10264): a late one-off run on a fixed-schedule job whose next start is back on the assigned
    /// minute is a catch-up after a restart, so the assigned minute is judged. The fixed-schedule test matters: without
    /// it a drifted run can finish on the assigned minute and hide a real warning.</para>
    /// </summary>
    public int? ClearanceMinute =>
        AssignedPhaseMinute is null
            ? null
            : OffAssignedPhase && JobOnFixedSchedule == true && NextStartOnAssignedMinute
                ? AssignedPhaseMinute
                : ObservedStartMinute ?? AssignedPhaseMinute;

    /// <summary>True when the job's next scheduled start is on the minute of the hour the grid assigns it
    /// (#10264). False for a foreign hypertable and for a job with no known next start. Only evidence of the
    /// grid on a fixed-schedule job: see <see cref="ClearanceMinute"/> for why the #3112 store's next start
    /// proves nothing about the grid.</summary>
    public bool NextStartOnAssignedMinute =>
        AssignedPhaseMinute is int assigned && NextStartUtc is DateTime next && next.Minute == assigned;

    /// <summary>True when the last run started on a minute other than the one the grid assigns — the drift
    /// condition above, worth reporting because it makes every other figure here a statement about a policy
    /// this product has not actually placed.</summary>
    public bool OffAssignedPhase =>
        AssignedPhaseMinute is int assigned && ObservedStartMinute is int observed && assigned != observed;

    /// <summary>How long the run had before the next hourly refresh started, from
    /// <see cref="TimescaleSupport.CompressionMinuteClearanceSeconds"/>. Null for a foreign hypertable.</summary>
    public int? ClearanceSeconds =>
        ClearanceMinute is int minute ? TimescaleSupport.CompressionMinuteClearanceSeconds(minute) : null;

    /// <summary>Where the last completed run sits against that clearance. Null when there is no completed run
    /// to judge or the hypertable is foreign — never a synthesized <c>InsideClearance</c>, which would read as
    /// "measured and fine" for something not measured at all.</summary>
    public TimescaleSupport.CompressionClearanceBand? ClearanceBand =>
        ClearanceMinute is int minute && LastRunDuration is TimeSpan duration
            ? TimescaleSupport.ClassifyCompressionClearance(duration.TotalSeconds, minute)
            : null;

    /// <summary>Seconds of the clearance left unused. Goes NEGATIVE past it rather than clamping, for the
    /// reason <see cref="HeaviestRefreshSlotReading.ClearOfSlotSeconds"/> does: how far THROUGH the next
    /// refresh's start a run went is the number that sizes the repair, and clamping reports every overrun as
    /// a dead heat.</summary>
    public double? ClearOfRefreshSeconds =>
        ClearanceSeconds is int clearance && LastRunDuration is TimeSpan duration
            ? clearance - duration.TotalSeconds
            : null;

    /// <summary>The last completed run as a percentage of its minute's clearance.</summary>
    public double? PercentOfClearance =>
        ClearanceSeconds is int clearance and > 0 && LastRunDuration is TimeSpan duration
            ? 100.0 * duration.TotalSeconds / clearance
            : null;
}

/// <summary>
/// Which retention rollups exist in a store (<see cref="TimescaleSupport.DetectRollupsAsync"/>): the query-grain
/// pair (query_stats_hourly / _daily), the database-grain pair (query_stats_db_hourly / _daily), and the
/// procedure_stats and query_store_stats pairs (#1665, routed by <c>ComposeSourceRouter</c>). All false on a
/// plain-PostgreSQL store. Per-flag on TimescaleDB so a partial build degrades one tier (#1664).
/// </summary>
public readonly record struct RollupAvailability(
    bool QueryGrainHourly, bool QueryGrainDaily, bool DbGrainHourly, bool DbGrainDaily,
    bool ProcedureGrainHourly, bool ProcedureGrainDaily, bool QueryStoreGrainHourly, bool QueryStoreGrainDaily,
    bool QueryStoreIntervalHourly = false, bool QueryStoreCorrectedHourly = false, bool QueryStoreCorrectedDaily = false,
    bool QueryStoreIntervalDaily = false, bool QueryStoreDayGrainDaily = false,
    bool QueryGrainIntervalHourly = false, bool ProcedureGrainIntervalHourly = false, bool DbGrainIntervalHourly = false,
    bool QueryGrainIntervalDaily = false, bool ProcedureGrainIntervalDaily = false, bool DbGrainIntervalDaily = false,
    bool QueryGrainIoHourly = false, bool ProcedureGrainIoHourly = false, bool WaitStatsDaily = false, bool WaitStatsHourly = false,
    bool QueryGrainIoDaily = false, bool ProcedureGrainIoDaily = false)
{
    /// <summary>True when every rollup exists — the steady state on a TimescaleDB store, safe to cache
    /// permanently (a created continuous aggregate is never dropped outside the reshape sweep).</summary>
    public bool AllPresent =>
        QueryGrainHourly && QueryGrainDaily && DbGrainHourly && DbGrainDaily
        && ProcedureGrainHourly && ProcedureGrainDaily && QueryStoreGrainHourly && QueryStoreGrainDaily
        && QueryStoreIntervalHourly && QueryStoreCorrectedHourly && QueryStoreCorrectedDaily
        && QueryStoreIntervalDaily && QueryStoreDayGrainDaily
        && QueryGrainIntervalHourly && ProcedureGrainIntervalHourly && DbGrainIntervalHourly
        && QueryGrainIntervalDaily && ProcedureGrainIntervalDaily && DbGrainIntervalDaily
        && QueryGrainIoHourly && ProcedureGrainIoHourly && WaitStatsDaily && WaitStatsHourly
        && QueryGrainIoDaily && ProcedureGrainIoDaily;

    /// <summary>No rollups at all — the plain-PostgreSQL shape, and the safe fallback when a probe fails.</summary>
    public static RollupAvailability None => default;

    /// <summary>Every flag true — the fully-built TimescaleDB shape (and the test shorthand for it).</summary>
    public static RollupAvailability All => new(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true);

    /// <summary>The pre-#5329 shape: every rollup up to and including the interval-honest dailies, none of the
    /// two hourly rollups that carry logical reads — a store whose ensure sweep has not created them yet. A
    /// reads ranking must stay on raw for exactly this shape (the test shorthand for that degrade).</summary>
    public static RollupAvailability WithoutIoHourlies => new(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true);

    /// <summary>The pre-#3653 shape: every rollup a #1869-era service created, none of the interval-honest hourly
    /// successors (Q12) — a store whose service predates this build. Its hourly-tier reads must keep routing to
    /// the legacy trio, which is the degrade that lets the successors ship with no migration and no version
    /// gate; <see cref="RollupCoverage.HourlyRelationNameFor"/> answers the legacy name for exactly this shape.</summary>
    public static RollupAvailability WithoutIntervalHourlies => new(true, true, true, true, true, true, true, true, true, true, true, true, true);

    /// <summary>The pre-#3653-A6 shape: every rollup up to and including the interval-honest hourly successors
    /// (Q12), none of the interval-honest successor DAILIES (A6) — a store whose service predates this build.
    /// The test shorthand for exactly this degrade.</summary>
    public static RollupAvailability WithoutIntervalDailies => new(true, true, true, true, true, true, true, true, true, true, true, true, true, true, true, true);

    /// <summary>The pre-#1849 shape: every ORIGINAL rollup present, none of the corrected Query Store ones —
    /// i.e. a store whose service has not yet created them. The routing fallback's test shorthand.</summary>
    public static RollupAvailability WithoutCorrectedQueryStore => new(true, true, true, true, true, true, true, true);

    /// <summary>The #1849-era shape: the corrected rollups present, but not the #1869 day-grain daily pair —
    /// a store whose service predates this build. Its Query Store dailies must keep routing to the corrected
    /// daily, which is the degrade that lets #1869 ship with no migration either.</summary>
    public static RollupAvailability WithoutDayGrainQueryStore => new(true, true, true, true, true, true, true, true, true, true, true);

    /// <summary>
    /// Whether <paramref name="caggView"/> (an unqualified <c>collect.*</c> rollup view name, the
    /// <see cref="TimescaleSupport"/> view constants) exists in this store. Unknown names answer false, so a
    /// catalog entry added without extending the probe degrades to raw (#1665).
    /// </summary>
    public bool Has(string caggView) => caggView switch
    {
        TimescaleSupport.QueryStatsHourlyView => QueryGrainHourly,
        TimescaleSupport.QueryStatsDailyView => QueryGrainDaily,
        TimescaleSupport.QueryStatsDbHourlyView => DbGrainHourly,
        TimescaleSupport.QueryStatsDbDailyView => DbGrainDaily,
        TimescaleSupport.ProcedureStatsHourlyView => ProcedureGrainHourly,
        TimescaleSupport.ProcedureStatsDailyView => ProcedureGrainDaily,
        TimescaleSupport.QueryStoreStatsHourlyView => QueryStoreGrainHourly,
        TimescaleSupport.QueryStoreStatsDailyView => QueryStoreGrainDaily,
        TimescaleSupport.QueryStoreStatsIntervalHourlyView => QueryStoreIntervalHourly,
        TimescaleSupport.QueryStoreStatsCorrectedHourlyView => QueryStoreCorrectedHourly,
        TimescaleSupport.QueryStoreStatsCorrectedDailyView => QueryStoreCorrectedDaily,
        TimescaleSupport.QueryStoreStatsIntervalDailyView => QueryStoreIntervalDaily,
        TimescaleSupport.QueryStoreStatsDayGrainDailyView => QueryStoreDayGrainDaily,
        TimescaleSupport.QueryStatsIntervalHourlyView => QueryGrainIntervalHourly,
        TimescaleSupport.ProcedureStatsIntervalHourlyView => ProcedureGrainIntervalHourly,
        TimescaleSupport.QueryStatsDbIntervalHourlyView => DbGrainIntervalHourly,
        TimescaleSupport.QueryStatsIntervalDailyView => QueryGrainIntervalDaily,
        TimescaleSupport.ProcedureStatsIntervalDailyView => ProcedureGrainIntervalDaily,
        TimescaleSupport.QueryStatsDbIntervalDailyView => DbGrainIntervalDaily,
        TimescaleSupport.QueryStatsIoHourlyView => QueryGrainIoHourly,
        TimescaleSupport.ProcedureStatsIoHourlyView => ProcedureGrainIoHourly,
        TimescaleSupport.QueryStatsIoDailyView => QueryGrainIoDaily,
        TimescaleSupport.ProcedureStatsIoDailyView => ProcedureGrainIoDaily,
        TimescaleSupport.WaitStatsDailyView => WaitStatsDaily,
        TimescaleSupport.WaitStatsHourlyView => WaitStatsHourly,
        _ => false,
    };
}

/// <summary>
/// How far back the hourly rollup, daily rollup and raw table of one tier ladder reach (#1759). A null field means no
/// positive evidence, so the router falls back to age and availability.
/// </summary>
public readonly record struct TierCoverage(DateTime? HourlyFloorUtc, DateTime? DailyFloorUtc, DateTime? RawOldestUtc)
{
    /// <summary>Nothing measured — the router falls back to the pure age + availability decision.</summary>
    public static TierCoverage Unknown => default;

    /// <summary>
    /// Does a tier whose materialized floor is <paramref name="floorUtc"/> hold the oldest point of a window
    /// starting at <paramref name="windowStartUtc"/>? A null floor covers nothing: a rollup created
    /// <c>WITH NO DATA</c> answers only what it materialized, so a window below its floor comes back empty instead
    /// of falling through to raw (#1759).
    /// </summary>
    public static bool Covers(DateTime? floorUtc, DateTime windowStartUtc) =>
        floorUtc is DateTime floor && floor <= windowStartUtc;

    /// <summary>
    /// Does <paramref name="candidateFloorUtc"/> reach strictly further back than <paramref name="floorUtc"/>? A
    /// null candidate never wins, and a null incumbent is beaten by any real measurement.
    ///
    /// <para>A window starting before the rollup's floor is not alone a reason to drop to raw (#1759): with purges
    /// armed raw keeps about 4 days while the rollup keeps weeks, so dropping would return less. The fallback
    /// fires only where the lower tier is measurably deeper.</para>
    /// </summary>
    public static bool ReachesFurtherBack(DateTime? candidateFloorUtc, DateTime? floorUtc) =>
        candidateFloorUtc is DateTime candidate && candidate < (floorUtc ?? DateTime.MaxValue);
}

/// <summary>
/// How far back every rollup and rolled raw table reaches (#1759). Separate from <see cref="RollupAvailability"/>,
/// which is cached permanently and compared by value, while coverage moves and is re-probed.
/// </summary>
public sealed class RollupCoverage
{
    private readonly IReadOnlyDictionary<string, DateTime> _floorsByView;
    private readonly IReadOnlyDictionary<string, DateTime> _oldestByRawTable;
    private readonly RollupAvailability _availability;

    /// <summary>Does the store hold <see cref="TimescaleSupport.WaitStatsDailyView"/> (#8549)? The Daily Summary read takes it for
    /// the closed days it holds and reads raw <c>wait_stats</c> for the rest; without it, the whole window reads raw.</summary>
    public bool HasWaitStatsDaily => _availability.WaitStatsDaily;

    /// <summary>Does the store hold <see cref="TimescaleSupport.WaitStatsHourlyView"/> (#8824)? The Daily Summary read takes the hours of an
    /// open or lagging day from it when it holds them, and reads raw <c>wait_stats</c> for the rest; without it, those days read raw.</summary>
    public bool HasWaitStatsHourly => _availability.WaitStatsHourly;

    /// <summary>Does the store hold <see cref="TimescaleSupport.QueryStatsIntervalDailyView"/> (#8549)? The Daily Summary's hourly tier counts
    /// the unique queries of each closed day it holds from it instead of from the interval hourly, in about 24 times fewer rows. Without it, or
    /// with only the legacy daily, the hourly read keeps its own path.</summary>
    public bool HasQueryStatsIntervalDaily => _availability.QueryGrainIntervalDaily;

    /// <summary>Does the store hold any retention rollup at all? None is the plain-PostgreSQL shape (<see cref="RollupAvailability"/>),
    /// where every chunk is an ordinary uncompressed heap, so the Daily Summary's raw queries read can use the shape that needs the
    /// restart-row partial index (#8651). A TimescaleDB store whose probe failed reads the same as none, and takes that shape too,
    /// which is correct and only costs a decompression the simple shape would not.</summary>
    public bool HasAnyRollup => _availability != RollupAvailability.None;

    /// <summary>#10226: whether this coverage's store holds <paramref name="caggView"/> (<see cref="RollupAvailability.Has"/> of the availability it was
    /// measured with), so a reader of the coverage decides from the same store state the floors and ceilings came from.</summary>
    public bool Has(string caggView) => _availability.Has(caggView);
    private readonly IReadOnlyDictionary<string, DateTime> _ceilingsByView;

    public RollupCoverage(
        IReadOnlyDictionary<string, DateTime> floorsByView,
        IReadOnlyDictionary<string, DateTime> oldestByRawTable)
        : this(floorsByView, oldestByRawTable, RollupAvailability.None)
    {
    }

    /// <summary>
    /// The probe's own shape, carrying the <see cref="RollupAvailability"/> it was built from (#3653). A null
    /// floor means both "holds nothing" and "does not exist" (see <see cref="TierCoverage"/>), and
    /// <see cref="HourlyRelationFor"/> must tell them apart because naming an absent relation in reader SQL is a
    /// 42P01. This constructor answers the legacy relation for every pair, the safe reading when nothing is proved
    /// present.
    /// </summary>
    public RollupCoverage(
        IReadOnlyDictionary<string, DateTime> floorsByView,
        IReadOnlyDictionary<string, DateTime> oldestByRawTable,
        RollupAvailability availability)
        : this(floorsByView, oldestByRawTable, availability, new Dictionary<string, DateTime>(StringComparer.Ordinal))
    {
    }

    /// <summary>
    /// #4605: the per-view materialization ceiling, read from <see cref="RollupMaterializationWatermark"/> in the
    /// same probe cycle as the floor (<see cref="TimescaleSupport.DetectRollupCoverageAsync"/>) and cached the
    /// same way. A view absent from <paramref name="ceilingsByView"/> answers null from <see cref="CeilingOf"/>,
    /// which a hybrid raw/rollup route treats as "do not use the rollup here".
    /// </summary>
    public RollupCoverage(
        IReadOnlyDictionary<string, DateTime> floorsByView,
        IReadOnlyDictionary<string, DateTime> oldestByRawTable,
        RollupAvailability availability,
        IReadOnlyDictionary<string, DateTime> ceilingsByView)
    {
        _floorsByView = floorsByView ?? throw new ArgumentNullException(nameof(floorsByView));
        _oldestByRawTable = oldestByRawTable ?? throw new ArgumentNullException(nameof(oldestByRawTable));
        _availability = availability;
        _ceilingsByView = ceilingsByView ?? throw new ArgumentNullException(nameof(ceilingsByView));
    }

    /// <summary>
    /// <paramref name="caggView"/>'s measured materialization ceiling, at or above which the rollup holds nothing
    /// (<see cref="RollupMaterializationWatermark.GetAsync"/>), or null when unknown (#4605).
    /// <para>Buckets below it can still have holes (<see cref="TimescaleSupport.MaterializationHoleTargets"/>, #4301),
    /// so a caller needing a hole-free span calls <see cref="TimescaleSupport.HoleFreeThroughAsync"/>.</para>
    /// </summary>
    public DateTime? CeilingOf(string caggView) =>
        _ceilingsByView.TryGetValue(caggView, out var ceiling) ? ceiling : null;

    /// <summary>
    /// The newest bucket holding a row in each legacy daily of <see cref="TimescaleSupport.SupersededDailyRollups"/>
    /// (#10239). Frozen, so measured once. An unmeasured view is absent. <see cref="DailyStitchBoundary"/> reads it.
    /// </summary>
    public IReadOnlyDictionary<string, DateTime> LastBuckets { get; init; } = new Dictionary<string, DateTime>(StringComparer.Ordinal);

    /// <summary>#10239: <paramref name="caggView"/>'s newest bucket that holds a row (see <see cref="LastBuckets"/>), or null when unknown.</summary>
    public DateTime? LastBucketOf(string caggView) =>
        LastBuckets.TryGetValue(caggView, out var last) ? last : null;

    /// <summary>
    /// The daily stitch boundary, <c>max(D, min(E, D + 1 day, L + 1 day))</c>: <c>D</c> the successor daily's floor,
    /// <c>E</c> the successor hourly floor rounded up to a day, <c>L</c> the legacy daily's newest day (#10239). Days
    /// below it read from the legacy daily. Shared by <see cref="StitchedRelationSql"/> and <see cref="StitchFloor"/>.
    /// <para>The <c>D + 1</c> cap stops a trimmed successor hourly (<c>E</c> moves) pulling in days the frozen legacy
    /// lacks. <c>L &lt; D</c> gives <c>D</c>, so the successor's first day is not empty.</para>
    /// </summary>
    internal static DateTime DailyStitchBoundary(DateTime successorDailyFloor, DateTime successorHourlyFloor, DateTime? legacyLastBucket)
    {
        var ceilDay = successorHourlyFloor == successorHourlyFloor.Date ? successorHourlyFloor : successorHourlyFloor.Date.AddDays(1);
        var firstDayEnd = successorDailyFloor.AddDays(1);
        var legacyEnd = legacyLastBucket is DateTime last ? last.Date.AddDays(1) : firstDayEnd;
        var cap = firstDayEnd < legacyEnd ? firstDayEnd : legacyEnd;
        var reach = ceilDay < cap ? ceilDay : cap;
        return successorDailyFloor > reach ? successorDailyFloor : reach;
    }

    /// <summary>
    /// True when a present rollup has no floor measured against its current identity yet, so its floor is null or the
    /// last one (#5808). A caller caching the answer must not cache a pending one.
    /// </summary>
    public bool FloorsPending { get; init; }

    /// <summary>
    /// #10098: the views behind <see cref="FloorsPending"/>, those with no floor measured against their current
    /// identity. <see cref="FloorsPendingFor"/> lets a caller that reads only some views ignore a pending view it
    /// does not read. Empty when nothing is pending, and for a coverage built with <see cref="FloorsPending"/>
    /// alone, which <see cref="FloorsPendingFor"/> reads as every view pending.
    /// </summary>
    public IReadOnlyCollection<string> PendingViews { get; init; } = Array.Empty<string>();

    /// <summary>#10098: whether any of <paramref name="views"/> still has no floor measured against its current identity.</summary>
    public bool FloorsPendingFor(IReadOnlyCollection<string> views)
    {
        ArgumentNullException.ThrowIfNull(views);
        return FloorsPending && (PendingViews.Count == 0 || PendingViews.Any(view => views.Contains(view)));
    }

    /// <summary>
    /// The hourly-tier relation for a window starting at <paramref name="windowStartUtc"/> (#3653):
    /// <paramref name="legacyHourly"/>'s successor when it exists on this store and reaches at least as far back
    /// (<see cref="TimescaleSupport.PrefersSuccessor"/>), otherwise the legacy.
    /// <para>Called after the tier is resolved from <see cref="For"/>, which takes the deeper of the legacy and
    /// successor floors. Availability is consulted first, since a store without the successors
    /// (<see cref="RollupAvailability.WithoutIntervalHourlies"/>) has no such relation.</para>
    /// </summary>
    private string HourlyRelationFor(string legacyHourly, DateTime windowStartUtc)
    {
        if (legacyHourly is null)
        {
            throw new ArgumentNullException(nameof(legacyHourly));
        }

        var successor = TimescaleSupport.SuccessorOf(legacyHourly);
        if (successor is null || !_availability.Has(successor))
        {
            return legacyHourly;
        }

        return TimescaleSupport.PrefersSuccessor(
                legacyExists: _availability.Has(legacyHourly),
                legacyOldest: FloorOf(legacyHourly),
                successorOldest: FloorOf(successor),
                windowStart: windowStartUtc)
            ? successor
            : legacyHourly;
    }

    /// <summary>The routed relation's name, for probes, logs and registry lookups only. Never splice it into SQL,
    /// use <see cref="StitchedRelationSql"/>. Same routing as <see cref="HourlyRelationFor"/> (#3653 A6).</summary>
    public string HourlyRelationNameFor(string legacyHourly, DateTime windowStartUtc) =>
        HourlyRelationFor(legacyHourly, windowStartUtc);

    /// <summary>
    /// The relation a reader of <paramref name="intervalHourly"/> names for a window starting at
    /// <paramref name="windowStartUtc"/> (#10226): the io hourly sibling when it exists, has materialized and reaches
    /// at least as far back (<see cref="TimescaleSupport.PrefersSuccessor"/>), otherwise
    /// <paramref name="intervalHourly"/>.
    /// <para>The ceiling and hole scan belong to the relation named (<see cref="CeilingOf"/>,
    /// <see cref="TimescaleSupport.RollupCoverageProbeTargets"/>).</para>
    /// </summary>
    public string IoHourlyFor(string intervalHourly, DateTime windowStartUtc)
    {
        ArgumentNullException.ThrowIfNull(intervalHourly);

        var io = TimescaleSupport.IoSuccessorOf(intervalHourly);
        if (io is null || !_availability.Has(io) || FloorOf(io) is null)
        {
            return intervalHourly;
        }

        if (!TimescaleSupport.PrefersSuccessor(
                legacyExists: _availability.Has(intervalHourly),
                legacyOldest: FloorOf(intervalHourly),
                successorOldest: FloorOf(io),
                windowStart: windowStartUtc))
        {
            return intervalHourly;
        }

        /* The io hourly's refresh runs after the interval hourly's on the policy grid, so between the two it ends an hour short of the interval hourly. A read
           that names it then would stop an hour before the interval route's answer does, so the interval hourly keeps the window until the io hourly's
           ceiling is in the interval hourly's hour. A ceiling that is not measured on either side cannot show a lag and names the io hourly, as before. */
        return CeilingOf(io) is DateTime ioCeiling
            && CeilingOf(intervalHourly) is DateTime intervalCeiling
            && FloorToHour(ioCeiling) < FloorToHour(intervalCeiling)
            ? intervalHourly
            : io;
    }

    /// <summary>
    /// The relation a reader of <paramref name="intervalDaily"/> names for a window starting at
    /// <paramref name="windowStartUtc"/> (#10226): the io daily when it exists, has materialized, reaches as far back
    /// (<see cref="TimescaleSupport.PrefersSuccessor"/>) and its ceiling is not in an earlier day, otherwise
    /// <paramref name="intervalDaily"/>. Other names are returned unchanged.
    /// </summary>
    public string IoDailyFor(string intervalDaily, DateTime windowStartUtc)
    {
        ArgumentNullException.ThrowIfNull(intervalDaily);

        var io = TimescaleSupport.IoDailyOf(intervalDaily);
        if (io is null || !_availability.Has(io) || FloorOf(io) is null)
        {
            return intervalDaily;
        }

        if (!TimescaleSupport.PrefersSuccessor(
                legacyExists: _availability.Has(intervalDaily),
                legacyOldest: FloorOf(intervalDaily),
                successorOldest: FloorOf(io),
                windowStart: windowStartUtc))
        {
            return intervalDaily;
        }

        /* Both dailies refresh once a day, finish-to-start, so one can end a day short of the other. The interval daily keeps the window until the io
           daily's ceiling is in the interval daily's day, as IoHourlyFor does by the hour. */
        return CeilingOf(io) is DateTime ioCeiling
            && CeilingOf(intervalDaily) is DateTime intervalCeiling
            && ioCeiling.Date < intervalCeiling.Date
            ? intervalDaily
            : io;
    }

    /// <summary>
    /// The name a reader of <paramref name="legacyDaily"/> passes to <see cref="StitchedRelationSql"/> for a window
    /// starting at <paramref name="windowStartUtc"/> (#10226): the io daily when the interval daily alone serves it and
    /// <see cref="IoDailyFor"/> prefers it, otherwise <paramref name="legacyDaily"/>.
    /// </summary>
    public string IoServedDailyFor(string legacyDaily, DateTime windowStartUtc)
    {
        ArgumentNullException.ThrowIfNull(legacyDaily);

        var interval = TimescaleSupport.SupersededDailyRollups
            .FirstOrDefault(p => string.Equals(p.LegacyDaily, legacyDaily, StringComparison.Ordinal)).SuccessorDaily;
        if (interval is null || TimescaleSupport.IoDailyOf(interval) is not string io)
        {
            return legacyDaily;
        }

        if (!string.Equals(StitchedRelationSql(legacyDaily, "f", windowStartUtc, StitchTier.Daily), $"collect.{interval} AS f", StringComparison.Ordinal))
        {
            return legacyDaily;
        }

        /* An io daily that starts after the window start is read stitched to the frozen interval daily below its floor (IoStitchBoundary). */
        return string.Equals(IoDailyFor(interval, windowStartUtc), io, StringComparison.Ordinal) || IoStitchServes(interval, io, StitchTier.Daily, windowStartUtc)
            ? io
            : legacyDaily;
    }

    /// <summary><paramref name="instant"/> cut to the start of its hour, kind kept.</summary>
    private static DateTime FloorToHour(DateTime instant) => instant.AddTicks(-(instant.Ticks % TimeSpan.TicksPerHour));

    /// <summary>
    /// #10226: whether <paramref name="intervalHourly"/> is an interval hourly whose io hourly sibling this store
    /// holds with a measured ceiling in a later hour than its own. The interval hourlies are frozen behind the io
    /// hourlies, so naming the interval hourly alone ends at the freeze. False for any other name and when a
    /// ceiling is not measured on either side.
    /// </summary>
    public bool FrozenBehindIo(string intervalHourly)
    {
        ArgumentNullException.ThrowIfNull(intervalHourly);

        return TimescaleSupport.IoSuccessorOf(intervalHourly) is string io
            && _availability.Has(io)
            && CeilingOf(intervalHourly) is DateTime intervalCeiling
            && CeilingOf(io) is DateTime ioCeiling
            && FloorToHour(intervalCeiling) < FloorToHour(ioCeiling);
    }

    /// <summary>
    /// #10226: the first hour each io hourly's sample-count child (<see cref="IoHourlySampleCounts"/>) holds a row
    /// for, keyed by the child's name. The V331 rung creates the child with no data and its policy fills only the
    /// last day, so a child covers a window only from its first held hour. An absent, empty or unmeasured child has
    /// no entry. <see cref="IoChildCovers"/> reads it.
    /// </summary>
    public IReadOnlyDictionary<string, DateTime> IoChildFloors { get; init; } = new Dictionary<string, DateTime>(StringComparer.Ordinal);

    /// <summary>
    /// #10226: whether the sample-count child of <paramref name="ioView"/> reaches as far back into a window starting
    /// at <paramref name="windowStartUtc"/> as the io hourly does (<see cref="TimescaleSupport.PrefersSuccessor"/>
    /// over the two floors). A child that starts after the window makes the count guard scan the io hourly for every
    /// older hour. False for a relation with no child, a child with no measured floor and an io hourly with no floor.
    /// </summary>
    public bool IoChildCovers(string ioView, DateTime windowStartUtc)
    {
        ArgumentNullException.ThrowIfNull(ioView);

        return IoHourlySampleCounts.ChildOf(ioView) is string child
            && IoChildFloors.TryGetValue(child, out var childFloor)
            && FloorOf(ioView) is DateTime ioFloor
            && TimescaleSupport.PrefersSuccessor(legacyExists: true, legacyOldest: ioFloor, successorOldest: childFloor, windowStart: windowStartUtc);
    }

    /// <summary>
    /// The name a reader of <paramref name="legacyHourly"/> passes to the by-name members for a window starting at
    /// <paramref name="windowStartUtc"/> (#10226): the io hourly when the interval hourly alone serves it and
    /// <see cref="IoHourlyFor"/> prefers it, otherwise <paramref name="legacyHourly"/>.
    /// <para>A window the stitch splits keeps the stitch, since the io hourly has no successor.</para>
    /// </summary>
    public string IoServedHourlyFor(string legacyHourly, DateTime windowStartUtc)
    {
        ArgumentNullException.ThrowIfNull(legacyHourly);

        var interval = TimescaleSupport.SuccessorOf(legacyHourly);
        if (interval is null || TimescaleSupport.IoSuccessorOf(interval) is not string io)
        {
            return legacyHourly;
        }

        if (!string.Equals(StitchedRelationSql(legacyHourly, "f", windowStartUtc, StitchTier.Hourly), $"collect.{interval} AS f", StringComparison.Ordinal))
        {
            return legacyHourly;
        }

        if (!string.Equals(IoHourlyFor(interval, windowStartUtc), io, StringComparison.Ordinal) && !IoStitchServes(interval, io, StitchTier.Hourly, windowStartUtc))
        {
            return legacyHourly;
        }

        /* A ceiling measured for the interval hourly and not for the io hourly would leave the io read unbounded where the interval read is
           bounded (and a heat map with no ceiling reads raw), so the interval hourly keeps the window until the io hourly's ceiling is measured. */
        return CeilingOf(interval) is not null && CeilingOf(io) is null ? legacyHourly : io;
    }

    /// <summary>
    /// #10226: the frozen interval rollup an io rollup is stitched to
    /// (<see cref="TimescaleSupport.IoSupersededHourlyRollups"/> for <see cref="StitchTier.Hourly"/>,
    /// <see cref="TimescaleSupport.IoSupersededDailyRollups"/> for <see cref="StitchTier.Daily"/>), or null for any
    /// other name.
    /// </summary>
    private static string? IoStitchLegacyOf(string ioView, StitchTier tier) => tier == StitchTier.Hourly
        ? TimescaleSupport.IoSupersededHourlyRollups.FirstOrDefault(p => string.Equals(p.IoHourly, ioView, StringComparison.Ordinal)).IntervalHourly
        : TimescaleSupport.IoSupersededDailyRollups.FirstOrDefault(p => string.Equals(p.IoDaily, ioView, StringComparison.Ordinal)).IntervalDaily;

    /// <summary>
    /// Where a read of <paramref name="ioView"/> from <paramref name="windowStartUtc"/> splits between its frozen
    /// interval rollup (below) and itself (#10226). Null when the io rollup alone serves, or the boundary is unknown or
    /// at or before the window start. The hourly boundary is the io hourly's floor, the daily one
    /// <see cref="DailyStitchBoundary"/>. Both share the bucket grid, so each row is read once.
    /// </summary>
    private DateTime? IoStitchBoundary(string ioView, StitchTier tier, DateTime windowStartUtc)
    {
        /* An io rollup that reaches back as far as its interval rollup holds every row the interval rollup does, so it serves alone. */
        if (IoStitchLegacyOf(ioView, tier) is not string interval
            || !_availability.Has(ioView) || !_availability.Has(interval)
            || FloorOf(interval) is not DateTime intervalFloor || FloorOf(ioView) is not DateTime ioFloor
            || ioFloor <= intervalFloor)
        {
            return null;
        }

        DateTime boundary;
        if (tier == StitchTier.Hourly)
        {
            boundary = ioFloor;
        }
        else
        {
            var intervalHourly = TimescaleSupport.SupersededDailyRollups
                .FirstOrDefault(p => string.Equals(p.SuccessorDaily, interval, StringComparison.Ordinal)).SuccessorHourly;
            var ioHourly = intervalHourly is null ? null : TimescaleSupport.IoSuccessorOf(intervalHourly);
            if (ioHourly is null || FloorOf(ioHourly) is not DateTime ioHourlyFloor)
            {
                return null;
            }

            boundary = DailyStitchBoundary(ioFloor, ioHourlyFloor, LastBucketOf(interval));
        }

        return boundary <= windowStartUtc ? null : boundary;
    }

    /// <summary>
    /// #10226: whether a read of <paramref name="intervalView"/>'s window starting at <paramref name="windowStartUtc"/>
    /// reads the io rollup <paramref name="ioView"/> stitched to the frozen interval rollup below its floor
    /// (<see cref="IoStitchBoundary"/>), because the io rollup starts after the window start. The io ceiling must not
    /// be in an earlier hour (or day) than the interval rollup's, as <see cref="IoHourlyFor"/> and
    /// <see cref="IoDailyFor"/> require.
    /// </summary>
    private bool IoStitchServes(string intervalView, string ioView, StitchTier tier, DateTime windowStartUtc)
    {
        return IoStitchBoundary(ioView, tier, windowStartUtc) is not null && IoCeilingServes(intervalView, ioView, tier);
    }

    /// <summary>#10226: whether <paramref name="ioView"/>'s ceiling is not in an earlier hour (or day) than <paramref name="intervalView"/>'s. True when either is not measured.</summary>
    private bool IoCeilingServes(string intervalView, string ioView, StitchTier tier)
    {
        if (CeilingOf(ioView) is DateTime ioCeiling && CeilingOf(intervalView) is DateTime intervalCeiling)
        {
            return tier == StitchTier.Hourly
                ? FloorToHour(ioCeiling) >= FloorToHour(intervalCeiling)
                : ioCeiling.Date >= intervalCeiling.Date;
        }

        return true;
    }

    /// <summary>
    /// #5329: the materialization ceiling of the relation that serves the end of an hourly window over
    /// <paramref name="legacyHourly"/>: the successor when the read is stitched, otherwise the relation
    /// <see cref="HourlyRelationNameFor"/> names. Null when it has no measured ceiling, which means no bound. Every
    /// hourly reader (the MCP reads and the Viewer's grids) binds a bucket below this value so an unfinished bucket
    /// is never read.
    /// </summary>
    public DateTime? HourlyEndCeiling(string legacyHourly, DateTime windowStartUtc)
    {
        /* #10226: an io hourly stitched to its frozen interval hourly ends where the io hourly does, and so does a three-way stitch. */
        if (HourlyStitchIoLegOf(legacyHourly, windowStartUtc) is { } ioLeg)
        {
            return CeilingOf(ioLeg.IoHourly);
        }

        var stitchSuccessor = HourlyStitchSuccessorOf(legacyHourly);
        var relation = IoStitchBoundary(legacyHourly, StitchTier.Hourly, windowStartUtc) is not null
            ? legacyHourly
            : StitchFloor(legacyHourly, StitchTier.Hourly, windowStartUtc) is not null
                ? stitchSuccessor!
                : IoStandsInFor(legacyHourly, stitchSuccessor, windowStartUtc)
                    ? stitchSuccessor!
                    : HourlyRelationNameFor(legacyHourly, windowStartUtc);
        return CeilingOf(relation);
    }

    /* #10226: the io hourly stands in for an interval hourly that holds no row (HourlyStitchSuccessor), and the stitch reads it alone for this window. */
    private bool IoStandsInFor(string legacyHourly, string? stitchSuccessor, DateTime windowStartUtc) =>
        stitchSuccessor is not null
        && !string.Equals(stitchSuccessor, TimescaleSupport.SuccessorOf(legacyHourly), StringComparison.Ordinal)
        && string.Equals(StitchedRelationSql(legacyHourly, "f", windowStartUtc, StitchTier.Hourly), $"collect.{stitchSuccessor} AS f", StringComparison.Ordinal);

    /// <summary>
    /// The first bucket a server has in the window when the hourly read is stitched, since an ordered <c>LIMIT 1</c>
    /// over the <c>UNION ALL</c> sorts every row. It splits at the floor F of <see cref="StitchFloor"/> and
    /// <c>least()</c> ignores a null half. $1 server_id, $2/$3 window (naive UTC, end exclusive), $4 F. <c>$LEGACY$</c>
    /// and <c>$SUCCESSOR$</c> are relation names. Shared by the Viewer and MCP (#5329).
    /// </summary>
    public const string HourlyFirstBucketSql =
        "SELECT least(" +
        "(SELECT f.bucket FROM collect.$LEGACY$ AS f WHERE f.server_id = $1 AND f.bucket >= $2 AND f.bucket < $4 AND f.bucket < $3$CEIL$ ORDER BY f.bucket LIMIT 1), " +
        "(SELECT f.bucket FROM collect.$SUCCESSOR$ AS f WHERE f.server_id = $1 AND f.bucket >= $4 AND f.bucket >= $2 AND f.bucket < $3$CEIL$ ORDER BY f.bucket LIMIT 1)" +
        HourlyFirstBucketIoPlaceholder + ")";

    /// <summary>#10226: where <see cref="HourlyFirstBucketSql"/> takes a three-way stitch's io hourly probe (a leading comma and one more ordered
    /// <c>LIMIT 1</c>), and the empty string for any other stitch.</summary>
    public const string HourlyFirstBucketIoPlaceholder = "$IOPROBE$";

    /// <summary>
    /// The coverage probe when <see cref="StitchFloor"/> answers null: one relation serves the window, and
    /// <c>$FROM$</c> is replaced with the single-relation splice <see cref="StitchedRelationSql"/> returns. Never
    /// used over a stitch (see <see cref="HourlyFirstBucketSql"/>). $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public const string HourlyFirstBucketSingleRelationSql =
        "SELECT f.bucket FROM $FROM$ WHERE f.server_id = $1 AND f.bucket >= $2 AND f.bucket < $3$CEIL$ ORDER BY f.bucket LIMIT 1";

    /// <summary>The placeholder <see cref="HourlyFirstBucketSingleRelationSql"/> (and the service's hourly top-N
    /// statements) carry where the FROM splice goes.</summary>
    public const string HourlyFromPlaceholder = "$FROM$";

    /// <summary>Where the hourly reads carry the materialization-ceiling bound. Replaced with
    /// <see cref="HourlyCeilingClause"/> when the ceiling is known and with the empty string when it is not.</summary>
    public const string HourlyCeilingPlaceholder = "$CEIL$";

    /// <summary>The ceiling bound: a bucket at or after the relation's materialization ceiling is never read, so
    /// "nothing after the ceiling was read" holds by construction. <paramref name="ordinal"/> is the bound
    /// parameter's position; the value is bound, never computed in SQL.</summary>
    public static string HourlyCeilingClause(int ordinal) => " AND f.bucket < $" + ordinal.ToString(CultureInfo.InvariantCulture);

    /// <summary>The hourly coverage probe for <paramref name="legacy"/>: split at the stitch floor when stitched
    /// (<see cref="HourlyFirstBucketSql"/>), else one relation (<see cref="HourlyFirstBucketSingleRelationSql"/>). Per
    /// server, so it is not the store-wide floor. Null when the server has none (#5329). <paramref name="alone"/>
    /// probes
    /// <paramref name="legacy"/> with no stitch (#10226).</summary>
    public async Task<DateTime?> GetHourlyFirstBucketAsync(
        NpgsqlDataSource dataSource, string legacy, int serverId, DateTime startUtc, DateTime endUtc,
        DateTime? ceiling, int commandTimeoutSeconds, CancellationToken cancellationToken, bool alone = false)
    {
        var floor = alone ? null : StitchFloor(legacy, StitchTier.Hourly, startUtc);
        string sql;
        if (floor is null)
        {
            var splice = alone ? $"collect.{legacy} AS f" : StitchedRelationSql(legacy, "f", startUtc, StitchTier.Hourly);
            if (splice.Contains("UNION", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException(
                    "The hourly coverage probe found a stitched relation where StitchFloor answered a single one.");
            }

            sql = HourlyFirstBucketSingleRelationSql
                .Replace(HourlyFromPlaceholder, splice, StringComparison.Ordinal)
                .Replace(HourlyCeilingPlaceholder, ceiling is null ? "" : HourlyCeilingClause(4), StringComparison.Ordinal);
        }
        else
        {
            /* #10226: an io hourly stitched to its frozen interval hourly reads the interval hourly below the floor and itself from it. */
            var ioLegacy = IoStitchBoundary(legacy, StitchTier.Hourly, startUtc) is null ? null : IoStitchLegacyOf(legacy, StitchTier.Hourly);
            var successor = ioLegacy is null ? HourlyStitchSuccessorOf(legacy)! : legacy;
            var ioProbe = "";

            /* #10226: a three-way stitch's io hourly holds the hours after the frozen interval hourly, so a server with no row below its boundary starts there.
               An io hourly that reaches the interval hourly's floor is the successor from the stitch floor up (IoLegAbove). */
            if (HourlyStitchIoLegOf(legacy, startUtc) is { } ioLeg)
            {
                if (ioLeg.Boundary <= floor)
                {
                    successor = ioLeg.IoHourly;
                }
                else
                {
                    var ioFloor = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{ioLeg.Boundary:yyyy-MM-dd HH:mm:ss.ffffff}'");
                    ioProbe = ", (SELECT f.bucket FROM collect." + ioLeg.IoHourly + " AS f WHERE f.server_id = $1 AND f.bucket >= " + ioFloor
                        + " AND f.bucket >= $2 AND f.bucket < $3$CEIL$ ORDER BY f.bucket LIMIT 1)";
                }
            }

            sql = HourlyFirstBucketSql
                .Replace(HourlyFirstBucketIoPlaceholder, ioProbe, StringComparison.Ordinal)
                .Replace(HourlyCeilingPlaceholder, ceiling is null ? "" : HourlyCeilingClause(5), StringComparison.Ordinal)
                .Replace("$LEGACY$", ioLegacy ?? legacy, StringComparison.Ordinal)
                .Replace("$SUCCESSOR$", successor, StringComparison.Ordinal);
        }

        await using var command = dataSource.CreateCommand(sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        if (floor is not null)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(floor.Value, DateTimeKind.Unspecified) });
        }

        if (ceiling is not null)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(ceiling.Value, DateTimeKind.Unspecified) });
        }

        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DateTime bucket ? bucket : null;
    }

    /// <summary>Nothing measured — every lookup answers null, so the router keeps its pre-#1759 behaviour.
    /// The safe answer for a store with no rollups AND for a probe that failed.</summary>
    public static RollupCoverage Unknown { get; } = new(
        new Dictionary<string, DateTime>(StringComparer.Ordinal),
        new Dictionary<string, DateTime>(StringComparer.Ordinal),
        RollupAvailability.None,
        new Dictionary<string, DateTime>(StringComparer.Ordinal));

    /// <summary>The oldest bucket <paramref name="caggView"/> has materialized, or null when it holds nothing
    /// (or was never probed). Mirrors <see cref="RollupAvailability.Has"/>: an unknown name answers null.</summary>
    public DateTime? FloorOf(string caggView) =>
        _floorsByView.TryGetValue(caggView, out var floor) ? floor : null;

    /// <summary>The oldest row <paramref name="rawTable"/> still holds, or null when it is empty (or was never
    /// probed).</summary>
    public DateTime? RawOldestOf(string rawTable) =>
        _oldestByRawTable.TryGetValue(rawTable, out var oldest) ? oldest : null;

    /// <summary>
    /// Both floors plus the raw table for one rollup pair, for
    /// <see cref="RetentionTierRouter.Resolve(DateTime, DateTime, bool, bool, TierCoverage)"/>. No daily view or an
    /// unknown hourly view answers nulls.
    /// <para>Each tier takes the earlier of the non-null legacy and successor floors, because a fresh store has no
    /// legacy floor and a trimmed legacy is empty (#3653). The io rollups are a third leg when the store has them
    /// (#11787).</para>
    /// </summary>
    public TierCoverage For(string hourlyView, string? dailyView)
    {
        var rawTable = RawTableFor(hourlyView);

        // #3653 LC: stitch legacy and successor floors so that fresh stores (empty legacy, successor has
        // data) and post-trim stores (legacy drained by retention) still route correctly to the hourly tier.
        // #11787: the io hourly is the third leg, so a store whose frozen legacy and interval rollups are empty
        // routes to the io rollup that holds the window.
        var successorHourly = TimescaleSupport.SuccessorOf(hourlyView);
        var hourlyFloor = DeepestFloor(
            DeepestFloor(
                FloorOf(hourlyView),
                successorHourly is null ? null : FloorOf(successorHourly)),
            IoFloorOf(successorHourly is null ? null : TimescaleSupport.IoSuccessorOf(successorHourly)));

        DateTime? dailyFloor = null;
        if (dailyView is not null)
        {
            var successorDaily = SuccessorDailyFromLegacy(dailyView);
            dailyFloor = DeepestFloor(
                DeepestFloor(
                    FloorOf(dailyView),
                    successorDaily is null ? null : FloorOf(successorDaily)),
                IoFloorOf(successorDaily is null ? null : TimescaleSupport.IoDailyOf(successorDaily)));
        }

        return new TierCoverage(hourlyFloor, dailyFloor, rawTable is null ? null : RawOldestOf(rawTable));
    }

    /// <summary>#11787: the floor of the io rollup <paramref name="ioView"/> when the store has it (<see cref="RollupAvailability.Has"/>), else
    /// null. A null name (a pair with no io sibling) has no floor.</summary>
    private DateTime? IoFloorOf(string? ioView) =>
        ioView is not null && _availability.Has(ioView) ? FloorOf(ioView) : null;

    /// <summary>The deeper (earlier) of two nullable UTC floors — the effective floor when a frozen legacy
    /// and its interval-honest successor both cover part of the span (#3653 LC). A null on either side is
    /// skipped; null on both yields null (no evidence from either tier).</summary>
    private static DateTime? DeepestFloor(DateTime? a, DateTime? b) =>
        (a, b) is ({ } da, { } db) ? (da < db ? da : db) : a ?? b;

    /// <summary>The interval-honest SUCCESSOR DAILY that replaces <paramref name="legacyDaily"/> for the
    /// daily-tier floor lookup (#3653 LC), or <c>null</c> for a daily view that was never superseded.</summary>
    private static string? SuccessorDailyFromLegacy(string legacyDaily)
    {
        foreach (var (legacyDailyV, successorDaily, _) in TimescaleSupport.SupersededDailyRollups)
        {
            if (string.Equals(legacyDailyV, legacyDaily, StringComparison.Ordinal))
            {
                return successorDaily;
            }
        }

        return null;
    }

    /// <summary>Which tier <see cref="StitchedRelationSql"/> is stitching (#3653 A6): the boundary is the
    /// hourly grid's own bucket for <see cref="Hourly"/>, and the ceiling-of-day boundary described on
    /// <see cref="StitchedRelationSql"/> for <see cref="Daily"/>.</summary>
    public enum StitchTier { Hourly, Daily }

    /// <summary>Each stitched pair's explicit column list (#3653 A6): the legacy's own columns, without
    /// <c>sample_interval_seconds_sum</c>, which the legacy side of the UNION does not carry. Keyed by the legacy
    /// view name for both tiers.</summary>
    private static readonly Dictionary<string, string[]> s_stitchColumnsByLegacy = new(StringComparer.Ordinal)
    {
        [TimescaleSupport.QueryStatsHourlyView] = new[]
        {
            "server_id", "server_name", "database_name", "query_hash", "sql_handle", "bucket",
            "worker_time_sum", "worker_time_min", "worker_time_max",
            "elapsed_time_sum", "elapsed_time_min", "elapsed_time_max",
            "execution_count_sum", "execution_count_min", "execution_count_max", "sample_count",
        },
        [TimescaleSupport.ProcedureStatsHourlyView] = new[]
        {
            "server_id", "server_name", "database_name", "schema_name", "object_name", "bucket",
            "worker_time_sum", "worker_time_min", "worker_time_max",
            "elapsed_time_sum", "elapsed_time_min", "elapsed_time_max",
            "execution_count_sum", "execution_count_min", "execution_count_max", "sample_count",
        },
        [TimescaleSupport.QueryStatsDbHourlyView] = new[]
        {
            "server_id", "server_name", "database_name", "bucket",
            "worker_time_sum", "logical_reads_sum", "physical_reads_sum", "logical_writes_sum",
            "execution_count_sum", "last_execution_time_max", "sample_count",
        },
        [TimescaleSupport.QueryStatsDailyView] = new[]
        {
            "server_id", "server_name", "database_name", "query_hash", "sql_handle", "bucket",
            "worker_time_sum", "worker_time_min", "worker_time_max",
            "elapsed_time_sum", "elapsed_time_min", "elapsed_time_max",
            "execution_count_sum", "execution_count_min", "execution_count_max", "sample_count",
        },
        [TimescaleSupport.ProcedureStatsDailyView] = new[]
        {
            "server_id", "server_name", "database_name", "schema_name", "object_name", "bucket",
            "worker_time_sum", "worker_time_min", "worker_time_max",
            "elapsed_time_sum", "elapsed_time_min", "elapsed_time_max",
            "execution_count_sum", "execution_count_min", "execution_count_max", "sample_count",
        },
        [TimescaleSupport.QueryStatsDbDailyView] = new[]
        {
            "server_id", "server_name", "database_name", "bucket",
            "worker_time_sum", "logical_reads_sum", "physical_reads_sum", "logical_writes_sum",
            "execution_count_sum", "last_execution_time_max", "sample_count",
        },
        /* #10226: an io rollup stitched to its frozen interval rollup (IoStitchBoundary) reads the interval rollup's columns from both sides; the
           I/O sums are the io side's alone. A read that selects them starts at or after the io floor, where no split is made: the FinOps
           high-impact route builds its relation from its first hour, which it clamps to the io floor (FinOpsIoHourlyRoute.Resolve),
           the MCP top queries and top procedures io routes name the io hourly alone (DarlingDataReader), and the Viewer's io reads take the io
           hourly only where its floor is at or before the window start (IoHourlyCoversWindow). */
        [TimescaleSupport.QueryStatsIoHourlyView] = new[]
        {
            "server_id", "server_name", "database_name", "query_hash", "sql_handle", "bucket",
            "worker_time_sum", "worker_time_min", "worker_time_max",
            "elapsed_time_sum", "elapsed_time_min", "elapsed_time_max",
            "execution_count_sum", "execution_count_min", "execution_count_max", "sample_count",
        },
        [TimescaleSupport.ProcedureStatsIoHourlyView] = new[]
        {
            "server_id", "server_name", "database_name", "schema_name", "object_name", "bucket",
            "worker_time_sum", "worker_time_min", "worker_time_max",
            "elapsed_time_sum", "elapsed_time_min", "elapsed_time_max",
            "execution_count_sum", "execution_count_min", "execution_count_max", "sample_count",
        },
        [TimescaleSupport.IoDailyOf(TimescaleSupport.QueryStatsIntervalDailyView)!] = new[]
        {
            "server_id", "server_name", "database_name", "query_hash", "sql_handle", "bucket",
            "worker_time_sum", "worker_time_min", "worker_time_max",
            "elapsed_time_sum", "elapsed_time_min", "elapsed_time_max",
            "execution_count_sum", "execution_count_min", "execution_count_max", "sample_count",
        },
        [TimescaleSupport.IoDailyOf(TimescaleSupport.ProcedureStatsIntervalDailyView)!] = new[]
        {
            "server_id", "server_name", "database_name", "schema_name", "object_name", "bucket",
            "worker_time_sum", "worker_time_min", "worker_time_max",
            "elapsed_time_sum", "elapsed_time_min", "elapsed_time_max",
            "execution_count_sum", "execution_count_min", "execution_count_max", "sample_count",
        },
    };

    /// <summary>
    /// A FROM-clause item reading a frozen legacy rollup and its interval successor as one relation, split at the
    /// successor's first bucket (#3653). It reads one side when the other is missing, empty or not needed
    /// (<see cref="PrefersSuccessor"/>). The <c>UNION ALL</c> is aliased once at the end (PostgreSQL 14/15 require it).
    /// <para>Hourly boundary: the successor's materialized floor. Daily boundary: <see cref="DailyStitchBoundary"/>,
    /// capped one day past the successor daily's floor because retention trims the successor hourly (#10239).</para>
    /// <para>The boundary is a literal: a view breaks the by-name lookups in <see cref="DailySummarySql"/> and the
    /// backfill, and a subquery boundary allows only run-time chunk exclusion.</para>
    /// </summary>
    public string StitchedRelationSql(string legacy, string alias, DateTime windowStartUtc, StitchTier tier)
    {
        if (legacy is null)
        {
            throw new ArgumentNullException(nameof(legacy));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(alias);

        /* #10226: an io rollup that starts after the window start reads its frozen interval rollup below its floor. */
        if (IoStitchBoundary(legacy, tier, windowStartUtc) is DateTime ioBoundary)
        {
            return SplitRelationSql(IoStitchLegacyOf(legacy, tier)!, legacy, legacy, alias, ioBoundary);
        }

        var legacyOnly = $"collect.{legacy} AS {alias}";

        string? successor;
        string? successorHourly = null;
        if (tier == StitchTier.Hourly)
        {
            successor = TimescaleSupport.SuccessorOf(legacy);

            /* Hourly names are wired into RollupAvailability (#3653, Q12), so "does this store even HAVE the
               relation" is answered by the probe's own availability shape, the same guard HourlyRelationFor
               applies — an absent successor must never be named in a reader's SQL (a 42P01 at the user). */
            if (successor is null || !_availability.Has(successor))
            {
                return legacyOnly;
            }

            successor = HourlyStitchSuccessor(successor);
        }
        else
        {
            /* Daily names are LB's registry (SupersededDailyRollups, #4181), and RollupAvailability now maps
               them (Has), so the daily branch gates on availability exactly like the hourly branch above — an
               absent successor daily must NEVER be named in SQL, even when a stale floor happens to be cached
               for it (a store whose probe ran before the successor daily was created, then the successor
               daily's name got reused — belt and suspenders, since Has() is the authoritative "does this store
               have the relation" answer, not the floor dictionary). */
            var pair = TimescaleSupport.SupersededDailyRollups.FirstOrDefault(p => string.Equals(p.LegacyDaily, legacy, StringComparison.Ordinal));
            successor = pair.SuccessorDaily;
            successorHourly = pair.SuccessorHourly;

            if (successor is null || !_availability.Has(successor))
            {
                return legacyOnly;
            }

            (successor, successorHourly) = DailyStitchSuccessor(successor, successorHourly);
        }

        var successorOnly = $"collect.{successor} AS {alias}";

        var legacyExists = _availability.Has(legacy);
        var legacyFloor = legacyExists ? FloorOf(legacy) : null;
        if (!legacyExists || legacyFloor is null)
        {
            return successorOnly;
        }

        var successorFloor = FloorOf(successor);
        if (successorFloor is null)
        {
            /* Empty successor never wins while the legacy holds rows — the same guard PrefersSuccessor applies,
               and "absent or empty" reads legacy-only per this method's own remarks. */
            return legacyOnly;
        }

        DateTime boundary;
        if (tier == StitchTier.Hourly)
        {
            boundary = successorFloor.Value;
        }
        else
        {
            var successorHourlyFloor = successorHourly is null ? null : FloorOf(successorHourly);
            if (successorHourlyFloor is null)
            {
                return legacyOnly;
            }

            boundary = DailyStitchBoundary(successorFloor.Value, successorHourlyFloor.Value, LastBucketOf(legacy));
        }

        if (boundary <= windowStartUtc)
        {
            return successorOnly;
        }

        /* #10226: a window that starts below the frozen interval rollup's floor reads the io rollup above it (IoLegAbove). */
        if (IoLegAbove(successor, tier, boundary, windowStartUtc) is { } ioLeg)
        {
            /* An io rollup that reaches the interval rollup's floor is the successor from the legacy boundary up. */
            return ioLeg.Boundary <= boundary
                ? SplitRelationSql(legacy, ioLeg.Io, legacy, alias, boundary)
                : SplitRelationSql(legacy, successor, legacy, alias, boundary, ioLeg.Io, ioLeg.Boundary);
        }

        return SplitRelationSql(legacy, successor, legacy, alias, boundary);
    }

    /// <summary>
    /// The io rollup carrying a legacy stitch past <paramref name="successor"/>, plus the bucket it starts at
    /// (<see cref="IoStitchBoundary"/>, #10226). Below <paramref name="legacyBoundary"/> the legacy rollup is read,
    /// then the interval rollup, then the io rollup. Null when there is no io rollup, it starts no later than
    /// <paramref name="legacyBoundary"/>, or <see cref="IoStitchServes"/> or <see cref="IoServedHourlyFor"/> rejects
    /// it. An io rollup reaching as far back as the interval rollup splits at the interval ceiling, else at
    /// <paramref name="legacyBoundary"/>.
    /// </summary>
    private (string Io, DateTime Boundary)? IoLegAbove(string successor, StitchTier tier, DateTime legacyBoundary, DateTime windowStartUtc)
    {
        var io = tier == StitchTier.Hourly ? TimescaleSupport.IoSuccessorOf(successor) : TimescaleSupport.IoDailyOf(successor);
        if (io is null || !_availability.Has(io) || !_availability.Has(successor) || (CeilingOf(successor) is not null && CeilingOf(io) is null))
        {
            return null;
        }

        if (FloorOf(successor) is DateTime intervalFloor && FloorOf(io) is DateTime ioFloor && ioFloor <= intervalFloor)
        {
            if (!IoCeilingServes(successor, io, tier))
            {
                return null;
            }

            /* The floors are store-wide, so they do not show that the io rollup holds each hour the interval rollup holds. The interval rollup keeps the
               hours below its frozen ceiling's hour, and the io rollup reads from that hour, one literal on both sides (`<` / `>=`), so the ceiling hour is
               read once, from the io rollup, which is still refreshed. */
            if (tier == StitchTier.Hourly)
            {
                return CeilingOf(successor) is DateTime ceiling && FloorToHour(ceiling) > legacyBoundary
                    ? (io, FloorToHour(ceiling))
                    : (io, legacyBoundary);
            }

            var intervalHourly = TimescaleSupport.SupersededDailyRollups
                .FirstOrDefault(p => string.Equals(p.SuccessorDaily, successor, StringComparison.Ordinal)).SuccessorHourly;
            var ioHourly = intervalHourly is null ? null : TimescaleSupport.IoSuccessorOf(intervalHourly);
            if (intervalHourly is null || ioHourly is null || FloorOf(intervalHourly) is not DateTime intervalHourlyFloor
                || FloorOf(ioHourly) is not DateTime ioHourlyFloor)
            {
                return null;
            }

            /* Equal daily floors alone do not make the io daily the successor: an io hourly that starts later leaves the io daily's first day partial, so
               the io daily reads from DailyStitchBoundary's day, the one it holds whole. A day at or below the legacy boundary means the io daily holds every
               day from the legacy boundary whole, so it reads from there. */
            if (ioHourlyFloor > intervalHourlyFloor)
            {
                var ioDay = DailyStitchBoundary(ioFloor, ioHourlyFloor, LastBucketOf(successor));
                return (io, ioDay > legacyBoundary ? ioDay : legacyBoundary);
            }

            /* The daily cut is the day that holds the hourly cut: the interval daily holds that day at most up to the frozen hour, and the io daily holds
               it whole, so the cut day reads from the io daily. An interval daily whose ceiling is an earlier day hands the io daily the days it lacks. */
            if (CeilingOf(intervalHourly) is not DateTime hourlyCeiling)
            {
                return (io, legacyBoundary);
            }

            var cutDay = FloorToHour(hourlyCeiling).Date;
            if (CeilingOf(successor) is DateTime dailyCeiling && dailyCeiling.Date < cutDay)
            {
                cutDay = dailyCeiling.Date;
            }

            return cutDay > legacyBoundary ? (io, cutDay) : (io, legacyBoundary);
        }

        if (IoStitchBoundary(io, tier, windowStartUtc) is not DateTime ioBoundary
            || ioBoundary <= legacyBoundary
            || !IoStitchServes(successor, io, tier, windowStartUtc))
        {
            return null;
        }

        return (io, ioBoundary);
    }

    /// <summary>
    /// #10226: the io hourly and the hour it starts at, which <see cref="StitchedRelationSql"/> reads above the frozen interval
    /// hourly when a window over <paramref name="legacyHourly"/> starting at <paramref name="windowStartUtc"/> begins below the
    /// interval floor (<see cref="IoLegAbove"/>). Null when the stitch reads one or two relations.
    /// </summary>
    public (string IoHourly, DateTime Boundary)? HourlyStitchIoLegOf(string legacyHourly, DateTime windowStartUtc)
    {
        ArgumentNullException.ThrowIfNull(legacyHourly);

        return StitchFloor(legacyHourly, StitchTier.Hourly, windowStartUtc) is DateTime legacyBoundary && HourlyStitchSuccessorOf(legacyHourly) is string successor
            && IoLegAbove(successor, StitchTier.Hourly, legacyBoundary, windowStartUtc) is { } leg
            ? (leg.Io, leg.Boundary)
            : null;
    }

    /// <summary>
    /// #10226: the io daily and the day it starts at, which <see cref="StitchedRelationSql"/> reads above the frozen interval
    /// daily when a window over <paramref name="legacyDaily"/> starting at <paramref name="windowStartUtc"/> begins below the
    /// interval floor (<see cref="IoDailyLegAbove"/>). Null when the stitch reads one or two relations.
    /// </summary>
    public (string IoDaily, DateTime Boundary)? DailyStitchIoLegOf(string legacyDaily, DateTime windowStartUtc)
    {
        ArgumentNullException.ThrowIfNull(legacyDaily);

        return StitchFloor(legacyDaily, StitchTier.Daily, windowStartUtc) is DateTime legacyBoundary && DailyStitchSuccessorOf(legacyDaily) is string successor
            && IoLegAbove(successor, StitchTier.Daily, legacyBoundary, windowStartUtc) is { } leg
            ? (leg.Io, leg.Boundary)
            : null;
    }

    /// <summary>The three-way stitch's <c>UNION ALL</c> text: <paramref name="below"/> under <paramref name="boundary"/>, <paramref name="from"/> from
    /// it to <paramref name="aboveBoundary"/>, <paramref name="above"/> from that up, over the column list registered for <paramref name="columnsKey"/>.</summary>
    private static string SplitRelationSql(string below, string from, string columnsKey, string alias, DateTime boundary, string above, DateTime aboveBoundary)
    {
        var columnList = string.Join(", ", StitchColumnsFor(columnsKey));
        var literal = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{boundary:yyyy-MM-dd HH:mm:ss.ffffff}'");
        var aboveLiteral = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{aboveBoundary:yyyy-MM-dd HH:mm:ss.ffffff}'");

        return "(SELECT " + columnList + " FROM collect." + below + " WHERE bucket < " + literal
            + " UNION ALL SELECT " + columnList + " FROM collect." + from + " WHERE bucket >= " + literal + " AND bucket < " + aboveLiteral
            + " UNION ALL SELECT " + columnList + " FROM collect." + above + " WHERE bucket >= " + aboveLiteral
            + ") AS " + alias;
    }

    private static string[] StitchColumnsFor(string columnsKey) => s_stitchColumnsByLegacy.TryGetValue(columnsKey, out var columns)
        ? columns
        : throw new ArgumentException(
            $"'{columnsKey}' has no stitch column list registered (RollupCoverage.s_stitchColumnsByLegacy) — add one before stitching it (#3653 A6).",
            nameof(columnsKey));

    /// <summary>The stitch's <c>UNION ALL</c> text: <paramref name="below"/> under <paramref name="boundary"/>, <paramref name="from"/> at and
    /// above it, over the column list registered for <paramref name="columnsKey"/>, aliased once at the end.</summary>
    private static string SplitRelationSql(string below, string from, string columnsKey, string alias, DateTime boundary)
    {
        if (!s_stitchColumnsByLegacy.TryGetValue(columnsKey, out var columns))
        {
            throw new ArgumentException(
                $"'{columnsKey}' has no stitch column list registered (RollupCoverage.s_stitchColumnsByLegacy) — add one before stitching it (#3653 A6).",
                nameof(columnsKey));
        }

        var columnList = string.Join(", ", columns);
        /* #8604: invariant culture, so a host whose time separator is not a colon cannot spoil the literal. */
        var literal = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{boundary:yyyy-MM-dd HH:mm:ss.ffffff}'");

        return "(SELECT " + columnList + " FROM collect." + below + " WHERE bucket < " + literal
            + " UNION ALL SELECT " + columnList + " FROM collect." + from + " WHERE bucket >= " + literal
            + ") AS " + alias;
    }

    /// <summary>
    /// The boundary F that <see cref="StitchedRelationSql"/> splits <paramref name="legacy"/>/<paramref name="tier"/> at for a
    /// read starting at <paramref name="windowStartUtc"/>, or null when it answers legacy-only or successor-only
    /// (#3653 A6). <see cref="DailySummarySql"/>'s not-carried probe uses it to choose one probe or two, so it must agree
    /// with <see cref="StitchedRelationSql"/>. The guard chain is deliberately duplicated beside it, so an edit to one shows
    /// as a diff next to the other.
    /// </summary>
    public DateTime? StitchFloor(string legacy, StitchTier tier, DateTime windowStartUtc)
    {
        if (legacy is null)
        {
            throw new ArgumentNullException(nameof(legacy));
        }

        /* #10226: the io rollup's split with its frozen interval rollup, the same branch StitchedRelationSql takes first. */
        if (IoStitchBoundary(legacy, tier, windowStartUtc) is DateTime ioBoundary)
        {
            return ioBoundary;
        }

        string? successor;
        string? successorHourly = null;
        if (tier == StitchTier.Hourly)
        {
            successor = TimescaleSupport.SuccessorOf(legacy);
            if (successor is null || !_availability.Has(successor))
            {
                return null;
            }

            successor = HourlyStitchSuccessor(successor);
        }
        else
        {
            var pair = TimescaleSupport.SupersededDailyRollups.FirstOrDefault(p => string.Equals(p.LegacyDaily, legacy, StringComparison.Ordinal));
            successor = pair.SuccessorDaily;
            successorHourly = pair.SuccessorHourly;
            if (successor is null || !_availability.Has(successor))
            {
                return null;
            }

            (successor, successorHourly) = DailyStitchSuccessor(successor, successorHourly);
        }

        var legacyExists = _availability.Has(legacy);
        var legacyFloor = legacyExists ? FloorOf(legacy) : null;
        if (!legacyExists || legacyFloor is null)
        {
            return null;
        }

        var successorFloor = FloorOf(successor);
        if (successorFloor is null)
        {
            return null;
        }

        DateTime boundary;
        if (tier == StitchTier.Hourly)
        {
            boundary = successorFloor.Value;
        }
        else
        {
            var successorHourlyFloor = successorHourly is null ? null : FloorOf(successorHourly);
            if (successorHourlyFloor is null)
            {
                return null;
            }

            boundary = DailyStitchBoundary(successorFloor.Value, successorHourlyFloor.Value, LastBucketOf(legacy));
        }

        return boundary <= windowStartUtc ? null : boundary;
    }

    /// <summary>
    /// #11944: one relation <see cref="StitchedRelationSql"/> reads, and the bucket it is read from: null for the lowest arm (it is read from the
    /// window's start), the split literal the SQL carries for each arm above it.
    /// </summary>
    public readonly record struct StitchedArm(string Relation, DateTime? FromUtc);

    /// <summary>
    /// #11944: the relations the FROM item <see cref="StitchedRelationSql"/> builds for <paramref name="legacy"/> reads,
    /// lowest arm first, each with the bucket it is read from. They are parsed from that method's text, so the answer cannot
    /// drift from what the read names.
    /// </summary>
    public IReadOnlyList<StitchedArm> StitchedArmsOf(string legacy, StitchTier tier, DateTime windowStartUtc)
    {
        var from = StitchedRelationSql(legacy, "f", windowStartUtc, tier);
        var relations = new List<string>();
        var boundaries = new List<DateTime?>();
        /* One relation reads "collect.R AS f", a split "(SELECT ... FROM collect.A WHERE bucket < T UNION ALL SELECT ... FROM collect.B WHERE bucket >= T) AS f". */
        const string collect = "collect.";
        const string stamp = "TIMESTAMP '";
        for (var at = from.IndexOf(collect, StringComparison.Ordinal); at >= 0; at = from.IndexOf(collect, at + collect.Length, StringComparison.Ordinal))
        {
            var nameStart = at + collect.Length;
            var nameEnd = nameStart;
            while (nameEnd < from.Length && (char.IsAsciiLetterOrDigit(from[nameEnd]) || from[nameEnd] == '_'))
            {
                nameEnd++;
            }

            relations.Add(from[nameStart..nameEnd]);
        }

        /* An arm's split literal is the first one after its relation name: "bucket < T1" for the lowest arm, "bucket >= T1" for the next. */
        for (var at = from.IndexOf(stamp, StringComparison.Ordinal); at >= 0; at = from.IndexOf(stamp, at + stamp.Length, StringComparison.Ordinal))
        {
            var literalStart = at + stamp.Length;
            var literalEnd = from.IndexOf('\'', literalStart);
            boundaries.Add(literalEnd > literalStart
                && DateTime.TryParseExact(from[literalStart..literalEnd], "yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture, DateTimeStyles.None, out var parsed)
                    ? DateTime.SpecifyKind(parsed, DateTimeKind.Unspecified)
                    : null);
        }

        var arms = new List<StitchedArm>();
        for (var i = 0; i < relations.Count; i++)
        {
            /* Each split literal appears twice (the arm below ends at it, the arm above starts at it), so arm i above the first starts at literal 2i - 1. */
            var fromUtc = i == 0 || 2 * i - 1 >= boundaries.Count ? null : boundaries[2 * i - 1];
            arms.Add(new StitchedArm(relations[i], fromUtc));
        }

        return arms;
    }

    /// <summary>
    /// #10226: the successor hourly a legacy hourly's stitch reads: <paramref name="successorHourly"/>, or its io hourly
    /// (<see cref="TimescaleSupport.IoSuccessorOf"/>) when the interval hourly holds no row and the io hourly does. A store that
    /// took the interval rollups and their freeze in one upgrade never fills the interval hourly
    /// (<see cref="DailyStitchSuccessor"/> does the same for dailies).
    /// </summary>
    private string HourlyStitchSuccessor(string successorHourly) =>
        FloorOf(successorHourly) is null
        && TimescaleSupport.IoSuccessorOf(successorHourly) is string ioHourly
        && _availability.Has(ioHourly)
        && FloorOf(ioHourly) is not null
            ? ioHourly
            : successorHourly;

    /// <summary>
    /// #10226: the successor side of <paramref name="legacyHourly"/>'s hourly stitch (<see cref="StitchedRelationSql"/>,
    /// <see cref="StitchFloor"/>): the interval hourly of <see cref="TimescaleSupport.SupersededHourlyRollups"/>, or its io
    /// hourly where the interval hourly holds no row (<see cref="HourlyStitchSuccessor"/>). Null without a successor hourly.
    /// </summary>
    public string? HourlyStitchSuccessorOf(string legacyHourly)
    {
        ArgumentNullException.ThrowIfNull(legacyHourly);

        return TimescaleSupport.SuccessorOf(legacyHourly) is string successor ? HourlyStitchSuccessor(successor) : null;
    }

    /// <summary>
    /// #10226: the successor daily (and the hourly it is built from) a legacy daily's stitch reads:
    /// <paramref name="successorDaily"/>, or its io daily (<see cref="TimescaleSupport.IoDailyOf"/>) with the io hourly when
    /// the interval daily holds no row and the io daily does (a store that took the interval rollups and their freeze in one upgrade).
    /// </summary>
    private (string Daily, string? Hourly) DailyStitchSuccessor(string successorDaily, string? successorHourly)
    {
        if (FloorOf(successorDaily) is null
            && TimescaleSupport.IoDailyOf(successorDaily) is string ioDaily
            && _availability.Has(ioDaily)
            && FloorOf(ioDaily) is not null)
        {
            return (ioDaily, successorHourly is null ? null : TimescaleSupport.IoSuccessorOf(successorHourly));
        }

        return (successorDaily, successorHourly);
    }

    /// <summary>
    /// #10226: the successor side of <paramref name="legacyDaily"/>'s daily stitch (<see cref="StitchedRelationSql"/>,
    /// <see cref="StitchFloor"/>): the interval daily of <see cref="TimescaleSupport.SupersededDailyRollups"/>, or its io daily
    /// where the interval daily holds no row (<see cref="DailyStitchSuccessor"/>). Null without a successor daily.
    /// </summary>
    public string? DailyStitchSuccessorOf(string legacyDaily)
    {
        ArgumentNullException.ThrowIfNull(legacyDaily);

        var pair = TimescaleSupport.SupersededDailyRollups.FirstOrDefault(p => string.Equals(p.LegacyDaily, legacyDaily, StringComparison.Ordinal));
        return pair.SuccessorDaily is null ? null : DailyStitchSuccessor(pair.SuccessorDaily, pair.SuccessorHourly).Daily;
    }

    /// <summary>The raw table a rollup view's tier ladder falls back to, or null for a name outside
    /// <see cref="TimescaleSupport.RollupViews"/> ("no evidence" rather than a guess). It stays raw for every rollup,
    /// dailies included (#1798): this answers a read question, and the relation holding per-sweep rows is always raw.</summary>
    public static string? RawTableFor(string caggView)
    {
        foreach (var (view, rawTable, _, _, _) in TimescaleSupport.RollupViews)
        {
            if (string.Equals(view, caggView, StringComparison.Ordinal))
            {
                return rawTable;
            }
        }

        return null;
    }
}

/// <summary>
/// How far a <c>materialized_only</c> continuous aggregate has materialized, for a caller supplementing it with raw
/// (#4227). Read fresh because it moves every refresh.
/// <para><c>_timescaledb_functions.cagg_watermark</c> needs no grant beyond the <c>viewer</c> role's. A read that
/// throws falls back to <c>max(bucket)</c> plus one bucket width, which is never later than the true watermark.</para>
/// </summary>
public static class RollupMaterializationWatermark
{
    /// <summary>The engine's own answer: the instant below which <paramref name="view"/> serves only
    /// materialized buckets. NULL before the first refresh (#3973's finite-sentinel handling — the same guard
    /// <c>DarlingFleetReader.CollectionHealthWatermarkSql</c> applies for the collection-health aggregate).</summary>
    public static string WatermarkSql(string view) => @"
SELECT CASE WHEN isfinite(w) AND w >= '2000-01-01'::timestamp THEN w END
FROM (SELECT _timescaledb_functions.to_timestamp_without_timezone(_timescaledb_functions.cagg_watermark(mat_hypertable_id)) AS w
      FROM _timescaledb_catalog.continuous_agg
      WHERE user_view_schema = 'collect'
      AND   user_view_name = '" + view + @"') x";

    /// <summary>#7240: the watermarks of every view in <c>$1</c> in one statement, one row per continuous aggregate the catalog
    /// lists, with the same finite-sentinel guard as <see cref="WatermarkSql"/>. Reads <c>_timescaledb_catalog.continuous_agg</c> only.</summary>
    public const string WatermarksSql = @"
SELECT user_view_name, CASE WHEN isfinite(w) AND w >= '2000-01-01'::timestamp THEN w END
FROM (SELECT user_view_name, _timescaledb_functions.to_timestamp_without_timezone(_timescaledb_functions.cagg_watermark(mat_hypertable_id)) AS w
      FROM _timescaledb_catalog.continuous_agg
      WHERE user_view_schema = 'collect'
      AND   user_view_name = ANY($1)) x";

    /// <summary>
    /// #7240: <paramref name="views"/>' watermarks from one catalog statement. A view with no row, or a NULL watermark, is
    /// absent from the answer. Unlike <see cref="GetAsync"/> this has no <c>max(bucket)</c> fallback and throws on a failed
    /// statement, so the caller decides what a view without a watermark reports.
    /// </summary>
    public static async Task<Dictionary<string, DateTime>> GetManyAsync(
        NpgsqlDataSource dataSource, IReadOnlyCollection<string> views, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(views);

        var watermarks = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (views.Count == 0)
        {
            return watermarks;
        }

        await using var command = dataSource.CreateCommand(WatermarksSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = views.ToArray(), NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (!await reader.IsDBNullAsync(1, cancellationToken))
            {
                watermarks[reader.GetString(0)] = reader.GetDateTime(1);
            }
        }

        return watermarks;
    }

    /// <summary>The fallback: the newest bucket <paramref name="view"/> actually holds a row for. Ordinary
    /// SELECT against the view itself, no catalog access. The caller adds one bucket width (this is the last
    /// WRITTEN bucket, not the boundary above it).</summary>
    public static string FallbackMaxBucketSql(string view) => $"SELECT max(bucket) FROM collect.{view}";

    /// <summary>
    /// Reads <paramref name="view"/>'s materialization watermark: the engine's answer, else <c>max(bucket) + bucketWidth</c> on
    /// any Postgres or cast failure. NULL means nothing has materialized (or the relation is not a continuous aggregate here),
    /// so the caller answers from raw alone, as <see cref="RollupCoverage"/> does for "no evidence".
    /// </summary>
    public static async Task<DateTime?> GetAsync(
        NpgsqlDataSource dataSource, string view, TimeSpan bucketWidth, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentException.ThrowIfNullOrWhiteSpace(view);

        try
        {
            await using var probe = dataSource.CreateCommand(WatermarkSql(view));
            probe.CommandTimeout = commandTimeoutSeconds;
            if (await probe.ExecuteScalarAsync(cancellationToken) is DateTime w)
            {
                return w;
            }
        }
        catch (Exception ex) when (ex is PostgresException or InvalidCastException)
        {
            _ = ex;
        }

        try
        {
            await using var fallback = dataSource.CreateCommand(FallbackMaxBucketSql(view));
            fallback.CommandTimeout = commandTimeoutSeconds;
            if (await fallback.ExecuteScalarAsync(cancellationToken) is DateTime max)
            {
                return max + bucketWidth;
            }
        }
        catch (Exception ex) when (ex is PostgresException or InvalidCastException)
        {
            _ = ex;
        }

        return null;
    }
}
