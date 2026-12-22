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
/// Optional TimescaleDB adoption: runtime setup, not a versioned migration, because the store must work without the extension.
/// <see cref="TryEnableAsync"/> runs after migration and again hourly while the answer is no (#3815). Everything is idempotent
/// (<c>if_not_exists</c>).
/// <para>Scope is the collector tables (<see cref="HypertableTables"/>): registry and config tables keep their PRIMARY KEYs.
/// <c>collection_log</c> is converted by the V23 migration (<see cref="PgMigrations"/>) and counted in <see cref="HypertableCount"/>.</para>
/// <para>Partition columns are naive-UTC <c>timestamp</c> by the cross-store contract, so create_hypertable's use-TIMESTAMPTZ
/// WARNING is expected.</para>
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
    /// Extra hours past <see cref="CompressAfterDays"/> that each heavy raw hypertable waits before it becomes eligible to compress,
    /// by bare table name (#4510). Other tables get 0.
    /// <para><see cref="CompressionPhaseMinutes"/> spreads only the start minute, not the runtime, and the heaviest tables run for
    /// minutes (<see cref="HeaviestCompressionTables"/>), so a shared eligibility instant convoyed them into one post-midnight hour
    /// and starved reads. Ordered longest run first, so the most expensive backlog carries the smallest delay.</para>
    /// <para>A larger value leaves the hourly chunk uncompressed longer. Dependents tolerate it: <see cref="HourlyRefreshStartOffset"/>
    /// reaches back one day, <c>QueryStoreBackfill.RollupStoreHorizon</c> is under a day, and <see cref="CompressionActivitySql"/>
    /// reads each job's own <c>compress_after</c>.</para>
    /// <para>12-hour chunks (<see cref="RawChunkIntervalPlanner"/>) become eligible at hours N and N+12 (see
    /// <see cref="CompressAfterFor"/>), so the values keep both sets disjoint and off hour 0. At 6-hour chunks N+6 can land on another
    /// heavy table's hour, which <see cref="WarnIfHeavyTableOnNarrowChunksAsync"/> logs. A test pins the maximum <![CDATA[<=]]> 11.</para>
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
    /// Baseline relations superseded by an interval-honest successor (#3653 A6): a legacy aggregate drops only once its successor
    /// covers the baseline tier, or it holds no rows (#4289). <see cref="DropRetiredBaselineAggregatesAsync"/> evaluates that on every
    /// start until it holds.
    /// <para>A condition rather than the #2007 list, because these are still read: a successor created <c>WITH NO DATA</c> and
    /// backfilled by <see cref="BackfillBaselineAggregatesAsync"/> needs about five days of refresh to reach the tier (#3527). The drop
    /// waits for the successor's <c>min(bucket)</c> to reach the host clock minus <see cref="BaselineRetentionSpan"/>, bound as a
    /// parameter, never <c>now()</c> in store SQL. <c>PgBaselineProvider</c> reads whichever of the pair covers its window.</para>
    /// <para>A legacy plain view drops as soon as its successor exists: both are views over the same raw table, so the tier
    /// condition could never be met.</para>
    /// <para>The legacy jobs stay until the drop cascades them. Two light refreshes holding <c>AccessShareLock</c> clear inside the
    /// 4-minute compression guard (not the #3012 convoy), and removing the legacy policies early would freeze the legacy watermark.</para>
    /// <para>The successors replaced the legacy pair in <see cref="BaselineAggregates"/> rather than joining it, because two more
    /// members move the grid derived by <see cref="HourlyRefreshPhaseOrder"/> (<see cref="HeaviestRefreshStartMinute"/>,
    /// <see cref="HeaviestRefreshWindowMinutes"/>, <see cref="RefreshSlotWarningSeconds"/>).</para>
    /// <para>An empty legacy aggregate has no history to wait for (#4289), and the coverage condition cannot resolve against a
    /// <c>NULL</c> oldest bucket, so <see cref="JudgeSupersededBaselineRelationAsync"/> checks for rows first and drops an empty one.</para>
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
    /// The non-baseline hourly continuous aggregates in creation order, with their CREATE SQL.
    /// <para>Order is load-bearing: <see cref="CreateQueryStoreStatsCorrectedHourlySql"/> is hierarchical from
    /// <see cref="CreateQueryStoreStatsIntervalHourlySql"/>, which must exist first, and <see cref="HourlyRefreshPhaseOrder"/> derives
    /// each phase slot from position, so the collision guard checks the result.</para>
    /// <para>The ensure sweep (#3012), the phase order and the collision guard read this one list. The frozen legacy trio
    /// (<see cref="FrozenRollupAggregates"/>, #3653 LC) is off it, so the interval-honest successors take its slots.
    /// TimescaleSupportTests pins the derived grid.</para>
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
    /// The hourly rollups superseded for the hourly-tier read by an interval-honest successor (#3653, Q12): each legacy, its successor,
    /// and the indefinite daily tier hierarchical from the legacy. Hourly readers resolve through
    /// <see cref="RollupCoverage.HourlyRelationNameFor"/>, which applies <see cref="PrefersSuccessor"/>.
    /// <para>Unlike <see cref="SupersededBaselineRelations"/>, a legacy here is never dropped: a continuous aggregate's source is fixed
    /// at CREATE, so <c>DROP ... CASCADE</c> would take its daily (<see cref="QueryStatsDailyView"/>,
    /// <see cref="ProcedureStatsDailyView"/>, <see cref="QueryStatsDbDailyView"/>), which is kept indefinitely and holds history nothing
    /// else has. It is frozen instead (<see cref="FrozenRollupAggregates"/>, #3653 LC) and serves reads below the successor daily's
    /// floor (<see cref="SupersededDailyRollups"/>).</para>
    /// <para>The legacy dailies keep the day-grain contamination of the legacy hourlies (one extra <c>sample_count</c> per restart per
    /// group, a <c>min()</c> of 0 on a restart day) for history materialized before the freeze.
    /// <see cref="LogSupersededHourlyRollupCoverageAsync"/> reports the successor's reach on every start.</para>
    /// <para>The raw purge gate keys on the successors (<see cref="RawTierCoverage"/>), not the legacy as in the #1661
    /// <see cref="QueryStatsDbHourlyView"/> precedent: a frozen legacy's floor stops advancing while
    /// <see cref="HourlyRetentionInterval"/> trims its chunks, so a gate keyed on it would find it empty and hold the purge forever.
    /// The successor dailies must be backfilled on every store first.</para>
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
    /// The daily continuous aggregates in creation order, each hierarchical from an hourly, so the ensure sweep creates them after
    /// <see cref="HourlyAggregates"/>. Order inside is load-bearing: the day-grain corrected daily (#1869) is three levels deep (L1,
    /// L2 <see cref="QueryStoreStatsIntervalDailyView"/>, <see cref="QueryStoreStatsDayGrainDailyView"/>), so L2 precedes its child. The
    /// corrected daily is L1's sibling, not the corrected hourly's child (an identity-width hierarchical aggregate is a leaf, see
    /// <see cref="CreateQueryStoreStatsCorrectedDailySql"/>).
    /// <para>The ensure sweep, <see cref="AggregateCompressionTargets"/> and the tests read this one list (#3581). The successor
    /// dailies replace the legacy dailies, kept in <see cref="FrozenRollupAggregates"/> (#3653 LC).</para>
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
    /// The six rollups #3653's LC freezes: three legacy hourlies and the three legacy dailies hierarchical from them. They are outside
    /// <see cref="HourlyAggregates"/> and <see cref="DailyAggregates"/> because <see cref="HourlyRefreshPhaseOrder"/> and
    /// <see cref="AggregateCompressionTargets"/> derive from those lists by count, so a member there would be charged a phase minute or
    /// compression hour it does not use.
    /// <para>Still created when missing, because the dailies reading the legacy hourlies need their source. Unlike
    /// <see cref="OffGridAggregates"/> they get no policy builder, so nothing materializes past what they held. A refresh policy from
    /// an older build is detached on every start (<see cref="RemoveFrozenRollupRefreshPolicySql"/>) because
    /// <see cref="ConvergeContinuousAggregateRefreshAsync"/> touches only views on <see cref="HourlyRefreshPhaseOrder"/> and never
    /// re-adds one.</para>
    /// <para>They stay in <see cref="RollupViews"/> (the coverage probe and the stitch need their floors) and out of
    /// <see cref="RollupBackfill.Targets"/> and the repair targets, since nothing advances their watermark. Retention is in
    /// <see cref="RetentionPolicies"/>, and the daily compression drain is <see cref="DrainFrozenDailyCompressionPoliciesAsync"/>.</para>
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
    /// The rollups that read a raw table directly and are exempt from holding its purge (the #1661 rule). None: the io hourlies hold
    /// the purge like the interval hourlies. <see cref="RawTierCoverage"/> names the io hourlies, and the service-triggered purge's
    /// hole gate (<c>DarlingWorker.TriggerRawPurgeCoreAsync</c>) walks them through <see cref="HoldsRawPurge"/>.
    /// <para>Readers name an io hourly on its floor and ceiling alone (<see cref="RollupCoverage.PrefersSuccessor"/>), so an hour
    /// missing from its middle while the interval hourly holds it would silently drop from the top lists and fleet summary, and once
    /// raw ages out nothing could rebuild it. The hole gate walks <see cref="MaterializationHoleTargets"/> from the oldest raw chunk
    /// (<see cref="RawPurgeHoleScanFrom"/>) and <see cref="RepairMaterializationHolesAsync"/> fills io holes. An io view is created
    /// WITH NO DATA and its policy reaches back only <see cref="HourlyRefreshStartSpan"/>, so raw is held until the repair walk or
    /// <c>--backfill-rollups</c> fills it.</para>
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
    /// #7609 (V246): the index <c>get_query_fleet_summary</c>'s Query Store source reads, <c>(query_hash, bucket DESC)</c> on the
    /// corrected hourly rollup's materialization. That read filters on the hash alone across every server and would scan the whole
    /// rollup without it (V152 dropped the auto-created one). Named because V246 runs it on an upgraded store,
    /// <see cref="QueryStoreRollupKeptIndexesSql"/> after the view is created on a fresh one and on every hourly convergence pass, and
    /// the Viewer's schema probe finds it by name. The block reads <c>pg_index</c> first and issues <c>CREATE INDEX</c> only when the
    /// name is missing: <c>CREATE INDEX IF NOT EXISTS</c> alone takes a ShareLock before checking, which conflicts with the refresh's
    /// RowExclusiveLock. A store without TimescaleDB or the view returns before touching anything. The lock timeout is V152's: the
    /// build waits out one refresh and then fails retryably (#7667).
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
    /// #9215 (V291): the one server index on the corrected hourly rollup's materialization, a covering <c>(server_id, bucket DESC)</c>
    /// under <see cref="QueryStoreCorrectedHourlyServerCoveringIndexName"/>. The 7-day <c>get_query_store_duration_trend</c> read
    /// filters on server and a bucket range and sums two columns by bucket, and on the newest uncompressed chunks the plain
    /// <c>(server_id, bucket)</c> index went to the heap once per row. The key is the plain index's, so every reader it served is still
    /// served, and the plain one is dropped so the refresh writes one server index.
    /// <para>One <c>DO</c> block with the lock behaviour of <see cref="CreateQueryStoreCorrectedHourlyHashIndexSql"/> (#7609, #7667).
    /// The plain index, found by shape as <see cref="KeptIndexesSql(string, string)"/> finds it, is dropped only after the covering one
    /// exists, so a reader always has a server index. Run by V291 on an upgraded store and by
    /// <see cref="QueryStoreRollupKeptIndexesSql"/> after the view is created and on every convergence pass.</para>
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
    /// #11206 (V353): the covering index under the plan_risk two-pass rank, on the io hourly's and io daily's materializations. The
    /// rank reads one server's rows by hash and bucket and sums <c>worker_time_sum</c> per (hash, database), and each uncompressed
    /// chunk (the newest days, inside the compress-after window) was read from the heap row by row. Built as
    /// <see cref="CreateQueryStatsIoHourlyHashCoveringIndexSql"/> is: a catalog read when the index is there, else a plain
    /// <c>CREATE INDEX IF NOT EXISTS</c> against the aggregate's view, never CONCURRENTLY (TimescaleDB refuses it on a hypertable),
    /// under the same <c>SET LOCAL lock_timeout</c>. A store without TimescaleDB, or whose view is not built yet, returns early: the
    /// ensure sweep builds both indexes with the views (<see cref="QueryStatsHourlyCoveringIndexSql"/>).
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
    /// The grouping columns that identify an individual STATEMENT or PLAN (not a server, database, schema object
    /// or time bucket), whose distinct count follows the monitored workload and not the deployment. The light
    /// band's spacing is decided by this list (#3185), read from each CREATE through
    /// <see cref="HourlyRefreshDefinitions"/>, so a new aggregate is classified when registered.
    ///
    /// <para>Measured with source volume held constant: <see cref="QueryStoreStatsIntervalHourlyView"/> and
    /// <see cref="QueryStoreStatsHourlyView"/> read identical rows and reduce them 1.30:1 and 2.62:1, for refresh
    /// medians of 894.5 s and 105.5 s. <see cref="QueryStatsHourlyView"/> and <see cref="QueryStatsDbHourlyView"/>
    /// read ~311,000 rows and reduce them 29:1 and 1,481:1, for 11.2 s and 1.8 s. #3183's re-measurement found
    /// exactly three light views above 3 s (23.3 s, 263.9 s, 265.5 s), the ones whose group key reaches a column
    /// named here.</para>
    ///
    /// <para>A view can be slow for a reason its group key does not show. <see cref="LogLightRefreshSpacingBreach"/>
    /// reports a light refresh that runs past the minutes its class was given.</para>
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
    /// The hourly views whose one-bucket output cardinality is unbounded by the deployment: those whose GROUP BY
    /// reaches a <see cref="PerStatementGroupingColumns"/> column.
    ///
    /// <para>MUST stay declared after <see cref="HourlyRefreshDefinitions"/> and before
    /// <see cref="CompressionPhaseMinutes"/>. Static initializers run in declaration order and the compression
    /// grid's initializer reaches <see cref="RefreshPhaseMinutesFor(string)"/>, which reads this. Out of order
    /// it is an empty set then, and every hourly view is placed as deployment-bounded with nothing red.</para>
    /// </summary>
    private static readonly HashSet<string> UnboundedCardinalityRefreshViews =
        HourlyRefreshDefinitions
            .Where(definition => GroupKeyIsUnboundedCardinality(definition.CreateSql))
            .Select(definition => definition.View)
            .ToHashSet(StringComparer.Ordinal);

    /// <summary>
    /// The hourly aggregates whose source is another hourly aggregate on this grid (#8053), recovered from each
    /// CREATE's <c>FROM collect.&lt;relation&gt;</c> (<see cref="RefreshSourceRelationFor"/>). Today that is
    /// <see cref="QueryStoreStatsCorrectedHourlyView"/>, built from <see cref="HeaviestHourlyRefreshView"/>.
    ///
    /// <para>Both relations of such a pair are <c>materialized_only</c>, so a child that runs before its parent
    /// materializes the newest bucket empty, then the parent's refresh invalidates it and the next run an hour
    /// later fills it. Every bucket would reach the child an hour late and cost two passes, so the child must
    /// come after its parent's slot and window.</para>
    ///
    /// <para>They take the tail of the hour, after the compression band
    /// (<see cref="HierarchicalRefreshTailStartMinute"/>). Any other slot past the parent costs a minute plus a
    /// <see cref="CompressionPhaseGuardMinutes"/> guard out of <see cref="HeaviestRefreshWindowMinutes"/>. A
    /// tail member's one-sided guard wraps onto the next hour's first light-band minutes, which the compression
    /// grid already excludes, so the member costs one minute taken from the light band. The wrap asks that the
    /// band's first positions hold no unbounded-cardinality member (<see cref="UnboundedLightBandOffset"/>).</para>
    ///
    /// <para>Declared after <see cref="HourlyRefreshDefinitions"/> and before <see cref="CompressionPhaseMinutes"/>,
    /// for the same static-initializer reason as <see cref="UnboundedCardinalityRefreshViews"/>.</para>
    /// </summary>
    private static readonly HashSet<string> HierarchicalHourlyRefreshViews =
        HourlyRefreshDefinitions
            .Where(definition => HourlyRefreshDefinitions.Any(parent =>
                string.Equals(parent.View, RefreshSourceRelationFor(definition.CreateSql), StringComparison.Ordinal)))
            .Select(definition => definition.View)
            .ToHashSet(StringComparer.Ordinal);

    /// <summary>
    /// Every minute of the hour a compression policy may start on: the tail of the hour, once every hourly refresh has
    /// had the clearance its own recorded ceiling asks for (#3174).
    ///
    /// <para>A minute is clear when it is at least its own band past every refresh start, measured forward round the
    /// hour: <see cref="CompressionPhaseGuardMinutes"/> for a light refresh and the whole
    /// <see cref="HeaviestRefreshWindowMinutes"/> for <see cref="HeaviestHourlyRefreshView"/>. The heaviest window is
    /// excluded whole because the guard band would admit minutes inside that long refresh, and sizing a band against a
    /// bound that is still moving is #3035's exclude-versus-guard decision.</para>
    ///
    /// <para>Policies are spread over the band instead of sharing one minute. They do not contend on locks, but
    /// <see cref="CompressAfterDays"/> is 1 day on every table and TimescaleDB epoch-aligns every chunk rung (#4211),
    /// so every newest chunk becomes eligible at the same UTC midnight and one shared minute would burst the rewrite.
    /// Clearance to the next refresh differs per minute (<see cref="CompressionMinuteClearanceMinutes"/>).</para>
    ///
    /// <para>Declared after <see cref="HourlyRefreshPhaseOrder"/> because a static field initializer runs in declaration
    /// order and this one reads that list through <see cref="RefreshPhaseMinutesFor"/>.</para>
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
    /// The hypertables whose compression runs are long enough that the minute of the band they hold matters. They are
    /// spread across the band by <see cref="s_compressionPhaseSlots"/> instead of landing on adjacent minutes, where
    /// their runs overlapped at the daily chunk close and alert reads were cancelled (#3678).
    ///
    /// <para>Longest run first: clearance falls one minute per minute across the band
    /// (<see cref="CompressionMinuteClearanceMinutes"/>), so the first entry takes the widest.
    /// <c>CompressionClearanceWatchTests</c> goes red if the list is reversed.</para>
    ///
    /// <para>Membership is a recorded measurement, since no predicate over the catalog knows which tables are big. A
    /// member that leaves the catalog is caught by <c>CompressionPhaseAssignmentTests</c> instead of thrown for, because
    /// a throwing static initializer on this type takes every retention horizon and compression statement down.</para>
    /// </summary>
    public static readonly IReadOnlyList<string> HeaviestCompressionTables = new[]
    {
        "query_store_stats",
        "query_stats",
        "query_snapshots",
    };

    /// <summary>
    /// Which slot of <see cref="CompressionPhaseMinutes"/> each hypertable's compression policy starts on, computed
    /// once. <see cref="TryCompressionPhaseMinutesFor"/> is the only reader.
    ///
    /// <para>The Nth member of <see cref="HeaviestCompressionTables"/> takes slot
    /// <c>N * Count / HeaviestCompressionTables.Count</c>. Every other hypertable fills the remaining seats in registry
    /// order, so the <see cref="CompressionPhaseMaxPerMinute"/> ceiling holds by construction. A catalog past the seats
    /// falls back to the <c>index % Count</c> modulus (#3174) instead of throwing, and TimescaleSupportTests holds that
    /// overflow red.</para>
    ///
    /// <para>Declared after <see cref="CompressionPhaseMinutes"/> and <see cref="CompressionPhaseOrder"/> because a
    /// static field initializer runs in declaration order.</para>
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
    /// The raw tier and EVERY aggregate that must already cover it, the single source of truth for which tables are
    /// coverage-gated, so the policy setup (<see cref="EnsureRetentionPoliciesAsync"/>) and the catalog sweep's drop
    /// (#1784) never judge one table by different rules.
    ///
    /// <para>Coverage is a LIST because a raw table can have several consumers (#1849): <c>query_store_stats</c> is rolled
    /// up by <see cref="QueryStoreStatsHourlyView"/> and by <see cref="QueryStoreStatsIntervalHourlyView"/>, and raw must
    /// not purge over history either is missing.</para>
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
    /// EVERY retention policy this store attaches, each naming the tier(s) that must already cover it before arming is
    /// safe (#1680). Iterated by <see cref="EnsureRetentionPoliciesAsync"/>.
    ///
    /// <para>Every entry's consumers must outlive the entry, or a consumer that expired first would hold its source's
    /// purge forever (#1877). A test walks this list for that ordering (#1905).</para>
    ///
    /// <para>MUST stay declared AFTER <see cref="RawTierCoverage"/> and <see cref="BaselineAggregates"/>: static field
    /// initializers run in textual order, so moving it above either throws <c>TypeInitializationException</c>.</para>
    ///
    /// <para>A leaf tier still has a consumer (#1757): the baseline aggregates are covered by the baseline computation,
    /// so the arming condition is "the tier holds at least <c>BaselineMath.BaselineWindowDays</c> of buckets".</para>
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
    /// The margin a continuous aggregate's <c>compress_after</c> carries ABOVE its refresh policy's <c>start_offset</c>: one raw chunk,
    /// <see cref="ChunkIntervalDays"/>.
    ///
    /// <para>A refresh that reaches into a compressed materialization chunk does not fail on 2.28.1. It decompresses every overlapping
    /// batch, rewrites the rows into the chunk's heap side and leaves the chunk PARTIAL until the next compression run (measured: a
    /// six-row backdated write staged 6,006 rows, and a forced eight-day refresh left 180,000 heap rows). Overlap would turn the newest
    /// chunk into a permanent decompress-and-recompress churn, so the two boundaries are kept APART.</para>
    ///
    /// <para>The refresh window reaches back <c>start_offset</c> and aligns DOWN to a bucket boundary, so it reaches at most
    /// <c>start_offset</c> plus one bucket, and a chunk is eligible only when its WHOLE range is older than <c>compress_after</c>. The
    /// regions are disjoint when <c>compress_after &gt;= start_offset + bucket</c>. One raw chunk (a day) on every tier gives 2 days
    /// hourly and 5 days daily, and keeps the margin in whole days like every other boundary in this store (#3581).</para>
    ///
    /// <para>Two refreshes reach past every policy window by design: the baseline backfill (<see cref="BackfillBaselineAggregatesAsync"/>)
    /// and <c>--backfill-rollups</c>. They write below the materialized floor, so they hit the partial-chunk path above at most once,
    /// for the chunk the floor sits inside.</para>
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
    /// Every continuous aggregate this product owns, with its CREATE and whether its refresh policy is hourly. The compression ensure
    /// walks it in the order that also decides each one's hour on the daily band (<see cref="AggregateCompressionBandHourFor"/>).
    ///
    /// <para>Derived from <see cref="HourlyAggregates"/>, <see cref="DailyAggregates"/> and <see cref="BaselineAggregates"/>, the same
    /// lists the ensure sweep creates from, so an aggregate registered for creation is compression-registered at once. The three
    /// interval-honest successor dailies (#3653) join unconditionally, since the legacy trio sits in
    /// <see cref="FrozenRollupAggregates"/>.</para>
    ///
    /// <para>MUST stay declared after those three lists: static field initializers run in declaration order.</para>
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
    /// Every rollup view in probe order, with the two DIFFERENT relations it is measured against. One list, so the
    /// coverage probe's column order, <see cref="RollupCoverage"/>'s constructor and
    /// <see cref="RollupCoverage.RawTableFor"/> cannot drift apart.
    ///
    /// <para><c>RawTable</c> is where a READ falls back to when the rollup cannot answer a window: always the raw
    /// hypertable. <c>Source</c> is what the rollup is BUILT FROM, so the most history it can contain: raw for the
    /// hourlies, the HOURLY VIEW for every daily (hierarchical aggregates). Conflating them was #1798: a backfill that
    /// converges a daily to raw's oldest row stops short of its hourly, so the #1680 arming gate (source-relative) stays
    /// held while the verb reports DONE.</para>
    ///
    /// <para><c>SourceTimeColumn</c> is <c>collection_time</c> on raw tables and <c>bucket</c> on rollup views.</para>
    ///
    /// <para><c>BucketWidth</c> is carried explicitly, not inferred from the source column (#1849):
    /// <see cref="QueryStoreStatsCorrectedHourlyView"/> is hierarchical but its buckets are hours, and inferring would give
    /// its backfill a 24x-too-wide bucket and an under-estimated disk preflight. Ordering still keys on the source column.</para>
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
    /// #10530: the raw-sourced members of <see cref="OffGridAggregates"/> that <c>--backfill-rollups</c> and the hole scan
    /// walk, in the shape of a <see cref="RollupViews"/> row. They are created <c>WITH NO DATA</c> with a few days of refresh
    /// window, so older raw history reaches them only through the backfill. Kept out of <see cref="RollupViews"/> (the
    /// coverage-probe set) because no reader routes on their floors.
    /// <see cref="RollupBackfill.Targets"/> appends them, and <see cref="MaterializationHoleTargets"/> reads their CREATE
    /// from <see cref="OffGridAggregates"/>.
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
    /// #4957: the rollup floor cache, ONE PER STORE for the process, keyed on the store's identity
    /// (<see cref="RollupStoreKey"/>: host, port and database), not on the <see cref="NpgsqlDataSource"/>. The service
    /// opens several data sources on one store (collector, MCP host, web host), and a cache per data source made each pay
    /// the cold <c>min(bucket)</c> sort of every rollup's oldest compressed chunk on its own.
    ///
    /// <para>Two stores differ in host, port or database, so they never share an entry, and each entry records the
    /// database's OID (<see cref="RollupChunkIdentity"/>) so a recreated database is never served its predecessor's floors.
    /// There is one small entry per store opened.</para>
    ///
    /// <para>Each cache's dictionary is a plain <see cref="Dictionary{TKey,TValue}"/> guarded by a lock:
    /// <see cref="DetectRollupCoverageAsync"/> runs on a timer AND on demand from every data source, so calls race.</para>
    /// </summary>
    private static readonly ConcurrentDictionary<string, RollupFloorCache> RollupFloorCaches = new(StringComparer.Ordinal);

    /// <summary>
    /// #4553: bounds how long a cached rollup floor is reused even when its oldest chunk's identity is unchanged. A
    /// retention DELETE inside the oldest materialization chunk can move the true floor LATER without changing the chunk's
    /// identity, and the cache has no catalog signal for that.
    ///
    /// <para>#5808: past this age the caller never waits for the re-measure. An entry with an UNCHANGED identity (oldest
    /// chunk, materialization hypertable, database) is served the cached floor and queued for the store's one background
    /// drain. The staleness bound is one hour while callers keep arriving, and after a quiet spell the first call's, since
    /// nothing refreshes a store no caller reaches. A reused floor can only be EARLIER than the true one, by what a
    /// retention delete inside the oldest chunk removed meanwhile.</para>
    ///
    /// <para>A changed OLDEST CHUNK on the same hypertable and database is also served the last floor while the drain
    /// re-measures: a compression job replaces the chunk without moving the floor, and a retention drop moves it later by
    /// one chunk. That answer is <see cref="RollupCoverage.FloorsPending"/>, so no caller caches it. A changed hypertable
    /// or database is never served the old floor.</para>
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
    /// Continuous aggregates <see cref="EnsureContinuousAggregatesAsync"/> creates that are on none of the three
    /// registry lists (no grid minute, no compression target), each paired with its policy builder (#3893). The sweep
    /// appends them last so a member built from one (the #9960 sample-count children) finds its parent. Grants come
    /// from <c>DarlingManagedRoles</c> (<c>GRANT SELECT ON ALL TABLES IN SCHEMA collect TO mcp</c> on every start, and
    /// <c>ALTER DEFAULT PRIVILEGES</c> for admin and viewer), as for every aggregate in <c>collect</c>.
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
    /// The TimescaleDB release from which a persisted <c>next_start = -infinity</c> stopped being permanent (#3591):
    /// upstream #9360, "Sanitize <c>DT_NOBEGIN</c> next_start to recover jobs stuck after primary failover", in the 2.26.4
    /// patch release (2026-04-28, not 2.27.0 as the issue first said) and every 2.27+ release.
    /// <see cref="SchedulerRecoversNegativeInfinity"/> is the predicate over it.
    /// <para>The scheduler (<c>src/bgw/job_stat.c</c>, <c>ts_bgw_job_stat_next_start</c>, 2.28.1) computes a job's next start
    /// in three arms: <c>consecutive_crashes &gt; 0</c> gets the crash backoff, otherwise a persisted <c>-infinity</c> is
    /// sanitized to now (#9360), otherwise the persisted value stands. Before the fix the sentinel was returned as is, the
    /// due-time subtraction on <c>INT64_MIN</c> wrapped, and the job was never due again (the dead state #1581 was built
    /// against). A row reaches it with <c>consecutive_crashes = 0</c> through <c>on_failure_to_start_job</c>'s
    /// <c>next_start != DT_NOBEGIN</c> restore guard or a mid-run row inherited across a failover.</para>
    /// <para>A persistent <c>-infinity</c> on a fixed store is the first arm only: a worker killed between
    /// <c>mark_start</c> and <c>mark_end</c> (SIGKILL, crash-restart, failover, not SIGTERM) leaves
    /// <c>next_start</c> and <c>last_finish</c> at <c>-infinity</c> with <c>consecutive_crashes = 1</c>. The scheduler holds
    /// it for <c>max(MIN_WAIT_AFTER_CRASH_MS, retry_period × crashes)</c>, capped at five schedule intervals and jittered
    /// ±13 %: at least five minutes, about fifteen for a policy on <see cref="PolicyJobRetryPeriod"/> (a compression
    /// policy's default is one hour, 2.28.1). The wait runs from the scheduler's last job-list reload and every
    /// <c>alter_job</c> reloads it (#8302). So on 2.26.4+ the dead-job arm's row recovers by itself, and the alert says
    /// which (<see cref="ClassifyPolicyJob(bool, string?, DateTime?, TimeSpan?, DateTime, Version?, out string)"/>).</para>
    /// <para>The version comes from <see cref="ReadTimescaleVersionAsync"/>. No other floor is declared (the target is
    /// "2.x"), and a version that cannot be read or parsed counts as old: "the scheduler will never run it again" costs
    /// nothing when wrong on a new store and everything when wrong on an old one.</para>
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
    /// How long <see cref="ReadStuckPolicyJobsAsync(NpgsqlConnection, DateTime, ILogger, CancellationToken)"/> waits before it
    /// re-reads a job whose <c>-infinity</c> arm tripped, and requires the trip to persist (#3575). A pass with nothing to
    /// confirm pays nothing.
    /// <para>Why confirm: a false page came through the arm's running guard (<c>nextStartIsNegativeInfinity &amp;&amp; !isRunning</c>)
    /// because its two inputs come from independent sources in TimescaleDB's view (2.28.1
    /// <c>pg_get_viewdef('timescaledb_information.job_stats')</c>). <c>job_status</c> is <c>Running</c> only when a LEFT JOIN to
    /// <c>pg_stat_activity</c> on <c>application_name</c> finds an active backend, while <c>next_start</c> is
    /// <c>_timescaledb_internal.bgw_job_stat.next_start</c>. The scheduler's <c>mark_start</c> commits
    /// <c>next_start = -infinity</c> before the worker is registered (start edge), and one SELECT can pair a pre-<c>mark_end</c>
    /// row with a post-exit activity view (end edge, the catalog row is read under the statement's snapshot and
    /// <c>pg_stat_activity</c> live). Either edge reads <c>-infinity</c> plus <c>Scheduled</c>, the dead-job arm. Polling
    /// <see cref="StuckPolicyJobsSql"/> on a 10-second policy showed about 3 ms of each edge in a run of about 7.5 ms. Process
    /// creation on Windows is slower than a Linux fork, so the start edge is a larger share of a run of tens of milliseconds.</para>
    /// <para>Why not a same-source running signal: the stat row's own mid-run marker (<c>last_run_status IS NULL</c> and
    /// <c>last_run_duration IS NULL</c>, since the duration is <c>CASE WHEN js.last_finish &gt; js.last_start</c> in every
    /// <c>sql/views.sql</c> from 2.14 through 2.28.1) is identical for a run whose worker died before <c>mark_end</c>, the state
    /// this arm exists to catch (reproduced by SIGKILLing a worker, the row stayed that way for the whole five-minute backoff).
    /// A re-read after a delay assumes nothing: an edge lasts milliseconds, a dead row is still dead seconds later.</para>
    /// <para>Why five seconds: it outlasts the edges (about 3 ms on Linux, tens of ms on Windows) and a short run (tens of
    /// milliseconds for an hourly no-op compression). It is 1/720 of the hourly cadence and far below the shortest persistent
    /// <c>-infinity</c>, TimescaleDB's crash backoff of at least five minutes (<c>MIN_WAIT_AFTER_CRASH_MS</c>), so a real crash
    /// cannot slip between the two reads. The wait is awaited on the serial sweep loop (#2327), so it is bounded and cancellable.</para>
    /// </summary>
    public static readonly TimeSpan StuckPolicyJobConfirmDelay = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The margin a daily rollup's staleness threshold keeps below its <c>start_offset</c> (#8302): the threshold is
    /// <c>start_offset - 12 hours</c> on the age of the newest materialized bucket's end against the clock, judged only while
    /// the rollup's source has a newer bucket (<see cref="DailyRollupStaleAfterSpanFor"/>, <see cref="IsDailyRollupStale"/>).
    /// <para>A daily policy refreshes whole buckets in <c>[now - start_offset, now - 1 day]</c> once a day, finish-to-start. A
    /// healthy daily's end-age peaks at about <c>end_offset + one bucket + one schedule interval</c> (three days when the run
    /// falls just before 00:00 UTC, plus the run's length), and a daily-parented daily peaks a day later (#6070). At a lag of
    /// <c>start_offset</c> the next bucket has fallen out of the window, so a threshold at the window reports a day already
    /// lost. Half a day under it warns before the loss, with about twelve hours of margin on each side.</para>
    /// <para>A source that stops producing rows (Query Store collection off, every server offline) leaves the daily nothing to
    /// materialize, and its newest bucket ages with the clock while nothing is wrong. A daily at or past its source's newest
    /// bucket is never stale, and the age decides only once the source holds something newer.</para>
    /// </summary>
    public static readonly TimeSpan DailyRollupStaleMarginSpan = TimeSpan.FromHours(12);

    /// <summary>
    /// The #2136 job-cadence catalog read, public like <see cref="RetentionHoldReadSql"/> because a projection decides what an
    /// alert says. <see cref="StoreJobCadenceReading.JobName"/> is built <c>proc_name</c> first, which lets
    /// <see cref="ScheduleIntervalDoublesAsEndOffset"/> decide whether widening the interval would move an <c>end_offset</c>.
    /// Reversing the concatenation would silently restore the wrong remedy text.
    /// <para>It uses <c>job_stats</c> as the #1778 path does (maintained unconditionally, while the per-execution history table
    /// is empty unless job-execution logging is on). Only a successful last run judges: a failed run's duration is not a cadence
    /// signal, and job failures are their own condition (<c>total_failures</c> rides the V56 telemetry).</para>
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
/// A COMPRESSION-policy job that <see cref="TimescaleSupport.ReadStuckPolicyJobsAsync"/> flagged as stuck (#1581):
/// its <c>job_id</c>, the hypertable (null on an odd catalog), and the reason the predicate produced.
///
/// <para><see cref="SchedulerRetries"/> (#3591) is <c>true</c> for a <c>-infinity</c> row on a TimescaleDB at or
/// past <see cref="TimescaleSupport.TimescaleNextStartSanitizedFrom"/>: a crashed run in the scheduler's crash
/// backoff, which the scheduler re-runs itself. The evaluator must not re-arm it. <c>alter_job(next_start =&gt;
/// now())</c> does not shorten the backoff, it resets it for every crash row, and it overwrites
/// <c>-infinity</c> so the next read reports "Recovered" before the job has run. <c>false</c> keeps #1581's
/// re-arm-once semantics.</para>
///
/// <para><see cref="Family"/> and <see cref="Scheduled"/> (#3816) are defaulted so older constructions keep their
/// meaning. Family is what the evaluator bands on. Scheduled is <c>true</c> by construction, since
/// <see cref="TimescaleSupport.ClassifyStuckPolicyJobs"/> drops a held row first, and is the second of two gates
/// that keep <c>alter_job</c> off a held retention policy (see <see cref="TimescaleSupport.IsPolicyJobHeld"/>).</para>
///
/// <para><see cref="Arm"/> (#3816) carries which arm fired so the per-pass summary does not parse the reason
/// prose. It defaults to <see cref="StuckPolicyJobArm.None"/>, which the census counts as neither dead nor
/// hung.</para>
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
/// One row of <see cref="TimescaleSupport.StuckPolicyJobsSql"/> as the census and the failure arm consume it
/// (#3816): every job returned, flagged or not.
/// <list type="bullet">
/// <item>The per-pass summary (#3756): jobs read per family and how many were held, so a tick is verifiable.</item>
/// <item>The <c>total_failures</c> arm: a job that fails repeatedly without going <c>-infinity</c> is invisible
/// to both stuck arms, to #2136's cadence read (<c>last_run_status = 'Success'</c> only) and to #2813's hold
/// check (paused policies only). Its counters are recorded hourly by
/// <see cref="StoreSelfMetrics.BackgroundJobInsertSql"/>.</item>
/// </list>
/// <see cref="RelationName"/> is <c>j.hypertable_name</c>, which for a continuous aggregate's policy is the user
/// view's name, not the materialization's.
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
/// ceiling constant, held for the lifetime of the caller's instance.
///
/// <para>An instance rather than static state. It must live as long as the process so a drifted ceiling does not
/// report on every hourly sweep, and tests need their own instance because a shared static latch makes a
/// sequence of readings order-dependent.</para>
///
/// <para>The first falsifying reading for a constant reports, then only a reading strictly greater than the
/// largest already reported. The mark is never lowered, since it records what was already reported, not current
/// load.</para>
///
/// <para>Keyed on the constant's name (<see cref="TimescaleSupport.HeaviestRefreshCeilingConstantName"/> and
/// <see cref="TimescaleSupport.OtherRefreshCeilingConstantName"/>), not the view: the light ceiling is one
/// constant covering twelve views, so a per-view key would loosen the limit twelvefold.</para>
///
/// <para>Locked because the worker runs several sweeps and nothing guarantees single-threaded calls.</para>
/// </summary>
public sealed class RefreshCeilingStalenessWatch
{
    private readonly Dictionary<string, double> _reportedHighWaterMark = new(StringComparer.Ordinal);

    /// <summary>
    /// Whether <paramref name="observedSeconds"/> should be reported for <paramref name="constantName"/>: true for
    /// the first falsifying reading and thereafter only for one larger than the largest already reported. Records
    /// the mark when it answers true.
    ///
    /// <para>A non-finite reading is refused and not recorded. The comparison is
    /// <c>observedSeconds &lt;= mark</c> and every comparison against NaN is false, so a NaN would answer true,
    /// become the mark, and answer true for every later reading, disabling the rate limit for the process. The
    /// guard is here and not in <see cref="TimescaleSupport.ClassifyRefreshCeilingFreshness"/>, where the
    /// comparison already handles a non-finite value.</para>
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
/// One retention policy's armed state and the consequence of it being held (#2813), from
/// <see cref="TimescaleSupport.ReadRetentionHoldReadingsAsync"/>.
///
/// <para><see cref="Armed"/> is <c>timescaledb_information.jobs.scheduled</c> for a non-raw policy: false means
/// the #1680/#1877 coverage gate holds it. For the three raw relations (#4299,
/// <see cref="TimescaleSupport.RawRelations"/>) <c>scheduled</c> is permanently false, so Armed reads
/// <c>config-&gt;&gt;'darling_armed'</c>, the verdict <see cref="TimescaleSupport.RawArmedReadExpression"/>
/// computes, in the per-row branch of <see cref="TimescaleSupport.ReadRetentionHoldReadingsAsync"/>.</para>
///
/// <para><see cref="SpanSeconds"/> is now minus the oldest chunk's start (null with no chunks) and
/// <see cref="HorizonSeconds"/> is the policy's <c>drop_after</c>, so <see cref="OverHorizonRatio"/> is how many
/// times its intended depth the tier holds. It is not a hold duration, since nothing records when a policy was
/// paused.</para>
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
/// One hypertable's compression-policy activity (#1778): whether a run is in progress, when it started, how
/// long the last completed run took, and how many chunks are past the eligibility delay but uncompressed.
///
/// <para><see cref="CompressAfter"/> is the delay the count was taken against, read from the job's config
/// (#3581). Null for a policy with no <c>compress_after</c>, and the log line then falls back to
/// <see cref="TimescaleSupport.CompressAfterDays"/>. Optional and last so existing callers compile.</para>
///
/// <para><see cref="NextStartSentinel"/> is <c>infinity</c> or <c>-infinity</c> when the job's <c>next_start</c>
/// holds that value, which <see cref="NextStartUtc"/> reads as null, and null for a finite one (#9428).
/// <c>infinity</c> is a parked job and <c>-infinity</c> a crash backoff.</para>
///
/// <para><see cref="JobOnFixedSchedule"/> is the job's <c>fixed_schedule</c> (#10264), or null when the job
/// catalog has no such column (the #3112 store) or the reading did not carry it. Optional and last.</para>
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
    /// The minute of the hour <see cref="TimescaleSupport.CompressionPhaseMinutes"/> assigns this hypertable's
    /// compression policy, or null when this product does not own it (a bring-your-own table or a fixture). Null
    /// keeps every clearance figure silent for a foreign hypertable.
    ///
    /// <para>Null for the continuous aggregates' compression jobs too (#3581). They run once a day on
    /// <see cref="TimescaleSupport.AggregateCompressionBandMinute"/>, not this hourly grid, and the clearance text
    /// explains a run by a raw chunk's close (#4211), which does not describe an aggregate's run. The #1778 backlog
    /// count still covers them.</para>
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
    /// The minute the clearance is measured from: the observed start when there is one, otherwise the assigned
    /// minute.
    ///
    /// <para>Observed first (#3112). On a job catalog too old to expose <c>fixed_schedule</c>/<c>initial_start</c>,
    /// the degraded path of <see cref="TimescaleSupport.ConvergeCompressionScheduleAsync"/>, scheduling is
    /// finish-to-start and drifts through the hour, so the intended clearance is a fiction and reading it would
    /// report the grid working where it was never applied.</para>
    ///
    /// <para>The exception is a one-off late run on a fixed-schedule job (#10264). When the last run started off
    /// the assigned minute, <see cref="JobOnFixedSchedule"/> is true, and the next start is back on the assigned
    /// minute (<see cref="NextStartOnAssignedMinute"/>), the observed minute is a catch-up after the store
    /// restarted, so the clearance is judged on the assigned minute. Otherwise a catch-up at :00 reads as zero
    /// clearance and raises the "grid never applied" warning. The run still counts in the drift line, which uses
    /// <see cref="OffAssignedPhase"/> and is Information.</para>
    ///
    /// <para>The fixed schedule is the discriminant, not the next start's minute alone (#3112). Without
    /// <c>fixed_schedule</c>, <c>next_start</c> is the last finish plus <c>schedule_interval</c>, so a drifted run
    /// that started four minutes early and ran four minutes finishes on the assigned minute, and the minute test
    /// would suppress the warning where it is true. A false or null <see cref="JobOnFixedSchedule"/>, or a null
    /// next start, keeps observed-first.</para>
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
/// One tier ladder's measured history: how far back the hourly rollup and the daily rollup have materialized,
/// and how far back the raw table still holds rows (#1759).
/// <see cref="RetentionTierRouter.Resolve(DateTime, DateTime, bool, bool, TierCoverage)"/> routes on it.
///
/// <para>A null field means "no positive evidence": an empty view, a missing view and a failed probe behave
/// alike. The router moves a window down a tier only on a measurement that the lower tier reaches further back,
/// so unknown coverage leaves the age and availability ladder in charge.</para>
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
/// How far back every rollup in a store has materialized, and how far back each rolled raw table reaches
/// (<see cref="TimescaleSupport.DetectRollupCoverageAsync"/>), the #1759 companion to
/// <see cref="RollupAvailability"/>'s "does it exist".
///
/// <para>A separate type because availability is compared (<c>rollups == RollupAvailability.None</c>) and cached
/// permanently, while coverage moves (backwards on a backfill, forwards on a retention drop) and is re-probed on
/// a cadence. A mutable dictionary in a record struct would break that equality.</para>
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
    /// #4605: <paramref name="caggView"/>'s measured materialization ceiling, the instant at or above which the
    /// rollup holds nothing (<see cref="RollupMaterializationWatermark.GetAsync"/>'s engine watermark or its
    /// <c>max(bucket) + bucketWidth</c> fallback), or null when unknown. A hybrid raw/rollup route (#4605 part 2)
    /// reads the rollup only below this instant and raw at or above it.
    ///
    /// <para>Contiguity below the ceiling is not guaranteed. A ceiling says how far materialization has reached,
    /// not that every bucket beneath it is filled: an outage or a seam below a successor's floor can leave a hole
    /// (<see cref="TimescaleSupport.MaterializationHoleTargets"/>, #4301). The repair pass
    /// (<see cref="TimescaleSupport.RepairMaterializationHolesAsync"/>,
    /// <see cref="TimescaleSupport.RepairMaterializationSeamsAsync"/>) works to hold contiguity from the floor
    /// upward. A caller that needs a hole-free span checked calls
    /// <see cref="TimescaleSupport.HoleFreeThroughAsync"/> for that range, since answering it per read would be
    /// the scan <see cref="TimescaleSupport.DetectRollupCoverageAsync"/> exists to avoid.</para>
    /// </summary>
    public DateTime? CeilingOf(string caggView) =>
        _ceilingsByView.TryGetValue(caggView, out var ceiling) ? ceiling : null;

    /// <summary>
    /// #10239: the newest bucket each legacy daily of <see cref="TimescaleSupport.SupersededDailyRollups"/> holds a
    /// row for, measured in the coverage probe
    /// (<see cref="TimescaleSupport.DetectRollupCoverageAsync(NpgsqlDataSource, RollupAvailability, CancellationToken)"/>)
    /// and cached with the floors. A legacy daily stopped taking new days at the #3653 freeze, so it does not move
    /// once measured. An unmeasured view is absent and <see cref="LastBucketOf"/> answers null (the legacy end is
    /// unknown). <see cref="DailyStitchBoundary"/> reads it.
    /// </summary>
    public IReadOnlyDictionary<string, DateTime> LastBuckets { get; init; } = new Dictionary<string, DateTime>(StringComparer.Ordinal);

    /// <summary>#10239: <paramref name="caggView"/>'s newest bucket that holds a row (see <see cref="LastBuckets"/>), or null when unknown.</summary>
    public DateTime? LastBucketOf(string caggView) =>
        LastBuckets.TryGetValue(caggView, out var last) ? last : null;

    /// <summary>
    /// #10239: the daily stitch boundary, <c>F_d = max(D, min(E, D + 1 day, L + 1 day))</c>, where <c>D</c> is the
    /// successor daily's floor, <c>E = ceilDay(successor hourly floor)</c> and <c>L</c> is the legacy daily's newest
    /// day (<paramref name="legacyLastBucket"/>, unknown reads as <c>D</c>). One function behind
    /// <see cref="StitchedRelationSql"/> and <see cref="StitchFloor"/> so they cannot disagree.
    ///
    /// <para>Days below <c>F_d</c> read from the legacy daily and days at or after it from the successor daily. The
    /// legacy supplies the days below <c>D</c> and at most day <c>D</c>, the successor's first day, which is partial
    /// when the successor hourly's first bucket sat mid-day. It never supplies a day after <c>D</c>. <c>E</c> is the
    /// only input that moves, as the successor hourly's retention drops its oldest buckets, and the cap at
    /// <c>D + 1 day</c> holds a rolled store there at every roll depth instead of following <c>E</c> into days the
    /// frozen legacy lacks. A legacy that ends before <c>D</c> (<c>L &lt; D</c>) gives <c>D</c>, so the successor
    /// daily's first day does not come back empty.</para>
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
    /// #5808: true when a present rollup has no floor measured against its current identity, so the background
    /// drain is still measuring it. Such a view answers a null floor from <see cref="FloorOf"/> (routing to raw
    /// when raw reaches further back), or, when its oldest chunk changed and the catalog gave no new floor, its
    /// last floor, which a retention drop may have moved later by one chunk. A caller that caches this answer
    /// (<c>ComposeStoreAvailability</c>, the Viewer's <c>GetRollupAvailabilityAsync</c>) must not cache a pending
    /// one, so it re-probes (a catalog read) until the drain lands the floor.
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
    /// The hourly-tier relation for a read whose window starts at <paramref name="windowStartUtc"/> (#3653, Q12):
    /// <paramref name="legacyHourly"/>'s interval-honest successor when it exists on this store and reaches at
    /// least as far back as the legacy (<see cref="TimescaleSupport.PrefersSuccessor"/> over the two floors),
    /// otherwise the legacy. A never-superseded hourly (the Query Store family) answers the name it was handed.
    ///
    /// <para>Called after the tier is resolved, never instead of it. The router decides whether the hourly tier can
    /// answer a window from <see cref="For"/> over the legacy pair, which stitches the legacy and successor floors
    /// (#3653 LC) and takes the deeper, so it is right on a pre-freeze store and on a fresh or post-trim one.
    /// Routing on the successor's floor alone would fall to raw where the legacy still holds the answer.</para>
    ///
    /// <para>Absence beats coverage. A store from a service that predates the successors
    /// (<see cref="RollupAvailability.WithoutIntervalHourlies"/>) has a null successor floor and no successor
    /// relation, so the supply rule alone would name a relation that is not there. Availability is consulted
    /// first, including from <see cref="Unknown"/>, which carries <see cref="RollupAvailability.None"/> and
    /// answers the legacy.</para>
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
    /// #10226: the relation a reader of <paramref name="intervalHourly"/>
    /// (<see cref="TimescaleSupport.QueryStatsIntervalHourlyView"/> or
    /// <see cref="TimescaleSupport.ProcedureStatsIntervalHourlyView"/>) names for a window starting at
    /// <paramref name="windowStartUtc"/>: the io hourly sibling (<see cref="TimescaleSupport.IoSupersededHourlyRollups"/>,
    /// same columns and rows plus the I/O sums) when this store has it, it has materialized, and it reaches at least
    /// as far back as the interval view (<see cref="TimescaleSupport.PrefersSuccessor"/> over the two floors),
    /// otherwise <paramref name="intervalHourly"/>.
    ///
    /// <para>The caller has already decided the interval view serves the window (<see cref="StitchedRelationSql"/>
    /// answered exactly that relation), so only the name changes. The ceiling and the hole scan belong to the
    /// relation named (<see cref="CeilingOf"/>, <see cref="TimescaleSupport.RollupCoverageProbeTargets"/>). An io
    /// view that is absent, empty or starts later than the interval view is never named.</para>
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
    /// #10226: the relation a reader of <paramref name="intervalDaily"/>
    /// (<see cref="TimescaleSupport.QueryStatsIntervalDailyView"/> or
    /// <see cref="TimescaleSupport.ProcedureStatsIntervalDailyView"/>) names for a window starting at
    /// <paramref name="windowStartUtc"/>: the io daily (<see cref="TimescaleSupport.IoSupersededDailyRollups"/>, same
    /// columns and rows plus the I/O sums) when this store has it, it has materialized, it reaches at least as far
    /// back as the interval daily (<see cref="TimescaleSupport.PrefersSuccessor"/>) and its ceiling is not in an
    /// earlier day than the interval daily's, otherwise <paramref name="intervalDaily"/>. Any other name is answered
    /// unchanged. Only the name changes.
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
    /// #10226: the name a reader of <paramref name="legacyDaily"/> (<see cref="TimescaleSupport.QueryStatsDailyView"/>
    /// or <see cref="TimescaleSupport.ProcedureStatsDailyView"/>) hands to <see cref="StitchedRelationSql"/> for a
    /// daily window starting at <paramref name="windowStartUtc"/>: the io daily when the interval daily alone serves
    /// the window and <see cref="IoDailyFor"/> prefers it, otherwise <paramref name="legacyDaily"/>. The io daily has
    /// no successor and no stitch, so the builder names it alone. A window the stitch splits keeps the stitch and the
    /// interval daily.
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
    /// #10226: the name a reader of <paramref name="legacyHourly"/> (<see cref="TimescaleSupport.QueryStatsHourlyView"/>
    /// or <see cref="TimescaleSupport.ProcedureStatsHourlyView"/>) hands to the members that route by name
    /// (<see cref="StitchedRelationSql"/>, <see cref="HourlyEndCeiling"/>, <see cref="GetHourlyFirstBucketAsync"/>,
    /// <see cref="FloorOf"/>, <see cref="CeilingOf"/>) for a window starting at <paramref name="windowStartUtc"/>. It
    /// is the io hourly when the interval hourly alone serves the window and <see cref="IoHourlyFor"/> prefers it,
    /// otherwise <paramref name="legacyHourly"/>.
    ///
    /// <para>The io hourly has no successor and no stitch, so each member answers its own floor, ceiling and first
    /// bucket. A window the stitch splits keeps the stitch and the interval hourly, since a stitch moves only when
    /// the legacy hourly is retired.</para>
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
    /// #10226: where a read of the io rollup <paramref name="ioView"/> for a window starting at
    /// <paramref name="windowStartUtc"/> splits between its frozen interval rollup (below) and itself (from the
    /// boundary up), or null when the io rollup alone serves the window or no split can be read. The interval
    /// rollups are frozen behind the io rollups, which start later on an upgraded store (the io hourly at raw's
    /// floor, the io daily at its first refresh), so a window before the io floor reads the frozen rollup for the
    /// rows below it. Both share the bucket grid, so the split partitions every row once.
    ///
    /// The hourly boundary is the io hourly's floor. The daily boundary is <see cref="DailyStitchBoundary"/> over the
    /// io daily's floor, its io hourly's floor and the frozen interval daily's newest day, so a partial first day
    /// stays on the frozen side. Null when either relation is absent or has no measured floor, or the boundary is
    /// at or before the window start.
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
    /// The hourly tier's per-server coverage probe when the read is stitched: the first bucket the ranked read's
    /// window holds for this server. A stitched <c>UNION ALL</c> cannot give an ordered first row
    /// (<c>ORDER BY ... LIMIT 1</c> over it sorts every row the server has), so the probe splits at the stitch floor
    /// F, the same F as <see cref="StitchedRelationSql"/> (<see cref="StitchFloor"/> agrees with it exactly). The
    /// first bucket is <c>least()</c> of the legacy's first bucket below F and the successor's from F, and
    /// <c>least()</c> ignores a null half. $1 server_id, $2/$3 window (naive UTC), $4 F (naive UTC). Null when the
    /// server has no bucket in the window. <c>$LEGACY$</c> and <c>$SUCCESSOR$</c> are relation names.
    /// #5329: the Viewer's grids and the MCP tools share this one copy (the start edge is per server on both). The
    /// window end is exclusive (<c>bucket &lt; $3</c>), as the grids' is, so a server whose only bucket begins at
    /// the end has no start.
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

    /// <summary>Runs the coverage probe for <paramref name="legacy"/>'s hourly tier: two ordered first-row probes
    /// split at the stitch floor when stitched (<see cref="HourlyFirstBucketSql"/>), one probe when a single
    /// relation serves the window (<see cref="HourlyFirstBucketSingleRelationSql"/>). Per server, so a window that
    /// starts before the server was added gets that server's first bucket, not the store-wide floor. Null when the
    /// server has none. Shared by the MCP reads and the Viewer's grids (#5329). <paramref name="alone"/> probes
    /// <paramref name="legacy"/> by itself with no stitch, for a read that names it alone (the MCP io route,
    /// #10226).</summary>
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
    /// The tier ladder for one rollup pair: both floors plus the raw table underneath them, ready for
    /// <see cref="RetentionTierRouter.Resolve(DateTime, DateTime, bool, bool, TierCoverage)"/>. A pair with no
    /// daily view (or an unrecognized hourly view) answers with nulls, which the router treats as "no evidence".
    ///
    /// <para>#3653 LC: a fresh store has a null legacy floor (legacy starts <c>WITH NO DATA</c>) and a store 90+ days
    /// post-freeze has had its legacy trimmed to empty. Routing on the legacy floor alone would send every window
    /// older than 4 days to raw, so each tier's floor is the deeper (earlier) of the non-null legacy and successor
    /// floors. <see cref="HourlyRelationFor"/> makes the relation choice separately, after the tier is resolved.</para>
    ///
    /// <para>#11787: the io hourly and io daily (<see cref="TimescaleSupport.IoSupersededHourlyRollups"/>,
    /// <see cref="TimescaleSupport.IoSupersededDailyRollups"/>) are a third leg, counted only for a relation the store has
    /// (<see cref="RollupAvailability.Has"/>). The legacy and interval rollups are frozen, so a store whose history
    /// starts after the freeze has both floors null while the io rollups hold the data.</para>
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
    /// A FROM-clause item that reads a frozen legacy rollup and its interval successor as one relation, split at the
    /// successor's first bucket (#3653 A6), so a caller never chooses between the legacy alone and the successor alone.
    ///
    /// <para>Three shapes. <c>collect.&lt;legacy&gt; AS alias</c> when there is no successor.
    /// <c>collect.&lt;successor&gt; AS alias</c> when there is no legacy, the legacy or successor is empty (the "empty never
    /// wins" guard of <see cref="PrefersSuccessor"/>), or the successor's floor already reaches
    /// <paramref name="windowStartUtc"/>. Otherwise a <c>UNION ALL</c> split at the boundary, aliased once at the end
    /// (PostgreSQL 14/15 require the FROM-subquery alias).</para>
    ///
    /// <para>Hourly boundary: the successor's materialized floor F. Both sides share the <c>time_bucket</c> grid, so
    /// <c>bucket &lt; F</c> / <c>bucket &gt;= F</c> partitions every row once, and a slightly stale cached F is still safe.</para>
    ///
    /// <para>Daily boundary: <see cref="DailyStitchBoundary"/>, <c>F_d = max(D, min(E, D + 1 day, L + 1 day))</c> with
    /// <c>D</c> the successor daily's floor, <c>E = ceilDay(FloorOf(successorHourly))</c> and <c>L</c> the legacy daily's newest
    /// day (<see cref="LastBucketOf"/>). Ceiling keeps the successor hourly's partial first day on the legacy side. The
    /// boundary never passes <c>D + 1 day</c>: retention drops the successor hourly's oldest buckets and E moves with
    /// them, which would read days from the side that lacks them (#10239). Without a successor daily, or with an
    /// unmaterialized successor hourly, the read is legacy-only.</para>
    ///
    /// <para>The boundary is a literal, not a view or scalar subquery. A view breaks the by-name lookups
    /// <see cref="DailySummarySql"/> and the backfill depend on, and a <c>min(bucket)</c> on a view answers the legacy
    /// floor. A subquery boundary allows only run-time chunk exclusion, while a literal lets the planner prune chunks first.</para>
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
    /// #10226: the io rollup that carries a legacy rollup's stitch past <paramref name="successor"/>, plus the bucket it
    /// starts at (<see cref="IoStitchBoundary"/>): the io hourly above an interval hourly, the io daily above an interval
    /// daily. The interval rollups are frozen behind the io rollups, so a window below the interval floor reads the legacy
    /// rollup below <paramref name="legacyBoundary"/>, the interval rollup up to the io boundary and the io rollup from it.
    /// Null when <paramref name="successor"/> has no io rollup, the io rollup does not start after
    /// <paramref name="legacyBoundary"/>, its ceiling is in an earlier hour (or day) than the interval rollup's
    /// (<see cref="IoStitchServes"/>), or it is not measured where the interval rollup is (<see cref="IoServedHourlyFor"/>).
    /// When the io rollup reaches back as far as the interval rollup, the boundary is the interval hourly's ceiling hour (the
    /// day holding it for the daily tier, which also needs the io hourly to reach the interval hourly's floor). Otherwise it is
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
/// How far a <c>materialized_only</c> continuous aggregate has materialized (#4227), for a caller that supplements it
/// with raw for the unmaterialized tail. <see cref="RollupCoverage"/> does not answer this, since a floor says nothing about
/// the newest bucket. It is read fresh because the watermark moves every refresh while coverage is cached for minutes.
///
/// <para><c>_timescaledb_functions.cagg_watermark</c> is the engine's own answer and needs no grant beyond the
/// <c>viewer</c> role's <c>SELECT ON ALL TABLES IN SCHEMA collect</c> (EXECUTE on the function and SELECT on
/// <c>_timescaledb_catalog.continuous_agg</c> are PUBLIC by default). A read that throws (an older TimescaleDB with a
/// different catalog shape) falls back to <c>max(bucket)</c> off the view plus one bucket width. That is never later than
/// the true watermark, so raw read from there never treats unmaterialized data as covered. It may re-read a bucket the
/// aggregate already has, which is harmless for a boolean "any executions" check.</para>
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
