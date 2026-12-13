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
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The staged, disk-preflighted backfill of the query-acceleration rollups (#1759 Phase 2) — the capacity
/// operation that turns Phase 1's correct-but-slow raw fallback back into an accelerated read, and lets the
/// #1680 arming gate release the held raw purges by itself.
///
/// <para><b>Why this is an operator verb and not a startup step.</b> The arming gate is all-or-nothing: a rollup
/// either covers raw or it does not, so a store that has been collecting for a year has to materialize the WHOLE
/// history before the first purge arms and reclaims anything. Peak disk therefore comes BEFORE any relief. Doing
/// that automatically at service start, on the exact stores worst affected — one of which was already down to
/// roughly 150 GB free — is a plausible disk-exhaustion event. So: explicit invocation, a preflight that refuses
/// with numbers rather than filling the volume, and progress an operator can watch.</para>
///
/// <para><b>Slicing is supervision, not re-implementation.</b> A manual <c>refresh_continuous_aggregate</c>
/// already batches internally (2.28.1 defaults: 10 buckets per batch, each committing via
/// <c>SPI_commit_and_chain</c>), so the memory and lock-duration arguments for hand-rolled slicing are already
/// handled upstream. The outer slices here exist for three things the engine's batching does not give: progress
/// an operator can see on a multi-hour run, a resume point, and a lock window bounded to ONE source chunk (the
/// concurrent-compression deadlock watch from #1778). A batch cap hit is LOG-only and silent to the client, so
/// a returned success proves nothing — convergence is judged from data, once, at the end.</para>
///
/// <para><b>Slices run NEWEST-FIRST, and that direction is a data-safety property.</b> See
/// <see cref="Slices"/>: <c>min(bucket)</c> is the resume point, the completion verdict, AND what the #1680
/// arming gate reads before it lets a raw purge drop chunks. Oldest-first drove that one number to its final
/// value on the first slice, so an interrupted run left holes that were invisible to all three — the next run
/// reported DONE and the gate armed over a window raw held the only copy of. Descending makes
/// <c>floor &lt;= source_oldest</c> imply completeness by construction.</para>
///
/// <para><b>Convergence is SOURCE-relative, not raw-relative (#1798).</b> Each rollup is backfilled down to
/// the oldest row its own SOURCE holds — raw for the hourlies, the HOURLY VIEW for every daily, since all four
/// dailies are hierarchical. Converging the dailies to raw instead looked equivalent and is not: the #1680
/// gate for an hourly-tier policy asks whether the daily covers what the HOURLY holds, and on a store whose
/// raw purges are already armed the hourlies hold weeks while raw holds days. A daily converged "to raw" stops
/// short, the gate correctly refuses, and the verb reported DONE over it. Worse, a hierarchical daily added
/// after its hourly on such a store enters a hold nothing can clear, because the pre-raw region exists only in
/// the hourly and a verb aiming at raw never targets it. Aiming at the source makes the DONE contract's
/// promise of zero held policies true on every store shape rather than only on the held-purge one.</para>
/// </summary>
public static class RollupBackfill
{
    /// <summary>How much history one refresh call covers. Deliberately <see cref="TimescaleSupport.ChunkIntervalDays"/>
    /// wide — the ladder's CEILING since #4211, not every source table's actual chunk width: on a table
    /// <see cref="RawChunkIntervalPlanner"/> has narrowed, one slice now spans at most a few of that table's
    /// chunks rather than exactly one, but it is still bounded to at most a day, which is what keeps the lock
    /// window short enough not to sit across a compression job (#1778). Slices are midnight-aligned, so they
    /// always land on bucket boundaries for both the hourly and daily grains — an unaligned window would be
    /// silently widened to bucket boundaries by TimescaleDB anyway, making progress arithmetic lie.</summary>
    public static readonly TimeSpan SliceWidth = TimeSpan.FromDays(TimescaleSupport.ChunkIntervalDays);

    /// <summary>Measured compression throughput on the field host class this verb exists for (~16 MB/s). Used
    /// ONLY to turn an estimate into a duration an operator can plan around — it is a budgeting figure, never a
    /// gate.</summary>
    public const double FieldThroughputBytesPerSecond = 16.0 * 1024 * 1024;

    /// <summary>Estimates are estimates: require this much more free space than the estimate says is needed, so
    /// a rollup that materializes denser than its sample does not run the volume to zero mid-pass.</summary>
    public const double SafetyFactor = 1.25;

    /// <summary>Free space never to consume, on top of the estimate. PostgreSQL needs room for WAL, temp files
    /// and the compression of what is being written; a volume driven to zero takes the store down, which is a
    /// far worse outcome than a refused backfill.</summary>
    public const long ReserveBytes = 10L * 1024 * 1024 * 1024;

    /// <summary>
    /// The rollups to backfill, in DEPENDENCY ORDER: every hourly rollup first, then the dailies that are
    /// sourced FROM those hourlies.
    ///
    /// <para>The order is load-bearing, not cosmetic. A daily continuous aggregate reads its hourly one, so
    /// refreshing a daily over a range whose hourly has not been materialized reads an empty source and
    /// materializes nothing — while REPORTING success, and while CONSUMING the invalidation records that
    /// covered the range. A later correct-order pass then no-ops over the hole. Inverting this list does not
    /// merely reorder work; it can leave permanent under-coverage that looks like completion.</para>
    ///
    /// <para>DERIVED from <see cref="TimescaleSupport.RollupViews"/> rather than restated. That list already
    /// carries every rollup's raw table, source relation, source time column and bucket width; a second
    /// hand-kept copy here is a drift surface, and #1798 is what drift between two notions of "covered"
    /// costs.</para>
    ///
    /// <para><b>Hierarchy and grain are two facts, not one (#1849).</b> They used to be derived from the same
    /// test — a rollup whose source is keyed on <c>bucket</c> reads another rollup, and every such rollup was
    /// a daily — so one boolean served as both the ordering key and the bucket width.
    /// <c>query_store_stats_corrected_hourly</c> is the counter-example: hierarchical, but bucketed in HOURS.
    /// The width is read from the source list.</para>
    ///
    /// <para><b>Ordering is by DEPTH from raw, not by the hierarchical flag (#1869).</b> The flag sorts a chain
    /// only two levels tall. <c>query_store_stats_daygrain_daily</c> reads
    /// <c>query_store_stats_interval_daily</c>, which itself reads a rollup — the first three-level chain here
    /// — and both are "hierarchical", so the boolean cannot separate them. It happened to work while
    /// <see cref="TimescaleSupport.RollupViews"/> declared them in the right order and LINQ's sort is stable,
    /// which is a silent dependency on the ORDER OF A LIST for a property the type comments call a correctness
    /// invariant. Depth reads the edge itself, so a future rollup declared anywhere still lands after its
    /// source.</para>
    /// </summary>
    public static readonly RollupBackfillTarget[] Targets =
        TimescaleSupport.RollupViews
            /* #3653 LC: the six frozen legacy rollups stay in RollupViews (the coverage probe and the stitch
               still need their floors) but leave the backfill plan — nothing ever advances their watermark
               again, so there is nothing left to converge toward. Excluded HERE rather than left for
               MaterializationHoleTargets to discover: that list derives its own CreateSql via
               HourlyAggregates.Concat(DailyAggregates).Single(...), which no longer has an entry for any of
               the six and would throw the moment anything read it. */
            .Where(r => !TimescaleSupport.IsFrozenRollupAggregate(r.View))
            /* #10530: the raw-sourced off-grid rollups, which are not in the coverage-probe set RollupViews. */
            .Concat(TimescaleSupport.OffGridBackfillRollups)
            .Select(r => new RollupBackfillTarget(
                r.View,
                r.RawTable,
                r.Source,
                r.SourceTimeColumn,
                IsHierarchical: string.Equals(r.SourceTimeColumn, "bucket", StringComparison.Ordinal),
                BucketWidth: r.BucketWidth))
            .OrderBy(SourceDepth)
            .ToArray();

    /// <summary>
    /// The rollups the operator verbs (the Query Store slice repair and <c>--backfill-rollups</c>) refresh on a store whose legacy Query
    /// Store hourly freeze reads <paramref name="freeze"/> (#10227): <see cref="Targets"/> without the legacy hourly when it is
    /// <see cref="LegacyQueryStoreFreeze.Frozen"/>, since refreshing a frozen rollup is what its freeze stops. Every other verdict keeps
    /// it: an operator verb is explicit, and <see cref="LegacyQueryStoreFreeze.Unknown"/> may be a read that failed.
    /// </summary>
    public static IReadOnlyList<RollupBackfillTarget> TargetsFor(LegacyQueryStoreFreeze freeze)
        => freeze == LegacyQueryStoreFreeze.Frozen
            ? Targets.Where(t => !TimescaleSupport.IsLegacyQueryStoreHourly(t.View)).ToArray()
            : Targets;

    /// <summary>The one line an operator verb logs when <see cref="TargetsFor"/> left the frozen legacy Query Store hourly out, or
    /// <c>null</c> when it kept it.</summary>
    public static string? FrozenLegacyQueryStoreHourlySkipLine(LegacyQueryStoreFreeze freeze)
        => freeze == LegacyQueryStoreFreeze.Frozen
            ? $"{TimescaleSupport.QueryStoreStatsHourlyView}: frozen (#10227), the corrected Query Store pair replaced it, so it is not refreshed."
            : null;

    /// <summary>How many rollups sit between <paramref name="target"/> and the raw table underneath it: 0 for a
    /// raw-sourced rollup, 1 for one reading a raw-sourced rollup, and so on. The backfill's ordering key —
    /// refreshing a rollup before its source materializes nothing while REPORTING success (see
    /// <see cref="Targets"/>). Walking stops at the first source that is not itself a rollup, and the hop count
    /// is bounded by the list length so a malformed list cannot spin here.</summary>
    private static int SourceDepth(RollupBackfillTarget target)
    {
        var depth = 0;
        var source = target.Source;

        for (var hop = 0; hop < TimescaleSupport.RollupViews.Length; hop++)
        {
            var current = source;
            var parent = Array.FindIndex(TimescaleSupport.RollupViews,
                r => string.Equals(r.View, current, StringComparison.Ordinal));

            if (parent < 0)
            {
                break;
            }

            depth++;
            source = TimescaleSupport.RollupViews[parent].Source;
        }

        return depth;
    }

    /* ─────────────────────────── the probe ─────────────────────────── */

    /// <summary>
    /// One round trip per rollup answering everything the plan needs: how far back raw reaches (the target),
    /// how far back the rollup has materialized (the resume point), and the size + bucket count of what it HAS
    /// materialized (the calibration sample for the estimate).
    ///
    /// <para>The size comes from the MATERIALIZATION hypertable, resolved through
    /// <c>timescaledb_information.continuous_aggregates</c>, because <c>pg_total_relation_size</c> on a
    /// hypertable's parent reports almost nothing — the chunks are separate relations. Reached through a
    /// scalar subquery over the information view rather than a direct reference, so a store without the
    /// extension fails the whole probe cleanly instead of erroring halfway.</para>
    ///
    /// <para><b><c>count(DISTINCT bucket)</c>, NOT <c>count(*)</c>, and the difference is the whole estimate.</b>
    /// This column is divided into <c>materialized_bytes</c> to get bytes-per-BUCKET, which is then multiplied
    /// by a count of TIME BUCKETS. A plain <c>count(*)</c> counts ROWS, and a rollup holds one row per
    /// (server, database, query_hash, sql_handle, BUCKET) — so the two units differ by the number of distinct
    /// queries seen per hour, and the estimate comes out under by exactly that factor. Measured 205x under on a
    /// 200-row/hour store; a real fleet box is far worse. Under-estimating is the one direction this whole
    /// preflight exists to prevent, so the units have to match here or the refusal never fires.</para>
    /// </summary>
    public static string ProbeSql(string view, string source, string sourceTimeColumn) => $@"
SELECT
    (SELECT min({sourceTimeColumn}) FROM collect.{source}{SourceOldestFilterFor(view)}) AS source_oldest,
    (SELECT min(bucket) FROM collect.{view}) AS coverage_oldest,
    (SELECT count(DISTINCT bucket) FROM collect.{view}) AS materialized_buckets,
    (SELECT hypertable_size(format('%I.%I', c.materialization_hypertable_schema, c.materialization_hypertable_name)::regclass)
     FROM timescaledb_information.continuous_aggregates AS c
     WHERE c.view_schema = 'collect' AND c.view_name = '{view}') AS materialized_bytes";

    /// <summary>
    /// The rollup's own row filter as a <c>WHERE</c> clause for the oldest source row the backfill aims at (#10530), set for the rollups on
    /// <see cref="TimescaleSupport.OffGridBackfillRollups"/> and read from their CREATE in <see cref="TimescaleSupport.OffGridAggregates"/>.
    /// Their sources hold rows the rollup never admits: the CPU rollups skip a row with no sample stamp, which every row stored before V134
    /// is. Measured against the unfiltered oldest row, the rollup's coverage could never reach it, and <c>--backfill-rollups</c> and the
    /// #10320 refill would report it short on every run. Empty for every other rollup.
    /// </summary>
    public static string SourceOldestFilterFor(string view)
    {
        if (!TimescaleSupport.OffGridBackfillRollups.Any(r => string.Equals(r.View, view, StringComparison.Ordinal)))
        {
            return string.Empty;
        }

        var createSql = TimescaleSupport.OffGridAggregates.FirstOrDefault(a => string.Equals(a.View, view, StringComparison.Ordinal)).CreateSql;
        var filter = createSql is null ? string.Empty : TimescaleSupport.MaterializationHoleSourceFilterFor(createSql);
        return filter.Length == 0 ? string.Empty : " WHERE " + filter;
    }

    /// <summary>
    /// A BOUNDED refresh over one slice. Both bounds are bound parameters and explicitly cast:
    /// <c>window_start</c>/<c>window_end</c> are declared <c>"any"</c> on the 2.28.1 signature, so an untyped
    /// literal leaves PostgreSQL with no type to resolve the polymorphic argument against.
    ///
    /// <para>Deliberately the NON-forced form. On an aggregate created <c>WITH NO DATA</c> the plain refresh is
    /// enough — creation writes an infinite <c>[-infinity, +infinity]</c> invalidation ("initially, everything
    /// is invalid") that <c>WITH NO DATA</c> does not skip — and <c>force</c> only exists from TimescaleDB
    /// 2.18, so an older bring-your-own store raises 42883 on the 4-argument call. Where force IS needed is
    /// REPAIR, and the caller escalates to it only on a MEASURED shortfall (see
    /// <see cref="RunSliceAsync"/>), never speculatively: a refresh consumes invalidations, so a pass cut short
    /// leaves a region whose entries are gone and a later plain refresh no-ops over the hole while reporting
    /// success.</para>
    ///
    /// <para><b><c>refresh_newest_first</c> IS PASSED EXPLICITLY where the engine accepts it.</b> The resume
    /// story depends on newest-first batching: a killed slice is safe to resume from the measured floor with
    /// no bookkeeping ONLY because the batches that committed inside it were the NEWEST ones, leaving the
    /// floor inside that slice for the next run's top slice to re-cover. That behaviour is NOT a GUC — there
    /// is no such setting in <c>pg_settings</c> — it rides the <c>options</c> jsonb, so omitting the parameter
    /// means inheriting an UNSTATED ENGINE DEFAULT. Declaring it is strictly stronger than trusting it: a
    /// declared option can only be broken by an engine ignoring its own documented contract, where an
    /// undeclared default can flip in a release note.</para>
    ///
    /// <para><paramref name="withOptions"/> is the compatibility half. <c>options</c> arrived in TimescaleDB
    /// 2.21 while <c>force</c> goes back to 2.18, and nothing in this product gates a bring-your-own store's
    /// version, so an older store answers 42883 to the 5-argument call. Hard-failing there would withhold the
    /// remedy from a store that is BY DEFINITION already in the broken #1759 state, so the run degrades to the
    /// shape that was shipped and safe before — LATCHED ONCE per run in
    /// <see cref="RefreshDisclosure"/>, not retried per slice, and DISCLOSED to the operator, because on that
    /// store the guarantee really is an inherited default and saying otherwise would be the very failure this
    /// change removes.</para>
    ///
    /// <para>The degraded path is not left unguarded either: it is exactly what
    /// <c>MidSliceCancellation_LeavesTheFloorInsideTheRange_WithNoGapsAbove</c> tests, since that pin asserts
    /// the BEHAVIOUR without naming the option and therefore holds on engines that never receive it.</para>
    /// </summary>
    public static string RefreshSliceSql(string view, bool force = false, bool withOptions = true)
    {
        var call = $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp";

        /* force is positional, so reaching options means stating it rather than defaulting to it. */
        return withOptions
            ? call + $", {(force ? "true" : "false")}, $3::jsonb)"
            : call + (force ? ", true)" : ")");
    }

    /// <summary>The refresh contract the resume story depends on. Newest-first is the ONLY option set: batch
    /// size and the batch cap stay at the defaults the issue's API research established are already right.</summary>
    public const string RefreshOptionsJson = "{\"refresh_newest_first\": true}";

    /// <summary>SQLSTATE <c>undefined_function</c> — what a pre-2.21 store answers to the 5-argument call
    /// because it has no <c>options</c> parameter. Branched on the STATE, never the message.</summary>
    public const string UndefinedFunctionSqlState = "42883";

    /// <summary>The rollup's oldest materialized bucket — the DATA-based convergence signal. A refresh CALL that
    /// returns without error proves nothing: a batch-cap stop is logged server-side and is completely silent to
    /// the client.</summary>
    public static string CoverageFloorSql(string view) => $"SELECT min(bucket) FROM collect.{view}";

    /* ─────────────────────────── the plan + preflight (pure) ─────────────────────────── */

    /// <summary>
    /// What one rollup needs, from its probe row. Returns a plan with <see cref="RollupBackfillPlan.IsComplete"/>
    /// when there is nothing to do — an empty raw table (a fresh store), or coverage that already reaches raw
    /// (which is what makes re-running this verb converge to a no-op instead of re-materializing forever).
    ///
    /// <para>The estimate is CALIBRATED from what the rollup has already materialized (bytes per bucket, scaled
    /// by the buckets to add) whenever there is a sample — which on the stores this exists for there always is,
    /// since their refresh policies have been materializing a trailing start-offset window all along. With no sample at
    /// all it falls back to a fraction of raw's own bytes over the same span and says so, so an operator can
    /// tell a measured number from a bounding one.</para>
    /// </summary>
    public static RollupBackfillPlan Plan(
        string view,
        DateTime? sourceOldestUtc,
        DateTime? coverageOldestUtc,
        long materializedBuckets,
        long materializedBytes,
        long rawBytes,
        TimeSpan bucketWidth)
    {
        if (sourceOldestUtc is not DateTime sourceOldest)
        {
            return RollupBackfillPlan.Complete(view, "raw holds no rows, so there is nothing to materialize");
        }

        /* Slices start at midnight so every window opens on a bucket boundary for both grains. */
        var from = sourceOldest.Date;
        var to = coverageOldestUtc ?? DateTime.SpecifyKind(DateTime.UtcNow, sourceOldest.Kind);

        if (coverageOldestUtc is DateTime coverage && coverage <= sourceOldest)
        {
            return RollupBackfillPlan.Complete(view, "coverage already reaches raw's oldest row");
        }

        /* And the range CLOSES on one too. A refresh window narrower than a single bucket is rejected outright
           — TimescaleDB raises 22023 "refresh window too small" — and the ragged tail of a day-wide slice is
           exactly that for a DAILY rollup, whose bucket IS a day. The end is a coverage floor or "now", so it
           is an arbitrary instant and lands mid-bucket most of the time; caught on the gated live leg as a
           slice failure that aborted the daily tier. Truncating instead of rounding up is deliberate: the live
           edge belongs to the refresh policy, and this verb is only ever trying to extend the OLD end. */
        var span = to - from;
        if (span > TimeSpan.Zero && bucketWidth > TimeSpan.Zero)
        {
            to = from + TimeSpan.FromTicks(span.Ticks / bucketWidth.Ticks * bucketWidth.Ticks);
            span = to - from;
        }

        if (span <= TimeSpan.Zero)
        {
            return RollupBackfillPlan.Complete(view, "coverage already reaches raw's oldest row");
        }

        var bucketsToAdd = (long)Math.Ceiling(span / bucketWidth);
        var slices = (long)Math.Ceiling(span / SliceWidth);

        /* SANITY CLAMP. min(collection_time) is data, and data can be garbage: one row with an epoch-era or
           otherwise absurd timestamp stretches the plan across the whole interval between it and now. Observed
           live — a single stray value produced a 739,825-slice plan spanning 3.7 days of pure planning CPU
           before anything was materialized. Refusing beats spanning: a timestamp that old is corruption worth
           NAMING so someone goes and looks at the row, not a history to back fill. */
        if (slices > MaxPlannedSlices)
        {
            return RollupBackfillPlan.Absurd(
                view,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"{sourceOldest:yyyy-MM-dd HH:mm} is the oldest timestamp in the source, which would plan {slices:N0} slices ({span.TotalDays:N0} days). That is past the {MaxPlannedSlices:N0}-slice ceiling and almost certainly a corrupt row rather than real history — find and fix that row, then re-run."));
        }

        long estimatedBytes;
        bool calibrated;
        if (materializedBuckets > 0 && materializedBytes > 0)
        {
            estimatedBytes = (long)Math.Ceiling((double)materializedBytes / materializedBuckets * bucketsToAdd);
            calibrated = true;
        }
        else
        {
            /* No sample to calibrate from. Bound it instead: the rollup collapses many per-sweep raw rows into
               one row per (dimensions, bucket), so it is materially smaller than raw for the same span — but
               "materially" is not a number we can measure here, and guessing LOW is the failure that fills a
               volume. UncalibratedFractionOfRaw is therefore an upper bound, not an expectation, and the caller
               reports the estimate as uncalibrated so the operator reads it as one. */
            estimatedBytes = (long)Math.Ceiling(rawBytes * UncalibratedFractionOfRaw);
            calibrated = false;
        }

        return new RollupBackfillPlan(view, from, to, bucketsToAdd, slices, estimatedBytes, calibrated, IsComplete: false, SkipReason: null);
    }

    /// <summary>
    /// The bounding fraction of raw's own bytes used when a rollup has materialized NOTHING to calibrate
    /// against. Deliberately generous: an over-estimate refuses a backfill that would in fact have fit (the
    /// operator grows the disk or re-runs after the policy has materialized a sample), while an under-estimate
    /// fills a production volume. Those two mistakes are not symmetric.
    /// </summary>
    public const double UncalibratedFractionOfRaw = 0.5;

    /// <summary>The most slices a single rollup's plan may span before it is treated as corruption rather than
    /// history. 3,660 slices is ten years at one day each — well past any real store's life, and far short of
    /// what one epoch-era row produces.</summary>
    public const long MaxPlannedSlices = 3_660;

    /// <summary>
    /// Is there room? Requires the estimate plus <see cref="SafetyFactor"/> headroom AND
    /// <see cref="ReserveBytes"/> left untouched. Pure, so the refusal is unit-testable without a full volume.
    /// </summary>
    public static bool HasRoom(long estimatedBytes, long freeBytes) =>
        freeBytes >= RequiredBytes(estimatedBytes);

    /// <summary>Free space this backfill requires: the estimate, scaled for error, plus the untouchable reserve.</summary>
    public static long RequiredBytes(long estimatedBytes) =>
        (long)Math.Ceiling(estimatedBytes * SafetyFactor) + ReserveBytes;

    /// <summary>How long the materialization is expected to take at the measured field throughput. Budgeting
    /// only.</summary>
    public static TimeSpan EstimatedDuration(long estimatedBytes) =>
        TimeSpan.FromSeconds(estimatedBytes / FieldThroughputBytesPerSecond);

    /* ─────────────────────────── the slice runner ─────────────────────────── */

    /// <summary>
    /// Refreshes ONE slice and returns the rollup's measured coverage floor afterwards, for progress output.
    ///
    /// <para><b>Deliberately no per-slice verdict.</b> The obvious check — "did the floor move to at or before
    /// this slice's start?" — is WRONG, and the gated live leg caught it: a slice's range can legitimately hold
    /// no source rows (raw's oldest row lands partway into the first slice, and any collection gap does the same
    /// mid-run), so the floor correctly stops short and the check reads a healthy slice as a failure. It fired
    /// on the very first slice of every run. A global <c>min(bucket)</c> simply cannot answer a question about
    /// one slice.</para>
    ///
    /// <para>Convergence is judged ONCE, at the end, against the only target that means anything — raw's oldest
    /// row (<see cref="RepairAsync"/>). That is the same shape #1762 settled on: re-probe coverage after
    /// refreshing and escalate only on a MEASURED shortfall.</para>
    ///
    /// <para><paramref name="force"/> (#7981) runs the slice as a forced refresh from the start. The caller sets
    /// it for a slice the engine already counts as built (<see cref="CountedAsBuilt"/>): a plain refresh over
    /// such a slice does nothing, so running it plain only to escalate at the end wastes every slice.</para>
    ///
    /// <para><paramref name="budgetLeft"/>, when given, bounds the <see cref="ConcurrentRefreshSqlState"/> wait by what is left
    /// of the caller's own time budget (#10320): a wait that would run past it is not started, and the 55P03 propagates, so a
    /// caller with a short budget hears "the policy is refreshing this aggregate, not now" instead of being cut mid-wait.</para>
    ///
    /// <para><paramref name="concurrentWait"/>, when given, hears the time of each attempt that answered 55P03 plus the wait after it,
    /// also when a cancellation ends that wait, so a caller timing the slice can tell its own run from the time it spent waiting
    /// on another refresh (#10320).</para>
    /// </summary>
    public static async Task<DateTime?> RunSliceAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc,
        RefreshDisclosure disclosure, CancellationToken cancellationToken,
        int concurrentRefreshAttempts = ConcurrentRefreshAttempts, bool force = false, Func<TimeSpan>? budgetLeft = null,
        Action<TimeSpan>? concurrentWait = null, NpgsqlDataSource? dataSource = null)
        => (await RunSliceResultAsync(
            connection, view, fromUtc, toUtc, disclosure, cancellationToken, concurrentRefreshAttempts, force, budgetLeft, concurrentWait,
            dataSource)).CoverageFloor;

    /// <summary><see cref="RunSliceAsync"/> with the outcome (#10692): the coverage floor, and the corrected daily's refresh floor when the
    /// range was clamped out entirely and nothing ran.</summary>
    public static async Task<RefreshResult> RunSliceResultAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc,
        RefreshDisclosure disclosure, CancellationToken cancellationToken,
        int concurrentRefreshAttempts = ConcurrentRefreshAttempts, bool force = false, Func<TimeSpan>? budgetLeft = null,
        Action<TimeSpan>? concurrentWait = null, NpgsqlDataSource? dataSource = null)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var refresh = await RefreshAsync(connection, view, fromUtc, toUtc, force, disclosure, cancellationToken, concurrentRefreshAttempts, budgetLeft, concurrentWait, dataSource: dataSource);
        return new RefreshResult(await ReadCoverageFloorAsync(connection, view, cancellationToken), refresh.SkippedBelowFloor, refresh.RefreshedFrom, refresh.SkippedDays);
    }

    /* ─────────────────────────── what the engine counts as built ─────────────────────────── */

    /// <summary>
    /// The ranges TimescaleDB still has to materialize for <paramref name="view"/>: the entries of its
    /// materialization invalidation log, in the engine's internal time (microseconds since the Unix epoch),
    /// each closed at both ends. A plain <c>refresh_continuous_aggregate</c> materializes only the part of its
    /// window these entries cover, so a window no entry overlaps is one the engine counts as built, and a plain
    /// refresh over it does nothing (#7981).
    ///
    /// <para>The log, not the chunks, because the chunks cannot tell a range that was never built from one that
    /// was built and then dropped: both are empty. The log can. Creation writes one [-infinity, +infinity]
    /// entry, every refresh cuts its window out of the entries it overlaps, and dropping the materialization's
    /// chunks writes nothing back. So a range the rollup's own retention dropped has no entry, and only a forced
    /// refresh rebuilds it. Measured on TimescaleDB 2.30.1 and 2.31.0: after the retention run, a plain refresh
    /// over the dropped range left the floor where it was, and the forced form rebuilt every bucket.</para>
    ///
    /// <para><c>_timescaledb_catalog</c>, because no information view exposes the log. Both tables are readable
    /// by PUBLIC, as <c>continuous_agg</c> already is for <see cref="TimescaleSupport.WatermarkSql"/>.</para>
    /// </summary>
    public static string InvalidationLogSql(string view) => $@"
SELECT l.lowest_modified_value, l.greatest_modified_value
FROM _timescaledb_catalog.continuous_agg AS ca
JOIN _timescaledb_catalog.continuous_aggs_materialization_invalidation_log AS l
  ON l.materialization_id = ca.mat_hypertable_id
WHERE ca.user_view_schema = 'collect'
AND   ca.user_view_name = '{view}'";

    /// <summary>Reads <see cref="InvalidationLogSql"/>. Empty when the rollup has no entry at all, which the
    /// caller treats as unknown rather than as built.</summary>
    public static async Task<IReadOnlyList<(long Lowest, long Greatest)>> ReadInvalidationLogAsync(
        NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var entries = new List<(long Lowest, long Greatest)>();
        using var command = new NpgsqlCommand(InvalidationLogSql(view), connection) { CommandTimeout = ProbeTimeoutSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            entries.Add((reader.GetInt64(0), reader.GetInt64(1)));
        }

        return entries;
    }

    /// <summary>A naive-UTC instant in the engine's internal time: microseconds since the Unix epoch, which is
    /// how the invalidation log records a <c>timestamp</c> column (#7981).</summary>
    public static long ToInternalMicroseconds(DateTime utc) => (utc - DateTime.UnixEpoch).Ticks / 10;

    /// <summary>
    /// Does the engine count [<paramref name="fromUtc"/>, <paramref name="toUtc"/>) as built? True when no entry
    /// of <paramref name="invalidations"/> (see <see cref="ReadInvalidationLogAsync"/>) overlaps the window. For a
    /// slice below the rollup's coverage floor that means its buckets were built and then dropped, by the
    /// rollup's own retention or by an earlier run cut short, and a plain refresh over it does nothing (#7981).
    /// </summary>
    public static bool CountedAsBuilt(IReadOnlyList<(long Lowest, long Greatest)> invalidations, DateTime fromUtc, DateTime toUtc)
    {
        ArgumentNullException.ThrowIfNull(invalidations);

        var from = ToInternalMicroseconds(fromUtc);
        var to = ToInternalMicroseconds(toUtc);
        foreach (var (lowest, greatest) in invalidations)
        {
            /* A closed entry against a half-open window. */
            if (lowest < to && greatest >= from)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// The escalation, run ONLY on a measured shortfall: a FORCED refresh over the whole planned range, which
    /// ignores the invalidation log and re-batches every bucket in it. Returns the floor afterwards, so the
    /// caller still judges the outcome from data.
    ///
    /// <para>This is what a plain refresh cannot do, and the reason a shortfall is not simply retried: a
    /// refresh CONSUMES invalidation records as it goes, so a pass cut short by a shutdown (or by a batch cap,
    /// which is logged server-side and completely silent to the client) leaves a region whose entries are
    /// already gone — and a later plain refresh no-ops straight over that hole while reporting success.</para>
    ///
    /// <para>Never speculative: it is strictly more work, and <c>force</c> only exists from TimescaleDB 2.18,
    /// so on an older bring-your-own store this raises 42883 — which the caller reports rather than crashing
    /// the run, and which never happens at all unless a shortfall was already measured.</para>
    /// </summary>
    public static async Task<DateTime?> RepairAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc,
        RefreshDisclosure disclosure, CancellationToken cancellationToken, NpgsqlDataSource? dataSource = null)
        => (await RepairResultAsync(connection, view, fromUtc, toUtc, disclosure, cancellationToken, dataSource)).CoverageFloor;

    /// <summary><see cref="RepairAsync"/> with the outcome (#10692): the coverage floor, and the corrected daily's refresh floor when the
    /// range was clamped out entirely and nothing ran.</summary>
    public static async Task<RefreshResult> RepairResultAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc,
        RefreshDisclosure disclosure, CancellationToken cancellationToken, NpgsqlDataSource? dataSource = null)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var refresh = await RefreshAsync(connection, view, fromUtc, toUtc, force: true, disclosure, cancellationToken, dataSource: dataSource);
        return new RefreshResult(await ReadCoverageFloorAsync(connection, view, cancellationToken), refresh.SkippedBelowFloor, refresh.RefreshedFrom, refresh.SkippedDays);
    }

    /// <summary>The forced repair as of <paramref name="utcNow"/> (tests only): the retention-eligible chunk floor
    /// (<see cref="TimescaleSupport.RaiseFloorPastDroppableSourceChunksAsync"/>) reads that instant, not the wall clock, so a test with a fixed
    /// anchor day places its chunks on either side of the retention edge.</summary>
    internal static async Task<RefreshResult> RepairResultAtAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc,
        RefreshDisclosure disclosure, DateTime utcNow, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var refresh = await RefreshAsync(connection, view, fromUtc, toUtc, force: true, disclosure, cancellationToken, utcNow: utcNow);
        return new RefreshResult(await ReadCoverageFloorAsync(connection, view, cancellationToken), refresh.SkippedBelowFloor, refresh.RefreshedFrom, refresh.SkippedDays);
    }

    /// <summary><see cref="RunSliceResultAsync"/> as of <paramref name="utcNow"/> (tests only), the way <see cref="RepairResultAtAsync"/> runs
    /// the forced repair: a lock-retry test with a fixed anchor day keeps the retention-eligible chunk floor off the days it refreshes. A lock
    /// retry reads its floor again as of the same instant.</summary>
    internal static async Task<RefreshResult> RunSliceResultAtAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc,
        RefreshDisclosure disclosure, DateTime utcNow, CancellationToken cancellationToken,
        int concurrentRefreshAttempts = ConcurrentRefreshAttempts, bool force = false, Action<TimeSpan>? concurrentWait = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        var refresh = await RefreshAsync(
            connection, view, fromUtc, toUtc, force, disclosure, cancellationToken, concurrentRefreshAttempts, concurrentWait: concurrentWait, utcNow: utcNow);
        return new RefreshResult(await ReadCoverageFloorAsync(connection, view, cancellationToken), refresh.SkippedBelowFloor, refresh.RefreshedFrom, refresh.SkippedDays);
    }

    /// <summary>The forced repair with a hook that runs just before the Query Store corrected daily refresh takes the copy's lock
    /// (tests only).</summary>
    internal static async Task<DateTime?> RepairWithCopyLockHookAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc,
        RefreshDisclosure disclosure, Func<CancellationToken, Task>? beforeCopyLock, CancellationToken cancellationToken,
        NpgsqlDataSource? dataSource = null)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        _ = await RefreshAsync(connection, view, fromUtc, toUtc, force: true, disclosure, cancellationToken, beforeCopyLock: beforeCopyLock, dataSource: dataSource);
        return await ReadCoverageFloorAsync(connection, view, cancellationToken);
    }

    /// <summary>The reason text for a refresh the floor skipped (#10692), for a log or command line: the day, or for
    /// <see cref="DateTime.MaxValue"/> (the interval daily or the day-grain daily over a source that holds no row) that the source holds no
    /// rows, since no date is a floor there.</summary>
    public static string FloorSkipReason(DateTime floor)
        => floor == DateTime.MaxValue
            ? "its source holds no rows"
            : "it lies below its refresh floor of " + floor.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// TimescaleDB serializes refreshes of the same aggregate and raises <see cref="ConcurrentRefreshSqlState"/>
    /// (<c>55P03 lock_not_available</c>) rather than waiting. This verb runs while the SERVICE IS UP, so the
    /// aggregate's own refresh policy — which fires roughly hourly over a trailing
    /// <see cref="TimescaleSupport.HourlyRefreshStartOffset"/> window — will
    /// eventually land on top of a slice. Caught live on the gated PostgreSQL 18.4 / TimescaleDB 2.28.1 leg:
    /// <c>EnsureContinuousAggregatesAsync</c> attaches the policy, the policy runs immediately, and the very
    /// next slice failed.
    ///
    /// <para>Retried rather than reported, because it is neither an error nor an ambiguous state: the policy's
    /// run is short and bounded, the collision says only "not now", and letting it abort the rollup would make
    /// a multi-hour backfill fail on a store doing exactly what it is supposed to be doing. Bounded and
    /// transient-only — every other SQLSTATE still propagates on the first occurrence, so a permission problem
    /// or a missing relation still fails fast instead of being retried into a timeout.</para>
    /// </summary>
    public const string ConcurrentRefreshSqlState = "55P03";

    /// <summary>How many times a slice waits out a concurrent policy refresh before giving up. Generous: the
    /// alternative to waiting is failing a backfill that was going to succeed.</summary>
    public const int ConcurrentRefreshAttempts = 10;

    /// <summary>The wait between two attempts that answered <see cref="ConcurrentRefreshSqlState"/>, also the wait between two tries of the io daily count lock (#11247).</summary>
    internal static readonly TimeSpan ConcurrentRefreshDelay = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Every slice and repair refresh runs here. For the Query Store corrected daily (#10227) the range is clamped to start no lower
    /// than the copy's floor (<see cref="TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync"/>): the days below it are copied from the
    /// legacy daily and have no source rows, so any refresh over them deletes them. A frozen store whose raw table still holds days
    /// below the copy's floor is the exception (#10343): those days have source rows, so the floor drops to the first day the source and raw hold whole. Every store with a copy marker also raises the floor above the copy's floor to the first midnight at or after the source's oldest row (#10626), so a day the source holds only in part is not rebuilt from it. A range
    /// wholly below the floor is refused (nothing runs). The refresh takes the copy's lock (<see cref="TimescaleSupport.QueryStoreDailyCopyLockKey"/>) by try-lock and throws
    /// when the copy holds it. The floor is read once the lock is held, so a refresh that starts while a copy pass runs clamps to the
    /// floor that pass wrote. <paramref name="beforeCopyLock"/> runs just before the try-lock (tests only).
    /// </summary>
    private static async Task<(DateTime? SkippedBelowFloor, DateTime RefreshedFrom, IReadOnlyList<DateTime> SkippedDays)> RefreshAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc, bool force,
        RefreshDisclosure disclosure, CancellationToken cancellationToken,
        int concurrentRefreshAttempts = ConcurrentRefreshAttempts, Func<TimeSpan>? budgetLeft = null,
        Action<TimeSpan>? concurrentWait = null, Func<CancellationToken, Task>? beforeCopyLock = null, NpgsqlDataSource? dataSource = null,
        DateTime? utcNow = null)
    {
        ArgumentNullException.ThrowIfNull(disclosure);

        if (!string.Equals(view, TimescaleSupport.QueryStoreStatsCorrectedDailyView, StringComparison.Ordinal))
        {
            return await RefreshAboveSourceFloorAsync(
                connection, view, fromUtc, toUtc, force, disclosure, concurrentRefreshAttempts, budgetLeft, concurrentWait, cancellationToken, utcNow);
        }

        if (beforeCopyLock is not null)
        {
            await beforeCopyLock(cancellationToken);
        }

        using (var take = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", connection) { CommandTimeout = ProbeTimeoutSeconds })
        {
            take.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyLockKey);
            if (await take.ExecuteScalarAsync(cancellationToken) is not true)
            {
                throw new QueryStoreDailyCopyLockHeldException(
                    $"The Query Store corrected daily copy (#10227) holds its lock, so {view} is not refreshed now. Run it again after the copy finishes.");
            }
        }

        var bodyCompleted = false;
        try
        {
            DateTime? clampedTo = null;
            var copyFloor = await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, fromUtc, cancellationToken, utcNow: utcNow, toUtc: toUtc);
            Func<DateTime, DateTime, CancellationToken, Task<DateTime>>? floorFrom = null;
            if (copyFloor is null)
            {
                /* #10720: no copy marker, so nothing below the interval hourly's oldest day was copied in, and the corrected daily keeps
                   the days its 7-day source has since lost. The interval hourly's floor keeps a forced repair from emptying them (and
                   moves past a source chunk the retention can drop, #10720 item 6). */
                copyFloor = await TimescaleSupport.ReadIntervalDailyRefreshFloorAsync(connection, view, fromUtc, cancellationToken, utcNow: utcNow, toUtc: toUtc);
                floorFrom = (from, to, token) => ReadIntervalFloorFromAsync(connection, view, from, to, utcNow, token);
            }
            else
            {
                /* #10720: the marker's floor rises with the interval hourly's oldest row (#10626), and the wait before a lock retry can
                   be long enough for retention to move that row. A retry reads the floor again, from the range's own start. */
                var rangeStart = fromUtc;
                floorFrom = async (from, to, token) =>
                    await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, rangeStart, token, utcNow: utcNow, toUtc: to) is DateTime markedFloor && from < markedFloor
                        ? markedFloor
                        : from;
            }

            if (copyFloor is DateTime floor && fromUtc < floor)
            {
                fromUtc = floor;
                clampedTo = floor;
            }

            /* #10692: a floor that moved the start to or past the end means nothing ran. The caller hears the floor, so it does not report
               the range as re-materialized or count it as repaired. Only a clamp makes it a skip: an empty range whose start is at or above
               the floor is not one, and an empty range (from == to) below the floor is, because the floor moved its start past its end.
               A lock retry whose floor read moved the start to or past the end also ran nothing, and is a skip at that floor. */
            (DateTime? Skipped, DateTime From) outcome = (clampedTo, fromUtc);
            if (fromUtc < toUtc)
            {
                var run = await RefreshUnclampedAsync(
                    connection, view, fromUtc, toUtc, force, disclosure, cancellationToken, concurrentRefreshAttempts, budgetLeft, concurrentWait,
                    floorFrom);
                outcome = run.Ran ? (null, run.From) : (run.From, run.From);
            }

            bodyCompleted = true;
            return (outcome.Skipped, outcome.From, Array.Empty<DateTime>());
        }
        finally
        {
            var releaseFailure = await ReleaseCopyLockAsync(connection, disclosure, dataSource);

            /* #10645: a refresh that ended in its own exception keeps it (the release's is told to the disclosure and not thrown, so it
               cannot replace the cut's on its way out). A refresh that completed and then could not release throws the release's own
               exception: the session is closed, so the caller's next statement (the coverage floor read) would otherwise fail with
               "Connection is not open" and hide it. The retention pass's steps catch it like any other step failure and reopen. */
            if (bodyCompleted && releaseFailure is not null)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(releaseFailure).Throw();
            }
        }
    }

    /// <summary>
    /// #10645: how long the corrected daily copy lock's release may take. The release runs in the <c>finally</c> of a refresh that a
    /// cut (the retention pass's capped step) has just ended, on <see cref="CancellationToken.None"/> so the cut cannot skip it, which
    /// leaves the command timeout as its only bound. It was <c>ProbeTimeoutSeconds</c>, 300 s, as long as the retention pass itself.
    /// A <c>pg_advisory_unlock</c> never waits on another session, so 10 s is far past a healthy store. The pass counts it in
    /// <c>DarlingWorker.RetentionCleanupAllowance</c>.
    /// </summary>
    public static readonly TimeSpan CopyLockReleaseTimeout = TimeSpan.FromSeconds(10);

    /// <summary>
    /// #10645: releases the corrected daily copy's session lock within <see cref="CopyLockReleaseTimeout"/>. A release that fails (the
    /// timeout, a connection already broken) is told to <paramref name="disclosure"/> with the exception's type and message and is
    /// returned, not thrown, so it cannot replace the cut's own exception on its way out of the <c>finally</c>, and the session is
    /// closed (<see cref="CloseSessionAsync"/>) because a session lock that was not released stays held until the session ends, and
    /// every copy pass would answer Busy until then. The caller decides whether the returned failure is thrown: the retention pass's
    /// reopen right after opens a new session on the Closed connection. A connection that is not Open on entry (#10824) is returned as a failure too, but is only a <see cref="RefreshDisclosure.Notice"/>, never <see cref="RefreshDisclosure.CopyLockReleaseFailed"/>, because the release did not close it. Null when the lock was released. On the service path,
    /// <c>dataSource.Clear()</c> turns over the service's whole shared pool (idle sessions close now, leased ones close when
    /// returned), which is acceptable because a failed unlock is rare and the pool refills on demand (#10645).
    /// </summary>
    internal static async Task<Exception?> ReleaseCopyLockAsync(
        NpgsqlConnection connection, RefreshDisclosure disclosure, NpgsqlDataSource? dataSource = null)
    {
        /* #10824: a session that is no longer open (a failover, a 57P01, a network cut) has ended on the client, and the server drops its
           advisory locks when it notices (at once for a closed session, when keepalive ends the backend after a network cut), so there
           is no unlock to send. Running the unlock anyway raised "Connection is not open", which set
           CopyLockReleaseFailed and made the worker name #10645 for a closure the release did not cause. A notice says what happened,
           and the returned exception keeps a completed refresh from carrying on with a closed session as before. */
        if (connection.State != System.Data.ConnectionState.Open)
        {
            var closed = new InvalidOperationException(
                "the store session was no longer open when the Query Store corrected daily copy's lock was due for release");
            disclosure.Notice($"{closed.Message}, so the session has ended and the server drops its advisory lock when it notices (#10824)");
            return closed;
        }

        try
        {
            using var release = new NpgsqlCommand("SELECT pg_advisory_unlock($1)", connection)
            {
                CommandTimeout = (int)CopyLockReleaseTimeout.TotalSeconds,
            };
            release.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyLockKey);
            await release.ExecuteScalarAsync(CancellationToken.None);
            return null;
        }
        catch (Exception ex)
        {
            /* The session closes before the disclosure is told: a sink that throws must not leave the lock held (#10645). */
            await CloseSessionAsync(connection, dataSource);
            disclosure.CopyLockReleaseFailure(
                $"the Query Store corrected daily copy's lock could not be released ({ex.GetType().Name}: {ex.Message}), so its session is closed to free it (#10645)");
            return ex;
        }
    }

    /// <summary>
    /// #10645: ends the server session behind <paramref name="connection"/>, which frees every session lock it holds. A plain
    /// <c>Close</c> returns the physical connection to its pool still holding them (the pool resets a session when it is next
    /// used), so the pool is cleared first: its idle sessions close, and this one closes when it is returned. A connection leased
    /// from a data source is cleared through <paramref name="dataSource"/> (<c>NpgsqlConnection.ClearPool</c> clears only the pools
    /// of connection strings, never a data source's, as <c>AgentChangeUndo</c> says). Only a connection with no data source is
    /// cleared with <c>ClearPool</c>. A connection that is no longer Open has had its session dropped already.
    /// </summary>
    internal static async Task CloseSessionAsync(NpgsqlConnection connection, NpgsqlDataSource? dataSource = null)
    {
        try
        {
            if (connection.State == System.Data.ConnectionState.Open)
            {
                if (dataSource is not null)
                {
                    dataSource.Clear();
                }
                else
                {
                    NpgsqlConnection.ClearPool(connection);
                }
            }

            await connection.CloseAsync();
        }
        catch (Exception)
        {
            /* Nothing more can be done for a session that will not close. The caller's own failure is the one that matters. */
        }
    }

    /// <summary>A lock retry's floor read for the views <see cref="TimescaleSupport.ReadIntervalDailyRefreshFloorAsync"/> clamps: the same
    /// read as the first attempt's, with the range's end and the test clock, so the droppable-chunk edge (#10720 item 6) applies on a retry
    /// as it did before the wait.</summary>
    private static async Task<DateTime> ReadIntervalFloorFromAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc, DateTime? utcNow, CancellationToken cancellationToken)
        => await TimescaleSupport.ReadIntervalDailyRefreshFloorAsync(connection, view, fromUtc, cancellationToken, utcNow: utcNow, toUtc: toUtc) ?? fromUtc;

    /// <summary>
    /// The refresh of every view but the Query Store corrected daily with a copy marker. #10684: the interval daily, the day-grain daily,
    /// the corrected hourly and an unmarked corrected daily outlive their source, so the range starts no lower than the first day (the
    /// first bucket, for the corrected hourly) the source holds whole, and a range wholly below it runs nothing. Every other view has
    /// no such floor: its source is raw or a view that keeps as much as it does.
    /// <para>#10720: the day-grain daily also skips the day the interval hourly holds in part when it already holds that day, so the range
    /// is split around it (the shape the corrected daily's heal cut uses). A lock retry reads the floor again, see
    /// <see cref="RefreshUnclampedAsync"/>.</para>
    /// <para>#10692: the result says whether anything ran. A range the floor left empty, a range that lies wholly inside the skipped
    /// partial day, and a lock retry whose floor read left nothing are skips, so a caller does not log or chain them as refreshed.
    /// With the split, <c>RefreshedFrom</c> is the start of the first part that ran.</para>
    /// </summary>
    private static async Task<(DateTime? SkippedBelowFloor, DateTime RefreshedFrom, IReadOnlyList<DateTime> SkippedDays)> RefreshAboveSourceFloorAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc, bool force,
        RefreshDisclosure disclosure, int concurrentRefreshAttempts, Func<TimeSpan>? budgetLeft, Action<TimeSpan>? concurrentWait,
        CancellationToken cancellationToken, DateTime? utcNow = null)
    {
        /* #10684, #10720 item 6: the first midnight the source holds whole, raised past a source chunk the retention can drop. */
        if (await TimescaleSupport.ReadIntervalDailyRefreshFloorAsync(connection, view, fromUtc, cancellationToken, utcNow: utcNow, toUtc: toUtc) is DateTime sourceFloor)
        {
            fromUtc = sourceFloor;
            if (fromUtc >= toUtc)
            {
                return (sourceFloor, fromUtc, Array.Empty<DateTime>());
            }
        }

        /* #10809: the floor is read for the part's own range, so a part is not held back by rows the aggregate holds in another part. */
        Func<DateTime, DateTime, CancellationToken, Task<DateTime>> floorFrom = (from, to, token) => ReadIntervalFloorFromAsync(connection, view, from, to, utcNow, token);
        Func<CancellationToken, Task<IReadOnlyList<DateTime>>> readPartialDays = token => TimescaleSupport.ReadDayGrainDailyPartialDaysAsync(connection, view, token, utcNow);

        /* #10804 review: the days this refresh left alone, kept for the caller's reason and day count. */
        var leftAlone = new SortedSet<DateTime>();

        /* #10720: one part of the range. A lock retry that finds a partial day it did not know of hands the part back, and the
           part is planned again from the start (the floor and the partial days are both read again there). */
        async Task<(bool Ran, DateTime From)> RunPartAsync(DateTime from, DateTime to, IReadOnlyList<DateTime> knownPartialDays)
        {
            var part = await RefreshUnclampedAsync(
                connection, view, from, to, force, disclosure, cancellationToken, concurrentRefreshAttempts, budgetLeft, concurrentWait, floorFrom,
                readPartialDays, knownPartialDays, utcNow);
            if (!part.PartialDayMoved)
            {
                return (part.Ran, part.From);
            }

            var again = await RefreshAboveSourceFloorAsync(
                connection, view, part.From, to, force, disclosure, concurrentRefreshAttempts, budgetLeft, concurrentWait, cancellationToken, utcNow);
            NoteReplan(again, to);
            return again.SkippedBelowFloor is DateTime floor ? (false, floor) : (true, again.RefreshedFrom);
        }

        /* #10775 review: a replan reads the days again. A day it refreshed is no longer left alone, so it comes out of the set, and a
           day it left alone goes in. A replan that ran nothing refreshed no day. */
        void NoteReplan((DateTime? SkippedBelowFloor, DateTime RefreshedFrom, IReadOnlyList<DateTime> SkippedDays) replanned, DateTime rangeEnd)
        {
            leftAlone.UnionWith(replanned.SkippedDays);
            if (replanned.SkippedBelowFloor is null)
            {
                leftAlone.RemoveWhere(day => day >= replanned.RefreshedFrom && day < rangeEnd && !replanned.SkippedDays.Contains(day));
            }
        }

        bool Reaches(DateTime day) => fromUtc < day.AddDays(1) && toUtc > day;

        var (firstPartialDays, recordedDays) = await TimescaleSupport.ReadDayGrainDailyPartialDaySourcesAsync(connection, view, cancellationToken, utcNow);
        var skipDays = firstPartialDays.Where(Reaches).OrderBy(day => day).ToList();
        if (skipDays.Count > 0)
        {
            /* #10720, #10775: each of these days is left as it is. Told every time, so a caller that counts or chains a refresh of a day (the
               partial-daily heal, the hole repairs, the backfill verb) has the notice beside its own line and does not report a refresh that
               never ran. */
            foreach (var skipDay in skipDays)
            {
                /* #10775 review: worded by where the day came from. A recorded day is one the interval daily built from part of the
                   day. The interval hourly's own oldest day is partial in the hourly, and the interval daily may hold it whole. */
                var dayText = skipDay.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);
                disclosure.Notice(recordedDays.Contains(skipDay)
                    ? $"{view} was not refreshed for {dayText}: the interval daily holds only part of that day (built from the part the interval hourly held) and {view} already holds it, so a refresh would replace its totals with the partial day's (#10720, #10775)"
                    : $"{view} was not refreshed for {dayText}: the interval hourly holds only part of that day and {view} already holds it, so a refresh would replace its totals with the partial day's (#10720, #10775)");
            }

            leftAlone.UnionWith(skipDays);
            DateTime? ranFrom = null;
            var skippedAt = skipDays[^1].AddDays(1);
            var upper = toUtc;

            /* #10720: the newer part first. A stop between the parts (the slice timeout, the batch cap, a kill) then leaves the older
               parts unrefreshed, which the coverage floor reads as short. The other order left the newer part unrefreshed with the floor
               already at the older part's start, so the floor read as covered. The days are walked newest first. */
            for (var i = skipDays.Count - 1; i >= 0; i--)
            {
                var partialDay = skipDays[i];
                var after = partialDay.AddDays(1);
                (bool Ran, DateTime From) part;
                if (after < upper)
                {
                    /* #10775 review: the floor is read before every part but the first, which the plan's own read covers. A part before
                       this one can run for minutes and the interval daily's retention can move its oldest day past this part's start, and a
                       forced refresh from the old start would empty the day-grain rows of the days it no longer holds. */
                    var partFrom = i == skipDays.Count - 1 ? after : await floorFrom(after, upper, cancellationToken);
                    part = partFrom >= upper ? (false, partFrom) : await RunPartAsync(partFrom, upper, firstPartialDays);
                    if (part.Ran)
                    {
                        ranFrom = part.From;
                    }
                    else if (part.From > skippedAt)
                    {
                        skippedAt = part.From;
                    }
                }

                upper = partialDay;
                if (fromUtc >= partialDay)
                {
                    break;
                }

                /* A part can run for minutes, and the retention can move the interval hourly's oldest bucket under it, so the partial days
                   and the floor are read again before the older part. A set of days that changed is no longer the one the plan was made
                   for: the older part is planned again up to this day (#10813), and the floor and the days it finds are the ones it uses. Up
                   to the day and not through it: the day is left as it is, and a plan that reached it would rebuild it from a source that
                   holds part of it or none. */
                var current = await readPartialDays(cancellationToken);
                var currentBelow = current.Where(day => day <= partialDay && Reaches(day)).ToList();
                if (currentBelow.SequenceEqual(skipDays.Take(i + 1)))
                {
                    if (i > 0)
                    {
                        continue;
                    }

                    var olderFrom = await floorFrom(fromUtc, partialDay, cancellationToken);
                    part = olderFrom >= partialDay ? (false, olderFrom) : await RunPartAsync(olderFrom, partialDay, firstPartialDays);
                }
                else
                {
                    var replanned = await RefreshAboveSourceFloorAsync(
                        connection, view, fromUtc, partialDay, force, disclosure, concurrentRefreshAttempts, budgetLeft,
                        concurrentWait, cancellationToken, utcNow);
                    NoteReplan(replanned, partialDay);
                    part = replanned.SkippedBelowFloor is DateTime replannedFloor ? (false, replannedFloor) : (true, replanned.RefreshedFrom);
                }

                if (part.Ran)
                {
                    ranFrom = part.From;
                }
                else if (part.From > skippedAt)
                {
                    skippedAt = part.From;
                }

                break;
            }

            return ranFrom is DateTime started ? (null, started, leftAlone.ToList()) : (skippedAt, fromUtc, leftAlone.ToList());
        }

        var run = await RunPartAsync(fromUtc, toUtc, firstPartialDays);
        return run.Ran ? (null, run.From, leftAlone.ToList()) : (run.From, run.From, leftAlone.ToList());
    }

    /// <summary>Runs the refresh of [<paramref name="fromUtc"/>, <paramref name="toUtc"/>), reading the floor again through
    /// <paramref name="floorFrom"/> before each lock retry. <c>Ran</c> is false when a retry's floor left nothing to refresh, and
    /// <c>From</c> is then that floor. Otherwise <c>From</c> is the start the refresh ran from (#10692). A retry also reads the partial
    /// days again through <paramref name="readPartialDays"/> (#10720, #10775): when one the range reaches is not in
    /// <paramref name="knownPartialDays"/>, nothing runs and <c>PartialDayMoved</c> is true, with <c>From</c> the floor read on that retry,
    /// so the caller plans the range again around the days it found. The interval daily's refresh records the partial day it builds
    /// before it runs, and clears the days it builds whole after it (#10775).</summary>
    private static async Task<(bool Ran, DateTime From, bool PartialDayMoved)> RefreshUnclampedAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc, bool force,
        RefreshDisclosure disclosure, CancellationToken cancellationToken,
        int concurrentRefreshAttempts = ConcurrentRefreshAttempts, Func<TimeSpan>? budgetLeft = null,
        Action<TimeSpan>? concurrentWait = null, Func<DateTime, DateTime, CancellationToken, Task<DateTime>>? floorFrom = null,
        Func<CancellationToken, Task<IReadOnlyList<DateTime>>>? readPartialDays = null, IReadOnlyList<DateTime>? knownPartialDays = null,
        DateTime? utcNow = null)
    {
        if (!string.Equals(view, QueryStatsIoDailyCount.SourceView, StringComparison.Ordinal))
        {
            return await RefreshUnclampedCoreAsync(
                connection, view, fromUtc, toUtc, force, disclosure, concurrentRefreshAttempts, budgetLeft, concurrentWait,
                floorFrom, readPartialDays, knownPartialDays, utcNow, cancellationToken);
        }

        /* #11247: the io daily's closed days carry a stored count (QueryStatsIoDailyCount). A refresh is the one path that rewrites a closed day, so it holds
           the count lock exclusively (the writer recounts only under the shared lock and skips its pass while this is held) and deletes the range's count rows
           BEFORE the CALL and again after it. Deleting first keeps a crash between the CALL and the second delete safe: the rows are already gone and the writer
           recounts the days afterwards. The second delete runs when the CALL throws too, since a refresh cut short may have committed part of the range.
           A refused lock behaves like a concurrent refresh: the lock is polled with the same attempts, budget and wait the core uses, and the same 55P03 ends it,
           with nothing deleted before the lock is held. */
        await QueryStatsIoDailyCount.AcquireLockAsync(connection, cancellationToken, concurrentRefreshAttempts, budgetLeft, concurrentWait);
        try
        {
            await QueryStatsIoDailyCount.DeleteRangeAsync(connection, fromUtc, toUtc, cancellationToken);
            var refreshed = false;
            try
            {
                var run = await RefreshUnclampedCoreAsync(
                    connection, view, fromUtc, toUtc, force, disclosure, concurrentRefreshAttempts, budgetLeft, concurrentWait,
                    floorFrom, readPartialDays, knownPartialDays, utcNow, cancellationToken);
                refreshed = true;
                return run;
            }
            finally
            {
                try
                {
                    await QueryStatsIoDailyCount.DeleteRangeAsync(connection, fromUtc, toUtc, CancellationToken.None);
                }
                catch (Exception) when (!refreshed)
                {
                    /* The CALL already threw, and that exception is the one the caller needs: a dead connection fails this delete too, and a throw from here would
                       replace it. The state stays safe: the delete before the CALL ran, and a dropped session releases the lock. */
                }
            }
        }
        finally
        {
            await QueryStatsIoDailyCount.ReleaseLockAsync(connection);
        }
    }

    private static async Task<(bool Ran, DateTime From, bool PartialDayMoved)> RefreshUnclampedCoreAsync(
        NpgsqlConnection connection, string view, DateTime fromUtc, DateTime toUtc, bool force,
        RefreshDisclosure disclosure,
        int concurrentRefreshAttempts, Func<TimeSpan>? budgetLeft,
        Action<TimeSpan>? concurrentWait, Func<DateTime, DateTime, CancellationToken, Task<DateTime>>? floorFrom,
        Func<CancellationToken, Task<IReadOnlyList<DateTime>>>? readPartialDays, IReadOnlyList<DateTime>? knownPartialDays,
        DateTime? utcNow, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            /* #10720: a retry after a concurrent refresh reads the floor again. The wait can be 50 seconds, long enough for the interval
               hourly's retention to drop the days the first read counted as held, and a forced refresh from the old floor would empty them. */
            if (attempt > 1 && floorFrom is not null)
            {
                fromUtc = await floorFrom(fromUtc, toUtc, cancellationToken);
                if (fromUtc >= toUtc)
                {
                    return (false, fromUtc, false);
                }
            }

            if (attempt > 1 && readPartialDays is not null
                && (await readPartialDays(cancellationToken)).Any(
                    partialNow => fromUtc < partialNow.AddDays(1) && toUtc > partialNow && knownPartialDays?.Contains(partialNow) != true))
            {
                return (false, fromUtc, true);
            }

            /* #10775: the interval daily's refresh builds the interval hourly's partial first day from the hours the hourly holds. The
               day is recorded before the CALL (it cannot run in a transaction block, so the record cannot share one with the build): a
               build cut short then leaves a day that is at worst skipped later, never a partial day nobody recorded. */
            var isIntervalDaily = await TimescaleSupport.RecordIntervalDailyPartialDayAsync(connection, view, fromUtc, toUtc, cancellationToken, utcNow);

            var attemptClock = Stopwatch.StartNew();
            try
            {
                /* PreventInTransactionBlock: the CALL can never be wrapped in an explicit transaction. */
                using var refresh = new NpgsqlCommand(RefreshSliceSql(view, force, disclosure.OptionsSupported), connection) { CommandTimeout = SliceTimeoutSeconds };
                refresh.Parameters.AddWithValue(fromUtc);
                refresh.Parameters.AddWithValue(toUtc);
                if (disclosure.OptionsSupported)
                {
                    refresh.Parameters.AddWithValue(RefreshOptionsJson);
                }

                await refresh.ExecuteNonQueryAsync(cancellationToken);

                /* #10775: a recorded day a FORCED refresh rebuilt from an interval hourly that holds the whole day is whole now. A plain
                   refresh with no invalidation over the range rebuilt nothing, and the hourly's oldest bucket is read after the refresh. */
                if (isIntervalDaily && force)
                {
                    await TimescaleSupport.ClearIntervalDailyWholeDaysAsync(connection, fromUtc, toUtc, cancellationToken, utcNow);
                }

                return (true, fromUtc, false);
            }
            catch (PostgresException ex) when (disclosure.OptionsSupported && ex.SqlState == UndefinedFunctionSqlState)
            {
                /* Pre-2.21: no options parameter. Latch for the whole run so this costs ONE failed call, and
                   disclose, because from here on newest-first is an inherited default rather than a contract. */
                disclosure.OptionsUnavailable(
                    "this store's TimescaleDB predates the refresh 'options' parameter (added in 2.21), so " +
                    "refresh_newest_first cannot be set explicitly. The backfill continues and is still safe to " +
                    "interrupt, but the newest-first resume guarantee now rests on this engine's own default " +
                    "rather than on anything this tool asked for.");
            }
            catch (PostgresException ex)
                when (attempt < concurrentRefreshAttempts && ex.SqlState == ConcurrentRefreshSqlState
                      && (budgetLeft is null || budgetLeft() > ConcurrentRefreshDelay))
            {
                try
                {
                    await Task.Delay(ConcurrentRefreshDelay, cancellationToken);
                }
                finally
                {
                    concurrentWait?.Invoke(attemptClock.Elapsed);
                }
            }
        }
    }

    /// <summary>
    /// The oldest instant a relation holds — used to bound a hierarchical rollup's PREFLIGHT estimate against
    /// where its source will end up, not merely where the source starts today.
    ///
    /// <para>The preflight has to total the whole job BEFORE any slice runs, but a daily's source is an hourly
    /// that this same run deepens first. Estimating the daily from the hourly's pre-backfill floor would
    /// under-count exactly the region the run then writes — the same "the printed number must bound the whole
    /// job" invariant as the rows-per-bucket under-estimate, and it fails on the store shape where disk is
    /// tightest.</para>
    /// </summary>
    public static async Task<DateTime?> OldestInstantAsync(
        NpgsqlConnection connection, string relation, string timeColumn, CancellationToken cancellationToken, string sourceFilter = "")
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        using var command = new NpgsqlCommand($"SELECT min({timeColumn}) FROM collect.{relation}{sourceFilter}", connection)
        {
            CommandTimeout = ProbeTimeoutSeconds,
        };
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime oldest ? oldest : null;
    }

    /// <summary>
    /// The floor a rollup's backfill will EVENTUALLY be aimed at, given that its source may itself be deepened
    /// earlier in the same run. The deeper of the two candidates wins, because the run converges to whichever
    /// the source ends up holding: the source's floor as it stands now, or the root raw table's oldest row,
    /// which is as far as backfilling that source can ever take it.
    ///
    /// <para>For an HOURLY this is a no-op — its source IS raw, so both candidates are the same instant. It
    /// matters only for the hierarchical dailies, and only in the direction that makes the preflight bound
    /// LARGER, which is the safe direction for a disk gate.</para>
    /// </summary>
    public static DateTime? EventualSourceFloor(DateTime? sourceOldestUtc, DateTime? rootRawOldestUtc)
    {
        if (sourceOldestUtc is null)
        {
            return rootRawOldestUtc;
        }

        if (rootRawOldestUtc is null)
        {
            return sourceOldestUtc;
        }

        return rootRawOldestUtc < sourceOldestUtc ? rootRawOldestUtc : sourceOldestUtc;
    }

    /// <summary>The rollup's measured coverage floor, or null when it holds nothing.</summary>
    public static async Task<DateTime?> ReadCoverageFloorAsync(
        NpgsqlConnection connection, string view, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        using var probe = new NpgsqlCommand(CoverageFloorSql(view), connection) { CommandTimeout = ProbeTimeoutSeconds };
        return await probe.ExecuteScalarAsync(cancellationToken) is DateTime floor ? floor : null;
    }

    /// <summary>Reads one rollup's probe row (<see cref="ProbeSql"/>).</summary>
    public static async Task<RollupBackfillProbe> ProbeAsync(
        NpgsqlConnection connection, string view, string source, string sourceTimeColumn, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        using var command = new NpgsqlCommand(ProbeSql(view, source, sourceTimeColumn), connection) { CommandTimeout = ProbeTimeoutSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new RollupBackfillProbe(null, null, 0, 0);
        }

        return new RollupBackfillProbe(
            reader.IsDBNull(0) ? null : reader.GetDateTime(0),
            reader.IsDBNull(1) ? null : reader.GetDateTime(1),
            reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
            reader.IsDBNull(3) ? 0 : reader.GetInt64(3));
    }

    /// <summary>Total bytes a raw hypertable occupies, for the uncalibrated estimate's bound. Zero when the
    /// relation is not a hypertable or the extension is absent — the caller then has no basis for an
    /// uncalibrated estimate and says so rather than inventing one.</summary>
    public static async Task<long> RawBytesAsync(
        NpgsqlConnection connection, string rawTable, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            using var command = new NpgsqlCommand($"SELECT hypertable_size('collect.{rawTable}'::regclass)", connection)
            {
                CommandTimeout = ProbeTimeoutSeconds,
            };
            return await command.ExecuteScalarAsync(cancellationToken) is long bytes ? bytes : 0;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return 0;
        }
    }

    /// <summary>The store's own data directory, so free space is measured on the volume that will actually
    /// grow. Asked of the STORE rather than derived from config, so it is right in bring-your-own mode too —
    /// and so a store on ANOTHER host reports a path this machine does not have, which the caller turns into a
    /// refusal instead of measuring the wrong volume. Null when the login may not read the setting.</summary>
    public static async Task<string?> DataDirectoryAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            using var command = new NpgsqlCommand("SELECT current_setting('data_directory')", connection)
            {
                CommandTimeout = ProbeTimeoutSeconds,
            };
            return await command.ExecuteScalarAsync(cancellationToken) as string;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// The bucket-aligned slices of [from, to), <b>NEWEST FIRST</b> — walking DOWN from the current coverage
    /// floor toward raw's oldest row.
    ///
    /// <para><b>The direction is a data-safety property, not a preference, and oldest-first was actively
    /// dangerous.</b> <c>min(bucket)</c> is this verb's resume point AND its completion verdict, and it is also
    /// what the #1680 arming gate reads to decide a raw purge is safe. Running oldest-first drove that floor to
    /// its FINAL value on the very first slice, which made every later slice invisible to all three: an
    /// interrupted run left holes in the un-run region, the next run re-planned from a floor that already
    /// looked complete and reported "nothing to do — DONE", and the arming gate then armed the 4-day raw purge
    /// over a window whose only remaining copy was the raw rows about to be dropped. Proven by execution on a
    /// live store: killed at slice 32 of 43, 47 of 264 buckets missing, re-run exited 0 claiming success.</para>
    ///
    /// <para>Descending inverts that into a guarantee. The floor can only reach raw's oldest row once the
    /// LAST, oldest slice has run, so <c>floor &lt;= raw_oldest</c> implies completeness BY CONSTRUCTION — in
    /// any interleaving, under any interruption. A run that stops early leaves the floor visibly above the
    /// target, which is a truthful SHORT rather than a false DONE, and the gate stays closed because it reads
    /// the same honest number. The slice-failure path lands in the same safe state for the same reason, where
    /// oldest-first would have reported success over a hole.</para>
    ///
    /// <para>Mid-slice interruption needs no extra bookkeeping, because a refresh commits per batch and
    /// <c>refresh_newest_first</c> is on: a killed slice leaves its NEWER portion materialized and the floor
    /// somewhere inside it, so re-planning from the measured floor makes the next run's top slice re-cover that
    /// remainder. Re-refreshing an already-materialized range is near-free, and the overlap is what closes the
    /// partial-slice seam.</para>
    /// </summary>
    public static IEnumerable<(DateTime FromUtc, DateTime ToUtc)> Slices(DateTime fromUtc, DateTime toUtc)
    {
        for (var end = toUtc; end > fromUtc;)
        {
            var start = end - SliceWidth;
            if (start < fromUtc)
            {
                start = fromUtc;
            }

            yield return (start, end);
            end = start;
        }
    }

    /// <summary>Per-slice refresh ceiling. A slice is one source chunk, so this is generous by design — it is a
    /// runaway guard, not an expectation.</summary>
    private const int SliceTimeoutSeconds = 60 * 60;

    private const int ProbeTimeoutSeconds = 300;
}

/// <summary>
/// Carries the run's refresh-option capability AND the sink that tells the operator when it is missing.
///
/// <para>Two jobs in one object because they are the same fact. <c>options</c> is 2.21+, so a pre-2.21 store
/// answers 42883 once; from then on the run must (a) stop re-attempting the 5-argument form, and (b) have
/// already SAID so. Latching without disclosing is degrade-and-be-silent — the operator reads a call site and
/// a test both asserting <c>refresh_newest_first</c> is guaranteed, on a store where it silently is not.</para>
///
/// <para><b>Deliberately a REQUIRED constructor argument and a REQUIRED parameter on the refresh entry
/// points.</b> An earlier cut made the sink a trailing optional <c>Action&lt;string&gt;?</c>; both production
/// call sites simply omitted it, the null-conditional invoke became a no-op, and a green suite plus green CI
/// plus a self-review all missed it, because nothing anywhere had to acknowledge it existed. Required, the
/// compiler forces every caller — tests included — to decide where the disclosure goes. Enforce with the
/// compiler, not with a test that has to be remembered.</para>
/// </summary>
public sealed class RefreshDisclosure
{
    private readonly Action<string> _sink;
    private bool _disclosed;

    public RefreshDisclosure(Action<string> sink) =>
        _sink = sink ?? throw new ArgumentNullException(nameof(sink));

    /// <summary>False once the store has proved it has no <c>options</c> parameter. Latched for the whole run,
    /// so the failed call is paid ONCE rather than on every slice of a multi-hundred-slice backfill.</summary>
    public bool OptionsSupported { get; private set; } = true;

    /// <summary>#10645: a degradation told every time it happens, not once per run like <see cref="OptionsUnavailable"/>.</summary>
    public void Notice(string message) => _sink(message);

    /// <summary>#10807: true once a corrected daily copy lock release failed on this run, which closes the session
    /// (<see cref="RollupBackfill.ReleaseCopyLockAsync"/>). A caller that finds its session closed afterwards reads this to tell that
    /// cause (#10645) from a session another failure broke. No other exception's type or code says it.</summary>
    public bool CopyLockReleaseFailed { get; private set; }

    /// <summary>#10807: <see cref="Notice"/> for a failed copy lock release, which also sets <see cref="CopyLockReleaseFailed"/>
    /// first, so a sink that throws cannot hide the cause.</summary>
    internal void CopyLockReleaseFailure(string message)
    {
        CopyLockReleaseFailed = true;
        _sink(message);
    }

    /// <summary>Records that this store cannot take the option, and tells the operator — once, however many
    /// slices and rollups follow.</summary>
    public void OptionsUnavailable(string message)
    {
        OptionsSupported = false;

        if (_disclosed)
        {
            return;
        }

        _disclosed = true;
        _sink(message);
    }
}

/// <summary>One rollup to backfill: the view, the RAW table whose oldest row is the coverage target, the source
/// it converges to, whether it reads another rollup rather than raw (which orders the run), and its own bucket
/// width — a SEPARATE fact since #1849, when <c>query_store_stats_corrected_hourly</c> became the first
/// hierarchical rollup that is not a daily. See <see cref="RollupBackfill.Targets"/>.</summary>
public sealed record RollupBackfillTarget(
    string View, string RawTable, string Source, string SourceTimeColumn, bool IsHierarchical, TimeSpan BucketWidth);

/// <summary>What a slice or repair refresh did (#10692). <see cref="SkippedBelowFloor"/> is the Query Store corrected daily's refresh floor
/// when the floor moved the range's start to or past its end, so nothing was refreshed. It is null when the refresh ran. It is
/// <see cref="DateTime.MaxValue"/> for a rollup whose source holds no row at all (the interval daily or the day-grain daily over an empty
/// source), which is no date a caller should print. It is the day after the partial day D for a day-grain daily range that lies wholly inside
/// D (#10720), and a range whose lock retry read a floor past its end is a skip at that floor. <see cref="RefreshedFrom"/> is the start the
/// refresh ran from after the floor clamped it (the range's own start when no clamp applied, the day after D when the day-grain daily's
/// split ran only the part past D), so a caller reports the bounds it actually refreshed.</summary>
public sealed record RefreshResult(
    DateTime? CoverageFloor, DateTime? SkippedBelowFloor, DateTime? RefreshedFrom = null, IReadOnlyList<DateTime>? SkippedDays = null)
{
    /// <summary>True when the floor left nothing to refresh.</summary>
    public bool Skipped => SkippedBelowFloor is not null;

    /// <summary>The days of a day-grain daily range the refresh left as they were because the interval daily holds them in part (#10720,
    /// #10775), oldest first. Empty for every other view.</summary>
    public IReadOnlyList<DateTime> LeftAloneDays => SkippedDays ?? Array.Empty<DateTime>();

    /// <summary>Why nothing ran, for a log line (#10804 review): the partial day when the range was only that day (the skip's floor is the day
    /// after it), otherwise the refresh floor (<see cref="RollupBackfill.FloorSkipReason"/>). Call it for a skipped result.</summary>
    public string SkipReason
        => SkippedBelowFloor is DateTime floor && LeftAloneDays.Count > 0 && floor == LeftAloneDays[^1].AddDays(1)
            ? $"the interval daily or the interval hourly holds only part of {string.Join(", ", LeftAloneDays.Select(day => day.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture)))}, which the day-grain daily keeps as {(LeftAloneDays.Count == 1 ? "it is" : "they are")}"
            : RollupBackfill.FloorSkipReason(SkippedBelowFloor!.Value);
}

/// <summary>A refresh of the Query Store corrected daily found the corrected daily copy's lock held (#10227), so nothing was refreshed.
/// A lock wait, not a failure: the rebuilt-rollup refill counts it as a lock deferral (#10335).</summary>
public sealed class QueryStoreDailyCopyLockHeldException(string message) : InvalidOperationException(message);

/// <summary>One rollup's measured state (<see cref="RollupBackfill.ProbeSql"/>).</summary>
public sealed record RollupBackfillProbe(
    DateTime? SourceOldestUtc, DateTime? CoverageOldestUtc, long MaterializedBuckets, long MaterializedBytes);

/// <summary>
/// What one rollup's backfill will do: the window, its size in buckets and slices, and the disk it is estimated
/// to cost. <see cref="IsComplete"/> means there is nothing to do and <see cref="SkipReason"/> says why — which
/// is the normal outcome on a fresh store and on every re-run after a successful pass.
/// </summary>
public sealed record RollupBackfillPlan(
    string View,
    DateTime FromUtc,
    DateTime ToUtc,
    long BucketsToAdd,
    long Slices,
    long EstimatedBytes,
    bool Calibrated,
    bool IsComplete,
    string? SkipReason,
    string? Refusal = null)
{
    public static RollupBackfillPlan Complete(string view, string reason) =>
        new(view, default, default, 0, 0, 0, Calibrated: true, IsComplete: true, SkipReason: reason);

    /// <summary>
    /// A plan the store's own data makes nonsense of — today, a source timestamp so old that the span is
    /// corruption rather than history. Distinct from <see cref="Complete"/> on purpose: "nothing to do" is a
    /// success an operator can ignore, this is a REFUSAL that names a row someone has to go and look at, and
    /// collapsing the two would bury it in the [OK] lines.
    /// </summary>
    public static RollupBackfillPlan Absurd(string view, string refusal) =>
        new(view, default, default, 0, 0, 0, Calibrated: true, IsComplete: true, SkipReason: null, Refusal: refusal);

    /// <summary>Human size for the estimate, e.g. "12.4 GB".</summary>
    public string EstimatedSize => FormatBytes(EstimatedBytes);

    /// <summary>Bytes as a human-readable size. Binary units, one decimal, invariant — this goes into operator
    /// output and a refusal message, so it must not vary with the machine's locale.</summary>
    public static string FormatBytes(long bytes)
    {
        string[] units = { "B", "KB", "MB", "GB", "TB" };
        double value = bytes;
        var unit = 0;
        while (value >= 1024 && unit < units.Length - 1)
        {
            value /= 1024;
            unit++;
        }

        return string.Create(CultureInfo.InvariantCulture, $"{value:0.#} {units[unit]}");
    }
}
