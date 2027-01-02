/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The 7-day baseline of the Query Store regressions read, from per-day totals in <c>collect.plan_regression_daily</c>
/// (#5506, #5448). Valid whole days come from the totals and the rest live, split on the day of <c>last_execution_time</c>.
/// <para>Regular executions set the cost gate. Aborted and Exception runs are read live and flag on their own rate
/// (#5506, #6781).</para>
/// </summary>
public static class QueryStoreRegressionBaseline
{
    /// <summary>The cost gate (#5506 keeps today's): a query qualifies for <c>cost</c> when its Regular CPU per execution is
    /// more than this percent above its baseline.</summary>
    public const int CostGatePercent = PerformanceMonitor.Common.QueryStoreRegressionRules.CostGatePercent;

    /// <summary>#6781: a cost row must also add at least this many ms of CPU over the recent window
    /// (<see cref="PerformanceMonitor.Common.QueryStoreRegressionRules.CostMinAddedCpuMs"/>).</summary>
    public const int CostMinAddedCpuMs = PerformanceMonitor.Common.QueryStoreRegressionRules.CostMinAddedCpuMs;

    /// <summary>A rise in timeouts or errors qualifies when the recent per-hour rate is at least this many times the baseline's
    /// (#5506). A nonzero recent rate where the baseline had none qualifies whatever the multiple.</summary>
    public const int FailureRateMultiple = PerformanceMonitor.Common.QueryStoreRegressionRules.FailureRateMultiple;

    /// <summary>A rise in timeouts or errors needs at least this many such runs in the recent window (#5506), so one stray
    /// timeout on a quiet query does not flag it.</summary>
    public const int FailureMinRecentRuns = PerformanceMonitor.Common.QueryStoreRegressionRules.FailureMinRecentRuns;

    /// <summary>A timeouts-only or errors-only row is HIGH when its rate is at least this many times the baseline's (or the
    /// baseline had none), MEDIUM otherwise (#5506). Cost rows keep the duration bands; a failure row never gets CRITICAL,
    /// which stays the band of a duration more than doubled.</summary>
    public const int FailureHighMultiple = PerformanceMonitor.Common.QueryStoreRegressionRules.FailureHighMultiple;

    /// <summary>Rows with no cost rise (timeouts or errors only) may take at most this share of the row cap, as
    /// <c>cap / FailureShareDivisor</c>, so a flood of error rows cannot push every cost row past the cap (#5506). Cost rows
    /// take the rest, and either side takes what the other leaves free.</summary>
    public const int FailureShareDivisor = PerformanceMonitor.Common.QueryStoreRegressionRules.FailureShareDivisor;

    /// <summary>The partial index predicate and the read's predicate for the rows that are not Regular (#5506). The same text
    /// in both places lets the planner match the read to the background partial index
    /// (<see cref="QueryStoreBackgroundIndexes.WideNonRegularFirstExec"/>). Keep it in step with that spec's <c>IndexDefinition</c>.</summary>
    public const string NonRegularPredicate = "execution_type_desc <> 'Regular'";

    /// <summary>
    /// What <see cref="ResolveAsync"/> decided. <see cref="LowEnd"/> (exclusive) and <see cref="HighStart"/> (inclusive)
    /// bound the live half's <c>first_execution_time</c> ranges. With no run day both are the window start.
    /// </summary>
    public sealed record Plan(DateOnly[] RunDays, DateTime LowEnd, DateTime HighStart)
    {
        /// <summary>How many days came from the daily totals.</summary>
        public int BuiltDayCount => RunDays.Length;

        /// <summary>The table arms' three Regular arms read <c>query_store_interval_latest</c> instead of the wide table
        /// (#5506, <see cref="LatestCoversRegularArms"/>). False on every fallback, so the arms read the wide table as before.</summary>
        public bool RegularFromLatest { get; init; }

        /// <summary>The recent window's days read from the daily totals (#5506): one run of consecutive whole built days, then,
        /// when <see cref="RecentPartialThrough"/> is set, the partial day that watermark lies in (#9606), always the last entry.
        /// Empty by default and on every fallback, so the recent arm reads every row live.</summary>
        public DateOnly[] RecentDays { get; init; } = Array.Empty<DateOnly>();

        /// <summary>
        /// The watermark of the partial last recent day (#9606): its totals hold rows whose <c>first_execution_time</c> is below
        /// it and the rest are read live. Null when every recent day is a whole build.
        /// </summary>
        public DateTime? RecentPartialThrough { get; init; }

        /// <summary>The recent arm's live low range is <c>first_execution_time &lt; RecentLowEnd</c>: the first recent day's
        /// midnight. Bound only when <see cref="RecentDays"/> is not empty.</summary>
        public DateTime RecentLowEnd { get; init; }

        /// <summary>The recent arm's live high range is <c>first_execution_time &gt;= RecentHighStart</c>: the last recent day's
        /// midnight, raised by <see cref="WithMeasuredHighStart"/> to the next midnight minus the measured margin, and never
        /// above <see cref="RecentPartialThrough"/>, where the partial day's live rows begin. Bound only when
        /// <see cref="RecentDays"/> is not empty.</summary>
        public DateTime RecentHighStart { get; init; }

        /// <summary>
        /// The start of the hours the read holds (#6750), reported as <c>effective_start</c>. Only the <c>windows</c> CTE uses
        /// it, row filters keep the baseline start. Null on a hand-built plan, and callers bind the row-filter start.
        /// </summary>
        public DateTime? HoursHeldStart { get; init; }

        /// <summary>The start of the hours the FAILURE arm (<c>nonregular_rows</c>) holds (#6750), the value of
        /// <see cref="FailureHoursHeldStartToken"/>. Null keeps <see cref="HoursHeldStart"/>: on the raw path both arms read one
        /// table, so they hold the same hours.</summary>
        public DateTime? FailureHoursHeldStart { get; init; }

        /// <summary>The cost (Regular) baseline start the plan was chosen from, when <see cref="ResolveAsync"/> moved it down to
        /// the baseline's first midnight (#6750, <see cref="ExtendToBuiltFirstDay"/>). Null when it kept the start it was given.
        /// The table readers apply it to their spans with <see cref="WithPlanStart"/>, so the binds, the hours held and
        /// <c>cost_baseline_start</c> follow it.</summary>
        public DateTime? RegularStart { get; init; }

        /// <summary>
        /// #11220: starts of the whole 4-day blocks (<see cref="PlanRegressionBlock"/>) the baseline arm reads instead of daily
        /// rows. Their days stay in <see cref="RunDays"/>, so the live half still leaves them out.
        /// </summary>
        public DateOnly[] RunBlocks { get; init; } = Array.Empty<DateOnly>();

        /// <summary>#11220: the days of <see cref="RunDays"/> no block in <see cref="RunBlocks"/> covers, the days the baseline arm reads from <c>plan_regression_daily</c>
        /// when it takes a block. Empty when <see cref="RunBlocks"/> is.</summary>
        public DateOnly[] RunLooseDays { get; init; } = Array.Empty<DateOnly>();

        /// <summary>#11220: <see cref="RunBlocks"/> for the recent arm, over <see cref="RecentDays"/>. A partial last day is never in a block.</summary>
        public DateOnly[] RecentBlocks { get; init; } = Array.Empty<DateOnly>();

        /// <summary>#11220: <see cref="RunLooseDays"/> for the recent arm, over <see cref="RecentDays"/>.</summary>
        public DateOnly[] RecentLooseDays { get; init; } = Array.Empty<DateOnly>();

        /// <summary>
        /// #11358: an as-of window's first partial day, set when the recent arm reads it from that day's build less what the
        /// baseline's live ranges read (<see cref="ChooseFirstDayCut"/>). Null keeps the recent arm's live low range.
        /// </summary>
        public DateOnly? FirstDayCut { get; init; }

        /// <summary>#11358: with <see cref="FirstDayCut"/>, the recent arm's live low range starts here (<c>first_execution_time &gt;= FirstDayLowStart</c>): the first recent
        /// day's midnight on the UTC day grid, that midnight less the live floor otherwise (<see cref="WithMeasuredHighStart"/>). Until then the widest floor,
        /// the whole <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>.</summary>
        public DateTime FirstDayLowStart { get; init; }
    }

    /// <summary>
    /// Where each arm of the table read starts (#6750). Only the wide table holds <c>nonregular_rows</c>, so it has its own
    /// start. <see cref="BaselineDay"/> is set only when latest's floor raised the Regular start, so a built day can lower it.
    /// </summary>
    public sealed record ArmSpans(
        DateTime RegularStart,
        QueryStoreIntervalWide.WideStartBound RegularBound,
        DateTime FailureStart,
        QueryStoreIntervalWide.WideStartBound FailureBound,
        bool RegularFromLatestAllowed,
        DateTime? LatestFloor)
    {
        /// <summary>The requested baseline start rounded down to midnight, where the built first day may serve the cost
        /// baseline (#6750). Null on every other path.</summary>
        public DateTime? BaselineDay { get; init; }
    }

    /// <summary>
    /// The exact start of each arm (#6750). Raw, <c>query_store_interval_latest</c> (Regular) and the wide table (Aborted,
    /// Exception) keep different spans, so the arms must not all bind raw's floor. Where latest cannot serve, or the wide
    /// table reaches further, the Regular arms read the wide table. A fault propagates so the caller falls back to raw.
    /// </summary>
    public static async Task<ArmSpans> ResolveSpansAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime baselineStart, QueryStoreIntervalWide.WideReadPlan wide,
        int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken)
    {
        baselineStart = DateTime.SpecifyKind(baselineStart, DateTimeKind.Unspecified);
        DateTime? filledSince;
        bool hasPending;
        await using (var inputs = new NpgsqlCommand(QueryStoreIntervalLatest.ReadSourceInputsSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            inputs.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = serverId });
            await using var reader = await inputs.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            filledSince = reader.IsDBNull(0) ? null : reader.GetDateTime(0);
            hasPending = reader.GetBoolean(1);
        }

        DateTime? latestFloor;
        await using (var floor = new NpgsqlCommand(QueryStoreIntervalLatest.PlainTableFloorSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            floor.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = serverId });
            latestFloor = await floor.ExecuteScalarAsync(cancellationToken) as DateTime?;
        }

        var clamp = DateTime.SpecifyKind(wide.ClampedStart, DateTimeKind.Unspecified);
        var failureStart = DateTime.SpecifyKind(wide.ReadStart, DateTimeKind.Unspecified);
        var wideOnly = new ArmSpans(failureStart, wide.StartBound, failureStart, wide.StartBound, false, latestFloor);
        if (clamp <= baselineStart)
        {
            /* Raw holds the whole baseline: every arm starts at the baseline start, as before #6750. */
            return new ArmSpans(clamp, wide.StartBound, failureStart, wide.StartBound, true, latestFloor);
        }

        if (hasPending || filledSince is not DateTime f)
        {
            return wideOnly;
        }

        var regularStart = clamp;
        var regularBound = QueryStoreIntervalWide.WideStartBound.RawFloor;
        var ownFloor = latestFloor;
        if (ownFloor is DateTime own && QueryStoreIntervalWide.OwnFloorRaisesYoungStart(clamp, baselineStart.Date, f, own))
        {
            await using var shared = new NpgsqlCommand(QueryStoreIntervalLatest.PlainTableFloorAllServersSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
            await using var reader = await shared.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            latestFloor = QueryStoreIntervalWide.PurgeCutoffBound(f, own, reader.IsDBNull(0) ? null : reader.GetDateTime(0), reader.GetDateTime(1), QueryStoreIntervalPartitions.Latest.HorizonDays);
        }

        var below = QueryStoreIntervalWide.ExactBelowFloorStart(clamp, baselineStart.Date, f, latestFloor);
        if (below is { } b && ownFloor is DateTime lf)
        {
            var verdict = await QueryStoreIntervalWide.CadenceAllowsAsync(
                connection, serverId, lf, f, commandTimeoutSeconds, logger, cancellationToken, QueryStoreIntervalLatest.TableName, inTransaction: true);
            if (verdict == QueryStoreIntervalWide.BelowFloorVerdict.Allowed)
            {
                regularStart = b.Start;
                regularBound = b.Bound;
            }
            else
            {
                regularBound = verdict == QueryStoreIntervalWide.BelowFloorVerdict.LogNotYetCovering
                    ? QueryStoreIntervalWide.WideStartBound.RawFloorLogNotYetCovering
                    : QueryStoreIntervalWide.WideStartBound.RawFloorSlowCadence;
            }
        }

        if (!LatestCoversRegularArms(f, hasPending, latestFloor, regularStart) || regularStart > failureStart)
        {
            return wideOnly;
        }

        logger?.LogDebug(
            "#6750 regressions spans for server {ServerId}: Regular arms from {RegularStart:o} on latest ({RegularBound}), failure arm from {FailureStart:o} ({FailureBound})",
            serverId, regularStart, regularBound, failureStart, wide.StartBound);
        /* #6750: a start from latest's floor that lies inside the baseline's first day may still move down to its midnight, where
           the built totals of that day serve it (ResolveAsync, ExtendToBuiltFirstDay). */
        var baselineDay = regularBound == QueryStoreIntervalWide.WideStartBound.TablePurgeEdge && regularStart > baselineStart.Date
                ? baselineStart.Date
                : (DateTime?)null;
        return new ArmSpans(regularStart, regularBound, failureStart, wide.StartBound, true, latestFloor) { BaselineDay = baselineDay };
    }

    /// <summary>
    /// <paramref name="spans"/> with the cost start <see cref="ResolveAsync"/> chose (#6750). The as-of edge-margin lookup
    /// runs earlier, from the lowest start the plan can choose, because a later start would trust a margin this one would not.
    /// </summary>
    public static ArmSpans WithPlanStart(ArmSpans spans, Plan plan) =>
        plan.RegularStart is DateTime start && start != spans.RegularStart ? spans with { RegularStart = start } : spans;

    /// <summary>
    /// <paramref name="plan"/> with <see cref="Plan.HoursHeldStart"/> set to the later of <paramref name="planStart"/> and
    /// this server's <paramref name="dataStart"/>, the reported <c>effective_start</c> (#6750).
    /// </summary>
    public static Plan WithHoursHeldStart(Plan plan, DateTime planStart, DateTime? dataStart) =>
        plan with { HoursHeldStart = dataStart is DateTime data && data > planStart ? data : planStart };

    /// <summary>
    /// Sets each arm's hours held (#6750). An arm starting below raw's floor (<paramref name="clamp"/>) has proven history
    /// from its own start, so capping it at raw's <paramref name="dataStart"/> would shrink the divisor and overstate
    /// failure rates.
    /// </summary>
    public static Plan WithArmStarts(Plan plan, ArmSpans spans, DateTime clamp, DateTime? dataStart)
    {
        var at = DateTime.SpecifyKind(clamp, DateTimeKind.Unspecified);
        DateTime Held(DateTime armStart) => armStart < at ? armStart : dataStart is DateTime d && d > armStart ? d : armStart;
        return plan with { HoursHeldStart = Held(spans.RegularStart), FailureHoursHeldStart = Held(spans.FailureStart) };
    }

    /// <summary>Whether the plan's statement reads the recent window's days from the daily totals: latest arms and at least one
    /// recent day (#5506). Both readers pick the SQL text and bind the three extra parameters on this one answer.</summary>
    public static bool ReadsRecentDays(Plan plan) => plan.RegularFromLatest && plan.RecentDays.Length > 0;

    /// <summary>#11220: whether the baseline arm's statement reads whole blocks beside its loose days (<see cref="Plan.RunBlocks"/>). Both readers pick the
    /// SQL text and bind the block parameters (<see cref="AddBlockParameters"/>) on this one answer.</summary>
    public static bool TakesRunBlocks(Plan plan) => plan.BuiltDayCount > 0 && plan.RunBlocks.Length > 0;

    /// <summary>#11220: whether the recent arm's statement reads whole blocks beside its loose days (<see cref="Plan.RecentBlocks"/>). Only the recent-days form has such an arm.</summary>
    public static bool TakesRecentBlocks(Plan plan) => ReadsRecentDays(plan) && plan.RecentBlocks.Length > 0;

    /// <summary>#11358: whether the plan's recent arm reads the window's first partial day by the cut (<see cref="Plan.FirstDayCut"/>). It needs the recent-days form, whose
    /// recent arm it replaces a part of.</summary>
    public static bool CutsFirstDay(Plan plan) => ReadsRecentDays(plan) && plan.FirstDayCut is not null;

    /// <summary>#11358: the references of the first-day cut's two parameters (the day, then the low range's start), numbered from <paramref name="firstFree"/>
    /// after the block parameters <see cref="BlockParameterReferences"/> numbers, in the order <see cref="AddBlockParameters"/> binds them. Null where the plan takes no cut.</summary>
    public static (string? Day, string? LowStart) FirstDayParameterReferences(int firstFree, bool runBlocks, bool recentBlocks, bool cutsFirstDay)
    {
        if (!cutsFirstDay)
        {
            return (null, null);
        }

        var day = firstFree + (runBlocks ? 2 : 0) + (recentBlocks ? 2 : 0);
        return ("$" + day.ToString(System.Globalization.CultureInfo.InvariantCulture), "$" + (day + 1).ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    /// <summary>
    /// #11220: parameter references for the block tokens, numbered from <paramref name="firstFree"/> in the order
    /// <see cref="AddBlockParameters"/> binds them. Null where an arm takes none.
    /// </summary>
    public static (string? RunLoose, string? RunBlocks, string? RecentLoose, string? RecentBlocks) BlockParameterReferences(
        int firstFree, bool runBlocks, bool recentBlocks)
    {
        static string Ref(int number) => "$" + number.ToString(System.Globalization.CultureInfo.InvariantCulture);
        var next = firstFree;
        string? runLoose = null, runBlockRef = null, recentLoose = null, recentBlockRef = null;
        if (runBlocks)
        {
            runLoose = Ref(next);
            runBlockRef = Ref(next + 1);
            next += 2;
        }

        if (recentBlocks)
        {
            recentLoose = Ref(next);
            recentBlockRef = Ref(next + 1);
        }

        return (runLoose, runBlockRef, recentLoose, recentBlockRef);
    }

    /// <summary>
    /// #11358: where the read's edge-margin lookup starts: the lowest start the plan can choose for any arm, the lower of the two arm starts and
    /// <see cref="ArmSpans.BaselineDay"/> (the Regular start moves down to it when the built first day serves the baseline).
    /// The lookup's trust test is relative to its start, so a later start could trust a measured margin the plan's own start would not.
    /// </summary>
    public static DateTime EdgeMarginLookupStart(ArmSpans spans)
    {
        var start = spans.RegularStart < spans.FailureStart ? spans.RegularStart : spans.FailureStart;
        return spans.BaselineDay is DateTime baselineDay && baselineDay < start ? baselineDay : start;
    }

    /// <summary>#11220: binds the block parameters <see cref="BlockParameterReferences"/> numbers, after the twin's fixed ones: the baseline arm's loose days and
    /// block starts, then the recent arm's, each pair only where <see cref="TakesRunBlocks"/> or <see cref="TakesRecentBlocks"/> holds.</summary>
    public static void AddBlockParameters(NpgsqlCommand command, Plan plan)
    {
        ArgumentNullException.ThrowIfNull(command);
        ArgumentNullException.ThrowIfNull(plan);

        const NpgsqlTypes.NpgsqlDbType dateArray = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Date;
        if (TakesRunBlocks(plan))
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = dateArray, Value = plan.RunLooseDays });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = dateArray, Value = plan.RunBlocks });
        }

        if (TakesRecentBlocks(plan))
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = dateArray, Value = plan.RecentLooseDays });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = dateArray, Value = plan.RecentBlocks });
        }

        /* #11358: the first-day cut's day and low start follow the blocks. */
        if (CutsFirstDay(plan) && plan.FirstDayCut is DateOnly day)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Date, Value = day });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(plan.FirstDayLowStart, DateTimeKind.Unspecified) });
        }
    }

    /// <summary>
    /// #11220: adds the whole 4-day blocks each arm may read. An arm takes a block only when all four days are in its day
    /// list, never an open day. Covered days stay in <see cref="Plan.RunDays"/> and <see cref="Plan.RecentDays"/>.
    /// </summary>
    internal static Plan WithBlocks(Plan plan, IReadOnlyCollection<DateOnly> validBlocks)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentNullException.ThrowIfNull(validBlocks);

        if (validBlocks.Count == 0)
        {
            return plan;
        }

        var run = PlanRegressionBlock.Select(plan.RunDays.Select(d => new PlanRegressionDaily.BuiltDay(d, null)).ToList(), validBlocks);
        var last = plan.RecentDays.Length - 1;
        var recent = PlanRegressionBlock.Select(
            plan.RecentDays.Select((d, i) => new PlanRegressionDaily.BuiltDay(d, i == last ? plan.RecentPartialThrough : null)).ToList(), validBlocks);
        return plan with
        {
            RunBlocks = run.Blocks.ToArray(),
            RunLooseDays = run.Blocks.Count > 0 ? run.Days.ToArray() : Array.Empty<DateOnly>(),
            RecentBlocks = recent.Blocks.ToArray(),
            RecentLooseDays = recent.Blocks.Count > 0 ? recent.Days.ToArray() : Array.Empty<DateOnly>(),
        };
    }

    /// <summary>
    /// #11220: reads the valid blocks inside a savepoint, so a missing block table or a failed read answers none.
    /// </summary>
    private static async Task<Plan> TakeBlocksAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, Plan plan, int commandTimeoutSeconds, ILogger? logger,
        CancellationToken cancellationToken)
    {
        var first = plan.RunDays.Concat(plan.RecentDays).Select(d => (DateOnly?)d).Min();
        if (first is not DateOnly floor)
        {
            return plan;
        }

        var valid = await PlanRegressionBlock.ReadValidBlocksAsync(
            connection, transaction, serverId, floor.ToDateTime(TimeOnly.MinValue), commandTimeoutSeconds, logger,
            ex => ex is OperationCanceledException, cancellationToken);
        return WithBlocks(plan, valid);
    }

    /// <summary>
    /// Whether the Regular arms may read <c>query_store_interval_latest</c> (#5506): filled since at or before
    /// <paramref name="baselineStart"/>, no pending batch, and floor a purge margin before it, since retention drops whole
    /// days of <c>first_execution_time</c> (#6750). A null floor passes.
    /// </summary>
    public static bool LatestCoversRegularArms(DateTime? filledSince, bool hasPending, DateTime? latestFloor, DateTime baselineStart)
    {
        var start = DateTime.SpecifyKind(baselineStart, DateTimeKind.Unspecified);
        return !hasPending && filledSince is DateTime f && f <= start
            && (latestFloor is not DateTime h || h + QueryStoreIntervalWide.PurgeEdgeMargin <= start);
    }

    /// <summary>
    /// Raises the high live range's start to the next midnight minus <paramref name="edgeMargin"/> (#5506), latest form only,
    /// since on the wide form the narrower range picks a slower index scan. <paramref name="onUtcDayGrid"/> (#11220, from
    /// <see cref="ShowsUtcDayGridAsync"/>) starts it at midnight, because no interval then straddles a UTC midnight.
    /// </summary>
    public static Plan WithMeasuredHighStart(Plan plan, TimeSpan edgeMargin, bool onUtcDayGrid = false)
    {
        if (!plan.RegularFromLatest)
        {
            return plan;
        }

        if (plan.BuiltDayCount > 0)
        {
            var raised = onUtcDayGrid ? plan.HighStart.AddDays(1) : plan.HighStart.AddDays(1) - edgeMargin;
            if (raised > plan.HighStart)
            {
                plan = plan with { HighStart = raised };
            }
        }

        /* The recent arm's high range, by the same argument: a row of it has its last execution at or after the last recent
           day's next midnight, and its first execution within one interval before that. */
        if (plan.RecentDays.Length > 0)
        {
            var raised = onUtcDayGrid ? plan.RecentHighStart.AddDays(1) : plan.RecentHighStart.AddDays(1) - edgeMargin;
            /* #9606: a partial last day keeps its rows from the watermark on live, so the range never starts above it. The
               watermark is after that day's midnight, so the range still starts at or after the low range's end. */
            if (plan.RecentPartialThrough is DateTime through && raised > through)
            {
                raised = through;
            }

            if (raised > plan.RecentHighStart)
            {
                plan = plan with { RecentHighStart = raised };
            }

            /* #11358: the first-day cut's low range starts at the first recent day's midnight on the grid, and that midnight less the live floor
               (rounded up to whole minutes, as WithLiveFloor writes it) off it, where the rows of the day before may straddle the midnight. */
            if (plan.FirstDayCut is not null)
            {
                var floor = onUtcDayGrid ? TimeSpan.Zero : TimeSpan.FromMinutes(Math.Ceiling(Math.Min(edgeMargin.TotalMinutes, QueryStoreIntervalWide.PurgeEdgeMargin.TotalMinutes)));
                plan = plan with { FirstDayLowStart = plan.RecentLowEnd - floor };
            }
        }

        return plan;
    }

    /// <summary>
    /// #11220: whether the server's own rows show the UTC day grid <see cref="WithMeasuredHighStart"/> needs: every raised
    /// range has a row whose <c>interval_start_time_utc</c> is a whole number of lengths after midnight. The grid is
    /// observed, not documented. Latest has no interval start, so the wide table is read.
    /// </summary>
    public static async Task<bool> ShowsUtcDayGridAsync(
        NpgsqlConnection connection, NpgsqlTransaction? transaction, int serverId, Plan plan, TimeSpan edgeMargin, TimeSpan intervalLength, bool onUtcDayGrid,
        int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        if (!onUtcDayGrid || !plan.RegularFromLatest || intervalLength <= TimeSpan.Zero)
        {
            return false;
        }

        var onGrid = WithMeasuredHighStart(plan, edgeMargin, onUtcDayGrid: true);
        var withMargin = WithMeasuredHighStart(plan, edgeMargin);
        var starts = new List<DateTime>();
        if (onGrid.HighStart > withMargin.HighStart)
        {
            starts.Add(DateTime.SpecifyKind(onGrid.HighStart, DateTimeKind.Unspecified));
        }

        if (onGrid.RecentHighStart > withMargin.RecentHighStart)
        {
            starts.Add(DateTime.SpecifyKind(onGrid.RecentHighStart, DateTimeKind.Unspecified));
        }

        if (starts.Count == 0)
        {
            return false;
        }

        const string Sql = @"
SELECT COALESCE(bool_and(c.shows_grid), false)
FROM unnest($2::timestamp[]) AS m(start)
CROSS JOIN LATERAL
(
    SELECT COUNT(*) > 0
           AND COUNT(*) = COUNT(*) FILTER
           (
               WHERE s.interval_start_time_utc IS NOT NULL
               AND   MOD(CAST(EXTRACT(EPOCH FROM s.interval_start_time_utc - date_trunc('day', s.interval_start_time_utc)) AS bigint), $3) = 0
           ) AS shows_grid
    FROM
    (
        SELECT w.interval_start_time_utc
        FROM collect.query_store_interval_wide AS w
        WHERE w.server_id = $1
        AND   w.first_execution_time >= m.start
        ORDER BY w.first_execution_time
        LIMIT 32
    ) AS s
) AS c";

        await using var command = new NpgsqlCommand(Sql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Timestamp, Value = starts.ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, Value = (long)intervalLength.TotalSeconds });
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    /// <summary>
    /// #11220: the live arms' <c>first_execution_time</c> floor, written in seconds so its text differs from
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/> and only <see cref="WithLiveFloor"/> rewrites it.
    /// </summary>
    public static readonly string LiveFloorMarginSql =
        $"interval '{(long)Math.Ceiling(QueryStoreIntervalWide.PurgeEdgeMargin.TotalMinutes) * 60} seconds'";

    /// <summary>
    /// #11220: how far below an edge the live arms read <c>first_execution_time</c>. A row's executions lie inside one
    /// interval, so the server's longest interval is enough. A span of a day or more keeps the full purge margin.
    /// </summary>
    public static TimeSpan LiveFloorFor(TimeSpan longestSpan) =>
        longestSpan < QueryStoreIntervalWide.IntervalSpanMargin ? longestSpan : QueryStoreIntervalWide.PurgeEdgeMargin;

    /// <summary>#11220: <paramref name="sql"/> with the live arms' floor (<see cref="LiveFloorMarginSql"/>) written as <paramref name="floor"/>
    /// (<see cref="LiveFloorFor"/>), rounded up to whole minutes so it is never shorter than the span. A floor at or above
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/> leaves the text as it is. The as-of probe's margin is not touched.</summary>
    public static string WithLiveFloor(string sql, TimeSpan floor) =>
        floor < QueryStoreIntervalWide.PurgeEdgeMargin
            ? sql.Replace(LiveFloorMarginSql, QueryStoreIntervalWide.EdgeMarginSqlFor(floor), StringComparison.Ordinal)
            : sql;

    /// <summary>The plan that reads nothing from the daily totals: the whole baseline is live.</summary>
    public static Plan AllLive(DateTime windowStart) =>
        new(Array.Empty<DateOnly>(), DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified), DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified));

    /// <summary>
    /// Picks the run days: whole valid builds inside the baseline, the longest consecutive run (the later on a tie). Runs in
    /// a savepoint, so a fault leaves the all-live plan. A pending batch reads every day live, because a day can read valid
    /// while latest missed a late batch (#5506). On the raw arm, days below raw's floor are never taken from the totals.
    /// </summary>
    public static async Task<Plan> ResolveAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime baselineStart, DateTime windowStart,
        int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken, bool clampToRawFloor = false, DateTime? windowEnd = null,
        ArmSpans? spans = null, bool anchored = false, TimeSpan? asOfWholeMargin = null, bool takeBlocks = false)
    {
        const string savepoint = "qs_regression_built_days";
        List<PlanRegressionDaily.BuiltDay> built;
        bool regularFromLatest;
        var recentAllowed = false;
        await transaction.SaveAsync(savepoint, cancellationToken);
        try
        {
            DateTime? filledSince;
            bool hasPending;
            bool hasTimescale;
            await using (var inputs = new NpgsqlCommand(QueryStoreIntervalLatest.ReadSourceInputsSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
            {
                inputs.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = serverId });
                await using var reader = await inputs.ExecuteReaderAsync(cancellationToken);
                await reader.ReadAsync(cancellationToken);
                filledSince = reader.IsDBNull(0) ? null : reader.GetDateTime(0);
                hasPending = reader.GetBoolean(1);
                hasTimescale = reader.GetBoolean(2);
            }

            if (hasPending)
            {
                logger?.LogDebug("#5506 regressions read: server {ServerId} has a pending interval_latest batch, so its baseline is read live", serverId);
                return AllLive(windowStart);
            }

            /* Decided on the start the caller passed (the wide gate's clamp on the table arm), before any raw clamp below:
               the raw arm reads no latest rows. */
            /* #6750: the latest floor clause. The table read passes the floor ResolveSpansAsync read (and its verdict); a caller with
               none reads it here, except on the raw arm, which reads no latest rows. */
            var latestFloor = spans?.LatestFloor;
            if (spans is null && !clampToRawFloor)
            {
                await using var floor = new NpgsqlCommand(QueryStoreIntervalLatest.PlainTableFloorSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
                floor.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = serverId });
                latestFloor = await floor.ExecuteScalarAsync(cancellationToken) as DateTime?;
            }

            /* #6750: checked on the start the live arms read from (baselineStart here), not on the built first day's midnight. */
            regularFromLatest = (spans?.RegularFromLatestAllowed ?? true) && LatestCoversRegularArms(filledSince, hasPending, latestFloor, baselineStart);

            /* Read before the built days: that read swallows its own fault, which leaves the transaction aborted. */
            if (anchored && regularFromLatest && !clampToRawFloor && windowEnd is not null)
            {
                /* #11358: an anchored read's end is below applied_through by construction, so that gate would refuse every time. What it
                   guards (a row of a recent day collected after the end) is what ChooseRecentAsOf's margin rules out day by day. */
                recentAllowed = true;
            }
            else if (regularFromLatest && !clampToRawFloor && windowEnd is DateTime end)
            {
                await using var applied = new NpgsqlCommand(QueryStoreIntervalLatest.AppliedThroughSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
                applied.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = serverId });
                recentAllowed = await applied.ExecuteScalarAsync(cancellationToken) is DateTime appliedThrough
                    && DateTime.SpecifyKind(end, DateTimeKind.Unspecified) >= appliedThrough;
            }

            if (clampToRawFloor && hasTimescale)
            {
                await using var floors = new NpgsqlCommand(QueryStoreIntervalLatest.RawChunkFloorSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
                if (await floors.ExecuteScalarAsync(cancellationToken) is DateTime rawFloor && rawFloor > baselineStart)
                {
                    baselineStart = rawFloor;
                }
            }

            /* #6750: from the baseline's first midnight when the built first day may serve it, the same date as before otherwise. */
            var builtFrom = spans?.BaselineDay is DateTime day && day < baselineStart.Date ? day : baselineStart.Date;
            built = await QueryStoreIntervalLatest.ReadBuiltDaysAsync(
                connection, transaction, serverId, builtFrom, commandTimeoutSeconds, logger,
                ex => ex is OperationCanceledException, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "#5506 regressions read: the built-days gate failed for server {ServerId}; reading the baseline live", serverId);
            return AllLive(windowStart);
        }
        finally
        {
            await transaction.RollbackAsync(savepoint, CancellationToken.None);
        }

        /* #6750: the cost baseline may start at its first midnight, from that day's built totals. Only on latest's arms: the
           wide form and the raw arm keep the start they were given. */
        var costStart = baselineStart;
        if (regularFromLatest && !clampToRawFloor && spans?.BaselineDay is DateTime baselineDay)
        {
            costStart = ExtendToBuiltFirstDay(built, baselineDay, baselineStart, windowStart);
        }

        var plan = Choose(built, costStart, windowStart) with { RegularFromLatest = regularFromLatest };
        if (costStart != baselineStart)
        {
            logger?.LogDebug("#6750 regressions read: server {ServerId}'s cost baseline starts at {CostStart:o}, its first day from the daily totals", serverId, costStart);
            plan = plan with { RegularStart = costStart };
        }

        if (recentAllowed && windowEnd is DateTime windowEndValue)
        {
            if (anchored)
            {
                /* #11358: whole days only. A partial (open) day's totals are built from the store as it stands now, and nothing here shows
                   that they equal what the store held at the end. */
                var asOfDays = ChooseRecentAsOf(built, costStart, windowStart, windowEndValue, asOfWholeMargin);
                plan = WithRecentDays(plan, asOfDays);
                if (ChooseFirstDayCut(built, costStart, windowStart, windowEndValue, asOfWholeMargin, asOfDays) is DateOnly firstDay)
                {
                    plan = plan with { FirstDayCut = firstDay, FirstDayLowStart = plan.RecentLowEnd - QueryStoreIntervalWide.PurgeEdgeMargin };
                }
            }
            else
            {
                var recentDays = ChooseRecent(built, costStart, windowStart, windowEndValue);
                plan = WithRecentDays(plan, recentDays, ChooseRecentPartial(built, costStart, windowStart, windowEndValue, recentDays));
            }
        }

        /* #11220: the day lists are final. The raw arm (clampToRawFloor) keeps the daily rows: its text is the fallback's own. */
        return takeBlocks && !clampToRawFloor
            ? await TakeBlocksAsync(connection, transaction, serverId, plan, commandTimeoutSeconds, logger, cancellationToken)
            : plan;
    }

    /// <summary>
    /// #11358: <see cref="ChooseRecent"/> for an as-of read, over days closed by <paramref name="windowEnd"/> minus
    /// <see cref="WholeMarginFor"/>, so no interval collected after the end (<see cref="AsOfLateSetSql"/>) is on them.
    /// </summary>
    internal static DateOnly[] ChooseRecentAsOf(
        IEnumerable<PlanRegressionDaily.BuiltDay> built, DateTime baselineStart, DateTime windowStart, DateTime windowEnd, TimeSpan? measuredMargin = null)
    {
        var wholeBy = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified) - WholeMarginFor(measuredMargin);
        return ChooseRecent(built.Where(b => b.ThroughOrDayEnd <= wholeBy), baselineStart, windowStart, windowEnd);
    }

    /// <summary>
    /// #11358: the window start's date D when an as-of read may take it from D's daily build, else null. D must be partial,
    /// built whole and closed by the margin, D - 1 inside the baseline, and D + 1 the first recent day, or a row spanning
    /// midnight would be in neither half.
    /// </summary>
    internal static DateOnly? ChooseFirstDayCut(
        IEnumerable<PlanRegressionDaily.BuiltDay> built, DateTime baselineStart, DateTime windowStart, DateTime windowEnd, TimeSpan? measuredMargin, DateOnly[] recentDays)
    {
        var start = DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified);
        var midnight = start.Date;
        var firstDay = DateOnly.FromDateTime(midnight);
        var whole = midnight.AddDays(1) <= DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified) - WholeMarginFor(measuredMargin);
        return start > midnight
            && whole
            && midnight.AddDays(-1) >= DateTime.SpecifyKind(baselineStart, DateTimeKind.Unspecified)
            && recentDays.Length > 0 && recentDays[0] == firstDay.AddDays(1)
            && built.Any(b => b.Day == firstDay && b.Through is null)
                ? firstDay
                : null;
    }

    /// <summary>
    /// #11358: the margin <see cref="ChooseRecentAsOf"/> cuts whole days by: the read's <paramref name="measuredMargin"/>,
    /// capped at <see cref="PlanRegressionDaily.AsOfWholeMargin"/>, which also applies when the interval length is not trusted.
    /// </summary>
    public static TimeSpan WholeMarginFor(TimeSpan? measuredMargin) =>
        measuredMargin is TimeSpan measured && measured < PlanRegressionDaily.AsOfWholeMargin ? measured : PlanRegressionDaily.AsOfWholeMargin;

    /// <summary>
    /// The cost baseline's start, moved down to <paramref name="baselineDay"/> when that day's built totals and the run after
    /// it are consecutive whole valid builds (#6750), else <paramref name="regularStart"/>. The build summed latest while it
    /// still held that day, so the 26-hour bound does not apply.
    /// </summary>
    internal static DateTime ExtendToBuiltFirstDay(IEnumerable<PlanRegressionDaily.BuiltDay> built, DateTime baselineDay, DateTime regularStart, DateTime windowStart)
    {
        var day = DateTime.SpecifyKind(baselineDay.Date, DateTimeKind.Unspecified);
        var start = DateTime.SpecifyKind(regularStart, DateTimeKind.Unspecified);
        if (start <= day || start >= day.AddDays(1))
        {
            return regularStart;
        }

        var run = Choose(built, day, windowStart).RunDays;
        return run.Length > 0 && run[0] == DateOnly.FromDateTime(day) ? day : regularStart;
    }

    /// <summary>The selection of <see cref="ResolveAsync"/>, over the built days it read.</summary>
    internal static Plan Choose(IEnumerable<PlanRegressionDaily.BuiltDay> built, DateTime baselineStart, DateTime windowStart)
    {
        var start = DateTime.SpecifyKind(baselineStart, DateTimeKind.Unspecified);
        var end = DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified);
        var run = LongestRun(WholeDays(built)
            .Where(d => d.ToDateTime(TimeOnly.MinValue) >= start && d.ToDateTime(TimeOnly.MinValue).AddDays(1) <= end));
        if (run.Count == 0)
        {
            return AllLive(windowStart);
        }

        var first = DateTime.SpecifyKind(run[0].ToDateTime(TimeOnly.MinValue), DateTimeKind.Unspecified);
        var last = DateTime.SpecifyKind(run[^1].ToDateTime(TimeOnly.MinValue), DateTimeKind.Unspecified);
        /* A row of a day after the run last_execution_time >= (last day + 1), and its first execution is within a day before it
           (BuildDaySql's own bound): first_execution_time >= the last run day's midnight. A row of a day before the run has a
           first execution below the first run day's midnight. */
        return new Plan(run.ToArray(), first, last);
    }

    /// <summary>
    /// The recent days read from the daily totals (#5506): the longest run of whole valid builds in the window, each with
    /// D - 1 at or after <paramref name="baselineStart"/>, since D's build reads <c>collection_time</c> from D - 1.
    /// </summary>
    internal static DateOnly[] ChooseRecent(IEnumerable<PlanRegressionDaily.BuiltDay> built, DateTime baselineStart, DateTime windowStart, DateTime windowEnd)
    {
        var baseline = DateTime.SpecifyKind(baselineStart, DateTimeKind.Unspecified);
        var start = DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified);
        var end = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified);
        var firstMidnight = start == start.Date ? start : start.Date.AddDays(1);
        return LongestRun(WholeDays(built).Where(d =>
        {
            var midnight = d.ToDateTime(TimeOnly.MinValue);
            return midnight >= firstMidnight && midnight.AddDays(1) <= end && midnight.AddDays(-1) >= baseline;
        })).ToArray();
    }

    /// <summary>
    /// The valid partial day the recent arm may read from the totals up to its watermark T (#9606), or null. It must be the day
    /// after <paramref name="recentDays"/>, so the live high range has one start. The live ranges keep its rows only at or
    /// after T, so each row is in one part.
    /// </summary>
    internal static PlanRegressionDaily.BuiltDay? ChooseRecentPartial(
        IEnumerable<PlanRegressionDaily.BuiltDay> built, DateTime baselineStart, DateTime windowStart, DateTime windowEnd, DateOnly[] recentDays)
    {
        var baseline = DateTime.SpecifyKind(baselineStart, DateTimeKind.Unspecified);
        var start = DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified);
        var end = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified);
        var firstMidnight = start == start.Date ? start : start.Date.AddDays(1);
        PlanRegressionDaily.BuiltDay? chosen = null;
        foreach (var candidate in built)
        {
            if (candidate.Through is not DateTime through)
            {
                continue;
            }

            var midnight = candidate.Day.ToDateTime(TimeOnly.MinValue);
            var usable = through > midnight && through < midnight.AddDays(1) && through <= end
                && midnight >= firstMidnight && midnight.AddDays(-1) >= baseline
                && (recentDays.Length == 0 || candidate.Day == recentDays[^1].AddDays(1));
            if (usable && (chosen is not { } best || candidate.Day > best.Day))
            {
                chosen = candidate;
            }
        }

        return chosen;
    }

    /// <summary>The plan with <paramref name="recentDays"/> as its recent days and their live range bounds: the low range ends
    /// at the first day's midnight, the high range starts at the last day's midnight. #9606: <paramref name="partial"/>
    /// (<see cref="ChooseRecentPartial"/>) is added as the last day, with its watermark as <see cref="Plan.RecentPartialThrough"/>, and the
    /// high range starts at that day's midnight until <see cref="WithMeasuredHighStart"/> raises it.</summary>
    internal static Plan WithRecentDays(Plan plan, DateOnly[] recentDays, PlanRegressionDaily.BuiltDay? partial = null)
    {
        DateTime? through = null;
        if (partial is { Through: DateTime watermark } day)
        {
            recentDays = [.. recentDays, day.Day];
            through = DateTime.SpecifyKind(watermark, DateTimeKind.Unspecified);
        }

        return recentDays.Length == 0
            ? plan with { RecentDays = Array.Empty<DateOnly>(), RecentPartialThrough = null }
            : plan with
            {
                RecentDays = recentDays,
                RecentPartialThrough = through,
                RecentLowEnd = DateTime.SpecifyKind(recentDays[0].ToDateTime(TimeOnly.MinValue), DateTimeKind.Unspecified),
                RecentHighStart = DateTime.SpecifyKind(recentDays[^1].ToDateTime(TimeOnly.MinValue), DateTimeKind.Unspecified),
            };
    }

    /// <summary>The whole builds (no watermark), each day once, in order.</summary>
    private static IEnumerable<DateOnly> WholeDays(IEnumerable<PlanRegressionDaily.BuiltDay> built) =>
        built.Where(b => b.Through is null).Select(b => b.Day);

    /// <summary>The longest run of consecutive days among <paramref name="candidates"/> (the later run on a tie), or none.</summary>
    private static List<DateOnly> LongestRun(IEnumerable<DateOnly> candidates)
    {
        var days = candidates.Distinct().OrderBy(d => d).ToList();
        if (days.Count == 0)
        {
            return days;
        }

        var bestFrom = 0;
        var bestLength = 0;
        var runFrom = 0;
        for (var i = 1; i <= days.Count; i++)
        {
            if (i == days.Count || days[i] != days[i - 1].AddDays(1))
            {
                var length = i - runFrom;
                if (length >= bestLength)
                {
                    bestFrom = runFrom;
                    bestLength = length;
                }

                runFrom = i;
            }
        }

        return days.GetRange(bestFrom, bestLength);
    }

    /// <summary>The tokens of the shared statements: the baseline start parameter, the run days (date[]), and the two bounds
    /// of the live half's <c>first_execution_time</c> ranges (timestamp). Each twin binds its own parameter numbers
    /// (<see cref="Bind"/>), because the MCP read has a row cap at $5 and the viewer's does not.</summary>
    public const string BaselineStartToken = "@@B";
    public const string RunDaysToken = "@@DAYS";
    public const string LowEndToken = "@@LOW";
    public const string HighStartToken = "@@HIGH";

    /// <summary>The start of the hours the read holds (#6750), used ONLY by the <c>windows</c> CTE (<c>base_hours</c> and
    /// <c>recent_hours</c>). <see cref="Plan.HoursHeldStart"/> is its value. Every row filter keeps <see cref="BaselineStartToken"/>. Bound right after
    /// the databases left out (MCP <c>$11</c>, viewer <c>$10</c>) so the recent days' parameters follow it with no number unbound.</summary>
    public const string HoursHeldStartToken = "@@HELD";

    /// <summary>The failure arm's baseline start (#6750): <c>nonregular_rows</c>' row filters, on every form (the raw arm binds it to
    /// the same value as <see cref="BaselineStartToken"/>). MCP <c>$12</c>, viewer <c>$11</c>. <see cref="Bind"/> replaces it before
    /// <see cref="BaselineStartToken"/>, whose text it starts with.</summary>
    public const string FailureBaselineStartToken = "@@BF";

    /// <summary>
    /// The table path's work_mem for the regressions statement (#6750). A cold 168 hour read with the full baseline spilled a 97 MB external
    /// merge in the recent arm's sort over the 64 MB default (the mcp and viewer roles set no override). SET LOCAL ends with the read's transaction.
    /// </summary>
    public const string TableReadWorkMemSql = "SET LOCAL work_mem = '256MB'";

    /// <summary>The start of the hours the failure arm holds (#6750): the <c>windows</c> CTE's <c>base_fail_hours</c> and
    /// <c>recent_fail_hours</c>, which every Aborted and Exception per-hour term divides by. MCP <c>$13</c>, viewer <c>$12</c>.
    /// Replaced before <see cref="HoursHeldStartToken"/>, whose text it starts with.</summary>
    public const string FailureHoursHeldStartToken = "@@HELDF";

    /// <summary>The recent window's tokens (#5506): its days read from the daily totals (date[]), and the end of its live low
    /// range and the start of its live high range (timestamp). Only the recent-days form names them
    /// (<see cref="Statement"/> with <c>recentFromDaily</c>); MCP binds them as $14 to $16, the viewer as $13 to $15 (#6750 put <see cref="HoursHeldStartToken"/> and the two failure tokens before them).</summary>
    public const string RecentDaysToken = "@@RDAYS";
    public const string RecentLowEndToken = "@@RLOW";
    public const string RecentHighStartToken = "@@RHIGH";

    /// <summary>The watermark of the recent days' partial last day (#9606, <see cref="Plan.RecentPartialThrough"/>): a
    /// timestamp, NULL when every recent day is a whole build. Only the recent-days form names it, right after the three
    /// tokens above (MCP <c>$17</c>, viewer <c>$16</c>).</summary>
    public const string RecentThroughToken = "@@RTHRU";

    /// <summary>
    /// #11220: the block tokens. <see cref="RunDaysToken"/> and <see cref="RecentDaysToken"/> keep every day the totals serve,
    /// blocks included, so the live arms leave them out. No token starts with another's text, so <see cref="Bind"/> order is free.
    /// </summary>
    public const string RunLooseDaysToken = "@@LOOSEDAYS";
    public const string RunBlocksToken = "@@RUNBLOCKS";
    public const string RecentLooseDaysToken = "@@RECENTLOOSE";
    public const string RecentBlocksToken = "@@RECENTBLOCKS";

    /// <summary>#11358: the as-of window's first partial day (a date) when its recent arm takes the first-day cut (<see cref="Plan.FirstDayCut"/>).</summary>
    public const string FirstDayToken = "@@D2";

    /// <summary>#11358: with <see cref="FirstDayToken"/>, the start of the recent arm's live low range (a timestamp, <see cref="Plan.FirstDayLowStart"/>). The longer token, so it is bound first.</summary>
    public const string FirstDayLowStartToken = "@@D2LOW";

    /// <summary>
    /// The recent arm's test that a live row is not already in the daily totals (#9606). A NULL watermark makes
    /// <c>IS DISTINCT FROM</c> true, so the test is never NULL.
    /// </summary>
    private const string RecentNotInTotalsSql =
        "NOT (CAST(last_execution_time AS date) = ANY(@@RDAYS)"
        + " AND (CAST(last_execution_time AS date) IS DISTINCT FROM CAST(@@RTHRU AS date) OR first_execution_time < @@RTHRU))";

    /// <summary>The row cap: <c>$5</c> in the MCP read (a parameter), the literal 50 in the viewer's (#5506).</summary>
    public const string LimitToken = "@@LIMIT";

    /// <summary>The databases to leave out (#6654): a <c>text[]</c> parameter, NULL when none, bound by the twin
    /// (<c>DatabaseFilter.ExcludeParameter</c>) as <c>$10</c> in the MCP read and <c>$9</c> in the viewer's.</summary>
    public const string ExcludeToken = "@@X";

    /// <summary>The statement with its tokens bound to the twin's parameter numbers, for example <c>$6</c>, <c>$7</c>,
    /// <c>$8</c>, <c>$9</c>.</summary>
    public static string Bind(
        string sql, string baselineStart, string runDays, string lowEnd, string highStart, string limit, string exclude,
        string hoursHeldStart, string failureBaselineStart, string failureHoursHeldStart,
        string? recentDays = null, string? recentLowEnd = null, string? recentHighStart = null, string? recentThrough = null,
        string? runLooseDays = null, string? runBlocks = null, string? recentLooseDays = null, string? recentBlocks = null,
        string? firstDay = null, string? firstDayLowStart = null)
    {
        if (firstDay is not null && firstDayLowStart is not null)
        {
            sql = sql.Replace(FirstDayLowStartToken, "(" + firstDayLowStart + "::timestamp)", StringComparison.Ordinal)
                     .Replace(FirstDayToken, "(" + firstDay + "::date)", StringComparison.Ordinal);
        }

        if (runLooseDays is not null && runBlocks is not null)
        {
            sql = sql.Replace(RunLooseDaysToken, "(" + runLooseDays + "::date[])", StringComparison.Ordinal)
                     .Replace(RunBlocksToken, "(" + runBlocks + "::date[])", StringComparison.Ordinal);
        }

        if (recentLooseDays is not null && recentBlocks is not null)
        {
            sql = sql.Replace(RecentLooseDaysToken, "(" + recentLooseDays + "::date[])", StringComparison.Ordinal)
                     .Replace(RecentBlocksToken, "(" + recentBlocks + "::date[])", StringComparison.Ordinal);
        }

        if (recentDays is not null && recentLowEnd is not null && recentHighStart is not null && recentThrough is not null)
        {
            sql = sql.Replace(RecentDaysToken, "(" + recentDays + "::date[])", StringComparison.Ordinal)
                     .Replace(RecentLowEndToken, "(" + recentLowEnd + "::timestamp)", StringComparison.Ordinal)
                     .Replace(RecentHighStartToken, "(" + recentHighStart + "::timestamp)", StringComparison.Ordinal)
                     .Replace(RecentThroughToken, "(" + recentThrough + "::timestamp)", StringComparison.Ordinal);
        }

        return sql.Replace(LimitToken, limit, StringComparison.Ordinal)
           .Replace(ExcludeToken, exclude, StringComparison.Ordinal)
           .Replace(FailureHoursHeldStartToken, failureHoursHeldStart, StringComparison.Ordinal)
           .Replace(HoursHeldStartToken, hoursHeldStart, StringComparison.Ordinal)
           .Replace(FailureBaselineStartToken, failureBaselineStart, StringComparison.Ordinal)
           .Replace(BaselineStartToken, baselineStart, StringComparison.Ordinal)
           .Replace(RunDaysToken, "(" + runDays + "::date[])", StringComparison.Ordinal)
           .Replace(LowEndToken, "(" + lowEnd + "::timestamp)", StringComparison.Ordinal)
           .Replace(HighStartToken, "(" + highStart + "::timestamp)", StringComparison.Ordinal);
    }

    /// <summary>
    /// The statement both twins run before <see cref="Bind"/> (#5506). <paramref name="recentFromDaily"/> (latest only) reads
    /// the recent window's whole days from the daily totals.
    /// <paramref name="uncompared"/> swaps the ranked rows for <see cref="UncomparedSuffixSql"/>.
    /// </summary>
    public static string Statement(
        bool wide, bool useDailyTotals, bool regularFromLatest = false, bool recentFromDaily = false, bool splitAtEnd = false,
        bool runBlocks = false, bool recentBlocks = false, bool firstDayCut = false, bool uncompared = false)
    {
        var recent = wide && regularFromLatest && recentFromDaily;
        /* #11220: a block is read only by an arm that reads its days from the daily totals. */
        runBlocks &= useDailyTotals;
        recentBlocks &= recent;
        /* #11358: the first-day cut is the as-of recent-days form's alone. */
        firstDayCut &= recent && splitAtEnd;
        var suffix = recent ? RecentDaysSuffixSql : SuffixSql;
        if (firstDayCut)
        {
            suffix = WithFirstDayInTextProbe(suffix);
        }

        if (wide && splitAtEnd)
        {
            suffix = WithAsOfAfterEndColumn(suffix);
        }

        return (wide ? (splitAtEnd || recentBlocks ? TableArms(regularFromLatest, recent, splitAtEnd, recentBlocks, firstDayCut) : TableArmsSql(regularFromLatest, recent)) : RawArmsSql)
            + "\n" + (uncompared ? BaselineRunsSql(useDailyTotals, runBlocks) + UncomparedSuffixSql : AggregatesSql(useDailyTotals, runBlocks) + "\n" + suffix);
    }

    /// <summary>#11340, #13005: the sentence for the intervals an as-of read counted from a snapshot collected after its end.
    /// <paramref name="end"/> names that end in the surface's words. The field timer reads the MCP text word for word, so the singular and the
    /// plural are fixed forms, not one with "(s)".</summary>
    internal static string AsOfAfterEndNote(int count, string end) => count == 1
        ? $"1 interval is counted from a snapshot collected after {end}, because the snapshot as of that time is no longer kept, so its figures can include runs after {end}."
        : $"{count.ToString(System.Globalization.CultureInfo.InvariantCulture)} intervals are counted from a snapshot collected after {end}, because the snapshot as of that time is no longer kept, so their figures can include runs after {end}.";

    /// <summary>The ordinal of <see cref="AsOfAfterEndColumn"/> in an as-of statement's projection: the column after <c>recent_plan_id</c>.</summary>
    internal const int AsOfAfterEndOrdinal = 37;

    /// <summary>#11340: the as-of read's note count, as a last column of the statement's projection. It comes from <c>asof_late</c>, the
    /// materialized late set the arms already read, so no second read is needed. The value is the one <c>AsOfAfterEndCountSql</c> gives:
    /// distinct (database, interval) of the late rows that stand on their table row. An answer with no rows carries no count.</summary>
    private const string AsOfAfterEndColumn =
        "(SELECT COUNT(DISTINCT (late.database_name, late.runtime_stats_interval_id)) FROM asof_late AS late WHERE late.from_after_end) AS asof_after_end";

    /// <summary>#11358: the recent days' text probe also reads the first-day cut's day. Its rows come from the day's daily build, which carries no text, so the probe
    /// reads the text from latest for the day too (the probe's own <c>last_execution_time</c> bound at the window start keeps the rows the recent arm keeps).</summary>
    private static string WithFirstDayInTextProbe(string suffix)
    {
        const string days = " = ANY(@@RDAYS) AND l.last_execution_time >= $2";
        if (suffix.Split(days).Length != 3)
        {
            throw new InvalidOperationException("#11358: the text probe's day test was not found twice in the suffix");
        }

        return suffix.Replace(days, " = ANY(@@RDAYS || " + FirstDayToken + ") AND l.last_execution_time >= $2", StringComparison.Ordinal);
    }

    private static string WithAsOfAfterEndColumn(string suffix)
    {
        const string last = "r.last_plan[2] AS recent_plan_id";
        if (suffix.Split(last).Length != 2)
        {
            throw new InvalidOperationException("#11340: the projection's last column was not found once in the suffix");
        }

        return suffix.Replace(last, last + ",\n            " + AsOfAfterEndColumn, StringComparison.Ordinal);
    }

    /// <summary>
    /// The raw read's arms (#5506): one dedupe over every Regular snapshot keeps the latest per interval (#1841), then baseline
    /// and recent split by <c>last_execution_time</c>. $1 server_id, $2 window start, $3 window end, $4 database filter.
    /// </summary>
    public const string RawArmsSql = """
        WITH latest AS (
            /* LOAD-BEARING (correctness, not just perf) - #1841. The rows are CUMULATIVE per-interval snapshots and the
               collector re-fetches the OPEN interval every cycle, so the SAME interval is stored repeatedly with a growing
               execution_count. Keep the LATEST snapshot per interval, once, over the whole span, so an interval that crosses
               the window start is the latest snapshot's alone. Every outcome is deduped here (#5506); the Regular cost arms
               below keep Regular only, because the daily totals hold no other kind, and the Aborted and Exception rows
               are their own arm (nonregular_rows). */
            SELECT
                database_name,
                query_id,
                plan_id,
                execution_type_desc,
                query_text,
                execution_count,
                avg_duration_us,
                avg_cpu_time_us,
                last_execution_time,
                ROW_NUMBER() OVER
                (
                    PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                    ORDER BY collection_time DESC, execution_count DESC
                ) AS rn
            FROM query_store_stats
            WHERE server_id = $1
            AND   collection_time >= @@B
            AND   collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
        ),
        deduped_baseline AS (
            /* #11220: summed per plan here, so the aggregates after it add partial sums. The products stay numeric inside the
               sums: a per-row bigint product can pass 2^63. */
            SELECT database_name, query_id, plan_id,
                   SUM(CAST(execution_count AS numeric)) AS execs,
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us,
                   SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us,
                   MIN(last_execution_time) AS base_first_exec
            FROM latest
            WHERE rn = 1
            AND   execution_type_desc = 'Regular'
            AND   last_execution_time >= @@B
            AND   last_execution_time < $2
            AND   NOT (CAST(last_execution_time AS date) = ANY(@@DAYS))
            GROUP BY database_name, query_id, plan_id
        ),
        deduped_recent AS (
            /* #11220: summed per plan here, with the text sample of each plan's rows (MAX, as recent_performance takes it). */
            SELECT database_name, query_id, plan_id, MAX(query_text) AS query_text_sample,
                   SUM(CAST(execution_count AS numeric)) AS execs,
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us,
                   SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us,
                   MAX(last_execution_time) AS last_execution_time
            FROM latest
            WHERE rn = 1
            AND   execution_type_desc = 'Regular'
            AND   last_execution_time >= $2
            GROUP BY database_name, query_id, plan_id
        ),
        nonregular_rows AS NOT MATERIALIZED (
            /* #5506: the Aborted and Exception rows, the same dedupe, both sides in one set. is_recent splits them at the
               window start by the interval's last_execution_time, the line the Regular arms use.
               NOT MATERIALIZED keeps the order of latest visible, and with it the merge joins behind it. */
            SELECT database_name, query_id, plan_id, execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time,
                   (last_execution_time >= $2) AS is_recent
            FROM latest
            WHERE rn = 1
            AND   execution_type_desc <> 'Regular'
            AND   last_execution_time >= @@BF
        ),
        """;

    /// <summary>
    /// The interval table's arms (#5506, #5809): one row per interval, so no dedupe. The baseline's live half reads two
    /// <c>first_execution_time</c> ranges around the run days, so the run days' heap is never touched.
    /// </summary>
    public static readonly string WideArmsSql = TableArms(regularFromLatest: false);

    /// <summary>
    /// <see cref="WideArmsSql"/> with the Regular arms on <c>query_store_interval_latest</c> (#5506), where
    /// <see cref="Plan.RegularFromLatest"/> holds. Latest holds Regular intervals only, so no <c>execution_type_desc</c> filter.
    /// </summary>
    public static readonly string LatestArmsSql = TableArms(regularFromLatest: true);

    /// <summary>
    /// <see cref="LatestArmsSql"/> with the recent window's whole days from <c>plan_regression_daily</c> (#5506). The totals
    /// carry no <c>query_text</c>, so <see cref="RecentDaysSuffixSql"/> supplies it.
    /// </summary>
    public static readonly string RecentDaysArmsSql = TableArms(regularFromLatest: true, recentFromDaily: true);

    /// <summary><see cref="LatestArmsSql"/> or <see cref="WideArmsSql"/>, or <see cref="RecentDaysArmsSql"/> on latest with
    /// <paramref name="recentFromDaily"/>.</summary>
    public static string TableArmsSql(bool regularFromLatest, bool recentFromDaily = false) =>
        regularFromLatest ? (recentFromDaily ? RecentDaysArmsSql : LatestArmsSql) : WideArmsSql;

    /// <summary>The recent arm of <see cref="RecentDaysArmsSql"/>: two live ranges and the daily totals of the recent days.</summary>
    /// <param name="lateRecent">#11358: an as-of read's late part (<c>asof_late</c>), else empty. The days' totals hold none of it.</param>
    /// <param name="recentBlocks">#11220: the daily part reads loose days and whole blocks in one GROUP BY.</param>
    /// <param name="firstDayCut">#11358: the first partial day comes from <see cref="FirstDayArmSql"/>.</param>
    private static string RecentFromDailyCteFor(string lateRecent, bool recentBlocks = false, bool firstDayCut = false) => $$"""
        deduped_recent AS MATERIALIZED (
            SELECT database_name, query_id, plan_id, MAX(query_text) AS query_text_sample, SUM(CAST(execution_count AS numeric)) AS execs,
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us, SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us,
                   MAX(last_execution_time) AS last_execution_time
            FROM {{QueryStoreIntervalLatest.TableName}}
            WHERE server_id = $1
            AND   collection_time >= @@B
            AND   collection_time <= $3
            AND   first_execution_time >= {{(firstDayCut ? FirstDayLowStartToken : "$2 - " + LiveFloorMarginSql)}}
            AND   first_execution_time < @@RLOW{{(firstDayCut ? "\n            AND   @@RLOW > " + FirstDayLowStartToken : "")}}
            AND   last_execution_time >= {{(firstDayCut ? "@@RLOW" : "$2")}}
            AND   {{RecentNotInTotalsSql}}
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            GROUP BY database_name, query_id, plan_id

            UNION ALL

            SELECT database_name, query_id, plan_id, MAX(query_text) AS query_text_sample, SUM(CAST(execution_count AS numeric)) AS execs,
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us, SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us,
                   MAX(last_execution_time) AS last_execution_time
            FROM {{QueryStoreIntervalLatest.TableName}}
            WHERE server_id = $1
            AND   collection_time >= @@B
            AND   collection_time <= $3
            AND   first_execution_time >= @@RHIGH
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   last_execution_time >= $2
            AND   {{RecentNotInTotalsSql}}
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            GROUP BY database_name, query_id, plan_id

            UNION ALL

            {{(firstDayCut ? FirstDayArmSql : "")}}{{(recentBlocks ? RecentDailyAndBlockPartSql : RecentDailyPartSql)}}{{lateRecent}}
        ),
        """;

    /// <summary>
    /// #11358: the recent arm's part for the as-of window's first partial day (<c>@@D2</c>): its whole build less the rows the
    /// baseline's live ranges read. Subtracted rows carry no last execution, so they never raise the maximum that keeps a plan.
    /// </summary>
    private const string FirstDayArmSql = """
SELECT s.database_name, s.query_id, s.plan_id, CAST(NULL AS text) AS query_text_sample, SUM(s.execs) AS execs, SUM(s.cpu_us) AS cpu_us, SUM(s.dur_us) AS dur_us,
                   MAX(s.last_exec) AS last_execution_time
            FROM (
                SELECT d.database_name, d.query_id, d.plan_id, d.execs, d.cpu_us_sum AS cpu_us, d.dur_us_sum AS dur_us, d.last_exec
                FROM plan_regression_daily AS d
                WHERE d.server_id = $1
                AND   d.day = @@D2
                AND   ($4::text[] IS NULL OR d.database_name = ANY($4))

                UNION ALL

                SELECT b.database_name, b.query_id, b.plan_id, -b.d2_execs, -b.d2_cpu_us, -b.d2_dur_us, CAST(NULL AS timestamp)
                FROM base_live AS b
                WHERE b.d2_execs IS NOT NULL OR b.d2_cpu_us IS NOT NULL OR b.d2_dur_us IS NOT NULL
            ) AS s
            GROUP BY s.database_name, s.query_id, s.plan_id
            HAVING MAX(s.last_exec) >= $2

            UNION ALL

""";

    /// <summary>#11358: the first partial day's share of each baseline live sum (<c>base_live</c>): the rows whose last execution is at or after the day's midnight. The baseline's
    /// live ranges keep a row only when its last execution is before the window start, so these are the day's rows before it. NULL where a plan has none.</summary>
    private const string FirstDaySumsSql = """
,
                   SUM(CAST(execution_count AS numeric)) FILTER (WHERE last_execution_time >= CAST(@@D2 AS timestamp)) AS d2_execs,
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) FILTER (WHERE last_execution_time >= CAST(@@D2 AS timestamp)) AS d2_cpu_us,
                   SUM(CAST(avg_duration_us AS numeric) * execution_count) FILTER (WHERE last_execution_time >= CAST(@@D2 AS timestamp)) AS d2_dur_us
""";

    /// <summary>The recent arm's daily part: the days' per-plan totals, one GROUP BY over their rows.</summary>
    private const string RecentDailyPartSql = """
SELECT d.database_name, d.query_id, d.plan_id, CAST(NULL AS text) AS query_text_sample, SUM(d.execs) AS execs, SUM(d.cpu_us_sum) AS cpu_us, SUM(d.dur_us_sum) AS dur_us,
                   MAX(d.last_exec) AS last_execution_time
            FROM plan_regression_daily AS d
            WHERE d.server_id = $1
            AND   d.day = ANY(@@RDAYS)
            AND   ($4::text[] IS NULL OR d.database_name = ANY($4))
            GROUP BY d.database_name, d.query_id, d.plan_id
""";

    /// <summary>
    /// #11220: the recent arm's daily part with whole blocks: loose days and blocks in one GROUP BY. <c>@@RDAYS</c> stays the
    /// full day list, so every day is in exactly one part.
    /// </summary>
    private const string RecentDailyAndBlockPartSql = """
SELECT p.database_name, p.query_id, p.plan_id, CAST(NULL AS text) AS query_text_sample, SUM(p.execs) AS execs, SUM(p.cpu_us) AS cpu_us, SUM(p.dur_us) AS dur_us,
                   MAX(p.last_exec) AS last_execution_time
            FROM (
                SELECT d.database_name, d.query_id, d.plan_id, d.execs, d.cpu_us_sum AS cpu_us, d.dur_us_sum AS dur_us, d.last_exec
                FROM plan_regression_daily AS d
                WHERE d.server_id = $1
                AND   d.day = ANY(@@RECENTLOOSE)
                AND   ($4::text[] IS NULL OR d.database_name = ANY($4))

                UNION ALL

                SELECT b.database_name, b.query_id, b.plan_id, b.execs, b.cpu_us_sum, b.dur_us_sum, b.last_exec
                FROM plan_regression_block AS b
                WHERE b.server_id = $1
                AND   b.block_start = ANY(@@RECENTBLOCKS)
                AND   ($4::text[] IS NULL OR b.database_name = ANY($4))
            ) AS p
            GROUP BY p.database_name, p.query_id, p.plan_id
""";

    /// <summary>
    /// #11340: intervals whose table row was collected after the window end, as they stood at the end: the newest raw snapshot
    /// at or before it. Where raw holds none, the table row stands (<c>from_after_end</c>) unless raw reaches the end and also reaches back
    /// before the interval's start (#13435): only then was the interval not collected by the end, and it is left out.
    /// The raw read is bounded below by the margin before the end, since a baseline-start bound walks every raw chunk.
    /// <para>#13282: raw is read once and joined. A lookup per late row unpacks a compressed batch for each row once raw is compressed.
    /// The arguments are the SQL text of the server, the end and the database filter.</para>
    /// </summary>
    internal static string AsOfLateSetSql(string server, string end, string databases) => $$"""
            WITH late_w AS MATERIALIZED (
                SELECT w.server_id, w.database_name, w.runtime_stats_interval_id, w.query_id, w.plan_id, w.execution_type_desc, w.replica_role,
                       w.first_execution_time, w.query_text, w.execution_count, w.avg_duration_us, w.avg_cpu_time_us, w.last_execution_time
                FROM query_store_interval_wide AS w
                WHERE w.server_id = {{server}}
                AND   w.collection_time > {{end}}
                AND   w.first_execution_time >= {{end}} - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
                AND   w.first_execution_time <= {{end}} + {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}
                AND   ({{databases}}::text[] IS NULL OR w.database_name = ANY({{databases}}))
            ),
            raw_w AS MATERIALIZED (
                SELECT s.database_name, s.query_id, s.plan_id, s.runtime_stats_interval_id, s.first_execution_time, s.execution_type_desc, s.replica_role,
                       s.collection_time, s.query_text, s.execution_count, s.avg_duration_us, s.avg_cpu_time_us, s.last_execution_time
                FROM query_store_stats AS s
                WHERE s.server_id = {{server}}
                AND   s.collection_time >= {{end}} - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}} - {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}
                AND   s.collection_time <= {{end}}
                AND   s.first_execution_time >= {{end}} - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
                AND   s.first_execution_time <= {{end}} + {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}
                AND   s.collection_time >= s.first_execution_time - {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}
                AND   ({{databases}}::text[] IS NULL OR s.database_name = ANY({{databases}}))
            ),
            snap AS (
                SELECT DISTINCT ON (s.database_name, s.query_id, s.plan_id, s.runtime_stats_interval_id, s.first_execution_time, s.execution_type_desc, s.replica_role)
                       s.database_name, s.query_id, s.plan_id, s.runtime_stats_interval_id, s.first_execution_time, s.execution_type_desc, s.replica_role,
                       TRUE AS found, s.query_text, s.execution_count, s.avg_duration_us, s.avg_cpu_time_us, s.last_execution_time
                FROM raw_w AS s
                WHERE EXISTS (SELECT 1 FROM late_w AS k
                              WHERE k.database_name = s.database_name AND k.query_id = s.query_id AND k.plan_id = s.plan_id
                              AND   k.first_execution_time = s.first_execution_time)
                ORDER BY s.database_name, s.query_id, s.plan_id, s.runtime_stats_interval_id, s.first_execution_time, s.execution_type_desc, s.replica_role,
                         s.collection_time DESC, s.execution_count DESC
            )
            SELECT w.database_name, w.runtime_stats_interval_id, w.query_id, w.plan_id, w.execution_type_desc,
                   CASE WHEN r.found THEN r.query_text ELSE w.query_text END AS query_text,
                   CASE WHEN r.found THEN r.execution_count ELSE w.execution_count END AS execution_count,
                   CASE WHEN r.found THEN r.avg_duration_us ELSE w.avg_duration_us END AS avg_duration_us,
                   CASE WHEN r.found THEN r.avg_cpu_time_us ELSE w.avg_cpu_time_us END AS avg_cpu_time_us,
                   CASE WHEN r.found THEN r.last_execution_time ELSE w.last_execution_time END AS last_execution_time,
                   NOT COALESCE(r.found, FALSE) AS from_after_end
            FROM late_w AS w
            CROSS JOIN (
                SELECT EXISTS (
                    SELECT 1
                    FROM query_store_stats AS h
                    WHERE h.server_id = {{server}}
                    AND   h.collection_time <= {{end}}
                    AND   h.collection_time > {{end}} - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
                ) AS covers,
                {{QueryStoreIntervalWide.AsOfRawFloorSql("query_store_stats", server, end)}} AS raw_floor
            ) AS c
            LEFT JOIN snap AS r
              ON  r.database_name = w.database_name
              AND r.query_id = w.query_id
              AND r.plan_id = w.plan_id
              AND r.first_execution_time = w.first_execution_time
              AND r.runtime_stats_interval_id IS NOT DISTINCT FROM w.runtime_stats_interval_id
              AND r.execution_type_desc IS NOT DISTINCT FROM w.execution_type_desc
              AND r.replica_role IS NOT DISTINCT FROM w.replica_role
            WHERE (r.found OR (w.first_execution_time <= {{end}}
                               AND NOT (c.covers AND COALESCE(c.raw_floor <= w.first_execution_time - {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}, FALSE))))
""";

    /// <summary>#11340: how many Query Store intervals (a database and a runtime stats interval) of an as-of read were served from a table row collected after the end because raw no longer
    /// holds their as-of snapshot. $1 server_id, $2 window end, $3 database filter (text[] or NULL). The read runs it with the read's own
    /// measured edge margin written in, as it does its statement.</summary>
    internal static readonly string AsOfAfterEndCountSql =
        "SELECT COUNT(DISTINCT (late.database_name, late.runtime_stats_interval_id)) FROM (" + AsOfLateSetSql("$1", "$2", "$3") + ") AS late WHERE late.from_after_end";

    /// <summary>#5882, #11340: <paramref name="sql"/> with the measured edge margin written in, when it is shorter than
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>. The read's statement and the as-of count both go through here, so the margin in
    /// the read's <c>asof_late</c> (its coverage probe and its first_execution_time floor) is the margin in the count.</summary>
    internal static string WithMeasuredMargin(string sql, TimeSpan edgeMargin) =>
        edgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin
            ? QueryStoreIntervalWide.WithEdgeMargin(sql, QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin))
            : sql;

    /// <summary>#11340: runs <see cref="AsOfAfterEndCountSql"/> in the read's own snapshot, for an as-of answer with no row to carry the count.
    /// A fault in the count costs the count, never the answer.</summary>
    internal static async Task<int> CountAsOfAfterEndAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime endUtc, NpgsqlParameter databaseFilter,
        TimeSpan edgeMargin, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken)
    {
        const string savepoint = "qs_regression_asof_count";
        await transaction.SaveAsync(savepoint, cancellationToken);
        try
        {
            await using var command = new NpgsqlCommand(WithMeasuredMargin(AsOfAfterEndCountSql, edgeMargin), connection) { Transaction = transaction, CommandTimeout = commandTimeoutSeconds };
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
            command.Parameters.Add(databaseFilter);
            return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await transaction.RollbackAsync(savepoint, CancellationToken.None);
            logger?.LogDebug(ex, "#11340 the count of as-of intervals served from a later snapshot failed");
            return 0;
        }
    }

    private static string TableArms(bool regularFromLatest, bool recentFromDaily = false, bool splitAtEnd = false, bool recentBlocks = false, bool firstDayCut = false)
    {
        /* #11358: the first-day cut is the as-of recent-days form's alone (Statement's own guard). It sums the baseline's live ranges once, with the first day's share
           beside each sum (base_live), and the baseline arm reads those sums. */
        var baselineHead = firstDayCut ? "base_live AS MATERIALIZED (" : "deduped_baseline AS (";
        var firstDaySums = firstDayCut ? FirstDaySumsSql : "";
        var baselineTail = firstDayCut
            ? "\n        ),\n        deduped_baseline AS (\n            SELECT database_name, query_id, plan_id, execs, cpu_us, dur_us, base_first_exec\n            FROM base_live"
            : "";
        var regular = regularFromLatest ? QueryStoreIntervalLatest.TableName : QueryStoreIntervalWide.TableName;
        /* Latest holds Regular rows only, so its arms carry no outcome filter. */
        var onlyRegular = regularFromLatest ? "" : "\n    AND   execution_type_desc = 'Regular'";
        /* On latest the recent arm is MATERIALIZED (#5506, measured on a production store). Inlined, its narrower rows made the
           planner feed recent_performance's GROUP BY from the (server_id, database_name, query_id, first_execution_time) index
           in key order, one random heap read per row: a cold 168-hour read took 60.6 s. Materialized, it scans the
           (server_id, first_execution_time) range and sorts, the wide table's plan shape: 10.9 s. The wide text is unchanged. */
        var recentCte = regularFromLatest ? "deduped_recent AS MATERIALIZED (" : "deduped_recent AS (";
        /* #6750: the low live arm reads [@@B, @@LOW). When the run starts at the cost start (the first day from the daily totals)
           that range is empty, but the first_execution_time range below @@B still scanned latest's day before it: 16 MB and about
           0.2 s cold on the large production store, for no row. "@@LOW > @@B" compares two parameters, so the planner folds it
           into a one-time filter and that scan never runs. It holds for every row the arm could keep, so the answer is unchanged. */
        /* #11340: an as-of read (splitAtEnd) keeps from the table only the intervals collected at or before the end, and takes every
           other interval's as-of value from asof_late. The late parts are summed per plan, like the arms they join. */
        var upToEnd = splitAtEnd ? "\n            AND   collection_time <= $3" : "";
        var nonRegularEnd = splitAtEnd ? "collection_time <= $3" : "(last_execution_time < $2 OR collection_time <= $3)";
        var lateBaseline = splitAtEnd ? """


            UNION ALL

            SELECT database_name, query_id, plan_id, SUM(CAST(execution_count AS numeric)) AS execs,
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us, SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us,
                   MIN(last_execution_time) AS base_first_exec
            FROM asof_late
            WHERE execution_type_desc = 'Regular'
            AND   last_execution_time >= @@B
            AND   last_execution_time < $2
            AND   NOT (CAST(last_execution_time AS date) = ANY(@@DAYS))
            GROUP BY database_name, query_id, plan_id
            """ : "";
        var lateRecent = splitAtEnd ? """


            UNION ALL

            SELECT database_name, query_id, plan_id, MAX(query_text) AS query_text_sample, SUM(CAST(execution_count AS numeric)) AS execs,
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us, SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us,
                   MAX(last_execution_time) AS last_execution_time
            FROM asof_late
            WHERE execution_type_desc = 'Regular'
            AND   last_execution_time >= $2
            GROUP BY database_name, query_id, plan_id
            """ : "";
        var lateNonRegular = splitAtEnd ? """


            UNION ALL

            SELECT database_name, query_id, plan_id, execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time,
                   (last_execution_time >= $2) AS is_recent
            FROM asof_late
            WHERE execution_type_desc <> 'Regular'
            AND   last_execution_time >= @@BF
            """ : "";
        var arms = $$"""
        WITH {{baselineHead}}
            SELECT database_name, query_id, plan_id, SUM(CAST(execution_count AS numeric)) AS execs,
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us, SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us,
                   MIN(last_execution_time) AS base_first_exec{{firstDaySums}}
            FROM {{regular}}
            WHERE server_id = $1{{onlyRegular}}
            AND   first_execution_time >= @@B - {{LiveFloorMarginSql}}
            AND   first_execution_time < @@LOW
            AND   @@LOW > @@B
            AND   last_execution_time >= @@B
            AND   last_execution_time < $2
            AND   NOT (CAST(last_execution_time AS date) = ANY(@@DAYS)){{upToEnd}}
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            GROUP BY database_name, query_id, plan_id

            UNION ALL

            SELECT database_name, query_id, plan_id, SUM(CAST(execution_count AS numeric)) AS execs,
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us, SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us,
                   MIN(last_execution_time) AS base_first_exec{{firstDaySums}}
            FROM {{regular}}
            WHERE server_id = $1{{onlyRegular}}
            AND   first_execution_time >= @@HIGH
            AND   first_execution_time < $2
            AND   last_execution_time >= @@B
            AND   last_execution_time < $2
            AND   NOT (CAST(last_execution_time AS date) = ANY(@@DAYS)){{upToEnd}}
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            GROUP BY database_name, query_id, plan_id{{baselineTail}}{{lateBaseline}}
        ),
        {{recentCte}}
            SELECT database_name, query_id, plan_id, MAX(query_text) AS query_text_sample, SUM(CAST(execution_count AS numeric)) AS execs,
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us, SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us,
                   MAX(last_execution_time) AS last_execution_time
            FROM {{regular}}
            WHERE server_id = $1{{onlyRegular}}
            AND   collection_time >= @@B
            AND   collection_time <= $3
            AND   first_execution_time >= $2 - {{LiveFloorMarginSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   last_execution_time >= $2
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            GROUP BY database_name, query_id, plan_id{{lateRecent}}
        ),
        nonregular_rows AS (
            /* #5506: the Aborted and Exception rows of the baseline and the recent window, read live in one scan. The predicate
               is the partial background index's own (NonRegularPredicate), so on a store that has built it the scan reads only
               those rows; on one that has not, it reads what the Regular arms read, just slower. The daily totals hold no
               such row. is_recent splits at the window start by last_execution_time, as the Regular arms do. */
            SELECT database_name, query_id, plan_id, execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time,
                   (last_execution_time >= $2) AS is_recent
            FROM query_store_interval_wide
            WHERE server_id = $1
            AND   {{NonRegularPredicate}}
            AND   first_execution_time >= @@BF - {{LiveFloorMarginSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   last_execution_time >= @@BF
            AND   {{nonRegularEnd}}
            AND   ($4::text[] IS NULL OR database_name = ANY($4)){{lateNonRegular}}
        ),
        """;
        if (splitAtEnd)
        {
            arms = "WITH asof_late AS MATERIALIZED (\n" + AsOfLateSetSql("$1", "$3", "$4") + "        ),\n        " + arms["WITH ".Length..];
        }

        if (!recentFromDaily)
        {
            return arms;
        }

        /* The recent-days form swaps the recent arm whole; the baseline arms and nonregular_rows are the latest text's. An as-of read
           (#11358) keeps its late part in the swapped arm: the live ranges are bounded by collection_time <= $3 already. */
        var from = arms.IndexOf(recentCte, StringComparison.Ordinal);
        var to = arms.IndexOf("nonregular_rows AS (", StringComparison.Ordinal);
        if (from < 0 || to < from)
        {
            throw new InvalidOperationException("#5506: the recent arm of the latest text was not found");
        }

        return arms[..from] + RecentFromDailyCteFor(lateRecent, recentBlocks, firstDayCut) + "\n" + arms[to..];
    }

    /// <summary>The run days' per-plan totals from <c>plan_regression_daily</c> (#5448), as <c>baseline_parts</c>' first part.
    /// Every day read here is a whole valid build, and the live arm holds every other row of the baseline window, so no
    /// interval is in both.</summary>
    private const string DailyPartSql = """
            SELECT
                d.database_name,
                d.query_id,
                d.plan_id,
                SUM(d.execs) AS execs,
                SUM(d.cpu_us_sum) AS cpu_us,
                SUM(d.dur_us_sum) AS dur_us,
                MIN(d.last_exec) AS base_first_exec
            FROM plan_regression_daily AS d
            WHERE d.server_id = $1
            AND   d.day = ANY(@@DAYS)
            AND   ($4::text[] IS NULL OR d.database_name = ANY($4))
            GROUP BY d.database_name, d.query_id, d.plan_id

            UNION ALL

""";

    /// <summary>
    /// #11220: the baseline arm's daily part with whole blocks: loose days and blocks in one GROUP BY, with the sums of
    /// <see cref="DailyPartSql"/>. <c>@@DAYS</c> stays the full day list, so every day is in exactly one part.
    /// </summary>
    private const string DailyAndBlockPartSql = """
            SELECT
                p.database_name,
                p.query_id,
                p.plan_id,
                SUM(p.execs) AS execs,
                SUM(p.cpu_us) AS cpu_us,
                SUM(p.dur_us) AS dur_us,
                MIN(p.last_exec) AS base_first_exec
            FROM (
                SELECT d.database_name, d.query_id, d.plan_id, d.execs, d.cpu_us_sum AS cpu_us, d.dur_us_sum AS dur_us, d.last_exec
                FROM plan_regression_daily AS d
                WHERE d.server_id = $1
                AND   d.day = ANY(@@LOOSEDAYS)
                AND   ($4::text[] IS NULL OR d.database_name = ANY($4))

                UNION ALL

                SELECT b.database_name, b.query_id, b.plan_id, b.execs, b.cpu_us_sum, b.dur_us_sum, b.last_exec
                FROM plan_regression_block AS b
                WHERE b.server_id = $1
                AND   b.block_start = ANY(@@RUNBLOCKS)
                AND   ($4::text[] IS NULL OR b.database_name = ANY($4))
            ) AS p
            GROUP BY p.database_name, p.query_id, p.plan_id

            UNION ALL

""";

    private const string LivePartSql = """
            SELECT
                b.database_name,
                b.query_id,
                b.plan_id,
                b.execs,
                b.cpu_us,
                b.dur_us,
                b.base_first_exec
            FROM deduped_baseline AS b
""";

    /// <summary>
    /// The aggregates both twins share (#5506). <paramref name="useDailyTotals"/> is false on a store without
    /// <c>plan_regression_daily</c>, so it still answers. Each part arrives summed per plan (#11220).
    /// </summary>
    public static string AggregatesSql(bool useDailyTotals, bool runBlocks = false) =>
        "        baseline_parts AS (\n" + (useDailyTotals ? (runBlocks ? DailyAndBlockPartSql : DailyPartSql) : "") + LivePartSql + "        ),\n"
        + AggregatesTailSql;

    /// <summary>#14517: the baseline's Regular runs by key and time, from the sources <see cref="AggregatesSql"/> sums, one row or more per query.</summary>
    private static string BaselineRunsSql(bool useDailyTotals, bool runBlocks)
    {
        static string Totals(string table, string days) => $"""
                        SELECT database_name, query_id, last_exec AS base_first_exec
                        FROM {table}
                        WHERE server_id = $1
                        AND   {days}
                        AND   ($4::text[] IS NULL OR database_name = ANY($4))

                        UNION ALL


            """;

        var totals = !useDailyTotals ? ""
            : runBlocks ? Totals("plan_regression_daily", "day = ANY(@@LOOSEDAYS)") + Totals("plan_regression_block", "block_start = ANY(@@RUNBLOCKS)")
            : Totals("plan_regression_daily", "day = ANY(@@DAYS)");
        return "baseline_runs AS (\n" + totals + "            SELECT database_name, query_id, base_first_exec FROM deduped_baseline\n        ),\n";
    }

    private const string AggregatesTailSql = """
        baseline_performance AS (
            /* #9148: summed per plan first, then per query. COUNT(DISTINCT plan_id) over the parts forced a sort of every part
               row (315,000 on a measured store, about 1.3 s of the read); the per-plan step hashes them to one row per plan and
               the second step counts those rows. The sums are exact numeric sums, so they add up to the same totals, and a NULL
               plan_id is one group that COUNT(plan_id) skips, as COUNT(DISTINCT) did.
               #11220: each part is summed per plan before the UNION, and this step sums those partial sums again by plan. */
            SELECT
                database_name,
                query_id,
                CAST(SUM(dur_us) AS double precision) / NULLIF(SUM(execs), 0) / 1000.0 AS avg_duration_ms,
                CAST(SUM(cpu_us) AS double precision) / NULLIF(SUM(execs), 0) / 1000.0 AS avg_cpu_time_ms,
                CAST(SUM(execs) AS bigint) AS exec_count,
                CAST(COUNT(plan_id) AS integer) AS plan_count,
                MIN(base_first_exec) AS base_first_exec
            FROM
            (
                SELECT database_name, query_id, plan_id, SUM(execs) AS execs, SUM(cpu_us) AS cpu_us, SUM(dur_us) AS dur_us,
                       MIN(base_first_exec) AS base_first_exec
                FROM baseline_parts
                GROUP BY database_name, query_id, plan_id
            ) AS baseline_plans
            GROUP BY database_name, query_id
        ),
        recent_performance AS (
            /* #9148: per plan first, then per query, as baseline_performance is. #11220: deduped_recent's arms are already summed
               per plan with their cost weighted per row, so this adds partial sums (a plan in two arms is one row after the
               first GROUP BY), and the text sample is the MAX over the arms' own. */
            SELECT
                database_name,
                query_id,
                MAX(query_text_sample) AS query_text_sample,
                CAST(SUM(dur_us) AS double precision) / NULLIF(SUM(execs), 0) / 1000.0 AS avg_duration_ms,
                CAST(SUM(cpu_us) AS double precision) / NULLIF(SUM(execs), 0) / 1000.0 AS avg_cpu_time_ms,
                CAST(SUM(execs) AS bigint) AS exec_count,
                CAST(COUNT(plan_id) AS integer) AS plan_count,
                MAX(last_execution_time) AS last_execution_time,
                /* #14284: the newest run's plan, a tie to the higher plan_id: an array compares item by item. An aggregate with ORDER BY
                   would force a sort in place of the hash aggregate. */
                MAX(ARRAY[CAST(EXTRACT(EPOCH FROM last_execution_time) * 1000000 AS bigint), plan_id]) FILTER (WHERE plan_id IS NOT NULL AND last_execution_time IS NOT NULL) AS last_plan
            FROM
            (
                SELECT
                    database_name,
                    query_id,
                    plan_id,
                    MAX(query_text_sample) AS query_text_sample,
                    SUM(dur_us) AS dur_us,
                    SUM(cpu_us) AS cpu_us,
                    SUM(execs) AS execs,
                    MAX(last_execution_time) AS last_execution_time
                FROM deduped_recent
                GROUP BY database_name, query_id, plan_id
            ) AS recent_plans
            GROUP BY database_name, query_id
        ),
        failure_performance AS (
            /* #5506: Aborted (timeouts, cancels) and Exception (errors) per query, baseline and recent side by side: the run
               count, and the summed cost the per-execution figures divide (weighted by execution count). */
            SELECT
                database_name,
                query_id,
                CAST(COALESCE(SUM(execution_count) FILTER (WHERE NOT is_recent AND execution_type_desc = 'Aborted'), 0) AS bigint) AS base_aborted_execs,
                CAST(SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) FILTER (WHERE NOT is_recent AND execution_type_desc = 'Aborted') AS double precision) AS base_aborted_cpu_us,
                CAST(SUM(CAST(avg_duration_us AS numeric) * execution_count) FILTER (WHERE NOT is_recent AND execution_type_desc = 'Aborted') AS double precision) AS base_aborted_dur_us,
                CAST(COALESCE(SUM(execution_count) FILTER (WHERE is_recent AND execution_type_desc = 'Aborted'), 0) AS bigint) AS recent_aborted_execs,
                CAST(SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) FILTER (WHERE is_recent AND execution_type_desc = 'Aborted') AS double precision) AS recent_aborted_cpu_us,
                CAST(SUM(CAST(avg_duration_us AS numeric) * execution_count) FILTER (WHERE is_recent AND execution_type_desc = 'Aborted') AS double precision) AS recent_aborted_dur_us,
                CAST(COALESCE(SUM(execution_count) FILTER (WHERE NOT is_recent AND execution_type_desc = 'Exception'), 0) AS bigint) AS base_exception_execs,
                CAST(SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) FILTER (WHERE NOT is_recent AND execution_type_desc = 'Exception') AS double precision) AS base_exception_cpu_us,
                CAST(SUM(CAST(avg_duration_us AS numeric) * execution_count) FILTER (WHERE NOT is_recent AND execution_type_desc = 'Exception') AS double precision) AS base_exception_dur_us,
                CAST(COALESCE(SUM(execution_count) FILTER (WHERE is_recent AND execution_type_desc = 'Exception'), 0) AS bigint) AS recent_exception_execs,
                CAST(SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) FILTER (WHERE is_recent AND execution_type_desc = 'Exception') AS double precision) AS recent_exception_cpu_us,
                CAST(SUM(CAST(avg_duration_us AS numeric) * execution_count) FILTER (WHERE is_recent AND execution_type_desc = 'Exception') AS double precision) AS recent_exception_dur_us,
                MAX(last_execution_time) FILTER (WHERE is_recent) AS recent_last_time,
                MIN(last_execution_time) FILTER (WHERE NOT is_recent) AS base_first_exec,
                MAX(ARRAY[CAST(EXTRACT(EPOCH FROM last_execution_time) * 1000000 AS bigint), plan_id]) FILTER (WHERE is_recent AND plan_id IS NOT NULL AND last_execution_time IS NOT NULL) AS last_plan
            FROM nonregular_rows
            GROUP BY database_name, query_id
        )
        """;

    /// <summary>
    /// The projection, flags, ranking and cap of both twins (#5506, #6781, #7592). A failure never reads CRITICAL, so a timeout
    /// flood cannot outrank the worst cost regressions. Failure-only rows take at most
    /// <c>cap / <see cref="FailureShareDivisor"/></c> slots unless there are too few cost rows to fill the rest.
    /// </summary>
    public static readonly string SuffixSql = Suffix("f.query_text_sample", "r.query_text_sample");

    /// <summary>The comments around the self-statement test in <c>qualified</c>, so <see cref="WithSelfKeys"/> finds it in any form of
    /// <see cref="Statement"/>. The markers carry no margin literal, so applying <see cref="WithSelfKeys"/> before or after
    /// <see cref="QueryStoreIntervalWide.WithEdgeMargin"/> makes no difference.</summary>
    private const string SelfTestOpen = "/* self-test: */ (";

    private const string SelfTestClose = ") /* :self-test */";

    /// <summary>
    /// #6750: the self-statement test once <see cref="QueryStoreSelfKeys"/> is backfilled, so no text is read. The inline sample
    /// test stays as a second conjunct. <c>f.query_text_sample</c> resolves through <c>flagged</c> in every form.
    /// </summary>
    private static readonly string SelfKeysTest =
        QueryStoreSelfStatement.NotSelfOfKey("$1", "f.database_name", "f.query_id") + " AND " + QueryStoreSelfStatement.NotSelfOfText("f.query_text_sample");

    /// <summary>
    /// #6750: <paramref name="sql"/> with the self-statement text probe replaced by <see cref="SelfKeysTest"/>. Pass it only
    /// when <see cref="QueryStoreSelfKeys.ReadyAsync"/> answered true inside the read's snapshot.
    /// </summary>
    public static string WithSelfKeys(string sql)
    {
        var open = sql.IndexOf(SelfTestOpen, StringComparison.Ordinal);
        while (open >= 0)
        {
            var start = open + SelfTestOpen.Length;
            var close = sql.IndexOf(SelfTestClose, start, StringComparison.Ordinal);
            sql = string.Concat(sql.AsSpan(0, start), SelfKeysTest, sql.AsSpan(close));
            open = sql.IndexOf(SelfTestOpen, start, StringComparison.Ordinal);
        }

        return sql;
    }

    /// <summary>The self-statement test of <see cref="UncomparedSuffixSql"/>, over a row aliased <c>f</c>.</summary>
    private static readonly string UncomparedSelfTest =
        SelfTestOpen + QueryStoreSelfStatement.NotSelfOfKeyedText("$1", "f.database_name", "f.query_id", "f.query_text_sample") + SelfTestClose;

    /// <summary>
    /// #14517: per database that ran in the window, whether it has a baseline and how many of its queries have no Regular run there. It reads
    /// the main statement's own arms, in one hash aggregate over both sides. The monitor's own statements decide none of it (#14589).
    /// </summary>
    /// <remarks>It names none of the ranking's aggregates: a second reference to an arm materializes the arm with its cost sums.</remarks>
    internal static readonly string UncomparedSuffixSql = $$"""
        query_sides AS (
            SELECT k.database_name, k.query_id, MAX(k.query_text_sample) AS query_text_sample,
                   bool_or(k.is_recent) AS ran,
                   bool_or(k.is_regular AND NOT k.is_recent) AS has_cost_baseline,
                   bool_or(NOT k.is_recent) AS has_baseline,
                   MIN(k.exec_time) FILTER (WHERE NOT k.is_recent) AS base_first_exec,
                   MAX(k.exec_time) FILTER (WHERE k.is_recent) AS recent_last_run
            FROM (
                SELECT database_name, query_id, query_text_sample, true AS is_recent, true AS is_regular, last_execution_time AS exec_time FROM deduped_recent
                UNION ALL
                SELECT database_name, query_id, CAST(NULL AS text), false, true, base_first_exec FROM baseline_runs
                UNION ALL
                SELECT database_name, query_id, CAST(NULL AS text), is_recent, false, last_execution_time FROM nonregular_rows
            ) AS k
            WHERE true{{DatabaseFilter.ExcludeClause("k.database_name", ExcludeToken)}}
            GROUP BY k.database_name, k.query_id
        ),
        sides AS (
            /* #14177: the ranking's reused-id rule. Such a query's baseline is an earlier statement's, so it has none of its own. */
            SELECT q.database_name, q.query_id, q.query_text_sample,
                   q.has_cost_baseline AND t.query_id IS NULL AS has_cost_baseline,
                   q.has_baseline AND t.query_id IS NULL AS has_baseline
            FROM query_sides AS q
            LEFT JOIN query_store_text AS t
              ON  t.server_id = $1
              AND t.database_name = q.database_name
              AND t.query_id = q.query_id
              AND t.first_compiled > q.base_first_exec
              AND {{QueryStoreTextStore.OfThisStatement("t", "q.recent_last_run")}}
            WHERE q.ran
        ),
        missing AS (
            SELECT f.database_name, COUNT(*) AS queries
            FROM sides AS f
            WHERE NOT f.has_cost_baseline
            AND   {{UncomparedSelfTest}}
            GROUP BY f.database_name
        ),
        ran_databases AS MATERIALIZED (
            /* LIMIT 1, not EXISTS: the planner can turn an EXISTS into a hash that tests every row, and the test can read text. */
            SELECT s.database_name, COALESCE(m.queries, 0) AS queries,
                   COALESCE((SELECT true FROM sides AS f WHERE f.database_name IS NOT DISTINCT FROM s.database_name AND f.has_baseline
                             AND {{UncomparedSelfTest}} LIMIT 1), false) AS ran_with_baseline
            FROM (SELECT DISTINCT database_name FROM sides) AS s
            LEFT JOIN missing AS m ON m.database_name = s.database_name
        ),
        baseline_only AS (
            SELECT database_name, array_agg(query_id) AS query_ids
            FROM query_sides
            WHERE NOT ran
            GROUP BY database_name
        )
        SELECT d.database_name,
               d.ran_with_baseline
               OR COALESCE((SELECT true
                            FROM (SELECT d.database_name, unnest(b.query_ids) AS query_id, CAST(NULL AS text) AS query_text_sample) AS f
                            WHERE {{UncomparedSelfTest}} LIMIT 1), false) AS has_baseline,
               d.queries AS queries_without_baseline
        FROM ran_databases AS d
        LEFT JOIN baseline_only AS b ON b.database_name IS NOT DISTINCT FROM d.database_name
        WHERE d.ran_with_baseline OR d.queries > 0
        ORDER BY d.database_name
        """;

    /// <summary>
    /// <see cref="SuffixSql"/> for the recent-days form (#5506). The daily totals hold no <c>query_text</c>, so where the text
    /// table has no row the recent days' sample is probed from latest.
    /// </summary>
    public static readonly string RecentDaysSuffixSql =
        Suffix($"GREATEST(f.query_text_sample, {RecentDaysTextProbe("f")})", $"GREATEST(r.query_text_sample, {RecentDaysTextProbe("r")})");

    /// <summary>The recent days' <c>MAX(query_text)</c> for one key, over exactly the rows today's recent arm keeps on those
    /// days (its own predicates plus the date test): a probe of latest's <c>(server_id, database_name, query_id,
    /// first_execution_time)</c> index.</summary>
    private static string RecentDaysTextProbe(string alias) =>
        $"(SELECT MAX(l.query_text) FROM {QueryStoreIntervalLatest.TableName} AS l WHERE l.server_id = $1 AND l.database_name = {alias}.database_name AND l.query_id = {alias}.query_id"
        + $" AND l.first_execution_time >= $2 - {LiveFloorMarginSql} AND l.first_execution_time <= $3 + {QueryStoreIntervalWide.FirstExecUpperSlackSql}"
        + " AND CAST(l.last_execution_time AS date) = ANY(@@RDAYS) AND l.last_execution_time >= $2"
        + " AND l.collection_time >= @@B AND l.collection_time <= $3)";

    /// <summary>
    /// The suffix over the shared arms. <c>windows</c> divides by the hours each side holds (#6750), and a side holding none
    /// gives NULL rates. Row filters keep <c>@@B</c>, since an interval collected after the raw floor can end before it.
    /// </summary>
    private static string Suffix(string flaggedSample, string rankedSample) => $$"""
        ,
        windows AS (
            SELECT
                GREATEST(CAST(EXTRACT(EPOCH FROM (CAST($2 AS timestamp) - CAST(@@HELD AS timestamp))) / 3600.0 AS double precision), 0) AS base_hours,
                CAST(EXTRACT(EPOCH FROM (CAST($3 AS timestamp) - GREATEST(CAST($2 AS timestamp), CAST(@@HELD AS timestamp)))) / 3600.0 AS double precision) AS recent_hours,
                GREATEST(CAST(EXTRACT(EPOCH FROM (CAST($2 AS timestamp) - CAST(@@HELDF AS timestamp))) / 3600.0 AS double precision), 0) AS base_fail_hours,
                CAST(EXTRACT(EPOCH FROM (CAST($3 AS timestamp) - GREATEST(CAST($2 AS timestamp), CAST(@@HELDF AS timestamp)))) / 3600.0 AS double precision) AS recent_fail_hours
        ),
        candidate_keys AS (
            SELECT database_name, query_id FROM recent_performance
            UNION
            SELECT database_name, query_id FROM failure_performance
            WHERE recent_aborted_execs >= {{FailureMinRecentRuns}} OR recent_exception_execs >= {{FailureMinRecentRuns}}
        ),
        joined AS (
            SELECT
                k.database_name,
                k.query_id,
                b.avg_duration_ms AS base_dur_ms,
                r.avg_duration_ms AS recent_dur_ms,
                b.avg_cpu_time_ms AS base_cpu_ms,
                r.avg_cpu_time_ms AS recent_cpu_ms,
                COALESCE(b.exec_count, 0) AS base_execs,
                COALESCE(r.exec_count, 0) AS recent_execs,
                COALESCE(b.plan_count, 0) AS base_plans,
                COALESCE(r.plan_count, 0) AS recent_plans,
                r.query_text_sample,
                COALESCE(r.last_execution_time, f.recent_last_time) AS last_execution_time,
                /* The last run of any outcome (#14177): last_execution_time prefers a Regular run over a later failed one. */
                GREATEST(r.last_execution_time, f.recent_last_time) AS recent_last_run,
                COALESCE(f.base_aborted_execs, 0) AS base_aborted_execs,
                COALESCE(f.recent_aborted_execs, 0) AS recent_aborted_execs,
                f.base_aborted_cpu_us,
                f.recent_aborted_cpu_us,
                f.base_aborted_dur_us,
                f.recent_aborted_dur_us,
                COALESCE(f.base_exception_execs, 0) AS base_exception_execs,
                COALESCE(f.recent_exception_execs, 0) AS recent_exception_execs,
                f.base_exception_cpu_us,
                f.recent_exception_cpu_us,
                f.base_exception_dur_us,
                f.recent_exception_dur_us,
                w.base_hours,
                w.recent_hours,
                w.base_fail_hours,
                w.recent_fail_hours,
                LEAST(b.base_first_exec, f.base_first_exec) AS base_first_exec,
                GREATEST(r.last_plan, f.last_plan) AS last_plan
            FROM candidate_keys AS k
            LEFT JOIN recent_performance AS r ON r.database_name = k.database_name AND r.query_id = k.query_id
            LEFT JOIN baseline_performance AS b ON b.database_name = k.database_name AND b.query_id = k.query_id
            LEFT JOIN failure_performance AS f ON f.database_name = k.database_name AND f.query_id = k.query_id
            CROSS JOIN windows AS w
        ),
        /* #14177: a baseline older than the text's first compile belongs to an earlier statement of this query id. An unknown time,
           or a compile after the window's last run, keeps the baseline. The CASE runs the probe only for rows that can be listed,
           and MATERIALIZED runs it once per row (#5506): inlined, every use of reused_at below would be a probe of its own. */
        reuse_checked AS MATERIALIZED (
            SELECT
                j.*,
                CASE WHEN {{PerformanceMonitor.Common.QueryStoreRegressionRules.CostTestSql("j")}}
                          OR j.recent_aborted_execs >= {{FailureMinRecentRuns}}
                          OR j.recent_exception_execs >= {{FailureMinRecentRuns}}
                     THEN (SELECT t.first_compiled FROM query_store_text AS t
                           WHERE t.server_id = $1
                           AND   t.database_name = j.database_name
                           AND   t.query_id = j.query_id
                           AND   t.first_compiled > j.base_first_exec
                           AND   {{QueryStoreTextStore.OfThisStatement("t", "j.recent_last_run")}})
                     END AS reused_at
            FROM joined AS j
        ),
        /* #14603: where the id changed hands inside the window, the recent failures of the current statement alone. */
        current_failures AS (
            SELECT
                n.database_name,
                n.query_id,
                CAST(COALESCE(SUM(n.execution_count) FILTER (WHERE n.execution_type_desc = 'Aborted'), 0) AS bigint) AS recent_aborted_execs,
                CAST(SUM(CAST(n.avg_cpu_time_us AS numeric) * n.execution_count) FILTER (WHERE n.execution_type_desc = 'Aborted') AS double precision) AS recent_aborted_cpu_us,
                CAST(SUM(CAST(n.avg_duration_us AS numeric) * n.execution_count) FILTER (WHERE n.execution_type_desc = 'Aborted') AS double precision) AS recent_aborted_dur_us,
                CAST(COALESCE(SUM(n.execution_count) FILTER (WHERE n.execution_type_desc = 'Exception'), 0) AS bigint) AS recent_exception_execs,
                CAST(SUM(CAST(n.avg_cpu_time_us AS numeric) * n.execution_count) FILTER (WHERE n.execution_type_desc = 'Exception') AS double precision) AS recent_exception_cpu_us,
                CAST(SUM(CAST(n.avg_duration_us AS numeric) * n.execution_count) FILTER (WHERE n.execution_type_desc = 'Exception') AS double precision) AS recent_exception_dur_us
            FROM reuse_checked AS c
            INNER JOIN nonregular_rows AS n ON n.database_name = c.database_name AND n.query_id = c.query_id
            WHERE c.reused_at > $2
            AND   n.is_recent
            AND   n.last_execution_time >= c.reused_at
            GROUP BY n.database_name, n.query_id
        ),
        /* #14603: a reused id has no baseline, so its cost is not compared and its failures are judged as a new query's. */
        compared AS (
            SELECT
                c.database_name,
                c.query_id,
                CASE WHEN c.reused_at IS NULL THEN c.base_dur_ms END AS base_dur_ms,
                c.recent_dur_ms,
                CASE WHEN c.reused_at IS NULL THEN c.base_cpu_ms END AS base_cpu_ms,
                c.recent_cpu_ms,
                CASE WHEN c.reused_at IS NOT NULL THEN 0 ELSE c.base_execs END AS base_execs,
                c.recent_execs,
                CASE WHEN c.reused_at IS NOT NULL THEN 0 ELSE c.base_plans END AS base_plans,
                c.recent_plans,
                c.query_text_sample,
                c.last_execution_time,
                c.recent_last_run,
                CASE WHEN c.reused_at IS NOT NULL THEN 0 ELSE c.base_aborted_execs END AS base_aborted_execs,
                CASE WHEN c.reused_at > $2 THEN COALESCE(n.recent_aborted_execs, 0) ELSE c.recent_aborted_execs END AS recent_aborted_execs,
                CASE WHEN c.reused_at IS NULL THEN c.base_aborted_cpu_us END AS base_aborted_cpu_us,
                CASE WHEN c.reused_at > $2 THEN n.recent_aborted_cpu_us ELSE c.recent_aborted_cpu_us END AS recent_aborted_cpu_us,
                CASE WHEN c.reused_at IS NULL THEN c.base_aborted_dur_us END AS base_aborted_dur_us,
                CASE WHEN c.reused_at > $2 THEN n.recent_aborted_dur_us ELSE c.recent_aborted_dur_us END AS recent_aborted_dur_us,
                CASE WHEN c.reused_at IS NOT NULL THEN 0 ELSE c.base_exception_execs END AS base_exception_execs,
                CASE WHEN c.reused_at > $2 THEN COALESCE(n.recent_exception_execs, 0) ELSE c.recent_exception_execs END AS recent_exception_execs,
                CASE WHEN c.reused_at IS NULL THEN c.base_exception_cpu_us END AS base_exception_cpu_us,
                CASE WHEN c.reused_at > $2 THEN n.recent_exception_cpu_us ELSE c.recent_exception_cpu_us END AS recent_exception_cpu_us,
                CASE WHEN c.reused_at IS NULL THEN c.base_exception_dur_us END AS base_exception_dur_us,
                CASE WHEN c.reused_at > $2 THEN n.recent_exception_dur_us ELSE c.recent_exception_dur_us END AS recent_exception_dur_us,
                c.base_hours,
                c.recent_hours,
                c.base_fail_hours,
                c.recent_fail_hours,
                c.last_plan
            FROM reuse_checked AS c
            LEFT JOIN current_failures AS n ON n.database_name = c.database_name AND n.query_id = c.query_id
        ),
        flagged AS (
            SELECT
                j.*,
                (j.recent_dur_ms - j.base_dur_ms) * 100.0 / NULLIF(j.base_dur_ms, 0) AS duration_regression_percent,
                (j.recent_cpu_ms - j.base_cpu_ms) * 100.0 / NULLIF(j.base_cpu_ms, 0) AS cpu_regression_percent,
                /* #6781: CPU per run up more than the gate AND at least CostMinAddedCpuMs of added CPU over the window. */
                {{PerformanceMonitor.Common.QueryStoreRegressionRules.CostTestSql("j")}} AS is_cost,
                COALESCE(j.recent_aborted_execs >= {{FailureMinRecentRuns}}
                    AND (j.base_aborted_execs = 0 OR j.base_fail_hours = 0
                         OR (j.recent_aborted_execs / NULLIF(j.recent_fail_hours, 0)) >= {{FailureRateMultiple}} * (j.base_aborted_execs / NULLIF(j.base_fail_hours, 0))), false) AS is_timeouts,
                COALESCE(j.recent_exception_execs >= {{FailureMinRecentRuns}}
                    AND (j.base_exception_execs = 0 OR j.base_fail_hours = 0
                         OR (j.recent_exception_execs / NULLIF(j.recent_fail_hours, 0)) >= {{FailureRateMultiple}} * (j.base_exception_execs / NULLIF(j.base_fail_hours, 0))), false) AS is_errors
            FROM compared AS j
        ),
        qualified AS (
            SELECT
                f.*,
                CASE
                    WHEN NOT f.is_cost THEN 0
                    /* #7592: a cost row that added under a minute of duration over the window and under a second per run is LOW, whatever its percent. */
                    WHEN {{PerformanceMonitor.Common.QueryStoreRegressionRules.GradeFloorSql("f")}} THEN 1
                    WHEN f.duration_regression_percent > 100 THEN 4
                    WHEN f.duration_regression_percent > 50 THEN 3
                    WHEN f.duration_regression_percent > 25 THEN 2
                    ELSE 1
                END AS cost_rank,
                GREATEST(
                    CASE WHEN NOT f.is_timeouts THEN 0
                         WHEN f.base_aborted_execs = 0 OR f.base_fail_hours = 0
                              OR (f.recent_aborted_execs / NULLIF(f.recent_fail_hours, 0)) >= {{FailureHighMultiple}} * (f.base_aborted_execs / NULLIF(f.base_fail_hours, 0)) THEN 3
                         ELSE 2 END,
                    CASE WHEN NOT f.is_errors THEN 0
                         WHEN f.base_exception_execs = 0 OR f.base_fail_hours = 0
                              OR (f.recent_exception_execs / NULLIF(f.recent_fail_hours, 0)) >= {{FailureHighMultiple}} * (f.base_exception_execs / NULLIF(f.base_fail_hours, 0)) THEN 3
                         ELSE 2 END) AS failure_rank,
                (f.recent_dur_ms - f.base_dur_ms) * f.recent_execs AS additional_duration_ms
            FROM flagged AS f
            WHERE (f.is_cost OR f.is_timeouts OR f.is_errors)
            /* #6654: a dropped database's queries are left out here, before the rank and the cap, so they cannot fill the page. */
           {{DatabaseFilter.ExcludeClause("f.database_name", ExcludeToken)}}
            /* #6654: the monitor's own statement is left out before the cap too. The collector's drop of it never fires on Darling
               (the text arrives separately, so the row it tests is empty), so the stored statement is found by the shared read-side
               predicate: the marker against the text in query_store_text, with the MAX(query_text) sample as its fallback.
               #5506: the text test is a primary-key probe per row, and it reads only recent-side columns, so written as a plain
               AND the planner ran it below the baseline join on every candidate key (37.8k probes, 12 s cold on a measured store)
               while the flags below keep about 3k. The CASE puts the flags in front of it and reads the baseline-side columns the
               flags come from, so the probe runs only on rows that already pass them. The result is the same: a row the flags
               drop was dropped by the WHERE above anyway. */
            AND   CASE WHEN (f.is_cost OR f.is_timeouts OR f.is_errors)
                       THEN {{SelfTestOpen}}{{QueryStoreSelfStatement.NotSelfOfKeyedText("$1", "f.database_name", "f.query_id", flaggedSample)}}{{SelfTestClose}}
                       ELSE false END
        ),
        ranked AS (
            SELECT
                q.*,
                ROW_NUMBER() OVER
                (
                    PARTITION BY q.is_cost
                    ORDER BY CASE WHEN q.is_cost THEN COALESCE(q.additional_duration_ms, 0) ELSE q.recent_aborted_execs + q.recent_exception_execs END DESC,
                             q.database_name, q.query_id
                ) AS class_rn,
                COUNT(*) FILTER (WHERE q.is_cost) OVER () AS cost_total,
                COUNT(*) FILTER (WHERE NOT q.is_cost) OVER () AS failure_total,
                COUNT(*) OVER () AS total_count
            FROM qualified AS q
        ),
        slots AS (
            /* Failure-only rows: their share of the cap, or more when the cost rows leave slots free. Cost rows take the rest. */
            SELECT
                GREATEST(LEAST(MAX(failure_total), CAST(@@LIMIT AS integer) / {{FailureShareDivisor}}),
                         LEAST(MAX(failure_total), CAST(@@LIMIT AS integer) - MAX(cost_total))) AS failure_slots
            FROM ranked
        )
        SELECT
            r.database_name,
            r.query_id,
            r.base_dur_ms AS baseline_duration_ms,
            r.recent_dur_ms AS recent_duration_ms,
            r.duration_regression_percent,
            r.base_cpu_ms AS baseline_cpu_ms,
            r.recent_cpu_ms AS recent_cpu_ms,
            r.cpu_regression_percent,
            COALESCE(r.additional_duration_ms, 0) AS additional_duration_ms,
            r.base_execs AS baseline_exec_count,
            r.recent_execs AS recent_exec_count,
            r.base_plans AS baseline_plan_count,
            r.recent_plans AS recent_plan_count,
            CASE GREATEST(r.cost_rank, r.failure_rank)
                WHEN 4 THEN 'CRITICAL'
                WHEN 3 THEN 'HIGH'
                WHEN 2 THEN 'MEDIUM'
                ELSE 'LOW'
            END AS severity,
            /* #2150: text comes from collect.query_store_text now, and this projection's grain is exactly
               that table's key, so it resolves here as a keyed lookup per output row, not inside the aggregate.
               #5506: it is a scalar subquery, not a join. The planner expected about 3M rows in ranked where
               the real count is 3 to 4 thousand, so a join hashed the server's whole text table to label 30
               rows. The primary key is (server_id, database_name, query_id), so the subquery returns one row
               or NULL, as the join did.
               The MAX(query_text) sample stays as the fallback: it is where text lived before the
               cutover, and it is what keeps the regression rows readable for existing history. */
            COALESCE((SELECT {{QueryStoreTextStore.TextFor("x", "r.recent_last_run")}}
                      FROM query_store_text AS x
                      WHERE x.server_id = $1
                      AND   x.database_name = r.database_name
                      AND   x.query_id = r.query_id), {{rankedSample}}) AS query_text_sample,
            r.last_execution_time,
            /* #5506: why the row is here: cost, timeouts, errors, or a combination in that order, comma separated. */
            array_to_string(ARRAY_REMOVE(ARRAY[
                CASE WHEN r.is_cost THEN 'cost' END,
                CASE WHEN r.is_timeouts THEN 'timeouts' END,
                CASE WHEN r.is_errors THEN 'errors' END], NULL), ',') AS regression_reason,
            r.base_aborted_execs AS base_aborted_count,
            r.recent_aborted_execs AS recent_aborted_count,
            r.base_aborted_cpu_us / NULLIF(r.base_aborted_execs, 0) / 1000.0 AS base_aborted_cpu_ms,
            r.recent_aborted_cpu_us / NULLIF(r.recent_aborted_execs, 0) / 1000.0 AS recent_aborted_cpu_ms,
            r.base_aborted_dur_us / NULLIF(r.base_aborted_execs, 0) / 1000.0 AS base_aborted_dur_ms,
            r.recent_aborted_dur_us / NULLIF(r.recent_aborted_execs, 0) / 1000.0 AS recent_aborted_dur_ms,
            r.base_exception_execs AS base_exception_count,
            r.recent_exception_execs AS recent_exception_count,
            r.base_exception_cpu_us / NULLIF(r.base_exception_execs, 0) / 1000.0 AS base_exception_cpu_ms,
            r.recent_exception_cpu_us / NULLIF(r.recent_exception_execs, 0) / 1000.0 AS recent_exception_cpu_ms,
            r.base_exception_dur_us / NULLIF(r.base_exception_execs, 0) / 1000.0 AS base_exception_dur_ms,
            r.recent_exception_dur_us / NULLIF(r.recent_exception_execs, 0) / 1000.0 AS recent_exception_dur_ms,
            /* Executions per hour, so the baseline (7 days) and the recent window (hours_back) compare in one unit. */
            r.base_execs / NULLIF(r.base_hours, 0) AS baseline_regular_per_hour,
            r.recent_execs / NULLIF(r.recent_hours, 0) AS recent_regular_per_hour,
            /* #6750: the failure rates divide by the hours the failure arm's own table holds (base_fail_hours, recent_fail_hours). */
            r.base_aborted_execs / NULLIF(r.base_fail_hours, 0) AS baseline_aborted_per_hour,
            r.recent_aborted_execs / NULLIF(r.recent_fail_hours, 0) AS recent_aborted_per_hour,
            r.base_exception_execs / NULLIF(r.base_fail_hours, 0) AS baseline_exception_per_hour,
            r.recent_exception_execs / NULLIF(r.recent_fail_hours, 0) AS recent_exception_per_hour,
            /* #6128: the rows that passed the flags, before the cap. */
            r.total_count,
            /* #14284: the plan of the last run of any outcome in the recent window. */
            r.last_plan[2] AS recent_plan_id
        FROM ranked AS r
        CROSS JOIN slots AS s
        WHERE (r.is_cost AND r.class_rn <= CAST(@@LIMIT AS integer) - s.failure_slots)
        OR    (NOT r.is_cost AND r.class_rn <= s.failure_slots)
        ORDER BY r.is_cost DESC,
                 CASE WHEN r.is_cost THEN COALESCE(r.additional_duration_ms, 0) END DESC,
                 r.recent_aborted_execs + r.recent_exception_execs DESC,
                 r.database_name,
                 r.query_id
        LIMIT @@LIMIT
        """;
}
