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
/// The 7-day baseline of the Query Store regressions read (get_query_store_regressions, its web page and the viewer's
/// Regressions grid), built from per-day totals instead of re-reading the wide rows on every call (#5506, on #5448).
///
/// <para><b>Why.</b> The read compares a recent window with the 7 days before it. Measured on a 210-server store, almost every
/// call took the wide-table arm and read every wide row of 7 days plus a margin, about 1.2 KB each, to rebuild a baseline
/// whose closed days never change. <c>collect.plan_regression_daily</c> (V168, #5448) already holds one row per plan per day:
/// executions and the sums of <c>avg_cpu_time_us * execution_count</c> and <c>avg_duration_us * execution_count</c>. A whole
/// day that is VALID (<c>built_seq = late_seq</c>, <see cref="PlanRegressionDaily.BuiltDaysSql"/>) is read from there; every
/// other part of the baseline window is read live from the source the read already uses.</para>
///
/// <para><b>The seam is exact, by construction.</b> Both halves assign an interval to the day of its latest snapshot's
/// <c>last_execution_time</c> (naive UTC), the column <c>plan_regression_daily</c> rows by. The baseline is the intervals with
/// <c>last_execution_time</c> in [baseline start, window start). The built half takes the rows of the run days (whole days that
/// are valid and lie wholly inside that range); the live half takes the rows in the range whose
/// <c>last_execution_time::date</c> is NOT a run day. Each row has one <c>last_execution_time</c>, so it is in exactly one half:
/// none is counted twice and none is dropped. The recent window is <c>last_execution_time &gt;= window start</c>, the same
/// timestamp, so no interval is in both the baseline and the recent window either (the old definition, by
/// <c>collection_time</c>, counted an interval that straddled the window start in both). The index ranges on
/// <c>first_execution_time</c> the live half uses (<see cref="LowEnd"/>, <see cref="HighStart"/>) skip the heap of the run
/// days; they only narrow the scan, the date test is what decides membership, and an interval's
/// <c>first_execution_time</c> is within a day before its <c>last_execution_time</c>
/// (<see cref="PlanRegressionDaily.BuildDaySql"/>'s bound).</para>
///
/// <para><b>Regular executions only.</b> <c>collect.query_store_interval_latest</c>, and so the daily totals, keep only
/// <c>execution_type_desc = 'Regular'</c>. So the whole read (baseline, both halves, and the recent window) counts Regular
/// executions: a baseline that kept Aborted and Exception runs on some days and not others would not add up, and a recent window
/// that kept them against a baseline that did not would flag every query that times out at a steady rate.
/// <c>get_query_store_aborts</c> reports the others.</para>
///
/// <para><b>Aborted and Exception runs beside the cost (#5506, Erik 2026-10-21).</b> Counting only Regular runs hides what a
/// timeout or an error does: one 30 s timeout among 1,000 fast runs barely moves an average, and blending them in would hide
/// it the same way. So the read reports THREE groups per query, baseline and recent, side by side: Regular (the cost the gate
/// compares), Aborted (timeouts, cancels) and Exception (errors), each with an execution count and CPU and duration per
/// execution (weighted by execution count, NULL when the count is 0), and a count per hour for each, because the recent window
/// and the baseline differ in length. The Aborted and Exception rows are read live from the wide table (or the raw table) for
/// both sides; the daily totals hold none. A query is flagged for COST (Regular CPU up more than <see cref="CostGatePercent"/>%, with at least <see cref="CostMinAddedCpuMs"/> ms of added CPU over the window, #6781),
/// for TIMEOUTS or ERRORS (that group's per-hour rate in the recent window at least <see cref="FailureRateMultiple"/> times the
/// baseline's, or any at all where the baseline had none, with at least <see cref="FailureMinRecentRuns"/> such runs in the
/// recent window), or for several; <c>regression_reason</c> says which.</para>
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
    /// in both places, so the planner can match the read to the background partial index
    /// (<see cref="QueryStoreBackgroundIndexes.WideNonRegularFirstExec"/>). Without the index the read still answers, just
    /// slower. Hand-kept in step with that spec's <c>IndexDefinition</c>; the live test builds the index and checks the plan
    /// uses it.</summary>
    public const string NonRegularPredicate = "execution_type_desc <> 'Regular'";

    /// <summary>
    /// What <see cref="ResolveAsync"/> decided: the run days to read from the daily totals, and the two bounds of the live
    /// half's <c>first_execution_time</c> ranges. <see cref="LowEnd"/>: the live low range is
    /// <c>first_execution_time &lt; LowEnd</c>. <see cref="HighStart"/>: the live high range is
    /// <c>first_execution_time &gt;= HighStart</c>. With no run day both are the window start, so the low range alone is the
    /// whole baseline and the high range is empty.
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
        /// The watermark of the partial day at the end of <see cref="RecentDays"/> (#9606), the value of
        /// <see cref="RecentThroughToken"/>: the totals of that day hold its rows whose <c>first_execution_time</c> is below this
        /// instant (<see cref="PlanRegressionDaily.BuildDaySql"/>), and the recent arm reads its rows at or above it live. It lies
        /// strictly inside the day, so the day is its date. Null when every recent day is a whole build: the statement then keeps
        /// no row of a recent day live.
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
        /// The start of the hours the read HOLDS (#6750), the value of <see cref="HoursHeldStartToken"/>: set by the caller
        /// through <see cref="WithHoursHeldStart"/> to the later of the start the plan reads from and THIS SERVER's data start,
        /// the same instant the answer reports as <c>effective_start</c> (the per-server <see cref="DataWindowFloor"/> probe).
        /// The plan's start alone is the same for every server, and the store-wide chunk floor reads the oldest chunk of
        /// every server, so neither says when this server's data begins. Null for a plan built by hand: callers then bind the
        /// start they bind for the row filters, which is the read before this property existed. Used only by the
        /// <c>windows</c> CTE: every row filter keeps the baseline start, so the rows read do not depend on it.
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
        /// #11220: the starts of the whole 4-day blocks (<see cref="PlanRegressionBlock"/>) the baseline arm reads in place of their days' daily rows.
        /// Every block's four days are in <see cref="RunDays"/>, which keeps them: the live half still leaves those days out, so each day is in exactly one
        /// part. Empty (the default and every fallback) reads <see cref="RunDays"/> from <c>plan_regression_daily</c> alone.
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
        /// #11358: the day of an as-of window's first partial day (the window start's date), set only when its recent arm reads that day's rows from the
        /// day's whole daily build less what the baseline's live ranges already read (<see cref="ChooseFirstDayCut"/>) in place of the day's interval rows.
        /// Null (the default and every fallback) keeps the recent arm's live low range as it was.
        /// </summary>
        public DateOnly? FirstDayCut { get; init; }

        /// <summary>#11358: with <see cref="FirstDayCut"/>, the recent arm's live low range starts here (<c>first_execution_time &gt;= FirstDayLowStart</c>): the first recent
        /// day's midnight on the UTC day grid, that midnight less the live floor otherwise (<see cref="WithMeasuredHighStart"/>). Until then the widest floor,
        /// the whole <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>.</summary>
        public DateTime FirstDayLowStart { get; init; }
    }

    /// <summary>
    /// Where each arm of the table read starts (#6750), from <see cref="ResolveSpansAsync"/>. <see cref="RegularStart"/> serves the
    /// Regular (cost) baseline and the recent arm, <see cref="FailureStart"/> serves <c>nonregular_rows</c> (the Aborted and Exception
    /// runs, which only the wide table holds). <see cref="RegularFromLatestAllowed"/> false sends the Regular arms to the wide table,
    /// whose proven start is <see cref="FailureStart"/>, so the two starts are then equal. <see cref="LatestFloor"/> is latest's own
    /// floor for this server, for the floor clause of <see cref="LatestCoversRegularArms"/>. <see cref="BaselineDay"/> is the
    /// requested baseline start's midnight, set only where the Regular start came from latest's floor and so lies after it: the
    /// built days may then move the start down to it (<see cref="ExtendToBuiltFirstDay"/>).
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
    /// The exact start of each arm of the table read (#6750). Before this every arm bound the gate's clamp, max(baseline start, raw's
    /// floor). On the large production store raw keeps about 4 days, so at 168 hours the cost baseline was empty and the recent arm
    /// was cut to raw's floor, while <c>query_store_interval_latest</c> (the Regular rows, 15 days) and the wide table (the Aborted and
    /// Exception rows, 10 days) still held them.
    /// <list type="bullet">
    /// <item>Raw's floor at or before <paramref name="baselineStart"/> (the clamp is the baseline start): every arm starts there, the
    /// read before #6750.</item>
    /// <item>The failure arm: <paramref name="wide"/>'s <see cref="QueryStoreIntervalWide.WideReadPlan.ReadStart"/>, the wide table's
    /// <see cref="QueryStoreIntervalWide.ExactBelowFloorStart"/> after its cadence and gap verdict.</item>
    /// <item>The Regular arms: <see cref="QueryStoreIntervalWide.ExactBelowFloorStart"/> over latest, from the baseline start rounded
    /// down to midnight (a baseline of 7 to 8 days, so its first day can come whole from the daily totals instead of a live edge),
    /// latest's coverage claim and latest's floor plus <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>, with the cadence and gap
    /// verdict keyed on latest's floor. Where that start does not exist or the verdict refuses, the clamp. Where latest cannot serve
    /// from it (a pending batch, no coverage, coverage or floor after it) or the wide table reaches further, the Regular arms read the
    /// wide table from the failure arm's start. Latest drops whole days at 15 days, so on a full store its floor plus 26 hours is
    /// 02:00 of the baseline's first day. That start is not final: <see cref="ResolveAsync"/> moves it down to the midnight
    /// (<see cref="ArmSpans.BaselineDay"/>) when that day is a whole valid build at the head of the run
    /// (<see cref="ExtendToBuiltFirstDay"/>).</item>
    /// </list>
    /// Reads latest's coverage inputs and its floor (<see cref="QueryStoreIntervalLatest.PlainTableFloorSql"/>, which the retention
    /// pass warms after a drain) inside the caller's transaction. A fault propagates, so the caller falls back to raw.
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
        var below = QueryStoreIntervalWide.ExactBelowFloorStart(clamp, baselineStart.Date, f, latestFloor);
        if (below is { } b && latestFloor is DateTime lf)
        {
            var verdict = await QueryStoreIntervalWide.CadenceAllowsAsync(
                connection, serverId, lf, commandTimeoutSeconds, logger, cancellationToken, QueryStoreIntervalLatest.TableName, inTransaction: true);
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
    /// <paramref name="spans"/> with the cost start <see cref="ResolveAsync"/> chose (#6750, <see cref="Plan.RegularStart"/>), so the
    /// Regular binds, <see cref="WithArmStarts"/> and <c>cost_baseline_start</c> follow it. Unchanged when the plan kept the start it was
    /// given. The Darling as-of read's edge-margin lookup does not follow the plan's start: it runs before the plan, from the lowest
    /// start the plan can choose (the lower of the two arm starts and <see cref="ArmSpans.BaselineDay"/>), because its trust test is
    /// relative to its start and a later one would trust a measured margin the plan's own start would not.
    /// </summary>
    public static ArmSpans WithPlanStart(ArmSpans spans, Plan plan) =>
        plan.RegularStart is DateTime start && start != spans.RegularStart ? spans with { RegularStart = start } : spans;

    /// <summary>
    /// <paramref name="plan"/> with <see cref="Plan.HoursHeldStart"/> set (#6750): the later of <paramref name="planStart"/>, the
    /// start the plan's statement reads from (the requested baseline start on the raw arm, the gate's clamp on the table arm),
    /// and <paramref name="dataStart"/>, where this server's Query Store data starts. <paramref name="dataStart"/> is the value
    /// the answer reports as <c>effective_start</c> (the <see cref="DataWindowFloor"/> probe over the baseline window), so the
    /// note and the divisors name one instant. Null (no coverage, or the probe failed) keeps <paramref name="planStart"/>.
    /// </summary>
    public static Plan WithHoursHeldStart(Plan plan, DateTime planStart, DateTime? dataStart) =>
        plan with { HoursHeldStart = dataStart is DateTime data && data > planStart ? data : planStart };

    /// <summary>
    /// The table read's plan with the start of each arm's hours held (#6750): <see cref="Plan.HoursHeldStart"/> for the Regular arms and
    /// <see cref="Plan.FailureHoursHeldStart"/> for the failure arm. An arm that starts below raw's floor (<paramref name="clamp"/>)
    /// holds its hours from its own start: that start is the table's proof of complete history for this server, and it is at least the
    /// server's own floor in that table plus a day. An arm at the clamp keeps the rule of <see cref="WithHoursHeldStart"/>, the later of
    /// its start and <paramref name="dataStart"/> (this server's raw data start), so a store whose raw tier holds the whole baseline
    /// reads as before.
    /// <para>The below-floor hours are deliberately not capped by <paramref name="dataStart"/>:</para>
    /// <list type="number">
    /// <item>A below-floor start is at least this server's own floor in that table plus <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/> (26 h).
    /// The coverage claim and the cadence and gap verdict prove complete history from there. The one exception is the cost start at the
    /// baseline's first midnight (<see cref="ExtendToBuiltFirstDay"/>): that day comes whole from a valid build, which summed the day while
    /// latest still held the day before it, so the baseline holds its hours from the midnight.</item>
    /// <item>Raw's data start for this server is at or after raw's floor, because the older raw chunks are dropped. Capping by it would
    /// shrink the divisor back to raw's few days and overstate the baseline failure rates.</item>
    /// <item>A young server is unaffected. Its own table floor plus 26 h is after raw's floor, so it gets no below-floor start, and its arm
    /// keeps the <see cref="WithHoursHeldStart"/> rule (the later of the arm start and its data start).</item>
    /// </list>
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
    /// #11220: the parameter references of the block tokens (<see cref="RunLooseDaysToken"/>, <see cref="RunBlocksToken"/>,
    /// <see cref="RecentLooseDaysToken"/>, <see cref="RecentBlocksToken"/>), numbered from <paramref name="firstFree"/>, the first number after the twin's last
    /// fixed parameter. They run in the order <see cref="AddBlockParameters"/> binds them: the baseline arm's two, then the recent arm's two, each pair only
    /// where its arm takes a block, so the numbers stay dense. A reference is null where its arm takes none.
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
    /// #11220: <paramref name="plan"/> with the whole 4-day blocks each arm may read in place of its days' daily rows. A block is taken by an arm only when
    /// all four of its days are in that arm's own day list (<see cref="PlanRegressionBlock.Select"/>), so a block never spans the two arms, and an open
    /// day (the recent arm's partial last day, <see cref="Plan.RecentPartialThrough"/>) is never in one. The days a taken block covers leave the arm's loose list
    /// and stay in <see cref="Plan.RunDays"/> and <see cref="Plan.RecentDays"/>, which the live arms use to leave every totals-served day out. A block holds
    /// the exact sums of its days' rows, so the arm's answer is the sum over the same rows.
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
    /// #11220: reads the valid blocks once, in the transaction of the built-days read (<see cref="PlanRegressionBlock.ReadValidBlocksAsync"/>: the same snapshot
    /// as the day lists, in a savepoint, so a store without the block tables or a failed read answers none and the plan stays as it is), from the first day
    /// either arm reads, and splits each arm's days with <see cref="WithBlocks"/>.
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
    /// Whether the table arms may take their three Regular arms from <c>query_store_interval_latest</c> (#5506). That table
    /// holds the same latest snapshot per Regular interval as the wide table, at about a third of the row width, so a cold
    /// read takes about a third of the disk reads. It may answer only where it provably holds every row the arms reach from
    /// <paramref name="baselineStart"/>: a coverage row (<paramref name="filledSince"/>) at or before it, no pending batch (a batch
    /// that stored raw and wide but missed latest is not in the claim), and latest's own floor (<paramref name="latestFloor"/>,
    /// <see cref="QueryStoreIntervalLatest.PlainTableFloorSql"/>) at least <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>
    /// before it. The floor clause is the wide gate's clause 3 for latest: retention drops latest by whole days of
    /// <c>first_execution_time</c>, and an interval that ran at or after the baseline start may have begun up to a day before it.
    /// Before #6750 the clause was not needed, because the start passed here was always the wide gate's clamp and latest keeps
    /// 15 days against the wide table's 10. The per-arm start (<see cref="ResolveSpansAsync"/>) reaches below that clamp, so the
    /// floor is now checked. A null floor (latest holds no row for the server) passes, as the clause did not exist before.
    /// Otherwise the arms read the wide table.
    /// <para>#6750: the clause is about the LIVE arms, the only part that reads latest's rows as they are now. When the cost
    /// baseline starts at its first midnight from the built totals (<see cref="ExtendToBuiltFirstDay"/>), the live low arm reads
    /// nothing below the run's first day, so <see cref="ResolveAsync"/> checks the start the live arms would read from without
    /// that day (latest's floor plus the margin), never the lower start the built day serves.</para>
    /// </summary>
    public static bool LatestCoversRegularArms(DateTime? filledSince, bool hasPending, DateTime? latestFloor, DateTime baselineStart)
    {
        var start = DateTime.SpecifyKind(baselineStart, DateTimeKind.Unspecified);
        return !hasPending && filledSince is DateTime f && f <= start
            && (latestFloor is not DateTime h || h + QueryStoreIntervalWide.PurgeEdgeMargin <= start);
    }

    /// <summary>
    /// The high live range's start raised from the last run day's midnight to the next midnight minus
    /// <paramref name="edgeMargin"/> (#5506), on the latest form only. A row of the high range has its last execution on a
    /// day after the run, so at or after that next midnight, and its first execution is within one interval before its last
    /// (both inside one Query Store interval, on the monitored server's clock). The callers pass <see cref="LiveFloorFor"/>
    /// (#11220): the server's longest interval itself. That is enough because a row of the high range starts no further below
    /// the next midnight than one interval, so no row starts below the raised bound. A read placed by <c>collection_time</c>
    /// needs more (<see cref="QueryStoreIntervalWide.ResolveEdgeMarginAsync"/>: the interval plus the collector's catch-up,
    /// look-back and cadence), and this one does not, since it places the range by <c>last_execution_time</c>. Any margin at or
    /// above the longest interval returns the same rows, and a wider one only reads more of them. Never below today's bound, so
    /// the full 27 hour 10 minute margin leaves it as it is. Not applied to the wide form: measured on a production store, the narrower range flipped the wide table's plan
    /// from a bitmap scan to a slower plain index scan, while on latest it cut the last run day's node from about 116 MB to
    /// 12 MB read cold, the plan unchanged.
    /// <para><b>#11220, <paramref name="onUtcDayGrid"/>.</b> The margin still reads the day partition before the next midnight: its last
    /// hour holds rows of intervals that ended before the midnight, which the daily totals already count, and each of them is read from
    /// the heap and dropped (a cold first call spent half a second there for no row). When no interval can straddle a UTC midnight a row
    /// whose last execution is at or after the midnight has its first execution there too, so the range starts at the midnight and the
    /// partition before it is excluded. That holds when Query Store cuts its intervals on their length counted from UTC midnight, and
    /// one length throughout divides a day (<see cref="QueryStoreIntervalWide.ResolveEdgeMarginSpanAndGridAsync"/>). The cut was observed
    /// on Query Store's own interval start times, not documented, and a server whose time zone is off the whole hour might cut on local
    /// time, so the callers pass the value <see cref="ShowsUtcDayGridAsync"/> returns, which checks it from the rows of the server the
    /// raised range reads. A server that cannot show the grid keeps the margin.</para>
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
    /// #11220: whether the server's own rows show the UTC day grid that <see cref="WithMeasuredHighStart"/> needs to start a high live range
    /// at a midnight. <paramref name="onUtcDayGrid"/> is the length test (<see cref="QueryStoreIntervalWide.ResolveEdgeMarginSpanAndGridAsync"/>,
    /// <paramref name="intervalLength"/> its one length, <paramref name="edgeMargin"/> the margin the callers pass <see cref="WithMeasuredHighStart"/>).
    /// For each high range the midnight start would raise above what the margin gives (a range capped at the partial day's watermark may not be
    /// raised at all), this reads the first 32 rows of the wide table at or after the range's midnight start (the rows the raised range reads
    /// anyway, ascending through the <c>(server_id, first_execution_time)</c> index) and answers true only when every such range returned at
    /// least one row and every row's <c>interval_start_time_utc</c> is not NULL and a whole number of lengths after its UTC midnight. A server
    /// whose intervals sit at half past the hour, a row from before the column existed, or a range with no row yet all answer false, and the
    /// caller keeps the margin. One statement, run once per read, and not run when the length test already failed or no range would be raised.
    /// The latest table does not carry the interval start, so the wide table is read.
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
    /// #11220: the <c>first_execution_time</c> floor of the live arms (the baseline's low arm, the recent arm and the failure arm, and
    /// the recent days' text probe), written as seconds so it is text of its own. <see cref="QueryStoreIntervalWide.WithEdgeMargin"/>
    /// rewrites <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/> and leaves this alone, and <see cref="WithLiveFloor"/> rewrites
    /// this and nothing else. Unrewritten it is the same 27 hours and 10 minutes as <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>,
    /// so a statement that never meets <see cref="WithLiveFloor"/> reads what it read before.
    /// </summary>
    public static readonly string LiveFloorMarginSql =
        $"interval '{(long)Math.Ceiling(QueryStoreIntervalWide.PurgeEdgeMargin.TotalMinutes) * 60} seconds'";

    /// <summary>
    /// #11220: how far below an edge the live arms read <c>first_execution_time</c>, from the server's longest interval
    /// (<paramref name="longestSpan"/>, <see cref="QueryStoreIntervalWide.ResolveEdgeMarginAndLongestSpanAsync"/>'s second answer: a
    /// day wherever the length cannot be trusted). Every live arm keeps a row by its <c>last_execution_time</c> (at or after the
    /// edge) and floors <c>first_execution_time</c> below the edge. A row's first and last execution lie inside one Query Store
    /// interval, so they are no further apart than that interval is long, and a row whose last execution is at or after the edge
    /// has a first execution at or after the edge less the longest interval. That argument holds for any length (one that does not
    /// divide a day too), for any offset of the server's clock (the two stamps are of one clock, stored as UTC, and only their
    /// difference counts), and for a length that changed inside the window (the longest length any capture reports over the read's window is the one used, and a server whose captures do not reach
    /// back a day before it, or have a database with none, gets the day). It does not
    /// rely on where intervals start. <see cref="QueryStoreIntervalWide.EdgeMarginFor"/> adds the collector's catch-up, replica
    /// look-back and a cadence to that, for reads that place their window by <c>collection_time</c>. These arms place it by
    /// <c>last_execution_time</c>, so the addition read about three hours more than any row could need. A span of a day or more
    /// keeps the full <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>.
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
    /// Picks the run days for a baseline of [<paramref name="baselineStart"/>, <paramref name="windowStart"/>) from the built
    /// days of one server. A day is taken only when it is a WHOLE valid build (no watermark: a partial build leaves part of its
    /// day live, and the open days read live) that lies wholly inside the baseline: its midnight is at or after the baseline
    /// start and its next midnight is at or before the window start. The days must be one run of consecutive days, because the
    /// live half's index ranges are the two ends outside it: the LONGEST run is taken (the later one on a tie) and a valid day
    /// beside a stale one is read live. The read runs inside the caller's transaction, under a savepoint it always rolls back
    /// to, so a store without the table (or a failed statement) costs the speedup and leaves the transaction usable; the
    /// answer is then the all-live plan.
    ///
    /// <para><b>Two gates the built days need (#5506, the review of #6260).</b> (1) <b>Pending.</b> A day reads valid
    /// (<c>built_seq = late_seq</c>) even when a late batch for it failed its apply into <c>query_store_interval_latest</c> and
    /// went pending (the trigger bump rolls back with the failed apply), while the wide table already holds those executions.
    /// So the totals would undercount. PLAN_REGRESSION takes built days only after <c>QueryStoreIntervalLatest.ReadsTableAsync</c>
    /// says there is no pending batch (<c>ReadSourceInputsSql</c>); this read asks the same question first, and with any pending
    /// batch for the server it reads every day live. (2) <b>The raw floor.</b> On the raw arm
    /// (<paramref name="clampToRawFloor"/>) the live rows start where raw's oldest chunk does, and the tool's
    /// <c>effective_start</c> says so; a whole day below that floor must not come from the totals, or the baseline would hold
    /// days the notice says were not read. The start is raised to the floor (the same <c>query_store_stats</c> chunk catalog
    /// <c>RawChunkFloorSql</c> reads). The wide arm already passes the gate's clamped start.</para>
    ///
    /// <para><b>The Regular arms' table.</b> The same inputs also decide <see cref="Plan.RegularFromLatest"/>
    /// (<see cref="LatestCoversRegularArms"/>): a pending batch, or latest's coverage starting after the baseline start, sends
    /// the table arms back to the wide table, and so does any fault here (the all-live plan).</para>
    ///
    /// <para><b>The recent window's whole days (#5506).</b> With <paramref name="windowEnd"/> given, the same built days also
    /// give <see cref="Plan.RecentDays"/> (<see cref="ChooseRecent"/>), only where every gate holds: the Regular arms read
    /// latest (no pending batch, coverage at or before the baseline start), this is not the raw arm, and the window end is at
    /// or after latest's <c>applied_through</c>, read here in the same snapshot. The daily totals have no upper
    /// <c>collection_time</c> bound, so a window that ends before a row of the day was collected must read that day live.
    /// Any fault leaves no recent day.</para>
    ///
    /// <para><b>The open day (#9606).</b> Under the same gates the day after those whole days, or the latest open day when
    /// there is none, is read from the totals up to its partial build's watermark (<see cref="ChooseRecentPartial"/>,
    /// <see cref="Plan.RecentPartialThrough"/>), and only its rows from the watermark on are read live.</para>
    ///
    /// <para><b>An anchored read (#11358).</b> With <paramref name="anchored"/> the window end is the as-of instant, below
    /// <c>applied_through</c>, so the gate above is not asked. The recent days are the whole builds that closed by the end minus
    /// <see cref="PlanRegressionDaily.AsOfWholeMargin"/> (<see cref="ChooseRecentAsOf"/>, which gives the argument), and there is no open day.</para>
    ///
    /// <para><b>Whole blocks (#11220).</b> With <paramref name="takeBlocks"/> the plan also names the whole 4-day blocks each arm may read in place of its days' daily rows
    /// (<see cref="TakeBlocksAsync"/>, <see cref="WithBlocks"/>), once both day lists are final. The two table reads ask for it. The raw arm (<paramref name="clampToRawFloor"/>)
    /// keeps the daily rows: its text is the fallback's own, which a plan that names blocks would change.</para>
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
    /// #11358: <see cref="ChooseRecent"/> for an anchored (as-of) read, over the whole built days that were whole by <paramref name="windowEnd"/>:
    /// those whose next midnight is at or before <paramref name="windowEnd"/> minus <see cref="WholeMarginFor"/> of
    /// <paramref name="measuredMargin"/>: the read's measured edge margin, capped at <see cref="PlanRegressionDaily.AsOfWholeMargin"/>.
    ///
    /// <para><b>Why such a day's totals are what the store held at the end.</b> A day's totals sum the newest snapshot of each interval whose
    /// last execution is in the day, as the table holds them when the day was built. The as-of answer takes, for each interval, its newest snapshot
    /// collected at or before the end. The two differ only for an interval whose table row was collected AFTER the end (the late set,
    /// <see cref="AsOfLateSelectSql"/>): its newer snapshot is in the totals, the older one is the answer. Every stored row has
    /// <c>first_execution_time &gt; collection_time - PurgeEdgeMargin</c> (<see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>), so a row
    /// collected after the end began after <c>end - PurgeEdgeMargin</c>, and every snapshot of it has its last execution at or after that
    /// first execution. A day that closes by <c>end - PurgeEdgeMargin</c> has every last execution before that, so no interval of the late set
    /// has a snapshot dated on it, in the totals or as of the end. The totals then hold exactly the intervals the as-of read would have kept
    /// from the table, each with its final value, and the late part of the statement dates only after the day. The days are also valid builds
    /// (<c>built_seq = late_seq</c>), so no later write to the table changed them since they were built.</para>
    ///
    /// <para><b>The margin.</b> The cut is the read's measured edge margin (<see cref="WholeMarginFor"/>), the value its <c>asof_late</c> uses,
    /// capped at <see cref="PlanRegressionDaily.AsOfWholeMargin"/> (the whole <c>PurgeEdgeMargin</c>). A server whose interval length is not
    /// trusted, or whose interval is a full day, gets the cap: with a full day interval a row can be collected after the end and still be
    /// dated a day before it, so only the whole <c>PurgeEdgeMargin</c> holds for any server. The PLAN_REGRESSION fact and its drill-down
    /// cut by the same rule, with the margin their late floor measures. Up to about three hours of day coverage is read live at the cap.</para>
    ///
    /// <para><b>The seams.</b> The live ranges and the day lower bounds are <see cref="ChooseRecent"/>'s. A day later than the last one is read
    /// from the table under <c>collection_time &lt;= end</c>, with the late set added, as it was without days.</para>
    /// </summary>
    internal static DateOnly[] ChooseRecentAsOf(
        IEnumerable<PlanRegressionDaily.BuiltDay> built, DateTime baselineStart, DateTime windowStart, DateTime windowEnd, TimeSpan? measuredMargin = null)
    {
        var wholeBy = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified) - WholeMarginFor(measuredMargin);
        return ChooseRecent(built.Where(b => b.ThroughOrDayEnd <= wholeBy), baselineStart, windowStart, windowEnd);
    }

    /// <summary>
    /// #11358: the window's first partial day (the window start's date, D) when an as-of read may take it from D's whole daily build in place of D's interval rows,
    /// else null (the read keeps the live low range it had). The recent arm then reads D as D's daily build less the rows the baseline's live ranges
    /// hold for D (<see cref="Plan.FirstDayCut"/>), which leaves D's rows with a last execution at or after the window start. Every one of these holds:
    /// <list type="bullet">
    /// <item>The window starts inside D (not at its midnight). At a midnight D is not a partial day and there is nothing to cut.</item>
    /// <item>D is a whole valid build in <paramref name="built"/> (<c>built_seq = late_seq</c>, no watermark, at or after <c>filled_since::date + 1</c>, which
    /// <see cref="PlanRegressionDaily.BuiltDaysSql"/> returns), so no later write to the table changed it since it was built.</item>
    /// <item>D closed by the end less the same margin <see cref="ChooseRecentAsOf"/> cuts its days by (<see cref="WholeMarginFor"/>), so the late set holds no interval dated on D
    /// and the totals of D are what the store held at the end (the argument of <see cref="ChooseRecentAsOf"/>).</item>
    /// <item>D - 1 day is at or after <paramref name="baselineStart"/>: the build of D reads collection times from D - 1, and the live read from the baseline start
    /// (<see cref="ChooseRecent"/>'s own bound).</item>
    /// <item>The first recent day is D + 1 day. A row that began on D and last executed on D + 1 is then in D + 1's totals. With a gap after D that row would be
    /// in neither D's totals (they hold a row by its last execution) nor the live low range, which the cut starts at D + 1's midnight.</item>
    /// </list>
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
    /// #11358: the margin <see cref="ChooseRecentAsOf"/> cuts the whole days by. <paramref name="measuredMargin"/> is the read's own edge margin
    /// (<see cref="QueryStoreIntervalWide.ResolveEdgeMarginAndLongestSpanAsync"/>), the very value written into the statement's <c>asof_late</c>
    /// (its <c>first_execution_time &gt;= end - margin</c>), so a day that closed by <c>end - margin</c> holds no snapshot of any interval the late
    /// set holds, by the argument above. At a 60 minute interval that is about four hours, where <see cref="PlanRegressionDaily.AsOfWholeMargin"/>
    /// (27 hours 10 minutes) left yesterday on the live arm for most of the day. It is never more than <see cref="PlanRegressionDaily.AsOfWholeMargin"/>
    /// (<see cref="QueryStoreIntervalWide.EdgeMarginFor"/> caps there), and a server whose interval length is not trusted gets exactly that.
    /// </summary>
    public static TimeSpan WholeMarginFor(TimeSpan? measuredMargin) =>
        measuredMargin is TimeSpan measured && measured < PlanRegressionDaily.AsOfWholeMargin ? measured : PlanRegressionDaily.AsOfWholeMargin;

    /// <summary>
    /// The cost baseline's start, moved down to <paramref name="baselineDay"/> (the requested start's midnight) when the built
    /// totals of that day can serve it (#6750), else <paramref name="regularStart"/> unchanged. Moved only when all hold:
    /// <list type="bullet">
    /// <item><paramref name="regularStart"/> (latest's floor plus <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>) lies after the
    /// midnight and inside that same day. On a full store latest drops whole days at 15 days, so the start is 02:00 of the first
    /// day, which <see cref="Choose"/> could never take whole.</item>
    /// <item>The day is a whole valid build in <paramref name="built"/> (<see cref="PlanRegressionDaily.BuiltDaysSql"/> returns only
    /// days at or after <c>filled_since::date + 1</c>), and the run <see cref="Choose"/> picks from the midnight starts on it: the
    /// days from it to the rest of the run are consecutive whole valid builds. A gap, or a stale first day, keeps the start.</item>
    /// </list>
    /// <para><b>Why the built day is exact although latest no longer holds the day before it.</b> The build of day D summed latest's
    /// rows while latest still held [D - 1, D + 1): the builder reaches 14 days back and latest keeps 15. A valid build
    /// (<c>built_seq = late_seq</c>) means no late row for D landed since. Rows dropped from latest after the build do not change the
    /// build. The 26-hour bound protects only the live read of latest, and with the run starting at the midnight the live low arm
    /// reads nothing below the run's first day.</para>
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
    /// The recent window's days to read from the daily totals (#5506): the whole valid builds D with D at or after the first
    /// midnight at or after <paramref name="windowStart"/>, D + 1 day at or before <paramref name="windowEnd"/>, and D - 1 day
    /// at or after <paramref name="baselineStart"/>, the longest run of consecutive days (the later on a tie), or none.
    ///
    /// <para><b>Why each bound.</b> The daily row of D holds the latest rows with <c>last_execution_time</c> in [D, D + 1),
    /// <c>first_execution_time</c> in [D - 1, D + 1) and <c>collection_time &gt;= D - 1</c> (<see cref="PlanRegressionDaily.BuildDaySql"/>).
    /// The recent arm keeps <c>last_execution_time &gt;= window start</c> (the first bound),
    /// <c>first_execution_time &lt;= window end + slack</c> (the second), and <c>collection_time &gt;= baseline start</c>:
    /// with D - 1 at or after the baseline start the build's collection bound is the tighter one, so the two keep the same
    /// rows. With D - 1 below it, a row of D collected in [D - 1, baseline start) would be in the totals and not in the live
    /// read. The recent arm's upper <c>collection_time</c> bound is the caller's <c>applied_through</c> gate.</para>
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
    /// The partial day the recent arm may read from the daily totals up to its watermark (#9606), after the whole days
    /// <paramref name="recentDays"/> (<see cref="ChooseRecent"/>'s answer), or null. Without it the recent arm reads every
    /// open day live: today, and yesterday from midnight until its whole build lands (about three hours later). At 168
    /// hours that is a day or more of interval rows beside the whole days' totals.
    ///
    /// <para><b>Which day.</b> A valid partial build (<see cref="PlanRegressionDaily.BuiltDaysSql"/>: <c>partial_seq =
    /// late_seq</c>) whose watermark T lies strictly inside its own day D, so its totals hold real rows of D. D passes
    /// <see cref="ChooseRecent"/>'s lower bounds (at or after the first midnight at or after the window start, and D - 1 day at
    /// or after the baseline start), and T is at or before the window end, the totals' upper bound in place of D + 1 day. With
    /// whole days, D must be the day after the last of them, so the live high range has one start; with none, the latest such
    /// day is taken.</para>
    ///
    /// <para><b>Why the seam is exact.</b> The totals of D at T hold the latest rows with <c>last_execution_time</c> in
    /// [D, D + 1) and <c>first_execution_time</c> in [D - 1, T) (<see cref="PlanRegressionDaily.BuildDaySql"/> and
    /// <see cref="PlanRegressionDaily.BuildSliceSql"/>), and while the build is valid no such row was written since: V185's
    /// trigger moves <c>late_seq</c> on every write below a bound that is above every watermark
    /// (<see cref="PlanRegressionDaily.LateTriggerLagHours"/>). The live ranges keep a row of D only when its
    /// <c>first_execution_time</c> is at or after T. Each row of D has one <c>first_execution_time</c>, so it is in exactly one
    /// part. This is the split PLAN_REGRESSION has read by since #5812. Every row of D is in the recent window, because D
    /// starts at or after the window start.</para>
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
    /// at the first day's midnight, the high range starts at the last day's midnight (a row of a later day has its first
    /// execution within a day before its last, at or after the last day's next midnight). #9606: <paramref name="partial"/>
    /// (<see cref="ChooseRecentPartial"/>) is added as the last day, with its watermark as
    /// <see cref="Plan.RecentPartialThrough"/>; the high range then starts at that day's midnight, which is below the
    /// watermark, until <see cref="WithMeasuredHighStart"/> raises it.</summary>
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

    /// <summary>The start of the hours the read holds (#6750), a timestamp parameter used ONLY by the <c>windows</c> CTE
    /// (<c>base_hours</c> and <c>recent_hours</c>); <see cref="Plan.HoursHeldStart"/> is its value, this server's data start or the plan's start, whichever is later. Every row filter keeps
    /// <see cref="BaselineStartToken"/>. Bound right after the databases left out, on every form (MCP <c>$11</c>, viewer
    /// <c>$10</c>), so the recent days' three parameters follow it (MCP <c>$12</c> to <c>$14</c>, viewer <c>$11</c> to
    /// <c>$13</c>) and no number is left unbound.</summary>
    public const string HoursHeldStartToken = "@@HELD";

    /// <summary>The failure arm's baseline start (#6750): <c>nonregular_rows</c>' row filters, on every form (the raw arm binds it to
    /// the same value as <see cref="BaselineStartToken"/>). MCP <c>$12</c>, viewer <c>$11</c>. <see cref="Bind"/> replaces it before
    /// <see cref="BaselineStartToken"/>, whose text it starts with.</summary>
    public const string FailureBaselineStartToken = "@@BF";

    /// <summary>
    /// The table path's work_mem for the regressions statement (#6750), run by the MCP read and the Viewer's. Measured on the large
    /// production store, a cold 168 hour read with the full baseline spilled a 97 MB external merge in the recent arm's sort, over the
    /// store's 64 MB work_mem (the mcp and viewer roles set no override). SET LOCAL inside the read's own transaction, right before the
    /// statement, so it ends with that transaction and no other read pays it.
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
    /// #11220: the block tokens. Only a statement that takes a block names them (<see cref="Statement"/> with <c>runBlocks</c> or <c>recentBlocks</c>), and each
    /// twin numbers them after its last fixed parameter (<see cref="BlockParameterReferences"/>). <see cref="RunLooseDaysToken"/> is the baseline arm's days read
    /// from <c>plan_regression_daily</c> (date[], <see cref="Plan.RunLooseDays"/>), <see cref="RunBlocksToken"/> its block starts (date[], <see cref="Plan.RunBlocks"/>),
    /// and the two <c>@@RECENT</c> tokens the recent arm's. <see cref="RunDaysToken"/> and <see cref="RecentDaysToken"/> keep every day the totals serve, blocks included,
    /// because the live arms leave exactly those days out. None of the four starts with another token's text, so <see cref="Bind"/> replaces them in any order.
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
    /// The recent arm's test that a live row is not already in the daily totals (#9606). A row dated on a recent day is in
    /// them, except a row of the partial day whose <c>first_execution_time</c> is at or after the watermark. With a NULL
    /// watermark <c>IS DISTINCT FROM</c> is true for every row, so the test is the whole-day one,
    /// <c>NOT (date = ANY(days))</c>, and never NULL.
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
    /// The whole statement both twins run, before <see cref="Bind"/> (#5506): the arms, the aggregates and the suffix, one
    /// factory so the twins cannot drift. <paramref name="recentFromDaily"/> (table arms on latest only) is the form that reads
    /// the recent window's whole days from the daily totals (<see cref="RecentDaysArmsSql"/>); every other form is the text
    /// it was before.
    /// </summary>
    public static string Statement(
        bool wide, bool useDailyTotals, bool regularFromLatest = false, bool recentFromDaily = false, bool splitAtEnd = false,
        bool runBlocks = false, bool recentBlocks = false, bool firstDayCut = false)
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
            + "\n" + AggregatesSql(useDailyTotals, runBlocks) + "\n" + suffix;
    }

    /// <summary>The ordinal of <see cref="AsOfAfterEndColumn"/> in an as-of statement's projection: the column after <c>total_count</c>.</summary>
    internal const int AsOfAfterEndOrdinal = 36;

    /// <summary>#11340: the as-of read's note count, as a last column of the statement's own projection. It is computed from <c>asof_late</c>, the
    /// materialized late set the arms already read, so counting the intervals served from a table row collected after the end costs no second
    /// read of it (a separate statement rebuilt the materialized set a second time). The value is the one
    /// <c>AsOfAfterEndCountSql</c> gives: distinct (database, interval) of the late rows that stand on their table row. The column is on every
    /// row of the answer, so an answer with no rows carries no count.</summary>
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
        const string last = "r.total_count";
        if (suffix.Split(last).Length != 2)
        {
            throw new InvalidOperationException("#11340: the projection's last column was not found once in the suffix");
        }

        return suffix.Replace(last, last + ",\n            " + AsOfAfterEndColumn, StringComparison.Ordinal);
    }

    /// <summary>
    /// The raw read's arms (#5506). ONE dedupe over every Regular snapshot collected from the baseline start to the window end
    /// keeps the latest snapshot per interval (#1841); the baseline and the recent window then split that set by the
    /// interval's <c>last_execution_time</c>, so an interval is on one side only. The baseline's live half drops the run
    /// days. $1 server_id, $2 window start, $3 window end, $4 database filter. It has no <c>first_execution_time</c> index to
    /// skip the run days with, so this arm still reads the whole span; it is the fallback, and the baseline it computes is
    /// the same one.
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
                   SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us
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
        nonregular_rows AS (
            /* #5506: the Aborted and Exception rows, the same dedupe, both sides in one set. is_recent splits them at the
               window start by the interval's last_execution_time, the line the Regular arms use. */
            SELECT database_name, query_id, execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time,
                   (last_execution_time >= $2) AS is_recent
            FROM latest
            WHERE rn = 1
            AND   execution_type_desc <> 'Regular'
            AND   last_execution_time >= @@BF
        ),
        """;

    /// <summary>
    /// The interval table's arms (#5506, #5809): <c>query_store_interval_wide</c> holds ONE row per interval, its latest
    /// snapshot, so no dedupe runs. The baseline's live half is two ranges of <c>first_execution_time</c>, the rows before
    /// the run days and the rows from the last run day on (<see cref="Plan"/>), so the heap of the run days is never
    /// touched; the date test inside each range is what decides membership. The recent arm keeps the interval's
    /// <c>last_execution_time</c> at or after the window start, the same line the baseline stops at.
    /// </summary>
    public static readonly string WideArmsSql = TableArms(regularFromLatest: false);

    /// <summary>
    /// <see cref="WideArmsSql"/> with its three Regular arms on <c>query_store_interval_latest</c> (#5506), used where
    /// <see cref="Plan.RegularFromLatest"/> holds. That table keeps one row per Regular interval identity, its latest
    /// snapshot (the wide table's identity minus <c>execution_type_desc</c>, which is always Regular there), so the arms read
    /// the same rows without the <c>execution_type_desc</c> filter, at about 400 bytes a row against about 1.1 KB, through
    /// the same <c>(server_id, first_execution_time)</c> btree per day partition. The Aborted and Exception arm stays on the
    /// wide table: latest holds none of those rows.
    /// </summary>
    public static readonly string LatestArmsSql = TableArms(regularFromLatest: true);

    /// <summary>
    /// <see cref="LatestArmsSql"/> with the recent window's whole days read from <c>plan_regression_daily</c> (#5506), used
    /// where <see cref="Plan.RecentDays"/> is not empty. Measured cold at 168 hours on a production store, the recent arm was
    /// almost all of the read: it read every Regular interval of the window. Here it reads two live ranges, the rows before
    /// the first recent day (<c>first_execution_time &lt; @@RLOW</c>) and the rows from the last one on
    /// (<c>&gt;= @@RHIGH</c>), each without the rows dated on a recent day, plus the days' per-plan totals. Each row has one
    /// <c>last_execution_time</c>, so it is in exactly one part (the seam argument of <see cref="ChooseRecent"/>). All three
    /// parts emit pre-weighted <c>execs</c>, <c>cpu_us</c> and <c>dur_us</c>, and the totals carry no <c>query_text</c>
    /// (<see cref="RecentDaysSuffixSql"/> reads the days' sample where the text table has none).
    /// </summary>
    public static readonly string RecentDaysArmsSql = TableArms(regularFromLatest: true, recentFromDaily: true);

    /// <summary><see cref="LatestArmsSql"/> or <see cref="WideArmsSql"/>, or <see cref="RecentDaysArmsSql"/> on latest with
    /// <paramref name="recentFromDaily"/>.</summary>
    public static string TableArmsSql(bool regularFromLatest, bool recentFromDaily = false) =>
        regularFromLatest ? (recentFromDaily ? RecentDaysArmsSql : LatestArmsSql) : WideArmsSql;

    /// <summary>The recent arm of <see cref="RecentDaysArmsSql"/>: two live ranges and the daily totals of the recent days.</summary>
    /// <param name="lateRecent">#11358: an as-of read's late part (<c>asof_late</c>, the intervals whose table row was stored after the end), empty on
    /// every other form. The days' totals hold no such interval (<see cref="ChooseRecentAsOf"/>), so the late part adds the rows the live ranges cannot carry.</param>
    /// <param name="recentBlocks">#11220: the daily part reads the arm's loose days and its whole blocks in ONE GROUP BY (<see cref="RecentDailyAndBlockPartSql"/>), with the same sums and
    /// the same last execution.</param>
    /// <param name="firstDayCut">#11358: the first partial day's rows come from <see cref="FirstDayArmSql"/>, so the live low range reads only the rows after it.</param>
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
    /// #11358: the recent arm's part for the as-of window's first partial day D (<see cref="Plan.FirstDayCut"/>, <c>@@D2</c>): D's whole daily build less the rows the baseline's
    /// live ranges already read for D, in place of D's interval rows. The baseline's live ranges keep a row of D when its last execution is before the window start
    /// (<c>base_live</c>, which sums those with <c>last_execution_time &gt;= D</c>), so the build less that sum is D's rows with a last execution at or after the window start,
    /// the rows the recent arm keeps. The sums are numeric and exact. A plan stays only when D's newest last execution of the build is at or after the window start: a plan
    /// with no such row nets to zero and would otherwise list as an empty recent plan. The subtracted rows carry no last execution, so they never raise that maximum.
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
    /// #11220: the recent arm's daily part when it takes whole blocks: the rows of its loose days (<c>@@RECENTLOOSE</c>) and the rows of its blocks
    /// (<c>@@RECENTBLOCKS</c>) in ONE GROUP BY over (database, query, plan), not one per part and a second over those. A block row is the exact sum of its four days' rows
    /// at a finer grain (it adds the replica role and the plan hash), so the one GROUP BY merges them with the days' rows into the same per-plan sums and the same latest
    /// execution. <c>@@RDAYS</c> stays the full list of days the totals serve (the live ranges leave those days out), so every day is in exactly one part. The database filter
    /// <c>$4</c> applies to both.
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
    /// #11340: the intervals whose interval-table row was collected after the window end, each as it stood at the end. The table keeps the
    /// newest snapshot of an interval, so a row collected after the end must not answer an as-of read. Its as-of value is the newest raw
    /// snapshot collected at or before the end (<c>query_store_stats</c>, the identity of <see cref="QueryStoreIntervalWide.IdentityColumns"/>).
    /// Where raw holds no such snapshot and raw does not reach the end either (no snapshot of the server in the margin before the end:
    /// raw drops whole chunks), the table row stands, because raw no longer holds the as-of value and the interval is usually the one an
    /// incident ended in. Where raw reaches the end and holds no snapshot of the interval, it had not been collected by the end and is
    /// left out, as the raw read leaves it out. <c>from_after_end</c> marks the table rows that stand, which the read's note counts.
    /// Only intervals that began inside the margin before the end can be here (a table row's <c>first_execution_time</c> is within the
    /// margin of its own <c>collection_time</c>, which is after the end). The probe of raw is bounded below by that same margin
    /// (<c>end - margin - AsOfProbeClockSlack</c>), not by the baseline start: a snapshot is not collected before its interval's first
    /// execution by more than <see cref="QueryStoreIntervalWide.AsOfProbeClockSlack"/> (the cycle stamps <c>collection_time</c> once, at its start, by the service's
    /// clock, while <c>first_execution_time</c> is the monitored server's clock, and a later database of the cycle is read minutes after the stamp.
    /// Both are stored as UTC, so the slack is one hour, not the wide gate's twelve, which made a cold first call read two older raw chunks per probed row),
    /// and the late set requires
    /// <c>first_execution_time &gt;= end - margin</c>, so no snapshot below that bound can be the one asked for. Bounded by the baseline start the probe
    /// of a row raw holds nothing for walked every raw chunk back to it (a field read took over a minute, #11340). Rows that began after
    /// the end by more than that slack cannot have a snapshot collected by the end, so they are dropped before the probe. The probe also
    /// carries a per-row floor, <c>s.collection_time &gt;= w.first_execution_time - AsOfProbeClockSlack</c>, for the same reason. It is an
    /// outer-row parameter, so the planner excludes raw chunks at run time and each probe reads the newest chunk only, where the literal
    /// floor alone still reached every chunk of the margin for a row raw holds nothing for.
    /// <para>#11358: the probe matches <c>first_execution_time</c> exactly, inside the window above, so a late row can only be found when its
    /// first execution is at or below the newest first execution that raw holds for its database in that same window. <c>m</c> reads that
    /// newest value once per statement and per database (the window and the database filter are the probe's own), and the lateral is gated on
    /// <c>w.first_execution_time &lt;= m.max_fet</c>. A row above it, or in a database with no raw row in the window (<c>max_fet</c> NULL), can
    /// not be found, so the gate skips its index scan and it takes the same unfound branch as before: <c>from_after_end</c> where raw does not
    /// cover the end, dropped where it does. On a large store most late rows start after the end, and one index probe per row was nearly all of
    /// the late set's time.</para>
    /// The three arguments are the SQL text of the server, the end and the database filter.
    /// </summary>
    internal static string AsOfLateSelectSql(string server, string end, string databases) => $$"""
            WITH m AS MATERIALIZED (
                SELECT d.database_name, MAX(d.first_execution_time) AS max_fet
                FROM query_store_stats AS d
                WHERE d.server_id = {{server}}
                AND   d.collection_time >= {{end}} - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}} - {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}
                AND   d.collection_time <= {{end}}
                AND   ({{databases}}::text[] IS NULL OR d.database_name = ANY({{databases}}))
                GROUP BY d.database_name
            )
            SELECT w.database_name, w.runtime_stats_interval_id, w.query_id, w.plan_id, w.execution_type_desc,
                   CASE WHEN r.found THEN r.query_text ELSE w.query_text END AS query_text,
                   CASE WHEN r.found THEN r.execution_count ELSE w.execution_count END AS execution_count,
                   CASE WHEN r.found THEN r.avg_duration_us ELSE w.avg_duration_us END AS avg_duration_us,
                   CASE WHEN r.found THEN r.avg_cpu_time_us ELSE w.avg_cpu_time_us END AS avg_cpu_time_us,
                   CASE WHEN r.found THEN r.last_execution_time ELSE w.last_execution_time END AS last_execution_time,
                   NOT COALESCE(r.found, FALSE) AS from_after_end
            FROM query_store_interval_wide AS w
            CROSS JOIN (
                SELECT EXISTS (
                    SELECT 1
                    FROM query_store_stats AS h
                    WHERE h.server_id = {{server}}
                    AND   h.collection_time <= {{end}}
                    AND   h.collection_time > {{end}} - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
                ) AS covers
            ) AS c
            LEFT JOIN m ON m.database_name = w.database_name
            LEFT JOIN LATERAL (
                SELECT TRUE AS found, s.query_text, s.execution_count, s.avg_duration_us, s.avg_cpu_time_us, s.last_execution_time
                FROM query_store_stats AS s
                WHERE w.first_execution_time <= m.max_fet
                AND   s.server_id = w.server_id
                AND   s.database_name = w.database_name
                AND   s.query_id = w.query_id
                AND   s.plan_id = w.plan_id
                AND   s.runtime_stats_interval_id IS NOT DISTINCT FROM w.runtime_stats_interval_id
                AND   s.first_execution_time IS NOT DISTINCT FROM w.first_execution_time
                AND   s.execution_type_desc IS NOT DISTINCT FROM w.execution_type_desc
                AND   s.replica_role IS NOT DISTINCT FROM w.replica_role
                AND   s.collection_time >= {{end}} - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}} - {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}
                AND   s.collection_time >= w.first_execution_time - {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}
                AND   s.collection_time <= {{end}}
                ORDER BY s.collection_time DESC, s.execution_count DESC
                LIMIT 1
            ) AS r ON TRUE
            WHERE w.server_id = {{server}}
            AND   w.collection_time > {{end}}
            AND   w.first_execution_time >= {{end}} - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   w.first_execution_time <= {{end}} + {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}
            AND   ({{databases}}::text[] IS NULL OR w.database_name = ANY({{databases}}))
            AND   (r.found OR (NOT c.covers AND w.first_execution_time <= {{end}}))
""";

    /// <summary>
    /// #11358: <see cref="AsOfLateSelectSql"/> as sets, the late set of an as-of read that takes the first-day cut (<see cref="Plan.FirstDayCut"/>). It returns the same rows with the same
    /// columns. The per-row probe of raw becomes a join: the late rows (<c>late_w</c>, the table rows stored after the end, read once) and the raw window they can match
    /// (<c>raw_w</c>, materialized, read once by range: the same range the probe's gate reads) join by hash, and <c>snap</c> keeps the newest snapshot per interval identity by the probe's own order
    /// (<c>collection_time DESC, execution_count DESC</c>). Left to the planner the join of the late rows to raw ran as a nested loop, one index probe of raw per late row (the planner
    /// estimates one late row, a field store held thousands), which read about three times the probe's own buffers. The per-row floor
    /// <c>s.collection_time &gt;= w.first_execution_time - slack</c> is row-local here because the match is on <c>first_execution_time</c>. The gate <c>m</c> is gone: it only skipped a probe that
    /// could not find a row, and the join finds none either. The three arguments are the SQL text of the server, the end and the database filter.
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
                ) AS covers
            ) AS c
            LEFT JOIN snap AS r
              ON  r.database_name = w.database_name
              AND r.query_id = w.query_id
              AND r.plan_id = w.plan_id
              AND r.first_execution_time = w.first_execution_time
              AND r.runtime_stats_interval_id IS NOT DISTINCT FROM w.runtime_stats_interval_id
              AND r.execution_type_desc IS NOT DISTINCT FROM w.execution_type_desc
              AND r.replica_role IS NOT DISTINCT FROM w.replica_role
            WHERE (r.found OR (NOT c.covers AND w.first_execution_time <= {{end}}))
""";

    /// <summary>#11340: how many Query Store intervals (a database and a runtime stats interval) of an as-of read were served from a table row collected after the end because raw no longer
    /// holds their as-of snapshot. $1 server_id, $2 window end, $3 database filter (text[] or NULL). The read runs it with the read's own
    /// measured edge margin written in, as it does its statement.</summary>
    internal static readonly string AsOfAfterEndCountSql =
        "SELECT COUNT(DISTINCT (late.database_name, late.runtime_stats_interval_id)) FROM (" + AsOfLateSelectSql("$1", "$2", "$3") + ") AS late WHERE late.from_after_end";

    private static string TableArms(bool regularFromLatest, bool recentFromDaily = false, bool splitAtEnd = false, bool recentBlocks = false, bool firstDayCut = false)
    {
        /* #11358: the first-day cut is the as-of recent-days form's alone (Statement's own guard). It sums the baseline's live ranges once, with the first day's share
           beside each sum (base_live), and the baseline arm reads those sums. */
        var baselineHead = firstDayCut ? "base_live AS MATERIALIZED (" : "deduped_baseline AS (";
        var firstDaySums = firstDayCut ? FirstDaySumsSql : "";
        var baselineTail = firstDayCut
            ? "\n        ),\n        deduped_baseline AS (\n            SELECT database_name, query_id, plan_id, execs, cpu_us, dur_us\n            FROM base_live"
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
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us, SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us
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

            SELECT database_name, query_id, execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time,
                   (last_execution_time >= $2) AS is_recent
            FROM asof_late
            WHERE execution_type_desc <> 'Regular'
            AND   last_execution_time >= @@BF
            """ : "";
        var arms = $$"""
        WITH {{baselineHead}}
            SELECT database_name, query_id, plan_id, SUM(CAST(execution_count AS numeric)) AS execs,
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us, SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us{{firstDaySums}}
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
                   SUM(CAST(avg_cpu_time_us AS numeric) * execution_count) AS cpu_us, SUM(CAST(avg_duration_us AS numeric) * execution_count) AS dur_us{{firstDaySums}}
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
            SELECT database_name, query_id, execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time,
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
            arms = "WITH asof_late AS MATERIALIZED (\n" + (firstDayCut ? AsOfLateSetSql("$1", "$3", "$4") : AsOfLateSelectSql("$1", "$3", "$4")) + "        ),\n        " + arms["WITH ".Length..];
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
                SUM(d.dur_us_sum) AS dur_us
            FROM plan_regression_daily AS d
            WHERE d.server_id = $1
            AND   d.day = ANY(@@DAYS)
            AND   ($4::text[] IS NULL OR d.database_name = ANY($4))
            GROUP BY d.database_name, d.query_id, d.plan_id

            UNION ALL

""";

    /// <summary>
    /// #11220: the baseline arm's daily part when it takes whole blocks (<c>plan_regression_block</c>, <see cref="PlanRegressionBlock"/>): the rows of its loose days
    /// (<c>@@LOOSEDAYS</c>) and the rows of its blocks (<c>@@RUNBLOCKS</c>) in ONE GROUP BY over (database, query, plan), with the same sums as <see cref="DailyPartSql"/>.
    /// A block row is the exact sum of its four days' rows at a finer grain, so the one GROUP BY merges them. <c>@@DAYS</c> stays the full list of days the totals serve (the live
    /// half leaves those days out), so every day is in exactly one part. The database filter <c>$4</c> applies to both.
    /// </summary>
    private const string DailyAndBlockPartSql = """
            SELECT
                p.database_name,
                p.query_id,
                p.plan_id,
                SUM(p.execs) AS execs,
                SUM(p.cpu_us) AS cpu_us,
                SUM(p.dur_us) AS dur_us
            FROM (
                SELECT d.database_name, d.query_id, d.plan_id, d.execs, d.cpu_us_sum AS cpu_us, d.dur_us_sum AS dur_us
                FROM plan_regression_daily AS d
                WHERE d.server_id = $1
                AND   d.day = ANY(@@LOOSEDAYS)
                AND   ($4::text[] IS NULL OR d.database_name = ANY($4))

                UNION ALL

                SELECT b.database_name, b.query_id, b.plan_id, b.execs, b.cpu_us_sum, b.dur_us_sum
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
                b.dur_us
            FROM deduped_baseline AS b
""";

    /// <summary>
    /// The two aggregates both twins share, after their arms (#5506). <c>baseline_parts</c> is the run days' per-plan totals
    /// from <c>plan_regression_daily</c> (only when <paramref name="useDailyTotals"/>: with no run day the table is not named,
    /// so a store without it still answers) unioned with the live half's weighted totals; <c>baseline_performance</c> and
    /// <c>recent_performance</c> both divide the sum of cost by the sum of executions, the weighted per-execution average
    /// (before this the baseline was an average of interval averages). Cost is CPU and duration only: logical reads are not
    /// read. #11220: each part is already summed per plan (the arms group before they are unioned), so these steps add partial sums.
    /// </summary>
    public static string AggregatesSql(bool useDailyTotals, bool runBlocks = false) =>
        "        baseline_parts AS (\n" + (useDailyTotals ? (runBlocks ? DailyAndBlockPartSql : DailyPartSql) : "") + LivePartSql + "        ),\n"
        + AggregatesTailSql;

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
                CAST(COUNT(plan_id) AS integer) AS plan_count
            FROM
            (
                SELECT database_name, query_id, plan_id, SUM(execs) AS execs, SUM(cpu_us) AS cpu_us, SUM(dur_us) AS dur_us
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
                MAX(last_execution_time) AS last_execution_time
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
                MAX(last_execution_time) FILTER (WHERE is_recent) AS recent_last_time
            FROM nonregular_rows
            GROUP BY database_name, query_id
        )
        """;

    /// <summary>
    /// The projection, the flags, the ranking and the cap of both twins (#5506), after the aggregates. Bound with
    /// <see cref="Bind"/>: <c>@@LIMIT</c> is the row cap. A query is a candidate when it has recent Regular runs, or recent
    /// Aborted or Exception runs reaching <see cref="FailureMinRecentRuns"/>; <c>is_cost</c> is Regular CPU up more than
    /// <see cref="CostGatePercent"/>% with at least <see cref="CostMinAddedCpuMs"/> ms of added CPU over the window
    /// (#6781, <see cref="PerformanceMonitor.Common.QueryStoreRegressionRules.CostTestSql"/>), <c>is_timeouts</c> and <c>is_errors</c> are that group's recent per-hour rate at least
    /// <see cref="FailureRateMultiple"/> times the baseline's (any at all where the baseline had none) with at least
    /// <see cref="FailureMinRecentRuns"/> recent runs. The per-hour rates divide by each window's own length (the baseline
    /// window is [baseline start, window start), the recent window [window start, window end]).
    ///
    /// <para><b>Severity.</b> A cost row keeps the duration bands (CRITICAL over 100%, HIGH over 50%, MEDIUM over 25%, else LOW),
    /// except that a cost row which added under a minute of duration over the window and under a second per run is LOW whatever
    /// its percent (#7592). A failure row is HIGH when its rate is at least <see cref="FailureHighMultiple"/> times the baseline's or the baseline
    /// had none, else MEDIUM; a row with both takes the higher band. A failure never reads CRITICAL: that stays the band of a
    /// query whose duration more than doubled, so a timeout flood cannot outrank the worst cost regressions.</para>
    ///
    /// <para><b>The cap.</b> Cost rows (including rows that also have a failure reason) are ranked by added duration, failure-only
    /// rows by their recent failed runs. Failure-only rows take at most <c>cap / <see cref="FailureShareDivisor"/></c> slots
    /// (rounded down), more only when there are fewer cost rows than the rest of the cap; cost rows take every other slot. So a flood of
    /// error rows cannot push the cost rows past the cap, and a store with no cost regression still shows its failures. Cost rows
    /// come first in the output.</para>
    /// </summary>
    public static readonly string SuffixSql = Suffix("f.query_text_sample", "r.query_text_sample");

    /// <summary>The comments around the self-statement test in <c>qualified</c>, so <see cref="WithSelfKeys"/> finds it in any form of
    /// <see cref="Statement"/>. Both callers apply <see cref="WithSelfKeys"/> BEFORE <see cref="QueryStoreIntervalWide.WithEdgeMargin"/>,
    /// and the markers carry no margin literal, so the order does not matter for finding them. It matters for one detail: on the
    /// recent-days forms the replaced region holds <see cref="RecentDaysTextProbe"/>, the one place the margin appears inside the self
    /// test, so the substitution removes an occurrence <see cref="QueryStoreIntervalWide.WithEdgeMargin"/> would otherwise narrow. That
    /// call is a plain replace of every occurrence, so nothing depends on it.</summary>
    private const string SelfTestOpen = "/* self-test: */ (";

    private const string SelfTestClose = ") /* :self-test */";

    /// <summary>
    /// #6750 part 3: the self-statement test once the key table is backfilled. <see cref="QueryStoreSelfKeys"/> holds the key of every
    /// stored text that carries the marker, so a query whose text is in <c>query_store_text</c> is the monitor's own exactly when its
    /// key is there, and the test reads no text. The <c>MAX(query_text)</c> sample test is a second conjunct, tested inline with no
    /// I/O, and it runs on every row, not only on a row with no text row as in the probe's <c>COALESCE</c>. The two tests differ in
    /// one case: a query whose stored text is not the monitor's but whose inline sample carries the marker. The probe lists it, and
    /// this test hides it. That case does not occur on a store today: under the separate text fetch the inline text is NULL, and the
    /// rows that carried it before the cutover were dropped at collection when they carried the marker. The recent-days form's extra
    /// sample from latest is not read here, for the same reason. <c>f.query_text_sample</c> is hardcoded although <see cref="Suffix"/>
    /// takes the sample as a parameter: it resolves through <c>flagged AS f</c> to <c>joined</c>'s <c>r.query_text_sample</c>, so it
    /// exists in every form, the pre-weighted recent-days one included.
    /// </summary>
    private static readonly string SelfKeysTest =
        QueryStoreSelfStatement.NotSelfOfKey("$1", "f.database_name", "f.query_id") + " AND " + QueryStoreSelfStatement.NotSelfOfText("f.query_text_sample");

    /// <summary>
    /// #6750 part 3: <paramref name="sql"/> (any bound form of <see cref="Statement"/>) with the self-statement text probe replaced by
    /// the key-table test (<see cref="SelfKeysTest"/>). The caller passes it only when <see cref="QueryStoreSelfKeys.ReadyAsync"/>
    /// answered true inside the read's own snapshot. On every store today the rows, the ranks and every total are the same (the one
    /// case where they could differ is in <see cref="SelfKeysTest"/>'s summary): only the cost changes, from one
    /// primary-key probe of the text table per flagged row to a primary-key probe of the key table, which holds no text. A text with no test in it is returned
    /// as it is, so it keeps the probe.
    /// </summary>
    public static string WithSelfKeys(string sql)
    {
        var open = sql.IndexOf(SelfTestOpen, StringComparison.Ordinal);
        var close = open < 0 ? -1 : sql.IndexOf(SelfTestClose, open, StringComparison.Ordinal);
        return close < 0 ? sql : string.Concat(sql.AsSpan(0, open + SelfTestOpen.Length), SelfKeysTest, sql.AsSpan(close));
    }

    /// <summary>
    /// <see cref="SuffixSql"/> for the recent-days form (#5506). The daily totals hold no <c>query_text</c>, so the
    /// <c>MAX(query_text)</c> sample covers only the live ranges. Where the text table has no row for the key (the only
    /// place the sample is read: the self-statement test and the projection), the recent days' own <c>MAX(query_text)</c>
    /// is probed from latest and the larger kept. <c>GREATEST</c> and <c>MAX</c> both ignore NULLs, so this is
    /// <c>MAX</c> over the whole recent set, today's sample. <c>COALESCE</c> runs the probe only when the lookup is NULL.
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
    /// The suffix over the shared arms. <c>windows</c> holds the hours each side actually HOLDS (#6750), not the hours its window
    /// names. The baseline holds <c>$2 - @@HELD</c>, and none when the start <c>@@HELD</c> (<see cref="Plan.HoursHeldStart"/>: the later
    /// of the plan's start and this server's data start, the answer's <c>effective_start</c>) sits at or after the recent window's start <c>$2</c>: <c>GREATEST(.., 0)</c> then gives 0, which the
    /// <c>NULLIF(.., 0)</c> on every per-hour term turns into NULL, where a negative divisor gave a negative rate. The recent side
    /// holds <c>$3 - GREATEST($2, @@HELD)</c>. The row filters keep <c>@@B</c>, the requested start, not <c>@@HELD</c>: an interval
    /// whose last snapshot was collected after the raw floor but whose <c>last_execution_time</c> is before it is still read, so
    /// raising the filters would drop it. Only the divisors use the hours held. #6750: the failure arm has its own pair,
    /// <c>base_fail_hours</c> and <c>recent_fail_hours</c> from <c>@@HELDF</c> (<see cref="Plan.FailureHoursHeldStart"/>), because on the
    /// table path it reads the wide table from its own start while the Regular arms read latest from theirs. Every Aborted and Exception
    /// per-hour term divides by that pair, the Regular per-hour terms by <c>base_hours</c> and <c>recent_hours</c>. Where the server's data holds the whole baseline
    /// (<c>@@HELD = @@B</c>) both terms are what they were before, so those reads are unchanged. A baseline that holds no hours (<c>base_hours = 0</c>) counts as empty: its timeout and error counts are not compared, so a row with enough recent runs is listed as it is against an empty baseline (rank 3), and the wire keeps <c>baseline_*_per_hour</c> NULL.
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
                w.recent_fail_hours
            FROM candidate_keys AS k
            LEFT JOIN recent_performance AS r ON r.database_name = k.database_name AND r.query_id = k.query_id
            LEFT JOIN baseline_performance AS b ON b.database_name = k.database_name AND b.query_id = k.query_id
            LEFT JOIN failure_performance AS f ON f.database_name = k.database_name AND f.query_id = k.query_id
            CROSS JOIN windows AS w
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
            FROM joined AS j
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
            COALESCE((SELECT x.query_sql_text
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
            r.total_count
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
