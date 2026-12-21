/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Per-database sizing for the plan-XML fetch (#2312, #2322): how many plans one pass hands
/// <see cref="QueryStoreCollector.BuildPlanFetchByIdsQuery"/>, learned from each database's own bytes per plan because
/// plan size spans 11x across databases.
///
/// <para>The fetch is activity-driven: the cycle's rows name their plans and the store answers which are missing
/// (<c>QueryStorePlanMap</c>). A first-contact database's missing set is its whole catalog, and the running byte
/// total decompresses every plan it considers, so the id list is capped near what the byte budget can ship. Pure
/// arithmetic, pinned by tests in both hosts' suites.</para>
/// </summary>
public static class QueryStorePlanXmlState
{
    /// <summary>
    /// The average plan size assumed for a database with no previous pass. Near the large end of the measured range
    /// because it feeds a divisor: over-estimating gives a small cap, which only spreads catch-up across more cycles,
    /// while a cap too large decompresses plans that never ship.
    /// </summary>
    public const long FirstContactAvgPlanBytes = 160L * 1024L;

    /// <summary>Floor on the candidate cap so a database can always work off its missing set, even after one enormous plan inflates the average.</summary>
    public const int MinCandidatePlans = 32;

    /// <summary>
    /// Ceiling on the candidate cap, flat and not adaptive. #2683 and #2685 tried a runaway detector (24 consecutive
    /// clamped passes) and it never engaged on the store it was built for, because the learned average kept the wanted
    /// count just under the high ceiling. A flat ceiling is always in effect. A store with many small plans converges over
    /// more passes, which is acceptable for query_store because it serves historical analysis.
    /// </summary>
    public const int MaxCandidatePlans = 512;

    /// <summary>
    /// How far past the budget the cap reaches, in expected plans. The cap is the coarse bound and the running byte total
    /// the exact one, so the margin only covers plans being smaller than estimated. It stays at 1.5x because the server
    /// decompresses every row handed to the fetch to compute that total.
    /// </summary>
    public const double CandidatePlanMargin = 1.5;

    /// <summary>
    /// The per-database average plan size to carry into the next pass, from the pass's own totals. Zero rows yields null,
    /// so a quiet pass leaves the previous estimate standing.
    /// </summary>
    public static long? ObservedAvgPlanBytes(long planBytesShipped, int plansShipped) =>
        plansShipped <= 0 || planBytesShipped <= 0 ? null : planBytesShipped / plansShipped;

    /// <summary>
    /// One database's carried plan-size estimate (#2312): the observed average the next pass caps its id list from, and
    /// whether the fetch is mid-backlog (the sample is biased small, so
    /// <see cref="CandidatePlanCount(long?, long, bool, out bool)"/> floors it). <c>AvgBytes</c> of zero means never
    /// learned, and callers pass null to CandidatePlanCount then.
    ///
    /// <para><c>ConsecutiveFetchFailures</c> (#2776) is the backoff counter. It rides in this record so it is carried and
    /// pruned with its estimate. It defaults to 0 so existing construction sites mean "no failures".</para>
    /// </summary>
    public readonly record struct PlanSizeEstimate(
        long AvgBytes, bool CatchUpInProgress, int ConsecutiveFetchFailures = 0);

    /// <summary>
    /// Consecutive failures it takes to halve from <see cref="MaxCandidatePlans"/> to <see cref="MinCandidatePlans"/>
    /// (512, 256, 128, 64, 32). <see cref="RecordFetchFailure"/> saturates here because the width is already floored.
    /// </summary>
    public const int MaxBackoffHalvings = 4;

    /// <summary>
    /// Folds a thrown pass into the estimate (#2776): the size estimate stays as it was, since a failed pass measured
    /// nothing, and the failure counter advances up to <see cref="MaxBackoffHalvings"/>.
    /// </summary>
    public static PlanSizeEstimate RecordFetchFailure(PlanSizeEstimate previous) =>
        previous with { ConsecutiveFetchFailures = NextFailureCount(previous.ConsecutiveFetchFailures) };

    /// <summary>
    /// The failure count after one more failed pass, saturating at <see cref="MaxBackoffHalvings"/> (#7222).
    /// The plan estimate and the text fetch's per-database counter both advance by this one rule.
    /// </summary>
    public static int NextFailureCount(int current) =>
        current >= MaxBackoffHalvings ? MaxBackoffHalvings : current + 1;

    /// <summary>
    /// Folds a completed pass into the estimate (#2776): full width is restored at once. One success proves the narrowed
    /// width fits, and if full width does not fit the next pass throws and narrows again at the cost of one pass.
    /// </summary>
    public static PlanSizeEstimate RecordFetchSuccess(PlanSizeEstimate previous) =>
        previous with { ConsecutiveFetchFailures = 0 };

    /// <summary>
    /// The backoff (#2776): halve the attempt width once per consecutive failure, floored so a database never stops.
    ///
    /// <para>The failures this answers are Npgsql cancels on the store side: <c>QueryStorePlanWriter</c> writes up to the
    /// whole per-pass byte budget plus the map upsert in one transaction. Bytes track the id count, so halving the count
    /// halves the write that is timing out, and halves what the target decompresses.</para>
    ///
    /// <para>The floor is <see cref="MinCandidatePlans"/>, so a database recovers on its own when the store does. A latch
    /// that is never re-probed would turn a transient failure into a restart-only outage.</para>
    ///
    /// <para>Zero failures returns <paramref name="fullWidth"/> unchanged.</para>
    /// </summary>
    public static int NarrowForFailures(int fullWidth, int consecutiveFetchFailures)
    {
        if (consecutiveFetchFailures <= 0 || fullWidth <= MinCandidatePlans)
        {
            return fullWidth;
        }

        var halvings = consecutiveFetchFailures >= MaxBackoffHalvings
            ? MaxBackoffHalvings
            : consecutiveFetchFailures;

        var narrowed = fullWidth;
        for (var halving = 0; halving < halvings; halving++)
        {
            narrowed /= 2;
            if (narrowed <= MinCandidatePlans)
            {
                return MinCandidatePlans;
            }
        }

        return narrowed;
    }

    /// <summary>
    /// Folds one pass's outcome into the carried estimate. A pass that shipped nothing keeps the previous average but
    /// proves the fetch is caught up, so catch-up clears. A pass cut by either bound (candidate cap or byte budget)
    /// proves a backlog, so catch-up sets. An ordinary partial pass learns its average and clears catch-up. Pure so the
    /// table is pinnable.
    ///
    /// <para><paramref name="plansShipped"/> is the raw row count, since NULL-XML plans ship as rows for the store's
    /// content-less marker. The average's divisor is <paramref name="plansMeasured"/>, the rows that carried XML: dividing
    /// real bytes by a NULL-inflated count understates the average and inflates the next cap.</para>
    ///
    /// <para><paramref name="timeBound"/> (#5813): the time budget ended the pass with ids still owed. That is a backlog
    /// whatever it shipped, and the common cut ships nothing (the statement decompresses every requested plan before the
    /// first row), so an empty cut read as a drain would release the <see cref="FirstContactAvgPlanBytes"/> floor on the
    /// database that just proved it cannot finish.</para>
    /// </summary>
    public static PlanSizeEstimate Learn(
        PlanSizeEstimate previous, long bytesShipped, int plansShipped, int plansMeasured, int candidateWindow, long budgetBytes,
        bool timeBound = false)
    {
        // A pass that hit a bound (clamped) or that the time budget cut proves a backlog remains — catch-up. A pass
        // that ships nothing, or fewer than its cap and under budget, uncut, proves caught-up — a DRAIN, and teaches
        // no size (previous average stands).
        var catchUp = timeBound || (plansShipped > 0 && (plansShipped >= candidateWindow || bytesShipped >= budgetBytes));
        var avg = plansShipped > 0
            ? ObservedAvgPlanBytes(bytesShipped, plansMeasured) ?? previous.AvgBytes
            : previous.AvgBytes;

        /* #2776: the failure counter is NOT this fold's business and must survive it. Learn runs mid-pass,
           before the store write that is the thing most likely to throw — so returning a fresh record here
           (dropping the count to zero) would clear the backoff on exactly the pass about to fail, and the
           narrowing would never engage. Success is recorded separately, once the pass has actually
           completed. */
        return new PlanSizeEstimate(avg, catchUp, previous.ConsecutiveFetchFailures);
    }

    /// <summary>
    /// How many plans one pass may consider: enough that the byte budget binds, few enough that the server never
    /// decompresses a catalog to find which plans fit.
    ///
    /// <para><c>SUM(DATALENGTH(query_plan)) OVER (ORDER BY plan_id)</c> materializes the XML, because
    /// <c>query_store_plan.query_plan</c> is decompressed by the TVF on access. An unbounded id list would pay the whole
    /// missing set's decompression to enforce a budget meant to prevent that, so the list is capped first.</para>
    ///
    /// <para>Per database because plan size spans 11x. A constant sized for small plans decompresses far more than it
    /// ships on large ones, and one sized for large plans never reaches the budget on small ones.</para>
    ///
    /// <para><paramref name="clamped"/> reports that a bound applied so the caller can log it.</para>
    /// </summary>
    public static int CandidatePlanCount(long? observedAvgPlanBytes, long budgetBytes, out bool clamped)
        => CandidatePlanCount(observedAvgPlanBytes, budgetBytes, catchUpInProgress: false, out clamped);

    /// <summary>
    /// As above, with the catch-up guard: while <paramref name="catchUpInProgress"/> the observed average is floored at
    /// <see cref="FirstContactAvgPlanBytes"/>. The average is computed over the plans a pass shipped, which under
    /// plan_id-ascending shipping are the oldest ids in the missing set, and on one catalog that under-estimated the
    /// newest plans threefold. Once caught up the sample spans the catalog and is trusted.
    /// </summary>
    public static int CandidatePlanCount(long? observedAvgPlanBytes, long budgetBytes, bool catchUpInProgress, out bool clamped)
    {
        var avg = observedAvgPlanBytes is long observed && observed > 0 ? observed : FirstContactAvgPlanBytes;

        if (catchUpInProgress && avg < FirstContactAvgPlanBytes)
        {
            avg = FirstContactAvgPlanBytes;
        }

        if (budgetBytes <= 0)
        {
            clamped = true;
            return MinCandidatePlans;
        }

        /* double for the margin, then ONE cap before the cast — at int.MaxValue rather than at
           MaxCandidatePlans, deliberately. Capping at the bound here would pre-clamp the value and leave the
           comparison below unable to tell a clamp from a natural landing, which is the false positive this
           reports on. int.MaxValue only guards the cast itself, since the budget is operator input. */
        var wanted = (double)budgetBytes / avg * CandidatePlanMargin;
        var unclamped = wanted >= int.MaxValue ? int.MaxValue : (int)System.Math.Ceiling(wanted);
        var bounded = System.Math.Clamp(unclamped, MinCandidatePlans, MaxCandidatePlans);

        /* Reports that a bound CHANGED the answer, not that the answer happens to equal one. A cap whose
           measured size lands naturally on 32 or 2048 was sized by the measurement and needs no log line; saying
           "clamped" there is a false positive against this contract, and a caller that logs on it teaches its
           reader to ignore the message. */
        clamped = bounded != unclamped;
        return bounded;
    }
}
