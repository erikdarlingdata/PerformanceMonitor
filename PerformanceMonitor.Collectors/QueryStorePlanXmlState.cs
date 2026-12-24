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
/// <see cref="QueryStoreCollector.BuildPlanFetchByIdsQuery"/>, learned from each database's bytes per plan.
/// <para>A first-contact database's missing set is its whole catalog and the byte total decompresses every plan considered, so the id
/// list is capped near what the budget can ship. Pinned by tests in both hosts.</para>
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
    /// Ceiling on the candidate cap, flat and not adaptive (#2683, #2685): a streak-based runaway detector does not engage
    /// when the learned average keeps the wanted  count just under the high ceiling. A flat ceiling is always in effect. A store with many small plans converges over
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
    /// One database's carried plan-size estimate (#2312): the average that caps the next id list, and whether the fetch is mid-backlog
    /// (biased small, so floored). <c>AvgBytes</c> zero means never learned, and callers then pass null.
    /// <c>ConsecutiveFetchFailures</c> (#2776) is the backoff counter, carried and pruned with the estimate.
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
    /// The backoff (#2776): halve the attempt width per consecutive failure, floored at <see cref="MinCandidatePlans"/> so a database
    /// recovers when the store does. The failures are store-side Npgsql cancels of <c>QueryStorePlanWriter</c>'s single transaction, and
    /// halving ids halves bytes. Zero failures returns <paramref name="fullWidth"/>.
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
    /// Folds one pass's outcome into the estimate, pure so it is testable. A pass that shipped nothing keeps the average and clears
    /// catch-up, a pass cut by a bound sets it, and a partial pass learns and clears it.
    /// <para>The average divides by <paramref name="plansMeasured"/> (rows with XML), since NULL-XML rows in
    /// <paramref name="plansShipped"/>
    /// would understate it and inflate the next cap.</para>
    /// <para><paramref name="timeBound"/> (#5813): a time-budget cut is a backlog even when nothing shipped, else the first-contact floor
    /// would lift on a database that cannot finish.</para>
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
    /// How many plans one pass may consider. The XML is decompressed on access, so <c>SUM(DATALENGTH) OVER (ORDER BY plan_id)</c> over an
    /// unbounded id list would pay the whole missing set's decompression. Per database because plan size varies widely.
    /// <paramref name="clamped"/> reports that a bound applied.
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
