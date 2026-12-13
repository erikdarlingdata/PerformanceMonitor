using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// #5630/#5631: "the latest plan costs 2x the best" is not always a plan that got worse. A query with
/// OPTION (RECOMPILE) compiles a plan per call, a newer plan can simply return far more rows, and a
/// parameter-sensitive query keeps one plan per compiled parameter case; forcing the "best" plan in those cases makes
/// the big case slower. The shared rule (<see cref="PlanInputComparison"/>) decides from the text and the rows per
/// call first, then from the two plans' compiled values and statistics. Darling's detector applies it to the plan XML
/// it stores; Lite stores none, so the two plans of each candidate the first step leaves are fetched live, in
/// memory, for one comparison.
/// </summary>
public partial class DuckDbFactCollector
{
    /// <summary>The fact's cap on offenders (the SQL reads more, so a dropped row does not leave the fact short).</summary>
    internal const int MaxPlanRegressionOffenders = 20;

    /// <summary>Plan fetches one analysis pass may make. Past it the remaining candidates are unverified.</summary>
    internal const int MaxPlanInputFetches = 20;

    /// <summary>One fetch's time. A fetch that exceeds it is unverified, never an error.</summary>
    internal static readonly TimeSpan PlanInputFetchTimeout = TimeSpan.FromSeconds(5);

    /// <summary>All of a pass's fetches together. Past it the remaining candidates are unverified.</summary>
    internal static readonly TimeSpan PlanInputTotalTimeout = TimeSpan.FromSeconds(15);

    /// <summary>
    /// A test seam: the time one fetch may take. The default is <see cref="PlanInputFetchTimeout"/>. A test that holds a fetch while it
    /// checks the fetches started would otherwise have the fetch time out, and its pair counted unverified, whenever the machine takes
    /// longer than the limit to run the steps between the fetch's start and its release (#10592).
    /// </summary>
    internal TimeSpan PlanInputFetchTimeoutForTests { get; set; } = PlanInputFetchTimeout;

    /// <summary>A test seam: the time all of a pass's fetches may take together. The default is <see cref="PlanInputTotalTimeout"/> (#10592).</summary>
    internal TimeSpan PlanInputTotalTimeoutForTests { get; set; } = PlanInputTotalTimeout;

    /// <summary>
    /// A plan check that takes longer than this logs one Information line with its split (#9195). Every check logs the same split at
    /// Debug (#11246), so a field log on a fast check still says where its time went.
    /// </summary>
    internal static readonly TimeSpan PlanInputSlowThreshold = TimeSpan.FromSeconds(2);

    /// <summary>One row of the detector's read: a query whose latest plan costs 2x or more of its best plan.</summary>
    internal sealed record PlanRegressionCandidate(
        long QueryId,
        double LatestCpu,
        int LatestIsForced,
        long ForceFailureCount,
        double BestCpu,
        double RegressionFactor,
        string DatabaseName,
        DateTime? BestLastExec,
        string? QueryText,
        long? LatestPlanId,
        long? BestPlanId,
        double? LatestRows = null,
        double? BestRows = null,
        bool Unverified = false,
        int InputBasis = 0,
        string? LatestHash = null,
        string? BestHash = null,
        string? QueryHash = null,
        double? LatestDuration = null,
        double? BestDuration = null,
        string? ReplicaRole = null,
        long? BestForcePlanId = null,
        bool BestPlanShared = false);

    /// <summary>
    /// #9195: why a candidate stays unverified. Every unverified candidate has exactly one, so the counts on the slow-check
    /// line add up to its unverified total. A candidate whose outcome is unverified takes the cause of that outcome. One
    /// whose plans compared conclusively and whose statement text is missing or withheld is <see cref="TextUnknown"/>.
    /// </summary>
    internal enum PlanUnverifiedCause
    {
        /// <summary>Not unverified.</summary>
        None = 0,

        /// <summary>The pass's fetch budget or its total fetch time ran out before the plan was tried.</summary>
        Unreached,

        /// <summary>Answered from a skip entry: an earlier failure or withheld compare, under an hour ago.</summary>
        Skipped,

        /// <summary>No plan source, or the detector's row has no plan id, or both groups are one plan_id's two hashes (one stored plan cannot stand for the two), so there was nothing to fetch.</summary>
        NoPlanToFetch,

        /// <summary>A plan fetch ended with no plan, a timeout or a fault, on either plan.</summary>
        FetchFailed,

        /// <summary>Both plans were fetched (or answered from an earlier pass) and the rule cannot judge them, with nothing withheld in either.</summary>
        Uncomparable,

        /// <summary>Both plans were fetched and the rule cannot judge them, and a plan carries text the statement filter withheld. The filter withholds on a time budget as well as on content, and the output cannot tell which.</summary>
        Withheld,

        /// <summary>The compare threw.</summary>
        CompareThrew,

        /// <summary>The plans compared conclusively, and the statement text is missing or withheld.</summary>
        TextUnknown,
    }

    private const int PlanUnverifiedCauseCount = 9;

    /// <summary>One pair's plan-based result: the outcome, and the cause when that outcome is unverified.</summary>
    private readonly record struct PairJudgement(PlanInputOutcome Outcome, PlanUnverifiedCause Cause);

    /// <summary>One bounded fetch's result: the plan (null when none), and whether the fetch was tried at all.</summary>
    private readonly record struct PlanFetch(string? Xml, bool Tried);

    /// <summary>The candidates that stay, in the detector's order, and the two counts the fact reports.</summary>
    private sealed record PlanRegressionVerification(
        List<PlanRegressionCandidate> Kept, int CrossInputExcluded, int InputsUnverified, int PlanFetches);

    /// <summary>The fetches a pass has left, shared by every candidate of that pass.</summary>
    private sealed class PlanFetchBudget
    {
        public int Left = MaxPlanInputFetches;

        /// <summary>True once the pass has logged a plan-input fault, so a broken source is one event, not one per fetch.</summary>
        public bool FaultReported;

        /* #9195: what the pass did, for the one line a slow check logs and for nothing else. */
        public int Fetches;
        public int PlansRead;
        public int NoPlan;
        public int Timeouts;
        public int Faults;
        public int CacheHits;

        /// <summary>#9195: pairs not judged because a plan fetch failed, or a compare was cut short by withheld text or threw, within the last hour.</summary>
        public int Skipped;
        public long FetchTicks;

        /// <summary>
        /// #11485: the databases the monitored server reported as restoring, in recovery, offline or in transition during this pass. A fetch
        /// into one of them fails the way every fetch into it will until the state ends, so the pass makes no more for it and logs the count
        /// once. Read and written under the budget's lock: a pair's two fetches run at the same time.
        /// </summary>
        public readonly HashSet<string> UnavailableDatabases = new(StringComparer.OrdinalIgnoreCase);

        /// <summary>#9195: the longest fetch that returned a plan, in stopwatch ticks, and the longest plan fetched, in characters.</summary>
        public long SlowestPlanTicks;
        public int LargestPlanChars;

        /* #11246: where the check's own time went, in stopwatch ticks, for the Debug line of every check and the Information line of a slow
           one. A pair is judged one at a time, so these are the check's wall time: the wait for the pair's fetches (the source's read of the
           monitored server and its statement filter), the plan hash read of both plans, and the compare of the two plans' compiled values. */
        public int PairsJudged;
        public long PairFetchWaitTicks;
        public long HashCheckTicks;
        public long CompareTicks;
    }

    /// <summary>
    /// #5631: judges each candidate by the shared rule (<see cref="PlanInputComparison"/>) and keeps the first
    /// <see cref="MaxPlanRegressionOffenders"/> of what stays. A candidate is dropped when its statement carries
    /// OPTION (RECOMPILE), when the newer plan returns far more rows per call and its cost per row did not regress
    /// (both decided from the read alone, with no plan fetched), or when its two plans differ only in compiled values
    /// over the same statistics. Only the candidates the first two checks leave are fetched, in the detector's
    /// order, within <see cref="MaxPlanInputFetches"/> fetches, <see cref="PlanInputFetchTimeout"/> each and
    /// <see cref="PlanInputTotalTimeout"/> together. A candidate whose plans cannot be fetched or compared stays, and
    /// is counted unverified; so does one whose plans compare without a drop while its statement text is missing or
    /// withheld, because the OPTION (RECOMPILE) check could not run on it. A fetch failure never fails the pass; the
    /// pass's own cancellation does propagate. Plan XML lives in locals of <see cref="JudgeFetchedPlansAsync"/> and
    /// nowhere else.
    ///
    /// <para>The drill-down and the force targets name a query by (database, query_id), not by replica, so a query
    /// that any replica's row excludes is out for every replica. A query is therefore judged whole, every replica
    /// row of it, the first time its key comes up: the exclusion is known before any row of it is kept, and the cut
    /// to 20 counts only rows that stay. The excluded count is distinct queries, whatever the reason.</para>
    ///
    /// <para>#10262: the key holds the statement (query_hash) too, as the offender and the drill-down's statement filter do, so a
    /// verdict on one statement of a renumbered query_id leaves the other statement's rows to be judged on their own. A query one
    /// of whose candidates has a NULL hash is keyed by (database, query_id) alone and judged whole: the drill-down cannot tell its
    /// statements apart (a NULL-hash offender keeps every row of the query in the drill-down's statement filter), so a verdict on
    /// any statement of it covers every statement of it.</para>
    /// </summary>
    private async Task<PlanRegressionVerification> VerifyPlanRegressionInputsAsync(
        AnalysisContext context, List<PlanRegressionCandidate> candidates)
    {
        var wholeQueries = candidates.Where(c => c.QueryHash is null).Select(c => (c.DatabaseName, c.QueryId)).ToHashSet();
        var kept = new List<PlanRegressionCandidate>();
        var excludedKeys = new HashSet<(string Database, long QueryId, string? QueryHash)>();
        var judgedKeys = new HashSet<(string Database, long QueryId, string? QueryHash)>();
        var judgements = new Dictionary<int, PlanInputJudgement>();
        var outcomes = new Dictionary<(string Database, long Latest, long Best, string? LatestHash, string? BestHash), PairJudgement>();
        var causes = new int[PlanUnverifiedCauseCount];
        /* #9195: an interactive read has no per-pass budget. It answers from the outcomes an earlier pass cached, and for a pair with
           none it draws on the call's allowance (3 fetches, 3 s, shared by every context of the call, see FetchPlanForInputsAsync).
           A candidate the allowance does not reach stays unverified, the same as one a spent budget never reached. */
        var budget = new PlanFetchBudget { Left = context.InteractiveRead ? 0 : MaxPlanInputFetches };
        if (context.InteractiveRead) context.InteractiveFetches ??= new InteractivePlanFetchAllowance();
        var started = Stopwatch.GetTimestamp();

        using var overall = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken);
        overall.CancelAfter(PlanInputTotalTimeoutForTests);

        for (var i = 0; i < candidates.Count; i++)
        {
            if (kept.Count >= MaxPlanRegressionOffenders) break;
            context.CancellationToken.ThrowIfCancellationRequested();

            var candidate = candidates[i];
            var queryKey = (candidate.DatabaseName, candidate.QueryId,
                QueryHash: wholeQueries.Contains((candidate.DatabaseName, candidate.QueryId)) ? null : candidate.QueryHash);
            if (judgedKeys.Add(queryKey))
            {
                for (var j = i; j < candidates.Count; j++)
                {
                    if (candidates[j].DatabaseName != queryKey.DatabaseName || candidates[j].QueryId != queryKey.QueryId
                        || (queryKey.QueryHash is not null
                            && !string.Equals(candidates[j].QueryHash, queryKey.QueryHash, StringComparison.Ordinal))) continue;

                    var judgement = await JudgePlanRegressionCandidateAsync(context, candidates[j], outcomes, budget, overall.Token);
                    if (judgement.Exclude)
                    {
                        excludedKeys.Add(queryKey);
                        break;
                    }

                    judgements[j] = judgement;
                }
            }

            if (excludedKeys.Contains(queryKey)) continue;
            kept.Add(candidate with { Unverified = judgements[i].Unverified, InputBasis = judgements[i].Basis });
            if (judgements[i].Unverified) causes[(int)judgements[i].Cause]++;
        }

        var unverified = kept.Count(k => k.Unverified);
        ReportSlowPlanCheck(context, candidates.Count, budget, causes, unverified, Stopwatch.GetElapsedTime(started));
        ReportUnavailableDatabases(context, budget);
        return new PlanRegressionVerification(kept, excludedKeys.Count, unverified, budget.Fetches);
    }

    /// <summary>
    /// #11485: SQL Server error numbers for a database that cannot be read until its state changes: 921 (not recovered yet), 927 (in the
    /// middle of a restore), 942 (offline) and 952 (in transition). The state is known from the error alone: the plan check reads no
    /// database state before its fetch, so the fetch's own error is how a restoring database shows.
    /// </summary>
    private static readonly int[] s_unavailableDatabaseErrors = [921, 927, 942, 952];

    /// <summary>True when the exception, or one it wraps, is a SQL Server error that says the database is restoring, in recovery, offline or in transition (#11485).</summary>
    internal static bool IsDatabaseUnavailable(Exception ex)
    {
        for (var inner = ex; inner is not null; inner = inner.InnerException)
        {
            if (inner is not SqlException sql) continue;
            foreach (SqlError error in sql.Errors)
            {
                if (Array.IndexOf(s_unavailableDatabaseErrors, error.Number) >= 0) return true;
            }
        }

        return false;
    }

    /// <summary>
    /// #11485: one Information line per pass for the databases the plan check left out because the monitored server reported them restoring,
    /// in recovery, offline or in transition. It is a state the server is in, not a fault of the pass, so it is no Error and no family
    /// failure: the candidates of those databases stay in the fact, counted unverified, as any plan that cannot be fetched leaves them.
    /// A count only, never a database name.
    /// </summary>
    private static void ReportUnavailableDatabases(AnalysisContext context, PlanFetchBudget budget)
    {
        int count;
        lock (budget) count = budget.UnavailableDatabases.Count;
        if (count == 0) return;

        var noun = count == 1 ? "database" : "databases";
        AppLogger.Info("DuckDbFactCollector", string.Create(CultureInfo.InvariantCulture,
            $"Plan regression input check left out {count} {noun} on {context.ServerName} (server {context.ServerId}) that the monitored server reports as restoring, in recovery, offline or in transition: its plans are not fetched this pass and its candidates stay unverified"));
    }

    /// <summary>
    /// #11485: marks the fault of a plan fetch observed from the moment the fetch starts. The wait on a fetch (<c>WaitAsync</c>) stops
    /// listening to it when its token fires, so a fetch that the time limit, the sibling plan's failure or the pass's cancel called off
    /// can still end in an exception after nothing waits for it, and an exception nobody observes is raised by the finalizer to the
    /// unobserved task handler, which logs it as an Error. A fetch that is waited for to its end still throws its exception to the waiter.
    /// </summary>
    private static void ObserveFetchFault(Task fetch) =>
        _ = fetch.ContinueWith(
            static ended => ended.Exception, CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);

    /// <summary>
    /// #9195: one Information line when the plan check took over <see cref="PlanInputSlowThreshold"/>, naming where the time
    /// went: the live fetches (how each ended, the slowest that returned a plan and the largest plan) or the plan pairs
    /// answered from an earlier pass, and why each unverified candidate stays unverified. A fast check logs nothing.
    /// Counts and times only, never a plan or a statement.
    /// </summary>
    private static void ReportSlowPlanCheck(
        AnalysisContext context, int candidateCount, PlanFetchBudget budget, int[] causes, int unverified, TimeSpan elapsed)
    {
        static long Ms(long ticks) => (long)Stopwatch.GetElapsedTime(0, ticks).TotalMilliseconds;

        /* #11246: the check's split at Debug on every pass: the pairs' fetch wait, then the two reads of the fetched plans, so a field log
           says whether the time is in the monitored server's answer or in the plan work. Counts and times only. */
        var split = string.Create(CultureInfo.InvariantCulture,
            $"{budget.PairsJudged} pairs judged: fetch wait {Ms(budget.PairFetchWaitTicks)} ms, plan hash read {Ms(budget.HashCheckTicks)} ms, compare {Ms(budget.CompareTicks)} ms");
        /* A check with no candidates has no split to report, and it runs on every fact pass, so it logs no Debug line. */
        if (candidateCount > 0)
            AppLogger.Debug("DuckDbFactCollector",
                string.Create(CultureInfo.InvariantCulture,
                    $"Plan regression input check took {(long)elapsed.TotalMilliseconds} ms for {context.ServerName} (server {context.ServerId}): {candidateCount} candidates, {budget.Fetches} fetches, {split}"));

        if (elapsed <= PlanInputSlowThreshold) return;

        AppLogger.Info("DuckDbFactCollector",
            string.Create(CultureInfo.InvariantCulture,
                $"Plan regression input check took {(long)elapsed.TotalMilliseconds} ms for {context.ServerName} (server {context.ServerId}): " +
                $"{candidateCount} candidates, {budget.Fetches} fetches ({budget.PlansRead} plans, {budget.NoPlan} none, {budget.Timeouts} timeouts, " +
                $"{budget.Faults} faults, {(long)Stopwatch.GetElapsedTime(0, budget.FetchTicks).TotalMilliseconds} ms, " +
                $"slowest plan fetch {(long)Stopwatch.GetElapsedTime(0, budget.SlowestPlanTicks).TotalMilliseconds} ms, largest plan {budget.LargestPlanChars} characters), " +
                $"{budget.CacheHits} answered from an earlier pass, {budget.Skipped} skipped after an earlier failure, {unverified} unverified " +
                $"({causes[(int)PlanUnverifiedCause.Unreached]} unreached, {causes[(int)PlanUnverifiedCause.Skipped]} skipped, " +
                $"{causes[(int)PlanUnverifiedCause.NoPlanToFetch]} without a plan to fetch, {causes[(int)PlanUnverifiedCause.FetchFailed]} fetch failed, " +
                $"{causes[(int)PlanUnverifiedCause.Uncomparable]} uncomparable, {causes[(int)PlanUnverifiedCause.Withheld]} withheld by the filter, " +
                $"{causes[(int)PlanUnverifiedCause.CompareThrew]} compare threw, {causes[(int)PlanUnverifiedCause.TextUnknown]} text unknown), {split}"));
    }

    /// <summary>What the inputs check decided about one row: leave its query out, or keep it (checked or not) with its basis.</summary>
    private readonly record struct PlanInputJudgement(
        bool Exclude, bool Unverified, int Basis, PlanUnverifiedCause Cause = PlanUnverifiedCause.None);

    private async Task<PlanInputJudgement> JudgePlanRegressionCandidateAsync(
        AnalysisContext context, PlanRegressionCandidate candidate,
        Dictionary<(string Database, long Latest, long Best, string? LatestHash, string? BestHash), PairJudgement> outcomes,
        PlanFetchBudget budget, CancellationToken overallToken)
    {
        /* Decided from the read alone: no plan is fetched for a recompile statement or for a plan that only returns more. */
        var outcome = PlanInputComparison.JudgeBeforePlans(
            candidate.QueryText, candidate.RegressionFactor, candidate.LatestRows, candidate.BestRows);

        var cause = PlanUnverifiedCause.None;
        if (outcome == PlanInputOutcome.NeedsPlans)
        {
            outcome = PlanInputOutcome.KeepUnverified;
            cause = PlanUnverifiedCause.NoPlanToFetch;
            if (_queryStorePlanSource is not null && candidate.LatestPlanId is long latestPlanId && candidate.BestPlanId is long bestPlanId)
            {
                if (latestPlanId == bestPlanId)
                {
                    /* #10260: a plan_id that carries two hashes can be both groups' plan, and its one stored plan cannot stand for the two, so
                       there is no second plan to fetch. Reading the same plan twice would answer "same inputs" for a pair the check never saw. */
                    outcome = PlanInputOutcome.KeepUnverified;
                    cause = PlanUnverifiedCause.NoPlanToFetch;
                }
                else
                {
                    /* Two replicas of one query can be two candidates over the same two plans: one comparison. The hashes are in the key (#10260):
                       the same two plan_ids under another pair of hashes are another comparison, since an id can be renumbered to another plan. */
                    var key = (candidate.DatabaseName, latestPlanId, bestPlanId, candidate.LatestHash, candidate.BestHash);
                    if (!outcomes.TryGetValue(key, out var judged))
                    {
                        /* #9195: a pair an earlier pass compared is answered from the cache and uses no fetch. A stored outcome is
                           conclusive, or the unverified answer of an uncomparable pair (see PlanInputOutcomeCache), so a miss is a
                           pair not compared, or one whose compare a withheld plan may have cut short. */
                        var cacheKey = new PlanInputOutcomeCache.Key(
                            context.ServerId, candidate.DatabaseName, latestPlanId, bestPlanId, candidate.LatestHash, candidate.BestHash);
                        if (_planInputCache.TryGet(cacheKey, out var cached))
                        {
                            budget.CacheHits++;
                            judged = new PairJudgement(
                                cached, cached == PlanInputOutcome.KeepUnverified ? PlanUnverifiedCause.Uncomparable : PlanUnverifiedCause.None);
                        }
                        else
                        {
                            judged = await JudgeFetchedPlansAsync(context, budget, cacheKey, overallToken);
                            _planInputCache.Store(cacheKey, judged.Outcome);
                        }

                        outcomes[key] = judged;
                    }

                    outcome = judged.Outcome;
                    cause = judged.Cause;
                }
            }
        }

        if (PlanInputComparison.IsDrop(outcome))
            return new PlanInputJudgement(Exclude: true, Unverified: false, Basis: 0);

        var textUnknown = string.IsNullOrWhiteSpace(candidate.QueryText)
            || WithheldStatementMarker.IsMarker(candidate.QueryText);
        var unverified = outcome == PlanInputOutcome.KeepUnverified || textUnknown;
        if (outcome != PlanInputOutcome.KeepUnverified) cause = textUnknown ? PlanUnverifiedCause.TextUnknown : PlanUnverifiedCause.None;
        return new PlanInputJudgement(Exclude: false, Unverified: unverified, Basis: PlanInputComparison.InputBasis(outcome), Cause: cause);
    }

    /// <summary>
    /// The plan-based outcome for one candidate's two plans; KeepUnverified when either cannot be had or compared, with the
    /// cause (#9195). A pair that compared KeepUnverified is stored for the outcome lifetime when neither fetched plan
    /// carries text the statement filter withheld: the same two stored plans through the same filter and rule give the same
    /// answer every time. The filter's withholding runs under a time budget (<c>SensitiveStatements.Xml</c> through
    /// <c>LivePlanDisplay.FilterAsync</c>: a spent budget or a match timeout withholds), and a withheld plan reads the same
    /// whatever withheld it, so such a pair keeps the one-hour skip and is judged again once it ends.
    /// </summary>
    private async Task<PairJudgement> JudgeFetchedPlansAsync(
        AnalysisContext context, PlanFetchBudget budget, PlanInputOutcomeCache.Key pairKey, CancellationToken overallToken)
    {
        var databaseName = pairKey.Database;
        var latestPlanId = pairKey.LatestPlanId;
        var bestPlanId = pairKey.BestPlanId;

        /* #9195: a plan whose fetch failed in the last hour, or a pair whose compare a withheld plan cut short in it, is not
           tried again. That uses no fetch and no time, and the candidate stays unverified, as one the budget never reached does.
           A fetch failure is about a plan_id at the source, so the plan keys have no hash; the pair key has (#10260). */
        if (_planInputCache.IsSkipped(pairKey)
            || _planInputCache.IsSkipped(new PlanInputOutcomeCache.PlanKey(context.ServerId, databaseName, latestPlanId))
            || _planInputCache.IsSkipped(new PlanInputOutcomeCache.PlanKey(context.ServerId, databaseName, bestPlanId)))
        {
            budget.Skipped++;
            AppLogger.Debug("DuckDbFactCollector", string.Create(CultureInfo.InvariantCulture,
                $"Plan input fetch skipped after an earlier failure for plans {latestPlanId} and {bestPlanId} in {databaseName} on {context.ServerName} (server {context.ServerId})"));
            return new PairJudgement(PlanInputOutcome.KeepUnverified, PlanUnverifiedCause.Skipped);
        }

        /* #9994: the pair's two fetches run at the same time, so a pair waits for the slower of its plans and not for both in
           turn. Each fetch takes its turn from the allowance or the budget as it starts, the latest plan first, under the
           same per-fetch and total limits. A latest fetch that has already ended when it returns (a refused turn, or a source
           that answers at once) leaves the best fetch to start after it, and not at all when it brought no plan. A latest fetch
           that brings no plan after the best fetch has started has spent the best plan's turn as well: that fetch was made, so
           it counts, and a pass or a call makes no more fetches than its budget or its allowance. */
        using var bestNotNeeded = new CancellationTokenSource();
        var pairStarted = Stopwatch.GetTimestamp();
        budget.PairsJudged++;
        var latestFetch = FetchPlanForInputsAsync(context, budget, databaseName, latestPlanId, overallToken, default);
        PlanFetch latest;
        PlanFetch best;
        if (latestFetch.IsCompleted || FetchesPlanPairsInTurnForTests)
        {
            latest = await latestFetch;
            if (latest.Xml is null)
            {
                budget.PairFetchWaitTicks += Stopwatch.GetTimestamp() - pairStarted;
                return new PairJudgement(PlanInputOutcome.KeepUnverified, FetchCause(latest));
            }

            best = await FetchPlanForInputsAsync(context, budget, databaseName, bestPlanId, overallToken, default);
        }
        else
        {
            var bestFetch = FetchPlanForInputsAsync(context, budget, databaseName, bestPlanId, overallToken, bestNotNeeded.Token);
            var latestWatched = CancelWhenNoPlanAsync(latestFetch, bestNotNeeded);
            await SettleAsync(latestWatched, bestFetch);
            /* Awaited latest first, so the pass's own cancellation leaves from the fetch it left from in turn. */
            latest = await latestWatched;
            if (latest.Xml is null)
            {
                budget.PairFetchWaitTicks += Stopwatch.GetTimestamp() - pairStarted;
                return new PairJudgement(PlanInputOutcome.KeepUnverified, FetchCause(latest));
            }

            best = await bestFetch;
        }

        budget.PairFetchWaitTicks += Stopwatch.GetTimestamp() - pairStarted;
        if (best.Xml is null) return new PairJudgement(PlanInputOutcome.KeepUnverified, FetchCause(best));

        try
        {
            /* #10260: a fetched plan whose own hash is not the hash the compare named is not that plan: the id was reused, or the plan moved on
               under its id. The pair is kept unverified, never judged on a plan it did not compare, as Darling's check does (Lite has no plan
               map, so the plan text's own hash alone decides). */
            var hashCheckStarted = Stopwatch.GetTimestamp();
            var comparedPlans = PlanInputComparison.IsComparedPlan(latest.Xml, null, pairKey.LatestHash)
                && PlanInputComparison.IsComparedPlan(best.Xml, null, pairKey.BestHash);
            var compareStarted = Stopwatch.GetTimestamp();
            budget.HashCheckTicks += compareStarted - hashCheckStarted;
            var judged = comparedPlans
                ? PlanInputComparison.JudgePlans(latest.Xml, best.Xml)
                : PlanInputOutcome.KeepUnverified;
            budget.CompareTicks += Stopwatch.GetTimestamp() - compareStarted;
            if (judged != PlanInputOutcome.KeepUnverified) return new PairJudgement(judged, PlanUnverifiedCause.None);

            if (CarriesWithheldText(latest.Xml) || CarriesWithheldText(best.Xml))
            {
                _planInputCache.Skip(pairKey);
                return new PairJudgement(judged, PlanUnverifiedCause.Withheld);
            }

            _planInputCache.StoreUncomparable(pairKey);
            return new PairJudgement(judged, PlanUnverifiedCause.Uncomparable);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Only the exception's type goes to the log: the plans are customer text, and a parser's message can quote them. */
            if (!budget.FaultReported)
            {
                budget.FaultReported = true;
                ReportCollectionFailure(
                    new InvalidOperationException($"The two plans could not be compared ({ex.GetType().Name})."),
                    context, nameof(CollectPlanRegressionFactsAsync), record: false);
            }

            _planInputCache.Skip(pairKey);
            return new PairJudgement(PlanInputOutcome.KeepUnverified, PlanUnverifiedCause.CompareThrew);
        }
    }

    /// <summary>A test seam: true fetches a pair's best plan after its latest plan has ended, the reference a test compares the two fetches run together against (#9994). False in production.</summary>
    internal bool FetchesPlanPairsInTurnForTests { get; set; }

    /// <summary>
    /// The latest plan's fetch, and when it brings no plan (or throws) the best plan's fetch is told to stop: the pair is
    /// unverified without it, and the candidate does not wait for a plan nothing reads.
    /// </summary>
    private static async Task<PlanFetch> CancelWhenNoPlanAsync(Task<PlanFetch> latestFetch, CancellationTokenSource bestNotNeeded)
    {
        var broughtAPlan = false;
        try
        {
            var latest = await latestFetch;
            broughtAPlan = latest.Xml is not null;
            return latest;
        }
        finally
        {
            if (!broughtAPlan) bestNotNeeded.Cancel();
        }
    }

    /// <summary>A fetch that returned no plan: unreached when it never started (the budget or the pass's time was spent), failed otherwise.</summary>
    private static PlanUnverifiedCause FetchCause(PlanFetch fetch) =>
        fetch.Tried ? PlanUnverifiedCause.FetchFailed : PlanUnverifiedCause.Unreached;

    /// <summary>True when the filtered plan holds the filter's withheld-text marker (a statement, a value or the whole plan).</summary>
    private static bool CarriesWithheldText(string planXml) =>
        planXml.Contains(WithheldStatementMarker.Text, StringComparison.Ordinal);

    /// <summary>
    /// One bounded fetch: no plan when the budget is spent, the source has no plan, the fetch fails, or the
    /// fetch or the pass's fetch time runs out. Only the pass's own cancellation escapes. The plan is never
    /// logged; the first fault of a pass (not a timeout) is logged once, through the collector's failure report, without
    /// marking the family unread. A database the server reports as restoring, in recovery, offline or in transition is no fault: it
    /// is counted for the pass's one Information line, and the pass makes no further fetch into it (#11485).
    /// </summary>
    private async Task<PlanFetch> FetchPlanForInputsAsync(
        AnalysisContext context, PlanFetchBudget budget,
        string databaseName, long planId, CancellationToken overallToken, CancellationToken notNeeded)
    {
        var perFetchLimit = PlanInputFetchTimeoutForTests;
        var fetchLimit = perFetchLimit;
        var allowance = context.InteractiveRead ? context.InteractiveFetches : null;
        if (overallToken.IsCancellationRequested) return new PlanFetch(null, Tried: false);

        /* #11485: a database the server reported unavailable earlier in this pass makes no fetch, takes none of the budget or allowance,
           and leaves its candidate unverified as a failed fetch does. */
        lock (budget)
        {
            if (budget.UnavailableDatabases.Contains(databaseName)) return new PlanFetch(null, Tried: true);
        }

        if (context.InteractiveRead)
        {
            /* #9195: an interactive read's fetches come from the call's allowance, and none outlives what is left of its time. */
            if (allowance is null || !allowance.TryTake(out var remaining)) return new PlanFetch(null, Tried: false);
            if (remaining < fetchLimit) fetchLimit = remaining;
        }

        /* #9994: a pair's two fetches run at the same time, so every write to the pass's counts is under the budget's lock. */
        lock (budget)
        {
            if (!context.InteractiveRead)
            {
                if (budget.Left <= 0) return new PlanFetch(null, Tried: false);
                budget.Left--;
            }

            budget.Fetches++;
        }

        /* notNeeded ends a best plan's fetch whose latest plan brought nothing (#9994). */
        using var one = CancellationTokenSource.CreateLinkedTokenSource(overallToken, notNeeded);
        one.CancelAfter(fetchLimit);

        /* #9195: each fetch's time and how it ended goes to the Debug log with the plan's size in characters, never its text. */
        var started = Stopwatch.GetTimestamp();
        var result = "cancelled";
        var chars = 0;
        try
        {
            /* WaitAsync as well as the token: a source that ignores its token still cannot hold the pass. The wait lets go of a fetch
               it is called off from, and that fetch can end in an exception later (a command cancelled mid-flight, a database that
               turns out to be restoring), so its fault is observed here, from its start (#11485). */
            var fetch = _queryStorePlanSource!.FetchQueryStorePlanXmlAsync(context.ServerId, databaseName, planId, one.Token);
            ObserveFetchFault(fetch);
            var xml = await fetch.WaitAsync(one.Token);
            if (string.IsNullOrWhiteSpace(xml))
            {
                result = "none";
                lock (budget) budget.NoPlan++;
                _planInputCache.Skip(new PlanInputOutcomeCache.PlanKey(context.ServerId, databaseName, planId));
                return new PlanFetch(null, Tried: true);
            }

            result = "plan";
            chars = xml.Length;
            lock (budget)
            {
                budget.PlansRead++;
                budget.SlowestPlanTicks = Math.Max(budget.SlowestPlanTicks, Stopwatch.GetTimestamp() - started);
                budget.LargestPlanChars = Math.Max(budget.LargestPlanChars, chars);
            }

            return new PlanFetch(xml, Tried: true);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* One fetch's own timeout is an OperationCanceledException with the pass's token unfired: expected, so unverified
               and not logged as a fault. Anything else is a fault in the plan source. */
            var skipPlan = true;
            if (ex is OperationCanceledException && notNeeded.IsCancellationRequested)
            {
                /* #9994: stopped because the pair's latest plan brought nothing. That says nothing of this plan: no skip entry. */
                result = "not needed";
                skipPlan = false;
            }
            else if (ex is OperationCanceledException)
            {
                result = "timeout";
                lock (budget) budget.Timeouts++;

                /* #9195: the pass's fetch time running out is the pass's limit, not this plan's: no skip entry. */
                skipPlan = !overallToken.IsCancellationRequested;

                /* #9195: an interactive call's allowance can cut a fetch short of the per-fetch limit. That is the call's limit too. */
                if (fetchLimit < perFetchLimit) skipPlan = false;
            }
            else if (IsDatabaseUnavailable(ex))
            {
                /* #11485: the server says the database is restoring, in recovery, offline or in transition. That is its state and not a
                   fault of the source: no Error line, no family failure, and no skip entry, since the plan is fetchable again when the
                   state ends. The pass logs the count once (ReportUnavailableDatabases). */
                result = "database unavailable";
                lock (budget) budget.UnavailableDatabases.Add(databaseName);
                skipPlan = false;
            }
            else
            {
                result = "fault";
                bool firstFault;
                lock (budget)
                {
                    budget.Faults++;
                    firstFault = !budget.FaultReported;
                    budget.FaultReported = true;
                }

                if (firstFault) ReportCollectionFailure(ex, context, nameof(CollectPlanRegressionFactsAsync), record: false);
            }

            if (skipPlan) _planInputCache.Skip(new PlanInputOutcomeCache.PlanKey(context.ServerId, databaseName, planId));
            return new PlanFetch(null, Tried: true);
        }
        finally
        {
            var elapsedTicks = Stopwatch.GetTimestamp() - started;
            lock (budget) budget.FetchTicks += elapsedTicks;
            allowance?.RecordFetchTime(Stopwatch.GetElapsedTime(0, elapsedTicks));
            AppLogger.Debug("DuckDbFactCollector", string.Create(CultureInfo.InvariantCulture,
                $"Plan input fetch {result} in {(long)Stopwatch.GetElapsedTime(0, elapsedTicks).TotalMilliseconds} ms ({chars} characters) for plan {planId} in {databaseName} on {context.ServerName} (server {context.ServerId})"));
        }
    }
}
