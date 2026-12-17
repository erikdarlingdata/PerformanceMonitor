using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// Collects facts from DuckDB for the Lite analysis engine.
/// Each fact category has its own collection method, added incrementally.
/// </summary>
public partial class DuckDbFactCollector : IFactCollector
{
    private readonly DuckDbInitializer _duckDb;

    /// <summary>
    /// The cadence each collector runs at on a server, for the latest-value lookbacks (#3896) — see
    /// <see cref="LatestValueBounds"/>. Null answers every collector with its shipped default.
    /// </summary>
    private readonly Func<int, string, int?>? _collectorFrequencyMinutes;

    /// <summary>
    /// Where the PLAN_REGRESSION detector fetches Query Store plans to compare the inputs two plans were compiled
    /// for (#5630). Null fetches nothing: every candidate then counts as unverified and stays.
    /// </summary>
    private readonly IQueryStorePlanSource? _queryStorePlanSource;

    /// <summary>
    /// What the inputs check decided about plan pairs it already compared (#9195), so a later pass does not fetch
    /// them again. <see cref="AnalysisService"/> passes the store's own cache; a collector built without one keeps a private
    /// cache of its own, which only lives as long as it does.
    /// </summary>
    private readonly PlanInputOutcomeCache _planInputCache;

    public DuckDbFactCollector(
        DuckDbInitializer duckDb,
        Func<int, string, int?>? collectorFrequencyMinutes = null,
        IQueryStorePlanSource? queryStorePlanSource = null,
        PlanInputOutcomeCache? planInputCache = null)
    {
        _duckDb = duckDb;
        _collectorFrequencyMinutes = collectorFrequencyMinutes;
        _queryStorePlanSource = queryStorePlanSource;
        _planInputCache = planInputCache ?? new PlanInputOutcomeCache();
    }

    /// <summary>
    /// Reports a fact-collection failure that is being swallowed, so a collector that CANNOT run is
    /// distinguishable from one that ran and found nothing (#2826). Darling's
    /// <c>PgFactCollector.ReportCollectionFailure</c> counterpart, and the reason this file's catches
    /// are no longer empty either — the two collectors are a method-for-method port and a blind spot
    /// fixed on one side only would silently re-open on the other.
    ///
    /// <para><b>One arm here where Darling has three, and the asymmetry is the interesting part.</b>
    /// Darling separates a command timeout (WARNING) from an undefined table (DEBUG) from everything
    /// else (ERROR). Neither of the first two has a reachable counterpart in Lite:</para>
    /// <list type="bullet">
    /// <item><description><b>No timeout arm, because Lite has no timeout that can arrive here.</b>
    /// Darling's is a real 30 s Npgsql command deadline that fires INDEPENDENTLY of the pass token,
    /// which is what lets it survive the <c>when</c> filter. Lite's only deadline is the pass budget
    /// itself: all thirty-one reads take <c>AcquireReadLock(context.CancellationToken)</c>, which
    /// throws <see cref="OperationCanceledException"/> from
    /// <c>ThrowIfCancellationRequested()</c> — never a <see cref="TimeoutException"/>, which exists
    /// only on <c>AcquireWriteLock</c> and is never called from analysis. And that exception on that
    /// token is precisely <c>AnalysisAbandon.IsExpected</c>, so the filter excludes it and it unwinds
    /// to <c>AnalysisService</c>'s own abandon handling rather than reaching this method. An arm for
    /// it would be dead code carrying a false explanation, which is the defect this issue is about
    /// pointing the other way.</description></item>
    /// <item><description><b>No 42P01/42703 counterpart.</b> DuckDB surfaces a missing relation or
    /// column distinguishably only by MESSAGE TEXT, and this project detects exception meaning
    /// structurally, never by message (the <c>PgBaselineProvider.IsCommandTimeout</c> discipline).
    /// The condition Darling keeps quiet for also does not arise here: Darling's is a ROLLING-DEPLOY
    /// skew, an analysis service running against a store some other process migrates, so the two can
    /// legitimately disagree for a window. Lite's store is an embedded file migrated in-process by
    /// <c>DuckDbInitializer</c> before any analysis runs, so there is no window in which a column can
    /// be missing — every one of these tables comes from <c>Schema.GetAllTableStatements()</c> at
    /// startup. A missing table or column here is a defect, not the expected condition the old
    /// comments claimed, and that assumption is exactly what let a real fault read as "no data" for
    /// as long as it did.</description></item>
    /// </list>
    ///
    /// <para>So everything that actually reaches here is a fault, and ERROR is the honest level.
    /// <see cref="AppLogger.Debug"/> would have been the wrong home for a quieter arm regardless: it
    /// is compiled out of Release builds, and a level nobody can turn on is indistinguishable from
    /// the empty catch this replaces.</para>
    ///
    /// <para>#3691: the failure is also RECORDED on the context, beside the log line, so the pass and the
    /// tool payloads learn what the log knew — a pass whose families failed used to score an empty fact
    /// list and render as the <c>empty</c> all-clear. The outcome is <c>cancelled</c> for an
    /// <see cref="OperationCanceledException"/> that was not the pass's own abandonment (the only kind the
    /// <c>when</c> filter lets through), <c>error</c> for everything else — the two outcomes Lite can
    /// actually see, per the two bullets above; a timeout arm here would record a shape that cannot
    /// arrive. The log level is unchanged.</para>
    /// </summary>
    private static void ReportCollectionFailure(
        Exception ex,
        AnalysisContext context,
        [CallerMemberName] string collectMethod = "",
        bool record = true)
    {
        /* record: false logs the failure without marking the family unread - for a read whose fact carries the gap itself
           (#5631's plan-input check keeps a candidate it could not compare, counted unverified). */
        if (record)
        {
            context.RecordCollectionFailure(
                CollectionFailure.FamilyOf(collectMethod),
                collectMethod,
                ex is OperationCanceledException ? CollectionFailureOutcome.Cancelled : CollectionFailureOutcome.Error,
                ex);
        }

        /* #4316 round 1 B1: ex is now also the third argument, not just interpolated into the message, so
           the log entry carries the full exception (stack and inner-exception chain), not just its message —
           the same full-error-in-the-log guarantee CollectionFailure.Describe's note on the context points at. */
        AppLogger.Error("DuckDbFactCollector",
            $"{collectMethod} failed for {context.ServerName} (server {context.ServerId}) and " +
            $"contributes no facts this pass: {ex.Message}", ex);
    }

    /// <summary>
    /// The number of family reads this collector runs, derived from the type (#3691) — the
    /// <c>families_total</c> a collection caveat is stated against. Reflection once per process, not per pass.
    /// </summary>
    private static readonly int s_familyCount = CollectionCaveats.CountFamilies(typeof(DuckDbFactCollector));

    /// <summary>The slow-pass threshold a host that sets none keeps: the collector pass timer's own, so a test that changes
    /// <see cref="FactPassSlowThreshold"/> restores this and writes no second copy of the figure.</summary>
    internal static readonly TimeSpan DefaultFactPassSlowThreshold = CollectorPassTimer.SlowPassThreshold;

    /// <summary>A fact pass that takes longer than this logs its slow-pass line (#9195, #11657). The setter is a test seam, so a test
    /// can make a pass slow without depending on the clock. It does not reach the anomaly detector's timer.</summary>
    internal static TimeSpan FactPassSlowThreshold { get; set; } = DefaultFactPassSlowThreshold;

    public async Task<List<Fact>> CollectFactsAsync(AnalysisContext context)
    {
        /* #9994: set when this pass is one window of a compare whose steps overlap (CollectFactsForBothAsync). */
        _compareOverlaps.TryGetValue(context, out var overlap);
        var probeStart = PerfProbe.Now();
        try
        {
            return await RunFactPassAsync(context, overlap);
        }
        finally
        {
            PerfProbe.Span((context.OverlapAttributionWindows ? "MAIN" : "ATTR") + $"{(context.TimeRangeEnd - context.TimeRangeStart).TotalHours:0}h@{context.TimeRangeStart:HHmm}:WHOLE FACT PASS", probeStart);
            /* A first window that ends before its plan check ran (cancelled, or a collector threw) still lets the second go on. */
            overlap?.PlanCheckEnded(context);
        }
    }

    private async Task<List<Fact>> RunFactPassAsync(AnalysisContext context, CompareOverlap? overlap)
    {
        if (overlap is not null || context.FamilyParallelism <= 1) return await RunFactPassCoreAsync(context, overlap);

        /* #11246: the plan regression read plans its archive read from the span of the query store archive's last_execution_time, which one read of every
           archive file's footers gives and the store keeps for the archive's generation (GetArchiveSpanAsync). The span does not depend on the server, the
           window or anything a family learns, so an on-demand pass asks for it here, beside the families that run first, and the plan regression read finds
           it kept (or joins the read in flight). The read ends with the pass: this cancels it and waits for it on every exit. A pass that is not on-demand
           and a compare's windows read it when they plan, as they did. */
        using var warmCancel = System.Threading.CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken);
        var warmToken = warmCancel.Token;
        var warm = Task.Run(() => _duckDb.GetArchiveSpanAsync("query_store_stats", "last_execution_time", warmToken));
        try
        {
            return await RunFactPassCoreAsync(context, overlap);
        }
        finally
        {
            warmCancel.Cancel();
            /* Waits for the read to end and looks at its fault, so it is never an unobserved task exception. It throws nothing over the pass's own
               outcome: the plan regression read reads the span itself when none is kept, and reports a fault of that read. */
            await warm.ContinueWith(static settled => { _ = settled.Exception; }, TaskScheduler.Default);
        }
    }

    private async Task<List<Fact>> RunFactPassCoreAsync(AnalysisContext context, CompareOverlap? overlap)
    {
        var facts = new List<Fact>();

        /* #3691: the denominator for the collection caveat, stamped before any family runs so a pass that
           failed at its first read still states "1 of 32" rather than "1 of 0". */
        context.CollectionFamilyCount = s_familyCount;

        /* #2412: one cancellation checkpoint per collector, not one for the phase. This is the
           longest stage of an analysis pass — thirty-one collectors, each opening the store and
           running its own reads — so a check only at the phase boundary would let a pass that has
           already blown its budget run every remaining collector before noticing. Routing the
           calls through a local step is what buys the per-collector check without writing it out
           thirty-one times. The two grouping helpers below rewrite facts already in hand rather
           than reading the store, so they stay inline where their ordering matters. */
        /* #9195: each collector's own elapsed time is logged (Debug), and a slow pass names its three slowest (Info), so a field log says
           which collectors a long get_analysis_facts went to. The name is the method group the caller wrote. */
        var timer = new CollectorPassTimer(context.ServerName, context.ServerId, FactPassSlowThreshold);
        timer.ProbeTag = (context.OverlapAttributionWindows ? "MAIN" : "ATTR") + $"{(context.TimeRangeEnd - context.TimeRangeStart).TotalHours:0}h@{context.TimeRangeStart:HHmm}";
        async Task RunCollectorAsync(Func<AnalysisContext, List<Fact>, Task> collect, [CallerArgumentExpression(nameof(collect))] string collectorName = "")
        {
            context.CancellationToken.ThrowIfCancellationRequested();
            await timer.RunAsync(collectorName, () => collect(context, facts));
            CollectorFinishedForTests?.Invoke(context, collectorName);
        }

        /* The collectors that follow the plan regression collector, in the pass's order. */
        async Task RunCollectorsAfterPlanRegressionAsync()
        {
            await RunCollectorAsync(CollectBadActorFactsAsync);
            await RunCollectorAsync(CollectPerfmonFactsAsync);
            await RunCollectorAsync(CollectMemoryClerkFactsAsync);
            await RunCollectorAsync(CollectPlanCacheFactsAsync);
            await RunCollectorAsync(CollectMemoryPressureEventFactsAsync);
            await RunCollectorAsync(CollectDatabaseConfigFactsAsync);
            await RunCollectorAsync(CollectFileAutogrowthFactsAsync);
            await RunCollectorAsync(CollectTempDbFileSetupFactsAsync);
            await RunCollectorAsync(CollectProcedureStatsFactsAsync);
            await RunCollectorAsync(CollectActiveQueryFactsAsync);
            await RunCollectorAsync(CollectRunningJobFactsAsync);
            await RunCollectorAsync(CollectSessionFactsAsync);
            await RunCollectorAsync(CollectTraceFlagFactsAsync);
            await RunCollectorAsync(CollectServerPropertiesFactsAsync);
            await RunCollectorAsync(CollectDiskSpaceFactsAsync);
            await RunCollectorAsync(CollectPlanAdvisoryFactsAsync);
        }

        /* #3538 A2: the coverage stamp comes FIRST, because every rate and fraction fact below divides by
           it. Nothing else may run ahead of it — a wait fact emitted before the stamp would have no
           denominator, and the only "safe" fallback (the nominal window) is the defect being fixed. */
        await RunCollectorAsync(CollectObservedCoverageAsync);

        /* #3896: every latest-value read below binds its collector's lower bound, resolved once from the
           cadence that collector actually runs at. Emits no fact, so it cannot disturb the stamp above. */
        context.CancellationToken.ThrowIfCancellationRequested();
        await LatestValueBounds.EnsureAsync(_duckDb, _collectorFrequencyMinutes, context);

        await RunCollectorAsync(CollectWaitStatsFactsAsync);
        FactCollectorHelpers.GroupGeneralLockWaits(facts, context);
        FactCollectorHelpers.GroupParallelismWaits(facts, context);
        if (overlap is null && context.FamilyParallelism > 1)
        {
            /* #11246: an on-demand read runs the collectors after the waits beside each other, as the PostgreSQL collector runs its families
               (#9149). The scheduled pass and a compare keep the serial order below. */
            await RunCollectorsBesideEachOtherAsync(context, facts, timer,
            [
            (nameof(CollectBlockingFactsAsync), CollectBlockingFactsAsync),
            (nameof(CollectBlockingChainFactsAsync), CollectBlockingChainFactsAsync),
            (nameof(CollectDeadlockFactsAsync), CollectDeadlockFactsAsync),
            (nameof(CollectServerConfigFactsAsync), CollectServerConfigFactsAsync),
            (nameof(CollectMemoryFactsAsync), CollectMemoryFactsAsync),
            (nameof(CollectDatabaseSizeFactAsync), CollectDatabaseSizeFactAsync),
            (nameof(CollectServerMetadataFactsAsync), CollectServerMetadataFactsAsync),
            (nameof(CollectCpuUtilizationFactsAsync), CollectCpuUtilizationFactsAsync),
            (nameof(CollectRunnableTaskFactsAsync), CollectRunnableTaskFactsAsync),
            (nameof(CollectIoLatencyFactsAsync), CollectIoLatencyFactsAsync),
            (nameof(CollectTempDbFactsAsync), CollectTempDbFactsAsync),
            (nameof(CollectMemoryGrantFactsAsync), CollectMemoryGrantFactsAsync),
            (nameof(CollectQueryStatsFactsAsync), CollectQueryStatsFactsAsync),
            (nameof(CollectParameterSensitivityFactsAsync), CollectParameterSensitivityFactsAsync),
            (nameof(CollectPlanRegressionFactsAsync), CollectPlanRegressionFactsAsync),
            (nameof(CollectBadActorFactsAsync), CollectBadActorFactsAsync),
            (nameof(CollectPerfmonFactsAsync), CollectPerfmonFactsAsync),
            (nameof(CollectMemoryClerkFactsAsync), CollectMemoryClerkFactsAsync),
            (nameof(CollectPlanCacheFactsAsync), CollectPlanCacheFactsAsync),
            (nameof(CollectMemoryPressureEventFactsAsync), CollectMemoryPressureEventFactsAsync),
            (nameof(CollectDatabaseConfigFactsAsync), CollectDatabaseConfigFactsAsync),
            (nameof(CollectFileAutogrowthFactsAsync), CollectFileAutogrowthFactsAsync),
            (nameof(CollectTempDbFileSetupFactsAsync), CollectTempDbFileSetupFactsAsync),
            (nameof(CollectProcedureStatsFactsAsync), CollectProcedureStatsFactsAsync),
            (nameof(CollectActiveQueryFactsAsync), CollectActiveQueryFactsAsync),
            (nameof(CollectRunningJobFactsAsync), CollectRunningJobFactsAsync),
            (nameof(CollectSessionFactsAsync), CollectSessionFactsAsync),
            (nameof(CollectTraceFlagFactsAsync), CollectTraceFlagFactsAsync),
            (nameof(CollectServerPropertiesFactsAsync), CollectServerPropertiesFactsAsync),
            (nameof(CollectDiskSpaceFactsAsync), CollectDiskSpaceFactsAsync),
            (nameof(CollectPlanAdvisoryFactsAsync), CollectPlanAdvisoryFactsAsync)
            ]);
        }
        else
        {
            await RunCollectorAsync(CollectBlockingFactsAsync);
            await RunCollectorAsync(CollectBlockingChainFactsAsync);
            await RunCollectorAsync(CollectDeadlockFactsAsync);
            await RunCollectorAsync(CollectServerConfigFactsAsync);
            await RunCollectorAsync(CollectMemoryFactsAsync);
            await RunCollectorAsync(CollectDatabaseSizeFactAsync);
            await RunCollectorAsync(CollectServerMetadataFactsAsync);
            await RunCollectorAsync(CollectCpuUtilizationFactsAsync);
            await RunCollectorAsync(CollectRunnableTaskFactsAsync);
            await RunCollectorAsync(CollectIoLatencyFactsAsync);
            await RunCollectorAsync(CollectTempDbFactsAsync);
            await RunCollectorAsync(CollectMemoryGrantFactsAsync);
            await RunCollectorAsync(CollectQueryStatsFactsAsync);
            await RunCollectorAsync(CollectParameterSensitivityFactsAsync);
            if (overlap is null)
            {
                await RunCollectorAsync(CollectPlanRegressionFactsAsync);
                await RunCollectorsAfterPlanRegressionAsync();
            }
            else
            {
                /* #9994: the plan regression collector waits for the compare's two-window cost read, so it runs beside the collectors
                   that follow it, on a thread of its own, and they do not wait with it. It writes its own fact list and its own
                   failure list, and both go in where the serial pass puts them: after the collectors that ran before it. No other
                   collector reads what it stamps on the context. */
                context.CancellationToken.ThrowIfCancellationRequested();
                var planRegressionAt = facts.Count;
                var planRegressionFailuresAt = context.CollectionFailures.Count;
                var planRegression = Task.Run(() => RunPlanRegressionBesideAsync(context, timer));
                var rest = RunCollectorsAfterPlanRegressionAsync();
                await SettleAsync(planRegression, rest);
                /* Awaited in the pass's order, so a pass that ends in an exception ends in the one the serial pass threw. */
                var beside = await planRegression;
                await rest;
                facts.InsertRange(planRegressionAt, beside.Facts);
                context.CollectionFailures.InsertRange(planRegressionFailuresAt, beside.Failures);
            }
        }

        timer.Finish(ArchiveFileReadNotes.Describe(context)); /* #11657 */
        return facts;
    }

    /// <summary>The most collectors an on-demand pass runs at once (#11246). The store's own readers share DuckDB's thread pool, so a higher
    /// figure would queue behind it rather than finish sooner.</summary>
    internal const int MaxFamilyParallelism = 4;

    /// <summary>A test seam: runs as each collector of a pass starts, with the pass's context and the collector's name. Null in production.</summary>
    internal Action<AnalysisContext, string>? CollectorStartedForTests { get; set; }

    /// <summary>
    /// #11246: the collectors after the wait statistics, run up to <see cref="MaxFamilyParallelism"/> at a time, the way the PostgreSQL
    /// collector runs its families (#9149). Each writes its facts and its collection failures to lists of its own, and they are put
    /// in the collectors' order once every one has ended, so the pass returns the facts and the failures the serial pass does, in the
    /// serial pass's order. A collector reads the coverage and the latest-value bounds stamped before this runs and no state another of
    /// them writes. When one ends in an exception (the pass's own cancellation), the collectors before it keep their results and the
    /// first exception in collector order is thrown, as the serial pass would throw it.
    ///
    /// <para>When the context carries an <see cref="AnalysisContext.AnomalyReadBesideFamilies"/> and the coverage stamp found observed
    /// time in the window, the anomaly read starts here too, ahead of the first collector, and holds one slot of the same gate. The
    /// detector's other workers take slots from that gate behind the collectors already waiting (<c>AnomalyDetector</c>), so the
    /// collectors and the detectors together never run more than <see cref="MaxFamilyParallelism"/> reads at once. The limit is 4 for
    /// both, as Darling's is (#9879): the store's own readers share DuckDB's thread pool, so a higher figure queues behind it. This
    /// method waits for the read to settle before it ends and leaves its facts and its failure with the pass, which awaits the read
    /// where it ran the detector before. An unobserved window never starts it: the pass returns before the detector on one.</para>
    /// </summary>
    private async Task RunCollectorsBesideEachOtherAsync(
        AnalysisContext context, List<Fact> facts, CollectorPassTimer timer,
        (string Name, Func<AnalysisContext, List<Fact>, Task> Collect)[] collectors)
    {
        var lists = new List<Fact>?[collectors.Length];
        var failures = new List<CollectionFailure>?[collectors.Length];
        var tasks = new Task[collectors.Length];
        var stopStarting = 0;
        using var gate = new SemaphoreSlim(Math.Min(context.FamilyParallelism, MaxFamilyParallelism));

        var anomalyRead = StartAnomalyReadBeside(context, gate);

        for (var i = 0; i < collectors.Length; i++)
        {
            var index = i;
            tasks[i] = Task.Run(() => RunOne(index));
        }

        /* The WhenAll task's own exception is looked at here: left alone it reaches the unobserved task handler at the next collection
           and logs the fault a second time, after the pass has already thrown it. */
        await Task.WhenAll(tasks).ContinueWith(static settled => { _ = settled.Exception; }, TaskScheduler.Default);

        /* The read settles before this stage ends, so no detector is still reading when the pass ends on a collector's failure. Its own
           failure stays in its task for the pass to rethrow, and is looked at here for the case the pass never awaits it. */
        if (anomalyRead is not null)
            await anomalyRead.ContinueWith(static settled => { _ = settled.Exception; }, TaskScheduler.Default);

        var firstFailed = Array.FindIndex(tasks, t => t.IsFaulted || t.IsCanceled);
        var merged = firstFailed < 0 ? collectors.Length : firstFailed;
        for (var i = 0; i < merged; i++)
        {
            if (lists[i] is not { } own) continue; /* a collector that never started once a collector failed (SemaphoreSlim gives no start order) */
            facts.AddRange(own);
            context.CollectionFailures.AddRange(failures[i]!);
        }

        if (firstFailed >= 0)
            await tasks[firstFailed];

        async Task RunOne(int index)
        {
            await gate.WaitAsync(CancellationToken.None);
            var finished = false;
            try
            {
                if (Volatile.Read(ref stopStarting) != 0)
                {
                    finished = true;
                    return;
                }

                context.CancellationToken.ThrowIfCancellationRequested();
                var (name, collect) = collectors[index];
                lists[index] = [];
                failures[index] = context.BufferCollectionFailuresForThisFlow();
                CollectorStartedForTests?.Invoke(context, name);
                await timer.RunAsync(name, () => collect(context, lists[index]!));
                CollectorFinishedForTests?.Invoke(context, name);
                finished = true;
            }
            finally
            {
                if (!finished)
                    Volatile.Write(ref stopStarting, 1);
                gate.Release();
            }
        }
    }

    /// <summary>
    /// Starts the anomaly read of an on-demand pass beside the collectors (#11246), or returns null when the pass carries none or its
    /// window was not observed. The caller takes one slot of <paramref name="gate"/> now, before any collector queues for one, and the read
    /// gives it back when it ends. The read runs on a pool thread of its own, because DuckDB's async reads complete on the calling
    /// thread and the store's read lock belongs to the thread that took it.
    /// </summary>
    private static Task<List<Fact>>? StartAnomalyReadBeside(AnalysisContext context, SemaphoreSlim gate)
    {
        if (context.ObservedDurationMs <= 0 || context.AnomalyReadBesideFamilies is not { } beside)
            return null;

        gate.Wait();
        return beside.Run = Task.Run(async () =>
        {
            try
            {
                beside.FamilyGate = gate;
                return await beside.Read(context);
            }
            finally
            {
                beside.FamilyGate = null;
                gate.Release();
            }
        });
    }

    /// <summary>
    /// audit_config's own collection (#4192, Darling parity): exactly the config, hardware, memory and
    /// database-size families — CONFIG_CTFP/MAXDOP/MAX_MEMORY_MB/MAX_WORKER_THREADS, SERVER_EDITION,
    /// SERVER_HARDWARE, MEMORY_TOTAL_PHYSICAL_MB, DATABASE_TOTAL_SIZE_MB — none of the other families
    /// <see cref="CollectFactsAsync"/> runs, and no anomaly detector or scorer after it. No coverage witness
    /// runs here either: every fact below is a latest-snapshot read, which is why audit_config already
    /// discards WindowCoverage. <see cref="LatestValueBounds.EnsureAsync"/> still runs, so the two
    /// latest-value reads bind the same per-collector cadence bound the full pass gives them.
    /// </summary>
    public async Task<List<Fact>> CollectConfigAuditFactsAsync(AnalysisContext context)
    {
        var facts = new List<Fact>();
        await LatestValueBounds.EnsureAsync(_duckDb, _collectorFrequencyMinutes, context);
        await CollectServerConfigFactsAsync(context, facts);
        await CollectServerMetadataFactsAsync(context, facts);
        await CollectServerPropertiesFactsAsync(context, facts);
        await CollectMemoryFactsAsync(context, facts);
        await CollectDatabaseSizeFactAsync(context, facts);
        return facts;
    }

    // Single BigInteger-tolerant impl lives in BlockingPairRowQuery (shared with the pair-row reader);
    // delegate so the check isn't duplicated.
    private static long ToInt64(object value) => BlockingPairRowQuery.ToInt64(value);
}
