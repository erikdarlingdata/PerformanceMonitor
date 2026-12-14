using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// Enriches findings with drill-down data from DuckDB.
/// Runs after graph traversal, only for findings above severity threshold.
/// Each drill-down query is limited to top N results with truncated text.
///
/// This makes analyze_server self-sufficient — instead of returning a list
/// of "next tools to call," findings include the actual supporting data.
/// </summary>
public partial class DrillDownCollector
{
    private readonly DuckDbInitializer _duckDb;
    private readonly IPlanFetcher? _planFetcher;

    /// <summary>
    /// The cadence each collector runs at on a server, for the latest-value lookbacks (#3896) — the fact
    /// collector's, so a list and the count it details are bounded alike. Null is every shipped default.
    /// </summary>
    private readonly Func<int, string, int?>? _collectorFrequencyMinutes;

    /// <summary>
    /// Sees the statement text the <c>top_cpu_queries</c> and <c>bad_actor_query</c> reads hand DuckDB, keyed by the
    /// drill-down each fills, at the moment it runs: after the archive plan's rewrite, before the reader opens. The text
    /// both reads run is <see cref="DrillDownSql"/>, shared with Darling, and a test observes here that it stays so.
    /// Null outside those tests.
    /// </summary>
    internal Action<string, string>? StatementObserver { get; init; }

    public DrillDownCollector(DuckDbInitializer duckDb, IPlanFetcher? planFetcher = null, Func<int, string, int?>? collectorFrequencyMinutes = null)
    {
        _duckDb = duckDb;
        _planFetcher = planFetcher;
        _collectorFrequencyMinutes = collectorFrequencyMinutes;
    }

    /// <summary>
    /// Enriches each finding's DrillDown dictionary based on its story path.
    /// </summary>
    public async Task EnrichFindingsAsync(List<AnalysisFinding> findings, AnalysisContext context)
    {
        /* #11246: each enricher call is timed under its own name and the result it served, so a slow drill-down names what it
           spent the time on (Debug per call, one Information line naming the three slowest when the phase passes 2 s). */
        var timer = new DrillDownPassTimer(context.ServerName, context.ServerId);
        if (!OneBadActorReadPerHashForTests)
            RegisterBadActors(findings, context);

        /* #11246: an on-demand read enriches its findings up to MaxEnricherParallelism at a time, the width the fact pass reads at. A
           finding's enrichers stay in their order inside one finding (the plan analysis reads what the ones before it put in the
           finding's own dictionary, and the dictionary's key order is the reply's), and each finding writes only its own, so the
           reply's findings and each finding's drill-down are the serial pass's. The scheduled pass and the Recommendations tab keep
           the serial pass (FamilyParallelism 1). */
        var width = Math.Min(context.FamilyParallelism, MaxEnricherParallelism);
        if (width <= 1 || findings.Count < 2)
        {
            foreach (var finding in findings)
                await EnrichFindingAsync(finding, context, timer);
        }
        else
        {
            await EnrichFindingsBesideEachOtherAsync(findings, context, timer, width);
        }

        timer.Finish();
    }

    /// <summary>The most findings an on-demand drill-down enriches at once (#11246): the fact pass's width (<see cref="DuckDbFactCollector.MaxFamilyParallelism"/>), since the enrichers' reads share the same DuckDB thread pool.</summary>
    internal const int MaxEnricherParallelism = DuckDbFactCollector.MaxFamilyParallelism;

    /// <summary>A test seam: each bad actor reads its own detail and handle, as every pass did before the pass read them together (#11246), so a test compares the two. False in production.</summary>
    internal bool OneBadActorReadPerHashForTests { get; init; }

    /// <summary>A test seam: stands in for one finding's enrichers, so a test can hold findings beside each other without a store. Null in production.</summary>
    internal Func<AnalysisFinding, AnalysisContext, Task>? FindingEnrichmentForTests { get; set; }

    /// <summary>
    /// Runs <see cref="EnrichFindingAsync"/> for each finding, <paramref name="width"/> at a time. Every finding runs to its end
    /// before this returns, so no read is still running when the pass ends on one finding's abandonment. When findings end in an
    /// exception (the pass's own cancellation), the first in the findings' order is thrown, as the serial pass would throw it.
    /// </summary>
    private async Task EnrichFindingsBesideEachOtherAsync(List<AnalysisFinding> findings, AnalysisContext context, DrillDownPassTimer timer, int width)
    {
        var stopStarting = 0;
        using var gate = new System.Threading.SemaphoreSlim(width);
        using var planGate = new System.Threading.SemaphoreSlim(MaxPlanReadParallelism);
        var tasks = new Task[findings.Count];

        /* #11246: a bad actor's plan (its handle lookup, the live fetch, the parse and the analysis) is the longest single step of a drill-down,
           and nothing the finding's other enrichers read or write is on its path. Each starts here, before any enricher runs, so it overlaps
           the bad actor's own read and the other findings instead of following them. Each finding attaches its block at the end of its own
           enrichers, where the serial pass puts it. A finding that never gets there (below the display gate, or one whose earlier enricher
           failed) discards the block it did not use. */
        var planReads = new Task<object?>?[findings.Count];
        if (FindingEnrichmentForTests is null)
        {
            for (var i = 0; i < findings.Count; i++)
            {
                var finding = findings[i];
                if (finding.Severity >= 0.5 && ReadsAPlan(finding))
                    planReads[i] = StartPlanReadAsync(finding, context, timer, planGate);
            }
        }

        for (var i = 0; i < findings.Count; i++)
        {
            var finding = findings[i];
            var planRead = planReads[i];
            tasks[i] = Task.Run(async () =>
            {
                await gate.WaitAsync(System.Threading.CancellationToken.None);
                try
                {
                    if (System.Threading.Volatile.Read(ref stopStarting) != 0) return;
                    await EnrichFindingAsync(finding, context, timer, planRead);
                }
                catch
                {
                    System.Threading.Interlocked.Exchange(ref stopStarting, 1);
                    throw;
                }
                finally
                {
                    gate.Release();
                }
            });
        }

        /* The WhenAll task's own exception is looked at here: left alone it reaches the unobserved task handler and logs the fault a second time. */
        await Task.WhenAll(tasks).ContinueWith(static settled => { _ = settled.Exception; }, TaskScheduler.Default);

        /* No plan read is left running when the pass ends, and a read nobody awaited (its finding stopped first) is looked at here for the same reason. */
        await Task.WhenAll(planReads.Where(t => t is not null).Select(t => t!)).ContinueWith(static settled => { _ = settled.Exception; }, TaskScheduler.Default);

        var firstFailed = Array.FindIndex(tasks, t => t.IsFaulted || t.IsCanceled);
        if (firstFailed >= 0)
            await tasks[firstFailed];
    }

    /// <summary>The most plans an on-demand drill-down reads at once (#11246). Each is a live fetch from the monitored server and a parse, so the bound is the fetches the server sees, not the store's.</summary>
    internal const int MaxPlanReadParallelism = 3;

    private Task<object?> StartPlanReadAsync(AnalysisFinding finding, AnalysisContext context, DrillDownPassTimer timer, System.Threading.SemaphoreSlim planGate) =>
        Task.Run<object?>(async () =>
        {
            await planGate.WaitAsync(System.Threading.CancellationToken.None);
            try
            {
                context.CancellationToken.ThrowIfCancellationRequested();
                object? block = null;
                await timer.RunAsync($"CollectPlanAnalysis [{finding.RootFactKey}]", async () => block = await ReadPlanAnalysisAsync(finding, context));
                return block;
            }
            finally
            {
                planGate.Release();
            }
        });

    private async Task EnrichFindingAsync(AnalysisFinding finding, AnalysisContext context, DrillDownPassTimer timer, Task<object?>? planRead = null)
    {
        {
            Task Time(string enricher, Func<Task> enrich) => timer.RunAsync($"{enricher} [{finding.RootFactKey}]", enrich);

            if (FindingEnrichmentForTests is { } stand)
            {
                context.CancellationToken.ThrowIfCancellationRequested();
                await Time("FindingEnrichmentForTests", () => stand(finding, context));
                return;
            }

            /* #2443: between findings is the natural abandon point — the per-finding catch below
               deliberately does NOT swallow an abandonment, so this throw (and any residue from a
               drill-down mid-read) unwinds the pass to the service's single Information line. */
            context.CancellationToken.ThrowIfCancellationRequested();

            try
            {
                finding.DrillDown = new Dictionary<string, object>();
                /* #3859: the finding's OWN typed keys, not a re-parse of its display string. This line used to
                   split StoryPath on " → " — one of six such readers — so a fact key containing the arrow, or a
                   change to the engine's join separator, would have quietly stopped every key test below from
                   matching. Same keys, same order, nothing here can mis-parse. */
                var pathKeys = finding.PathKeys.ToHashSet(StringComparer.Ordinal);

                /* D7: the config drill-down is a single cheap config-table read and is
                   required to build config/RCSI/db-config advice, which legitimately scores
                   below 0.5 (RCSI-off base severity is 0.3). Collect it regardless of the
                   0.5 display gate. (Lite is advise/copy-paste only — no Apply — but still
                   needs the config drill-down to render the recommendation.) */
                if (pathKeys.Contains("DB_CONFIG"))
                    await Time("CollectConfigIssues", () => CollectConfigIssues(finding, context));

                /* WS3: the percent-autogrowth drill-down is a single cheap config-table read
                   and is required to render the copy-paste MODIFY FILE fix for a
                   FILE_AUTOGROWTH_PERCENT finding, which scores 0.3 (advisory). Collect it
                   regardless of the 0.5 display gate, like the config drill-down above. (Lite
                   is advise/copy-paste only — the fix lives in this drill-down, not an Apply.) */
                if (pathKeys.Contains("FILE_AUTOGROWTH_PERCENT"))
                    await Time("CollectAutogrowthPercentFiles", () => CollectAutogrowthPercentFiles(finding, context));

                /* #8883: the tempdb file list is one cheap read of the newest collection and renders the TEMPDB_FILE_SETUP
                   finding, which scores 0.3 (advisory). Collect it regardless of the 0.5 display gate. */
                if (pathKeys.Contains("TEMPDB_FILE_SETUP"))
                    await Time("CollectTempDbSetupFiles", () => CollectTempDbSetupFiles(finding, context));

                /* WS4: re-parse the top collected query plans to render the specific missing
                   indexes / warnings for a MISSING_INDEX or PLAN_WARNING finding, which scores 0.4
                   (advisory). Run regardless of the 0.5 display gate, like the config drill-downs
                   above — the fact carries only counts, so the strings live here. */
                if (pathKeys.Contains("MISSING_INDEX") || pathKeys.Contains("PLAN_WARNING"))
                    await Time("CollectPlanAdvisoryDetail", () => CollectPlanAdvisoryDetail(finding, context, pathKeys));

                // Below the 0.5 display gate, only the cheap config drill-down above runs;
                // the expensive collectors (plan fetches, multi-row reads) are skipped.
                if (finding.Severity < 0.5)
                {
                    if (finding.DrillDown.Count == 0)
                        finding.DrillDown = null;
                    return;
                }

                if (pathKeys.Contains("DEADLOCKS"))
                    await Time("CollectTopDeadlocks", () => CollectTopDeadlocks(finding, context));

                if (pathKeys.Contains("BLOCKING_EVENTS"))
                    await Time("CollectTopBlockingChains", () => CollectTopBlockingChains(finding, context));

                if (pathKeys.Contains("BLOCKING_CHAIN"))
                    await Time("CollectReconstructedBlockingChains", () => CollectReconstructedBlockingChains(finding, context));

                if (pathKeys.Contains("CPU_SPIKE"))
                    await Time("CollectQueriesAtSpike", () => CollectQueriesAtSpike(finding, context));

                if (pathKeys.Contains("CPU_SQL_PERCENT") || pathKeys.Contains("CPU_SPIKE"))
                    await Time("CollectTopCpuQueries", () => CollectTopCpuQueries(finding, context));

                if (pathKeys.Contains("QUERY_SPILLS"))
                    await Time("CollectTopSpillingQueries", () => CollectTopSpillingQueries(finding, context));

                if (pathKeys.Contains("IO_READ_LATENCY_MS") || pathKeys.Contains("IO_WRITE_LATENCY_MS"))
                    await Time("CollectFileLatencyBreakdown", () => CollectFileLatencyBreakdown(finding, context));

                if (pathKeys.Contains("LCK") || pathKeys.Contains("LCK_M_S") || pathKeys.Contains("LCK_M_IS"))
                    await Time("CollectLockModeBreakdown", () => CollectLockModeBreakdown(finding, context));

                if (pathKeys.Contains("TEMPDB_USAGE") || pathKeys.Contains("TEMPDB_LOG_USAGE"))
                    await Time("CollectTempDbBreakdown", () => CollectTempDbBreakdown(finding, context, byLogUsage: string.Equals(finding.RootFactKey, "TEMPDB_LOG_USAGE", StringComparison.Ordinal)));

                if (pathKeys.Contains("MEMORY_GRANT_PENDING"))
                    await Time("CollectPendingGrants", () => CollectPendingGrants(finding, context));

                if (pathKeys.Any(k => k.StartsWith("BAD_ACTOR_", StringComparison.OrdinalIgnoreCase)))
                    await Time("CollectBadActorDetail", () => CollectBadActorDetail(finding, context));

                if (pathKeys.Contains("PARAMETER_SENSITIVITY"))
                    await Time("CollectParameterSensitiveQueries", () => CollectParameterSensitiveQueries(finding, context));

                if (pathKeys.Contains("PLAN_REGRESSION"))
                {
                    /* #6267: the queries whose timeouts or errors rose go in alongside the cost offenders; a fact raised by
                       failures alone has no cost offender to list. */
                    PlanRegressionFailureRule.AddDrillDown(finding.DrillDown!, context);
                    if (!PlanRegressionFailureRule.RaisedByFailuresAlone(context))
                        await Time("CollectRegressedQueries", () => CollectRegressedQueries(finding, context));
                }

                // Plan analysis: for findings with top queries, analyze their cached plans
                if (planRead is not null)
                {
                    /* #11246: the pass started this read before the enrichers above; its time is under its own name in the timer. */
                    if (await planRead is { } block)
                        finding.DrillDown!["plan_analysis"] = block;
                }
                else
                {
                    await Time("CollectPlanAnalysis", () => CollectPlanAnalysis(finding, context));
                }

                // Remove empty drill-down dictionaries
                if (finding.DrillDown.Count == 0)
                    finding.DrillDown = null;
            }
            catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
            {
                AppLogger.Error("DrillDownCollector",
                    $"Drill-down failed for {finding.StoryPath}: {ex.GetType().Name}: {ex.Message}");
                // Don't null out — keep whatever was collected before the error
            }
        }
    }

    private static void CollectPlanNodes(PlanNode node, List<PlanNode> nodes)
    {
        nodes.Add(node);
        foreach (var child in node.Children)
            CollectPlanNodes(child, nodes);
    }

}
