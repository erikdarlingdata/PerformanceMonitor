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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// Enriches findings with drill-down data from Darling's Postgres store — Lite's
/// <c>DrillDownCollector</c> ported method-for-method (Phase-5 analysis slice AN3): the same
/// enrichment dispatch (story-path keys → collectors, the D7/WS3/WS4 cheap-config drill-downs
/// running below the 0.5 display gate, the expensive collectors behind it), the same drill-down
/// dictionary keys and row shapes, the same per-finding catch-and-keep error posture, and the
/// same partial-file split (Blocking / Config / Plans / Queries / Storage). Lite's analysis SQL
/// was deliberately written in the PG-shared dialect and the V4 passthrough <c>v_&lt;table&gt;</c>
/// views exist so these queries can run VERBATIM, and most do. Where a query differs from Lite's, its own
/// comment says why (for example, the parameter-sensitivity drill-down resolves statement text in a second
/// read by digest).
///
/// <para>
/// The documented PG-port deviations that do not touch a query's text (the PgFactCollector
/// AN2a conventions):
/// <list type="bullet">
/// <item><description>/* PG port: Lite wraps every read in <c>_duckDb.AcquireReadLock()</c> —
/// DuckDB is a single-writer embedded file and Lite serializes readers against the writer.
/// Postgres is MVCC; no read lock exists or is needed, so the lock line is dropped from every
/// method. */</description></item>
/// <item><description>/* PG port: parameters bind positionally as <c>$N</c> exactly like Lite's
/// DuckDB SQL already did, via Npgsql's positional <c>AddWithValue</c>; every
/// <see cref="DateTime"/> is bound naive-UTC Kind-Unspecified — the PgCollectorRowWriter
/// discipline, because Npgsql 6+ maps Kind-Utc to <c>timestamptz</c> and rejects it against the
/// store's naive <c>timestamp</c> columns. AnalysisContext times are used as-is (host-UTC window
/// semantics — no offset math). */</description></item>
/// <item><description>/* PG port: Lite logs enrichment failures through its static
/// <c>AppLogger</c>; Darling injects an optional <see cref="ILogger"/> (the PgFindingStore
/// convention) — same message, same don't-null-out posture. */</description></item>
/// <item><description>/* PG port: the SQL moves from inline literals to <c>public const</c>
/// fields (text unchanged) so Darling.Tests can pin the dialect ungated — the
/// PgFindingStore/PgFactCollector convention. */</description></item>
/// </list>
/// No query uses <c>NOW()</c>/<c>CURRENT_TIMESTAMP</c> (every window bound is a parameter), no
/// <c>QUALIFY</c> appears, and the one <c>any_value()</c> use (the plan-regression drill-down,
/// same as the fact collector's plan-regression detector) is standard SQL:2023, in Postgres
/// since 16 (the product's minimum PG is 16) — all pinned by the AN3 tests.
/// </para>
/// </summary>
public sealed partial class PgDrillDownCollector : IDrillDownCollector
{
    private readonly NpgsqlDataSource _postgres;
    private readonly IPlanFetcher? _planFetcher;
    private readonly ILogger? _logger;

    /// <summary>
    /// #4535: the plan analyzer's per-rule config (darling.json's optional "analyzer" section).
    /// Same optional-and-defaulted pattern as <see cref="_planFetcher"/>/<see cref="_logger"/>: a
    /// caller that constructs this collector without one gets <c>AnalyzerConfig.Default</c> —
    /// today's behavior, byte-for-byte.
    /// </summary>
    private readonly PerformanceMonitor.PlanAnalysis.AnalyzerConfig _analyzerConfig;

    public PgDrillDownCollector(
        NpgsqlDataSource postgres,
        IPlanFetcher? planFetcher = null,
        ILogger? logger = null,
        PerformanceMonitor.PlanAnalysis.AnalyzerConfig? analyzerConfig = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _planFetcher = planFetcher;
        _logger = logger;
        _analyzerConfig = analyzerConfig ?? PerformanceMonitor.PlanAnalysis.AnalyzerConfig.Default;
    }

    /// <summary>
    /// #3648: the same per-plan <c>max_dop</c> provenance as <see cref="TopCpuQueriesSql"/> (see the essay there). This
    /// read is one hash, unfiltered by CPU spent, so the newest-plan tie-break (compile time, then CPU spent) is what
    /// separates a stale parallel plan still sitting in the cache from the serial one doing the work at the same
    /// <c>collection_time</c>. The text is <see cref="DrillDownSql.BadActorDetail"/>, the one read both apps run, with one
    /// change (#11735): the text pick, the greatest <c>query_text</c> among the pair's rows at its newest time, compares
    /// <c>COLLATE "C"</c> so a tie at that time goes to the greatest text in code point order (UTF-8 byte order), as DuckDB's
    /// <c>MAX</c> does for Lite, and not in the order of the database's collation. DuckDB has no <c>"C"</c> collation, which is
    /// why the shared text cannot carry it. A static field, declared here before <see cref="AllSql"/> because static
    /// initializers of a partial class run in textual order within one file and in no defined order across files.
    /// <para>#8317: <c>$5</c> is the finding's database, so when one hash runs in several databases the row
    /// described is the one the fact was scored on. A finding that carries no database sends an empty
    /// <c>$5</c> and gets the database that spent the most CPU on the hash.</para>
    /// </summary>
    public static readonly string BadActorDetailSql = WithCodePointTextPick(DrillDownSql.BadActorDetail);

    /// <summary>
    /// #11246: <see cref="DrillDownSql.TopCpuQueries"/> with <c>COLLATE "C"</c> on both text picks, for the same reason and in the same place as
    /// <see cref="BadActorDetailSql"/>: a tie at the group's newest <c>collection_time</c> goes to the greatest text in code point order, as Lite's
    /// read does, and not in the order of the database's collation. Declared here, before <see cref="AllSql"/>, for the initializer order noted there.
    /// </summary>
    private static readonly string TopCpuQueriesText = WithCodePointTopCpuTextPick(DrillDownSql.TopCpuQueries);

    private static string WithCodePointTopCpuTextPick(string shared)
    {
        const string from = "SELECT MAX(v.query_text)";
        if (shared.Split(from).Length != 3)
            throw new InvalidOperationException("The shared top CPU text changed: it no longer has exactly two text picks spelled '" + from + "', so the code point collation cannot be added.");
        return shared.Replace(from, "SELECT MAX(v.query_text COLLATE \"C\")", StringComparison.Ordinal);
    }

    private static string WithCodePointTextPick(string shared)
    {
        const string from = "MAX(CASE WHEN collection_time = newest_time THEN query_text END)";
        if (!shared.Contains(from, StringComparison.Ordinal))
            throw new InvalidOperationException("The shared bad actor detail text changed: its text pick is no longer '" + from + "', so the code point collation cannot be added.");
        return shared.Replace(from, "MAX(CASE WHEN collection_time = newest_time THEN query_text END COLLATE \"C\")", StringComparison.Ordinal);
    }

    /// <summary>
    /// Every query this collector executes, for the ungated dialect/hygiene pins in
    /// Darling.Tests (no QUALIFY, no bare NOW()/CURRENT_TIMESTAMP, no read_parquet, $N
    /// positional parameters only, and every FROM/JOIN target resolves to a V4 passthrough
    /// view or a V1/V2 table). The reconstructed-chain query shares the
    /// <see cref="PgBlockingPairRowQuery"/> fragments with the fact collector, so the pair-row
    /// column order and the SPID-0 phantom filter cannot drift between the two consumers.
    /// </summary>
    public static IReadOnlyList<string> AllSql { get; } = new[]
    {
        TopDeadlocksSql,
        TopBlockingChainsSql,
        ReconstructedChainsSql,
        LockModeBreakdownSql,
        ConfigIssuesSql,
        RcsiWaitsSql,
        RcsiDeadlocksSql,
        PlanHandleLookupSql,
        PlanAdvisoryXmlSql,
        SpikePeakSql,
        QueriesAtSpikeSql,
        TopCpuQueriesSql,
        TopSpillingQueriesSql,
        ParameterSensitiveSql,
        ParameterSensitiveTextSql,
        RegressedQueriesSql,
        RegressedQueriesTableSql,
        RegressedQueriesDailySql,
        BadActorDetailSql,
        PendingGrantsSql,
        FileLatencyBreakdownSql,
        AutogrowthPercentFilesSql,
        TempDbBreakdownSql,
        TempDbLogBreakdownSql,
        PgTempDbFileSetupReader.FilesSql
    };

    /// <summary>
    /// Enriches each finding's DrillDown dictionary based on its story path.
    /// </summary>
    public Task EnrichFindingsAsync(List<AnalysisFinding> findings, AnalysisContext context) =>
        EnrichEachAsync(findings, context, EnrichFindingAsync);

    /// <summary>
    /// Runs the drill-down of each finding and stops at the pass's <see cref="AnalysisContext.DrillDownDeadline"/> when it
    /// carries one (#9879). Over a long window one finding's drill-down reads can take longer than every stage before them.
    ///
    /// <para>With a deadline (an on-demand pass), each drill-down reads through a token that also ends at the deadline.
    /// One that has not finished when it fires is stopped and its finding keeps no drill-down: a drill-down stopped half
    /// way would build a remediation from half the rows. A finding not reached by then is not drilled. Either one is named
    /// in <see cref="AnalysisContext.DrillDownsLeftOutForTime"/> by its root fact key, in finding order, and the finding itself
    /// stays in the pass's answer. With no deadline (the scheduled pass) every drill-down runs to its end on the pass's token.</para>
    ///
    /// <para>#11353: a pass whose <see cref="AnalysisContext.FamilyParallelism"/> is above 1 (an on-demand pass) runs up to that
    /// many findings at once, at most <see cref="PgFactCollector.MaxFamilyParallelism"/>, taking the findings in order. A finding's
    /// enrichers still run one after another and each writes only its own <see cref="AnalysisFinding.DrillDown"/>, so the answer is
    /// the serial pass's. Width 1, the scheduled pass's, is the serial loop.</para>
    /// </summary>
    internal static async Task EnrichEachAsync(
        List<AnalysisFinding> findings, AnalysisContext context, Func<AnalysisFinding, AnalysisContext, Task> enrichOne)
    {
        var width = Math.Min(Math.Clamp(context.FamilyParallelism, 1, PgFactCollector.MaxFamilyParallelism), findings.Count);
        if (width <= 1)
        {
            foreach (var finding in findings)
            {
                if (!await EnrichOneUnderDeadlineAsync(finding, context, enrichOne))
                    context.DrillDownsLeftOutForTime.Add(finding.RootFactKey);
            }

            return;
        }

        /* Each worker takes the next finding in order. The left-out record is written after they end, in finding order, the
           one writer of it, so it does not depend on which finding a worker finished first. */
        var leftOut = new bool[findings.Count];
        var next = -1;
        async Task WorkAsync()
        {
            while (true)
            {
                var index = Interlocked.Increment(ref next);
                if (index >= findings.Count)
                    return;

                leftOut[index] = !await EnrichOneUnderDeadlineAsync(findings[index], context, enrichOne);
            }
        }

        await Task.WhenAll(Enumerable.Range(0, width).Select(_ => Task.Run(WorkAsync)));

        for (var i = 0; i < findings.Count; i++)
        {
            if (leftOut[i])
                context.DrillDownsLeftOutForTime.Add(findings[i].RootFactKey);
        }
    }

    /// <summary>
    /// One finding's drill-down under the stage deadline. False when the finding was left out: the deadline had fired before it
    /// started or stopped it, and it keeps no drill-down.
    /// </summary>
    private static async Task<bool> EnrichOneUnderDeadlineAsync(
        AnalysisFinding finding, AnalysisContext context, Func<AnalysisFinding, AnalysisContext, Task> enrichOne)
    {
        /* #2299: between findings is the natural abandon point. The per-finding catch deliberately does NOT swallow
           shutdown residue, so this throw (and any residue from a drill-down mid-read) unwinds the pass to the
           service's single Information line. */
        context.CancellationToken.ThrowIfCancellationRequested();

        var deadline = context.DrillDownDeadline;
        if (!deadline.CanBeCanceled)
        {
            await enrichOne(finding, context);
            return true;
        }

        if (await StageDeadline.RunAsync(context, () => enrichOne(finding, context), deadline))
            return true;

        finding.DrillDown = null;
        return false;
    }

    /// <summary>
    /// The drill-down of one finding. Its catch does not swallow a stop from the token the flow reads, so a stop of the
    /// pass or of the drill-down deadline (#9879) reaches <see cref="EnrichEachAsync"/>.
    /// </summary>
    private async Task EnrichFindingAsync(AnalysisFinding finding, AnalysisContext context)
    {
        try
        {
            finding.DrillDown = new Dictionary<string, object>();
            /* #3859: the finding's OWN typed keys, not a re-parse of its display string — see
               DrillDownCollector's twin of this line and AnalysisFinding.PathKeys for the six-site
               corruption surface this retired. Same keys, same order. */
            var pathKeys = finding.PathKeys.ToHashSet(StringComparer.Ordinal);

            /* D7: the config drill-down is a single cheap config-table read and is
               required to build config/RCSI/db-config advice, which legitimately scores
               below 0.5 (RCSI-off base severity is 0.3). Collect it regardless of the
               0.5 display gate. */
            if (pathKeys.Contains("DB_CONFIG"))
                await CollectConfigIssues(finding, context);

            /* WS3: the percent-autogrowth drill-down is a single cheap config-table read
               and is required to render the copy-paste MODIFY FILE fix for a
               FILE_AUTOGROWTH_PERCENT finding, which scores 0.3 (advisory). Collect it
               regardless of the 0.5 display gate, like the config drill-down above. */
            if (pathKeys.Contains("FILE_AUTOGROWTH_PERCENT"))
                await CollectAutogrowthPercentFiles(finding, context);

            /* #8883: the tempdb file list is one cheap read of the newest collection and renders the TEMPDB_FILE_SETUP
               finding, which scores 0.3 (advisory). Collect it regardless of the 0.5 display gate. */
            if (pathKeys.Contains("TEMPDB_FILE_SETUP"))
                await CollectTempDbSetupFiles(finding, context);

            /* WS4: re-parse the top collected query plans to render the specific missing
               indexes / warnings for a MISSING_INDEX or PLAN_WARNING finding, which scores 0.4
               (advisory). Run regardless of the 0.5 display gate, like the config drill-downs
               above — the fact carries only counts, so the strings live here. */
            if (pathKeys.Contains("MISSING_INDEX") || pathKeys.Contains("PLAN_WARNING"))
                await CollectPlanAdvisoryDetail(finding, context, pathKeys);

            // Below the 0.5 display gate, only the cheap config drill-down above runs;
            // the expensive collectors (plan fetches, multi-row reads) are skipped.
            if (finding.Severity < 0.5)
            {
                if (finding.DrillDown.Count == 0)
                    finding.DrillDown = null;
                return;
            }

            if (pathKeys.Contains("DEADLOCKS"))
                await CollectTopDeadlocks(finding, context);

            if (pathKeys.Contains("BLOCKING_EVENTS"))
                await CollectTopBlockingChains(finding, context);

            if (pathKeys.Contains("BLOCKING_CHAIN"))
                await CollectReconstructedBlockingChains(finding, context);

            if (pathKeys.Contains("CPU_SPIKE"))
                await CollectQueriesAtSpike(finding, context);

            if (pathKeys.Contains("CPU_SQL_PERCENT") || pathKeys.Contains("CPU_SPIKE"))
                await CollectTopCpuQueries(finding, context);

            if (pathKeys.Contains("QUERY_SPILLS"))
                await CollectTopSpillingQueries(finding, context);

            if (pathKeys.Contains("IO_READ_LATENCY_MS") || pathKeys.Contains("IO_WRITE_LATENCY_MS"))
                await CollectFileLatencyBreakdown(finding, context);

            if (pathKeys.Contains("LCK") || pathKeys.Contains("LCK_M_S") || pathKeys.Contains("LCK_M_IS"))
                await CollectLockModeBreakdown(finding, context);

            if (pathKeys.Contains("TEMPDB_USAGE") || pathKeys.Contains("TEMPDB_LOG_USAGE"))
                await CollectTempDbBreakdown(finding, context, byLogUsage: string.Equals(finding.RootFactKey, "TEMPDB_LOG_USAGE", StringComparison.Ordinal));

            if (pathKeys.Contains("MEMORY_GRANT_PENDING"))
                await CollectPendingGrants(finding, context);

            if (pathKeys.Any(k => k.StartsWith("BAD_ACTOR_", StringComparison.OrdinalIgnoreCase)))
                await CollectBadActorDetail(finding, context);

            if (pathKeys.Contains("PARAMETER_SENSITIVITY"))
                await CollectParameterSensitiveQueries(finding, context);

            if (pathKeys.Contains("PLAN_REGRESSION"))
            {
                /* #6267: the queries whose timeouts or errors rose go in alongside the cost offenders; a fact raised by
                   failures alone has no cost offender to list. */
                PlanRegressionFailureRule.AddDrillDown(finding.DrillDown!, context);
                if (!PlanRegressionFailureRule.RaisedByFailuresAlone(context))
                    await CollectRegressedQueries(finding, context);
            }

            // Plan analysis: for findings with top queries, analyze their cached plans
            await CollectPlanAnalysis(finding, context);

            // Remove empty drill-down dictionaries
            if (finding.DrillDown.Count == 0)
                finding.DrillDown = null;
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            _logger?.LogError("[PgDrillDownCollector] Drill-down failed for {StoryPath}: {ExceptionType}: {Message}",
                finding.StoryPath, ex.GetType().Name, ex.Message);
            // Don't null out — keep whatever was collected before the error
        }
    }

    private static void CollectPlanNodes(PlanNode node, List<PlanNode> nodes)
    {
        nodes.Add(node);
        foreach (var child in node.Children)
            CollectPlanNodes(child, nodes);
    }

    /// <summary>Kind-Unspecified for parameter binds — Npgsql 6+ rejects Kind-Utc against
    /// <c>timestamp</c> (the PgCollectorRowWriter / PgFactCollector discipline).</summary>
    private static DateTime AsNaive(DateTime value) =>
        DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
