/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The v3 plumbing of #3691 (the #3715 / #3737 shape, third time): the plan, kernel and memory families exist as
/// vocabulary plus INERT stubs, every shared switch has its delegating arm, and nothing a PostgreSQL operator sees
/// has changed. Each pin here is what the content lanes (27 plans, 28 kernel, 32 memory; 29 and 30 on existing
/// files) build on and must not discover otherwise at CI: the names, the folds, the deviation-scored membership,
/// the config-advisory root, the tool rows, the marker in every stub file, and the two anomaly hooks declared in the
/// root so no content lane edits the anomaly partial. When a lane fills its family it moves ITS lines here from the
/// inert shape to the filled one (as <c>PgTargetBetweenWavesV2Tests</c> did for lane 17) and says so.
/// </summary>
public sealed class PgTargetV3PlumbingTests
{
    [Fact]
    public void TheV3Vocabulary_IsDeclaredOnce_FoldsItsAnomalies_AndRootsTheCompositionCheckAsAnAdvisory()
    {
        Assert.Equal("pg_plans", PgTargetSources.PlansSource);
        Assert.Equal("pg_kernel", PgTargetSources.KernelSource);
        Assert.Equal("pg_memory", PgTargetSources.MemorySource);
        foreach (var source in new[] { PgTargetSources.PlansSource, PgTargetSources.KernelSource, PgTargetSources.MemorySource })
        {
            Assert.Contains(source, PgTargetSources.All);
            Assert.Contains(source, FactScorer.KnownSources);
        }

        Assert.Equal("PG_PLAN_REGRESSION", PgTargetFactKeys.PlanRegression);
        Assert.Equal("PG_PARAMETER_SENSITIVITY", PgTargetFactKeys.ParameterSensitivity);
        Assert.Equal("PG_SEQ_SCAN_ADVISORY", PgTargetFactKeys.SeqScanAdvisory);
        Assert.Equal("ANOMALY_PG_PLAN_REGRESSION", PgTargetFactKeys.AnomalyPlanRegression);
        Assert.Equal("PG_CPU_BURN_CORES", PgTargetFactKeys.CpuBurnCores);
        Assert.Equal("PG_CPU_DECOMPOSITION", PgTargetFactKeys.CpuDecomposition);
        Assert.Equal("ANOMALY_PG_CPU_BURN", PgTargetFactKeys.AnomalyCpuBurn);
        Assert.Equal("CONFIG_PG_MEMORY_OVERCOMMIT", PgTargetFactKeys.ConfigMemoryOvercommit);
        Assert.Equal("PG_HOST_MEMORY_PRESSURE", PgTargetFactKeys.HostMemoryPressure);
        Assert.Equal("pg_statement_mean_ms", MetricNames.PgStatementMeanMs);
        Assert.Equal("pg_cpu_burn_cores", MetricNames.PgCpuBurnCores);

        /* The folds: each anomaly onto the regular fact that names what it deviates from. */
        Assert.Equal(new[] { PgTargetFactKeys.PlanRegression }, PgTargetFactKeys.AnomalyToFamilies[PgTargetFactKeys.AnomalyPlanRegression]);
        /* + the decomposition since the third between-waves batch of #3691: the cores fact is base 0, so the fold needed a
           positive-base parent to land on (pinned with the reason in PgTargetBetweenWavesV3Tests). */
        Assert.Equal(new[] { PgTargetFactKeys.CpuBurnCores, PgTargetFactKeys.CpuDecomposition }, PgTargetFactKeys.AnomalyToFamilies[PgTargetFactKeys.AnomalyCpuBurn]);
        foreach (var anomaly in new[] { PgTargetFactKeys.AnomalyPlanRegression, PgTargetFactKeys.AnomalyCpuBurn })
        {
            Assert.True(PgTargetScorer.IsDeviationScoredAnomalyKey(anomaly));
            Assert.False(PgTargetScorer.IsPgRatioAnomalyKey(anomaly));
        }

        /* D5: the §4b composition check is a convention reading and roots at the advisory base; the measured pressure
           fact beside it is not a config root. No max_wal_size-vs-disk key exists — disk free is not collected. */
        Assert.True(PgTargetFactKeys.IsConfigAdvisoryRoot(PgTargetFactKeys.ConfigMemoryOvercommit));
        Assert.False(PgTargetFactKeys.IsConfigAdvisoryRoot(PgTargetFactKeys.HostMemoryPressure));
        Assert.DoesNotContain(
            typeof(PgTargetFactKeys).GetFields().Where(f => f.IsLiteral).Select(f => (string)f.GetRawConstantValue()!),
            v => v.Contains("WAL_SIZE_VS_DISK", StringComparison.Ordinal) || v.Contains("DISK_FREE", StringComparison.Ordinal));
    }

    /// <summary>
    /// What this test still pins, now that every v3 family is filled (renamed by the third between-waves batch, #3800:
    /// it was "…AreInertThroughEverySharedEntryPoint_UntilTheirLanesLand", a name whose inert set had emptied). Three
    /// contracts remain: a BARE fact under each filled key self-gates to base 0 and composes the family's own block
    /// (never null), so a key can be declared without emitting; the plan / kernel / memory families are served by the
    /// PostgreSQL provider and graph only (the SQL Server provider knows none of their metrics; no anomaly has an
    /// edge); and the memory composition check is routed BY NAME ahead of the <c>CONFIG_PG_</c> prefix arms in both
    /// root dispatchers. The inert loop that stood here is retired (see the comment in the body). Lane 27 filled the
    /// plan family's regression, sensitivity and anomaly arms: a BARE fact under those
    /// keys (no graded metadata) still scores 0 — the family self-gates on its own keys — and its advice, edges and
    /// baseline are pinned in <c>PgTargetPlanTests</c>; lane 30 filled <c>PG_SEQ_SCAN_ADVISORY</c> in the same family
    /// (pinned in <c>PgTargetSeqScanTests</c>), so it is in the filled loop too — a bare fact carries no pair and grades 0.
    /// Lane 28 filled the kernel family: its two keys, its anomaly and its metric left the inert loop too (their live
    /// shapes are pinned in <c>PgTargetKernelTests</c>); the kernel proxy is base 0 by design and the split is 0.4, so the
    /// filled-family check below asserts the filled shape, not inertness.
    /// </summary>
    [Fact]
    public void TheV3Families_AreFilled_SelfGateOnBareFacts_AndRouteTheMemoryCheckByNameAheadOfThePrefixArms()
    {
        /* Lane 27's and lane 30's filled keys: a bare fact scores 0 (self-gated) and composes the family's static block, not null. */
        var filled = new[] { PgTargetFactKeys.PlanRegression, PgTargetFactKeys.ParameterSensitivity, PgTargetFactKeys.SeqScanAdvisory }
            .Select(k => new Fact { Source = PgTargetSources.PlansSource, Key = k, Value = 42, ServerId = 1 })
            .ToList();
        new FactScorer().ScoreAll(filled);
        foreach (var fact in filled)
        {
            Assert.Equal(0.0, fact.BaseSeverity);
            Assert.NotNull(PgTargetAdvice.Compose(fact.Key, filled.ToFactLookup()));
            Assert.NotNull(FactAdvice.GetForFactKey(fact.Key));
            Assert.NotEmpty(PgTargetToolRecommendations.GetForKey(fact.Key)!);
        }
        Assert.NotNull(FactAdvice.GetForFactKey(PgTargetFactKeys.AnomalyPlanRegression));
        Assert.Single(new PgTargetRelationshipGraph().GetAllEdges(PgTargetFactKeys.AnomalyPlanRegression));
        Assert.NotNull(PgTargetBaselineProvider.GetPgTargetBaselineQuery(MetricNames.PgStatementMeanMs));
        Assert.Null(PgBaselineProvider.GetBaselineQuery(MetricNames.PgStatementMeanMs));

        /* The stub-inert loop that stood here — a bare fact of each unfilled v3 key scoring 0 with no amplifier, null
           advice, no edge — is RETIRED: lanes 27, 28, 30 and 32 have filled every v3 family, so its set is empty, and a
           test asserting over an empty set proves nothing. What remains below is the filled-shape half of the same
           contract, one clause per lane, each family's full pins in its own class. */
        var graph = new PgTargetRelationshipGraph();
        /* Lane 32's memory family is filled: both keys compose their own block, the sum roots at the advisory base on the
           arithmetic alone and its edges live on HostMemory.cs — PgTargetMemoryTests holds the pins; here only that the
           stub-inert loop above no longer names them. */
        Assert.NotNull(PgTargetAdvice.Static(PgTargetFactKeys.ConfigMemoryOvercommit));
        Assert.NotNull(PgTargetAdvice.Static(PgTargetFactKeys.HostMemoryPressure));
        Assert.NotEmpty(new PgTargetRelationshipGraph().GetAllEdges(PgTargetFactKeys.HostMemoryPressure));
        /* Lane 28's kernel family is filled too: the anomaly composes its own block, the proxy's edges live on the
           decomposition (not on the anomaly — no anomaly has an edge), and the metric is served by the PostgreSQL provider
           only. No v3 anomaly or metric is a stub any longer. */
        Assert.NotNull(FactAdvice.GetForFactKey(PgTargetFactKeys.AnomalyCpuBurn));
        Assert.Empty(graph.GetAllEdges(PgTargetFactKeys.AnomalyCpuBurn));
        Assert.NotEmpty(graph.GetAllEdges(PgTargetFactKeys.CpuDecomposition));
        Assert.NotNull(PgTargetBaselineProvider.GetPgTargetBaselineQuery(MetricNames.PgCpuBurnCores));
        Assert.Null(PgBaselineProvider.GetBaselineQuery(MetricNames.PgCpuBurnCores));

        /* The tool rows name only registered reads (PgTargetMcpSurfaceTests proves registration); the plan read is
           get_pg_plans, and the host-memory columns ride pg_cpu_utilization's row (V136, no pg_host_memory table), so
           the pressure fact's first read is the capacity read. */
        Assert.Equal(new[] { "get_pg_plans", "get_pg_top_queries", "get_pg_query_duration_trend" }, PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.AnomalyPlanRegression)!.Select(r => r.Tool));
        Assert.Equal(new[] { "get_pg_kernel_stats", "get_pg_top_queries", "get_pg_extensions" }, PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.AnomalyCpuBurn)!.Select(r => r.Tool));
        Assert.Equal("get_pg_server_config", PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.ConfigMemoryOvercommit)![0].Tool);
        Assert.Equal("get_pg_cpu_utilization", PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.HostMemoryPressure)![0].Tool);
    }

    /// <summary>
    /// The collector emits the plan, kernel and memory families after the blocking family, so a v3 fact composed at
    /// collect time can read every earlier family's facts by key.
    /// </summary>
    [Fact]
    public void TheCollector_EmitsThePlanKernelAndMemoryFamilies_AfterTheBlockingFamily()
    {
        /* The collector emits the three families LAST, after the blocking family, so a v3 fact composed at collect time
           can read every earlier family's facts by key (the memory arithmetic reads the config knobs; the plan facts
           name lane 7's bad actors). */
        var collector = CSharpSourceWalker.StripCommentsAndStrings(RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Analysis", "PgTargetFactCollector.cs"));
        var blocking = collector.IndexOf("await CollectBlockingFactsAsync(context, facts);", StringComparison.Ordinal);
        Assert.True(blocking > 0);
        foreach (var call in new[] { "await CollectPlanFactsAsync(context, facts);", "await CollectKernelFactsAsync(context, facts);", "await CollectMemoryFactsAsync(context, facts);" })
            Assert.True(collector.IndexOf(call, StringComparison.Ordinal) > blocking, call + " must follow the blocking family");
    }
}
