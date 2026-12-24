/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// #4546: the one place a parsed plan is analyzed and scored, so <see cref="BenefitScorer.Score"/> always runs right
/// after the analyzer. Skips a plan with no statements, as PerformanceStudio's <c>PlanAnalysisPipeline</c> does, and a
/// plan that failed to parse (#4551): <see cref="ParsedPlan.ParseError"/> is set and whatever parsed before the failure
/// is partial.
/// </summary>
public static class PlanAnalysisPipeline
{
    public static ParsedPlan Run(ParsedPlan plan) =>
        Run(plan, CancellationToken.None);

    /// <summary>
    /// #4512: the token flows into the analyzer and the scorer, with a check between stages and inside their
    /// per-statement walks, so a cancel stops the pipeline before the next stage.
    /// </summary>
    public static ParsedPlan Run(ParsedPlan plan, CancellationToken cancellationToken) =>
        Run(plan, null, null, cancellationToken);

    /// <summary>
    /// #4535: the config/serverMetadata overload, mirroring erikdarlingdata/PerformanceStudio dev (85492a1)
    /// <c>src/PlanViewer.Core/Services/PlanAnalysisPipeline.cs:52-72</c>. The other overloads forward nulls, which
    /// <see cref="PlanAnalyzer.Analyze"/> treats as <see cref="AnalyzerConfig.Default"/>.
    /// </summary>
    public static ParsedPlan Run(
        ParsedPlan plan,
        AnalyzerConfig? config,
        ServerMetadata? serverMetadata,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (!string.IsNullOrWhiteSpace(plan.ParseError))
            return plan;

        if (!plan.Batches.SelectMany(batch => batch.Statements).Any())
            return plan;

        PlanAnalyzer.Analyze(plan, config, serverMetadata, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        BenefitScorer.Score(plan, cancellationToken);
        return plan;
    }

    /// <summary>
    /// Parses <paramref name="xml"/> on the async path (<see cref="ShowPlanParser.ParseAsync"/>, the same dedicated-thread
    /// parse and <see cref="ShowPlanParser.MaxParseCharacters"/> check as <see cref="ShowPlanParser.Parse"/>), then runs
    /// the pipeline of <see cref="Run"/>.
    /// </summary>
    public static async Task<ParsedPlan> RunAsync(string xml, CancellationToken cancellationToken)
    {
        var plan = await ShowPlanParser.ParseAsync(xml, cancellationToken).ConfigureAwait(false);
        return Run(plan, cancellationToken);
    }
}
