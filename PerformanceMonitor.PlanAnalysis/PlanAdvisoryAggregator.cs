using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// Parses already-collected query-plan XML with <see cref="ShowPlanParser"/> + <see cref="PlanAnalyzer"/> and aggregates
/// the missing indexes and actionable warnings across a set of plans, for both apps' fact collectors and drill-down
/// enrichers. A plan that fails to parse is skipped.
/// </summary>
public static class PlanAdvisoryAggregator
{
    /// <summary>Aggregate counts for the facts (Fact.Metadata is numeric only).</summary>
    public readonly record struct Summary(
        int MissingIndexCount,
        double MaxImpact,
        int WarningCount,
        int CriticalCount);

    /// <summary>The deduped detail for the drill-down (the specific indexes + warnings).</summary>
    public readonly record struct Details(
        List<MissingIndexRequest> MissingIndexes,
        List<PlanWarning> Warnings);

    /// <summary>One suggested index and every statement that asked for it, the one with the highest impact first.</summary>
    public sealed record MissingIndexRequest(MissingIndex Index, IReadOnlyList<RequestingStatement> Statements);

    /// <summary>
    /// A statement that asked for an index. <paramref name="QueryHash"/> is in the form the stores hold
    /// (<see cref="QueryHashIdentity.CanonicalKey"/>), null when the plan does not give one.
    /// </summary>
    public sealed record RequestingStatement(string? QueryHash, string StatementText);

    /// <summary>Parses the plans and returns aggregate counts for the WS4 facts.</summary>
    public static Summary Summarize(IEnumerable<string> planXmls) =>
        SummarizeCancellable(planXmls, CancellationToken.None);

    /// <summary>Cancellable form of <see cref="Summarize(IEnumerable{string})"/>.</summary>
    public static Summary SummarizeCancellable(IEnumerable<string> planXmls, CancellationToken cancellationToken) =>
        SummarizeCancellable(planXmls, config: null, cancellationToken);

    /// <summary>
    /// #4535: the config-aware form. A disabled rule's findings never appear in <see cref="Summary.WarningCount"/> or
    /// <see cref="Summary.CriticalCount"/>, and a severity override is reflected in the latter. Null
    /// <paramref name="config"/> behaves like the overload above.
    /// </summary>
    public static Summary SummarizeCancellable(IEnumerable<string> planXmls, AnalyzerConfig? config, CancellationToken cancellationToken)
    {
        return Summarize(ExtractCancellable(planXmls, config, cancellationToken));
    }

    /// <summary>The counts of details already extracted.</summary>
    public static Summary Summarize(Details details)
    {
        var maxImpact = details.MissingIndexes.Count > 0
            ? details.MissingIndexes.Max(i => i.Index.Impact)
            : 0.0;
        var criticalCount = details.Warnings.Count(w => w.Severity == PlanWarningSeverity.Critical);
        return new Summary(details.MissingIndexes.Count, maxImpact, details.Warnings.Count, criticalCount);
    }

    /// <summary>
    /// Parses the plans and returns the deduped missing indexes (keyed on database.schema.table + the CREATE text, keeping the
    /// highest-impact duplicate and the statements of all of them) and all actionable warnings across the set.
    /// </summary>
    public static Details Extract(IEnumerable<string> planXmls) =>
        ExtractCancellable(planXmls, CancellationToken.None);

    /// <summary>Cancellable form of <see cref="Extract(IEnumerable{string})"/>.</summary>
    public static Details ExtractCancellable(IEnumerable<string> planXmls, CancellationToken cancellationToken) =>
        ExtractCancellable(planXmls, config: null, serverMetadata: null, cancellationToken);

    /// <summary>
    /// #4535: the config-aware form <see cref="SummarizeCancellable(IEnumerable{string}, AnalyzerConfig?, CancellationToken)"/>
    /// delegates to. Passes <paramref name="config"/> to <see cref="PlanAnalysisPipeline.Run(ParsedPlan, AnalyzerConfig?, ServerMetadata?, CancellationToken)"/>
    /// for every plan, so a disabled rule drops out of <c>plan.AllWarnings</c> and an override is applied to
    /// <c>PlanWarning.Severity</c>.
    /// </summary>
    public static Details ExtractCancellable(IEnumerable<string> planXmls, AnalyzerConfig? config, CancellationToken cancellationToken) =>
        ExtractCancellable(planXmls, config, serverMetadata: null, cancellationToken);

    /// <summary>
    /// #4530: the <see cref="ServerMetadata"/> overload. The drill-down callers pass the resolved server's
    /// metadata so rule 38 can see the edition/MAXDOP; the other overload forwards <c>null</c>.
    /// </summary>
    public static Details ExtractCancellable(IEnumerable<string> planXmls, ServerMetadata? serverMetadata, CancellationToken cancellationToken) =>
        ExtractCancellable(planXmls, config: null, serverMetadata, cancellationToken);

    /// <summary>
    /// #4535/#4530: passes both <paramref name="config"/> and <paramref name="serverMetadata"/> to
    /// <see cref="PlanAnalysisPipeline.Run(ParsedPlan, AnalyzerConfig?, ServerMetadata?, CancellationToken)"/> for every plan.
    /// </summary>
    public static Details ExtractCancellable(IEnumerable<string> planXmls, AnalyzerConfig? config, ServerMetadata? serverMetadata, CancellationToken cancellationToken)
    {
        var byKey = new Dictionary<string, (MissingIndex Index, List<RequestingStatement> Statements)>(StringComparer.OrdinalIgnoreCase);
        var warnings = new List<PlanWarning>();

        foreach (var xml in planXmls)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (string.IsNullOrWhiteSpace(xml))
                continue;

            ParsedPlan plan;
            try
            {
                plan = ShowPlanParser.Parse(xml, cancellationToken);
                PlanAnalysisPipeline.Run(plan, config, serverMetadata, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                continue; // malformed / unsupported plan XML — skip, keep the rest
            }

            // #4551: a refused or exception-terminated plan carries whatever parsed before the
            // failure (partial statements/warnings). Skip it exactly like the catch above does,
            // so a partial parse never contributes partial counts to the aggregate.
            if (plan.ParseError != null)
                continue;

            foreach (var statement in PlanStatements.EnumerateAll(plan))
            {
                var asking = new RequestingStatement(QueryHashIdentity.CanonicalKey(statement.QueryHash), statement.StatementText);
                foreach (var idx in statement.MissingIndexes)
                {
                    var key = $"{idx.Database}.{idx.Schema}.{idx.Table}|{idx.CreateStatement}";
                    if (!byKey.TryGetValue(key, out var existing))
                    {
                        byKey[key] = (idx, [asking]);
                        continue;
                    }

                    var stronger = idx.Impact > existing.Index.Impact;
                    var known = existing.Statements.FindIndex(s =>
                        asking.QueryHash is null ? s == asking : s.QueryHash == asking.QueryHash);
                    if (stronger && known >= 0)
                        existing.Statements.RemoveAt(known);
                    if (stronger)
                        existing.Statements.Insert(0, asking);
                    else if (known < 0)
                        existing.Statements.Add(asking);

                    if (stronger)
                        byKey[key] = (idx, existing.Statements);
                }
            }

            /* #11029: the analyzer's own "Analysis Checks Skipped" note (rule 40, Info) says its time limit cut a check
               short, which depends on how busy the machine was when the plan was analyzed, not on the plan. Counted as a
               warning, one plan read twice came out one warning apart (4 against 3 for three plans that raise one each
               when the first read was slow). The note stays on the statement for the plan viewer. The aggregate counts
               and lists the plan's own warnings. */
            warnings.AddRange(plan.AllWarnings.Where(w => w.WarningType != PlanAnalyzer.SkippedChecksWarningType));
        }

        return new Details(byKey.Values.Select(v => new MissingIndexRequest(v.Index, v.Statements)).ToList(), warnings);
    }
}
