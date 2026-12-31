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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// Parses a query plan, runs the analyzer, and serializes a structured JSON result for the MCP plan-analysis tools.
/// Shared by Lite and Dashboard. The per-app tool wrappers that fetch the plan XML stay app-specific.
/// </summary>
public static class McpPlanAnalysisFormatter
{
    /// <summary>
    /// How many operators <c>top_operators</c> carries per statement (#3653 A15/A16). A fixed cut, published on every
    /// statement as <c>operators_cap</c> beside <c>operators_returned</c> / <c>total_operators</c> / <c>truncated</c>
    /// so it is never silent. Every node's warnings stay in <c>warnings</c>, uncut.
    /// </summary>
    public const int TopOperatorCap = 10;

    /// <summary>
    /// How many statistics <c>statistics_loaded</c> carries per statement (#8147), published beside
    /// <c>statistics_returned</c> / <c>total_statistics</c> / <c>statistics_truncated</c> so the cut is never silent.
    /// </summary>
    public const int StatisticsLoadedCap = 10;

    /// <summary>
    /// The <c>statistics_note</c> of a statement whose plan carries a QueryPlan but no OptimizerStatsUsage element
    /// (<c>statistics_status</c> = <c>not_in_plan</c>, #8147).
    /// </summary>
    public const string StatisticsNotInPlanNote = "This plan has no record of the statistics it loaded (SQL Server before 2017 / 2016 SP2, or a plan that loaded none), so their state at compile is unknown.";

    /// <summary>
    /// The two <c>top_operators</c> ranking bases, published per statement as <c>operators_ranked_by</c> (#3653). With runtime
    /// statistics each operator ranks by its OWN elapsed time (#7887, <see cref="PlanAnalyzer.GetOperatorOwnElapsedMs"/>), because
    /// a row-mode <c>ActualElapsedMs</c> is cumulative over its subtree. An exchange has no own time (#4690): its row has a null
    /// <c>self_elapsed_ms</c> and <see cref="ExchangeSelfElapsedNote"/>, and ranks last. An estimated plan ranks by cost share.
    /// </summary>
    public const string RankedBySelfElapsed = "self_elapsed_ms";

    /// <inheritdoc cref="RankedBySelfElapsed"/>
    public const string RankedByEstimatedCostPercent = "cost_percent (optimizer estimate)";

    /// <summary>
    /// What an exchange row's <c>self_elapsed_note</c> says in place of an own-time figure (#7887). A Gather,
    /// Distribute or Repartition Streams operator's elapsed time is spent waiting on the operators that feed and drain
    /// it, so ranking on it (#4690) would name the exchange as the expensive operator. Every other row carries this key
    /// as null.
    /// </summary>
    public const string ExchangeSelfElapsedNote = "exchange: its elapsed time is time spent waiting on the operators that feed and drain it, not work of its own, so it has no self_elapsed_ms and ranks after every operator that has one";

    /// <summary>
    /// What <c>missing_indexes[].impact</c> IS, published as <c>impact_basis</c> beside it (#3653 A15/A16): the showplan
    /// <c>MissingIndexGroup/@Impact</c>, the optimizer's estimate of the percent by which THIS statement's cost would
    /// fall. Not a share of server load or the batch, not measured, and two statements' impacts do not add.
    /// </summary>
    public const string MissingIndexImpactBasis = "estimated percent reduction of this statement's cost (showplan MissingIndexGroup/@Impact; optimizer estimate, statement-scoped, not additive)";

    /// <summary>
    /// The caveat every <c>missing_indexes[]</c> row carries (#3805). <c>FactAdvice.MissingIndexCaveat</c> duplicates it because
    /// <c>PerformanceMonitor.Analysis</c> references no project, and <c>McpPlanAnalysisEnvelopeTests</c> keeps them byte-identical.
    /// A request only corroborates a statement already measured slow: its impact is statement-scoped, and an index costs every
    /// write and can regress other plans. <c>create_statement</c> (<see cref="ShowPlanParser"/>) is delivered only with it.
    /// </summary>
    public const string MissingIndexCaveat = "Missing-index requests are weak evidence: uses are plan-cache-bounded and \"impact\" is one operator's estimated cost. A request corroborates a measured-slow plan; it never drives a finding. Any new index can regress other statements and adds write cost: test it.";

    /// <summary>
    /// #11919: the <c>query_hash</c> a statement reports. A collected row's hash wins when the caller has one
    /// (<paramref name="known"/>, null Value when the row has none). Otherwise the plan XML's hash, except that a hash
    /// equal to the statement's <c>query_plan_hash</c> is the plan hash in the query hash's place, so it reads null.
    /// </summary>
    internal static string? StatementQueryHash(PlanStatement statement, KnownQueryHash? known)
    {
        if (known != null)
            return string.IsNullOrWhiteSpace(known.Value) ? null : known.Value;
        return !string.IsNullOrEmpty(statement.QueryHash)
            && string.Equals(statement.QueryHash, statement.QueryPlanHash, StringComparison.OrdinalIgnoreCase)
                ? null
                : statement.QueryHash;
    }

    /// <summary>
    /// Parses plan XML, runs the analyzer, and builds a structured JSON result.
    /// </summary>
    public static string BuildAnalysisResult(
        string xml,
        string? serverName,
        string source,
        string? identifier,
        CancellationToken cancellationToken = default) =>
        BuildAnalysisResult(xml, serverName, source, identifier, config: null, serverMetadata: null, cancellationToken);

    /// <summary>
    /// #4535: the config-aware form. A rule the host's <c>analyzer</c> section disables never attaches its finding, so it
    /// drops out of warnings/critical_count. Null <paramref name="config"/> behaves like the overload above.
    /// </summary>
    public static string BuildAnalysisResult(
        string xml,
        string? serverName,
        string source,
        string? identifier,
        AnalyzerConfig? config,
        CancellationToken cancellationToken = default) =>
        BuildAnalysisResult(xml, serverName, source, identifier, config, serverMetadata: null, cancellationToken);

    /// <summary>
    /// #4530: the <see cref="ServerMetadata"/> overload, which lets rule 38 (Standard Edition DOP 2 limitation) give its
    /// Warning instead of its uninformative Info branch. The 6-argument overload forwards <c>null</c>.
    /// </summary>
    public static string BuildAnalysisResult(
        string xml,
        string? serverName,
        string source,
        string? identifier,
        ServerMetadata? serverMetadata,
        CancellationToken cancellationToken = default) =>
        BuildAnalysisResult(xml, serverName, source, identifier, config: null, serverMetadata, cancellationToken);

    /// <summary>
    /// #4535/#4530 combined: threads both <paramref name="config"/> and <paramref name="serverMetadata"/>.
    /// </summary>
    public static string BuildAnalysisResult(
        string xml,
        string? serverName,
        string source,
        string? identifier,
        AnalyzerConfig? config,
        ServerMetadata? serverMetadata,
        CancellationToken cancellationToken = default) =>
        BuildAnalysisResult(xml, serverName, source, identifier, config, serverMetadata, queryHash: null, cancellationToken);

    /// <summary>
    /// #11919: the form for a plan whose collected row names the statement's query hash (a Query Store query is one
    /// statement). A non-null <paramref name="queryHash"/> replaces every statement's <c>query_hash</c> with its
    /// <see cref="KnownQueryHash.Value"/> (null when the row has none), so every plan of one query_id reports one hash.
    /// A null <paramref name="queryHash"/> reads the plan XML.
    /// </summary>
    public static string BuildAnalysisResult(
        string xml,
        string? serverName,
        string source,
        string? identifier,
        AnalyzerConfig? config,
        ServerMetadata? serverMetadata,
        KnownQueryHash? queryHash,
        CancellationToken cancellationToken = default) =>
        BuildAnalysisResult(xml, serverName, source, identifier, config, serverMetadata, queryHash, statementOffset: 0, cancellationToken);

    /// <summary>
    /// #12847: the paged form. <paramref name="statementOffset"/> skips that many statements, the most important first
    /// (see <see cref="FitWarningsToBudget"/>).
    /// </summary>
    public static string BuildAnalysisResult(
        string xml,
        string? serverName,
        string source,
        string? identifier,
        AnalyzerConfig? config,
        ServerMetadata? serverMetadata,
        KnownQueryHash? queryHash,
        int statementOffset,
        CancellationToken cancellationToken = default)
    {
        var plan = ShowPlanParser.Parse(xml, cancellationToken);
        PlanAnalysisPipeline.Run(plan, config, serverMetadata, cancellationToken);

        // #4514: includes statements nested inside a stored procedure or UDF body, so the MCP
        // analyze_plan_xml/analyze_query_plan/analyze_query_store_plan tools see the same
        // findings PlanAnalyzer.Analyze actually attached, instead of only the outer EXEC.
        var statements = PlanStatements.EnumerateAll(plan)
            .Where(s => s.RootNode != null)
            .Select((s, planIndex) =>
            {
                var allNodes = new List<PlanNode>();
                CollectNodes(s.RootNode!, allNodes);

                var nodeWarnings = allNodes
                    .SelectMany(n => n.Warnings)
                    .ToList();
                var stmtWarnings = s.PlanWarnings;
                var allWarnings = stmtWarnings.Concat(nodeWarnings).ToList();

                /* #4546: ordered by max_benefit_percent descending, nulls (unscored findings) last —
                   same ordering PerformanceStudio's viewer and advice builder apply, so the highest-payoff
                   finding for this statement is always first regardless of parse order. #11486: copies of one
                   finding (same type, severity, message and origin nodes) are one group carrying a count, in
                   the order of the group's first copy. */
                var warningGroups = GroupWarnings(allWarnings.OrderByDescending(w => w.MaxBenefitPercent ?? -1).ToList());

                var hasActuals = allNodes.Any(n => n.HasActualStats);
                /* #3653 A15/A16: the cut and the basis are published, not silent — see TopOperatorCap and
                   RankedBySelfElapsed. truncated is OBSERVED against the whole population (every node is in
                   hand), never inferred from the page size. #7887: with runtime statistics the rank is each
                   operator's own time, so a deep scan outranks the cheap ancestors whose cumulative elapsed
                   contains it; operators with equal own time keep cumulative-elapsed order. An exchange's
                   own time is null (ExchangeSelfElapsedNote), so every operator that has one ranks above it,
                   exchanges keep cumulative order among themselves, and the synthetic statement node, with
                   no runtime stats at all, ranks last. */
                var ranked = allNodes.Select(n =>
                {
                    var exchange = n.HasActualStats && IsExchange(n);
                    return (Node: n, Exchange: exchange, SelfMs: n.HasActualStats && !exchange ? PlanAnalyzer.GetOperatorOwnElapsedMs(n) : (long?)null);
                });
                /* PerformanceStudio#741: SQL Server lowers an operator's subtree cost to the statement cost, so
                   an estimated plan's capped operator, and the parent that subtracts it, have a cost_percent of 0
                   that is no measurement. Ranking by it would put a node whose real cost is the largest in the
                   plan last, so on a cost ranking they are not ranked and are listed apart, with the reason,
                   as not_ranked_cost_unknown. A plan with runtime statistics ranks by own time, which every
                   node has, so nothing is listed apart there. */
                var costUnknown = hasActuals
                    ? new List<(PlanNode Node, bool Exchange, long? SelfMs)>()
                    : ranked.Where(r => r.Node.OperatorCostUnknown).ToList();
                var rankedCount = allNodes.Count - costUnknown.Count;
                var topOps = (hasActuals
                        ? ranked.OrderByDescending(r => r.SelfMs ?? -1).ThenByDescending(r => r.Node.ActualElapsedMs)
                        : ranked.Where(r => !r.Node.OperatorCostUnknown).OrderByDescending(r => r.Node.CostPercent))
                    .Take(TopOperatorCap)
                    .Select(r =>
                    {
                        var n = r.Node;
                        return new
                        {
                            node_id = n.NodeId,
                            physical_op = n.PhysicalOp,
                            logical_op = n.LogicalOp,
                            cost_percent = n.CostPercent,
                            /* PerformanceStudio#741: set when cost_percent is 0 because the operator's own cost cannot
                               be told, not because it is free. Omitted from the JSON when null. */
                            cost_note = OperatorCostNote.For(n),
                            /* #8377: EstimateRows is the optimizer's estimate for one execution and ActualRows is the
                               total across every execution, so the pair alone reads an inner-side operator as a
                               misestimate. expected_rows is the figure to set beside actual_rows:
                               RowEstimateHelper.GetExpectedRows, the arithmetic the plan viewer's node label, edge
                               colour and rules 5, 16 and 26 share (the estimate times ActualExecutions on the inner
                               side of a Nested Loops join, where the executions are a true loop count; the estimate
                               itself everywhere else). estimated_rows stays per execution, the figure the viewer's
                               Properties panel shows as "Estimated Number of Rows Per Execution". expected_rows and
                               actual_executions are null, not 0, without runtime statistics (#3541 A12). */
                            estimated_rows = n.EstimateRows,
                            expected_rows = n.HasActualStats ? RowEstimateHelper.GetExpectedRows(n) : (double?)null,
                            actual_rows = n.HasActualStats ? n.ActualRows : (long?)null,
                            actual_executions = n.HasActualStats ? n.ActualExecutions : (long?)null,
                            actual_elapsed_ms = n.HasActualStats ? n.ActualElapsedMs : (long?)null,
                            self_elapsed_ms = r.SelfMs,
                            self_elapsed_note = r.Exchange ? ExchangeSelfElapsedNote : null,
                            actual_cpu_ms = n.HasActualStats ? n.ActualCPUMs : (long?)null,
                            logical_reads = n.HasActualStats ? n.ActualLogicalReads : (long?)null,
                            segment_reads = n.ActualSegmentReads + n.ActualSegmentSkips > 0 ? n.ActualSegmentReads : (long?)null,
                            segment_skips = n.ActualSegmentReads + n.ActualSegmentSkips > 0 ? n.ActualSegmentSkips : (long?)null,
                            object_name = n.ObjectName,
                            index_name = n.IndexName,
                            predicate = McpHelpers.Truncate(n.Predicate, 500),
                            seek_predicates = McpHelpers.Truncate(n.SeekPredicates, 500),
                            warning_count = n.Warnings.Count
                        };
                    })
                    .ToList();

                var statsStatus = !s.HasQueryPlan ? "no_query_plan" : s.HasStatsUsage ? "recorded" : "not_in_plan";
                var statsRows = s.StatsUsage
                    .OrderByDescending(i => i.ModificationCount)
                    .ThenBy(i => i.DatabaseName, StringComparer.Ordinal)
                    .ThenBy(i => i.SchemaName, StringComparer.Ordinal)
                    .ThenBy(i => i.TableName, StringComparer.Ordinal)
                    .ThenBy(i => i.StatisticsName, StringComparer.Ordinal)
                    .Take(StatisticsLoadedCap)
                    .Select(i =>
                    {
                        var tableRows = TableRowsFor(i, allNodes);
                        return new
                        {
                            database = i.DatabaseName,
                            schema = i.SchemaName,
                            table = i.TableName,
                            statistic = i.StatisticsName,
                            modification_count = i.ModificationCount,
                            table_rows = tableRows,
                            modified_percent = tableRows is > 0 ? Math.Round(i.ModificationCount * 100.0 / tableRows.Value, 1) : (double?)null,
                            /* A lead about the statistic's state at compile: the modification count is past the
                               2016+ automatic update threshold (compat 130+: 500 up to 500 rows, else the smaller
                               of 500 + 20% of rows and sqrt(1000 x rows)), rows from the plan's TableCardinality.
                               Not a cause of the estimate. */
                            stale_at_compile = tableRows == null ? (bool?)null : i.ModificationCount > AutoUpdateThreshold(tableRows.Value),
                            last_update = i.LastUpdate,
                            sampling_percent = i.SamplingPercent
                        };
                    })
                    .ToList();

                return new
                {
                    statement_ordinal = planIndex + 1,
                    statement_text = McpHelpers.Truncate(s.StatementText, 2000),
                    statement_type = s.StatementType,
                    estimated_cost = Math.Round(s.StatementSubTreeCost, 4),
                    /* #5633 item 21: cache and Query Store plans carry no QueryPlan DegreeOfParallelism, so
                       a missing attribute is null (unknown), never 0; "parallel" is read off the operators
                       (Parallel="1"), which every plan source does carry. */
                    dop = s.HasDegreeOfParallelism ? s.DegreeOfParallelism : (int?)null,
                    parallel = allNodes.Any(n => n.Parallel),
                    serial_reason = s.NonParallelPlanReason,
                    compile_cpu_ms = s.CompileCPUMs,
                    compile_memory_kb = s.CompileMemoryKB,
                    cardinality_model = s.CardinalityEstimationModelVersion > 0 ? s.CardinalityEstimationModelVersion : (int?)null,
                    query_hash = StatementQueryHash(s, queryHash),
                    query_plan_hash = s.QueryPlanHash,
                    has_actual_stats = hasActuals,
                    /* #11486: one entry per group of copies. count is the number of copies, always present (1 for a
                       finding that occurs once), because this payload keeps its keys rather than omitting them.
                       source, max_benefit_percent and is_legacy are the first copy's. warning_count is the number
                       of groups and warning_occurrences the number of copies. critical_count is the number of
                       Critical groups, counted like warning_count, so it never exceeds it. */
                    warnings = warningGroups
                        .Select(g => new
                        {
                            severity = g.First.Severity.ToString(),
                            type = g.First.WarningType,
                            message = g.First.Message,
                            source = g.First.Source.ToString(),
                            origin_node_ids = g.First.OriginNodeIds,
                            max_benefit_percent = g.First.MaxBenefitPercent,
                            // #4566: PerformanceStudio dev (85492a1) src/PlanViewer.Core/Output/ResultMapper.cs:255,
                            // JSON name "is_legacy".
                            is_legacy = g.First.IsLegacy,
                            count = g.Count
                        })
                        .ToList(),
                    warning_count = warningGroups.Count,
                    warning_occurrences = allWarnings.Count,
                    critical_count = warningGroups.Count(g => g.First.Severity == PlanWarningSeverity.Critical),
                    /* #3653 A15/A16: impact is labelled for what it is (MissingIndexImpactBasis). #3805: the
                       parser's CREATE INDEX rides along as create_statement again — #3696 dropped it here on a
                       rule that was never made (MissingIndexCaveat's history) — and every row carries the ONE
                       fixed caveat sentence, so the statement is never delivered without it: the column lists
                       are the evidence, the statement is the optimizer's per-statement suggestion, the caveat
                       is how to weigh it. The parser leaves CreateStatement empty for a group with no key
                       column, a shape showplan does not produce; the row then carries "" exactly as it did
                       before #3696, and as the drill-down collectors' missing_indexes[] rows do. */
                    missing_indexes = s.MissingIndexes.Select(idx => new
                    {
                        table = $"{idx.Schema}.{idx.Table}",
                        database = idx.Database,
                        impact = idx.Impact,
                        impact_basis = MissingIndexImpactBasis,
                        equality_columns = idx.EqualityColumns,
                        inequality_columns = idx.InequalityColumns,
                        include_columns = idx.IncludeColumns,
                        create_statement = idx.CreateStatement,
                        caveat = MissingIndexCaveat,
                    }),
                    parameters = s.Parameters.Select(p => new
                    {
                        name = p.Name,
                        data_type = p.DataType,
                        compiled_value = p.CompiledValue,
                        runtime_value = p.RuntimeValue,
                        sniffing_mismatch = p.CompiledValue != null && p.RuntimeValue != null
                            && p.CompiledValue != p.RuntimeValue
                    }),
                    memory_grant = s.MemoryGrant == null ? null : new
                    {
                        requested_kb = GrantRunTimeFigure(s.MemoryGrant, s.MemoryGrant.RequestedMemoryKB),
                        granted_kb = GrantRunTimeFigure(s.MemoryGrant, s.MemoryGrant.GrantedMemoryKB),
                        max_used_kb = GrantRunTimeFigure(s.MemoryGrant, s.MemoryGrant.MaxUsedMemoryKB),
                        desired_kb = s.MemoryGrant.HasDesiredMemory ? s.MemoryGrant.DesiredMemoryKB : (long?)null,
                        serial_desired_kb = s.MemoryGrant.SerialDesiredMemoryKB,
                        serial_required_kb = s.MemoryGrant.SerialRequiredMemoryKB,
                        grant_wait_ms = GrantRunTimeFigure(s.MemoryGrant, s.MemoryGrant.GrantWaitTimeMs),
                        feedback = s.MemoryGrant.IsMemoryGrantFeedbackAdjusted
                    },
                    operators_ranked_by = hasActuals ? RankedBySelfElapsed : RankedByEstimatedCostPercent,
                    operators_cap = TopOperatorCap,
                    operators_returned = topOps.Count,
                    total_operators = allNodes.Count,
                    truncated = rankedCount > TopOperatorCap,
                    top_operators = topOps,
                    /* PerformanceStudio#741: the operators of an estimated plan that are not in top_operators because
                       their own cost is unknown. A null here is removed from the JSON below, so the key is absent
                       when there are none or the ranking is by own time. */
                    not_ranked_cost_unknown = costUnknown.Count == 0
                        ? null
                        : costUnknown.Select(r => new
                        {
                            node_id = r.Node.NodeId,
                            physical_op = r.Node.PhysicalOp,
                            logical_op = r.Node.LogicalOp,
                            object_name = r.Node.ObjectName,
                            reason = OperatorCostNote.NotRankedReason(r.Node)
                        }).ToList(),
                    /* #8147: the statistics the optimizer loaded while compiling (the plan does not say which drove the estimates). Ordered by modification
                       count, truncation observed against the whole list. */
                    statistics_status = statsStatus,
                    statistics_note = statsStatus == "not_in_plan" ? StatisticsNotInPlanNote : null,
                    statistics_cap = StatisticsLoadedCap,
                    statistics_returned = Math.Min(s.StatsUsage.Count, StatisticsLoadedCap),
                    total_statistics = s.StatsUsage.Count,
                    statistics_truncated = s.StatsUsage.Count > StatisticsLoadedCap,
                    statistics_loaded = statsRows
                };
            })
            .ToList();

        var totalWarnings = statements.Sum(s => s.warning_count);
        var totalWarningOccurrences = statements.Sum(s => s.warning_occurrences);
        var totalCritical = statements.Sum(s => s.critical_count);
        var totalMissing = statements.Sum(s => s.missing_indexes.Count());

        var result = new
        {
            server = serverName,
            source,
            identifier,
            /* #4551: a refused or exception-terminated plan still returns whatever parsed before the
               failure, so statement_count/statements below can be 0 or partial. parse_error surfaces the
               reason instead of letting a partial result look complete; null when the plan parsed fine. */
            parse_error = plan.ParseError,
            statement_count = statements.Count,
            total_warnings = totalWarnings,
            total_warning_occurrences = totalWarningOccurrences,
            total_critical = totalCritical,
            total_missing_indexes = totalMissing,
            /* #11486: the reply is held to the 32 KB response budget every list read uses. false and null
               unless FitWarningsToBudget left warning groups or statements off. */
            budget_truncated = false,
            budget_note = (string?)null,
            statements
        };

        return FitWarningsToBudget((JsonObject)OmitUnsetCostKeys(JsonSerializer.SerializeToNode(result, McpHelpers.JsonOptions)!), statementOffset: statementOffset);
    }

    /// <summary>A grant's run-time figure, or null for a 0 on a plan that reported no use of memory (#13187).</summary>
    private static long? GrantRunTimeFigure(MemoryGrantInfo grant, long value) =>
        grant.HasMaxUsedMemory || value != 0 ? value : null;

    /// <summary>
    /// One group of copies of the same finding in a statement's warnings (#11486): the first copy, which supplies
    /// the entry's fields, and how many copies there are.
    /// </summary>
    internal sealed record WarningGroup(PlanWarning First, int Count);

    /// <summary>
    /// Groups copies of one finding: the same source, type, severity, message and set of origin nodes (#11486). A finding
    /// from other nodes or the other source (the engine's or the analyzer's) is its own group. Groups keep the order of
    /// each group's first copy in <paramref name="ordered"/>.
    /// </summary>
    internal static List<WarningGroup> GroupWarnings(IReadOnlyList<PlanWarning> ordered, bool byOriginNodes = true)
    {
        var groups = new List<WarningGroup>();
        var at = new Dictionary<(PlanWarningSource Source, PlanWarningSeverity Severity, string Type, string Message, string Nodes), int>();
        foreach (var w in ordered)
        {
            /* #11912: a drill-down's list spans every statement of the plan, where a node id names a different node in
               each statement, so it groups on type and text alone (byOriginNodes false). The plan tools keep the nodes. */
            var key = (w.Source, w.Severity, w.WarningType, w.Message,
                byOriginNodes ? string.Join(",", w.OriginNodeIds.Distinct().OrderBy(id => id)) : "");
            if (at.TryGetValue(key, out var index))
            {
                groups[index] = groups[index] with { Count = groups[index].Count + 1 };
            }
            else
            {
                at[key] = groups.Count;
                groups.Add(new WarningGroup(w, 1));
            }
        }

        return groups;
    }

    /// <summary>
    /// The warning fields of the plan analysis an <c>analyze_server</c> drill-down attaches to a bad actor finding
    /// (#11912), built through <see cref="GroupWarnings"/> like the plan tools, most severe first. <c>warning_count</c>
    /// counts groups and <c>total_warning_occurrences</c> every copy. The list holds at most <paramref name="cap"/> groups
    /// and <c>warnings_left_off</c> is the rest, so <c>warning_count</c> equals the list length plus it.
    /// </summary>
    public static IReadOnlyDictionary<string, object?> DrillDownWarnings(IReadOnlyList<PlanWarning> warnings, int cap, int messageChars)
    {
        var groups = GroupWarnings(warnings.OrderByDescending(w => w.Severity).ToList(), byOriginNodes: false);
        var kept = groups.Take(cap).ToList();
        return new Dictionary<string, object?>
        {
            ["warning_count"] = groups.Count,
            ["total_warning_occurrences"] = warnings.Count,
            ["critical_count"] = groups.Count(g => g.First.Severity == PlanWarningSeverity.Critical),
            ["warnings"] = kept.Select(g => (object)new
            {
                severity = g.First.Severity.ToString(),
                type = g.First.WarningType,
                message = McpHelpers.Truncate(g.First.Message, messageChars),
                source = g.First.Source.ToString(),
                count = g.Count
            }).ToList(),
            ["warnings_left_off"] = groups.Count - kept.Count
        };
    }

    /// <summary>
    /// Holds the reply to <see cref="McpResponseBudget.DefaultBytes"/> (#11486) by paging the statements (#12847) in <see cref="StatementsByValue"/>
    /// order, at least one a page, listed in plan order. A statement that does not fit alone with the paging note loses warning groups: lowest
    /// severity, then lowest <c>max_benefit_percent</c> (none is lowest), then latest.
    /// </summary>
    internal static string FitWarningsToBudget(JsonObject root, int budgetBytes = McpResponseBudget.DefaultBytes, int statementOffset = 0)
    {
        if (root["statements"] is not JsonArray statements)
            return root.ToJsonString(McpHelpers.JsonOptions);
        if (statementOffset == 0)
        {
            var whole = root.ToJsonString(McpHelpers.JsonOptions);
            if (Bytes(whole) <= budgetBytes)
                return whole;
        }

        var statementTotal = statements.Count;

        /* Copies only the page's statements, so a page costs the same whatever the plan's size. */
        string Render(IReadOnlyList<(int Statement, int Group, int Rank, double Benefit)> cutList, int groupsOff, IReadOnlyList<int> page)
        {
            var clone = new JsonObject();
            var onPage = new Dictionary<int, JsonNode>();
            foreach (var (key, value) in root)
            {
                if (key != "statements")
                {
                    clone[key] = value?.DeepClone();
                    continue;
                }

                var list = new JsonArray();
                foreach (var s in page.OrderBy(i => i))
                {
                    var copy = statements[s]!.DeepClone();
                    onPage[s] = copy;
                    list.Add(copy);
                }

                clone[key] = list;
            }

            foreach (var byStatement in cutList.Take(groupsOff).GroupBy(c => c.Statement))
            {
                var warnings = (JsonArray)onPage[byStatement.Key]["warnings"]!;
                foreach (var group in byStatement.Select(c => c.Group).OrderByDescending(g => g))
                    warnings.RemoveAt(group);
            }

            var read = Math.Min(statementTotal, statementOffset + page.Count);
            var left = statementTotal - read;
            if (page.Count > 0 && left > 0)
                clone["next_statement_offset"] = read;
            clone["budget_truncated"] = groupsOff > 0 || (page.Count > 0 && left > 0);
            clone["budget_note"] = page.Count == 0 && statementOffset > 0
                ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $"statement_offset={statementOffset} is past the last statement: the plan has {statementTotal:#,0}.")
                : WarningBudgetNote(groupsOff, cutList.Count, left, statementTotal, read);
            return clone.ToJsonString(McpHelpers.JsonOptions);
        }

        /* The fewest groups of cutList that must be left off for the page to fit; cutList.Count when none does. */
        int FewestGroupsOff(IReadOnlyList<(int Statement, int Group, int Rank, double Benefit)> cutList, IReadOnlyList<int> page)
        {
            /* #12847: tried first, because a last page grows when its first group comes off (the note appears). */
            if (Bytes(Render(cutList, 0, page)) <= budgetBytes)
                return 0;

            var lo = Math.Min(1, cutList.Count);
            var hi = cutList.Count;
            while (lo < hi)
            {
                var mid = lo + ((hi - lo) / 2);
                if (Bytes(Render(cutList, mid, page)) <= budgetBytes)
                    hi = mid;
                else
                    lo = mid + 1;
            }

            return lo;
        }

        var rest = StatementsByValue(statements).Skip(statementOffset).ToList();
        int PageBytes(int n) => Bytes(Render(Array.Empty<(int, int, int, double)>(), 0, rest.Take(n).ToList()));

        /* Doubles up to the first size that is over, so no render is much larger than the page it looks for. */
        var most = Math.Min(1, rest.Count);
        while (most < rest.Count && PageBytes(most) <= budgetBytes)
            most = Math.Min(rest.Count, most * 2);
        var kept = rest.Take(McpResponseBudget.RowsThatFit(most, PageBytes, budgetBytes)).ToList();

        var cuts = new List<(int Statement, int Group, int Rank, double Benefit)>();
        foreach (var s in kept)
        {
            if (statements[s]?["warnings"] is not JsonArray warnings)
                continue;
            for (var g = 0; g < warnings.Count; g++)
                cuts.Add((s, g, SeverityRank(warnings[g]), Number(warnings[g]?["max_benefit_percent"]) ?? double.NegativeInfinity));
        }

        cuts = cuts.OrderBy(c => c.Rank).ThenBy(c => c.Benefit).ThenByDescending(c => c.Statement).ThenByDescending(c => c.Group).ToList();
        return Render(cuts, FewestGroupsOff(cuts, kept), kept);
    }

    /// <summary>
    /// #12847: statement positions, most important first: those with warnings or missing indexes (highest severity, then highest
    /// benefit or index impact), then by <c>estimated_cost</c>, then plan order. Every page is cut from this one order.
    /// </summary>
    private static IEnumerable<int> StatementsByValue(JsonArray statements) =>
        statements.Select((statement, index) =>
        {
            var warnings = (statement?["warnings"] as JsonArray)?.ToList() ?? new List<JsonNode?>();
            var indexes = (statement?["missing_indexes"] as JsonArray)?.ToList() ?? new List<JsonNode?>();
            var benefits = warnings.Select(w => Number(w?["max_benefit_percent"]))
                .Concat(indexes.Select(i => Number(i?["impact"])));
            return (
                Index: index,
                Flagged: warnings.Count + indexes.Count > 0,
                Severity: warnings.Select(SeverityRank).DefaultIfEmpty(-1).Max(),
                Benefit: benefits.Max() ?? double.NegativeInfinity,
                Cost: Number(statement?["estimated_cost"]) ?? 0);
        })
        .OrderByDescending(s => s.Flagged)
        .ThenByDescending(s => s.Severity)
        .ThenByDescending(s => s.Benefit)
        .ThenByDescending(s => s.Cost)
        .ThenBy(s => s.Index)
        .Select(s => s.Index);

    private static int SeverityRank(JsonNode? warning) =>
        Enum.TryParse<PlanWarningSeverity>(warning?["severity"]?.GetValue<string>(), out var severity) ? (int)severity : 0;

    private static double? Number(JsonNode? value) => value?.GetValue<double>();

    private static int Bytes(string json) => System.Text.Encoding.UTF8.GetByteCount(json);

    /// <summary>
    /// The note for a cut reply (#11486). When every warning group of the statements in the reply
    /// (<paramref name="groupsAvailable"/>) is off, the note says so, so empty <c>warnings</c> arrays are not read as
    /// statements with none.
    /// </summary>
    private static string? WarningBudgetNote(int groupsOff, int groupsAvailable, int statementsLeft, int statementTotal, int nextOffset)
    {
        if (groupsOff == 0 && statementsLeft == 0)
            return null;

        var parts = new List<string>();
        if (groupsOff > 0 && groupsOff == groupsAvailable)
            parts.Add("every warning group was left off");
        else if (groupsOff > 0)
            parts.Add(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{groupsOff:#,0} warning groups were left off, lowest severity first and then lowest max_benefit_percent"));
        if (statementsLeft > 0)
            parts.Add(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{statementsLeft:#,0} of {statementTotal:#,0} statements were left off for later pages (statement_count and the total_ fields still count them)"));

        var advice = new List<string>();
        if (groupsOff > 0)
            advice.Add("This statement is over the budget by itself, so no statement_offset returns its left-off warning groups.");
        if (statementsLeft > 0)
            advice.Add(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"Call again with statement_offset={nextOffset} for the next statements: they are taken warnings and missing indexes first, then by estimated_cost, and listed in plan order by statement_ordinal."));

        return string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"TRUNCATED: to fit the {McpResponseBudget.DefaultBytes:#,0}-byte response budget, {string.Join(" and ", parts)}. warning_count and warning_occurrences still count every group and copy. top_operators and statement_text are not cut. {string.Join(" ", advice)}");
    }

    /// <summary>
    /// Removes the two keys that exist only when an operator's own cost is unknown (PerformanceStudio#741):
    /// <c>cost_note</c> on a <c>top_operators</c> row and <c>not_ranked_cost_unknown</c> on a statement.
    /// </summary>
    private static JsonNode OmitUnsetCostKeys(JsonNode payload)
    {
        if (payload["statements"] is not JsonArray statements)
            return payload;

        foreach (var statement in statements.OfType<JsonObject>())
        {
            if (statement["not_ranked_cost_unknown"] is null)
                statement.Remove("not_ranked_cost_unknown");

            if (statement["top_operators"] is not JsonArray rows)
                continue;

            foreach (var row in rows.OfType<JsonObject>())
            {
                if (row["cost_note"] is null)
                    row.Remove("cost_note");
            }
        }

        return payload;
    }

    /// <summary>
    /// The SQL Server 2016+ automatic update threshold at compatibility level 130 or higher (#8147): 500 for 500 rows
    /// or fewer, otherwise the smaller of 500 + 20% of the rows and sqrt(1000 x rows).
    /// </summary>
    private static double AutoUpdateThreshold(double rows) =>
        rows <= 500 ? 500 : Math.Min(500 + 0.2 * rows, Math.Sqrt(1000.0 * rows));

    /// <summary>
    /// The row count of the statistic's table as the plan saw it (#8147): the largest <c>TableCardinality</c> among
    /// the operators that read that table and recorded one, or null when none does.
    /// </summary>
    private static double? TableRowsFor(OptimizerStatsUsageItem item, IReadOnlyList<PlanNode> nodes)
    {
        var qualified = $"{item.SchemaName}.{item.TableName}";
        double? rows = null;
        foreach (var n in nodes)
        {
            if (n.HasTableCardinality
                && string.Equals(n.DatabaseName, item.DatabaseName, StringComparison.OrdinalIgnoreCase)
                && string.Equals(n.ObjectName, qualified, StringComparison.OrdinalIgnoreCase))
            {
                rows = rows is null ? n.TableCardinality : Math.Max(rows.Value, n.TableCardinality);
            }
        }

        return rows;
    }

    private static void CollectNodes(PlanNode node, List<PlanNode> nodes)
    {
        nodes.Add(node);
        foreach (var child in node.Children)
            CollectNodes(child, nodes);
    }

    /// <summary>
    /// True for a parallelism exchange (Gather, Distribute or Repartition Streams), the shape
    /// <c>PlanAnalyzer.IsExchangeOperator</c> tests when rule 35 skips exchanges (#4690).
    /// </summary>
    private static bool IsExchange(PlanNode node) =>
        node.PhysicalOp == "Parallelism"
        || node.LogicalOp is "Gather Streams" or "Distribute Streams" or "Repartition Streams";
}

/// <summary>
/// #11919: the query hash a collected row holds for a plan's query, handed to
/// <see cref="McpPlanAnalysisFormatter.BuildAnalysisResult(string, string?, string, string?, AnalyzerConfig?, ServerMetadata?, KnownQueryHash?, System.Threading.CancellationToken)"/>.
/// <see cref="Value"/> is null when the row carries none, which the reply reports as null.
/// </summary>
public sealed record KnownQueryHash(string? Value);
