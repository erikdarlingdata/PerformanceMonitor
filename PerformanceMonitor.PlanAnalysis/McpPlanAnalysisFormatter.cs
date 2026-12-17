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
/// Parses a query plan, runs the analyzer, and serializes a structured JSON result for the MCP
/// plan-analysis tools. Shared by Lite and Dashboard — both apps' McpPlanTools call this so the
/// (previously byte-identical) projection stays in one place. The per-app tool wrappers that fetch
/// the plan XML (from SQL Server vs DuckDB) remain app-specific.
/// </summary>
public static class McpPlanAnalysisFormatter
{
    /// <summary>
    /// How many operators <c>top_operators</c> carries per statement. A fixed cut rather than a caller knob
    /// (the plan tools take no <c>limit</c>, and #3653 A15/A16 is about STATING the cut, not adding a knob):
    /// ten operators is enough to hold the operators that own the time in any plan an LLM can reason about in
    /// one payload, and the rest of the plan is still reachable through the warnings (every node's warnings are
    /// in <c>warnings</c>, uncut) and the viewer. Published on every statement as <c>operators_cap</c> beside
    /// <c>operators_returned</c> / <c>total_operators</c> / <c>truncated</c>, so the cut is never silent.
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
    /// The two <c>top_operators</c> ranking bases, published per statement as <c>operators_ranked_by</c>
    /// (#3653 A15/A16). A plan with runtime statistics ranks by each operator's OWN measured elapsed time
    /// (#7887): a row-mode operator's <c>ActualElapsedMs</c> is cumulative over its subtree, so a parent is
    /// never below its child and a rank on it lists the root path while the leaf that did the work falls
    /// outside the cut. <see cref="PlanAnalyzer.GetOperatorOwnElapsedMs"/> takes the children off (per
    /// thread in a parallel plan, nothing in batch mode where showplan's value is already standalone), and
    /// the result rides on every row as <c>self_elapsed_ms</c> beside the cumulative <c>actual_elapsed_ms</c>.
    /// An exchange has no own time: its elapsed is time spent waiting on the operators that feed and drain
    /// it (#4690, the reason rule 35 skips exchanges), so its row carries a null <c>self_elapsed_ms</c>, the
    /// <see cref="ExchangeSelfElapsedNote"/>, and ranks after every operator that has an own time.
    /// An estimated plan has no measurement and ranks by the optimizer's cost SHARE. The switch was silent
    /// before: the same key carried a measurement in one payload and an estimate in the next, and only
    /// <c>has_actual_stats</c> hinted at which — a caller comparing two payloads' top operators was comparing
    /// a stopwatch to a guess without being told.
    /// </summary>
    public const string RankedBySelfElapsed = "self_elapsed_ms";

    /// <inheritdoc cref="RankedBySelfElapsed"/>
    public const string RankedByEstimatedCostPercent = "cost_percent (optimizer estimate)";

    /// <summary>
    /// What an exchange row's <c>self_elapsed_note</c> says in place of an own-time figure (#7887). A Gather,
    /// Distribute or Repartition Streams operator's elapsed time is time spent waiting on the operators that
    /// feed and drain it, not work of its own, so the figure that subtracting its children would leave is
    /// wait, and ranking on it names the exchange beside a spilling sort as the expensive operator (#4690).
    /// The row keeps its cumulative <c>actual_elapsed_ms</c>; every other row carries this key as null.
    /// </summary>
    public const string ExchangeSelfElapsedNote = "exchange: its elapsed time is time spent waiting on the operators that feed and drain it, not work of its own, so it has no self_elapsed_ms and ranks after every operator that has one";

    /// <summary>
    /// What <c>missing_indexes[].impact</c> IS, published as <c>impact_basis</c> beside it (#3653 A15/A16): the
    /// showplan <c>MissingIndexGroup/@Impact</c>, the optimizer's estimate of the percent by which THIS
    /// statement's cost would fall if the index existed. It is not a share of server load, not a share of
    /// the batch, and not measured; two statements' impacts do not add. The payload used to carry the bare
    /// number under <c>impact</c> as though it were self-explanatory.
    /// </summary>
    public const string MissingIndexImpactBasis = "estimated percent reduction of this statement's cost (showplan MissingIndexGroup/@Impact; optimizer estimate, statement-scoped, not additive)";

    /// <summary>
    /// The ONE caveat sentence every <c>missing_indexes[]</c> row carries, as <c>caveat</c>, beside its restored
    /// <c>create_statement</c> (#3805). Fixed text, verbatim from the maintainer, and the SAME string on every
    /// emitter of a missing-index suggestion on either SKU — the shared analysis engine's MISSING_INDEX advice
    /// (<c>FactAdvice.MissingIndexCaveat</c>, a duplicated literal because <c>PerformanceMonitor.Analysis</c>
    /// references no project; <c>McpPlanAnalysisEnvelopeTests</c> pins the two byte-identical) and, when the
    /// PostgreSQL-target lane adopts it, its collectors. Public so they can.
    ///
    /// <para>What it says and why each clause is there. A missing-index request is the optimizer noticing, while
    /// costing ONE statement, that an index it could not find would have lowered THAT statement's estimated cost.
    /// Its <c>uses</c>-class counters (where a DMV reader exists — none does in this tree today) are
    /// plan-cache-bounded: they reset when the cache is cleared or the instance restarts, so they are not a
    /// lifetime figure. Its <c>impact</c> is one operator's estimated cost share, statement-scoped
    /// (<c>impact_basis</c> beside it says exactly that). So a request is corroboration for a statement already
    /// measured slow — it never diagnoses one, and it never drives a finding on its own. And an index is a
    /// per-table commitment where the request was per-statement: every write pays for it, and other statements'
    /// plans can change for the worse. <c>create_statement</c> is the parser's rendering of the request as
    /// DDL (<see cref="ShowPlanParser"/>: key columns equality-then-inequality, then the INCLUDE list, under a
    /// generated name) — the statement the operator TESTS, delivered with this sentence, never without it.</para>
    ///
    /// <para>History. #3696 (#3653 A15/A16) dropped <c>create_statement</c> from this surface and put a
    /// "a hint, not a design" note in its place, citing a "no-missing-index-recs rule". The maintainer, on the
    /// checklist that carried the phrase: "i never made that rule? there are several things that recommend ddl,
    /// e.g. enabling rcsi in the analysis engine." — and then, as the spec for the restore: a suggestion is
    /// "legitimate as corroboration when traced FROM a measured-slow query ... never a defining characteristic
    /// of the engine and never delivered without serious caveats — including the regression risk a new index
    /// carries." DDL recommendations are product output where the evidence supports them (the engine's RCSI
    /// remediation is the precedent; the engine's own MISSING_INDEX finding renders this very parser statement
    /// as <c>remediation_command</c>, so for the life of #3696 the plan tools withheld what
    /// <c>get_analysis_findings</c> handed out). The framing moves from suppression ("hint, not a design") to
    /// honesty ("corroboration, with caveats"); <c>impact_basis</c> — the real A15/A16 item, an unlabelled
    /// statement-scoped percent — stays.</para>
    /// </summary>
    public const string MissingIndexCaveat = "Missing-index requests are weak evidence: uses are plan-cache-bounded and \"impact\" is one operator's estimated cost. A request corroborates a measured-slow plan; it never drives a finding. Any new index can regress other statements and adds write cost: test it.";

    /// <summary>
    /// #11919: the <c>query_hash</c> a statement reports. A collected row's hash wins when the caller has one
    /// (<paramref name="known"/>, null Value when the row has none). Otherwise the plan XML's hash, except that a hash
    /// equal to the statement's own <c>query_plan_hash</c> is the plan hash in the query hash's place (a statement text
    /// and a plan shape do not hash alike), so it reads null and never reaches the reply as a query hash.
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
    /// #4535: the config-aware form. A rule the host's <c>analyzer</c> section disables never attaches
    /// its finding to <paramref name="xml"/>'s plan, so it drops out of the result's warnings/
    /// critical_count; an overridden severity is already applied before this projects the result.
    /// Null <paramref name="config"/> behaves exactly like the overload above.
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
    /// #4530: the <see cref="ServerMetadata"/> overload. Passing the resolved server's metadata through
    /// lets rule 38 (Standard Edition DOP 2 limitation) give its Warning instead of its uninformative Info
    /// branch. The 6-argument overload forwards <c>null</c>, which <see cref="PlanAnalysisPipeline.Run"/>
    /// treats the same as no metadata available.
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
    /// statement). <paramref name="queryHash"/> non-null replaces every statement's <c>query_hash</c> with its
    /// <see cref="KnownQueryHash.Value"/>, null when the row has none, so every plan of one query_id reports one hash and
    /// the hash a plan's XML carries is never read. A null <paramref name="queryHash"/> reads the plan XML.
    /// </summary>
    public static string BuildAnalysisResult(
        string xml,
        string? serverName,
        string source,
        string? identifier,
        AnalyzerConfig? config,
        ServerMetadata? serverMetadata,
        KnownQueryHash? queryHash,
        CancellationToken cancellationToken = default)
    {
        var plan = ShowPlanParser.Parse(xml, cancellationToken);
        PlanAnalysisPipeline.Run(plan, config, serverMetadata, cancellationToken);

        // #4514: includes statements nested inside a stored procedure or UDF body, so the MCP
        // analyze_plan_xml/analyze_query_plan/analyze_query_store_plan tools see the same
        // findings PlanAnalyzer.Analyze actually attached, instead of only the outer EXEC.
        var statements = PlanStatements.EnumerateAll(plan)
            .Where(s => s.RootNode != null)
            .Select(s =>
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
                    cardinality_model = s.CardinalityEstimationModelVersion,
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
                        requested_kb = s.MemoryGrant.RequestedMemoryKB,
                        granted_kb = s.MemoryGrant.GrantedMemoryKB,
                        max_used_kb = s.MemoryGrant.MaxUsedMemoryKB,
                        desired_kb = s.MemoryGrant.DesiredMemoryKB,
                        grant_wait_ms = s.MemoryGrant.GrantWaitTimeMs,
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
               unless FitWarningsToBudget left warning groups (or, last, statements) off. */
            budget_truncated = false,
            budget_note = (string?)null,
            statements
        };

        return FitWarningsToBudget((JsonObject)OmitUnsetCostKeys(JsonSerializer.SerializeToNode(result, McpHelpers.JsonOptions)!));
    }

    /// <summary>
    /// One group of copies of the same finding in a statement's warnings (#11486): the first copy, which supplies
    /// the entry's fields, and how many copies there are.
    /// </summary>
    internal sealed record WarningGroup(PlanWarning First, int Count);

    /// <summary>
    /// Groups copies of one finding: the same source, type, severity, message and set of origin nodes (#11486). A finding
    /// that matches on type, severity and message but comes from other nodes, or from the other source (the engine's own
    /// warning and the analyzer's), is its own group, so each entry keeps the one <c>source</c> it reports. The groups keep
    /// the order of each group's first copy in <paramref name="ordered"/>.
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
    /// The warning fields of the plan analysis an <c>analyze_server</c> drill-down attaches to a bad actor finding (#11912),
    /// built through <see cref="GroupWarnings"/> so it reports a repeated finding the way the plan tools do: one entry per source,
    /// severity, type and text with a <c>count</c>, most severe first. <c>warning_count</c> counts the groups,
    /// <c>total_warning_occurrences</c> every copy and <c>critical_count</c> the Critical groups, as the plan tools count them.
    /// The list holds at most <paramref name="cap"/> groups, and <c>warnings_left_off</c> is how many groups it does not hold
    /// (0 when none), so <c>warning_count</c> always equals the list length plus <c>warnings_left_off</c>. Shared by Lite and Darling.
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
    /// Holds the reply to <see cref="McpResponseBudget.DefaultBytes"/> (#11486). A reply that fits is returned as built.
    /// Otherwise warning groups are left off until it fits: lowest severity first, within a severity the lowest
    /// <c>max_benefit_percent</c> first (a group with none, an unscored finding, counts as the lowest), then the
    /// latest statement, then the latest group. The cut is found by bisection because the size only falls as more are
    /// left off.
    /// <c>top_operators</c> and <c>statement_text</c> are never cut for the warnings. Only when every warning group is
    /// off and the reply is still over are trailing statements left off, down to one. The statements that stay then get
    /// their warning groups back: a second bisection over only the groups of the kept statements, in the same order,
    /// leaves off as few as the budget allows. <c>budget_truncated</c> and <c>budget_note</c> say what was left off, the
    /// statements and the warning groups of the kept statements still left off; <c>warning_count</c>,
    /// <c>warning_occurrences</c> and the totals keep counting the whole plan.
    /// </summary>
    internal static string FitWarningsToBudget(JsonObject root, int budgetBytes = McpResponseBudget.DefaultBytes)
    {
        var whole = root.ToJsonString(McpHelpers.JsonOptions);
        if (Bytes(whole) <= budgetBytes || root["statements"] is not JsonArray statements)
            return whole;

        var cuts = new List<(int Statement, int Group, int Rank, double Benefit)>();
        for (var s = 0; s < statements.Count; s++)
        {
            if (statements[s]?["warnings"] is not JsonArray warnings)
                continue;
            for (var g = 0; g < warnings.Count; g++)
            {
                var rank = Enum.TryParse<PlanWarningSeverity>(warnings[g]?["severity"]?.GetValue<string>(), out var severity) ? (int)severity : 0;
                var benefit = warnings[g]?["max_benefit_percent"]?.GetValue<double>() ?? double.NegativeInfinity;
                cuts.Add((s, g, rank, benefit));
            }
        }

        cuts = cuts.OrderBy(c => c.Rank).ThenBy(c => c.Benefit).ThenByDescending(c => c.Statement).ThenByDescending(c => c.Group).ToList();
        var statementTotal = statements.Count;

        string Render(IReadOnlyList<(int Statement, int Group, int Rank, double Benefit)> cutList, int groupsOff, int statementsKept)
        {
            var clone = (JsonObject)root.DeepClone();
            var cloneStatements = (JsonArray)clone["statements"]!;
            foreach (var byStatement in cutList.Take(groupsOff).GroupBy(c => c.Statement))
            {
                var warnings = (JsonArray)cloneStatements[byStatement.Key]!["warnings"]!;
                foreach (var group in byStatement.Select(c => c.Group).OrderByDescending(g => g))
                    warnings.RemoveAt(group);
            }

            while (cloneStatements.Count > statementsKept)
                cloneStatements.RemoveAt(cloneStatements.Count - 1);

            clone["budget_truncated"] = groupsOff > 0 || statementsKept < statementTotal;
            clone["budget_note"] = WarningBudgetNote(groupsOff, cutList.Count, statementTotal - statementsKept, statementTotal);
            return clone.ToJsonString(McpHelpers.JsonOptions);
        }

        /* The fewest groups of cutList that must be left off for the reply, with statementsKept statements, to fit; cutList.Count when none does. */
        int FewestGroupsOff(IReadOnlyList<(int Statement, int Group, int Rank, double Benefit)> cutList, int statementsKept)
        {
            var lo = 0;
            var hi = cutList.Count;
            while (lo < hi)
            {
                var mid = lo + ((hi - lo) / 2);
                if (Bytes(Render(cutList, mid, statementsKept)) <= budgetBytes)
                    hi = mid;
                else
                    lo = mid + 1;
            }

            return lo;
        }

        var groupsOff = FewestGroupsOff(cuts, statementTotal);
        if (groupsOff < cuts.Count || Bytes(Render(cuts, cuts.Count, statementTotal)) <= budgetBytes)
            return Render(cuts, groupsOff, statementTotal);

        /* Every warning group off and still over: trailing statements go. The statements that stay then take back their
           own warning groups, in the order the first cut left them off, as far as the budget allows. */
        var kept = McpResponseBudget.RowsThatFit(statementTotal, n => Bytes(Render(cuts, cuts.Count, n)), budgetBytes);
        var keptCuts = cuts.Where(c => c.Statement < kept).ToList();
        return Render(keptCuts, FewestGroupsOff(keptCuts, kept), kept);
    }

    private static int Bytes(string json) => System.Text.Encoding.UTF8.GetByteCount(json);

    /// <summary>
    /// The note for a cut reply (#11486). <paramref name="groupsAvailable"/> is the warning groups of the statements still in
    /// the reply: when all of them are off the note says so in plain words, so a reader does not take the empty
    /// <c>warnings</c> arrays for statements that have none.
    /// </summary>
    private static string? WarningBudgetNote(int groupsOff, int groupsAvailable, int statementsOff, int statementTotal)
    {
        if (groupsOff == 0 && statementsOff == 0)
            return null;

        var parts = new List<string>();
        if (groupsOff > 0 && groupsOff == groupsAvailable)
            parts.Add("every warning group was left off");
        else if (groupsOff > 0)
            parts.Add(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{groupsOff:#,0} warning groups were left off, lowest severity first and then lowest max_benefit_percent"));
        if (statementsOff > 0)
            parts.Add(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{statementsOff:#,0} of {statementTotal:#,0} statements were left off the end of statements (statement_count and the total_ fields still count them)"));

        return string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"TRUNCATED: to fit the {McpResponseBudget.DefaultBytes:#,0}-byte response budget, {string.Join(" and ", parts)}. warning_count and warning_occurrences still count every group and copy. top_operators and statement_text are not cut. Analyze a smaller plan, or the statement of interest, to see the rest.");
    }

    /// <summary>
    /// Removes the two keys that exist only when an operator's own cost is unknown (PerformanceStudio#741):
    /// <c>cost_note</c> on a <c>top_operators</c> row and <c>not_ranked_cost_unknown</c> on a statement. Every
    /// other key keeps its null, as before, so a payload for a plan without a capped cost is unchanged.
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
    /// True for a parallelism exchange (Gather, Distribute or Repartition Streams): the same shape
    /// <c>PlanAnalyzer.IsExchangeOperator</c> tests when rule 35 skips exchanges (#4690), whose timings are
    /// time spent waiting on the operators around them rather than work of their own.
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
