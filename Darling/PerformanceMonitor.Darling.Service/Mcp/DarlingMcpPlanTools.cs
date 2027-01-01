/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitor.Darling.Service.FrontDoor;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The five plan-analysis MCP tools, the same surface the Dashboard and Lite expose, served over Darling's Postgres store.
/// Plan text comes from <see cref="DarlingStoredPlanReader"/> (a stored-plan read, no live server hit), with server resolution through
/// <see cref="DarlingServerResolver"/>. <c>database_name</c> and <c>plan_id</c> are optional refinements: omitting them keeps the Dashboard's coarse key.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPlanTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "analyze_query_plan"), Description(
        "Analyzes query_hash's latest plan. No plan: not_collected on Lite or if engine lacks query_stats, else unavailable. " +
        "Per statement: warnings; missing_indexes labelled impact_basis, with create_statement, the optimizer's suggested CREATE INDEX for this statement: " +
        "corroboration for a statement already measured slow, never a diagnosis; every row carries the fixed caveat (regression risk for other plans, write cost); " +
        "parameters; memory_grant; top_operators by operators_ranked_by, with operators_returned / total_operators / truncated. " +
        "actual_* are null, not 0, without runtime stats. " +
        "<<GUIDE>> " +
        "Analyzes a stored execution plan captured from query stats by query_hash. Use after get_top_queries_by_cpu to understand why a query is expensive. Returns warnings (one entry per distinct finding, count being its copies; warning_count entries, warning_occurrences copies; a statement over the 32 KB reply budget by itself leaves off its lowest-severity entries, flagged by budget_truncated and budget_note), missing indexes (column lists, the optimizer's statement-scoped impact estimate labelled impact_basis, and create_statement, the optimizer's suggested CREATE INDEX for this statement: corroboration for a statement already measured slow, never a diagnosis, and every row carries the fixed caveat, the estimate is per-statement, an index is a per-table commitment with write cost and regression risk for other plans, so test it), parameters, memory grants, and top_operators, a stated cut of the operators_cap most expensive operators per statement, with operators_returned / total_operators / truncated, ranked by operators_ranked_by: measured self_elapsed_ms (the operator's own time, its children's time excluded, null on an exchange, whose elapsed is time waiting on its neighbours rather than work, so it ranks after every operator with an own time) when the plan has runtime statistics, otherwise the optimizer's cost_percent estimate. On an estimated plan, an operator whose own cost cannot be told (its subtree cost is capped at the statement cost, or a child's is) is not ranked by cost: not_ranked_cost_unknown lists it with the reason, and a top_operators row carries a cost_note when its cost_percent of 0 is no measurement. In top_operators, estimated_rows is the optimizer's estimate for one execution and actual_rows is the total across every execution, so set actual_rows beside expected_rows, the estimate times actual_executions on the inner side of a Nested Loops join and the estimate itself everywhere else; expected_rows and actual_executions are null without runtime statistics. In memory_grant, serial_desired_kb and serial_required_kb are the optimizer's figures for a serial run, which a cached plan carries too; desired_kb is null, not 0, when the plan does not carry it; requested_kb, granted_kb, max_used_kb and grant_wait_ms are null when the statement has no runtime figures. cardinality_model is null when the plan does not name it. Each statement also lists statistics_loaded: the statistics the optimizer loaded while compiling the statement (OptimizerStatsUsage; the plan does not say which drove the estimates), most-modified first, capped at statistics_cap, with modification_count, table_rows, modified_percent, stale_at_compile (true when modification_count passed the SQL Server 2016+ automatic update threshold at compatibility level 130 or higher, using the plan's table cardinality n: 500 when n is 500 or less, otherwise the smaller of 500 + 0.2 x n and sqrt(1000 x n): a lead about the statistic's state at compile, not a cause of the estimate or plan shape; approximate, since SQL Server measures rows at the statistic's last update and temp tables use other thresholds, and compatibility levels below 130 use 500 + 20% of the rows; null when table_rows is null), last_update (server local time) and sampling_percent as of compile; statistics_status says recorded, not_in_plan or no_query_plan. When not every statement fits, they are paged, those with warnings or missing indexes first (severity, then benefit), then by estimated_cost, listed in plan order with statement_ordinal; pass next_statement_offset back as statement_offset.")]
    public static async Task<string> AnalyzeQueryPlan(
        NpgsqlDataSource postgres,
        [Description("The query_hash value from get_top_queries_by_cpu.")] string query_hash,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Optional database name to disambiguate the same query_hash across databases. Omit for the most recently captured plan.")] string? database_name = null,
        [Description("Statements to skip, most important first (a page start). Default 0; use next_statement_offset when the reply has one. It counts in the latest plan, which can change between calls.")] int statement_offset = 0,
        AnalyzerConfig? analyzerConfig = null,
        CancellationToken cancellationToken = default)
    {
        if ((RefuseStatementOffset(statement_offset) ?? RefuseSharedHash(query_hash)) is { } refusal)
            return refusal;

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var xml = await DarlingStoredPlanReader.GetQueryStatsPlanXmlByHashAsync(
                postgres, resolved.ServerId, query_hash, database_name, cancellationToken: cancellationToken);
            if (string.IsNullOrEmpty(xml))
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", cancellationToken)
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No stored plan found for query_hash '{query_hash}'{DbSuffix(database_name)}. The plan collector may not have captured a plan for this query, or the row has aged out of the store.");

            // #4530/#4597: one store read per call so rule 38 can see the server's edition/MAXDOP, and the
            // Server Context card can see cost threshold/max memory/database. Non-fatal (null on a miss or a
            // read failure) — the analyzer then falls back to its Info branch.
            var metadata = await DarlingServerMetadataReader.ReadAsync(postgres, resolved.ServerId, database_name, cancellationToken);
            return AnalyzeFilteredPlan(xml, resolved.DisplayName, "query_stats", query_hash, analyzerConfig, metadata, cancellationToken, statementOffset: statement_offset);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("analyze_query_plan", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "analyze_procedure_plan"), Description(
        "Analyzes a procedure's stored plan by sql_handle (Darling) or plan_handle (Lite). No plan: not_collected on Lite or if engine lacks procedure_stats, else unavailable. " +
        "Per statement: warnings; missing_indexes labelled impact_basis, with create_statement, the optimizer's suggested CREATE INDEX for this statement: " +
        "corroboration for a statement already measured slow, never a diagnosis; every row carries the fixed caveat (regression risk for other plans, write cost); " +
        "parameters; memory_grant; top_operators by operators_ranked_by, with operators_returned / total_operators / truncated. " +
        "<<GUIDE>> " +
        "Analyzes a stored execution plan captured from procedure stats by sql_handle. " +
        "Use after get_top_procedures_by_cpu to understand why a procedure is expensive. " +
        "Returns warnings (one entry per distinct finding, count being its copies; warning_count entries, warning_occurrences copies; a statement over the 32 KB reply budget by itself leaves off its lowest-severity entries, flagged by budget_truncated and budget_note), missing indexes (column lists, the optimizer's statement-scoped impact estimate labelled impact_basis, and create_statement, the optimizer's suggested CREATE INDEX for this statement: corroboration for a statement already measured slow, never a diagnosis, and every row carries the fixed caveat, the estimate is per-statement, an index is a per-table commitment with write cost and regression risk for other plans, so test it), parameters, memory grants, and top_operators, a stated cut of the operators_cap most expensive operators per statement, with operators_returned / total_operators / truncated, ranked by operators_ranked_by: measured self_elapsed_ms (the operator's own time, its children's time excluded, null on an exchange, whose elapsed is time waiting on its neighbours rather than work, so it ranks after every operator with an own time) when the plan has runtime statistics, otherwise the optimizer's cost_percent estimate. On an estimated plan, an operator whose own cost cannot be told (its subtree cost is capped at the statement cost, or a child's is) is not ranked by cost: not_ranked_cost_unknown lists it with the reason, and a top_operators row carries a cost_note when its cost_percent of 0 is no measurement. In top_operators, estimated_rows is the optimizer's estimate for one execution and actual_rows is the total across every execution, so set actual_rows beside expected_rows, the estimate times actual_executions on the inner side of a Nested Loops join and the estimate itself everywhere else; expected_rows and actual_executions are null without runtime statistics. In memory_grant, serial_desired_kb and serial_required_kb are the optimizer's figures for a serial run, which a cached plan carries too; desired_kb is null, not 0, when the plan does not carry it; requested_kb, granted_kb, max_used_kb and grant_wait_ms are null when the statement has no runtime figures. cardinality_model is null when the plan does not name it. Each statement also lists statistics_loaded: the statistics the optimizer loaded while compiling the statement (OptimizerStatsUsage; the plan does not say which drove the estimates), most-modified first, capped at statistics_cap, with modification_count, table_rows, modified_percent, stale_at_compile (true when modification_count passed the SQL Server 2016+ automatic update threshold at compatibility level 130 or higher, using the plan's table cardinality n: 500 when n is 500 or less, otherwise the smaller of 500 + 0.2 x n and sqrt(1000 x n): a lead about the statistic's state at compile, not a cause of the estimate or plan shape; approximate, since SQL Server measures rows at the statistic's last update and temp tables use other thresholds, and compatibility levels below 130 use 500 + 20% of the rows; null when table_rows is null), last_update (server local time) and sampling_percent as of compile; statistics_status says recorded, not_in_plan or no_query_plan. When not every statement fits, they are paged, those with warnings or missing indexes first (severity, then benefit), then by estimated_cost, listed in plan order with statement_ordinal; pass next_statement_offset back as statement_offset. Accepts task mode (MCP Tasks): a client that sends the Tasks extension gets a task handle at once and reads this same result with tasks/get, or stops the work with tasks/cancel. Any other client gets the result in the call.")]
    public static async Task<string> AnalyzeProcedurePlan(
        NpgsqlDataSource postgres,
        [Description("The sql_handle value from get_top_procedures_by_cpu.")] string sql_handle,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Statements to skip, most important first (a page start). Default 0; use next_statement_offset when the reply has one. It counts in the latest plan, which can change between calls.")] int statement_offset = 0,
        AnalyzerConfig? analyzerConfig = null,
        CancellationToken cancellationToken = default)
    {
        if (RefuseStatementOffset(statement_offset) is { } refusal)
            return refusal;

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var xml = await DarlingStoredPlanReader.GetProcedurePlanXmlBySqlHandleAsync(
                postgres, resolved.ServerId, sql_handle, cancellationToken: cancellationToken);
            if (string.IsNullOrEmpty(xml))
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "procedure_stats", cancellationToken)
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No stored plan found for sql_handle '{sql_handle}'. The plan collector may not have captured a plan for this procedure, or the row has aged out of the store.");

            // #4530: one store read per call so rule 38 can see the server's edition/MAXDOP. No database
            // name is available for a procedure looked up by sql_handle alone, so Database stays null (#4597).
            var metadata = await DarlingServerMetadataReader.ReadAsync(postgres, resolved.ServerId, cancellationToken: cancellationToken);
            return AnalyzeFilteredPlan(xml, resolved.DisplayName, "procedure_stats", sql_handle, analyzerConfig, metadata, cancellationToken, statementOffset: statement_offset);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("analyze_procedure_plan", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "analyze_query_store_plan"), Description(
        "Analyzes a stored Query Store execution plan by database name and query ID. " +
        "Use after get_query_store_top to understand why a query is expensive. " +
        "Returns warnings (one entry per distinct finding, count being its copies; warning_count entries, warning_occurrences copies; a statement over the 32 KB reply budget by itself leaves off its lowest-severity entries, flagged by budget_truncated and budget_note), missing indexes (column lists, the optimizer's statement-scoped impact estimate labelled impact_basis, and create_statement, the optimizer's suggested CREATE INDEX for this statement: corroboration for a statement already measured slow, never a diagnosis, and every row carries the fixed caveat, the estimate is per-statement, an index is a per-table commitment with write cost and regression risk for other plans, so test it), parameters, memory grants, and top_operators, a stated cut of the operators_cap most expensive operators per statement, with operators_returned / total_operators / truncated, ranked by operators_ranked_by: measured self_elapsed_ms (the operator's own time, its children's time excluded, null on an exchange, whose elapsed is time waiting on its neighbours rather than work, so it ranks after every operator with an own time) when the plan has runtime statistics, otherwise the optimizer's cost_percent estimate. On an estimated plan, an operator whose own cost cannot be told (its subtree cost is capped at the statement cost, or a child's is) is not ranked by cost: not_ranked_cost_unknown lists it with the reason, and a top_operators row carries a cost_note when its cost_percent of 0 is no measurement. In top_operators, estimated_rows is the optimizer's estimate for one execution and actual_rows is the total across every execution, so set actual_rows beside expected_rows, the estimate times actual_executions on the inner side of a Nested Loops join and the estimate itself everywhere else; expected_rows and actual_executions are null without runtime statistics. In memory_grant, serial_desired_kb and serial_required_kb are the optimizer's figures for a serial run, which a cached plan carries too; desired_kb is null, not 0, when the plan does not carry it; requested_kb, granted_kb, max_used_kb and grant_wait_ms are null when the statement has no runtime figures. cardinality_model is null when the plan does not name it. Each statement also lists statistics_loaded: the statistics the optimizer loaded while compiling the statement (OptimizerStatsUsage; the plan does not say which drove the estimates), most-modified first, capped at statistics_cap, with modification_count, table_rows, modified_percent, stale_at_compile (true when modification_count passed the SQL Server 2016+ automatic update threshold at compatibility level 130 or higher, using the plan's table cardinality n: 500 when n is 500 or less, otherwise the smaller of 500 + 0.2 x n and sqrt(1000 x n): a lead about the statistic's state at compile, not a cause of the estimate or plan shape; approximate, since SQL Server measures rows at the statistic's last update and temp tables use other thresholds, and compatibility levels below 130 use 500 + 20% of the rows; null when table_rows is null), last_update (server local time) and sampling_percent as of compile; statistics_status says recorded, not_in_plan or no_query_plan. When not every statement fits, they are paged, those with warnings or missing indexes first (severity, then benefit), then by estimated_cost, listed in plan order with statement_ordinal; pass next_statement_offset back as statement_offset.")]
    public static async Task<string> AnalyzeQueryStorePlan(
        NpgsqlDataSource postgres,
        [Description("The database_name from get_query_store_top.")] string database_name,
        [Description("The query_id from get_query_store_top.")] long query_id,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Optional plan_id to pin one specific compiled plan. Omit for the most recently captured plan for the query.")] long? plan_id = null,
        [Description("Statements to skip, most important first (a page start). Default 0; use next_statement_offset when the reply has one. It belongs to one plan: pass plan_id to keep it.")] int statement_offset = 0,
        AnalyzerConfig? analyzerConfig = null,
        CancellationToken cancellationToken = default)
    {
        if (RefuseStatementOffset(statement_offset) is { } refusal)
            return refusal;

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var read = await DarlingStoredPlanReader.ResolveQueryStorePlanAsync(
                postgres, resolved.ServerId, database_name, query_id, plan_id, cancellationToken: cancellationToken);
            if (read is { PlanIdReused: true })
                return ReusedPlanIdStatus(read.PlanId, database_name, query_id);
            var xml = read?.PlanXml;
            if (string.IsNullOrEmpty(xml))
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", cancellationToken)
                    ?? await QueryStoreNotCollectedAsync(postgres, resolved.ServerId, database_name, query_id, plan_id, cancellationToken)
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No stored Query Store plan found for query_id {query_id} in database '{database_name}'{PlanSuffix(plan_id)}. The plan may not have been collected yet, the database's Query Store may be off or its capture mode may exclude this query, or the plan has been purged.");

            /* #5257: the identifier always names the plan that was analysed. Without a plan_id the read picks the
               newest plan that has content, which is not necessarily the newest plan the query ran under (a plan
               not yet fetched is skipped), so the caller needs the plan_id to tell. */
            var identifier = $"{database_name}:{query_id}:{read!.PlanId}";
            // #4530/#4597: one store read per call so rule 38 can see the server's edition/MAXDOP, and the
            // Server Context card can see cost threshold/max memory/database.
            var metadata = await DarlingServerMetadataReader.ReadAsync(postgres, resolved.ServerId, database_name, cancellationToken);
            /* #11919: the statement's query_hash is the collected row's, never the hash the plan XML carries, so every
               plan of one query_id reports one hash and a row without a hash reports null. The read is time-bounded, and when it
               fails the plan is still analysed: the XML's hash then passes the same plan-hash guard as every other source (as in Lite). */
            KnownQueryHash? queryHash;
            try
            {
                queryHash = new KnownQueryHash(await DarlingStoredPlanReader.ReadQueryStoreQueryHashAsync(
                    postgres, resolved.ServerId, database_name, query_id, read.PlanId, cancellationToken: cancellationToken));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                queryHash = null;
            }

            return AnalyzeFilteredPlan(xml, resolved.DisplayName, "query_store", identifier, analyzerConfig, metadata, cancellationToken, queryHash, statementOffset: statement_offset);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("analyze_query_store_plan", ex);
        }
    }

    /// <summary>
    /// #6211: a Query Store plan that is not stored although its runtime statistics are: say it was not collected, and why (not in its
    /// database-hour's top N), as a <c>not_collected</c> answer. <c>null</c> when nothing was seen at all, so the caller's own answer stands.
    /// </summary>
    internal static async Task<string?> QueryStoreNotCollectedAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, long? planId, CancellationToken cancellationToken)
    {
        var reason = await DarlingStoredPlanReader.QueryStoreNotCollectedReasonAsync(postgres, serverId, databaseName, queryId, planId, "plan XML", cancellationToken);
        return reason is null ? null : McpHelpers.Status("not_collected", reason);
    }

    [FrontDoorClass(FrontDoorToolClass.AnyOneStore)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "analyze_plan_xml"), Description(
        "Analyzes raw showplan XML you provide (not a stored plan). Per statement: warnings; missing_indexes " +
        "labelled impact_basis, with create_statement, the optimizer's suggested CREATE INDEX for this statement: " +
        "corroboration for a statement already measured slow, never a diagnosis; every row carries the fixed caveat: " +
        "regression risk for other plans and write cost, so test it; parameters; memory_grant; top_operators, ranked " +
        "by operators_ranked_by, with operators_returned / total_operators / truncated. Malformed or non-plan XML " +
        "doesn't error: statement_count 0. Blank plan_xml is refused. " +
        "<<GUIDE>> " +
        "Analyzes raw showplan XML directly. Use when you have plan XML from any source " +
        "(clipboard, file, another tool). " +
        "Returns warnings (one entry per distinct finding, count being its copies; warning_count entries, warning_occurrences copies; a statement over the 32 KB reply budget by itself leaves off its lowest-severity entries, flagged by budget_truncated and budget_note), missing indexes (column lists, the optimizer's statement-scoped impact estimate labelled impact_basis, and create_statement, the optimizer's suggested CREATE INDEX for this statement: corroboration for a statement already measured slow, never a diagnosis, and every row carries the fixed caveat, the estimate is per-statement, an index is a per-table commitment with write cost and regression risk for other plans, so test it), parameters, memory grants, and top_operators, a stated cut of the operators_cap most expensive operators per statement, with operators_returned / total_operators / truncated, ranked by operators_ranked_by: measured self_elapsed_ms (the operator's own time, its children's time excluded, null on an exchange, whose elapsed is time waiting on its neighbours rather than work, so it ranks after every operator with an own time) when the plan has runtime statistics, otherwise the optimizer's cost_percent estimate. On an estimated plan, an operator whose own cost cannot be told (its subtree cost is capped at the statement cost, or a child's is) is not ranked by cost: not_ranked_cost_unknown lists it with the reason, and a top_operators row carries a cost_note when its cost_percent of 0 is no measurement. In top_operators, estimated_rows is the optimizer's estimate for one execution and actual_rows is the total across every execution, so set actual_rows beside expected_rows, the estimate times actual_executions on the inner side of a Nested Loops join and the estimate itself everywhere else; expected_rows and actual_executions are null without runtime statistics. In memory_grant, serial_desired_kb and serial_required_kb are the optimizer's figures for a serial run, which a cached plan carries too; desired_kb is null, not 0, when the plan does not carry it; requested_kb, granted_kb, max_used_kb and grant_wait_ms are null when the statement has no runtime figures. cardinality_model is null when the plan does not name it. Each statement also lists statistics_loaded: the statistics the optimizer loaded while compiling the statement (OptimizerStatsUsage; the plan does not say which drove the estimates), most-modified first, capped at statistics_cap, with modification_count, table_rows, modified_percent, stale_at_compile (true when modification_count passed the SQL Server 2016+ automatic update threshold at compatibility level 130 or higher, using the plan's table cardinality n: 500 when n is 500 or less, otherwise the smaller of 500 + 0.2 x n and sqrt(1000 x n): a lead about the statistic's state at compile, not a cause of the estimate or plan shape; approximate, since SQL Server measures rows at the statistic's last update and temp tables use other thresholds, and compatibility levels below 130 use 500 + 20% of the rows; null when table_rows is null), last_update (server local time) and sampling_percent as of compile; statistics_status says recorded, not_in_plan or no_query_plan. When not every statement fits, they are paged, those with warnings or missing indexes first (severity, then benefit), then by estimated_cost, listed in plan order with statement_ordinal; pass next_statement_offset back as statement_offset.")]
    public static string AnalyzePlanXml(
        [Description("Raw showplan XML content.")] string plan_xml,
        [Description("Statements to skip, most important first (a page start). Default 0; use next_statement_offset when the reply has one.")] int statement_offset = 0,
        AnalyzerConfig? analyzerConfig = null,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(plan_xml))
            return McpHelpers.Refusal("plan_xml", "No plan XML provided.");

        // The caller wrote this XML, so bound it before it reaches the parser (the stored-plan tools skip this).
        var tooLarge = CallerPlanXml.RefusalReason(plan_xml);
        if (tooLarge != null)
            return McpHelpers.Refusal("plan_xml", tooLarge);

        try
        {
            // #4348: the caller's XML has no stored-plan read to filter it, so AnalyzeFilteredPlan runs the statement
            // filter before the analysis lifts parameter values and statement text out of it into fields the JSON sweep
            // cannot pair.
            return AnalyzeFilteredPlan(plan_xml, null, "xml", null, analyzerConfig, null, cancellationToken, statementOffset: statement_offset);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("analyze_plan_xml", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_plan_xml"), Description(
        "Returns the raw stored showplan XML for a query identified by query_hash. " +
        "Use when you need to inspect plan details not captured in the structured analysis. " +
        "Truncated at 500KB.")]
    public static async Task<string> GetPlanXml(
        NpgsqlDataSource postgres,
        [Description("The query_hash value from get_top_queries_by_cpu.")] string query_hash,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Optional database name to disambiguate the same query_hash across databases. Omit for the most recently captured plan.")] string? database_name = null,
        CancellationToken cancellationToken = default)
    {
        if (RefuseSharedHash(query_hash) is { } refusal)
            return refusal;

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var xml = await DarlingStoredPlanReader.GetQueryStatsPlanXmlByHashAsync(
                postgres, resolved.ServerId, query_hash, database_name, maxOutputChars: OutputChars, cancellationToken: cancellationToken);
            if (string.IsNullOrEmpty(xml))
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", cancellationToken)
                    ?? McpHelpers.Status("unavailable", $"No stored plan found for query_hash '{query_hash}'{DbSuffix(database_name)}.");

            return McpHelpers.Truncate(xml, OutputChars) ?? "No plan XML available.";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_plan_xml", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_store_plan_xml"), Description(
        "Returns the raw stored Query Store showplan XML for database_name + query_id (optional plan_id). Use after get_query_store_top. Truncated at 500KB.")]
    public static async Task<string> GetQueryStorePlanXml(
        NpgsqlDataSource postgres,
        [Description("The database_name from get_query_store_top.")] string database_name,
        [Description("The query_id from get_query_store_top.")] long query_id,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Optional plan_id to pin one compiled plan. Omit for the most recently captured plan.")] long? plan_id = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var read = await DarlingStoredPlanReader.ResolveQueryStorePlanAsync(
                postgres, resolved.ServerId, database_name, query_id, plan_id, maxOutputChars: OutputChars, cancellationToken: cancellationToken);
            if (read is { PlanIdReused: true })
                return ReusedPlanIdStatus(read.PlanId, database_name, query_id);
            var xml = read?.PlanXml;
            if (string.IsNullOrEmpty(xml))
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", cancellationToken)
                    ?? await QueryStoreNotCollectedAsync(postgres, resolved.ServerId, database_name, query_id, plan_id, cancellationToken)
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No stored Query Store plan found for query_id {query_id} in database '{database_name}'{PlanSuffix(plan_id)}.");

            return McpHelpers.Truncate(xml, OutputChars) ?? "No plan XML available.";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_store_plan_xml", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_procedure_plan_xml"), Description(
        "Returns the raw stored showplan XML for a procedure identified by sql_handle. Use after get_top_procedures_by_cpu. Truncated at 500KB.")]
    public static async Task<string> GetProcedurePlanXml(
        NpgsqlDataSource postgres,
        [Description("The sql_handle value from get_top_procedures_by_cpu.")] string sql_handle,
        [Description("Server name or display name.")] string? server_name = null,
        CancellationToken cancellationToken = default)
    {
        if (!IsSqlHandle(sql_handle))
            return McpHelpers.Refusal("sql_handle", "Expected a hex sql_handle such as 0x0300..., as get_top_procedures_by_cpu returned it.");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var xml = await DarlingStoredPlanReader.GetProcedurePlanXmlBySqlHandleAsync(
                postgres, resolved.ServerId, sql_handle, maxOutputChars: OutputChars, cancellationToken: cancellationToken);
            if (string.IsNullOrEmpty(xml))
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "procedure_stats", cancellationToken)
                    ?? McpHelpers.Status("unavailable", $"No stored plan found for sql_handle '{sql_handle}'.");

            return McpHelpers.Truncate(xml, OutputChars) ?? "No plan XML available.";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_procedure_plan_xml", ex);
        }
    }

    /// <summary>The ISO 8601 round-trip forms get_active_queries emits: 7 fractional digits at most, with or without a
    /// trailing Z or an offset. Anything else (a bare date, "3/4/2026") is refused, never guessed at.</summary>
    private static readonly string[] CollectionTimeFormats =
    {
        "yyyy-MM-dd'T'HH:mm:ss", "yyyy-MM-dd'T'HH:mm:ss'Z'", "yyyy-MM-dd'T'HH:mm:sszzz",
        "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF", "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'", "yyyy-MM-dd'T'HH:mm:ss.FFFFFFFzzz",
    };

    private static readonly System.Text.RegularExpressions.Regex SqlHandleShape =
        new("^0x[0-9A-Fa-f]+$", System.Text.RegularExpressions.RegexOptions.CultureInvariant);

    /// <summary>A sql_handle is hex with a 0x prefix. get_procedure_plan_xml refuses anything else; analyze_procedure_plan
    /// predates this check and still takes the text as given.</summary>
    internal static bool IsSqlHandle(string? text) => text != null && SqlHandleShape.IsMatch(text);

    internal static bool TryParseCollectionTime(string? text, out DateTime utc) =>
        DateTime.TryParseExact(text, CollectionTimeFormats, CultureInfo.InvariantCulture,
            DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out utc);

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_active_query_plan_xml"), Description(
        "Returns the raw showplan XML of one get_active_queries row, by collection_time + session_id + database_name; live=true gives the live plan. Truncated at 500KB.")]
    public static async Task<string> GetActiveQueryPlanXml(
        NpgsqlDataSource postgres,
        [Description("The row's collection_time, exactly as get_active_queries returned it.")] string collection_time,
        [Description("The row's session_id.")] int session_id,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("The row's request_id; omit for 0.")] int request_id = 0,
        [Description("True for the live (actual) plan; false for the estimated plan.")] bool live = false,
        [Description("The row's database_name. Part of the key on Azure SQL Database, where two databases can share a session_id.")] string? database_name = null,
        CancellationToken cancellationToken = default)
    {
        /* Parsed as an instant in UTC with every fractional digit kept: the store compares collection_time
           for equality, so a value rounded to the second would match nothing. */
        if (!TryParseCollectionTime(collection_time, out var collectionTimeUtc))
            return McpHelpers.Refusal("collection_time", "Expected the collection_time exactly as get_active_queries returned it (ISO 8601, UTC).");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            if (await RefuseSharedSessionAsync(postgres, resolved.ServerId, collectionTimeUtc, session_id, request_id, database_name, cancellationToken) is { } refusal)
                return refusal;

            var xml = await DarlingStoredPlanReader.GetQuerySnapshotPlanXmlAsync(
                postgres, resolved.ServerId, collectionTimeUtc, session_id, request_id, live, OutputChars, database_name, cancellationToken);
            if (string.IsNullOrEmpty(xml))
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots", cancellationToken)
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No stored {(live ? "live " : "")}plan found for session_id {session_id} (request_id {request_id}) at collection_time '{collection_time}'{DbSuffix(database_name)}.");

            return McpHelpers.Truncate(xml, OutputChars) ?? "No plan XML available.";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_active_query_plan_xml", ex);
        }
    }

    /// <summary>The refusal for an active-query key without a database that names rows of several databases (#13661), else null.</summary>
    private static async Task<string?> RefuseSharedSessionAsync(
        NpgsqlDataSource postgres, int serverId, DateTime collectionTimeUtc, int sessionId, int requestId, string? databaseName, CancellationToken cancellationToken)
    {
        if (!string.IsNullOrEmpty(databaseName)) return null;
        var databases = await DarlingStoredPlanReader.GetQuerySnapshotDatabasesAsync(postgres, serverId, collectionTimeUtc, sessionId, requestId, cancellationToken);
        return databases.Count < 2
            ? null
            : McpHelpers.Refusal("database_name", $"session_id {sessionId} ran in {CountText.Grouped(databases.Count)} databases at that collection_time: {CountText.Names(databases, 10)}. Pass the row's database_name.");
    }

    /// <summary>
    /// Where the <c>get_*_plan_xml</c> tools cut a plan (500 KB, the "Truncated at 500KB" in their descriptions). #4348: the same
    /// number goes to the stored-plan read so the statement filter stops walking a very large plan.
    /// </summary>
    internal const int PlanXmlOutputChars = 512_000;

    /* #12805: the web tree is built from the whole plan. Set only around a web read, never by an MCP call. */
    private static readonly AsyncLocal<bool> WholePlan = new();
    private static int OutputChars => WholePlan.Value ? int.MaxValue : PlanXmlOutputChars;

    /// <summary>Runs a <c>get_*_plan_xml</c> read with the 500 KB cut off.</summary>
    internal static async Task<string> ReadWholePlanAsync(Func<Task<string>> read)
    {
        WholePlan.Value = true;
        return await read();
    }

    /// <summary>
    /// #4348: said when the statement filter withheld a plan whole, so the analysis is skipped instead of reading the
    /// placeholder as XML and reporting a parse error. Worded once for the four analysis tools.
    /// </summary>
    internal const string WithheldPlanMessage = "This plan was withheld by the statement filter, which hides text it treats as sensitive, so it was not analysed.";

    /// <summary>#12847: the refusal for a negative offset, asked before any plan is read.</summary>
    private static string? RefuseStatementOffset(int statementOffset) =>
        statementOffset < 0 ? McpHelpers.Refusal("statement_offset", "statement_offset must be 0 or more.") : null;

    /// <summary>#13865: an all-zero hash names no statement, so a plan or text found by it is one of many.</summary>
    private static string? RefuseSharedHash(string? queryHash) =>
        !string.IsNullOrWhiteSpace(queryHash) && QueryHashIdentity.IsUnknown(queryHash)
            ? McpHelpers.Refusal("query_hash", "Statements without a query hash of their own share this hash, so no one plan or text belongs to it.")
            : null;

    /// <summary>
    /// #4348: how every plan-analysis tool here turns plan XML into its result. The statement filter runs on the XML first, because the
    /// analysis lifts parameter values and statement text into fields the JSON sweep cannot pair. A plan withheld whole gets
    /// <see cref="WithheldPlanMessage"/>.
    /// </summary>
    internal static string AnalyzeFilteredPlan(
        string xml,
        string? serverName,
        string source,
        string? identifier,
        AnalyzerConfig? analyzerConfig,
        ServerMetadata? metadata,
        CancellationToken cancellationToken,
        KnownQueryHash? queryHash = null,
        int statementOffset = 0)
    {
        if (RefuseStatementOffset(statementOffset) is { } refusal)
            return refusal;
        xml = SensitiveStatements.Xml(xml) ?? SensitiveStatements.PlaceholderText;
        if (xml == SensitiveStatements.PlaceholderText)
            return McpHelpers.Status("unavailable", WithheldPlanMessage);
        return McpPlanAnalysisFormatter.BuildAnalysisResult(xml, serverName, source, identifier, analyzerConfig, metadata, queryHash, statementOffset, cancellationToken);
    }

    private static readonly JsonSerializerOptions ReproJson = new() { DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull };

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_repro_script"), Description(
        "Builds a paste-ready T-SQL repro script from a stored query's text and plan. kind: query_hash, query_store or active_snapshot, with that kind's key. Store-only.")]
    public static async Task<string> GetQueryReproScript(
        NpgsqlDataSource postgres,
        [Description("query_hash, query_store or active_snapshot.")] string kind,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("The row's database_name. Required for query_store, and for active_snapshot when two databases of an Azure SQL Database server share the session_id.")] string? database_name = null,
        [Description("The row's query_hash (kind query_hash).")] string? query_hash = null,
        [Description("The row's query_id (kind query_store).")] long? query_id = null,
        [Description("The row's plan_id (kind query_store); omit for the newest plan.")] long? plan_id = null,
        [Description("The row's collection_time (kind active_snapshot).")] string? collection_time = null,
        [Description("The row's session_id (kind active_snapshot).")] int? session_id = null,
        [Description("The row's request_id (kind active_snapshot); omit for 0.")] int request_id = 0,
        CancellationToken cancellationToken = default)
    {
        /* Every refusal comes before the store is touched. */
        DateTime snapshotTime = default;
        switch (kind)
        {
            case DarlingReproScript.KindQueryHash:
                if (string.IsNullOrEmpty(query_hash)) return McpHelpers.Refusal("query_hash", "kind query_hash needs the row's query_hash.");
                if (RefuseSharedHash(query_hash) is { } shared) return shared;
                break;
            case DarlingReproScript.KindQueryStore:
                if (string.IsNullOrEmpty(database_name)) return McpHelpers.Refusal("database_name", "kind query_store needs the row's database_name.");
                if (query_id is null) return McpHelpers.Refusal("query_id", "kind query_store needs the row's query_id.");
                break;
            case DarlingReproScript.KindActiveSnapshot:
                if (string.IsNullOrEmpty(collection_time)) return McpHelpers.Refusal("collection_time", "kind active_snapshot needs the row's collection_time.");
                if (session_id is null) return McpHelpers.Refusal("session_id", "kind active_snapshot needs the row's session_id.");
                if (!TryParseCollectionTime(collection_time, out snapshotTime))
                    return McpHelpers.Refusal("collection_time", "Expected the collection_time exactly as get_active_queries returned it (ISO 8601, UTC).");
                break;
            case "procedure":
                return McpHelpers.Refusal("kind", "No query text is kept for a procedure, so there is no repro script. Use kind query_hash, query_store or active_snapshot.");
            default:
                return McpHelpers.Refusal("kind", "Expected query_hash, query_store or active_snapshot.");
        }

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var isAzureSqlDb = await DarlingEngineCapability.EngineEditionAsync(postgres, resolved.ServerId, cancellationToken)
                == CollectorEngineCapability.AzureSqlDatabaseEngineEdition;
            string? text, db, planXml, isolation = null;
            switch (kind)
            {
                case DarlingReproScript.KindQueryHash:
                    db = database_name;
                    text = await DarlingReproScript.ReadQueryStatsTextAsync(postgres, resolved.ServerId, query_hash!, database_name, cancellationToken);
                    planXml = text == null ? null : await DarlingStoredPlanReader.GetQueryStatsPlanXmlByHashAsync(
                        postgres, resolved.ServerId, query_hash!, database_name, cancellationToken: cancellationToken);
                    break;
                case DarlingReproScript.KindQueryStore:
                    db = database_name;
                    text = await DarlingReproScript.ReadQueryStoreTextAsync(postgres, resolved.ServerId, database_name!, query_id!.Value, plan_id, cancellationToken);
                    if (text == QueryStoreTextStore.TextNotKept)
                    {
                        return McpHelpers.Status("unavailable",
                            "Query Store gave this query_id to another statement and the text of the earlier one was not kept, so no repro script can be built.");
                    }

                    var storedPlan = text == null ? null : await DarlingStoredPlanReader.ResolveQueryStorePlanAsync(
                        postgres, resolved.ServerId, database_name!, query_id.Value, plan_id, cancellationToken: cancellationToken);
                    /* Without a plan_id the plan found can be of an earlier statement of the id. */
                    if (plan_id is null && storedPlan?.PlanXml is not null
                        && await DarlingReproScript.ReadQueryStoreTextAsync(
                            postgres, resolved.ServerId, database_name!, query_id.Value, storedPlan.PlanId, cancellationToken) == QueryStoreTextStore.TextNotKept)
                    {
                        storedPlan = null;
                    }

                    planXml = storedPlan?.PlanXml;
                    break;
                default:
                    /* #13661: the name is part of the key on Azure SQL Database only. */
                    var keyDatabase = isAzureSqlDb ? database_name : null;
                    if (await RefuseSharedSessionAsync(postgres, resolved.ServerId, snapshotTime, session_id!.Value, request_id, keyDatabase, cancellationToken) is { } refusal)
                        return refusal;

                    (text, isolation, db) = await DarlingReproScript.ReadSnapshotTextAsync(
                        postgres, resolved.ServerId, snapshotTime, session_id.Value, request_id, keyDatabase, cancellationToken);
                    planXml = text == null ? null : await DarlingStoredPlanReader.GetQuerySnapshotPlanXmlAsync(
                        postgres, resolved.ServerId, snapshotTime, session_id.Value, request_id, live: false, databaseName: db, cancellationToken: cancellationToken);
                    break;
            }

            var script = DarlingReproScript.Build(kind, text, db, planXml, isolation, isAzureSqlDb);
            if (script == null)
            {
                /* #5233: each kind names its own collector as a literal, so the capability wiring guard (and a
                   reader) can see which collector's miss each answer reports; a variable here read as an unknown
                   name, which answers "supported" and restores the generic message. */
                var notCollected = kind switch
                {
                    DarlingReproScript.KindQueryHash => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", cancellationToken),
                    DarlingReproScript.KindQueryStore => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", cancellationToken),
                    _ => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_snapshots", cancellationToken),
                };
                /* #6211: a Query Store query whose statistics are stored but whose text was not fetched (not in its database-hour's top N). */
                if (notCollected is null && kind == DarlingReproScript.KindQueryStore)
                {
                    var reason = await DarlingStoredPlanReader.QueryStoreNotCollectedReasonAsync(
                        postgres, resolved.ServerId, database_name!, query_id!.Value, plan_id, "statement text", cancellationToken);
                    if (reason is not null)
                    {
                        notCollected = McpHelpers.Status("not_collected", reason);
                    }
                }

                return notCollected
                    ?? McpHelpers.Status("unavailable", $"No stored query text found for this {kind} key, so no repro script can be built.");
            }

            return JsonSerializer.Serialize(new
            {
                kind,
                /* Only the kind's own key fields are echoed, never stray caller params. */
                query_hash = kind == DarlingReproScript.KindQueryHash ? query_hash : null,
                database_name = kind != DarlingReproScript.KindActiveSnapshot ? database_name : null,
                query_id = kind == DarlingReproScript.KindQueryStore ? query_id : null,
                plan_id = kind == DarlingReproScript.KindQueryStore ? plan_id : null,
                collection_time = kind == DarlingReproScript.KindActiveSnapshot ? collection_time : null,
                session_id = kind == DarlingReproScript.KindActiveSnapshot ? session_id : null,
                request_id = kind == DarlingReproScript.KindActiveSnapshot ? (int?)request_id : null,
                plan_found = !string.IsNullOrEmpty(planXml),
                script,
            }, ReproJson);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_repro_script", ex);
        }
    }

    /* The two values side takes on get_blocking_plan_xml (#5236). */
    private const string BlockedSide = "blocked";
    private const string BlockingSide = "blocking";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_blocking_plan_xml"), Description(
        "Returns the raw showplan XML stored with one get_blocking row (event_time + both spids); side=blocking gives the blocker's plan. Truncated at 500KB.")]
    public static async Task<string> GetBlockingPlanXml(
        NpgsqlDataSource postgres,
        [Description("The row's event_time, exactly as get_blocking returned it.")] string event_time,
        [Description("The row's blocked_spid.")] int blocked_spid,
        [Description("The row's blocking_spid.")] int blocking_spid,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("The row's blocked_ecid; omit for 0.")] int blocked_ecid = 0,
        [Description("The row's blocking_ecid; omit for 0.")] int blocking_ecid = 0,
        [Description("blocked (default) for the blocked session's plan; blocking for the blocker's.")] string? side = BlockedSide,
        [Description("The row's database_name; omit to match any database.")] string? database_name = null,
        CancellationToken cancellationToken = default)
    {
        /* #5236: an absent side is the default, and only a value that is neither side is refused — the plan of the
           wrong process is worse than none, so it is never guessed. */
        var blockingSide = string.Equals(side, BlockingSide, StringComparison.OrdinalIgnoreCase);
        if (!blockingSide && !string.IsNullOrEmpty(side) && !string.Equals(side, BlockedSide, StringComparison.OrdinalIgnoreCase))
            return McpHelpers.Refusal("side", "Expected blocked or blocking.");

        /* The same exact-instant parse as get_active_query_plan_xml: event_time is the XE timestamp as get_blocking
           printed it ("o", naive UTC, microseconds kept), and the store compares it for equality. */
        if (!TryParseCollectionTime(event_time, out var eventTimeUtc))
            return McpHelpers.Refusal("event_time", "Expected the event_time exactly as get_blocking returned it (ISO 8601, UTC).");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var xml = await DarlingStoredPlanReader.GetBlockingPlanXmlAsync(
                postgres, resolved.ServerId, eventTimeUtc, blocked_spid, blocked_ecid, blocking_spid, blocking_ecid, blockingSide, database_name, maxOutputChars: OutputChars, cancellationToken: cancellationToken);
            if (string.IsNullOrEmpty(xml))
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "blocked_process_report", cancellationToken)
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No stored {(blockingSide ? BlockingSide : BlockedSide)} plan found for blocked_spid {blocked_spid} and blocking_spid {blocking_spid} at event_time '{event_time}'{DbSuffix(database_name)}. " +
                        "The collector captures these plans best-effort, only while the statement is still in the plan cache, so many reports have none.");

            return McpHelpers.Truncate(xml, OutputChars) ?? "No plan XML available.";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_blocking_plan_xml", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_deadlock_plan_xml"), Description(
        "Returns the raw showplan XML stored for the victim of one get_deadlocks row (collection_time + deadlock_time). Truncated at 500KB.")]
    public static async Task<string> GetDeadlockPlanXml(
        NpgsqlDataSource postgres,
        [Description("The row's collection_time, exactly as get_deadlocks returned it.")] string collection_time,
        [Description("The row's deadlock_time, exactly as get_deadlocks returned it.")] string deadlock_time,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("The row's victim_process_id; picks the right deadlock when two share both times.")] string? victim_process_id = null,
        [Description("The row's database_name; omit to match any database.")] string? database_name = null,
        CancellationToken cancellationToken = default)
    {
        /* Both stamps are the row's own and compared for equality, so each is parsed as an exact instant, never rounded. */
        if (!TryParseCollectionTime(collection_time, out var collectionTimeUtc))
            return McpHelpers.Refusal("collection_time", "Expected the collection_time exactly as get_deadlocks returned it (ISO 8601, UTC).");
        if (!TryParseCollectionTime(deadlock_time, out var deadlockTimeUtc))
            return McpHelpers.Refusal("deadlock_time", "Expected the deadlock_time exactly as get_deadlocks returned it (ISO 8601, UTC).");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var read = await DarlingStoredPlanReader.GetDeadlockVictimPlanXmlAsync(
                postgres, resolved.ServerId, collectionTimeUtc, deadlockTimeUtc, victim_process_id, database_name, maxOutputChars: OutputChars, cancellationToken: cancellationToken);

            /* Deadlocks with the same stamps that name more than one victim (whether or not each captured a plan), and no victim
               named: the plan of the wrong deadlock is worse than none (as with side above), so none is returned and the caller is
               told what picks one. */
            if (read.Ambiguous)
                return McpHelpers.Refusal("victim_process_id",
                    "More than one deadlock shares this collection_time and deadlock_time and they name different victims. Pass the row's victim_process_id to pick one.");

            var xml = read.PlanXml;
            if (string.IsNullOrEmpty(xml))
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "deadlocks", cancellationToken)
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No stored victim plan found for the deadlock at deadlock_time '{deadlock_time}' (collection_time '{collection_time}'){DbSuffix(database_name)}. " +
                        "The collector captures the victim's plan best-effort, only while the statement is still in the plan cache, so many deadlocks have none.");

            return McpHelpers.Truncate(xml, OutputChars) ?? "No plan XML available.";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_deadlock_plan_xml", ex);
        }
    }

    /// <summary>" in database 'X'" when a database was supplied, else empty — keeps the miss message honest
    /// about the coarse-vs-fine key the caller actually used.</summary>
    private static string DbSuffix(string? databaseName) =>
        string.IsNullOrEmpty(databaseName) ? "" : $" in database '{databaseName}'";

    /// <summary>" (plan_id N)" when a plan_id was supplied, else empty.</summary>
    /// <summary>The answer for a plan_id that Query Store gave to another plan (#14494).</summary>
    private static string ReusedPlanIdStatus(long planId, string databaseName, long queryId) =>
        McpHelpers.Status(
            "unavailable",
            $"plan_id {planId} in database '{databaseName}' now belongs to another plan (the database was created again or its Query Store was cleared), so the plan query_id {queryId} ran is not stored any more.");

    private static string PlanSuffix(long? planId) =>
        planId is null ? "" : $" (plan_id {planId})";
}
