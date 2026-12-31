using System;
using System.ComponentModel;
using System.Threading;
using ModelContextProtocol.Server;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

using PerformanceMonitorLite;
using PerformanceMonitor.Collectors;
namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpPlanTools
{
    /// <summary>
    /// #4348: said when the statement filter withheld a plan whole, so the analysis is skipped instead of reading the
    /// placeholder as XML and reporting a parse error. Worded once for the four analysis tools.
    /// </summary>
    internal const string WithheldPlanMessage = "This plan was withheld by the statement filter, so it was not analysed.";

    /// <summary>
    /// Where <c>get_plan_xml</c> cuts a plan for transport (500 KB of characters, as its description says). The same number goes to
    /// the plan read (#4348) so the statement filter stops walking a very large plan, and <see cref="McpHelpers.Truncate"/> cuts
    /// the filtered plan, never the raw one: a cut plan is not well-formed XML.
    /// </summary>
    internal const int PlanXmlOutputChars = 512_000;

    /// <summary>
    /// #4348: the one place a stored plan is read for an MCP tool, so the plan a tool holds is always the filtered plan. Nothing else
    /// in this file calls the plan reads on <see cref="LocalDataService"/> (a source scan pins that), which stay raw for Lite's own
    /// windows. Mirrors Darling's <c>DarlingStoredPlanReader</c>. <paramref name="maxOutputChars"/> is where the caller cuts the plan.
    /// </summary>
    internal static async Task<string?> ReadQueryStatsPlanAsync(
        LocalDataService dataService, int serverId, string queryHash, int maxOutputChars = int.MaxValue) =>
        FilterStoredPlan(await dataService.GetCachedQueryPlanAsync(serverId, queryHash), maxOutputChars);

    /// <summary>The procedure twin of <see cref="ReadQueryStatsPlanAsync"/> (see there).</summary>
    internal static async Task<string?> ReadProcedurePlanAsync(
        LocalDataService dataService, int serverId, string planHandle, int maxOutputChars = int.MaxValue, CancellationToken cancellationToken = default) =>
        FilterStoredPlan(await dataService.GetCachedProcedurePlanAsync(serverId, planHandle, cancellationToken), maxOutputChars);

    /// <summary>The live Query Store fetch of <see cref="ReadQueryStatsPlanAsync"/>'s family (see there).</summary>
    internal static async Task<string?> ReadQueryStorePlanAsync(
        string connectionString, string databaseName, long planId, int maxOutputChars = int.MaxValue) =>
        FilterStoredPlan(await LocalDataService.FetchQueryStorePlanAsync(connectionString, databaseName, planId), maxOutputChars);

    /// <summary>
    /// #10842: the live fetch behind <c>get_query_store_regressions</c> (see <see cref="McpQueryStoreLivePlans"/>): the plans of several
    /// plan_ids, one connection and one query per database, inside one budget. The plans come back raw, so the caller passes each through
    /// <see cref="FilterStoredPlan"/> before it reads a value out of it.
    /// </summary>
    internal static Task<LiveQueryStorePlans> FetchLiveQueryStorePlansAsync(
        ServerManager serverManager, string storageName, IReadOnlyDictionary<string, IReadOnlyList<long>> planIdsByDatabase,
        TimeSpan budget, CancellationToken cancellationToken)
        => LocalDataService.FetchQueryStorePlansAsync(
            LiveQueryStoreConnectionString(serverManager, storageName), planIdsByDatabase, budget, cancellationToken);

    /// <summary>#11245: <see cref="FetchLiveQueryStorePlansAsync"/> on a first connection the caller already opened (it owns it). Raw plans, as there.</summary>
    internal static Task<LiveQueryStorePlans> FetchLiveQueryStorePlansOnAsync(
        string connectionString, Microsoft.Data.SqlClient.SqlConnection opened, IReadOnlyDictionary<string, IReadOnlyList<long>> planIdsByDatabase,
        TimeSpan budget, CancellationToken cancellationToken)
        => LocalDataService.FetchQueryStorePlansAsync(connectionString, planIdsByDatabase, budget, cancellationToken, opened);

    /// <summary>#13652: <see cref="FetchLiveQueryStorePlansAsync"/> with a connection per database (<see cref="LiveQueryStoreConnectionPerDatabaseAsync"/>). Raw plans, as there.</summary>
    internal static Task<LiveQueryStorePlans> FetchLiveQueryStorePlansPerDatabaseAsync(
        Func<string, string> connectionStringFor, IReadOnlyDictionary<string, IReadOnlyList<long>> planIdsByDatabase,
        TimeSpan budget, CancellationToken cancellationToken)
        => LocalDataService.FetchQueryStorePlansPerDatabaseAsync(connectionStringFor, planIdsByDatabase, budget, cancellationToken);

    /// <summary>#11245: the connection string of the live Query Store fetch for the server whose storage name is given. Throws when the server is not enabled.</summary>
    internal static string LiveQueryStoreConnectionString(ServerManager serverManager, string storageName)
        => serverManager.CredentialResolver.GetConnectionString(LiveQueryStoreServer(serverManager, storageName));

    /// <summary>
    /// #13652: the connection string per database of the live Query Store fetch, for an Azure SQL Database server registered without a
    /// database. Null for every other server, whose one connection reads all its databases. The edition is the connection check's, else
    /// <paramref name="storedEdition"/>'s. Throws when the server is not enabled.
    /// </summary>
    internal static async Task<Func<string, string>?> LiveQueryStoreConnectionPerDatabaseAsync(
        ServerManager serverManager, string storageName, Func<Task<int>> storedEdition)
    {
        var server = LiveQueryStoreServer(serverManager, storageName);
        if (AzureSweepScope.OwnDatabaseOrEmpty(server.DatabaseName?.Trim()).Count > 0)
            return null;

        var edition = serverManager.GetConnectionStatus(server.Id).SqlEngineEdition;
        if (edition == CollectorEngineCapability.UnknownEngineEdition)
            edition = await storedEdition();
        return edition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition
            ? databaseName => serverManager.CredentialResolver.GetLivePlanConnectionString(server, edition, databaseName)
            : null;
    }

    private static ServerConnection LiveQueryStoreServer(ServerManager serverManager, string storageName) =>
        serverManager.GetEnabledServers().Find(s =>
            string.Equals(RemoteCollectorService.GetServerNameForStorage(s), storageName, StringComparison.OrdinalIgnoreCase))
            ?? throw new InvalidOperationException("no connection details for this server");

    /// <summary>
    /// The statement filter's XML judge over a plan read. A missing plan stays missing, and a plan the judge cannot finish comes back
    /// as the placeholder, never as the raw text.
    /// </summary>
    internal static string? FilterStoredPlan(string? xml, int maxOutputChars = int.MaxValue) =>
        string.IsNullOrEmpty(xml) ? xml : SensitiveStatements.Xml(xml, maxOutputChars) ?? SensitiveStatements.PlaceholderText;

    /// <summary>#12847: the refusal for a negative offset, asked before any plan is read.</summary>
    private static string? RefuseStatementOffset(int statementOffset) =>
        statementOffset < 0 ? McpHelpers.Refusal("statement_offset", "statement_offset must be 0 or more.") : null;

    /// <summary>
    /// #4348: how every plan-analysis tool here turns plan XML into its result. The statement filter runs first, because the analysis
    /// lifts parameter values and statement text into fields the JSON sweep cannot pair with their statement. A plan the filter
    /// withholds whole is answered with <see cref="WithheldPlanMessage"/>. Not in <c>McpPlanAnalysisFormatter.BuildAnalysisResult</c>,
    /// which the desktop Dashboard also calls.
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

    /// <summary>
    /// What every Lite plan read answers when it finds no plan text. <c>CollectorContext.CapturePlanXml</c> defaults to false and Lite
    /// never sets it, so <c>query_stats.query_plan_xml</c> is NULL on every Lite row. The answer says so instead of blaming an eviction.
    /// </summary>
    internal const string PlansNotKeptMessage =
        "Lite does not keep query plans. Pass the plan XML to analyze_plan_xml, or use Darling, which keeps them.";

    /// <summary>
    /// The miss answer for a plan read over a column Lite never fills: <c>not_collected</c> with <see cref="PlansNotKeptMessage"/>.
    /// It holds no capability call on purpose: each tool asks <c>McpEngineCapability.NotCollectedStatusAsync</c> itself with its own
    /// literal collector (the source guards map each gate call to its tool), and falls back to this only when the engine CAN collect the read.
    /// Called only after the read found nothing.
    /// </summary>
    internal static string PlansNotKept() => McpHelpers.Status("not_collected", PlansNotKeptMessage);

    [McpServerTool(Name = "analyze_query_plan"), Description(
        "Analyzes query_hash's latest plan. No plan: not_collected on Lite or if engine lacks query_stats, else unavailable. " +
        "Per statement: warnings; missing_indexes labelled impact_basis, with create_statement, the optimizer's suggested CREATE INDEX for this statement: " +
        "corroboration for a statement already measured slow, never a diagnosis; every row carries the fixed caveat (regression risk for other plans, write cost); " +
        "parameters; memory_grant; top_operators by operators_ranked_by, with operators_returned / total_operators / truncated. " +
        "actual_* are null, not 0, without runtime stats. " +
        "<<GUIDE>> " +
        "Analyzes an execution plan from the plan cache by query_hash. Use after get_top_queries_by_cpu to understand why a query is expensive. Returns warnings (one entry per distinct finding, count being its copies; warning_count entries, warning_occurrences copies; a statement over the 32 KB reply budget by itself leaves off its lowest-severity entries, flagged by budget_truncated and budget_note), missing indexes (column lists, the optimizer's statement-scoped impact estimate labelled impact_basis, and create_statement, the optimizer's suggested CREATE INDEX for this statement: corroboration for a statement already measured slow, never a diagnosis, and every row carries the fixed caveat, the estimate is per-statement, an index is a per-table commitment with write cost and regression risk for other plans, so test it), parameters, memory grants, and top_operators, a stated cut of the operators_cap most expensive operators per statement, with operators_returned / total_operators / truncated, ranked by operators_ranked_by: measured self_elapsed_ms (the operator's own time, its children's time excluded, null on an exchange, whose elapsed is time waiting on its neighbours rather than work, so it ranks after every operator with an own time) when the plan has runtime statistics, otherwise the optimizer's cost_percent estimate. On an estimated plan, an operator whose own cost cannot be told (its subtree cost is capped at the statement cost, or a child's is) is not ranked by cost: not_ranked_cost_unknown lists it with the reason, and a top_operators row carries a cost_note when its cost_percent of 0 is no measurement. In top_operators, estimated_rows is the optimizer's estimate for one execution and actual_rows is the total across every execution, so set actual_rows beside expected_rows, the estimate times actual_executions on the inner side of a Nested Loops join and the estimate itself everywhere else; expected_rows and actual_executions are null without runtime statistics. In memory_grant, serial_desired_kb and serial_required_kb are the optimizer's figures for a serial run, which a cached plan carries too; desired_kb is null, not 0, when the plan does not carry it; requested_kb, granted_kb, max_used_kb and grant_wait_ms are null when the statement has no runtime figures. cardinality_model is null when the plan does not name it. " +
        "Lite never captures plans, so on Lite a miss is always not_collected and never a sign the plan was evicted from the cache: pass the plan XML to analyze_plan_xml, or use Darling, which keeps plans. Each statement also lists statistics_loaded: the statistics the optimizer loaded while compiling the statement (OptimizerStatsUsage; the plan does not say which drove the estimates), most-modified first, capped at statistics_cap, with modification_count, table_rows, modified_percent, stale_at_compile (true when modification_count passed the SQL Server 2016+ automatic update threshold at compatibility level 130 or higher, using the plan's table cardinality n: 500 when n is 500 or less, otherwise the smaller of 500 + 0.2 x n and sqrt(1000 x n): a lead about the statistic's state at compile, not a cause of the estimate or plan shape; approximate, since SQL Server measures rows at the statistic's last update and temp tables use other thresholds, and compatibility levels below 130 use 500 + 20% of the rows; null when table_rows is null), last_update (server local time) and sampling_percent as of compile; statistics_status says recorded, not_in_plan or no_query_plan. When not every statement fits, they are paged, those with warnings or missing indexes first (severity, then benefit), then by estimated_cost, listed in plan order with statement_ordinal; pass next_statement_offset back as statement_offset.")]
    public static async Task<string> AnalyzeQueryPlan(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("The query_hash value from get_top_queries_by_cpu.")] string query_hash,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Statements to skip, most important first (a page start). Default 0; use next_statement_offset when the reply has one. It counts in the latest plan, which can change between calls.")] int statement_offset = 0,
        CancellationToken cancellationToken = default)
    {
        if (RefuseStatementOffset(statement_offset) is { } refusal)
            return refusal;

        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var xml = await ReadQueryStatsPlanAsync(dataService, resolved.ServerId, query_hash);
            /* Lite never fills query_stats.query_plan_xml, so a miss here is not "evicted from the plan cache":
               it is "Lite does not keep plans". The engine-capability answer still comes first. */
            if (string.IsNullOrEmpty(xml))
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "query_stats")
                    ?? PlansNotKept();

            // #4530: one store read per call so rule 38 can see the server's edition/MAXDOP.
            var metadata = await dataService.GetServerMetadataForPlanAnalysisAsync(resolved.ServerId, cancellationToken: cancellationToken);
            return AnalyzeFilteredPlan(xml, resolved.DisplayName, "query_stats", query_hash, App.AnalyzerConfig, metadata, cancellationToken, statementOffset: statement_offset);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("analyze_query_plan", ex);
        }
    }

    [McpServerTool(Name = "analyze_procedure_plan"), Description(
        "Analyzes a procedure's stored plan by sql_handle (Darling) or plan_handle (Lite). No plan: not_collected on Lite or if engine lacks procedure_stats, else unavailable. " +
        "Per statement: warnings; missing_indexes labelled impact_basis, with create_statement, the optimizer's suggested CREATE INDEX for this statement: " +
        "corroboration for a statement already measured slow, never a diagnosis; every row carries the fixed caveat (regression risk for other plans, write cost); " +
        "parameters; memory_grant; top_operators by operators_ranked_by, with operators_returned / total_operators / truncated. " +
        "<<GUIDE>> " +
        "Analyzes an execution plan from procedure stats by plan_handle. " +
        "Use after get_top_procedures_by_cpu to understand why a procedure is expensive. " +
        "Returns warnings (one entry per distinct finding, count being its copies; warning_count entries, warning_occurrences copies; a statement over the 32 KB reply budget by itself leaves off its lowest-severity entries, flagged by budget_truncated and budget_note), missing indexes (column lists, the optimizer's statement-scoped impact estimate labelled impact_basis, and create_statement, the optimizer's suggested CREATE INDEX for this statement: corroboration for a statement already measured slow, never a diagnosis, and every row carries the fixed caveat, the estimate is per-statement, an index is a per-table commitment with write cost and regression risk for other plans, so test it), parameters, memory grants, and top_operators, a stated cut of the operators_cap most expensive operators per statement, with operators_returned / total_operators / truncated, ranked by operators_ranked_by: measured self_elapsed_ms (the operator's own time, its children's time excluded, null on an exchange, whose elapsed is time waiting on its neighbours rather than work, so it ranks after every operator with an own time) when the plan has runtime statistics, otherwise the optimizer's cost_percent estimate. On an estimated plan, an operator whose own cost cannot be told (its subtree cost is capped at the statement cost, or a child's is) is not ranked by cost: not_ranked_cost_unknown lists it with the reason, and a top_operators row carries a cost_note when its cost_percent of 0 is no measurement. In top_operators, estimated_rows is the optimizer's estimate for one execution and actual_rows is the total across every execution, so set actual_rows beside expected_rows, the estimate times actual_executions on the inner side of a Nested Loops join and the estimate itself everywhere else; expected_rows and actual_executions are null without runtime statistics. In memory_grant, serial_desired_kb and serial_required_kb are the optimizer's figures for a serial run, which a cached plan carries too; desired_kb is null, not 0, when the plan does not carry it; requested_kb, granted_kb, max_used_kb and grant_wait_ms are null when the statement has no runtime figures. cardinality_model is null when the plan does not name it. " +
        "Lite never captures plans, so on Lite a miss is always not_collected and never a sign the plan was evicted from the cache: pass the plan XML to analyze_plan_xml, or use Darling, which keeps plans. Each statement also lists statistics_loaded: the statistics the optimizer loaded while compiling the statement (OptimizerStatsUsage; the plan does not say which drove the estimates), most-modified first, capped at statistics_cap, with modification_count, table_rows, modified_percent, stale_at_compile (true when modification_count passed the SQL Server 2016+ automatic update threshold at compatibility level 130 or higher, using the plan's table cardinality n: 500 when n is 500 or less, otherwise the smaller of 500 + 0.2 x n and sqrt(1000 x n): a lead about the statistic's state at compile, not a cause of the estimate or plan shape; approximate, since SQL Server measures rows at the statistic's last update and temp tables use other thresholds, and compatibility levels below 130 use 500 + 20% of the rows; null when table_rows is null), last_update (server local time) and sampling_percent as of compile; statistics_status says recorded, not_in_plan or no_query_plan. When not every statement fits, they are paged, those with warnings or missing indexes first (severity, then benefit), then by estimated_cost, listed in plan order with statement_ordinal; pass next_statement_offset back as statement_offset. Accepts task mode (MCP Tasks): a client that sends the Tasks extension gets a task handle at once and reads this same result with tasks/get, or stops the work with tasks/cancel. Any other client gets the result in the call.")]
    public static async Task<string> AnalyzeProcedurePlan(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("The plan_handle value from get_top_procedures_by_cpu.")] string plan_handle,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Statements to skip, most important first (a page start). Default 0; use next_statement_offset when the reply has one. It counts in the latest plan, which can change between calls.")] int statement_offset = 0,
        CancellationToken cancellationToken = default)
    {
        if (RefuseStatementOffset(statement_offset) is { } refusal)
            return refusal;

        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var xml = await ReadProcedurePlanAsync(dataService, resolved.ServerId, plan_handle, cancellationToken: cancellationToken);
            /* GetCachedProcedurePlanAsync reads the same query_stats.query_plan_xml (matched on plan_handle), which
               Lite never fills, so this miss is "Lite does not keep plans" too. The engine answer stays first. */
            if (string.IsNullOrEmpty(xml))
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "procedure_stats")
                    ?? PlansNotKept();

            // #4530: one store read per call so rule 38 can see the server's edition/MAXDOP.
            var metadata = await dataService.GetServerMetadataForPlanAnalysisAsync(resolved.ServerId, cancellationToken: cancellationToken);
            return AnalyzeFilteredPlan(xml, resolved.DisplayName, "procedure_stats", plan_handle, App.AnalyzerConfig, metadata, cancellationToken, statementOffset: statement_offset);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("analyze_procedure_plan", ex);
        }
    }

    [McpServerTool(Name = "analyze_query_store_plan"), Description(
        "Analyzes an execution plan from Query Store by database name and plan ID. " +
        "Fetches the plan on-demand from the monitored SQL Server instance. " +
        "Use after get_query_store_top to understand why a query is expensive. Per statement: warnings, one entry per distinct finding (count = its copies; warning_count = groups, warning_occurrences = copies; a statement over 32 KB by itself leaves off its lowest-severity groups first, flagged by budget_truncated / budget_note). On an estimated plan, an operator whose own cost cannot be told (its subtree cost is capped at the statement cost, or a child's is) is not ranked by cost: not_ranked_cost_unknown lists it with the reason, and a top_operators row carries a cost_note when its cost_percent of 0 is no measurement. In top_operators, estimated_rows is the optimizer's estimate for one execution and actual_rows is the total across every execution, so set actual_rows beside expected_rows, the estimate times actual_executions on the inner side of a Nested Loops join and the estimate itself everywhere else; expected_rows and actual_executions are null without runtime statistics. In memory_grant, serial_desired_kb and serial_required_kb are the optimizer's figures for a serial run, which a cached plan carries too; desired_kb is null, not 0, when the plan does not carry it; requested_kb, granted_kb, max_used_kb and grant_wait_ms are null when the statement has no runtime figures. cardinality_model is null when the plan does not name it. Each statement lists statistics_loaded: the statistics the optimizer loaded while compiling the statement (OptimizerStatsUsage; the plan does not say which drove the estimates), most-modified first, capped at statistics_cap, with modification_count, table_rows, modified_percent, stale_at_compile (true when modification_count passed the SQL Server 2016+ automatic update threshold at compatibility level 130 or higher, using the plan's table cardinality n: 500 when n is 500 or less, otherwise the smaller of 500 + 0.2 x n and sqrt(1000 x n): a lead about the statistic's state at compile, not a cause of the estimate or plan shape; approximate, since SQL Server measures rows at the statistic's last update and temp tables use other thresholds, and compatibility levels below 130 use 500 + 20% of the rows; null when table_rows is null), last_update (server local time) and sampling_percent as of compile; statistics_status says recorded, not_in_plan or no_query_plan. When not every statement fits, they are paged, those with warnings or missing indexes first (severity, then benefit), then by estimated_cost, listed in plan order with statement_ordinal; pass next_statement_offset back as statement_offset.")]
    public static async Task<string> AnalyzeQueryStorePlan(
        /* Injected for the engine-capability miss alone (#2532): unlike its three siblings this tool
           fetches the plan LIVE from the monitored instance rather than from the store, so the store
           handle is not otherwise needed here — but the capability question is the same question, and
           Darling's twin asks it, so the two SKUs must not answer differently. */
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("The database_name from get_query_store_top.")] string database_name,
        [Description("The plan_id from get_query_store_top.")] long plan_id,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Statements to skip, most important first (a page start). Default 0; use next_statement_offset when the reply has one.")] int statement_offset = 0,
        CancellationToken cancellationToken = default)
    {
        if (RefuseStatementOffset(statement_offset) is { } refusal)
            return refusal;

        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            /* Find the server connection to build a connection string */
            var server = serverManager.GetEnabledServers().Find(s =>
            {
                var storageName = RemoteCollectorService.GetServerNameForStorage(s);
                return string.Equals(storageName, resolved.ServerName, StringComparison.OrdinalIgnoreCase);
            });

            if (server == null)
                return $"Could not find connection details for server '{resolved.DisplayName}'.";

            /* #13640: the connection check's edition, else the stored one. */
            var edition = serverManager.GetConnectionStatus(server.Id).SqlEngineEdition;
            if (edition == CollectorEngineCapability.UnknownEngineEdition)
                edition = await McpEngineCapability.EngineEditionAsync(dataService, resolved.ServerId);
            var connectionString = serverManager.CredentialResolver.GetLivePlanConnectionString(server, edition, database_name);

            /* Deliberately NOT PlansNotKept: this tool reads no stored plan column. It fetches the plan from
               Query Store on the monitored instance, so "no plan found" here is a statement about that instance
               (Query Store off, plan purged) and stays true. */
            var xml = await ReadQueryStorePlanAsync(connectionString, database_name, plan_id);

            if (string.IsNullOrEmpty(xml))
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "query_store")
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No plan found for plan_id {plan_id} in database '{database_name}'. Query Store may not be enabled or the plan may have been purged.");

            // #4530: one store read per call so rule 38 can see the server's edition/MAXDOP.
            var metadata = await dataService.GetServerMetadataForPlanAnalysisAsync(resolved.ServerId, cancellationToken: cancellationToken);
            /* #11919: the statement's query_hash is the one Query Store holds for the plan's query, never the hash the plan XML
               carries, so every plan of one query reports one hash. A query row without a hash reports null. When the read
               itself fails the plan is still analysed, and its XML hash passes the same plan-hash guard as every other source. */
            KnownQueryHash? queryHash = null;
            try
            {
                queryHash = new KnownQueryHash(await LocalDataService.FetchQueryStoreQueryHashAsync(connectionString, database_name, plan_id, cancellationToken));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                queryHash = null;
            }

            return AnalyzeFilteredPlan(xml, resolved.DisplayName, "query_store", $"{database_name}:{plan_id}", App.AnalyzerConfig, metadata, cancellationToken, queryHash, statementOffset: statement_offset);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("analyze_query_store_plan", ex);
        }
    }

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
            return AnalyzeFilteredPlan(plan_xml, null, "xml", null, App.AnalyzerConfig, null, cancellationToken, statementOffset: statement_offset);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("analyze_plan_xml", ex);
        }
    }

    [McpServerTool(Name = "get_plan_xml"), Description(
        "Returns the raw showplan XML for a query identified by query_hash. " +
        "Lite does not keep plans, so a miss is not_collected; use analyze_plan_xml. " +
        "Truncated at 500KB.")]
    public static async Task<string> GetPlanXml(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("The query_hash value from get_top_queries_by_cpu.")] string query_hash,
        [Description("Server name or display name.")] string? server_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var xml = await ReadQueryStatsPlanAsync(dataService, resolved.ServerId, query_hash, PlanXmlOutputChars);
            if (string.IsNullOrEmpty(xml))
                return await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "query_stats")
                    ?? PlansNotKept();

            return McpHelpers.Truncate(xml, PlanXmlOutputChars) ?? "No plan XML available.";
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_plan_xml", ex);
        }
    }

}
