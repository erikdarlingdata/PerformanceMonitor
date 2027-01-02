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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgDrillDownCollector
{
    /// <summary>
    /// The newest plan handle for the hash in the finding's database (<c>$3</c>), or in any database when <c>$3</c> is empty (#8317),
    /// with the statement's byte offsets from the same row (#9195), NULL on a row collected before they were stored. As Lite's lookup,
    /// except the two text sort keys are <c>COLLATE "C"</c> (DuckDB's binary order) so a tie on time takes the row Lite's batch read
    /// takes (#11246).
    /// </summary>
    public const string PlanHandleLookupSql = @"
SELECT plan_handle, statement_start_offset, statement_end_offset
FROM v_query_stats
WHERE server_id = $1
AND   query_hash = $2
AND   ($3 = '' OR database_name = $3)
AND   plan_handle IS NOT NULL AND plan_handle != ''
ORDER BY collection_time DESC, database_name COLLATE ""C"" NULLS FIRST, plan_handle COLLATE ""C"", statement_start_offset NULLS LAST
LIMIT 1";

    /// <summary>
    /// For findings that have query hashes (bad actors), fetches the plan live via IPlanFetcher, then runs PlanAnalyzer to surface
    /// warnings and missing indexes. Nothing is stored.
    /// </summary>
    private async Task CollectPlanAnalysis(AnalysisFinding finding, AnalysisContext context)
    {
        if (finding.DrillDown == null || _planFetcher == null) return;

        // Only analyze plans for bad actor findings (1 plan each).
        // Skip top_cpu_queries (5 plans would be too heavy).
        if (!finding.RootFactKey.StartsWith("BAD_ACTOR_", StringComparison.OrdinalIgnoreCase)) return;

        var queryHash = finding.RootFactKey.Replace("BAD_ACTOR_", "");
        if (string.IsNullOrEmpty(queryHash)) return;

        // Look up plan_handle and the statement's offsets from the store for this query_hash in the finding's database
        // (#8317). The offsets come from the same newest row as the handle (#9195).
        string? planHandle = null;
        int? statementStartOffset = null;
        int? statementEndOffset = null;
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PlanHandleLookupSql, connection) { CommandTimeout = DrillDownCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(queryHash);
            cmd.Parameters.AddWithValue(finding.DatabaseName ?? "");

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (await reader.ReadAsync(context.CancellationToken) && !reader.IsDBNull(0))
            {
                planHandle = reader.GetString(0);
                /* A row collected before the offsets were stored has neither: the whole batch's plan is fetched. */
                if (!reader.IsDBNull(1) && !reader.IsDBNull(2))
                {
                    statementStartOffset = reader.GetInt32(1);
                    statementEndOffset = reader.GetInt32(2);
                }
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* No plan_handle for this hash — the fetch below has nothing to ask for. An abandonment
               is NOT swallowed here (#2443). */
            return;
        }

        if (string.IsNullOrEmpty(planHandle)) return;

        // Fetch plan XML live from SQL Server: the bad actor's own statement when its offsets are known, because a batch
        // plan can carry many statements and megabytes of XML (#9195).
        var planXml = statementStartOffset is { } start && statementEndOffset is { } end
            ? await _planFetcher.FetchStatementPlanXmlAsync(context.ServerId, finding.DatabaseName, planHandle, start, end, context.CancellationToken)
            : await _planFetcher.FetchPlanXmlAsync(context.ServerId, finding.DatabaseName, planHandle, context.CancellationToken);
        if (string.IsNullOrEmpty(planXml)) return;
        // #4348: the plan is judged BEFORE it is analyzed. A warning quotes up to 300 characters of a predicate or
        // a statement from the plan, so a statement the filter withholds must reach the analyzer already withheld,
        // with its predicates and parameter values: each quote is then judged with its statement.
        planXml = SensitiveStatements.Xml(planXml)!;

        try
        {
            var plan = ShowPlanParser.Parse(planXml, context.CancellationToken);
            // #4551: a parse-error plan still carries parser-extracted content (SQL Server's own
            // plan warnings and missing-index suggestions), so it can't be treated as empty; return
            // before that content is read. PlanAnalysisPipeline.Run separately skips analysis on it.
            if (!string.IsNullOrWhiteSpace(plan.ParseError))
                return;

            // #4530/#4597: the store read rule 38 needs to see the server's edition/MAXDOP. The finding's database scopes
            // the read when the fact carries one (#8317). It is read once per pass and database name (#11353).
            var metadata = await ServerMetadataOncePerPassAsync(context, finding.DatabaseName);
            PlanAnalysisPipeline.Run(plan, _analyzerConfig, metadata, context.CancellationToken);

            // #4514: includes statements nested inside a stored procedure or UDF body, so a
            // finding inside an EXEC <procedure> plan's body reaches the drill-down.
            var allWarnings = PlanStatements.EnumerateAll(plan)
                .Where(s => s.RootNode != null)
                .SelectMany(s =>
                {
                    var nodeWarnings = new List<PlanNode>();
                    CollectPlanNodes(s.RootNode!, nodeWarnings);
                    return s.PlanWarnings
                        .Concat(nodeWarnings.SelectMany(n => n.Warnings));
                })
                .ToList();

            var missingIndexes = plan.AllMissingIndexes;

            if (allWarnings.Count == 0 && missingIndexes.Count == 0) return;

            /* #11912: the warnings go through the grouping the plan tools use (one entry per type and text with a count, a left-off
               figure when the list is cut), not one line per copy. warning_count counts groups, total_warning_occurrences copies. */
            var block = new Dictionary<string, object?> { ["query_hash"] = queryHash };
            foreach (var (key, value) in McpPlanAnalysisFormatter.DrillDownWarnings(allWarnings, 10, 300))
                block[key] = value;
            block["missing_indexes"] = missingIndexes.Take(5).Select(idx => new
            {
                table = $"{idx.Schema}.{idx.Table}",
                impact = idx.Impact,
                create_statement = idx.CreateStatement
            }).ToList();
            finding.DrillDown["plan_analysis"] = block;
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            // Plan parsing can fail on malformed XML — skip silently. An abandonment is NOT
            // swallowed here (#2443).
        }
    }

    public static string PlanAdvisoryXmlSql => PgFactCollector.PlanAdvisorySql;

    /// <summary>What a pass has read for its findings so far, so findings that need the same figure read it once (#11353).</summary>
    private sealed class PassReads
    {
        internal readonly object Gate = new();
        internal readonly Dictionary<string, Task<(ServerMetadata? Metadata, bool Succeeded)>> Metadata = new(StringComparer.Ordinal);
    }

    private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<AnalysisContext, PassReads> s_passReads = new();

    /// <summary>
    /// Called with the database name of each store read of the server metadata that <see cref="ServerMetadataOncePerPassAsync"/> starts. Null in
    /// the product. A test counts the reads through it.
    /// </summary>
    internal Action<string?>? ServerMetadataReadObserver { get; set; }

    /// <summary>
    /// Called with the database name by each finding that holds the read of the server metadata and is about to wait on it, the one that
    /// started it too. Null in the product. A test that holds the read open uses it to know who is waiting before it stops one.
    /// </summary>
    internal Action<string?>? ServerMetadataWaitObserver { get; set; }

    /// <summary>
    /// <see cref="DarlingServerMetadataReader"/>'s metadata, read once per pass and database name (#11353, Lite's #11246). Runs on the pass
    /// token, so a finding stopped by the drill-down deadline does not stop the read others await. A failed or cancelled read
    /// is not kept (the reader answers <c>null</c> for failure and for no rows, so its outcome flag tells them apart).
    /// <para>If every waiter stops, the read holds one pooled connection until the pass token or
    /// <c>StorageCommandDeadlines.McpReadSeconds</c>.</para>
    /// </summary>
    private async Task<ServerMetadata?> ServerMetadataOncePerPassAsync(AnalysisContext context, string? databaseName)
    {
        var reads = s_passReads.GetOrCreateValue(context);
        Task<(ServerMetadata? Metadata, bool Succeeded)> read;
        lock (reads.Gate)
        {
            var key = databaseName ?? "";
            if (!reads.Metadata.TryGetValue(key, out var kept)
                || (kept.IsCompleted && (kept.IsFaulted || kept.IsCanceled || !kept.Result.Succeeded)))
            {
                ServerMetadataReadObserver?.Invoke(databaseName);
                kept = DarlingServerMetadataReader.ReadWithOutcomeAsync(_postgres, context.ServerId, databaseName, context.PassToken);
                reads.Metadata[key] = kept;
            }

            read = kept;
        }

        ServerMetadataWaitObserver?.Invoke(databaseName);
        return (await read.WaitAsync(context.CancellationToken)).Metadata;
    }

    /// <summary>
    /// Re-parses the top-10-by-cost collected plans and attaches missing indexes and plan warnings to a MISSING_INDEX or
    /// PLAN_WARNING drill-down, since Fact.Metadata is numeric. Best-effort.
    /// <para>#8570: uses the fact pass's plans (<see cref="AnalysisContext.PlanAdvisoryPlanXmls"/>) when present, else reads
    /// the same statement.</para>
    /// </summary>
    private async Task CollectPlanAdvisoryDetail(AnalysisFinding finding, AnalysisContext context, HashSet<string> pathKeys)
    {
        try
        {
            var planXmls = context.PlanAdvisoryPlanXmls is { } passPlans
                ? passPlans.Select(planXml => SensitiveStatements.Xml(planXml)!).ToList() // #4348: judged before the analyzer quotes it
                : await ReadPlanAdvisoryXmlsAsync(context);

            if (planXmls.Count == 0)
                return;

            // #4530/#4597: the store read rule 38 needs to see the server's edition/MAXDOP, once per pass (#11353).
            // This aggregates plans across whatever databases fed the top-10-by-cost set (no single database
            // name), so Database stays null here.
            var metadata = await ServerMetadataOncePerPassAsync(context, null);
            var details = PlanAdvisoryAggregator.ExtractCancellable(planXmls, _analyzerConfig, metadata, context.CancellationToken);

            if (pathKeys.Contains("MISSING_INDEX") && details.MissingIndexes.Count > 0)
            {
                finding.DrillDown!["missing_indexes"] = details.MissingIndexes
                    .Select(i => (i.Index, Query: CostliestQuery(i, context.MissingIndexQueryCosts)))
                    .OrderByDescending(i => i.Query.Cost?.CpuMs ?? -1)
                    .ThenByDescending(i => i.Index.Impact)
                    .Take(5)
                    .Select(i => new
                    {
                        database = i.Index.Database,
                        table = $"{i.Index.Schema}.{i.Index.Table}",
                        impact = Math.Round(i.Index.Impact, 1),
                        create_statement = i.Index.CreateStatement,
                        query_hash = i.Query.Statement.QueryHash,
                        query_text = StatementPreview(i.Query.Statement.StatementText),
                        runs = i.Query.Cost?.Runs,
                        avg_cpu_ms = Rounded(i.Query.Cost?.AvgCpuMs),
                        avg_reads = Rounded(i.Query.Cost?.AvgReads),
                        cpu_share_percent = Rounded(i.Query.Cost?.CpuShare * 100)
                    })
                    .ToList();
            }

            if (pathKeys.Contains("PLAN_WARNING") && details.Warnings.Count > 0)
            {
                finding.DrillDown!["plan_warnings"] = details.Warnings
                    .OrderByDescending(w => w.Severity)
                    .Take(5)
                    .Select(w => new
                    {
                        type = w.WarningType,
                        severity = w.Severity.ToString(),
                        message = McpHelpers.Truncate(w.Message, 300)
                    })
                    .ToList();
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            // Plan read/parse can fail on malformed XML — skip, the detail is best-effort.
            // An abandonment is NOT swallowed here (#2443).
        }
    }

    /// <summary>
    /// The statement of a suggestion whose query used the most CPU, with that cost. Without any cost it is the statement with the
    /// highest impact. The cost is the one of the index's own database: the same query text has one hash in every database. A query
    /// that only ran from other databases gets the cost of the one where it used the most CPU. A query that ran in the index's database
    /// with unknown CPU gets no cost.
    /// </summary>
    internal static (PlanAdvisoryAggregator.RequestingStatement Statement, MissingIndexQueryCost? Cost) CostliestQuery(
        PlanAdvisoryAggregator.MissingIndexRequest request, IReadOnlyList<MissingIndexQueryCost>? costs)
    {
        return request.Statements
            .Select(s => (Statement: s, Cost: CostOf(s.QueryHash)))
            .OrderByDescending(s => s.Cost?.CpuMs ?? -1)
            .First();

        MissingIndexQueryCost? CostOf(string? hash)
        {
            var ofQuery = costs?.Where(c => c.QueryHash == hash).ToList() ?? [];
            var cost = ofQuery.Find(c => string.Equals(c.Database, request.Index.Database, StringComparison.OrdinalIgnoreCase)) ?? ofQuery.FirstOrDefault();
            return cost?.CpuMs is null ? null : cost;
        }
    }

    private static double? Rounded(double? value) => value is { } v ? Math.Round(v, 1) : null;

    /// <summary>
    /// The plan-advisory drill-down's own read of the top plans, each statement withheld as the filter rules (#4348).
    /// </summary>
    private async Task<List<string>> ReadPlanAdvisoryXmlsAsync(AnalysisContext context)
    {
        var planXmls = new List<string>();

        /* PG port: Lite scopes the connection in a block to release its DuckDB read lock
           before the CPU-only parse; the read is its own method so the connection closes
           before the parse, even though PG holds no lock. */
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisDrillDown, context.CancellationToken);

        using var cmd = new NpgsqlCommand(PlanAdvisoryXmlSql, connection) { CommandTimeout = DrillDownCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            var planXml = PayloadDimensions.ResolveContent(
                reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1));
            if (!string.IsNullOrEmpty(planXml))
                planXmls.Add(SensitiveStatements.Xml(planXml)!); // #4348: judged before the analyzer quotes it
        }

        return planXmls;
    }
}
