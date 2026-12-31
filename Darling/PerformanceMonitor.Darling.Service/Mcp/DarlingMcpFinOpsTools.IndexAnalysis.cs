/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpFinOpsTools
{
    internal const string IndexAnalysisView = "index_analysis";

    internal const string IndexAnalysisViewLine =
        "index_analysis: index cleanup findings and reclaimable space.";

    internal const string IndexAnalysisViewGuide =
        "index_analysis runs the monitor-side sp_IndexCleanup reproduction over each database's newest collected index snapshot; each databases entry carries captured_at, when that snapshot was collected (a database that left collection scope shows an older one; when it is more than 2 days older than the server's newest snapshot the entry carries left_over=true, and its figures are in neither overall nor recommendations), and overall carries none; hours_back other than 24 is refused. overall and databases are the reclaimable-space roll-ups in GB (6 decimals); workload counters are per database only. unused_size_gb is the size of every index to disable, duplicates too, and unused_indexes counts only the unused ones. recommendations is ordered by index size, then name; limit (1 to 500, default 10) caps it, recommendation_count and counts_by_action count all findings, and truncated says when rows were cut. databases lists at most 13, current databases first and then largest total_max_savings_gb first, and databases_truncated says when more exist; database_name reads any database, including one outside those 13. script and original_index_definition are cut to 300 characters unless full_text=true, which returns them in full with no size cap; the *_truncated flags say so. At limit 500 the answer is about 0.45 MB with typical names, around 1 MB with long names, and up to about 3.5 MB with full_text on wide indexes; use database_name or a smaller limit for less. notes carries the uptime and dedupe-only caveats and the analyzer's stated limitations. REVIEW rows carry no script. In a database that is a readable secondary on this server, or was a secondary copy here in the 14 days before its snapshot, an index without reads is a REVIEW row (consolidation_rule Unused Index (readable secondary) or Unused Index (recently a secondary)), in none of the unused, disable or savings figures, and readable_secondary_note says why. REVIEW also holds the Heap finding (consolidation_rule Heap, index_name HEAP, index_id 0): a table with no clustered index that has at least 1,000,000 rows or 1 GB reserved and at least 1,000 reads (scans + RID lookups) since the server started; heaps counts them per database and overall, and they are in none of the other roll-up figures. Text numbers use the invariant culture.";

    /// <summary>The longest <c>script</c> or <c>original_index_definition</c> text kept when <c>full_text</c> is false.</summary>
    internal const int IndexAnalysisTextCap = 300;

    /// <summary>The fixed ceiling on <c>databases</c>: the largest count whose default response (ten full-length recommendations, every note, maximum-width figures and 60-character names) stays under 30,720 bytes.</summary>
    internal const int MaxIndexAnalysisDatabases = 13;

    /// <summary>The most recommendations a caller may ask <c>recommendations</c> to list (#5238). The web Index Analysis tab asks for it, as the Database Sizes tab asks for its 500 files, because the desktop grid lists every finding. The default <c>limit</c> of 10 is unchanged, so a default call keeps its size.</summary>
    internal const int MaxIndexAnalysisRecommendations = 500;

    internal const string IndexAnalysisUptimeNote =
        "Server uptime is under 14 days: index usage data may be incomplete, so some \"Unused Index\" findings could be premature.";

    internal const string IndexAnalysisDedupeNote =
        "Dedupe-only mode is in effect: unused indexes were NOT flagged (server uptime is 7 days or less). Only duplicate/consolidation and compression findings are shown.";

    private static readonly string[] IndexAnalysisActions = ["COMPRESS", "DISABLE", "DROP CONSTRAINT", "MAKE UNIQUE", "MERGE", "REVIEW"];

    /// <summary>Each optional parameter and the only views that accept it; every other view refuses it.</summary>
    private static readonly (string Parameter, string[] Views)[] OptionalParamViews =
    [
        ("database_name", [IndexAnalysisView, StorageGrowthView]),
        ("full_text", [IndexAnalysisView]),
        ("object_name", [StorageGrowthView]),
    ];

    /// <summary>
    /// Refuses <c>database_name</c>, <c>full_text</c> and <c>object_name</c> on every view that does not accept them,
    /// in that order, naming the views that do.
    /// </summary>
    internal static (string Parameter, string Message)? OptionalParamMisuse(string view, string? databaseName, bool fullText, string? objectName = null)
    {
        foreach (var (parameter, views) in OptionalParamViews)
        {
            var given = parameter switch
            {
                "database_name" => databaseName != null,
                "full_text" => fullText,
                "object_name" => objectName != null,
                _ => throw new UnreachableException(parameter),
            };
            if (!given || views.Contains(view)) continue;
            var only = views.Length == 1 ? $"view {views[0]}" : $"views {string.Join(" and ", views)}";
            return (parameter, $"{parameter} applies only to {only}; omit it for view {view}.");
        }
        return null;
    }

    /// <summary>Cuts <paramref name="text"/> to <paramref name="cap"/> characters plus an ellipsis, only when it is longer than the cap.</summary>
    internal static (string Text, bool Truncated) TruncateIndexAnalysisText(string? text, int cap)
    {
        if (text == null) return ("", false);
        return text.Length > cap ? (text[..McpHelpers.TextElementCutLength(text, cap)] + "…", true) : (text, false);
    }

    /// <summary>Treats an empty or whitespace-only optional text parameter (<c>database_name</c>, <c>object_name</c>) as not given.</summary>
    internal static string? NormalizeOptionalText(string? text) =>
        string.IsNullOrWhiteSpace(text) ? null : text;

    /// <summary>The recommendation ordering: size, then the full name chain, action label, consolidation rule (nulls first) and index id, so a cut never depends on analyzer order.</summary>
    internal static List<IndexCleanupRecommendation> OrderIndexAnalysisRecommendations(IEnumerable<IndexCleanupRecommendation> rows) =>
        rows.OrderByDescending(r => r.IndexSizeGb)
            .ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
            .ThenBy(r => r.SchemaName, StringComparer.Ordinal)
            .ThenBy(r => r.TableName, StringComparer.Ordinal)
            .ThenBy(r => r.IndexName, StringComparer.Ordinal)
            .ThenBy(r => DarlingFinOpsIndexAnalysisReader.ActionLabelFor(r.Action, r.ResultKind), StringComparer.Ordinal)
            .ThenBy(r => r.ConsolidationRule ?? "", StringComparer.Ordinal)
            .ThenBy(r => r.IndexId)
            .ToList();

    /// <summary>The database ordering: current databases before left-over ones (#7701, so a cut keeps the live ones), then largest possible reclaim, then name.</summary>
    internal static List<IndexCleanupRollup> OrderIndexAnalysisDatabases(IEnumerable<IndexCleanupRollup> rows, IReadOnlySet<int>? leftOverIds = null) =>
        rows.OrderBy(r => IsLeftOver(leftOverIds, r.DatabaseId))
            .ThenByDescending(r => r.TotalMaxSavingsGb)
            .ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
            .ToList();

    private static bool IsLeftOver(IReadOnlySet<int>? leftOverIds, int? databaseId) =>
        databaseId is { } id && leftOverIds?.Contains(id) == true;

    /* #7702 item 1: six places, not three, so a 2 MB index (0.002 GB) and a 400 KB one (0.0004 GB) still show a size; the page prints the figure in the unit that fits it. */
    private static decimal Gb(decimal value) => FinOpsWireFigures.Clean(Math.Round(value, 6, MidpointRounding.AwayFromZero));

    private static decimal AvgWait(long waitInMs, long waitCount) =>
        FinOpsWireFigures.Clean(Math.Round(IndexCleanupRollupFigures.AverageWaitMs(waitInMs, waitCount), 2, MidpointRounding.AwayFromZero));

    /// <summary>One roll-up row; the workload counters are included only for a per-database row.</summary>
    internal static object IndexAnalysisRollupRow(IndexCleanupRollup r, bool withWorkload, DateTime? capturedAt = null, bool leftOver = false)
    {
        if (!withWorkload)
        {
            return new
            {
                tables_analyzed = r.TablesAnalyzed,
                index_count = r.IndexCount,
                total_size_gb = Gb(r.TotalSizeGb),
                total_rows = r.TotalRows,
                indexes_to_disable = r.IndexesToDisable,
                indexes_to_merge = r.IndexesToMerge,
                compressable_indexes = r.CompressableIndexes,
                unused_indexes = r.UnusedIndexes,
                unused_size_gb = Gb(r.UnusedSizeGb),
                compression_min_savings_gb = Gb(r.CompressionMinSavingsGb),
                compression_max_savings_gb = Gb(r.CompressionMaxSavingsGb),
                total_min_savings_gb = Gb(r.TotalMinSavingsGb),
                total_max_savings_gb = Gb(r.TotalMaxSavingsGb),
                heaps = r.Heaps,
            };
        }

        return new
        {
            database_name = r.DatabaseName,
            /* When this database's newest snapshot was collected (null only if the read named no such database). */
            captured_at = capturedAt is { } at ? McpHelpers.FormatEffectiveStart(at) : null,
            /* #7701: set only on a database whose snapshot is left over; its figures are in no total and none of its indexes are in the recommendations. */
            left_over = leftOver ? true : (bool?)null,
            tables_analyzed = r.TablesAnalyzed,
            index_count = r.IndexCount,
            total_size_gb = Gb(r.TotalSizeGb),
            total_rows = r.TotalRows,
            indexes_to_disable = r.IndexesToDisable,
            indexes_to_merge = r.IndexesToMerge,
            compressable_indexes = r.CompressableIndexes,
            unused_indexes = r.UnusedIndexes,
            unused_size_gb = Gb(r.UnusedSizeGb),
            compression_min_savings_gb = Gb(r.CompressionMinSavingsGb),
            compression_max_savings_gb = Gb(r.CompressionMaxSavingsGb),
            total_min_savings_gb = Gb(r.TotalMinSavingsGb),
            total_max_savings_gb = Gb(r.TotalMaxSavingsGb),
            /* #8880: heaps listed as Heap REVIEW findings; in none of the figures above. */
            heaps = r.Heaps,
            user_seeks = r.UserSeeks,
            user_scans = r.UserScans,
            user_lookups = r.UserLookups,
            total_reads = r.UserSeeks + r.UserScans + r.UserLookups,
            writes = r.TotalWrites,
            lock_wait_count = r.LockWaitCount,
            avg_lock_wait_ms = AvgWait(r.LockWaitInMs, r.LockWaitCount),
            latch_wait_count = r.LatchWaitCount,
            avg_latch_wait_ms = AvgWait(r.LatchWaitInMs, r.LatchWaitCount),
        };
    }

    /// <summary>One recommendation row; a REVIEW row carries no script.</summary>
    internal static object IndexAnalysisRecommendationRow(IndexCleanupRecommendation r, bool fullText)
    {
        var review = r.ResultKind == IndexCleanupResultKind.Review;
        var (script, scriptCut) = fullText ? (review ? "" : r.Script, false) : TruncateIndexAnalysisText(review ? "" : r.Script, IndexAnalysisTextCap);
        var (definition, definitionCut) = fullText ? (r.OriginalIndexDefinition, false) : TruncateIndexAnalysisText(r.OriginalIndexDefinition, IndexAnalysisTextCap);
        return new
        {
            database_name = r.DatabaseName,
            schema_name = r.SchemaName,
            table_name = r.TableName,
            index_name = r.IndexName,
            index_id = r.IndexId,
            action = DarlingFinOpsIndexAnalysisReader.ActionLabelFor(r.Action, r.ResultKind),
            result_kind = DarlingFinOpsIndexAnalysisReader.ResultKindLabelFor(r.ResultKind),
            consolidation_rule = r.ConsolidationRule,
            target_index_name = r.TargetIndexName,
            superseded_by = r.SupersededBy,
            missing_included_columns = r.MissingIncludedColumns,
            additional_info = r.AdditionalInfo,
            index_size_gb = Gb(r.IndexSizeGb),
            index_rows = r.IndexRows,
            index_reads = r.IndexReads,
            index_writes = r.IndexWrites,
            can_compress = r.CanCompress,
            is_foreign_key = r.IsForeignKey,
            script_omits_partition_placement = r.ScriptOmitsPartitionPlacement,
            script,
            script_truncated = scriptCut,
            original_index_definition = definition,
            definition_truncated = definitionCut,
        };
    }

    /// <summary>
    /// Builds the payload from an analysis result, or a status with no data when the (filtered) result holds no
    /// roll-ups. A null <paramref name="emptyStatus"/> means <c>unavailable</c> when nothing was collected, else <c>empty</c>.
    /// </summary>
    internal static string BuildIndexAnalysisPayload(
        string serverName, IndexCleanupAnalysisResult result, int limit, string? databaseName, bool fullText, string? emptyStatus,
        IReadOnlyDictionary<int, DateTime>? snapshotTimes = null, int databasesLeftOut = 0, IReadOnlySet<int>? leftOverIds = null)
    {
        if (result.DatabaseRollups.Count == 0)
        {
            /* #5633 review (finding D): the shared index read leaves out a database the server no longer lists, so "nothing was collected
               yet" would deny rows the store holds for it. Say what was measured; the caller adds the names (databases_left_out). */
            return emptyStatus
                ?? (databasesLeftOut > 0
                    ? McpHelpers.Status("empty", $"No index statistics for a database this server still has in the latest snapshots.")
                    : McpHelpers.Status("unavailable", "No index statistics were collected for this server yet, so there is no index analysis. Check get_collection_health for the index_object_stats collector."));
        }

        databaseName = NormalizeOptionalText(databaseName);
        var filtered = databaseName != null;
        var rollups = filtered
            ? result.DatabaseRollups.Where(r => string.Equals(r.DatabaseName, databaseName, StringComparison.OrdinalIgnoreCase)).ToList()
            : result.DatabaseRollups.ToList();
        if (filtered && rollups.Count == 0)
            return McpHelpers.Status("empty", $"No analyzed indexes for database '{databaseName}' in the latest snapshot.");

        var recs = filtered
            ? result.Recommendations.Where(r => string.Equals(r.DatabaseName, databaseName, StringComparison.OrdinalIgnoreCase))
            : result.Recommendations;
        var ordered = OrderIndexAnalysisRecommendations(recs);
        var dbs = OrderIndexAnalysisDatabases(rollups, leftOverIds);

        var counts = new Dictionary<string, int>();
        foreach (var a in IndexAnalysisActions) counts[a] = 0;
        foreach (var r in ordered)
        {
            var label = DarlingFinOpsIndexAnalysisReader.ActionLabelFor(r.Action, r.ResultKind);
            counts[label] = counts.GetValueOrDefault(label) + 1;
        }

        var notes = new List<string>();
        if (result.ShowUptimeCaveat) notes.Add(IndexAnalysisUptimeNote);
        if (result.DedupeOnlyApplied) notes.Add(IndexAnalysisDedupeNote);
        notes.AddRange(result.Notes);

        var secondaryNote = ReadableSecondaryIndexUsage.NoteOf(rollups.Any(r => r.ReadableSecondary), rollups.Any(r => r.RecentSecondary));
        return McpHelpers.WithReadableSecondaryNote(JsonSerializer.Serialize(new
        {
            server = serverName,
            view = IndexAnalysisView,
            database_name = databaseName,
            full_text = fullText,
            text_cap_chars = fullText ? (int?)null : IndexAnalysisTextCap,
            uptime_warning = result.UptimeWarning,
            dedupe_only_applied = result.DedupeOnlyApplied,
            notes,
            overall = filtered ? null : IndexAnalysisRollupRow(result.OverallRollup, false),
            unused_size_note = "unused_size_gb covers all of indexes_to_disable",
            overall_workload_reason = filtered ? null : "workload counters are per database only",
            database_count = dbs.Count,
            databases_truncated = dbs.Count > MaxIndexAnalysisDatabases,
            databases = dbs.Take(MaxIndexAnalysisDatabases).Select(d => IndexAnalysisRollupRow(d, true, SnapshotTimeOf(snapshotTimes, d.DatabaseId), IsLeftOver(leftOverIds, d.DatabaseId))).ToList(),
            recommendation_count = ordered.Count,
            truncated = ordered.Count > limit,
            limit,
            counts_by_action = counts,
            recommendations = ordered.Take(limit).Select(r => IndexAnalysisRecommendationRow(r, fullText)).ToList(),
        }, McpHelpers.JsonOptions), secondaryNote);
    }

    private static DateTime? SnapshotTimeOf(IReadOnlyDictionary<int, DateTime>? times, int? databaseId)
    {
        if (times == null || databaseId == null || !times.TryGetValue(databaseId.Value, out var at))
        {
            return null;
        }

        return at;
    }

    private static async Task<string> ReadIndexAnalysisAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, int hoursBack, int limit,
        string? databaseName, bool fullText, CancellationToken ct, ILogger? logger = null)
    {
        if (hoursBack != 24)
            return McpHelpers.Refusal("hours_back",
                $"Invalid hours_back value '{hoursBack}': view {IndexAnalysisView} reads each database's newest collected index snapshot; hours_back does not apply. Omit it or pass 24.");

        var read = await DarlingFinOpsIndexAnalysisReader.GetIndexAnalysisWithSnapshotTimesAsync(
            postgres, resolved.ServerId, McpCommandDeadlines.ReadSeconds, logger, ct);
        var result = read.Result;
        string? emptyStatus = null;
        if (result.DatabaseRollups.Count == 0)
        {
            emptyStatus = await DarlingEngineCapability.NotCollectedStatusAsync(
                postgres, resolved.ServerId, resolved.DisplayName, "index_object_stats", ct);
            /* A clean run that found no table is a true negative. Left-out databases have rows, so they keep their own answer. */
            if (emptyStatus is null && read.OmittedDatabases is not { Count: > 0 })
            {
                emptyStatus = await DarlingMcpObjectStatsTools.HealthyEmptyAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "index statistics", null, ct);
            }
        }

        /* #5633 review (finding D): a page with rows or without names the databases the read left out, in the envelope. */
        return McpHelpers.WithDatabasesLeftOut(
            BuildIndexAnalysisPayload(resolved.DisplayName, result, limit, databaseName, fullText, emptyStatus, read.SnapshotTimes, read.OmittedDatabases?.Count ?? 0, read.LeftOverDatabaseIds),
            read.OmittedDatabases)!;
    }
}
