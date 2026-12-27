/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// #10353 (Part 1(e) of #10346): Lite twins of Darling's <c>find_hotspots</c> and <c>analyze_window</c> MCP tools,
/// starting with <c>area = "tempdb"</c>. Returns raw ranked evidence only — never suggests killing sessions (#8881).
/// </summary>
[McpServerToolType]
public sealed class McpHotspotTools
{
    /* ───────────────────────── find_hotspots ───────────────────────── */

    [McpServerTool(Name = "find_hotspots"), Description(
        "Scans a time window in fixed buckets to find and rank pressure hotspots for an area (currently area='tempdb'), returning padded windows and exact next_call arguments for analyze_window. " +
        "For area='tempdb', scans tempdb_stats and nearest database_size_stats growth-fit state, applies the log-reuse gate (ignoring NOTHING log_reuse_wait_desc with no captured holder unless log_total_mb grew), merges contiguous qualifying buckets with a duration bonus, and embeds a compact analyze_window summary when auto_analyze_single=true and one bucket qualifies (or top=1) while staying within the 32 KB response budget. " +
        "Returns raw ranked evidence only." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> FindHotspots(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Area to scan. Valid areas: tempdb.")] string area,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history ending at as_of. Default 36.")] int hours_back = HotspotPayloads.DefaultHoursBack,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Bucket width in minutes. Default 5.")] int bucket_minutes = HotspotPayloads.DefaultFindBucketMinutes,
        [Description("Maximum hotspot spans to return. Default 20, max 100.")] int top = HotspotPayloads.DefaultTop,
        [Description("Pressure focus: BOTH, DATA, or LOG. Default BOTH.")] string focus = "BOTH",
        [Description("Minutes to pad each hotspot window on both sides for analyze_window. Default 1.")] int pad_minutes = HotspotPayloads.DefaultPadMinutes,
        [Description("Data-file free-space percentage below which data pressure qualifies. Default 50.")] int data_pressure_free_pct = HotspotPayloads.DefaultPressureFreePct,
        [Description("Log free-space percentage below which log pressure qualifies. Default 50.")] int log_pressure_free_pct = HotspotPayloads.DefaultPressureFreePct,
        [Description("When true and one hotspot qualifies (or top=1), embed compact analyze_window output within 32 KB. Default true.")] bool auto_analyze_single = true)
    {
        var argError = HotspotPayloads.ValidateFindHotspotsArgs(
            area, bucket_minutes, top, focus, pad_minutes, data_pressure_free_pct, log_pressure_free_pct,
            out var normalizedArea, out var normalizedFocus);
        if (argError != null) return argError;

        var windowError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEndUtc);
        if (windowError != null) return windowError;

        var (resolved, serverError) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (serverError != null) return serverError;

        try
        {
            var windowStartUtc = windowEndUtc.AddHours(-hours_back);
            var samples = await dataService.GetHotspotTempDbSamplesAsync(resolved.ServerId, windowStartUtc, windowEndUtc);
            var earliestUtc = await dataService.GetHotspotEarliestTimeAsync(
                LocalDataService.HotspotEarliestTempDbHotSql, LocalDataService.HotspotEarliestTempDbTimeSql, resolved.ServerId, windowStartUtc);
            var nearestFiles = await dataService.GetHotspotNearestTempDbFilesAsync(resolved.ServerId, windowEndUtc, lookAfterIfMissing: true);

            if (samples.Count == 0)
            {
                var emptyBase = await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "tempdb_stats", awsRdsKind: AwsRdsKind.None)
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "tempdb_stats", range: (windowStartUtc, windowEndUtc));
                if (emptyBase is not null) return emptyBase;

                var notice = await McpQueryTools.EmptyWindowNoticeAsync(dataService, QueryWindowRelation.TempDbStats, resolved.ServerId, windowStartUtc, windowEndUtc, "tempdb_stats");
                var emptyWithNotice = await McpQueryTools.WithEmptyWindowNoticeAsync(
                    McpHelpers.Status("empty", McpQueryTools.MissUnlessNothingCollected(notice, $"No TempDB snapshots for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}", ".")),
                    dataService, notice, resolved.ServerId, windowStartUtc, windowEndUtc);

                return await McpRuntimePrecondition.NeverRanAsync(
                    dataService, resolved.ServerId, resolved.DisplayName, "tempdb_stats",
                    await McpQueryTools.OfflineInsteadOfEmptyAsync(
                        dataService, resolved.ServerId, windowEndUtc,
                        emptyWithNotice,
                        windowStartUtc));
            }

            var (buckets, totalHotspotsFound) = HotspotPayloads.ScoreTempDbHotspotsWithTotal(
                samples, nearestFiles, windowStartUtc, windowEndUtc,
                bucket_minutes, normalizedFocus, pad_minutes, data_pressure_free_pct, log_pressure_free_pct, top);

            int snapshotsWithHolder = samples.Count(HotspotPayloads.HasCapturedHolder);
            DateTime? nearestDbSizeUtc = nearestFiles.Count > 0 ? nearestFiles[0].CollectionTimeUtc : null;

            JsonObject? embeddedAnalysis = null;
            bool autoAnalyzeCapped = false;
            double? autoAnalyzeEpisodeMinutes = null;
            if (auto_analyze_single && buckets.Count > 0 && (buckets.Count == 1 || top == 1))
            {
                var (autoStartUtc, autoEndUtc, capped, episodeMinutes) = HotspotPayloads.ComputeAutoAnalyzeWindow(buckets[0]);
                autoAnalyzeCapped = capped;
                autoAnalyzeEpisodeMinutes = episodeMinutes;
                var (analysisObj, _) = await BuildAnalyzeWindowTempDbAsync(
                    dataService, resolved.ServerId, resolved.DisplayName,
                    autoStartUtc, autoEndUtc,
                    sessionId: null, normalizedFocus,
                    bucketMinutes: HotspotPayloads.DefaultAnalyzeBucketMinutes,
                    top: HotspotPayloads.DefaultTop);
                embeddedAnalysis = analysisObj;
            }

            return HotspotPayloads.BuildFindHotspotsEnvelope(
                normalizedArea, resolved.DisplayName,
                windowStartUtc, windowEndUtc, earliestUtc,
                bucket_minutes, normalizedFocus,
                samples.Count, snapshotsWithHolder, nearestDbSizeUtc,
                buckets, embeddedAnalysis, McpResponseBudget.DefaultBytes,
                totalHotspotsFound, autoAnalyzeCapped, autoAnalyzeEpisodeMinutes);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("find_hotspots", ex);
        }
    }

    /* ───────────────────────── analyze_window ───────────────────────── */

    [McpServerTool(Name = "analyze_window"), Description(
        "Drills into a specific UTC window (start_utc exclusive, end_utc inclusive, so a sample exactly on start_utc is not included) for an area (currently area='tempdb'), typically using next_call arguments from find_hotspots. " +
        "Returns global capacity summary, coverage counts (including window_truncated when query_snapshots retention is shorter than tempdb_stats), capacity_timeline (with version store generation/cleanup rates when elevated), historical log_holders, MARS-collapsed active_requests and concurrent_statements, bracketing database_size_context, and global default_trace_growth_events (sub-1-second tempdb auto-grows are stored at most 50 per collection cycle, so coverage.default_trace_growth_events_dropped is how many the cap dropped in the window, 0 when none: add it to coverage.default_trace_growth_events for the full count). " +
        "When session_id is provided, summary and capacity_timeline remain server-wide while attribution sections filter to that session. Returns raw ranked evidence only." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> AnalyzeWindow(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Area to analyze. Valid areas: tempdb.")] string area,
        [Description("Window start in UTC ISO-8601 (e.g. '2026-04-15T14:00:00Z').")] string start_utc,
        [Description("Window end in UTC ISO-8601 (e.g. '2026-04-15T14:15:00Z').")] string end_utc,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Optional session_id filter applied only to attribution sections (summary and timeline stay global).")] int? session_id = null,
        [Description("Pressure focus: BOTH, DATA, or LOG. Default BOTH.")] string focus = "BOTH",
        [Description("Timeline bucket width in minutes. Default 1.")] int bucket_minutes = HotspotPayloads.DefaultAnalyzeBucketMinutes,
        [Description("Maximum rows per attribution section. Default 20, max 100.")] int top = HotspotPayloads.DefaultTop)
    {
        var topError = McpHelpers.ValidateTop(top, HotspotPayloads.MaxTop, "top");
        if (topError != null) return topError;

        var argError = HotspotPayloads.ValidateAnalyzeWindowArgs(
            area, start_utc, end_utc, session_id, focus, bucket_minutes, top,
            out _, out var normalizedFocus, out var startUtc, out var endUtc);
        if (argError != null) return argError;

        var (resolved, serverError) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (serverError != null) return serverError;

        try
        {
            var (analysis, hasAnyData) = await BuildAnalyzeWindowTempDbAsync(
                dataService, resolved.ServerId, resolved.DisplayName,
                startUtc, endUtc, session_id, normalizedFocus, bucket_minutes, top);

            if (!hasAnyData)
            {
                var emptyBase = await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "tempdb_stats", awsRdsKind: AwsRdsKind.None)
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "tempdb_stats", range: (startUtc, endUtc));
                if (emptyBase is not null) return emptyBase;

                var notice = await McpQueryTools.EmptyWindowNoticeAsync(dataService, QueryWindowRelation.TempDbStats, resolved.ServerId, startUtc, endUtc, "tempdb_stats");
                var emptyWithNotice = await McpQueryTools.WithEmptyWindowNoticeAsync(
                    McpHelpers.Status("empty", McpQueryTools.MissUnlessNothingCollected(notice, $"No TempDB, query snapshot, or default trace data for {resolved.DisplayName} between {HotspotPayloads.FormatUtc(startUtc)} and {HotspotPayloads.FormatUtc(endUtc)}", ".")),
                    dataService, notice, resolved.ServerId, startUtc, endUtc);

                return await McpRuntimePrecondition.NeverRanAsync(
                    dataService, resolved.ServerId, resolved.DisplayName, "tempdb_stats",
                    await McpQueryTools.OfflineInsteadOfEmptyAsync(
                        dataService, resolved.ServerId, endUtc,
                        emptyWithNotice,
                        startUtc));
            }

            return analysis.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("analyze_window", ex);
        }
    }

    private static async Task<(JsonObject Analysis, bool HasAnyData)> BuildAnalyzeWindowTempDbAsync(
        LocalDataService dataService,
        int serverId,
        string serverDisplayName,
        DateTime startUtc,
        DateTime endUtc,
        int? sessionId,
        string focus,
        int bucketMinutes,
        int top)
    {
        var samples = await dataService.GetHotspotTempDbSamplesAsync(serverId, startUtc, endUtc);
        var (beforeFiles, afterFiles) = await dataService.GetHotspotBracketingTempDbFilesAsync(serverId, startUtc, endUtc);
        var versionRates = await dataService.GetHotspotTempDbVersionRatesAsync(serverId, startUtc, endUtc);
        var snapshots = await dataService.GetHotspotCollapsedQuerySnapshotsAsync(serverId, startUtc, endUtc);
        var serverClock = await McpServerLocalWindow.ClockForAsync(dataService, serverId);
        var traceEvents = await dataService.GetHotspotTempDbDefaultTraceEventsAsync(serverId, startUtc, endUtc, serverClock);
        /* #10520: the stored trace rows above stop at the collector's 50-per-cycle tempdb auto-grow cap, so read the count the cap
           dropped over the same window, as get_default_trace_events does (#10366). Darling's twin does the same. */
        var autogrowsDropped = await dataService.GetTempDbAutoGrowsDroppedAsync(
            serverId, fromDate: startUtc, toDate: endUtc);
        var earliestTempDb = await dataService.GetHotspotEarliestTimeAsync(
            LocalDataService.HotspotEarliestTempDbHotSql, LocalDataService.HotspotEarliestTempDbTimeSql, serverId, startUtc);
        var earliestQs = await dataService.GetHotspotEarliestTimeAsync(
            LocalDataService.HotspotEarliestQuerySnapshotHotSql, LocalDataService.HotspotEarliestQuerySnapshotTimeSql, serverId, startUtc);

        bool hasAnyData = samples.Count > 0 || snapshots.Count > 0 || traceEvents.Count > 0;
        var obj = HotspotPayloads.BuildAnalyzeWindowTempDbObject(
            serverDisplayName,
            startUtc,
            endUtc,
            sessionId,
            focus,
            bucketMinutes,
            top,
            samples,
            beforeFiles,
            afterFiles,
            versionRates,
            snapshots,
            traceEvents,
            earliestTempDb,
            earliestQs,
            autogrowsDropped,
            McpResponseBudget.DefaultBytes);

        return (obj, hasAnyData);
    }
}
