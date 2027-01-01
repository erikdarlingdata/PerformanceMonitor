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
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10353 (Part 1(e) of #10346): shared <c>find_hotspots</c> and <c>analyze_window</c> MCP tool pair,
/// starting with <c>area = "tempdb"</c>. Returns raw ranked evidence only — never suggests killing sessions (#8881).
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpHotspotTools
{
    /// <summary>Web read registration for <c>find_hotspots</c> (#9477).</summary>
    internal sealed class FindHotspotsRegistration : IReadToolRegistration
    {
        public ReadToolRegistration Read { get; } = new(
            "find_hotspots",
            (c, pg, an) => FindHotspots(
                pg,
                DarlingWebEndpoints.Str(c, "area") ?? string.Empty,
                DarlingWebEndpoints.Str(c, "server") ?? DarlingWebEndpoints.Str(c, "server_name"),
                DarlingWebEndpoints.Hours(c, HotspotPayloads.DefaultHoursBack),
                DarlingWebEndpoints.AsOf(c),
                DarlingWebEndpoints.QueryInt(c, "bucket_minutes", null, HotspotPayloads.DefaultFindBucketMinutes),
                DarlingWebEndpoints.Rows(c, "top", HotspotPayloads.DefaultTop),
                DarlingWebEndpoints.Str(c, "focus") ?? "BOTH",
                DarlingWebEndpoints.QueryInt(c, "pad_minutes", null, HotspotPayloads.DefaultPadMinutes),
                DarlingWebEndpoints.QueryInt(c, "data_pressure_free_pct", null, HotspotPayloads.DefaultPressureFreePct),
                DarlingWebEndpoints.QueryInt(c, "log_pressure_free_pct", null, HotspotPayloads.DefaultPressureFreePct),
                DarlingWebEndpoints.QueryBool(c, "auto_analyze_single", true),
                c.RequestAborted),
            new(
                DarlingWebEndpoints.CatAnalysis,
                "Scans a time window in fixed buckets to find and rank pressure hotspots for an area (currently area='tempdb'), returning padded windows and next_call arguments for analyze_window.",
                new[]
                {
                    DarlingWebEndpoints.PReqText("area"),
                    DarlingWebEndpoints.PServer(),
                    DarlingWebEndpoints.PHours(HotspotPayloads.DefaultHoursBack),
                    DarlingWebEndpoints.PAsOf(),
                    DarlingWebEndpoints.PInt("bucket_minutes", HotspotPayloads.DefaultFindBucketMinutes),
                    DarlingWebEndpoints.PTop(HotspotPayloads.DefaultTop),
                    DarlingWebEndpoints.PTextDefault("focus", "BOTH"),
                    DarlingWebEndpoints.PInt("pad_minutes", HotspotPayloads.DefaultPadMinutes),
                    DarlingWebEndpoints.PInt("data_pressure_free_pct", HotspotPayloads.DefaultPressureFreePct),
                    DarlingWebEndpoints.PInt("log_pressure_free_pct", HotspotPayloads.DefaultPressureFreePct),
                    DarlingWebEndpoints.PBool("auto_analyze_single", true),
                }));
    }

    /// <summary>Web read registration for <c>analyze_window</c> (#9477).</summary>
    internal sealed class AnalyzeWindowRegistration : IReadToolRegistration
    {
        public ReadToolRegistration Read { get; } = new(
            "analyze_window",
            (c, pg, an) => AnalyzeWindow(
                pg,
                DarlingWebEndpoints.Str(c, "area") ?? string.Empty,
                DarlingWebEndpoints.Str(c, "start_utc") ?? string.Empty,
                DarlingWebEndpoints.Str(c, "end_utc") ?? string.Empty,
                DarlingWebEndpoints.Str(c, "server") ?? DarlingWebEndpoints.Str(c, "server_name"),
                DarlingWebEndpoints.QueryNullableInt(c, "session_id"),
                DarlingWebEndpoints.Str(c, "focus") ?? "BOTH",
                DarlingWebEndpoints.QueryInt(c, "bucket_minutes", null, HotspotPayloads.DefaultAnalyzeBucketMinutes),
                DarlingWebEndpoints.Rows(c, "top", HotspotPayloads.DefaultTop),
                c.RequestAborted),
            new(
                DarlingWebEndpoints.CatAnalysis,
                "Drills into a specific UTC window (start_utc exclusive, end_utc inclusive, so a sample exactly on start_utc is not included) for an area (currently area='tempdb'), returning global capacity summary, timeline, historical log holders, MARS-collapsed active requests, concurrent statements, file size context, and default trace growth events.",
                new[]
                {
                    DarlingWebEndpoints.PReqText("area"),
                    DarlingWebEndpoints.PReqText("start_utc"),
                    DarlingWebEndpoints.PReqText("end_utc"),
                    DarlingWebEndpoints.PServer(),
                    DarlingWebEndpoints.PInt("session_id"),
                    DarlingWebEndpoints.PTextDefault("focus", "BOTH"),
                    DarlingWebEndpoints.PInt("bucket_minutes", HotspotPayloads.DefaultAnalyzeBucketMinutes),
                    DarlingWebEndpoints.PTop(HotspotPayloads.DefaultTop),
                }));
    }

    /* ───────────────────────── find_hotspots ───────────────────────── */

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "find_hotspots"), Description(
        "Scans a time window in fixed buckets to find and rank pressure hotspots for an area (currently area='tempdb'), returning padded windows and exact next_call arguments for analyze_window. " +
        "For area='tempdb', scans tempdb_stats and nearest database_size_stats growth-fit state, applies the log-reuse gate (ignoring NOTHING log_reuse_wait_desc with no captured holder unless log_total_mb grew), merges contiguous qualifying buckets with a duration bonus, and embeds a compact analyze_window summary when auto_analyze_single=true and one bucket qualifies (or top=1) while staying within the 32 KB response budget. " +
        "Returns raw ranked evidence only." + McpHelpers.UtcStampsDescription)]
    public static Task<string> FindHotspots(
        NpgsqlDataSource postgres,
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
        [Description("When true and one hotspot qualifies (or top=1), embed compact analyze_window output within 32 KB. Default true.")] bool auto_analyze_single = true,
        CancellationToken cancellationToken = default) =>
        FindHotspotsCoreAsync(
            postgres, area, server_name, hours_back, as_of, bucket_minutes, top, focus,
            pad_minutes, data_pressure_free_pct, log_pressure_free_pct, auto_analyze_single, cancellationToken);

    internal static async Task<string> FindHotspotsCoreAsync(
        NpgsqlDataSource postgres,
        string area,
        string? serverName,
        int hoursBack,
        string? asOf,
        int bucketMinutes,
        int top,
        string focus,
        int padMinutes,
        int dataPressureFreePct,
        int logPressureFreePct,
        bool autoAnalyzeSingle,
        CancellationToken cancellationToken)
    {
        var argError = HotspotPayloads.ValidateFindHotspotsArgs(
            area, bucketMinutes, top, focus, padMinutes, dataPressureFreePct, logPressureFreePct,
            out var normalizedArea, out var normalizedFocus);
        if (argError != null) return argError;

        var windowError = DarlingReadWindow.Validate(hoursBack, asOf, out var windowEndUtc);
        if (windowError != null) return windowError;

        var (resolved, serverError) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, serverName, cancellationToken);
        if (serverError != null) return serverError;

        try
        {
            var windowStartUtc = windowEndUtc.AddHours(-hoursBack);

            var samples = await DarlingHotspotReader.GetTempDbSamplesAsync(postgres, resolved.ServerId, windowStartUtc, windowEndUtc, cancellationToken);
            var earliestUtc = await DarlingHotspotReader.GetEarliestTimeAsync(postgres, DarlingHotspotReader.EarliestTempDbTimeSql, resolved.ServerId, windowStartUtc, cancellationToken);
            var nearestFiles = await DarlingHotspotReader.GetNearestTempDbFilesAsync(postgres, resolved.ServerId, windowEndUtc, lookAfterIfMissing: true, cancellationToken);

            if (samples.Count == 0)
            {
                var notCollected = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "tempdb_stats", cancellationToken);
                if (notCollected is not null) return notCollected;

                if (await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "tempdb_stats", (windowStartUtc, windowEndUtc), cancellationToken) is { } precondition)
                {
                    return precondition;
                }

                var notice = await DarlingMcpWindowNotice.ReadForCollectorTableAsync(
                    postgres, "tempdb_stats", resolved.ServerName, windowStartUtc, windowEndUtc, emptyAnswer: true, logger: null, cancellationToken);

                return await DarlingRuntimePrecondition.NeverRanAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "tempdb_stats",
                    await DarlingMcpWindowNotice.FinishEmptyAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, windowEndUtc,
                        McpHelpers.Status("empty", $"No TempDB snapshots for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}.", notice.AsHints()),
                        notice, cancellationToken, windowStartUtc),
                    cancellationToken);
            }

            var (buckets, totalHotspotsFound) = HotspotPayloads.ScoreTempDbHotspotsWithTotal(
                samples, nearestFiles, windowStartUtc, windowEndUtc,
                bucketMinutes, normalizedFocus, padMinutes, dataPressureFreePct, logPressureFreePct, top);

            int snapshotsWithHolder = samples.Count(HotspotPayloads.HasCapturedHolder);
            DateTime? nearestDbSizeUtc = nearestFiles.Count > 0 ? nearestFiles[0].CollectionTimeUtc : null;

            JsonObject? embeddedAnalysis = null;
            bool autoAnalyzeCapped = false;
            double? autoAnalyzeEpisodeMinutes = null;
            if (autoAnalyzeSingle && buckets.Count > 0 && (buckets.Count == 1 || top == 1))
            {
                var (autoStartUtc, autoEndUtc, capped, episodeMinutes) = HotspotPayloads.ComputeAutoAnalyzeWindow(buckets[0]);
                autoAnalyzeCapped = capped;
                autoAnalyzeEpisodeMinutes = episodeMinutes;
                var (analysisObj, _) = await BuildAnalyzeWindowTempDbAsync(
                    postgres, resolved.ServerId, resolved.DisplayName,
                    autoStartUtc, autoEndUtc,
                    sessionId: null, normalizedFocus,
                    bucketMinutes: HotspotPayloads.DefaultAnalyzeBucketMinutes,
                    top: HotspotPayloads.DefaultTop,
                    cancellationToken);
                embeddedAnalysis = analysisObj;
            }

            return HotspotPayloads.BuildFindHotspotsEnvelope(
                normalizedArea, resolved.DisplayName,
                windowStartUtc, windowEndUtc, earliestUtc,
                bucketMinutes, normalizedFocus,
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

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "analyze_window"), Description(
        "Drills into a specific UTC window (start_utc exclusive, end_utc inclusive, so a sample exactly on start_utc is not included) for an area (currently area='tempdb'), typically using next_call arguments from find_hotspots. " +
        "Returns global capacity summary, coverage counts (including window_truncated when query_snapshots retention is shorter than tempdb_stats), capacity_timeline (with version store generation/cleanup rates when elevated), historical log_holders, MARS-collapsed active_requests and concurrent_statements, bracketing database_size_context, and global default_trace_growth_events (sub-1-second tempdb auto-grows are stored at most 50 per collection cycle, so coverage.default_trace_growth_events_dropped is how many the cap dropped in the window, 0 when none: add it to coverage.default_trace_growth_events for the full count). " +
        "When session_id is provided, summary and capacity_timeline remain server-wide while attribution sections filter to that session. Returns raw ranked evidence only." + McpHelpers.UtcStampsDescription)]
    public static Task<string> AnalyzeWindow(
        NpgsqlDataSource postgres,
        [Description("Area to analyze. Valid areas: tempdb.")] string area,
        [Description("Window start in UTC ISO-8601 (e.g. '2026-04-15T14:00:00Z').")] string start_utc,
        [Description("Window end in UTC ISO-8601 (e.g. '2026-04-15T14:15:00Z').")] string end_utc,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Optional session_id filter applied only to attribution sections (summary and timeline stay global).")] int? session_id = null,
        [Description("Pressure focus: BOTH, DATA, or LOG. Default BOTH.")] string focus = "BOTH",
        [Description("Timeline bucket width in minutes. Default 1.")] int bucket_minutes = HotspotPayloads.DefaultAnalyzeBucketMinutes,
        [Description("Maximum rows per attribution section. Default 20, max 100.")] int top = HotspotPayloads.DefaultTop,
        CancellationToken cancellationToken = default) =>
        AnalyzeWindowCoreAsync(
            postgres, area, server_name, start_utc, end_utc, session_id, focus, bucket_minutes, top, cancellationToken);

    internal static async Task<string> AnalyzeWindowCoreAsync(
        NpgsqlDataSource postgres,
        string area,
        string? serverName,
        string startUtcText,
        string endUtcText,
        int? sessionId,
        string focus,
        int bucketMinutes,
        int top,
        CancellationToken cancellationToken)
    {
        var topError = McpHelpers.ValidateTop(top, HotspotPayloads.MaxTop, "top");
        if (topError != null) return topError;

        var argError = HotspotPayloads.ValidateAnalyzeWindowArgs(
            area, startUtcText, endUtcText, sessionId, focus, bucketMinutes, top,
            out _, out var normalizedFocus, out var startUtc, out var endUtc);
        if (argError != null) return argError;

        /* #14514: end_utc takes spellings as_of refuses, so the offline answer reads the range from this note. */
        ReadScope.NoteWindow(startUtc, endUtc);

        var (resolved, serverError) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, serverName, cancellationToken);
        if (serverError != null) return serverError;

        try
        {
            var (analysis, hasAnyData) = await BuildAnalyzeWindowTempDbAsync(
                postgres, resolved.ServerId, resolved.DisplayName,
                startUtc, endUtc, sessionId, normalizedFocus, bucketMinutes, top, cancellationToken);

            if (!hasAnyData)
            {
                var notCollected = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "tempdb_stats", cancellationToken);
                if (notCollected is not null) return notCollected;

                if (await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "tempdb_stats", (startUtc, endUtc), cancellationToken) is { } precondition)
                {
                    return precondition;
                }

                var notice = await DarlingMcpWindowNotice.ReadForCollectorTableAsync(
                    postgres, "tempdb_stats", resolved.ServerName, startUtc, endUtc, emptyAnswer: true, logger: null, cancellationToken);

                return await DarlingRuntimePrecondition.NeverRanAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "tempdb_stats",
                    await DarlingMcpWindowNotice.FinishEmptyAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, endUtc,
                        McpHelpers.Status("empty", $"No TempDB, query snapshot, or default trace data for {resolved.DisplayName} between {HotspotPayloads.FormatUtc(startUtc)} and {HotspotPayloads.FormatUtc(endUtc)}.", notice.AsHints()),
                        notice, cancellationToken, startUtc),
                    cancellationToken);
            }

            return analysis.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("analyze_window", ex);
        }
    }

    private static async Task<(JsonObject Analysis, bool HasAnyData)> BuildAnalyzeWindowTempDbAsync(
        NpgsqlDataSource postgres,
        int serverId,
        string serverDisplayName,
        DateTime startUtc,
        DateTime endUtc,
        int? sessionId,
        string focus,
        int bucketMinutes,
        int top,
        CancellationToken cancellationToken)
    {
        /* Run sequentially to avoid fanning out 7+ concurrent pool connections per MCP call. */
        var samples = await DarlingHotspotReader.GetTempDbSamplesAsync(postgres, serverId, startUtc, endUtc, cancellationToken);
        var (beforeFiles, afterFiles) = await DarlingHotspotReader.GetBracketingTempDbFilesAsync(postgres, serverId, startUtc, endUtc, cancellationToken);
        var versionRates = await DarlingHotspotReader.GetTempDbVersionRatesAsync(postgres, serverId, startUtc, endUtc, cancellationToken);
        var snapshots = await DarlingHotspotReader.GetCollapsedQuerySnapshotsAsync(postgres, serverId, startUtc, endUtc, cancellationToken);
        var traceEvents = await DarlingHotspotReader.GetTempDbDefaultTraceEventsAsync(postgres, serverId, startUtc, endUtc, cancellationToken);
        /* #10520: the stored trace rows above stop at the collector's 50-per-cycle tempdb auto-grow cap, so read the count the cap
           dropped over the same window, as get_default_trace_events does (#10366). The window covers tempdb, so no filter. */
        var autogrowsDropped = await DarlingDefaultTraceReader.ReadTempDbAutoGrowsDroppedAsync(
            postgres, serverId, startUtc, endUtc, DatabaseFilter.All, cancellationToken);
        var earliestTempDb = await DarlingHotspotReader.GetEarliestTimeAsync(postgres, DarlingHotspotReader.EarliestTempDbTimeSql, serverId, startUtc, cancellationToken);
        var earliestQs = await DarlingHotspotReader.GetEarliestTimeAsync(postgres, DarlingHotspotReader.EarliestQuerySnapshotTimeSql, serverId, startUtc, cancellationToken);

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
