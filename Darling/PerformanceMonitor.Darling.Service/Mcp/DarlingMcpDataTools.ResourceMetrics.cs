/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Service.FrontDoor;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpDataTools
{
    /* ═══════════════════════════ resource metrics ═══════════════════════════ */

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_cpu_utilization"), Description("Gets CPU utilization over time in time buckets: SQL Server CPU %, other process CPU %, total CPU % and idle %, with each bucket's busiest sample. Use this to identify CPU pressure periods, then use get_top_queries_by_cpu to find the culprit queries. sample_time is UTC, not the monitored server's clock (get_server_properties has its utc_offset_minutes).")]
    public static Task<string> GetCpuUtilization(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 4.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 4,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        CancellationToken cancellationToken = default) =>
        GetCpuUtilization(postgres, server_name, hours_back, as_of, bucket_minutes, TrendBudget.Mcp(TrendBuckets.CpuMaxPoints), cancellationToken);

    /// <summary>
    /// get_cpu_utilization under an explicit <paramref name="budget"/> (#3960): the MCP tool passes its own, the web <c>/api/read</c> mirror
    /// <see cref="TrendBudget.Chart"/>. Samples are bucketed in SQL because a 15-second cadence over a week is 40,000 rows.
    /// </summary>
    internal static async Task<string> GetCpuUtilization(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, TrendBudget budget,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: reaches the raw table's 30-day retention (720 h); 0.62 s at 30 days on a large store. The ceiling is the WebReadReach row. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_cpu_utilization"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var cpuStart = windowEnd.AddHours(-hours_back);
            var points = await DarlingDataReader.GetCpuBucketsAsync(postgres, resolved.ServerId, cpuStart, windowEnd, bucketMinutes, cancellationToken);
            if (points.Count == 0)
            {
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "cpu_utilization", cancellationToken);
                if (gated != null) return AzureMasterFiguresReply.Attach(gated, masterNote);

                /* #10212: the collector's newest run recorded a named precondition: say what to fix, before the window notice. */
                var precondition = await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "cpu_utilization", (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken);
                if (precondition != null) return AzureMasterFiguresReply.Attach(precondition, masterNote);

                /* #7010: the empty answer carries the window floor under hints. The probe goes by collection_time, the samples by the time they were measured (CpuSampleTimeSql). */
                var emptyNotice = await TableNoticeAsync(postgres, "cpu_utilization_stats", resolved.ServerName, cpuStart, windowEnd, emptyAnswer: true, cancellationToken);
                return AzureMasterFiguresReply.Attach(McpHelpers.Status("unavailable", "No CPU utilization data available.", emptyNotice.AsHints()), masterNote);
            }

            /* #13645: the probe goes by collection_time, and a first run stores samples measured before it. */
            var firstPoint = points[0].BucketStart;
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                async () => await DarlingMcpWindowNotice.Probe(postgres, "cpu_utilization_stats", resolved.ServerName, cpuStart, windowEnd, cancellationToken) is { } floor && floor < firstPoint
                    ? floor
                    : firstPoint,
                cpuStart, windowEnd, "cpu_utilization_stats", cancellationToken: cancellationToken);

            /* #3653 A15/A16: the source-cadence sentence both SKUs publish is TrendPayloads.CpuCadenceNote, the one
               place it is spelled (the ring buffer writes one record a minute on-prem, MI and RDS; Azure SQL DB's
               sys.dm_db_resource_stats one every 15 seconds; samples_in_bucket is the measured count). */
            return AzureMasterFiguresReply.Attach(WithWindowNotice(TrendPayloads.CpuUtilization(resolved.DisplayName, hours_back, points, bucketMinutes, bucket_minutes is not null, budget.AutoPoints), notice), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_cpu_utilization", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_wait_stats"), Description("Gets the top SQL Server wait types over a time period ending at as_of, heaviest total wait first. Bounded by limit: wait_types_returned is how many you got; truncated means the window held more. The page holds only the heaviest waits: a sum over the page is not a sum over the server. <<GUIDE>> Gets the top SQL Server wait types aggregated over a time period, heaviest total wait first. Wait stats reveal what SQL Server spends time waiting on: high signal waits indicate CPU pressure, high resource waits indicate I/O or lock contention. Use this first to identify the dominant wait category, then drill into specific tools based on the wait type. THE PAGE IS BOUNDED BY limit: wait_types_returned is how many wait types you got and truncated says the window observed more than limit, the rows you have are the heaviest, and the ones past the cap are lighter, but a sum over the page is a sum over the page rather than over the server. A wait is counted in sys.dm_os_wait_stats only when it ends, so a wait still in progress (a long blocking incident, for example) reads zero until it finishes. For waits happening now use get_waiting_tasks or get_current_waits_trend.")]
    public static async Task<string> GetWaitStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum wait types to return, heaviest first. Default 20. This is what bounds the page: read truncated to know whether the window observed more.")] int limit = 20,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var now = windowEnd;
            /* #3541 A3: the caller's limit + 1 as the fetch, the extra row as the observed truncation
               signal. The reader's LIMIT 50 sat under a limit the tool accepts up to 1,000. */
            var rows = await DarlingDataReader.GetWaitStatsAsync(postgres, resolved.ServerId, now.AddHours(-hours_back), now, limit + 1, cancellationToken);
            if (rows.Count == 0)
            {
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "wait_stats", cancellationToken);
                if (gated != null) return AzureMasterFiguresReply.Attach(gated, masterNote);

                /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                if (await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "wait_stats", (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken) is { } precondition)
                {
                    return AzureMasterFiguresReply.Attach(precondition, masterNote);
                }

                /* #7010: the empty answer carries the window floor under hints, as the data answer carries it as keys. */
                var emptyNotice = await TableNoticeAsync(postgres, "wait_stats", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: true, cancellationToken);
                return AzureMasterFiguresReply.Attach(McpHelpers.Status("unavailable", "No wait stats data available for the specified time range.", emptyNotice.AsHints()), masterNote);
            }

            var truncated = rows.Count > limit;
            var page = truncated ? rows.Take(limit).ToList() : rows;

            var result = page.Select(r =>
            {
                var signalPct = r.TotalWaitTimeMs > 0 ? (double)r.TotalSignalWaitTimeMs / r.TotalWaitTimeMs * 100 : 0;
                return new
                {
                    wait_type = r.WaitType,
                    total_wait_time_ms = r.TotalWaitTimeMs,
                    total_signal_wait_ms = r.TotalSignalWaitTimeMs,
                    resource_wait_ms = r.TotalWaitTimeMs - r.TotalSignalWaitTimeMs,
                    waiting_tasks = r.TotalWaitingTasks,
                    signal_wait_pct = Math.Round(signalPct, 1)
                };
            });


            /* #4966: the window-floor notice. The read windows on collection_time over the raw wait_stats (through its view, no rollup tier),
               the column the probe reads. A rank cap hides no time range, so the coverage rule applies on a capped page too and
               the two flags are independent. Only a data answer carries it; the no-rows answers above stay bare. A window of 90
               minutes or less that answered rows starts no probe. */
            var windowStart = now.AddHours(-hours_back);
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "wait_stats", resolved.ServerName, windowStart, now, cancellationToken),
                windowStart, now, "wait_stats", logger: logger, cancellationToken: cancellationToken);

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #3541 A3: the page described as a page. No time bounds here — the rows are per-type
                   aggregates over the whole window, so there is no page reach to report, only a cap. */
                wait_types_returned = page.Count,
                truncated,
                order = "total_wait_time_ms_desc",
                waits = result
            }, McpHelpers.JsonOptions);
            return AzureMasterFiguresReply.Attach(notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json, masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_wait_stats", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_wait_types"), Description("Lists the distinct wait types observed on a server in the given time period, heaviest first. Useful for discovering which exact wait type to drill into with get_wait_trend.")]
    public static async Task<string> GetWaitTypes(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var types = await DarlingDataReader.GetDistinctWaitTypesAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, cancellationToken);

            if (types.Count == 0)
            {
                /*
                    An empty list said nothing about which nothing this is. A server that collected and was
                    quiet in THIS window wants the window widened; a server nothing has been stored for
                    wants somebody to look at collection, and widening will never fill it. Probed only here,
                    against the SAME source the read walks.
                */
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "wait_stats", cancellationToken);
                if (gated != null)
                {
                    return gated;
                }

                /* #10204: the collector's newest run recorded a named skip: that is the answer, asked before the empty and unavailable words. Lite's twin. */
                if (await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "wait_stats", (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken) is { } precondition)
                {
                    return precondition;
                }

                /* #7010: the empty answers carry the window floor under hints, and a cut window does not claim the window was quiet. */
                var emptyNotice = await TableNoticeAsync(postgres, "wait_stats", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: true, cancellationToken);
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, await DarlingDataReader.HasAnyWaitStatAsync(postgres, resolved.ServerId, cancellationToken)
                    ? McpHelpers.Status(
                        "empty",
                        emptyNotice.QuietUnlessCut(
                            factual: $"No wait types recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                            coveredClaim: ". This server has collected wait stats before, so this window was quiet: widen hours_back to find the most recent samples."),
                        emptyNotice.AsHints())
                    : McpHelpers.Status(
                        "unavailable",
                        $"No wait stats have EVER been recorded for {resolved.DisplayName}. This is not an empty window: nothing has been stored for this server at all. Delta wait stats need a SECOND collection cycle before the first row exists, so on a newly added server this clears itself; otherwise check that collection is running and that the server is enabled.",
                        emptyNotice.AsHints()), cancellationToken, now.AddHours(-hours_back));
            }

            var notice = await TableNoticeAsync(postgres, "wait_stats", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: false, cancellationToken);
            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                wait_types = types
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_wait_types", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_wait_trend"), Description("Gets one wait type's wait time per second over time, in time buckets. Use get_wait_types first to discover available wait types, or get_wait_stats for the dominant ones. A wait is counted in sys.dm_os_wait_stats only when it ends, so a wait still in progress (a long blocking incident, for example) reads zero until it finishes. For waits happening now use get_waiting_tasks or get_current_waits_trend." + McpHelpers.UtcStampsDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static Task<string> GetWaitTrend(
        NpgsqlDataSource postgres,
        [Description("The exact wait type name, e.g. CXPACKET, PAGEIOLATCH_SH.")] string wait_type,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        CancellationToken cancellationToken = default) =>
        GetWaitTrend(postgres, wait_type, server_name, hours_back, as_of, bucket_minutes, TrendBudget.Mcp(TrendBuckets.WaitMaxPoints), cancellationToken);

    /// <summary>get_wait_trend under an explicit <paramref name="budget"/> (#3960): the MCP tool passes its own, the
    /// web viewer's <c>/api/read</c> mirror <see cref="TrendBudget.Chart"/>.</summary>
    internal static async Task<string> GetWaitTrend(
        NpgsqlDataSource postgres, string wait_type, string? server_name, int hours_back, string? as_of, int? bucket_minutes, TrendBudget budget,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: reaches the raw table's 30-day retention (720 h); 0.70 s at 30 days on a large store. The ceiling is the WebReadReach row. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_wait_trend"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var now = windowEnd;
            var start = now.AddHours(-hours_back);
            var points = await DarlingDataReader.GetWaitBucketsAsync(postgres, resolved.ServerId, wait_type, start, now, bucketMinutes, cancellationToken);
            if (points.Count == 0)
            {
                /* The engine question comes BEFORE the distinct-values probe, not after it. Both are on
                   the miss path, so either order keeps the property that matters — but a permanently gated
                   engine takes this branch on every call, forever, and the probe below could never tell it
                   anything. Asking first makes that case one query instead of two. */
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "wait_stats", cancellationToken);
                if (gated != null)
                {
                    return AzureMasterFiguresReply.Attach(gated, masterNote);
                }

                /* Distinguish "unknown wait type here" from "nothing collected at all", handing back the
                   ones that do have data — Lite's get_wait_trend miss vocabulary. */
                var collected = await DarlingDataReader.GetDistinctWaitTypesAsync(postgres, resolved.ServerId, start, now, cancellationToken);
                /* #10204: the collector's newest run recorded a named skip: that is the answer, asked AFTER the engine gate and only for a wait the
                   skip could be hiding: nothing was collected in the window, or this wait type was. An unknown wait type over a window that holds
                   other types keeps its own answer below. Lite's twin. */
                if ((collected.Count == 0 || collected.Contains(wait_type))
                    && await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "wait_stats", (start, windowEnd), cancellationToken) is { } precondition)
                {
                    return AzureMasterFiguresReply.Attach(precondition, masterNote);
                }

                /* #7010: an empty or unavailable miss over a window the store does not reach back to is not a true negative, so it carries
                   the window floor under hints (merged into the collected_wait_types hint); not_collected is permanent and carries none. */
                var missNotice = await TableNoticeAsync(postgres, "wait_stats", resolved.ServerName, start, now, emptyAnswer: true, cancellationToken);
                /* #6446: the collector skips the ignored (benign) waits, so only those are never collected; a wait type it would
                   store that had no waiting in the window is empty, not not_collected. The hint stays for a typo. */
                var miss = TrendPayloads.WaitTrendMiss(wait_type, hours_back, IgnoredWaitDefaults.All, collected,
                    missNotice.WatchSentence, missNotice.WindowState == "not_held");
                /* #7167: an empty miss from an offline server answers unavailable, as the get_pg_* reads do. */
                return AzureMasterFiguresReply.Attach(await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, WithWindowHints(miss, missNotice), cancellationToken, start), masterNote);
            }

            var waitNotice = await TableNoticeAsync(postgres, "wait_stats", resolved.ServerName, start, now, emptyAnswer: false, cancellationToken);

            /* #3653 A5: wait_stats is the FIRST identity-epoch carrier (#3705), so this is the trend whose
               step a restart or failover most directly manufactures; the markers ride the payload's trailing
               key exactly as on the DarlingMcpTrendTools family (see that class's remarks), over the same
               window as the points. */
            var discontinuities = await DarlingTrendReader.GetBaselineDiscontinuitiesAsync(postgres, resolved.ServerId, start, now, cancellationToken);

            return AzureMasterFiguresReply.Attach(WithWindowNotice(TrendPayloads.WaitTrend(
                resolved.DisplayName, wait_type, hours_back, points, bucketMinutes, bucket_minutes is not null,
                budget.AutoPoints, BaselineDiscontinuities.ToPayload(discontinuities)), waitNotice), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_wait_trend", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_memory_stats"), Description("Gets the latest memory statistics snapshot: physical memory, buffer pool size, plan cache size, memory utilization %, and SQL Server memory model. Use this for a quick memory health check; use get_memory_clerks to see detailed breakdown by component. LATEST IS A TIME: this reads one snapshot, not a window, and captured_at is the instant that snapshot was collected - read it before treating any figure as current, because the newest row a store holds can be minutes or days old." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetMemoryStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var stats = await DarlingDataReader.GetLatestMemoryStatsAsync(postgres, resolved.ServerId, cancellationToken);
            if (stats == null)
                return AzureMasterFiguresReply.Attach(await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_stats", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_stats", cancellationToken)
                    ?? McpHelpers.Status("unavailable", "No memory stats available."), masterNote);

            /* ONE edition for the whole answer: the REGISTRY's (servers.sql_engine_edition), read once through the reader every
               other Darling MCP engine gate uses (DarlingEngineCapability.NotCollectedStatusAsync, which this tool also calls on
               its miss path). engine_edition, memory_note and the memory-state pair all follow it, so the tool cannot disagree
               with its own not_collected answers. The memory read carries no edition of its own. */
            var engineEdition = await DarlingEngineCapability.EngineEditionAsync(postgres, resolved.ServerId, cancellationToken);

            return AzureMasterFiguresReply.Attach(MemoryStatsPayload(resolved.DisplayName, stats, engineEdition), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_memory_stats", ex);
        }
    }

    /// <summary>#6226: the <c>empty</c> envelope for a ranking over a window the collector ran in and stored nothing, with
    /// <c>successful_runs_in_window</c> beside the sentence; null when it has no successful run in the window. Words in
    /// <see cref="CollectorRunFacts.RanFoundNothing"/>, shared with Lite. Names the database when the read was scoped to one.</summary>
    internal static string? EmptyCollectorRan(
        CollectorRunFacts facts, string collectorName, int hoursBack, string found, DatabaseFilter databases, bool requireDeltaBaseline = false,
        string? storedRowsExplanation = null, WatchVerdict? watched = null)
    {
        var chosen = databases.Describe();
        var scope = chosen is null ? null : chosen == DatabaseFilter.ManyDatabasesDescription ? chosen : $"database '{chosen}'";
        var message = facts.RanFoundNothing(collectorName, hoursBack, found, scope, requireDeltaBaseline, storedRowsExplanation, watched);
        /* #9341: when the runs stored rows, the count beside the run count says what the sentence rests on. */
        return message is null ? null : McpHelpers.Status("empty", message, new { successful_runs_in_window = facts.SuccessfulRunsInWindow, rows_collected_in_window = facts.RowsCollectedInWindow });
    }

    /// <summary>#5633 item 3: the empty-page envelope of the procedure tools, from the collector's own run history. Two cycles only while
    /// the collector is new; <c>empty</c> once it has run and found no procedure in the window. Words in <see cref="CollectorRunFacts"/>.</summary>
    internal static string EmptyProcedureStatsStatus(CollectorRunFacts facts, int hoursBack, int databasesLeftOut = 0, WatchVerdict? watched = null)
    {
        var (status, message) = facts.ProcedureStatsEmpty(hoursBack, databasesLeftOut, watched);
        return McpHelpers.Status(status, message);
    }

    /// <summary>
    /// The <c>get_memory_stats</c> payload for one snapshot. <paramref name="engineEdition"/> drives <c>engine_edition</c>, <c>memory_note</c>
    /// and the memory-state pair.
    /// <para>On an Azure SQL Database (edition 5) <c>total_physical_memory_mb</c> is the database's limit, not host RAM, so the keys keep their
    /// names and <c>memory_note</c> says so. The stored memory state there is the constant "Available", not a reading, so
    /// <c>system_memory_state</c> is null with a <c>system_memory_state_note</c> (<see cref="ServerHardwareScope.MemoryStateOrNull"/>).</para>
    /// </summary>
    internal static string MemoryStatsPayload(string serverName, DarlingDataReader.MemoryStatsRow stats, int engineEdition)
    {
        var utilization = stats.TotalPhysicalMemoryMb > 0
            ? (stats.TotalPhysicalMemoryMb - stats.AvailablePhysicalMemoryMb) / stats.TotalPhysicalMemoryMb * 100
            : 0;

        var payload = new
        {
            server = serverName,
            /* #3541 A10: the one stamp every latest-snapshot read publishes, under the one name. */
            captured_at = McpHelpers.FormatUtcInstant(stats.CollectionTime),
            total_physical_memory_mb = stats.TotalPhysicalMemoryMb,
            available_physical_memory_mb = stats.AvailablePhysicalMemoryMb,
            memory_utilization_pct = Math.Round(utilization, 1),
            system_memory_state = ServerHardwareScope.MemoryStateOrNull(engineEdition, stats.SystemMemoryState),
            system_memory_state_note = ServerHardwareScope.MemoryStateNoteFor(engineEdition),
            sql_memory_model = stats.SqlMemoryModel,
            target_server_memory_mb = stats.TargetServerMemoryMb,
            total_server_memory_mb = stats.TotalServerMemoryMb,
            buffer_pool_mb = stats.BufferPoolMb,
            plan_cache_mb = stats.PlanCacheMb,
            engine_edition = engineEdition == CollectorEngineCapability.UnknownEngineEdition ? (int?)null : engineEdition
        };

        if (!ServerHardwareScope.HardwareIsTheHosts(engineEdition))
            return JsonSerializer.Serialize(payload, McpHelpers.JsonOptions);

        var scoped = JsonSerializer.SerializeToNode(payload, McpHelpers.JsonOptions)!.AsObject();
        return ServerHardwareScope.WithMemoryNote(scoped).ToJsonString(McpHelpers.JsonOptions);
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_memory_clerks"), Description("Gets the top memory consumers by memory clerk type: shows which SQL Server components are using the most memory. LATEST IS A TIME: this reads the newest clerk snapshot, not a window, and captured_at is the instant it was collected.")]
    public static async Task<string> GetMemoryClerks(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var snapshot = await DarlingDataReader.GetLatestMemoryClerksAsync(postgres, resolved.ServerId, cancellationToken);

            if (snapshot.IsEmpty)
                /*
                    ONE branch here, deliberately, and it is the reason this read gets no existence probe.
                    The read is "every clerk at MAX(collection_time)", so zero rows back is logically the
                    same statement as zero rows in the table — any probe against that source would agree
                    with the read by construction and tell the caller nothing it did not already have. What
                    the caller does need is to be told that an empty clerk list is NEVER a quiet period,
                    because on a live SQL Server it cannot be: the DMV always has clerks.
                */
                return AzureMasterFiguresReply.Attach(await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_clerks", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_clerks", cancellationToken)
                    ?? McpHelpers.Status(
                        "unavailable",
                        $"No memory-clerk snapshot is available for {resolved.DisplayName}. This read returns the LATEST snapshot rather than a window, so an empty result is never a quiet period: a live SQL Server always has memory clerks. It means nothing the memory_clerks collector stored is still retained, either because it has not run for this server or because its rows have aged out. Check get_collection_health and get_collection_log for the memory_clerks collector."), masterNote);

            var result = snapshot.Rows.Select(r => new
            {
                clerk_type = r.ClerkType,
                memory_mb = Math.Round(r.MemoryMb, 2)
            });

            return AzureMasterFiguresReply.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                captured_at = McpHelpers.FormatUtcInstant(snapshot.CapturedAt!.Value),
                clerks = result
            }, McpHelpers.JsonOptions), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_memory_clerks", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_file_io_stats"), Description("Gets the latest per-database-file I/O stats: read/write counts, bytes, stall times, calculated latency. LATEST IS A TIME: the newest snapshot, not a window (with as_of, the newest at or before it); captured_at is when it was collected, and the deltas cover the sample_interval_seconds ending there. For latency over time use get_file_io_trend. sample_interval_seconds 0 means no delta was knowable for that file (first sighting, counter reset, a gap) and that row's latencies are null, not 0. <<GUIDE>> Gets the latest file I/O statistics per database file: read/write counts, bytes, stall times, and calculated latency. High read latency (>20ms) or write latency (>10ms for data, >2ms for log) often indicates storage bottlenecks. Each row carries sample_interval_seconds, the measured seconds its deltas accrued over; a 0 means no delta was knowable for that file at this collection (first sighting, counter reset, or a gap past the delta policy, typically a restart) and its latencies are null rather than 0. A file with no reads has a null read latency, and one with no writes a null write latency. LATEST IS A TIME: this reads the newest file-I/O snapshot, not a window, and captured_at is the instant it was collected; the deltas cover the sample_interval_seconds ending there.")]
    public static Task<string> GetFileIoStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default) =>
        GetFileIoStats(postgres, server_name, DatabaseFilter.One(database_name), as_of, cancellationToken);

    /// <summary>
    /// get_file_io_stats limited to <paramref name="databases"/> (#5244). The filter applies to the snapshot's rows, so a filtered read with
    /// no match is <c>empty</c>, not <c>unavailable</c>, and every answer says which databases it was limited to.
    /// </summary>
    internal static async Task<string> GetFileIoStats(
        NpgsqlDataSource postgres, string? server_name, DatabaseFilter databases, string? as_of = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var asOfError = AsOfSnapshot.Resolve(as_of, out var asOfUtc);
        if (asOfError != null) return asOfError;

        try
        {
            var snapshot = await DarlingDataReader.GetLatestFileIoStatsAsync(postgres, resolved.ServerId, databases, asOfUtc, cancellationToken);
            if (snapshot.IsEmpty)
            {
                if (!databases.IsAll)
                {
                    var capturedAt = await DarlingDataReader.GetLatestFileIoCaptureAsync(postgres, resolved.ServerId, asOfUtc, cancellationToken);
                    if (capturedAt is not null)
                    {
                        return McpHelpers.StatusForDatabase(
                            "empty",
                            $"The newest file I/O snapshot for {resolved.DisplayName} (captured_at {McpHelpers.FormatUtcInstant(capturedAt.Value)}) holds no files{DarlingMcpBlockingTools.ForChosenDatabases(databases)}. "
                            + $"The {(databases.Names.Count == 1 ? "name" : "names")}"
                            + " must match a collected database exactly; omit database_name for every database.",
                            databases.Describe());
                    }
                }

                return McpHelpers.WithDatabase(
                           await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "file_io_stats", cancellationToken)
                           ?? (asOfUtc is DateTime at
                               ? McpHelpers.Status("unavailable", AsOfSnapshot.NoneMessage("file I/O", AsOfSnapshot.FileIoLookback, at))
                               : null)
                           /* #10204: the collector's newest run recorded a named precondition: say what to fix instead of "unavailable". */
                           ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "file_io_stats", cancellationToken),
                           databases.Describe())
                    ?? McpHelpers.StatusForDatabase("unavailable", "No file I/O stats available.", databases.Describe());
            }

            var result = snapshot.Rows.Select(FileIoRowPayload);

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                database_name = databases.Describe(),
                captured_at = McpHelpers.FormatUtcInstant(snapshot.CapturedAt!.Value),
                files = result
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_file_io_stats", ex);
        }
    }

    /// <summary>One <c>get_file_io_stats</c> row as the tool reports it. A method of its own so a test can build a row and read
    /// the payload without a Postgres store: the size fields (null size plus a note for the Hyperscale log file) are the contract.</summary>
    internal static object FileIoRowPayload(DarlingDataReader.FileIoRow r) => new
    {
        database_name = r.DatabaseName,
        file_name = r.FileName,
        file_type = r.FileType,
        physical_name = r.PhysicalName,
        /* The log file of an Azure SQL Database Hyperscale database carries no size: the log lives in the log
           service. size_mb is null for it and size_note says why, the same text Lite's payload and the web table
           use. Every other file keeps its size and a null size_note. */
        size_mb = r.SizeMb is double sizeMb ? Math.Round(sizeMb, 1) : (double?)null,
        size_note = r.SizeNote,
        delta_reads = r.DeltaReads,
        delta_writes = r.DeltaWrites,
        delta_read_bytes = r.DeltaReadBytes,
        delta_write_bytes = r.DeltaWriteBytes,
        delta_stall_read_ms = r.DeltaStallReadMs,
        delta_stall_write_ms = r.DeltaStallWriteMs,
        /* #3540: the measured seconds the deltas accrued over, handed to the caller as the perfmon
           tools hand theirs. 0 means no delta on this row was knowable — the collector's first
           sighting of the file, a counter reset, or a gap past the policy — and the latencies below
           are null for it rather than the "0.00 ms" a restart used to read as. null on the interval
           itself is a pre-V127 row that never recorded one. */
        sample_interval_seconds = r.SampleIntervalSeconds,
        /* #13737: no operations is no latency, never 0 ms. */
        avg_read_latency_ms = r.IsUnknowable || r.DeltaReads <= 0 ? (double?)null : Math.Round((double)r.DeltaStallReadMs / r.DeltaReads, 2),
        avg_write_latency_ms = r.IsUnknowable || r.DeltaWrites <= 0 ? (double?)null : Math.Round((double)r.DeltaStallWriteMs / r.DeltaWrites, 2)
    };

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_tempdb_trend"), Description("Gets TempDB space usage over time in time buckets: user objects, internal objects, version store, total reserved and unallocated space, and the top consumer session, plus the tempdb log. Each point has peak_log_used_percent and peak_log_used_mb. Stated once for the window: log_total_mb, log_reuse_wait_desc, and log_truncation_holdup_reason (always as of the newest collection), plus log_holder_session_id, log_holder_login_name, log_holder_note, log_holder_source (latest_sample, or peak_in_window when the newest collection captured no holder, which is either because pressure cleared or because the log is still under pressure with none captured, and then the holder is the worst-ranked sample in the window that has one), log_holder_captured_at, and companion peak_log_holder, the highest log_used_percent sample that passes the holder gate (a captured holder, or >= 50% used with a log reuse wait other than NOTHING, so a NOTHING row with no holder is left out), ranked by percent so a spike with no holder columns is not hidden by a lower row that has one, when it is worse than the reported holder, and worst_log_holder, the worst sample that has a holder, emitted only when the newest collection has a holder and a worse older sample with a holder sits behind a fuller peak that has none. High version store can indicate long-running transactions under RCSI/SNAPSHOT isolation." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetTempDbTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        CancellationToken cancellationToken = default) =>
        GetTempDbTrend(postgres, server_name, hours_back, as_of, bucket_minutes, TrendBudget.Mcp(TrendBuckets.TempDbMcpAutoPoints, TrendBuckets.TempDbMaxPoints), cancellationToken);

    /// <summary>get_tempdb_trend under an explicit <paramref name="budget"/> (#3960): the MCP tool passes its own, the
    /// web viewer's <c>/api/read</c> mirror <see cref="TrendBudget.Chart"/>.</summary>
    internal static async Task<string> GetTempDbTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, TrendBudget budget,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: reaches the raw table's 30-day retention (720 h); 0.90 s at 30 days on a large store. The ceiling is the WebReadReach row. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_tempdb_trend"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var tempDbStart = windowEnd.AddHours(-hours_back);
            var points = await DarlingDataReader.GetTempDbBucketsAsync(postgres, resolved.ServerId, tempDbStart, windowEnd, bucketMinutes, cancellationToken);
            if (points.Count == 0)
            {
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "tempdb_stats", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "tempdb_stats", (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken);
                if (gated != null) return AzureMasterFiguresReply.Attach(gated, masterNote);

                /* #7010: the empty answer carries the window floor under hints. */
                var emptyNotice = await TableNoticeAsync(postgres, "tempdb_stats", resolved.ServerName, tempDbStart, windowEnd, emptyAnswer: true, cancellationToken);
                return AzureMasterFiguresReply.Attach(McpHelpers.Status("unavailable", "No TempDB data available.", emptyNotice.AsHints()), masterNote);
            }

            var notice = await TableNoticeAsync(postgres, "tempdb_stats", resolved.ServerName, tempDbStart, windowEnd, emptyAnswer: false, cancellationToken);
            /* #8881, #10350: the holder as of the window's newest collection, plus the worst historical log-pressure holder in the window so a cleared spike does not vanish. */
            var newestHolder = await DarlingDataReader.GetNewestTempDbLogHolderAsync(postgres, resolved.ServerId, tempDbStart, windowEnd, cancellationToken);
            var peakHolder = await DarlingDataReader.GetPeakTempDbLogHolderAsync(postgres, resolved.ServerId, tempDbStart, windowEnd, cancellationToken);
            /* #10369: the peak ranks by percent first, so it may be a spike with no holder columns. The worst row that has a holder is read only then, since a peak that has one already is it. */
            var worstHolder = TempDbLogHolderLine.HasHolder(peakHolder) ? peakHolder : await DarlingDataReader.GetWorstTempDbLogHolderAsync(postgres, resolved.ServerId, tempDbStart, windowEnd, cancellationToken);
            return AzureMasterFiguresReply.Attach(WithWindowNotice(TrendPayloads.TempDbTrend(resolved.DisplayName, hours_back, points, bucketMinutes, bucket_minutes is not null, budget.AutoPoints, newestHolder, peakHolder, worstHolder), notice), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_tempdb_trend", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Stamped)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_perfmon_stats"), Description("Gets the latest SQL Server performance counter values (batch requests/sec, compilations/sec, deadlocks/sec, and more). LATEST IS A TIME: the newest snapshot, not a window; captured_at is when it was collected; use get_perfmon_trend for history. counter_kind: gauge = value IS the reading, delta_value null; rate = value is cumulative, delta_value its per-interval change, per_second that change per second (null when unknowable); other = a non-rate per-interval change; null counter_kind predates the column, classify by name (ends in /sec = rate). <<GUIDE>> Gets the latest SQL Server performance counter values: batch requests/sec, compilations/sec, deadlocks/sec, and more. Provides throughput context to distinguish a busy server from a sick one. Use counter_name or instance_name to filter results: each matches the whole name first, ignoring case, and falls back to a case-insensitive substring match only when no name equals it, so 'Transactions/sec' returns that one counter and not Write Transactions/sec beside it, while a partial name still finds its counters. LATEST IS A TIME: this reads the newest counter snapshot, not a window, and captured_at is the instant it was collected; use get_perfmon_trend for a counter over time. Each row carries counter_kind from the stored cntr_type: 'gauge' means value IS the reading (a level such as Total Server Memory (KB); delta_value is null because a level has no delta), 'rate' means value is a cumulative count (a running total, not a rate), delta_value is its change over the last collection interval, and per_second is that change divided by the interval's seconds: the counter's rate, the figure to report for it, and null when no delta was knowable (a first collection, a counter reset or a restart), 'other' means an average/fraction numerator whose delta_value is a per-interval change and not a rate; null counter_kind is a row written before the type was stored, classify it by name (a counter whose name ends in /sec is a rate, and carries per_second). Log Growths is a running count stored as a gauge, so diff two samples for growths in a period. Percent Log Used trends prefer _Total, so filter by instance_name to see one database." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetPerfmonStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Filter to one counter name, e.g. 'Batch Requests/sec': the whole name, ignoring case; a case-insensitive substring match only when no counter has that exact name.")] string? counter_name = null,
        [Description("Filter to one instance name, e.g. a database name: the whole name, ignoring case; a case-insensitive substring match only when no instance has that exact name.")] string? instance_name = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var snapshot = await DarlingDataReader.GetLatestPerfmonStatsAsync(postgres, resolved.ServerId, cancellationToken);
            if (snapshot.IsEmpty)
                return AzureMasterFiguresReply.Attach(await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "perfmon_stats", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "perfmon_stats", cancellationToken)
                    ?? McpHelpers.Status("unavailable", "No perfmon stats available."), masterNote);

            /* #7903: the whole name first, ignoring case; a substring match only when no name equals the filter, so one
               counter's name does not take its longer neighbours. The shared helper is Lite's twin's too. */
            var byCounter = McpHelpers.FilterByNameExactThenContains(snapshot.Rows, r => r.CounterName, counter_name);
            var filtered = McpHelpers.FilterByNameExactThenContains(byCounter, r => r.InstanceName, instance_name);
            var capturedAt = McpHelpers.FormatUtcInstant(snapshot.CapturedAt!.Value);

            /* #8090: a filter that matches nothing answers a status word with the names the snapshot does hold, as the trend
               does for an unknown counter, instead of counters: [] with no word beside it. */
            if (filtered.Count == 0)
            {
                return AzureMasterFiguresReply.Attach(TrendPayloads.PerfmonLatestMiss(
                    counter_name, instance_name, capturedAt,
                    snapshot.Rows.Select(r => r.CounterName).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList(),
                    byCounter.Select(r => r.InstanceName).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList()), masterNote);
            }

            /* One row per counter, built by the shared TrendPayloads.PerfmonLatestRow that Lite's McpPerfmonTools
               calls too: counter_kind is the stored type's three-way reading (V132, #3653 A7), delta_value is null
               on a gauge because the collector writes none, and a rate row adds per_second, its delta over the
               stored interval, so the running total in value is never the only number a reader gets. */
            var result = filtered.Select(PerfmonRowPayload).ToList();

            /* #6180: the page is cut to the shared response target (see TrendPayloads.PerfmonLatestReply). */
            return AzureMasterFiguresReply.Attach(TrendPayloads.PerfmonLatestReply(
                resolved.DisplayName, capturedAt, result, AzureMasterFiguresReply.BudgetLess(masterNote, McpResponseBudget.DefaultBytes)), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_perfmon_stats", ex);
        }
    }

    /// <summary>One <c>get_perfmon_stats</c> row, built by the builder Lite's tool uses
    /// (<see cref="TrendPayloads.PerfmonLatestRow"/>). A method of its own so the row can be checked without a
    /// store.</summary>
    internal static Dictionary<string, object?> PerfmonRowPayload(DarlingDataReader.PerfmonRow r) =>
        TrendPayloads.PerfmonLatestRow(r.CounterName, r.InstanceName, r.Value, r.DeltaValue, r.SampleIntervalSeconds, r.CntrType, r.ObjectName);
}
