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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// <c>get_resource_semaphore</c> and <c>get_memory_grants</c>, stored reads through <see cref="DarlingMemoryGrantReader"/>.
/// Each serves <c>grants</c> (newest snapshot, with its age) and <c>window</c> (aggregate over every snapshot), so an
/// earlier grant storm is not hidden behind a calm latest snapshot (#3541 A10).
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpMemoryGrantTools
{
    /// <summary>
    /// #7010: the window-floor notice of the raw memory_grant_stats table over [<paramref name="start"/>, <paramref name="end"/>].
    /// A failed probe answers <see cref="McpWindowNotice.Unavailable"/>, which costs the notice and never the rows.
    /// </summary>
    private static Task<McpWindowNotice> NoticeAsync(
        NpgsqlDataSource postgres, string serverName, DateTime start, DateTime end, bool emptyAnswer, CancellationToken cancellationToken) =>
        DarlingMcpWindowNotice.ReadAsync(
            () => DarlingMcpWindowNotice.Probe(postgres, "memory_grant_stats", serverName, start, end, cancellationToken),
            start, end, "memory_grant_stats", emptyAnswer: emptyAnswer, cancellationToken: cancellationToken);

    /// <summary>
    /// #7010: the answer for a window with no snapshot. An engine that never collects memory grants says so first, bare (no
    /// notice, so it stays distinguishable from a quiet window). Otherwise "unavailable" carries the window-floor notice under
    /// <c>hints</c>, because an empty answer over a window the store does not reach back to is not a true negative.
    /// </summary>
    private static async Task<string> UnavailableAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string displayName, DateTime start, DateTime end, string? gated, CancellationToken cancellationToken)
    {
        /* #10204: the caller passes the engine gate first and, after it, the collector's named precondition (a precondition question is asked inside the
           tool method, capability first), so a permanent engine gap still outranks a fixable setup step. */
        if (gated is not null) return gated;

        var notice = await NoticeAsync(postgres, serverName, start, end, emptyAnswer: true, cancellationToken);
        return DarlingMcpWindowNotice.FinishEmpty(McpHelpers.Status("unavailable", "No memory grant data available.", notice.AsHints()), notice);
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Windowed)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_resource_semaphore"), Description("Same snapshots as get_memory_grants, per semaphore+pool, plus target/max-target ceilings its grants[]/window[] omit. Granted/available memory, waiters, timeout/forced pressure, window ends at as_of. TWO READS: grants[] is the NEWEST snapshot (moment: captured_at/age_seconds); window[] aggregates EVERY snapshot (peak waiters+when, peak/min memory, summed timeout/forced deltas). Read window[] for 'was there pressure', grants[] for 'is there pressure now'. No rows: unavailable (not_collected first). interval_known false (restart marker or pre-column): zero deltas aren't 'no timeouts'. <<GUIDE>> Gets resource semaphore statistics showing granted vs available workspace memory against the target/max-target ceiling, waiter counts, and timeout/forced grant pressure indicators. High waiter counts or rising timeout/forced deltas indicate memory grant pressure affecting query performance. TWO READS UNDER ONE WINDOW: grants[] is the NEWEST snapshot in the window (one row per resource semaphore and pool), stamped once as captured_at with age_seconds against the window's end - it is a moment, not the window. window[] aggregates EVERY snapshot in the window per (resource_semaphore_id, pool_id): peak_waiter_count and peak_waiters_at (the most sessions ever seen waiting for a grant and when), peak_granted_memory_mb and peak_granted_at (the largest granted memory and when - not the time of peak waiters), min_available_memory_mb, and timeout_errors_in_window / forced_grants_in_window (the SUM of the per-interval deltas across the window). Each grants[] row also carries sample_interval_seconds, the measured seconds its two deltas accrued over; it is null with interval_known false when the row is a restart marker (no delta was knowable, so the zero deltas beside it are not 'no timeouts') or predates the column. interval_seconds is the interval these deltas cover, null when it can't be known - the same name the latch and spinlock tools use; sample_interval_seconds carries the same value and is kept for existing readers. " + McpToolGuideTopics.MemoryGrantWindowReadOrder)]
    public static async Task<string> GetResourceSemaphore(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24. window[] aggregates every snapshot in these hours; grants[] is the newest snapshot in them.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var now = windowEnd;
            var windowStart = now.AddHours(-hours_back);
            var rows = await DarlingMemoryGrantReader.GetResourceSemaphoreLatestAsync(
                postgres, resolved.ServerId, windowStart, now, cancellationToken);
            if (rows.Count == 0)
                return AzureMasterFiguresReply.Attach(await UnavailableAsync(
                    postgres, resolved.ServerId, resolved.ServerName, resolved.DisplayName, windowStart, now,
                    await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_grant_stats", cancellationToken)
                        ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_grant_stats", (windowStart, windowEnd), cancellationToken),
                        cancellationToken), masterNote);

            /* Same window bounds as the latest read, so the window's last_snapshot_at IS captured_at and the
               two halves describe one span of the same rows (#3541 A10). */
            var window = await DarlingMemoryGrantReader.GetResourceSemaphoreWindowAsync(
                postgres, resolved.ServerId, windowStart, now, cancellationToken);

            var grants = rows.Select(r => new
            {
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                resource_semaphore_id = r.ResourceSemaphoreId,
                pool_id = r.PoolId,
                target_memory_mb = r.TargetMemoryMb,
                /* #7676: null for the small-query semaphore (id 1): the DMV has no max target for it and the store keeps that NULL. */
                max_target_memory_mb = r.MaxTargetMemoryMb,
                total_memory_mb = r.TotalMemoryMb,
                available_memory_mb = r.AvailableMemoryMb,
                granted_memory_mb = r.GrantedMemoryMb,
                used_memory_mb = r.UsedMemoryMb,
                grantee_count = r.GranteeCount,
                waiter_count = r.WaiterCount,
                timeout_error_count = r.TimeoutErrorCount,
                forced_grant_count = r.ForcedGrantCount,
                timeout_error_count_delta = r.TimeoutErrorCountDelta,
                forced_grant_count_delta = r.ForcedGrantCountDelta,
                /* #3540 (V128): the interval the deltas accrued over, the way the perfmon and file-I/O tools
                   hand it over. A stored 0 is the calculator's no-delta-knowable marker (a restart, not a
                   quiet semaphore) and is reported as null rather than 0 — 0 seconds is not a measurement;
                   a pre-V128 row that never recorded one is null too. interval_known states the one thing
                   both nulls have in common: the two *_delta zeros beside them are not "none this interval". */
                sample_interval_seconds = r.SampleIntervalSeconds is > 0 ? r.SampleIntervalSeconds : null,
                /* #3653 item 17: the same fact under the name get_latch_stats/get_spinlock_stats use, beside
                   the original sample_interval_seconds rather than in place of it. */
                interval_seconds = r.SampleIntervalSeconds is > 0 ? r.SampleIntervalSeconds : null,
                interval_known = r.SampleIntervalSeconds is > 0
            });

            var notice = await NoticeAsync(postgres, resolved.ServerName, windowStart, now, emptyAnswer: false, cancellationToken);
            return AzureMasterFiguresReply.Attach(DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                window_start = McpHelpers.FormatUtcInstant(windowStart),
                window_end = McpHelpers.FormatUtcInstant(now),
                /* Every grants[] row shares this stamp by construction (the read is WHERE collection_time =
                   MAX(...) in the window); it is published once, as the snapshot's own clock. */
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                age_seconds = LatestSnapshotStamp.AgeSeconds(rows[0].CollectionTime, now),
                grants,
                window = window.Select(WindowShape),
                window_note = WindowSamplingNote
            }, McpHelpers.JsonOptions), notice), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_resource_semaphore", ex);
        }
    }

    [ReadsLatestSnapshot(LatestSnapshotShape.Windowed)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_memory_grants"), Description("Per-pool read of the snapshots get_resource_semaphore keeps per semaphore (it adds the target/max-target ceilings). Granted vs available workspace memory, waiters, timeout/forced grant deltas, over a window ending at as_of (default 1h). TWO READS: grants[] is the NEWEST snapshot in the window (a moment: captured_at/age_seconds); window[] aggregates EVERY snapshot in it, per pool (peak waiters+when, peak/min memory, summed timeout/forced deltas). Read window[] for 'was there pressure', grants[] for 'is there pressure now'. No rows: unavailable (or not_collected first). <<GUIDE>> Gets resource semaphore statistics showing granted vs available workspace memory per resource pool, waiter counts, and timeout/forced grant deltas. High waiter counts or rising timeout deltas indicate memory grant pressure affecting query performance. TWO READS UNDER ONE WINDOW: grants[] is the NEWEST snapshot in the window (one row per pool, summed across its semaphores), stamped once as captured_at with age_seconds against the window's end - it is a moment, not the window. window[] aggregates EVERY snapshot in the window per pool: peak_waiter_count and peak_waiters_at (the most sessions ever seen waiting on the pool at one instant and when), peak_granted_memory_mb and peak_granted_at (the largest granted memory and when - not the time of peak waiters), min_available_memory_mb, and timeout_errors_in_window / forced_grants_in_window (the SUM of the per-interval deltas across the window). CHART=TRUE instead answers the whole window as a series: one point per bucket per pool (bucket_minutes picks the width, only with chart=true), each with granted/available/used/target MB, grantees, waiters and the timeout/forced-grant deltas summed in the bucket, and no grants[]/window[]. " + McpHelpers.UtcStampsDescription + McpToolGuideTopics.MemoryGrantWindowReadOrder)]
    public static Task<string> GetMemoryGrants(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 1. window[] aggregates every snapshot in these hours; grants[] is the newest snapshot in them.")] int hours_back = 1,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("true: return the window as a series (one point per bucket per pool: granted/available/used/target MB, grantees, waiters, timeout and forced-grant deltas) instead of grants[]/window[]. Default false.")] bool chart = false,
        [Description(TrendBuckets.BucketMinutesDescription + " Only with chart=true.")] int? bucket_minutes = null,
        CancellationToken cancellationToken = default) =>
        GetMemoryGrants(postgres, server_name, hours_back, as_of, chart, bucket_minutes, TrendBudget.Mcp(TrendBuckets.MemoryGrantChartMaxPoints), McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>get_memory_grants under an explicit <paramref name="budget"/> for its <c>chart: true</c> series (#6299): the MCP tool passes its own,
    /// the web viewer's <c>/api/read</c> mirror passes <see cref="TrendBudget.Chart"/>. Without <paramref name="chart"/> the answer is the
    /// original grants[]/window[] one, unchanged.</summary>
    internal static async Task<string> GetMemoryGrants(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, bool chart, int? bucket_minutes, TrendBudget budget,
        int? responseByteBudget, CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        if (!chart && bucket_minutes != null)
            return McpHelpers.Refusal("bucket_minutes", "bucket_minutes only applies with chart=true; the default answer is not bucketed.");

        var bucketMinutes = 0;
        if (chart)
        {
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out bucketMinutes);
            if (bucketError != null) return bucketError;
        }

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var now = windowEnd;
            var windowStart = now.AddHours(-hours_back);
            /* One name for both answers' notice: the window-floor census reads the write as `effective_start = notice.EffectiveStart,`. */
            McpWindowNotice notice;
            if (chart)
            {
                /* #12829: a chart point is one pool over one bucket, so the MCP answer's automatic width covers every pool in the window. */
                if (responseByteBudget is not null && bucket_minutes is null)
                {
                    var pools = await DarlingMemoryGrantReader.GetMemoryGrantPoolCountAsync(postgres, resolved.ServerId, windowStart, now, cancellationToken);
                    if (pools > 1)
                    {
                        var poolError = TrendBuckets.Resolve(hours_back, null, pools,
                            TrendBudget.Mcp(TrendBuckets.MemoryGrantMcpMultiPoolAutoPoints, TrendBuckets.MemoryGrantChartMaxPoints), out bucketMinutes);
                        if (poolError != null) return poolError;
                    }
                }

                var points = await DarlingMemoryGrantReader.GetMemoryGrantChartAsync(
                    postgres, resolved.ServerId, windowStart, now, bucketMinutes, cancellationToken);
                /* A window with no collected snapshot is no data, never a line of zeros; a collected snapshot with no grants is a
                   point of zeros (the viewer's own reading). */
                if (points.Count == 0)
                    return AzureMasterFiguresReply.Attach(await UnavailableAsync(
                        postgres, resolved.ServerId, resolved.ServerName, resolved.DisplayName, windowStart, now,
                        await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_grant_stats", cancellationToken)
                        ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_grant_stats", (windowStart, windowEnd), cancellationToken),
                        cancellationToken), masterNote);

                notice = await NoticeAsync(postgres, resolved.ServerName, windowStart, now, emptyAnswer: false, cancellationToken);

                string ChartReply(IReadOnlyList<DarlingMemoryGrantReader.MemoryGrantChartRow> kept) => JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    hours_back,
                    effective_start = notice.EffectiveStart,
                    window_truncated = notice.WindowTruncated,
                    truncation_note = notice.TruncationNote,
                    window_start = McpHelpers.FormatUtcInstant(windowStart),
                    window_end = McpHelpers.FormatUtcInstant(now),
                    bucket_minutes = bucketMinutes,
                    aggregate_note = ChartNote,
                    entries = kept.Select(p => new
                    {
                        collection_time = McpHelpers.FormatUtcInstant(p.CollectionTime),
                        pool_id = p.PoolId,
                        available_memory_mb = Math.Round(p.AvailableMemoryMb, 2),
                        granted_memory_mb = Math.Round(p.GrantedMemoryMb, 2),
                        used_memory_mb = Math.Round(p.UsedMemoryMb, 2),
                        target_memory_mb = Math.Round(p.TargetMemoryMb, 2),
                        max_target_memory_mb = Math.Round(p.MaxTargetMemoryMb, 2),
                        grantee_count = p.GranteeCount,
                        waiter_count = p.WaiterCount,
                        timeout_error_count_delta = p.TimeoutErrorCountDelta,
                        forced_grant_count_delta = p.ForcedGrantCountDelta,
                        snapshots = p.Snapshots
                    })
                }, McpHelpers.JsonOptions);

                return AzureMasterFiguresReply.Attach(DarlingMcpWindowNotice.Finish(
                    responseByteBudget is int byteBudget ? FitChart(points, ChartReply, hours_back, AzureMasterFiguresReply.BudgetLess(masterNote, byteBudget)) : ChartReply(points), notice), masterNote);
            }

            var rows = await DarlingMemoryGrantReader.GetMemoryGrantsLatestAsync(
                postgres, resolved.ServerId, windowStart, now, cancellationToken);
            if (rows.Count == 0)
                return AzureMasterFiguresReply.Attach(await UnavailableAsync(
                    postgres, resolved.ServerId, resolved.ServerName, resolved.DisplayName, windowStart, now,
                    await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_grant_stats", cancellationToken)
                        ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_grant_stats", (windowStart, windowEnd), cancellationToken),
                        cancellationToken), masterNote);

            var window = await DarlingMemoryGrantReader.GetMemoryGrantsWindowAsync(
                postgres, resolved.ServerId, windowStart, now, cancellationToken);

            var grants = rows.Select(r => new
            {
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                pool_id = r.PoolId,
                available_memory_mb = Math.Round(r.AvailableMemoryMb, 2),
                granted_memory_mb = Math.Round(r.GrantedMemoryMb, 2),
                used_memory_mb = Math.Round(r.UsedMemoryMb, 2),
                grantee_count = r.GranteeCount,
                waiter_count = r.WaiterCount,
                timeout_error_count_delta = r.TimeoutErrorCountDelta,
                forced_grant_count_delta = r.ForcedGrantCountDelta
            });

            notice = await NoticeAsync(postgres, resolved.ServerName, windowStart, now, emptyAnswer: false, cancellationToken);
            return AzureMasterFiguresReply.Attach(DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                window_start = McpHelpers.FormatUtcInstant(windowStart),
                window_end = McpHelpers.FormatUtcInstant(now),
                captured_at = McpHelpers.FormatUtcInstant(rows[0].CollectionTime),
                age_seconds = LatestSnapshotStamp.AgeSeconds(rows[0].CollectionTime, now),
                grants,
                window = window.Select(WindowShape),
                window_note = WindowSamplingNote
            }, McpHelpers.JsonOptions), notice), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_memory_grants", ex);
        }
    }

    /// <summary>
    /// #12829: keeps the newest whole buckets of a chart that does not fit <paramref name="budgetBytes"/> (a bucket with some pools missing
    /// reads as a pool that was not there) and says so, as the other trend reads do.
    /// </summary>
    private static string FitChart(
        List<DarlingMemoryGrantReader.MemoryGrantChartRow> points, Func<IReadOnlyList<DarlingMemoryGrantReader.MemoryGrantChartRow>, string> serialize, int hoursBack, int budgetBytes)
    {
        var buckets = points.Select(p => p.CollectionTime).Distinct().OrderBy(t => t).ToList();

        string Reply(int newest)
        {
            if (newest >= buckets.Count) return serialize(points);

            var first = buckets[buckets.Count - newest];
            var kept = points.Where(p => p.CollectionTime >= first).ToList();
            var node = JsonNode.Parse(serialize(kept))!.AsObject();
            node["budget_truncated"] = true;
            node["budget_note"] = McpResponseBudget.PageCutNote(points.Count, kept.Count, "newest points kept, oldest first", "points",
                TrendBuckets.BudgetCutRemedy(hoursBack, newest, 1, first));
            return node.ToJsonString(McpHelpers.JsonOptions);
        }

        return McpResponseBudget.FitPrefix(buckets.Count, Reply, budgetBytes).Json;
    }

    /// <summary>What a chart point is (#6299): the sizing MB and the grantee and waiter counts are the mean of the bucket's snapshots (readings at
    /// an instant), the two deltas are summed (they are per-interval counts). A snapshot with no grants is a real point of zeros; a window with no
    /// snapshot has no points at all.</summary>
    internal const string ChartNote =
        "Each point is one pool over one bucket: sizing MB, grantees and waiters are the mean of the bucket's snapshots, timeouts and forced grants are summed. A snapshot with no grants is a point of zeros. A restart's unrated interval counts as 0 in the deltas.";

    /// <summary>#6129: the window's peaks are maxima over the snapshots taken every collection interval, so a wait or grant
    /// shorter than the interval can fall between two snapshots. A peak of 0 is therefore "none sampled", not "no grant
    /// pressure": RESOURCE_SEMAPHORE waits in get_wait_stats can coexist with peak_waiter_count 0.</summary>
    internal const string WindowSamplingNote =
        "window[] peaks are sampled once per collection interval and can miss a wait or grant shorter than it; a peak of 0 does not rule out grant pressure (check RESOURCE_SEMAPHORE in get_wait_stats). A peak of 0 has a null *_at.";

    /// <summary>
    /// The window half's payload shape, shared by both lenses. The pool lens carries a null <c>resource_semaphore_id</c>, which
    /// <see cref="McpHelpers.JsonOptions"/> writes rather than drops, so one key set describes both.
    /// </summary>
    internal static object WindowShape(MemoryGrantWindowRow w) => new
    {
        resource_semaphore_id = w.ResourceSemaphoreId,
        pool_id = w.PoolId,
        snapshots_in_window = w.SnapshotsInWindow,
        first_snapshot_at = McpHelpers.FormatUtcInstant(w.FirstSnapshotAt),
        last_snapshot_at = McpHelpers.FormatUtcInstant(w.LastSnapshotAt),
        peak_waiter_count = w.PeakWaiterCount,
        peak_waiters_at = w.PeakWaiterCount > 0 ? McpHelpers.FormatUtcInstant(w.PeakWaitersAt) : null,
        peak_granted_memory_mb = Math.Round(w.PeakGrantedMemoryMb, 2),
        peak_granted_at = w.PeakGrantedMemoryMb > 0 ? McpHelpers.FormatUtcInstant(w.PeakGrantedAt) : null,
        min_available_memory_mb = Math.Round(w.MinAvailableMemoryMb, 2),
        timeout_errors_in_window = w.TimeoutErrorsInWindow,
        forced_grants_in_window = w.ForcedGrantsInWindow
    };

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_memory_pressure_events"), Description("Gets memory pressure events (memory_notification: RESOURCE_MEMPHYSICAL_LOW/_HIGH, RESOURCE_MEMVIRTUAL_LOW, RESOURCE_MEM_STEADY) from RING_BUFFER_RESOURCE_MONITOR, over a sample_time window ending at as_of (default 24h), oldest first. Newest 200 (limit); summary counts the window; read truncated. memory_indicators_process/_system: 0-1 normal, 2 medium (Resource Monitor trims caches, cuts grants), 3+ severe (aggressive eviction); process is this instance, system is the whole box. Empty: none in the window. not_collected: Azure SQL DB (no ring buffer) or a non-SQL Server target.\n<<GUIDE>> A reply past the 32 KB budget drops the oldest events and says so (budget_truncated, budget_note). Gets memory pressure notifications from the RING_BUFFER_RESOURCE_MONITOR ring buffer (same source as sp_pressuredetector). Returns RESOURCE_MEMPHYSICAL_LOW, RESOURCE_MEMVIRTUAL_LOW, RESOURCE_MEMPHYSICAL_HIGH, and RESOURCE_MEM_STEADY notifications with indicator values.\n\nIndicator scale (applies to both memory_indicators_process and memory_indicators_system):\n  0-1 = normal, no pressure\n  2   = medium pressure (SQL Server's Resource Monitor starts trimming caches and reducing grants)\n  3+  = severe pressure (aggressive buffer pool / plan cache eviction)\n\nmemory_indicators_process = SQL Server process itself is under memory pressure (workload-induced).\nmemory_indicators_system  = Windows is signaling low memory system-wide (could be other tenants on the box).\n\nNot available on Azure SQL DB (ring buffer not exposed). Process pressure: check get_memory_grants and get_memory_clerks. System pressure with process normal: check get_server_properties (likely another process on the box, not SQL Server)." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetMemoryPressureEvents(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description("Newest events to return, still oldest first. Default 200, max 1000. summary counts the whole window; read truncated.")] int limit = DefaultPressureEventsLimit,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var limitError = McpHelpers.ValidateTop(limit);
        return limitError != null
            ? Task.FromResult(limitError)
            : GetMemoryPressureEventsCore(postgres, server_name, hours_back, limit, as_of, logger, McpResponseBudget.DefaultBytes, cancellationToken);
    }

    /// <summary>The default page of get_memory_pressure_events (#7516): a server under pressure writes thousands of samples a day.</summary>
    public const int DefaultPressureEventsLimit = 200;

    /// <summary>
    /// get_memory_pressure_events with EVERY event in the window (#7516): the web Memory tab counts all the samples into its
    /// per-hour chart, so it must not take the tool's default page. The reply still carries the summary.
    /// </summary>
    internal static Task<string> GetMemoryPressureEventsUncapped(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, ILogger? logger, CancellationToken cancellationToken) =>
        GetMemoryPressureEventsCore(postgres, server_name, hours_back, null, as_of, logger, responseByteBudget: null, cancellationToken);

    /* #11243: responseByteBudget is the MCP tool's reply budget. The web mirror passes null and keeps every event its chart counts. */
    private static async Task<string> GetMemoryPressureEventsCore(
        NpgsqlDataSource postgres, string? server_name, int hours_back, int? limit, string? as_of, ILogger? logger, int? responseByteBudget,
        CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var page = await DarlingMemoryGrantReader.GetMemoryPressureEventsAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, limit, cancellationToken);
            var rows = page.Rows;

            /* #4966: where the store's coverage of the window starts, in the three keys every window-floor tool writes. The events are
               windowed on sample_time, and an event can predate the collection that stored it (a ring-buffer read hands back history), so
               the probe is the memory pressure source (DataWindowFloor.Source.ForMemoryPressureEvents): its SQL takes the earlier of the
               server's coverage and its first event in the window, and no event shown can sit before the start named. An answer with rows
               over a window of 90 minutes or less needs no probe; an empty one is always probed. */
            var windowStart = now.AddHours(-hours_back);
            if (rows.Count == 0)
            {
                /* not_collected first: it carries no notice, so a probe before it would be thrown away. */
                var notCollected = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_pressure_events", cancellationToken);
                if (notCollected is not null)
                {
                    return notCollected;
                }

                /* #10204: the collector's newest run recorded a named precondition: say what to fix instead of an empty or unavailable answer. */
                if (await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_pressure_events", (windowStart, windowEnd), cancellationToken) is { } precondition)
                {
                    return precondition;
                }
            }

            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, DataWindowFloor.Source.ForMemoryPressureEvents(), resolved.ServerName, windowStart, now, cancellationToken),
                windowStart, now, "memory_pressure_events", emptyAnswer: rows.Count == 0, logger: logger, cancellationToken: cancellationToken,
                watched: DarlingMcpWindowNotice.WatchedBySource(postgres, DataWindowFloor.Source.ForMemoryPressureEvents(), resolved.ServerName, windowStart, now, logger, cancellationToken));

            if (rows.Count == 0)
                /* #7167: an offline server's empty window answers unavailable, as Lite's twin does. */
                return await DarlingServerOfflineNote.EmptyAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, now,
                    McpHelpers.Status("empty", notice.QuietUnlessCut(factual: "No memory pressure events found in the requested time range", coveredClaim: "."), notice.AsHints()), cancellationToken, windowStart);

            string? rowCapNote = page.Truncated
                ? McpEventListBudget.RowCapLimitNote(page.ShownEvents, page.TotalEvents, limit, McpHelpers.MaxTop)
                : null;
            var payload = new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #7516: the cap, whether the window held more (observed from the extra row), and the whole window's counts. events_returned is the
                   page's count; total_events is the window's. */
                limit,
                truncated = page.Truncated,
                events_returned = page.ShownEvents,
                /* #9337: the page's raw rows. events_returned counts events (a notification and one second), the unit total_events uses, so
                   it never exceeds total_events; several rows can share an event. */
                rows_returned = rows.Count,
                order = "oldest_first",
                oldest_returned_at = McpHelpers.FormatEffectiveStart(rows[0].SampleTime),
                newest_returned_at = McpHelpers.FormatEffectiveStart(rows[^1].SampleTime),
                limit_note = rowCapNote,
                indicator_note = PerformanceMonitor.Common.MemoryPressureIndicatorNote.For(
                    rows.Select(r => ((string?)r.MemoryNotification, (int?)r.MemoryIndicatorsProcess, (int?)r.MemoryIndicatorsSystem))),
                summary = new
                {
                    total_events = page.TotalEvents,
                    medium_or_worse_events = page.MediumOrWorseEvents,
                    by_notification = page.ByNotification.Select(n => new
                    {
                        memory_notification = n.MemoryNotification,
                        events = n.Events,
                        medium_or_worse_events = n.MediumOrWorseEvents
                    })
                },
                events = rows.Select(r => new
                {
                    sample_time = McpHelpers.FormatUtcInstant(r.SampleTime),
                    memory_notification = r.MemoryNotification,
                    memory_indicators_process = r.MemoryIndicatorsProcess,
                    memory_indicators_system = r.MemoryIndicatorsSystem,
                    memory_node_id = r.MemoryNodeId
                })
            };
            var json = JsonSerializer.Serialize(payload, McpHelpers.JsonOptions);
            var reply = notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;

            /* #13021: rows with no event at medium or worse read as "no pressure", so the reply says how much of the range was watched. Lite's twin does the same. */
            if (page.MediumOrWorseEvents == 0)
            {
                reply = McpHelpers.WithWatchVerdict(
                    reply,
                    await CollectorWatchReader.JudgeAsync(
                        postgres, resolved.ServerId, null, "memory_pressure_events", windowStart, now, overRows: true,
                        onFailure: ex => logger?.LogWarning(ex, "The watched range of {Collector} could not be read.", "memory_pressure_events"),
                        cancellationToken: cancellationToken),
                    now);
            }

            /* #11243: the page is capped by rows (limit), not by bytes, so the default 200 rows of a busy week still ran past the 32,768-byte
               response budget with no word of it. The MCP tool keeps the newest events that fit, whole events only, still oldest first (the
               page is the newest limit rows, so it is the oldest that go), and says so (budget_truncated, budget_note) beside the limit_note,
               which keeps describing the row cap until the budget cut the page, then names the events kept and drops "Raise limit". The counts that describe the array are rewritten for the rows kept. Lite's twin does the
               same. The web mirror passes no budget. */
            return responseByteBudget is int byteBudget
                ? McpResponseBudget.CapArrayInReply(
                    reply, "events", "newest events kept, oldest first", "events",
                    kept => McpEventListBudget.CutRemedy(kept, "oldest", rows[rows.Count - kept].SampleTime, rows[^1].SampleTime),
                    "budget_truncated", "budget_note", byteBudget,
                    onKept: (payload, kept) =>
                    {
                        var keptRows = rows.Skip(rows.Count - kept).ToList();
                        var shownEvents = DarlingMemoryGrantReader.CountEvents(keptRows);
                        payload["events_returned"] = shownEvents;
                        /* The row cap's "Raise limit" sentence is wrong once the budget cut the page: a larger limit cannot return more. Every
                           measured size sets the note, so the uncut size gets the row cap's own back. */
                        payload["limit_note"] = page.Truncated && kept < rows.Count ? McpEventListBudget.BudgetCutLimitNote(shownEvents, page.TotalEvents) : rowCapNote;
                        payload["rows_returned"] = kept;
                        payload["oldest_returned_at"] = McpHelpers.FormatEffectiveStart(keptRows[0].SampleTime);
                    },
                    keepNewest: true)
                : reply;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_memory_pressure_events", ex);
        }
    }
}
