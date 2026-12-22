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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// <c>get_latch_stats</c> and <c>get_spinlock_stats</c>, stored reads windowed on <c>hours_back</c> through
/// <see cref="DarlingLatchSpinlockReader"/>. They mirror the Dashboard's <c>McpLatchSpinlockTools</c> field-for-field. Lite
/// shares the names but serves the newest snapshot, where Darling aggregates the window.
/// <para>
/// The Dashboard's per-class <c>severity</c>, <c>description</c> and <c>recommendation</c> are view-side CASE derivations,
/// reproduced in <see cref="DarlingLatchSpinlockReader"/>. The per-second rate comes from the latest interval's stored
/// <c>sample_interval_seconds</c> (V127, #3595), and is null when that interval was unknowable.
/// </para>
/// <para>
/// A restart or first-sample collection stores <c>sample_interval_seconds = 0</c> beside deltas of 0 that were never measured
/// (#3540). Both SKUs publish that row with the per-second rates and <c>interval_seconds</c> null (a bare null rate cannot
/// say unknowable from quiet), the latest delta null rather than 0 (#3642), and <c>severity</c> null (#3653).
/// <c>McpPageContractTests.TheSameToolName_SpellsTheUnknowableRowTheSameWay_OnBothSkus</c> holds the keys.
/// </para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpLatchSpinlockTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_latch_stats"), Description("Latch contention by class. Darling sums waits over the whole hours_back window and returns the top classes by that total. Lite: LATEST IS A TIME, only the newest snapshot within hours_back, paged to limit, heaviest last-interval wait first. interval_seconds, both per-second rates and (on Darling) severity come from the LATEST interval only; on a restart or first sample (interval unknowable, stored 0) they are null, never 0 or LOW. Zero rows: not_collected on a non-SQL Server target, else unavailable, never empty. <<GUIDE>> Gets top latch contention by class. Shows latch waits, wait time, and per-second rates. ACCESS_METHODS_DATASET_PARENT synchronizes child dataset access to the parent dataset during parallel operations, and FGCB_ADD_REMOVE synchronizes filegroup add, drop, grow and shrink file operations. Every page latch reports under the one BUFFER class, where contention can mean hot pages or slow I/O. TWO CLOCKS PER ROW, NAMED: total_delta_* SUM every collection in the window; severity, waits_per_second and wait_ms_per_second are banded/derived from the LATEST interval only - interval_seconds is the seconds that interval accrued over, and the severity_banded_from block names it in full (its delta wait, the same seconds, and the collection it ended at, which is also latest_collection_time). A LOW severity beside a large window total is a class that was hot earlier in the window and is quiet now, not a contradiction. When the latest interval was unknowable (a restart or first sample, stored as 0), interval_seconds, both per-second rates, severity and severity_banded_from.delta_wait_time_ms are all null - unknowable, never a quiet 0.00 or a LOW banded from a zero nobody measured; the window totals beside them still stand.")]
    public static async Task<string> GetLatchStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of data to analyze. Default 24.")] int hours_back = 24,
        [Description("Number of top latch classes to return. Default 10.")] int top = 10,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(top, "top");
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var windowStart = now.AddHours(-hours_back);
            /* The caller's top + 1 as the fetch, the extra row as the observed truncation signal: the classes are ranked, so the extra row
               is the next one and the first top are the same rows in the same order. */
            var fetched = await DarlingLatchSpinlockReader.GetLatchStatsTopNAsync(
                postgres, resolved.ServerId, windowStart, now, top + 1, cancellationToken);
            var truncated = fetched.Count > top;
            var rows = truncated ? fetched.Take(top).ToList() : fetched;
            if (rows.Count == 0)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "latch_stats", cancellationToken)
                    /* #10212: the collector's newest run recorded a named precondition: say what to fix, before the window notice. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "latch_stats", cancellationToken)
                    /* #7010: an answer with no rows over a window the store may not reach back to is not a true negative, so the window
                       keys ride on it under hints, as get_waiting_tasks writes them. A failed probe leaves the hints off. */
                    ?? McpHelpers.Status("unavailable", "No latch statistics available in the requested time range.",
                        (await DarlingMcpWindowNotice.ReadAsync(
                            () => DarlingMcpWindowNotice.Probe(postgres, "latch_stats", resolved.ServerName, windowStart, now, cancellationToken),
                            windowStart, now, "latch_stats", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken)).AsHints());

            var latches = rows.Select(r => new
            {
                latch_class = r.LatchClass,
                total_delta_wait_time_ms = r.TotalDeltaWaitTimeMs,
                total_delta_waiting_requests = r.TotalDeltaWaitingRequests,
                avg_wait_ms_per_request = r.TotalDeltaWaitingRequests > 0
                    ? Math.Round((double)r.TotalDeltaWaitTimeMs / r.TotalDeltaWaitingRequests, 2)
                    : (double?)null,
                /* null when the latest interval was unknowable (#3540) — a restart, not a quiet latch. */
                waits_per_second = r.WaitsPerSecond is double waits ? Math.Round(waits, 2) : (double?)null,
                wait_ms_per_second = r.WaitMsPerSecond is double waitMs ? Math.Round(waitMs, 2) : (double?)null,
                /* #3653 A16: the seconds the two rates divide by, beside them — the one why-key for a null rate
                   on both tools and both SKUs. Also restated inside severity_banded_from below, the way that
                   block restates captured_at beside latest_collection_time: the block is the band's
                   provenance in one place, this is the rates' denominator in its place. */
                interval_seconds = r.LatestIntervalSeconds is double intervalSeconds ? Math.Round(intervalSeconds, 0) : (double?)null,
                /* #3653 A16: no band from an unknowable interval. The reader stores the marker's delta as 0 and
                   LatchSeverity(0) reads LOW — a quiet latch, asserted from a number nobody measured. Null
                   here is what the shared row already says on Lite and on both viewers' grids (#3702). */
                severity = r.LatestIntervalSeconds is null
                    ? null
                    : DarlingLatchSpinlockReader.LatchSeverity(r.LatestDeltaWaitTimeMs),
                /* #3541 A10: the band above is a function of ONE interval's delta, published beside window
                   totals it is not a function of. Naming the interval — its delta, its length, its end — is
                   what lets a reader tell "LOW now, 40 s of waits over the day" from "LOW all day". The delta
                   is null on the unknowable row for the same reason the band is (#3642: the stored 0 was the
                   calculator's marker, not a measurement). */
                severity_banded_from = new
                {
                    delta_wait_time_ms = r.LatestIntervalSeconds is null ? (long?)null : r.LatestDeltaWaitTimeMs,
                    interval_seconds = r.LatestIntervalSeconds is double seconds ? Math.Round(seconds, 0) : (double?)null,
                    captured_at = McpHelpers.FormatUtcInstant(r.LatestCollectionTime)
                },
                description = DarlingLatchSpinlockReader.LatchDescription(r.LatchClass),
                recommendation = DarlingLatchSpinlockReader.LatchRecommendation(r.LatchClass),
                latest_collection_time = McpHelpers.FormatUtcInstant(r.LatestCollectionTime)
            });


            /* #4966: the window-floor notice. The read windows on collection_time over the raw latch_stats (through its view, no rollup tier),
               the column the probe reads. A rank cap hides no time range, so the coverage rule applies on a capped page too and
               the two flags are independent. A data answer carries the keys at the top level; a no-rows answer (#7010) carries them under hints, and a never-collected one stays bare. A window of 90
               minutes or less that answered rows starts no probe. */
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "latch_stats", resolved.ServerName, windowStart, now, cancellationToken),
                windowStart, now, "latch_stats", logger: logger, cancellationToken: cancellationToken);

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                latch_count = rows.Count,
                truncated,
                latches
            }, McpHelpers.JsonOptions);
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_latch_stats", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_spinlock_stats"), Description("Gets spinlock contention: collisions, spins, backoffs, per-second rates. High contention is CPU-bound, not in wait stats. Darling sums every collection in hours_back, top N by total collisions. Lite: LATEST IS A TIME, only the newest snapshot within hours_back, cumulative counters plus last-interval deltas, bounded by limit (truncated flags more). interval_seconds and the rates reflect the latest interval, never a window total; null - never 0 - when unknowable (restart/first sample); totals/counters still stand. No rows: unavailable (or not_collected first). <<GUIDE>> Gets top spinlock contention. Shows collisions, spins, backoffs, and per-second rates. High spinlock contention is CPU-bound internal contention that does not appear in wait stats. total_delta_* SUM every collection in the window; collisions_per_second and spins_per_second are derived from the LATEST interval only, and interval_seconds is the seconds that interval accrued over. When the latest interval was unknowable (a restart or first sample, stored as 0), interval_seconds and both per-second rates are null - unknowable, never a quiet 0.00; the window totals beside them still stand.")]
    public static async Task<string> GetSpinlockStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of data to analyze. Default 24.")] int hours_back = 24,
        [Description("Number of top spinlocks to return. Default 10.")] int top = 10,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(top, "top");
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var windowStart = now.AddHours(-hours_back);
            /* The caller's top + 1 as the fetch, the extra row as the observed truncation signal: the spinlocks are ranked, so the extra row
               is the next one and the first top are the same rows in the same order. */
            var fetched = await DarlingLatchSpinlockReader.GetSpinlockStatsTopNAsync(
                postgres, resolved.ServerId, windowStart, now, top + 1, cancellationToken);
            var truncated = fetched.Count > top;
            var rows = truncated ? fetched.Take(top).ToList() : fetched;
            if (rows.Count == 0)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "spinlock_stats", cancellationToken)
                    /* #10204: the collector's newest run recorded a named skip: that is the answer. Lite's twin. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "spinlock_stats", cancellationToken)
                    /* #7010: an answer with no rows over a window the store may not reach back to is not a true negative, so the window
                       keys ride on it under hints, as get_waiting_tasks writes them. A failed probe leaves the hints off. */
                    ?? McpHelpers.Status("unavailable", "No spinlock statistics available in the requested time range.",
                        (await DarlingMcpWindowNotice.ReadAsync(
                            () => DarlingMcpWindowNotice.Probe(postgres, "spinlock_stats", resolved.ServerName, windowStart, now, cancellationToken),
                            windowStart, now, "spinlock_stats", emptyAnswer: true, logger: logger, cancellationToken: cancellationToken)).AsHints());

            var spinlocks = rows.Select(r => new
            {
                spinlock_name = r.SpinlockName,
                total_delta_collisions = r.TotalDeltaCollisions,
                total_delta_spins = r.TotalDeltaSpins,
                total_delta_backoffs = r.TotalDeltaBackoffs,
                spins_per_collision = r.TotalDeltaCollisions > 0
                    ? Math.Round((double)r.TotalDeltaSpins / r.TotalDeltaCollisions, 1)
                    : (double?)null,
                /* null when the latest interval was unknowable (#3540) — a restart, not a quiet spinlock. */
                collisions_per_second = r.CollisionsPerSecond is double collisions ? Math.Round(collisions, 2) : (double?)null,
                spins_per_second = r.SpinsPerSecond is double spins ? Math.Round(spins, 2) : (double?)null,
                /* #3653 A16: the seconds those rates divide by, beside them — null when unknowable, the same
                   why-key the latch row and both of Lite's twins carry. */
                interval_seconds = r.LatestIntervalSeconds is double intervalSeconds ? Math.Round(intervalSeconds, 0) : (double?)null,
                description = DarlingLatchSpinlockReader.SpinlockDescription(r.SpinlockName),
                latest_collection_time = McpHelpers.FormatUtcInstant(r.LatestCollectionTime)
            });


            /* #4966: the window-floor notice. The read windows on collection_time over the raw spinlock_stats (through its view, no rollup tier),
               the column the probe reads. A rank cap hides no time range, so the coverage rule applies on a capped page too and
               the two flags are independent. A data answer carries the keys at the top level; a no-rows answer (#7010) carries them under hints, and a never-collected one stays bare. A window of 90
               minutes or less that answered rows starts no probe. */
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, "spinlock_stats", resolved.ServerName, windowStart, now, cancellationToken),
                windowStart, now, "spinlock_stats", logger: logger, cancellationToken: cancellationToken);

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                spinlock_count = rows.Count,
                truncated,
                spinlocks
            }, McpHelpers.JsonOptions);
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_spinlock_stats", ex);
        }
    }
}
