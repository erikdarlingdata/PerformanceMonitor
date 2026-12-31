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
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for per-query OS resource usage, from the <c>pg_stat_kcache</c>-backed <c>pg_kernel_stats</c> collector.
/// <para>It is the CPU inside the ELAPSED time <c>get_pg_top_queries</c> reports, split user and system. Elapsed time alone cannot separate a CPU-bound
/// statement from a waiting one, so it pairs with <c>get_pg_wait_sampling</c> as well.</para>
/// <para>The byte counters are bytes that reached the DEVICE, so zero means the page cache served the read, not that nothing was read.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgKernelStatsTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_kernel_stats"), Description("pg_stat_kcache: per-query-shape OS CPU (user/system, ms) and device I/O. Pairs with get_pg_top_queries (ELAPSED = CPU + waiting) to split a slow statement into CPU-bound vs waiting. Bytes are DEVICE reads/writes: zero means cache-served, not unread. queryid joins get_pg_top_queries, get_pg_wait_sampling; Ranked by total CPU. PAGE BOUNDED BY limit: queries_returned/truncated. SHARES ARE OF THE WINDOW: pct_of_total_cpu divides by total_cpu_ms, not the page sum. status empty usually means just one collection so far - values are per-interval deltas needing a second to difference. <<GUIDE>> Gets per-query-shape OPERATING SYSTEM resource usage from the pg_stat_kcache extension: CPU split into user and system time, bytes that reached the storage device, and major page faults. Use this together with get_pg_top_queries, which reports ELAPSED time: elapsed is CPU plus waiting, so comparing the two tells you whether a slow statement is burning CPU or waiting on something, which is the first split any tuning question needs. The byte counters are DEVICE reads and writes, so a zero means the operating system page cache served the request rather than that no data was read - do not read them as logical I/O. queryid joins get_pg_top_queries and get_pg_wait_sampling. query_text is the statement behind each queryid (a 400-character preview, query_text_truncated says it was cut, full_text: true returns it whole), null until the hourly capture reaches that queryid. Rows are ranked by total CPU. THE PAGE IS BOUNDED BY limit: queries_returned is how many shapes you got, truncated says the window held more, and the rows are the heaviest so the ones past the cap burned less. SHARES ARE OF THE WINDOW, NOT OF THE PAGE: pct_of_total_cpu's denominator is total_cpu_ms, the WHOLE window's user + system CPU across every (database, query) series, computed in the same statement as the rows - so a three-row page does not sum to 100%, and the gap between returned_cpu_ms (what the page adds up to) and total_cpu_ms is the CPU the cap left out; returned_pct_of_total is that ratio stated once. Maximum query shapes to return, most CPU first. Default 20. This is what bounds the page - read truncated to know whether the window held more; the shares stay of the whole window whatever this is set to.")]
    public static async Task<string> GetPgKernelStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum query shapes to return, most CPU first. Default 20. This is what bounds the page - read truncated to know whether the window held more; the shares stay of the whole window.")] int limit = 20,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Return each row's full query_text instead of a 400-character preview. Default false.")] bool full_text = false,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            /* #3541 A7: the caller's limit + 1 as the fetch, the extra row as the observed truncation
               signal - and the window's CPU rides on the same statement, so the shares below have a
               denominator the cap cannot shrink. */
            var page = await DarlingPgKernelStatsReader.GetPgKernelStatsPageAsync(
                postgres, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, limit + 1, cancellationToken);

            if (page.Rows.Count == 0)
            {
                /* pg_stat_kcache needs shared_preload_libraries and a restart, so "not installed" is the
                   likely answer and the precondition vocabulary names the fix. Ordered after the
                   capability check so a wrong-engine target is never told to install an extension. */
                var bare = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_kernel_stats", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_kernel_stats", (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken);
                if (bare is not null)
                {
                    return bare;
                }

                /* #4966: where the store's coverage of the window starts, probed on the web's own source for this read (WebDataStartNote).
                   Rows are windowed on collection_time over [start, now], the probe's column. A data answer over 90 minutes or less starts
                   no probe; a failed probe costs the notice, never the rows. */
                var emptyStart = windowEnd.AddHours(-hours_back);
                var emptyNotice = await DarlingMcpWindowNotice.ReadForToolAsync(
                    postgres, "get_pg_kernel_stats", resolved.ServerName, emptyStart, windowEnd, emptyAnswer: true, logger, cancellationToken);

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, McpHelpers.Status(
                        "empty",
                        $"No per-query OS resource usage for {resolved.DisplayName} "
                        + $"{McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. These are per-interval deltas, so a single collection "
                        + "has nothing to difference against and the window fills on the second one.",
                        emptyNotice.AsHints()), cancellationToken, emptyStart);
            }

            /* #4966: where the store's coverage of the window starts, probed on the web's own source for this read (WebDataStartNote).
               Rows are windowed on collection_time over [start, now], the probe's column. A data answer over 90 minutes or less starts
               no probe; a failed probe costs the notice, never the rows. */
            var windowStart = windowEnd.AddHours(-hours_back);
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_kernel_stats", resolved.ServerName, windowStart, windowEnd, emptyAnswer: false, logger, cancellationToken);
            return BuildKernelStatsJson(resolved.DisplayName, hours_back, page, limit, notice, full_text);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_kernel_stats", ex);
        }
    }

    /// <summary>
    /// The response body, split out so the wire shape can be asserted without a live store.
    /// <para>The denominator is the window's, not the page's (#3541): <paramref name="page"/> carries <c>WindowTotalCpuMs</c> from the same statement as
    /// its rows. The page's own sum travels as <c>returned_cpu_ms</c> and the ratio as <c>returned_pct_of_total</c>.</para>
    /// </summary>
    internal static string BuildKernelStatsJson(
        string serverName,
        int hoursBack,
        DarlingPgKernelStatsReader.PgKernelStatsPage page,
        int limit,
        McpWindowNotice? notice = null,
        bool fullText = false)
    {
        var truncated = page.Rows.Count > limit;
        var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows;

        var windowTotalCpuMs = page.WindowTotalCpuMs;
        /* #14334: null when rows came back and none has a figure. Sum() alone gives 0 for that. */
        var returnedCpuMs = rows.Count > 0 && rows.All(r => r.TotalCpuMs is null) ? null : rows.Sum(r => r.TotalCpuMs);
        var resetInWindow = rows.Any(r => r.CounterReset && !r.CountersOlderThanWindow);

        var queries = rows.Select(r => new
        {
            /* String, like every other queryid on this surface — a signed 64-bit value would round in
               a double-decoding JSON parser and produce an id that joins to nothing. */
            queryid = r.QueryId.ToString(CultureInfo.InvariantCulture),
            /* #7428: the statement behind the id, a preview unless full_text, null until the hourly capture reaches
               that id (the same rules as get_pg_top_queries). Beside the id so a reader never has to look it up. */
            query_text = fullText ? r.QueryText : McpHelpers.TruncateStatement(r.QueryText, DarlingMcpPgStatementTools.QueryTextPreviewLength),
            query_text_truncated = !fullText && r.QueryText != null && r.QueryText.Length > DarlingMcpPgStatementTools.QueryTextPreviewLength,
            database_name = r.DatabaseName,
            cpu_ms = Round1(r.TotalCpuMs),
            /* Kept split rather than only summed: system time dominated by kernel work is a different
               finding from user time dominated by the planner or by expression evaluation. */
            user_cpu_ms = Round1(r.ExecUserTimeMs),
            system_cpu_ms = Round1(r.ExecSystemTimeMs),
            /* Of the WINDOW's CPU, never of the page's — see the remarks. */
            pct_of_total_cpu = ShareOfTotal(r.TotalCpuMs, windowTotalCpuMs),
            device_read_bytes = r.ExecReadBytes,
            device_write_bytes = r.ExecWriteBytes,
            /* Bytes AND megabytes, the convention get_pg_index_usage already follows: an agent wants
               the exact figure, a grid wants something readable, and deriving one from the other at
               the display layer is where rounding disagreements start. */
            device_read_mb = Round1(r.ExecReadBytes / 1024.0 / 1024.0),
            device_write_mb = Round1(r.ExecWriteBytes / 1024.0 / 1024.0),
            /* A major fault is a page read from disk to satisfy a memory access — the signal that the
               host is short of memory, which no PostgreSQL-side counter reports at all. */
            major_faults = r.MajorFaults,
            counter_reset = r.CounterReset,
            /* #14334: true means every figure above is null, for the reason in series_without_figures_note. */
            counters_older_than_window = r.CountersOlderThanWindow,
        })
        .ToList();

        var json = JsonSerializer.Serialize(new
        {
            server = serverName,
            hours_back = hoursBack,
            effective_start = notice?.EffectiveStart,
            window_truncated = notice?.WindowTruncated,
            truncation_note = notice?.TruncationNote,
            /* #3541 A3 dialect: the page described as a page. No time bounds — each row is one series
               differenced across the whole window, so there is no page reach to report, only a cap. */
            queries_returned = queries.Count,
            truncated,
            order = "cpu_ms_desc",
            /* The WINDOW's CPU, across every series — the denominator of every pct_of_total_cpu above.
               NOT the sum of the rows; that is returned_cpu_ms. */
            total_cpu_ms = Round1(windowTotalCpuMs),
            returned_cpu_ms = Round1(returnedCpuMs),
            returned_pct_of_total = ShareOfTotal(returnedCpuMs, windowTotalCpuMs),
            series_without_figures = page.SeriesWithoutFigures,
            series_without_figures_note = DarlingPgKernelStatsReader.WithoutFiguresNote(page.SeriesWithoutFigures, "statement"),
            note = "CPU is measured by the OPERATING SYSTEM, not by PostgreSQL. device_read_bytes and "
                 + "device_write_bytes count bytes that reached the device, so zero means the page "
                 + "cache served it rather than that nothing was read. total_cpu_ms is the WHOLE window's "
                 + "user + system CPU across every series, computed in the same statement as the rows; "
                 + "each row's pct_of_total_cpu divides by it, so the shares on a page do not sum to 100 "
                 + "unless the page is the whole window (truncated = false). returned_cpu_ms is what the "
                 + "rows returned add up to."
                 + (resetInWindow
                     ? " At least one series was RESET inside this window, so its figures cover only "
                       + "the time since the reset."
                     : string.Empty),
            queries,
        }, McpHelpers.JsonOptions);
        return notice is null || notice.Value.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
    }

    /// <summary>A percentage of the window's CPU: null when either side is unknown, 0 when the window burned none.</summary>
    private static double? ShareOfTotal(double? cpuMs, double? totalMs) =>
        cpuMs is null || totalMs is null ? null : totalMs > 0 ? Round1(cpuMs / totalMs * 100) : 0;

    private static double? Round1(double? value) => value is { } v ? Math.Round(v, 1) : null;
}
