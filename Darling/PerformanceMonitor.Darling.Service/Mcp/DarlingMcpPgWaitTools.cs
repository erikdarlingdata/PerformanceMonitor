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
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for PostgreSQL wait statistics, paired with the <c>pg_wait_stats</c> collector.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgWaitTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_wait_stats"), Description("Top PostgreSQL wait events aggregated over a period, Aurora only - the engine_cumulative tier, the finest of three wait instruments (stock targets are served by get_pg_wait_sampling instead, or get_pg_wait_load_trend by wait class). Background-worker and idle waits are excluded, so every row is real work. Values are milliseconds. THE PAGE IS BOUNDED BY limit: wait_events_returned/truncated. SHARES ARE OF THE WINDOW, NOT OF THE PAGE: pct_of_total_wait divides by total_wait_time_ms, not the page sum. Empty can mean no Aurora wait data yet, or a non-Aurora target - check list_servers. <<GUIDE>> Gets the top PostgreSQL wait events aggregated over a time period, for Amazon Aurora PostgreSQL targets - the engine_cumulative tier, the finest of the three PostgreSQL wait instruments (Aurora native > pg_wait_sampling extension > service sampler; stock targets take one of the other two and get_pg_wait_sampling serves them, disclosing which). Waits reveal what the database spends time waiting on: IO events point at storage or cache misses, Lock events at blocking between sessions, LWLock at internal contention, and LSN is Aurora's storage-durability wait. Background-worker and client-idle waits are already excluded by the collector, so every row here is real work. Note this is a separate tool from get_wait_stats, which covers SQL Server: PostgreSQL has a two-level type/event taxonomy, no signal-wait concept, and reports in microseconds, so the two cannot share one result shape. THE PAGE IS BOUNDED BY limit: wait_events_returned is how many events you got, truncated says the window held more, and the rows are the heaviest so the ones past the cap are lighter. SHARES ARE OF THE WINDOW, NOT OF THE PAGE: pct_of_total_wait's denominator is total_wait_time_ms, the WHOLE window's wait time across every event except the generic Extension / Extension wait (where background workers sleep, its share is null), computed in the same statement as the rows - so a three-row page does not sum to 100%, and the gap between returned_wait_time_ms (what the page adds up to) and total_wait_time_ms is the waiting the cap left out; returned_pct_of_total is that ratio stated once. Raising or lowering limit does not change that math - the shares stay of the whole window whatever this is set to.")]
    public static async Task<string> GetPgWaitStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum wait events to return, heaviest total wait first. Default 20. This is what bounds the page - read truncated to know whether the window held more; the shares stay of the whole window.")] int limit = 20,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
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
            var now = windowEnd;
            /* #3541 A7: the caller's limit + 1 as the fetch, the extra row as the observed truncation
               signal - and the window total rides on the same statement, so the shares below have a
               denominator the cap cannot shrink. */
            var page = await DarlingPgWaitReader.GetPgWaitStatsPageAsync(
                postgres, resolved.ServerId, now.AddHours(-hours_back), now, limit + 1, cancellationToken);

            /* An empty result is genuinely ambiguous here in a way it is not for SQL Server: it means
               either no data in the window, or that this server is not a PostgreSQL target at all. Say
               so, rather than letting a caller read "no waits" as "no waiting". */
            if (page.Rows.Count == 0)
            {
                /* Both halves of the old ambiguity are answerable when the store knows the engine (#2532):
                   a SQL Server target gets the dialect answer, a stock PostgreSQL one gets the Aurora-only
                   answer, and both say the gap is permanent instead of inviting a hunt. So the sentence
                   below is reached in exactly two states — an Aurora target with no rows in the window, or
                   a row whose engine_kind is NULL — and it names those rather than repeating the two the
                   capability answer has already ruled out. */
                var emptyStart = now.AddHours(-hours_back);
                return await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_wait_stats", cancellationToken)
                    /* #12963: rows were stored in the window and purged, which is no setup fault. */
                    ?? await DarlingMcpWindowNotice.NotHeldStatusAsync(
                        postgres, "get_pg_wait_stats", resolved, "pg_wait_stats", emptyStart, now, "wait", "no wait can be ranked", logger, cancellationToken)
                    ?? await DarlingServerOfflineNote.AddedAfterRangeAsync(postgres, resolved.ServerId, emptyStart, now, null, cancellationToken)
                    ?? await DarlingServerOfflineNote.UnavailableAsync(
                        postgres, resolved.ServerId, resolved.DisplayName,
                        "No PostgreSQL wait data for this server and window. If the server is offline, nothing "
                        + "is being collected from it. On Aurora, the pg_wait_stats collector may not have "
                        + "completed a cycle yet. Otherwise the store has not yet learned that it is a "
                        + "PostgreSQL server: check list_servers.", cancellationToken);
            }

            /* #4966: where the store's coverage of the window starts. The probe is the web's source for this read (WebDataStartNote), the
               rows are windowed on collection_time over [start, now], the probe's own column. The unavailable answer above
               stays bare. A data answer over 90 minutes or less starts no probe; a failed probe costs the notice, never the rows. */
            var windowStart = now.AddHours(-hours_back);
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_wait_stats", resolved.ServerName, windowStart, now, emptyAnswer: false, logger, cancellationToken);
            return BuildWaitStatsJson(resolved.DisplayName, hours_back, page, limit, notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_wait_stats", ex);
        }
    }

    /// <summary>
    /// The response body, split out so the wire shape can be asserted without a live store.
    /// <para>The denominator is the window's, not the page's (#3541): <paramref name="page"/> carries <c>WindowTotalWaitTimeMs</c> from the same statement
    /// as its rows. The page's own sum travels as <c>returned_wait_time_ms</c> and the ratio as <c>returned_pct_of_total</c>.</para>
    /// <para><paramref name="page"/> holds up to <c>limit + 1</c> rows. The extra one is the truncation signal, cut before the projection.</para>
    /// </summary>
    internal static string BuildWaitStatsJson(
        string serverName,
        int hoursBack,
        DarlingPgWaitReader.PgWaitStatsPage page,
        int limit,
        McpWindowNotice? notice = null)
    {
        var truncated = page.Rows.Count > limit;
        var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows;

        var windowTotalMs = page.WindowTotalWaitTimeMs;
        var returnedMs = rows.Where(r => !r.IsIdleExtensionWait).Sum(r => r.TotalWaitTimeMs);

        var result = rows.Select(r => new
        {
            wait_type = r.WaitType,
            wait_event = r.WaitEvent,
            total_wait_time_ms = Math.Round(r.TotalWaitTimeMs, 1),
            waits = r.TotalWaits,
            avg_wait_time_ms = Math.Round(r.AvgWaitTimeMs, 3),
            /* Share of the WINDOW's total wait time - never of the page's. The absolute figure alone does
               not say whether an event is the story or a rounding error; a share of the page could not say
               it either, because a page always sums to itself. */
            pct_of_total_wait = r.IsIdleExtensionWait ? (double?)null : windowTotalMs > 0 ? Math.Round(r.TotalWaitTimeMs / windowTotalMs * 100, 1) : 0,
        })
        .ToList();

        var json = JsonSerializer.Serialize(new
        {
            server = serverName,
            hours_back = hoursBack,
            effective_start = notice?.EffectiveStart,
            window_truncated = notice?.WindowTruncated,
            truncation_note = notice?.TruncationNote,
            /* #3541 A3 dialect: the page described as a page. No time bounds — the rows are per-event
               aggregates over the whole window, so there is no page reach to report, only a cap. */
            wait_events_returned = result.Count,
            truncated,
            order = "total_wait_time_ms_desc",
            /* #3604: the instrument, stated on this surface too so the three PostgreSQL wait tiers read
               alike. Constant here rather than looked up: pg_wait_stats is Aurora-gated and reads the
               engine's own counters, so nothing else can have fed this table. */
            instrument = PgWaitInstrument.EngineCumulative,
            instrument_note = "Aurora's aurora_stat_system_waits(): every wait's count and measured time, "
                            + "accumulated by the engine since instance start - the finest of the three "
                            + "PostgreSQL wait instruments and the only one that measures time rather than "
                            + "estimating it from samples. Stock PostgreSQL targets are served by "
                            + "get_pg_wait_sampling instead, whose instrument field says whether the "
                            + "pg_wait_sampling extension or the service-side sampler fed them.",
            /* The WINDOW's wait time, across every event that accrued any but the idle Extension wait — the denominator of every
               pct_of_total_wait above. NOT the sum of the rows; that is returned_wait_time_ms. */
            total_wait_time_ms = Math.Round(windowTotalMs, 1),
            returned_wait_time_ms = Math.Round(returnedMs, 1),
            returned_pct_of_total = windowTotalMs > 0 ? Math.Round(returnedMs / windowTotalMs * 100, 1) : 0,
            note = "total_wait_time_ms is the WHOLE window's wait time across every event, computed in the "
                 + "same statement as the rows; each row's pct_of_total_wait divides by it, so the shares on "
                 + "a page do not sum to 100 unless the page is the whole window (truncated = false). "
                 + "returned_wait_time_ms is what the rows returned add up to. The generic Extension / Extension wait, where background workers sleep, is in neither total and its share is null.",
            waits = result,
        }, McpHelpers.JsonOptions);
        return notice is null || notice.Value.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
    }
}
