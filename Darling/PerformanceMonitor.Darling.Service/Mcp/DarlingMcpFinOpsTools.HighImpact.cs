/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpFinOpsTools
{
    internal const string HighImpactView = "high_impact";

    internal const string HighImpactViewLine =
        "high_impact: top query hashes on six measures, scored and banded.";

    internal const string HighImpactViewGuide =
        "high_impact reads the query-stats window for the server, keeps the top limit query hashes on each of the six measures (CPU, duration, reads, writes, memory and executions), and ranks the union by impact_score 0-100 (the mean percent-rank across the six measures). impact_band is high at 80 and above, medium at 60 and above, else low. peak_memory_mb is the max_grant_kb reading of the hash's newest plan in the window (that plan's largest memory grant since it was cached, not a total and not necessarily a grant inside the window). On a store with the hourly query rollup the totals come from it, so the window can reach past the raw rows. There the memory measure ranks the hashes that ran in the newest 24 hours of the window. peak_memory_mb is null, which is not a grant of zero, when no grant was read: the sample it is read from carries none, or on such a store the hash last ran before the raw rows begin. When the rollup lacks an hour inside the raw rows, the whole window is read from the raw rows instead. Otherwise hours older than the raw rows are read from the rollup as it holds them. Past the raw rows the rollup supplies whole hours, so effective_start is the first served hour and window_edges_note, served_start, start_dropped_from, materialized_to and end_hour_counted_whole name the edges: the partial first hour is not in the figures, and the raw rows take over from materialized_to. The *_share_pct fields are each row's share of the kept set's total, rounded to 0.1. The figures are summed across every database that ran the hash: database_name is the one with the most CPU for it in the window and database_count is how many databases are in the total. sample_query_text is the first 200 characters of the hash's busiest statement; the full text and the plan are not returned, has_plan only says whether a plan was captured. Both come from the hash's busiest sample in the newest 24 hours of the window. A hash with no sample there takes its newest sample in the window, and reads an empty text and has_plan false when that sample is older than the raw rows. No cost fields.";

    private static async Task<string> ReadHighImpactAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, int hoursBack, int limit, CancellationToken ct, ILogger? logger = null)
    {
        var (rows, route) = await DarlingFinOpsHighImpactReader.ReadRoutedAsync(
            postgres, resolved.ServerId, hoursBack, McpCommandDeadlines.ReadSeconds, ct, limit);
        /* #7010: the window-floor notice of query_stats, the table the ranking reads. The unmet-engine answer says its own cause and stays
           bare; a failed probe costs the notice, never the rows. #10095: on the hourly route the ranking also reads the hourly rollup, which
           reaches further back than raw, so the notice names the earlier of the two starts. */
        var now = DateTime.UtcNow;
        var start = now.AddHours(-hoursBack);
        var sources = new System.Collections.Generic.List<DataWindowFloor.Source> { DataWindowFloor.Source.ForCollectorTable("query_stats") };
        if (route is not null && DataWindowFloor.Source.TryForRollup(TimescaleSupport.QueryStatsIoHourlyView, out var rollup))
        {
            sources.Add(rollup);
        }

        Task<McpWindowNotice> NoticeAsync(bool emptyAnswer) => DarlingMcpWindowNotice.ReadAsync(
            () => DarlingMcpWindowNotice.Probe(postgres, sources, resolved.ServerName, start, now, ct),
            start, now, "query_stats", emptyAnswer: emptyAnswer, logger: logger, cancellationToken: ct);

        if (rows.Count == 0)
        {
            var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", ct);
            if (unmet is not null) return unmet;

            var noRows = await NoticeAsync(emptyAnswer: true);
            return await DarlingMcpWindowNotice.FinishEmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.Status("empty",
                $"No query statistics were collected for this server {McpHelpers.InTheLast($"{hoursBack} hours")}, so there is nothing to rank.", noRows.AsHints()), noRows, ct, start);
        }

        var notice = await NoticeAsync(emptyAnswer: false);
        /* #7725: a row in a database the server no longer lists is marked database_dropped, so the page can say so. */
        var dropped = await CurrentDatabaseScope.ReadDroppedAsync(postgres, resolved.ServerId, windowStartUtc: start, logger: logger, cancellationToken: ct);
        var payload = JsonSerializer.SerializeToNode(new
        {
            server = resolved.DisplayName,
            view = HighImpactView,
            hours_back = hoursBack,
            effective_start = notice.EffectiveStart,
            window_truncated = notice.WindowTruncated,
            truncation_note = notice.TruncationNote,
            limit_note = HighImpactLimitNote(limit, rows.Count, hourly: route is not null),
            rows = rows.Select(HighImpactRow).ToList(),
        }, McpHelpers.JsonOptions)!.AsObject();
        DroppedDatabaseRows.MarkByName(payload, dropped, "rows");
        if (route is not null)
        {
            /* #12399: past raw retention the hourly route's first whole hour starts the figures, so the edges are named and effective_start
               is the first served hour. Inside raw retention the raw rows answer the edges and nothing is added. */
            var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, ct);
            var tier = RetentionTierRouter.Resolve(
                now, start, rollups.QueryGrainHourly, rollups.QueryGrainDaily,
                coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView));
            if (tier != RetentionTier.Raw)
            {
                foreach (var (key, value) in HighImpactEdges(start, route))
                {
                    if (value is not null)
                    {
                        payload[key] = JsonSerializer.SerializeToNode(value, McpHelpers.JsonOptions);
                    }
                }

                var served = McpHelpers.FormatEffectiveStart(route.HourlyStartUtc);
                if (!notice.IsUnavailable && (notice.EffectiveStart is null || string.CompareOrdinal(served, notice.EffectiveStart) > 0))
                {
                    payload["effective_start"] = served;
                }
            }
        }

        return DarlingMcpWindowNotice.Finish(payload.ToJsonString(McpHelpers.JsonOptions), notice);
    }

    /// <summary>
    /// #12399: the edges of a high-impact read whose first part is the hourly rollup. The rollup is read for the whole hours in
    /// <c>[HourlyStartUtc, HourlyEndUtc)</c> and the raw rows answer from <c>HourlyEndUtc</c> on, so the end of the window is exact and only the
    /// start moves: <c>served_start</c> is the first rollup hour (its partial first hour is not in the figures when raw no longer holds it),
    /// <c>start_dropped_from</c> is the requested start when it moved, and <c>materialized_to</c> is the last built hour, where the raw rows take over.
    /// </summary>
    internal static System.Collections.Generic.Dictionary<string, object?> HighImpactEdges(DateTime requestedStart, FinOpsIoHourlyRoute.Route route)
    {
        var note = HourlyWindowEdges.StartNote(requestedStart, route.HourlyStartUtc);
        var built = McpHelpers.FormatEffectiveStart(route.HourlyEndUtc);
        return new System.Collections.Generic.Dictionary<string, object?>
        {
            ["window_edges_note"] = (note is null ? "" : note + "; ") + $"hourly rollup hours are read from {McpHelpers.FormatEffectiveStart(route.HourlyStartUtc)} to {built}, and the raw rows are read from {built} on",
            ["served_start"] = McpHelpers.FormatEffectiveStart(route.HourlyStartUtc),
            ["start_dropped_from"] = route.HourlyStartUtc > requestedStart ? McpHelpers.FormatEffectiveStart(requestedStart) : null,
            ["materialized_to"] = built,
            ["end_hour_counted_whole"] = false,
        };
    }

    /// <summary>#11473: says what <c>limit</c> counts and which table answered. The limit caps each of the six measures, the rows are
    /// the union of those lists with a hash that leads more than one measure merged into one row, so a limit of 1 returns up to six
    /// rows and fewer when hashes repeat. Without the sentence a reader takes the extra rows for a limit that was ignored.</summary>
    internal static string HighImpactLimitNote(int limit, int rowCount, bool hourly) =>
        $"limit {limit} applies to each of the six measures (CPU, duration, reads, writes, memory, executions), and the rows are the union of those six lists with a hash that leads more than one measure merged into one row, so the reply holds at most {limit * 6} rows (here {rowCount}). " +
        (hourly ? "Read from the hourly query rollup." : "Read from the raw query-stats rows.");

    /// <summary>One high-impact row in the wire shape: snake_case keys, the band decided here, no query text beyond
    /// the short sample and no plan XML.</summary>
    internal static object HighImpactRow(HighImpactQuery r) => new
    {
        query_hash = r.QueryHash,
        database_name = r.DatabaseName,
        /* #7695: how many databases the figures are summed across; database_name is the one with the most CPU. */
        database_count = r.DatabaseCount,
        total_executions = r.TotalExecutions,
        total_cpu_ms = FinOpsWireFigures.Ms(r.TotalCpuMs),
        total_duration_ms = FinOpsWireFigures.Ms(r.TotalDurationMs),
        total_reads = r.TotalReads,
        total_writes = r.TotalWrites,
        peak_memory_mb = FinOpsWireFigures.Mb(r.PeakMemoryMb),
        cpu_share_pct = FinOpsWireFigures.Pct(r.CpuShare),
        duration_share_pct = FinOpsWireFigures.Pct(r.DurationShare),
        reads_share_pct = FinOpsWireFigures.Pct(r.ReadsShare),
        writes_share_pct = FinOpsWireFigures.Pct(r.WritesShare),
        memory_share_pct = FinOpsWireFigures.Pct(r.MemoryShare),
        executions_share_pct = FinOpsWireFigures.Pct(r.ExecutionsShare),
        impact_score = r.ImpactScore,
        impact_band = HighImpactScorer.HighImpactBand(r.ImpactScore),
        /* #5320: judged on the whole statement, then cut to the 200 characters the SQL sample carries. */
        sample_query_text = McpHelpers.StatementPreview(r.FullQueryText, 200),
        has_plan = !string.IsNullOrEmpty(r.QueryPlanXml),
    };
}
