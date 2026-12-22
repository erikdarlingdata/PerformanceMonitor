/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The service-side routing of <c>get_resource_use_by_tag</c>'s plan-cache and procedures sections (#5983): which tier answers and how far
/// it reached. It rides the service's rollup availability cache, so it stays out of <c>PerformanceMonitor.Darling.Storage</c>, where the
/// shared reader lives (#5988).
/// </summary>
internal static class DarlingQueryTagRollupRouting
{
    /// <summary>
    /// How one stats section is served. <paramref name="Hourly"/>: the io rollup serves it, cut at <paramref name="Ceiling"/>.
    /// <paramref name="Disclosure"/> is merged into the section: the hourly edge fields (#6831) or, on the raw branch, <c>effective_start</c>,
    /// <c>window_truncated</c> and <c>truncation_note</c>.
    /// </summary>
    internal sealed record StatsRoute(bool Hourly, DateTime? Ceiling, Dictionary<string, object?> Disclosure);

    /// <summary>
    /// The hourly branch's disclosure (#5983, #6831), shared by every read that serves a window from an hourly rollup (#12399:
    /// <c>get_finops</c> database_resources too).
    /// </summary>
    internal static Dictionary<string, object?> HourlyDisclosure(DateTime windowStart, DateTime windowEnd, DateTime? ceiling)
    {
        var (_, servedEnd) = HourlyWindowEdges.ServedSpan(windowStart, null, windowEnd, ceiling);
        var edges = HourlyWindowEdges.Note(windowStart, null, windowEnd, ceiling);
        var fields = HourlyWindowEdges.Describe(windowStart, null, windowEnd, ceiling);
        return new Dictionary<string, object?>
        {
            ["tier"] = "hourly",
            ["window_end"] = servedEnd is DateTime end ? McpHelpers.FormatEffectiveStart(end) : null,
            ["window_edges_note"] = string.IsNullOrEmpty(edges) ? null : edges,
            /* #6831: the same edges as fields, so the page says them in its own clock and words instead of reading the note. */
            ["served_start"] = McpHelpers.FormatEffectiveStart(fields.ServedStart),
            ["start_dropped_from"] = fields.StartDroppedFrom is DateTime dropped ? McpHelpers.FormatEffectiveStart(dropped) : null,
            ["materialized_to"] = fields.MaterializedTo is DateTime built ? McpHelpers.FormatEffectiveStart(built) : null,
            ["end_hour_counted_whole"] = fields.EndCountedWhole,
        };
    }

    /// <summary>
    /// Routes the plan-cache and procedures sections independently (#5983). The hourly rollup serves a section only when the retention tier
    /// left raw and the io route reaches the window's start. The tier is judged against the wall clock, the window's end is the anchor.
    /// <para>#6794: a read for more than one server also takes the io rollup inside raw retention when it serves most of the window
    /// (<see cref="QueryTagFleetRoute.ReadsHourlyInsideRaw"/>, shared with the Viewer), because raw there is every server's rows
    /// for the whole window. A short window and a one-server read keep raw.</para>
    /// </summary>
    internal static Task<(StatsRoute Plan, StatsRoute Procedures)> ChooseStatsRoutesAsync(
        NpgsqlDataSource postgres, int[] serverIds, DateTime windowStart, DateTime windowEnd, CancellationToken cancellationToken)
        => ChooseStatsRoutesAsync(postgres, serverIds, windowStart, windowEnd, null, cancellationToken);

    /// <summary>
    /// #11841: <paramref name="scope"/> is <see cref="TimescaleSupport.QueryTagFloorViews"/> for a caller that reads only these routes'
    /// coverage, so a cold store waits on those floors and not on every rollup's. Null reads the all-views answer, for a caller that reads
    /// more coverage after the routing (<c>get_who_drove_it</c>).
    /// </summary>
    internal static async Task<(StatsRoute Plan, StatsRoute Procedures)> ChooseStatsRoutesAsync(
        NpgsqlDataSource postgres, int[] serverIds, DateTime windowStart, DateTime windowEnd, IReadOnlyCollection<string>? scope, CancellationToken cancellationToken)
    {
        var (rollups, coverage) = scope is null
            ? await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken)
            : await ComposeStoreAvailability.GetRollupsAsync(postgres, scope, cancellationToken);
        var now = DateTime.UtcNow;

        async Task<StatsRoute> RouteAsync(
            HourlyRoute route, RetentionTier tier, string ioView, string rawSource, RawWindowFloor.Table floorTable)
        {
            var ceiling = coverage.HourlyEndCeiling(ioView, windowStart);
            var hourly = route == HourlyRoute.Io
                && (tier != RetentionTier.Raw || QueryTagFleetRoute.ReadsHourlyInsideRaw(
                    serverIds.Length, windowStart, windowEnd, ceiling, coverage.FloorOf(ioView)));
            if (hourly)
            {
                return new StatsRoute(true, ceiling, HourlyDisclosure(windowStart, windowEnd, ceiling));
            }

            /* The raw tier: the reach is what raw holds per server (the probe get_top_queries_by_cpu runs), and the section carries the
               latest floor among the servers in scope, because from there every server has coverage. */
            DateTime? latest = null;
            var truncated = false;
            foreach (var serverId in serverIds)
            {
                DateTime? floor;
                try
                {
                    floor = await RawWindowFloor.GetAsync(
                        postgres, floorTable, serverId, windowStart, windowEnd, McpCommandDeadlines.ReadSeconds, cancellationToken);
                }
                catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
                {
                    /* The raw table is not in this store yet: no floor to report, and the section read says "unavailable" (#5983). */
                    floor = null;
                }

                var effective = RawWindowFloor.EffectiveStart(floor, windowStart);
                if (latest is null || effective > latest)
                {
                    latest = effective;
                }

                truncated |= RawWindowFloor.IsTruncated(floor, windowStart);
            }

            var notice = ComposeStoreAvailability.BuildRetentionNotice(rawSource, ComposeRoute.Raw, windowStart, now, rollups, coverage);
            return new StatsRoute(false, null, new Dictionary<string, object?>
            {
                ["tier"] = "raw",
                ["effective_start"] = McpHelpers.FormatEffectiveStart(latest ?? windowStart),
                ["window_truncated"] = truncated,
                ["truncation_note"] = truncated ? notice : null,
            });
        }

        var plan = await RouteAsync(
            DarlingDataReader.ChooseQueriesHourlyRoute(rollups, coverage, TopRanking.Reads, windowStart),
            RetentionTierRouter.Resolve(now, windowStart, rollups.QueryGrainHourly, dailyAvailable: false,
                coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView)),
            TimescaleSupport.QueryStatsIoHourlyView, "query_stats", RawWindowFloor.Table.QueryStats);
        var procedures = await RouteAsync(
            DarlingDataReader.ChooseProceduresHourlyRoute(rollups, coverage, TopRanking.Reads, windowStart),
            RetentionTierRouter.Resolve(now, windowStart, rollups.ProcedureGrainHourly, dailyAvailable: false,
                coverage.For(TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsDailyView)),
            TimescaleSupport.ProcedureStatsIoHourlyView, "procedure_stats", RawWindowFloor.Table.ProcedureStats);
        return (plan, procedures);
    }
}
