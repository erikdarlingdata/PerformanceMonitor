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
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.FrontDoor;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The fleet-overview MCP tool (#1562), reading through the shared <see cref="DarlingFleetReader"/> and <c>ServerHealthClassifier</c>
/// banding used by web <c>/api/fleet</c> and the viewer's Overview. A STORED read.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpFleetTools
{
    [FrontDoorClass(FrontDoorToolClass.FanOut)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_fleet_overview"), Description(
        "One pre-banded card per server (CPU, memory, blocking, deadlocks, threads), a rollup (band counts, totals, worst-first). " +
        "Blocking/deadlocks: last hours_back; collector-health fields use a separate scan, not hours_back. " +
        "cpu_source for a missing total_cpu_percent: NotCollected a real gap (get_collection_health), " +
        "PerformanceInsightsOff a setup state, HostStats (self-hosted, system_stats) fills total_cpu_percent, NoSourceForEngine self-hosted without it (get_pg_host_stats) or plain RDS, no CPU run. " +
        "PostgreSQL buffer_pool_mb and threads are always null (no DMV equivalent), not a gap. <<GUIDE>> " +
        "Gets the whole fleet's health at a glance: one pre-banded card per monitored server (CPU, memory, " +
        "blocking, deadlocks, worker threads, and collector health, each with a Healthy/Warning/Critical band), " +
        "plus a rollup, counts by band, cross-server blocking and deadlock totals, and a worst-first 'needs " +
        "attention' ranking (worst_servers: a server whose band is Warning or worse, or whose band is Healthy but " +
        "carries a Warning-level Identity capacity, Agent alerts, Database state or Protection tile; advisory_tiles on the row names " +
        "those tiles and the band stays Healthy, and server_name on the row is the name to pass to the other tools). database_states on the card lists the databases not in their expected state (the Database State alert's " +
        "own two-sample read): one in SUSPECT, RECOVERY_PENDING or EMERGENCY bands the server Critical, and collected false means database state is not collected, not that it is healthy. Use this first to decide which server to drill into, then call the per-server tools. " +
        "This cross-server view is unique to the central store. " +
        "Blocking counts are blocked waits on SQL Server, chosen hour by hour between blocked-process reports and DMV snapshots, and blocking captures on PostgreSQL (blocking_unit says which: waits or captures); " +
        "max_snapshot_wait_ms is the largest total blocked wait of one DMV snapshot after the Blocking Wait Time " +
        "alert's consecutive-snapshot gate (null when the window holds no snapshot), banded only when the snapshot " +
        "tiers in get_alert_settings are above 0. " +
        "max_blocking_wait_ms is null on a PostgreSQL card: the card counts captures and does not read their waits (not measured, not 0, " +
        "get_pg_blocking has them). A 0 on a SQL Server card is measured only when blocking_measured is true. " +
        "cpu_source names which collector produced each card's total_cpu_percent, so a missing number is never " +
        "ambiguous: RingBuffer (SQL Server, and the only arm that also fills cpu_percent / " +
        "other_process_cpu_percent with the per-process split), PerformanceInsights (an Aurora PostgreSQL " +
        "target's instance CPU, or a plain RDS target's, from the AWS API, total only, no per-process breakdown exists), NotCollected " +
        "(a source that applies here produced no current reading, check get_collection_health), or " +
        "HostStats (a self-hosted PostgreSQL target's host CPU busy percent from the system_stats extension, memory_mb is its host memory), " +
        "AzureMonitor (an Azure flexible server's or HorizonDB cluster's cpu_percent from Azure Monitor, read by the stored Azure resource id), " +
        "GoogleMonitoring (a Cloud SQL or AlloyDB instance's CPU from Google Cloud Monitoring, read by the stored Google resource name), " +
        "PreconditionAzureResourceId (an Azure flexible server or HorizonDB cluster with no Azure resource id stored: set azure_resource_id on the server, nothing else is missing), " +
        "PreconditionGoogleResourceName (a Cloud SQL or AlloyDB instance with no Google resource name stored: set google_resource_name on the server), " +
        "PerformanceInsightsOff (an Aurora or RDS PostgreSQL target whose Performance Insights is off, so its pg_cpu_utilization collector reads EXTENSION_MISSING: " +
        "turn Performance Insights on, it is a setting on the target and not a collection gap), or " +
        "NoSourceForEngine (a self-hosted PostgreSQL target with no host reading, or a plain RDS target whose CPU collector has recorded no run yet: " +
        "PostgreSQL exposes no instance-CPU counter and RDS cannot install " +
        "system_stats; on a self-hosted target get_pg_host_stats names the CREATE EXTENSION or GRANT that is missing). A PostgreSQL target's " +
        "buffer_pool_mb and the whole threads block are null (no DMV equivalent), not a gap, and no band is claimed for them: " +
        "those metrics are SQL Server DMV " +
        "readings with no PostgreSQL equivalent collected; get_pg_buffer_usage, get_pg_kernel_stats and " +
        "get_pg_session_states are the reads that answer the nearest PostgreSQL questions. A PostgreSQL " +
        "card instead carries pg_connections (backends attached to a database at the newest pg_database_stats " +
        "sample, the count PG_CONNECTION_SATURATION uses, null with no sample in 30 minutes), pg_max_connections " +
        "(the setting, from the newest config snapshot in 6 hours), pg_connection_percent (the first over the second, " +
        "one decimal, not the usable ceiling after reserved slots), pg_uptime_seconds (since the postmaster started, " +
        "from the newest pg_write_stats row in 2 hours), and pg_pending_restart_count with pg_pending_restart_settings " +
        "(names) and pg_pending_restart_advisory (one line) for settings the newest snapshot marks pending_restart; " +
        "the count is null with no snapshot and 0 when none are pending, and the pending file value is not collected, " +
        "so get_pg_server_config shows each setting's running value. These fields are left out of a SQL Server " +
        "card, they band nothing, and the analysis result CONFIG_PG_PENDING_RESTART carries the same settings. pg_capacity " +
        "(resource, name, date, days) is the soonest date in the daily capacity forecast, absent with none, and bands nothing. A PostgreSQL " +
        "target's deadlock_count IS measured: it is the server's own pg_stat_database.deadlocks counter, " +
        "differenced per database over the window (a statistics reset clamps to zero, never subtracts) and " +
        "summed, banded through the same deadlock_warn_per_hour / deadlock_critical_per_hour tiers as SQL " +
        "Server's graph count; deadlock_source reads PostgresTarget for it, which means COUNTED " +
        "from that counter (deadlock_coverage.postgres_servers is a sub-count of servers_read, not a gap), " +
        "and get_pg_deadlocks has the parsed deadlock reports themselves. total_deadlocks sums deadlock_count, so " +
        "its PostgreSQL part comes from that engine counter, not from the get_pg_deadlocks log reader. A PostgreSQL card's blocking is " +
        "read from its pg_blocking captures: blocking_captures is how many ran in the window, blocking_count is how many of " +
        "those saw any blocking. blocking_severity bands the share of the captures actually taken, scaled to " +
        "the default one-a-minute cadence (blocking_count / blocking_captures * 60, shown as blocking_rate_per_hour), " +
        "against the same per-hour tiers as SQL Server's, so a slower schedule or a young target does not read quieter. " +
        "Fewer than 3 captures in the window is Unknown, and blocking_detail says so. total_blocking_events adds SQL Server " +
        "blocked waits and PostgreSQL blocking captures into one number. " +
        "A card's blocking_count or deadlock_count of 0 is a measurement only when blocking_measured or " +
        "deadlock_measured is true: false means its collector did not watch the window to its end, so the severity is " +
        "Unknown and the rate is null. total_blocking_measured or total_deadlocks_measured false: no card measured it. " +
        "blocking_servers_measured and deadlock_servers_measured count the cards that did, of total_servers. " +
        "collection_health_age_seconds says how old the COLLECTOR-HEALTH half of the payload is: the per-card " +
        "healthy/failed/collector_count, collector_severity, deadlock_collector_band and deadlock_source, and the " +
        "fleet's servers_with_collection_failures and deadlock_coverage, come from one 7-day scan of the collection " +
        "log that does not depend on hours_back and is shared by every overview call of the same minute on this " +
        "host, 0 means this call ran it, anything up to 59 means a scan that many seconds before generated_at " +
        "did. Everything else on the payload was read for this call, except that cpu_source takes the CPU collector's band from that scan too: a target that had CPU readings reads NotCollected until its last success passes the stale cutoff. Racing several calls with different " +
        "hours_back values buys nothing on that half and costs the window-bound reads N times over: call once " +
        "with the widest window and derive, or sequence the calls. " +
        "detail defaults to \"summary\": the rollup, band counts and worst_servers, WITHOUT the " +
        "per-server cards array, which measured at 67-81 KB on a fleet this size, large enough " +
        "that Claude Code refused it inline outright. Pass detail=\"cards\" for the per-server cards, " +
        "once you already know which server needs it; cards_included says " +
        "which shape you got, and a summary response's cards_note repeats the lever. A cards answer is held " +
        "to the 32,768-byte response budget: the cards are ordered worst first, every card by the " +
        "worst_servers ranking (the needs-attention servers by score, then the rest by score, name breaking a " +
        "tie), so no card on a page ranks below one left out, and as many whole cards as fit are returned. cards_total is how " +
        "many cards the call selected, card_offset where this page starts, cards_returned how many it holds. " +
        "When cards were left out, budget_truncated is true, budget_note says how many of how many fit, " +
        "cards_left_out names the servers whose cards are not on this page (the first 100; " +
        "cards_left_out_count is all of them), and next_card_offset is the card_offset that reads on from the " +
        "first one left out. A card is never cut: one card wider than the budget is still returned whole. " +
        "worst_only and band narrow a detail=\"cards\" call instead of paging through every card: " +
        "worst_only keeps only the cards already named in worst_servers, and band keeps only cards at one " +
        "FleetHealthBand (healthy, warning, critical, offline). Both, and card_offset, are ignored under " +
        "detail=\"summary\", which never includes cards to filter.")]
    public static Task<string> GetFleetOverview(
        NpgsqlDataSource postgres,
        [Description("Hours of blocking/deadlock history the per-server cards and fleet totals window over. Default 1.")] int hours_back = 1,
        [Description("\"summary\" (default): rollup, band counts, worst_servers, no cards array. \"cards\": adds the per-server cards that fit the response budget, worst first. See tool guide.")] string detail = "summary",
        [Description("Cards-only: keep only cards already in worst_servers (the needs-attention list). No effect under detail=\"summary\". Default false.")] bool worst_only = false,
        [Description("Cards-only filter: keep only cards at this FleetHealthBand, \"healthy\", \"warning\", \"critical\", or \"offline\" (case-insensitive). Ignored under detail=\"summary\". Omit for every band.")] string? band = null,
        MonitoredServerRegistryState? registryState = null,
        ILogger? logger = null,
        [Description("Cards-only: cards to skip, worst first (a page start). Default 0; use next_card_offset when budget_truncated is true.")] int card_offset = 0,
        CancellationToken cancellationToken = default) =>
        GetFleetOverview(postgres, hours_back, detail, worst_only, card_offset, McpResponseBudget.DefaultBytes, band, registryState, logger, cancellationToken);

    /// <summary>
    /// get_fleet_overview under an explicit <paramref name="responseByteBudget"/> (#8568): the MCP tool passes
    /// <see cref="McpResponseBudget.DefaultBytes"/> and pages cards worst first, the web <c>/api/read</c> mirror passes null and keeps every card.
    /// </summary>
    internal static async Task<string> GetFleetOverview(
        NpgsqlDataSource postgres, int hours_back, string detail, bool worst_only, int card_offset, int? responseByteBudget,
        string? band, MonitoredServerRegistryState? registryState, ILogger? logger, CancellationToken cancellationToken)
    {
        var validation = DarlingReadWindow.ValidateHoursBack(hours_back);
        if (validation != null) return validation;
        if (card_offset < 0)
        {
            return McpHelpers.Refusal("card_offset", $"Invalid card_offset value '{card_offset}'. Must be 0 or more.");
        }

        var wantsCards = string.Equals(detail, "cards", StringComparison.OrdinalIgnoreCase);
        if (!wantsCards && !string.Equals(detail, "summary", StringComparison.OrdinalIgnoreCase))
        {
            return McpHelpers.Refusal("detail", $"detail must be \"summary\" or \"cards\" (got \"{detail}\").");
        }

        FleetHealthBand? bandFilter = null;
        if (!string.IsNullOrWhiteSpace(band))
        {
            if (!Enum.TryParse<FleetHealthBand>(band, ignoreCase: true, out var parsed))
            {
                return McpHelpers.Refusal(
                    "band", $"band must be one of healthy, warning, critical, offline (got \"{band}\").");
            }
            bandFilter = parsed;
        }

        try
        {
            var now = DateTime.UtcNow;
            var result = await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-hours_back), now, now,
                /* The live registry, injected like the analysis service's: an Azure master's card skips the events of
                   databases monitored as their own targets. Null (the web mirror, tests) keeps the unscoped counts. */
                separatelyMonitored: registryState is null
                    ? null
                    : (serverId, ct) => DarlingWorker.AnalysisSeparatelyMonitoredDatabasesAsync(serverId, registryState.Read(), postgres, ct),
                cancellationToken: cancellationToken,
                logger: logger,
                allowedTagIds: DarlingServerResolver.WebAllowedTagIds);

            if (result.TotalServers == 0)
            {
                /* A scoped web reader whose tags map to no server is told so; the registry may well hold servers it cannot see. */
                return DarlingServerResolver.WebAllowedServerIds is not null
                    ? McpHelpers.Status("empty", "No servers are in this token's scope.")
                    : McpHelpers.Status(
                        "empty",
                        "No servers are registered yet. The service registers each monitored server on its first successful connection.");
            }

            /* Both branches serialize the SAME result (so a rollup field added later reaches both shapes
               with no second edit site) and then add cards_included explicitly — true/false, never left
               for a client to infer from whether "cards" is present or empty, which is indistinguishable
               from "no servers have cards". */
            var node = JsonSerializer.SerializeToNode(result, DarlingFleetReader.JsonOptions)!.AsObject();

            /* #7010: the window notice, one fleet-wide and one per truncated card (summary mode strips the cards, and only the top level stays). */
            var windowNotice = DarlingServerResolver.WebAllowedServerIds is not null ? null : await ReadWindowNoticeAsync(
                postgres, result.Cards.Select(c => c.ServerName).ToList(), now.AddHours(-hours_back), now, logger, cancellationToken);
            windowNotice?.AttachTop(node);

            if (wantsCards)
            {
                if (worst_only || bandFilter != null)
                {
                    /* Filtered at the TYPED level (result.Cards / result.WorstServers), not by inspecting
                       the JsonObject's own "band"/"server_id" string keys — the typed properties cannot
                       drift from what was just serialized, and a card's Band is already the same enum
                       bandFilter was parsed into, so the comparison needs no second string parse. */
                    var worstIds = worst_only ? new HashSet<int>() : null;
                    if (worstIds != null)
                    {
                        foreach (var w in result.WorstServers) worstIds.Add(w.ServerId);
                    }

                    var filteredCards = new JsonArray();
                    foreach (var card in result.Cards)
                    {
                        if (worstIds != null && !worstIds.Contains(card.ServerId)) continue;
                        if (bandFilter != null && card.Band != bandFilter.Value) continue;
                        filteredCards.Add(JsonSerializer.SerializeToNode(card, DarlingFleetReader.JsonOptions));
                    }
                    node["cards"] = filteredCards;
                }

                windowNotice?.AttachCards(node["cards"] as JsonArray);
                node["cards_included"] = true;
                return responseByteBudget is int budget
                    ? PageCards(node, DarlingFleetReader.WorstFirst(result.Cards).Select(c => c.ServerId).ToList(), card_offset, budget)
                    : node.ToJsonString(DarlingFleetReader.JsonOptions);
            }

            /* #4198 summary mode: strip the heavy cards array — measured at 67-81 KB on a fleet this size,
               large enough that Claude Code refused it inline outright. worst_only/band are cards-only
               filters (see the Description) so they are silently no-ops here rather than refused: a caller
               that always passes band="critical" alongside its own detail choice should not have to drop
               it again to get the cheap summary shape. */
            node.Remove("cards");
            node["cards_included"] = false;
            node["cards_note"] =
                "Per-server cards were left out of this summary to keep the response small. Call again with "
                + "detail=\"cards\" for the full per-server detail.";
            return node.ToJsonString(DarlingFleetReader.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_fleet_overview", ex);
        }
    }

    /// <summary>The most left-out servers a cards answer names (#8568); <c>cards_left_out_count</c> is all of them.</summary>
    internal const int MaxCardsLeftOutNamed = 100;

    /// <summary>
    /// The cards page of a budgeted answer (#8568): <paramref name="node"/>'s <c>cards</c> ordered worst first by
    /// <paramref name="rankedServerIds"/> (<see cref="DarlingFleetReader.WorstFirst"/> order, #8654), started at <paramref name="cardOffset"/> and
    /// ended at the last whole card that fits <paramref name="budgetBytes"/>. The answer names the servers left out and the offset that reads on,
    /// so a card is paged to and never dropped, and no card on a page ranks below one the page left out.
    /// </summary>
    internal static string PageCards(JsonObject node, IReadOnlyList<int> rankedServerIds, int cardOffset, int budgetBytes)
    {
        var rank = new Dictionary<int, int>();
        for (var i = 0; i < rankedServerIds.Count; i++)
        {
            rank.TryAdd(rankedServerIds[i], i);
        }

        var cards = (node["cards"] as JsonArray ?? new JsonArray()).OfType<JsonObject>().ToList();
        var ordered = cards
            .Select((card, index) => (card, index))
            .OrderBy(x => x.card["server_id"] is JsonValue id && id.TryGetValue<int>(out var serverId) && rank.TryGetValue(serverId, out var at) ? at : int.MaxValue)
            .ThenBy(x => x.index)
            .Select(x => x.card)
            .ToList();
        var page = ordered.Skip(cardOffset).ToList();

        string Reply(int kept)
        {
            var leftOut = page.Skip(kept).ToList();
            node["cards"] = new JsonArray(page.Take(kept).Select(c => c.DeepClone()).ToArray());
            node["cards_total"] = ordered.Count;
            node["card_offset"] = cardOffset;
            node["cards_returned"] = kept;
            node["budget_truncated"] = leftOut.Count > 0;
            node["budget_note"] = leftOut.Count > 0
                ? McpResponseBudget.PageCutNote(page.Count, kept, "worst first", "cards",
                    $"Call again with card_offset {cardOffset + kept} for the next page, or narrow the cards with band.")
                : null;
            node["cards_left_out_count"] = leftOut.Count;
            node["cards_left_out"] = new JsonArray(leftOut.Take(MaxCardsLeftOutNamed).Select(c => c["server_name"]?.DeepClone()).ToArray());
            node["next_card_offset"] = leftOut.Count > 0 ? cardOffset + kept : null;
            return node.ToJsonString(DarlingFleetReader.JsonOptions);
        }

        return McpResponseBudget.FitPrefix(page.Count, Reply, budgetBytes).Json;
    }

    /// <summary>The relations the cards' blocking and deadlock counts read (#7010): the XE blocked process reports, the DMV blocking snapshots
    /// that stand in for them, the deadlock graphs, and a PostgreSQL target's own deadlock counter table. One per-server probe each.</summary>
    private static readonly string[] s_cardCountRelations = ["blocked_process_reports", "dmv_blocking_snapshots", "deadlocks", "pg_database_stats"];

    private const int MaxTruncatedServersNamed = 20;

    /// <summary>
    /// The window notice of the fleet overview (#7010): each card's floor is the LATEST of its server's floors over
    /// <see cref="s_cardCountRelations"/> (a card is only as complete as its least-covered count), and the top level carries the latest of the
    /// cards' floors. Each relation is read ONCE for the whole fleet (<see cref="DataWindowFloor.GetPerServerAsync"/>). A server with no floor adds
    /// nothing. A window no longer than the truncation slack is not probed, and a probe that fails costs the notice, never the answer. Null: no notice.
    /// </summary>
    private static async Task<FleetWindowNotice?> ReadWindowNoticeAsync(
        NpgsqlDataSource postgres, IReadOnlyList<string> serverNames, DateTime windowStart, DateTime windowEnd, ILogger? logger,
        CancellationToken cancellationToken)
    {
        var floors = new Dictionary<string, DateTime?>(StringComparer.Ordinal);
        if (windowEnd - windowStart > DurationTrendRouting.TruncationSlack)
        {
            try
            {
                foreach (var relation in s_cardCountRelations)
                {
                    var perServer = await DataWindowFloor.GetPerServerAsync(
                        postgres, [DataWindowFloor.Source.ForCollectorTable(relation)], windowStart, windowEnd,
                        StorageCommandDeadlines.McpReadSeconds, cancellationToken);
                    foreach (var (name, floor) in perServer)
                    {
                        floors[name] = floors.TryGetValue(name, out var seen) ? DarlingMcpWindowNotice.Later(seen, floor) : floor;
                    }
                }
            }
            catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
            {
                logger?.LogWarning(ex, "The coverage probe of the fleet overview's blocking and deadlock tables failed; the answer goes without its window-floor notice.");
                return null;
            }
        }

        DateTime? latest = null;
        var cards = new Dictionary<string, McpWindowNotice>(StringComparer.Ordinal);
        var truncated = new List<string>();
        foreach (var name in serverNames.Distinct(StringComparer.Ordinal))
        {
            if (!floors.TryGetValue(name, out var floor) || floor is null)
            {
                continue;
            }

            latest = DarlingMcpWindowNotice.Later(latest, floor);
            if (RawWindowFloor.IsTruncated(floor, windowStart))
            {
                truncated.Add(name);
                cards[name] = DarlingMcpWindowNotice.Build(
                    floor, windowStart, "blocking and deadlock data",
                    "The blocking and deadlock counts on this card cover the window only from effective_start, so they under-count the window that was asked for.");
            }
        }

        truncated.Sort(StringComparer.Ordinal);
        var top = DarlingMcpWindowNotice.Build(
            latest, windowStart, "blocking and deadlock data",
            "The fleet blocking and deadlock totals sum the cards' counts, so they under-count the window that was asked for; window_truncated_servers names the servers whose cards are affected.",
            fleet: true);
        return new FleetWindowNotice(top, cards, truncated);
    }

    /// <summary>The notices <see cref="ReadWindowNoticeAsync"/> built: the top-level one, each truncated card's, and the truncated servers' names.</summary>
    private sealed record FleetWindowNotice(McpWindowNotice Top, Dictionary<string, McpWindowNotice> Cards, List<string> TruncatedServers)
    {
        /// <summary>The three window-floor keys, and <c>window_truncated_servers</c> (the first 20 names, sorted) with <c>window_truncated_servers_more</c>
        /// (the count of the rest) only when there are more than 20.</summary>
        public void AttachTop(JsonObject node)
        {
            node["effective_start"] = Top.EffectiveStart;
            node["window_truncated"] = Top.WindowTruncated;
            node["truncation_note"] = Top.TruncationNote;
            var named = new JsonArray();
            foreach (var name in TruncatedServers.Take(MaxTruncatedServersNamed))
            {
                named.Add(name);
            }

            node["window_truncated_servers"] = named;
            if (TruncatedServers.Count > MaxTruncatedServersNamed)
            {
                node["window_truncated_servers_more"] = TruncatedServers.Count - MaxTruncatedServersNamed;
            }
        }

        /// <summary>The three keys on each card whose server is truncated; every other card stays as it was.</summary>
        public void AttachCards(JsonArray? cards)
        {
            if (cards is null)
            {
                return;
            }

            foreach (var card in cards.OfType<JsonObject>())
            {
                if (card["server_name"]?.GetValue<string>() is { } name && Cards.TryGetValue(name, out var notice))
                {
                    card["effective_start"] = notice.EffectiveStart;
                    card["window_truncated"] = notice.WindowTruncated;
                    card["truncation_note"] = notice.TruncationNote;
                }
            }
        }
    }
}
