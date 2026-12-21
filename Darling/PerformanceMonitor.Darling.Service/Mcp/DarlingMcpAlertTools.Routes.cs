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
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Darling.Service.FrontDoor;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpAlertTools
{
    [FrontDoorClass(FrontDoorToolClass.FanOut)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_notification_routes"), Description(
        "Gets the alert family taxonomy, and where each family's posts go. Zero routes is the ordinary state: every alert goes to every parent channel configured in Settings. Sparse routes are layered over that parent set; an EMPTY channel on a route INHERITS the parent's rather than silencing it; resolution is scope first (server, tag, fleet-wide), then exact metric, then family, then parent; routes report scope and orphaned. Lite and Darling report the same fields. Routing decides WHERE a post lands, never WHETHER it is sent.<<GUIDE>>Gets WHERE each alert family is delivered: the closed family taxonomy, which metric names belong to " +
        "self-monitor, reports, agent-jobs and performance, and the sparse notification routes layered over the " +
        "parent channel set. Every store starts with ZERO routes, which means every alert goes to every channel " +
        "configured in the Viewer's Settings > Notifications (the parent). A route names a family (or one exact metric " +
        "name) and a destination per channel type; an EMPTY channel on a route INHERITS the parent's, so a route " +
        "can redirect Slack for one family and leave PagerDuty as the parent has it, or ENABLE a channel the parent " +
        "does not have (a paging key on the performance route alone is how 'only pages page' is spelled). A route " +
        "cannot silence a channel the parent has: empty means inherit, not off. A route may be scoped to one server " +
        "(scope_server_id) or to a tag and every tag under it (scope_tag_id); a route whose server or tag was deleted " +
        "stays, is orphaned = true, and matches nothing. Resolution order per channel: scope first (a route for the " +
        "alert's server, then one for a tag it is under, the deeper tag first, then a fleet-wide route), and inside a " +
        "scope an enabled route matching the metric EXACTLY, then an analysis finding's CATEGORY (metric_match " +
        "'Analysis: <category>', match_kind analysis_category: every finding of that category, whatever its hash), then " +
        "EVERY analysis finding (metric_match 'Analysis: *', match_kind analysis_all: a finding of any category; allowed at any scope), then its " +
        "FAMILY, then * (scoped routes only), then the parent; " +
        "within a level the lowest route_id with a non-empty column wins. A recovery routes as its firing (Server Restored as Server " +
        "Unreachable), so a channel that saw the fire sees the clear. Routing sits AFTER the cooldown: it changes " +
        "where a post lands, never whether it is sent. Destination values (webhook URLs, the PagerDuty routing key) " +
        "are bearer secrets and are NOT reported: configured_channels lists which channels each route sets by " +
        "name; smtp_recipients is reported because an address list is not a secret. get_alert_history rows carry a " +
        "route field naming the family, the matched route_id and the delivered channels, so a misrouted post can " +
        "be traced. agent_level says whether a matching alert opens an investigation request for an agent (null " +
        "inherits from a less specific route, 0 is off and stops the lookup, 1 investigates, within agent_max_per_hour " +
        "and agent_max_per_day; Darling only, Lite has no agent channel); it never changes a destination. " +
        "send_resolutions says whether the route's destinations also get the message that an alert has cleared: null " +
        "follows each channel's setting (get_alert_settings delivery.send_resolutions), true always sends it, false never does. " +
        "severities (critical, warning or both) says which alerts the route takes by severity: both is the default and takes every alert, and a route whose filter excludes an alert does not match it, so matching goes on to the next route. " +
        "Routes are authored in the Viewer's Settings window or here (create_notification_route / update_notification_route); " +
        "they can also be disabled or deleted (set_notification_route_enabled / delete_notification_route). " +
        "match_status on an exact-metric route says whether its metric can ever match: in_taxonomy (a family, a dynamic prefix, a stored custom rule or the change-watch name carries it), " +
        "seen_in_history (no family names it, but a retained alert carried it, and last_seen_utc is the newest such alert) or no_alert_carries (neither: the route matches nothing today). " +
        "A family, prefix, wildcard or analysis route has a null match_status. match_status_read false means the custom alert rule read or the one alert history read failed, so the routes that read decides have no status.")]
    public static async Task<string> GetNotificationRoutes(
        NpgsqlDataSource postgres,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var routes = await new PgNotificationRouteStore(postgres).LoadSummariesAsync(cancellationToken);
            var agentUse = await ReadAgentUseAsync(postgres, cancellationToken);
            var (matchStatus, historyRead) = await ReadMatchStatusAsync(postgres, routes, cancellationToken);

            return JsonSerializer.Serialize(new
            {
                /* The taxonomy first: the vocabulary a route's metric_match is written in, with every metric name
                   each family owns, so a caller can tell which family an alert it saw in get_alert_history belongs
                   to without a second tool. Recoveries are listed with the firing they route as. */
                families = AlertFamily.All.Select(family => new
                {
                    family,
                    description = FamilyDescription(family),
                    metrics = AlertFamily.MetricFamilies
                        .Where(kv => kv.Value == family && !AlertFamily.RecoveryPairs.ContainsKey(kv.Key))
                        .Select(kv => kv.Key)
                        .OrderBy(m => m, StringComparer.Ordinal),
                    metric_prefixes = AlertFamily.PrefixFamilies
                        .Where(p => p.Family == family)
                        .Select(p => p.Prefix + "*"),
                }),
                recoveries_route_as_their_firing = AlertFamily.RecoveryPairs.Select(kv => new { recovery = kv.Key, firing = kv.Value, tier = "the tier the firing it closes was delivered at" }),
                unclassified_metrics_route_as = AlertFamily.Performance,
                resolution_order = new[] { "server-scoped route", "tag-scoped route (deeper tag first)", "fleet-wide route", "parent channel (Settings > Notifications)" },
                resolution_within_a_scope = new[] { "exact metric", "family", "* (scoped routes only)" },
                route_count = routes.Count,
                enabled_route_count = routes.Count(r => r.Enabled),
                /* Zero routes is the ordinary state and the caller must be able to tell it from a failed read: an
                   empty array here with route_count 0 IS the answer "every alert goes to every parent channel". */
                routes = routes.Select(r => RoutePayload(r, agentUse, matchStatus(r.MetricMatch))),
                /* #12401: false when the one alert history read behind match_status could not be read; a route whose metric no family names
                   then has a null match_status rather than a guess. */
                match_status_read = historyRead,
                /* #5632: false when the investigation request counts could not be read; agent_requests_* are then null. */
                agent_use_read = agentUse is not null,
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_notification_routes", ex);
        }
    }

    /// <summary>The <c>route</c> member of a get_alert_history row (#3598): the persisted provenance, re-spelled
    /// in the tool's snake_case, or null when the row carries none. #4750: each destination's <c>outcome</c> is
    /// what the send to that channel did ("delivered", "failed" or "not attempted"), or null on a row written
    /// before it was recorded.</summary>
    internal static object? RouteHistoryPayload(AlertRouteDto? route) => route is null ? null : new
    {
        family = route.Family,
        route_id = route.RouteId,
        destinations = route.Destinations.Select(d => new { channel = d.Channel, route_id = d.RouteId, source = d.Source, outcome = d.Outcome }),
    };

    /// <summary>The one-line audience each family names, for the taxonomy the read tool publishes.</summary>
    internal static string FamilyDescription(string family) => family switch
    {
        AlertFamily.SelfMonitor => "Alerts about the monitoring tool itself: its store, collectors, jobs and certificates.",
        AlertFamily.Reports => "Scheduled prose (the collector-cost digest, the fleet sweep rollup), to read, never to be paged by.",
        AlertFamily.AgentJobs => "SQL Server Agent: failed and anomalously long jobs, and the Agent service being down.",
        AlertFamily.Performance => "A monitored server's health: blocking, deadlocks, CPU, long-running queries, space, availability groups, connection loss, custom rules and analysis findings. Also the fall-through for any metric the taxonomy does not name.",
        AlertFamily.External => "Alerts another service raised through its own database login (External:<source>:<key>). Route them to their own channel, or leave them on the parent channels.",
        _ => "",
    };

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "set_notification_route_enabled"), Description(
        "Enables or disables a notification route by route_id, WITHOUT deleting it. Changes shared alert configuration the service delivers on: a disabled route is skipped at resolution as if it did not exist, so its alerts fall to the next level (family route, then parent channels). Reversible: re-enabling restores it exactly. Returns updated (route as stored), unchanged (already that value, safe to retry), or not_found. Cannot author or re-point a route; that is Settings-window only." +
        "<<GUIDE>>" +
        "Enables or disables a notification route by its route_id (from get_notification_routes) WITHOUT deleting it. " +
        "A disabled route is skipped at resolution exactly as if it did not exist, so the alerts it matched fall to " +
        "the next level (a family route, then the parent channels) on the next firing: the reversible form of " +
        "'send this family to the parent channels for now'. Returns {status:\"updated\", route:{...}} with the route AS " +
        "STORED, {status:\"unchanged\", route:{...}} when it already holds that value (a retry is safe and costs no " +
        "write); both carry previous {enabled} and undo (the call that sets the previous value back), {status:\"refused\"} for an agent route, or for turning off a route with an Off agent setting (that is done in the Viewer or on the web dashboard; turning it on is allowed), or {status:\"not_found\"}. An operator token is not refused: its change to a route with an agent setting goes through update_notification_route and is journaled as route_agent_changed, and it answers as update_notification_route does. The running service picks the change up on its next collection sweep, " +
        "when the write's config_version bump makes it reload its channel configuration. This tool cannot author or " +
        "re-point a route: destinations are bearer secrets, set with create_notification_route / update_notification_route or in the Viewer's Settings window.")]
    public static async Task<string> SetNotificationRouteEnabled(
        NpgsqlDataSource postgres,
        [Description("The route_id to enable or disable (from get_notification_routes).")] int route_id,
        [Description("true to put the route back in force, false to skip it at resolution while keeping it.")] bool enabled,
        DarlingMcpServedPolicy? served = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var store = new PgNotificationRouteStore(postgres);
            var existing = (await store.LoadSummariesAsync(cancellationToken)).FirstOrDefault(r => r.RouteId == route_id);
            if (existing is null)
            {
                return Outcome("not_found", $"No notification route with route_id {route_id}.");
            }

            /* #6542 part 2 (MCP is full admin): an operator-class token changes a route with an agent setting through update_notification_route's
               store function, which journals it as route_agent_changed, as the Viewer's toggle does. */
            if (existing.AgentLevel is not null && served?.Policy.OperatorActor is { } operatorActor)
            {
                return await UpdateNotificationRouteAsync(postgres, route_id, null, enabled, null, null, null, null, null, null,
                    RouteDestinationRequest.None, DarlingPasswordKey.Current, null, cancellationToken, null, operatorActor);
            }

            if (AgentRouteRefusal(existing, "set_notification_route_enabled") is { } agentRefusal)
            {
                return agentRefusal;
            }

            if (!enabled && OffRouteRefusal(existing, "set_notification_route_enabled") is { } offRefusal)
            {
                return offRefusal;
            }

            if (existing.Enabled == enabled)
            {
                return JsonSerializer.Serialize(new
                {
                    status = "unchanged",
                    route = RoutePayload(existing),
                    previous = new { enabled = existing.Enabled },
                    undo = UndoCall("set_notification_route_enabled", new { route_id, enabled = existing.Enabled }),
                }, McpHelpers.JsonOptions);
            }

            if (await store.SetEnabledAsync(route_id, enabled, cancellationToken) == 0)
            {
                /* The write holds back a route with an agent setting in its own statement (#6281): one a person gave a setting after the read
                   above is refused here, one removed in the meantime is not found. */
                return await RefusedOrMissingAsync(store, route_id, "set_notification_route_enabled", !enabled);
            }

            /* Re-read AFTER the write, so the reported row is the stored one (set_mute_rule_enabled's rule). */
            var stored = (await store.LoadSummariesAsync(cancellationToken)).FirstOrDefault(r => r.RouteId == route_id);
            return JsonSerializer.Serialize(new
            {
                status = "updated",
                route = stored is null ? null : RoutePayload(stored),
                previous = new { enabled = existing.Enabled },
                undo = UndoCall("set_notification_route_enabled", new { route_id, enabled = existing.Enabled }),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("set_notification_route_enabled", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "set_notification_route_fallback"), Description(
        "Sets or clears a notification route's fallback route. Changes shared alert configuration the service delivers on: an investigation request on this route that expires with no agent holding it goes to the fallback route's human channels first (before the route's own channels and the self-monitor alert). Moves no destination. Served only under mcp.allowWrites or a named operator token." +
        "<<GUIDE>>" +
        "Sets (or clears) fallback_route_id on the notification route route_id (ids from get_notification_routes). When an " +
        "investigation request opened by this route expires with no agent holding it, it is posted to the fallback route's " +
        "email, Teams and Slack channels first; with no fallback it goes to this route's own human channels, and with none " +
        "of those to the 'Investigation Not Picked Up' self-alert. Pass a fallback_route_id to set it, or omit it to clear. " +
        "A route cannot be its own fallback and the fallback must be an existing route: either is refused with " +
        "{status:\"invalid\"}. Returns {status:\"updated\", route:{...}} with the route AS STORED, {status:\"unchanged\", route:{...}} " +
        "when it already holds that value (both carry previous {fallback_route_id} and undo, the call that sets the previous fallback back), or {status:\"not_found\"}. An agent route (agent_level 1 or more) is " +
        "{status:\"refused\"}: it is changed in the Viewer, or by an operator token, whose call goes through update_notification_route. Deleting the fallback route clears the reference.")]
    public static async Task<string> SetNotificationRouteFallback(
        NpgsqlDataSource postgres,
        [Description("The route to set the fallback on (from get_notification_routes).")] int route_id,
        [Description("The route_id of the fallback route, from get_notification_routes. Omit to clear the fallback.")] int? fallback_route_id = null,
        DarlingMcpServedPolicy? served = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var store = new PgNotificationRouteStore(postgres);
            var routes = await store.LoadSummariesAsync(cancellationToken);
            var existing = routes.FirstOrDefault(r => r.RouteId == route_id);
            if (existing is null)
            {
                return Outcome("not_found", $"No notification route with route_id {route_id}.");
            }

            /* #6542 part 2: an operator-class token sets an agent route's fallback through update_notification_route's store function. */
            if (existing.AgentLevel is >= 1 && served?.Policy.OperatorActor is { } operatorActor)
            {
                return await UpdateNotificationRouteAsync(postgres, route_id, null, null, null, null, null, null,
                    fallback_route_id, fallback_route_id is null ? true : (bool?)null, RouteDestinationRequest.None, DarlingPasswordKey.Current, null,
                    cancellationToken, null, operatorActor);
            }

            if (AgentRouteRefusal(existing, "set_notification_route_fallback") is { } agentRefusal)
            {
                return agentRefusal;
            }

            if (fallback_route_id is { } wanted && PgNotificationRouteStore.FallbackRefusal(route_id, wanted, routes.Select(r => r.RouteId)) is { } invalid)
            {
                return Outcome("invalid", invalid);
            }

            if (existing.FallbackRouteId == fallback_route_id)
            {
                return JsonSerializer.Serialize(new
                {
                    status = "unchanged",
                    route = RoutePayload(existing),
                    previous = new { fallback_route_id = existing.FallbackRouteId },
                    undo = FallbackUndo(route_id, existing.FallbackRouteId),
                }, McpHelpers.JsonOptions);
            }

            if (await store.SetFallbackAsync(route_id, fallback_route_id, cancellationToken) == 0)
            {
                /* The write holds back a route with an agent setting, and a fallback that is not a route, in its own statement (#7199): a
                   route a person gave a setting after the read above is refused, one removed in the meantime is not found, and a fallback
                   removed in the meantime is invalid. */
                var now = await store.LoadSummariesAsync(cancellationToken);
                if (now.Any(r => r.RouteId == route_id) && fallback_route_id is { } gone
                    && PgNotificationRouteStore.FallbackRefusal(route_id, gone, now.Select(r => r.RouteId)) is { } missing)
                {
                    return Outcome("invalid", missing);
                }

                return await RefusedOrMissingAsync(store, route_id, "set_notification_route_fallback", false);
            }

            var stored = (await store.LoadSummariesAsync(cancellationToken)).FirstOrDefault(r => r.RouteId == route_id);
            return JsonSerializer.Serialize(new
            {
                status = "updated",
                route = stored is null ? null : RoutePayload(stored),
                previous = new { fallback_route_id = existing.FallbackRouteId },
                undo = FallbackUndo(route_id, existing.FallbackRouteId),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("set_notification_route_fallback", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "delete_notification_route"), Description(
        "Deletes a notification route by its route_id (from get_notification_routes). Permanent: the alerts it " +
        "matched fall to the next level (a family route, then the parent channels) on the next firing. Returns " +
        "{status:\"deleted\", route_id, previous (the route as it was), undo (the create_notification_route call that makes it again, under a new route_id; sealed webhook URLs and keys are not in it)}, {status:\"refused\"} for an agent route or a route with an Off agent setting (deleted in the Viewer or on the web dashboard), or {status:\"not_found\"}. Prefer set_notification_route_enabled for a " +
        "temporary change: a deleted route's destinations are gone and are secrets that cannot be read back, so a new route " +
        "(create_notification_route, or the Viewer's Settings window) needs them typed again. The running service stops honoring the route on its next collection sweep.")]
    public static async Task<string> DeleteNotificationRoute(
        NpgsqlDataSource postgres,
        [Description("The route_id to delete (from get_notification_routes).")] int route_id)
    {
        try
        {
            var store = new PgNotificationRouteStore(postgres);
            var existing = (await store.LoadSummariesAsync()).FirstOrDefault(r => r.RouteId == route_id);
            if (existing is not null && AgentRouteRefusal(existing, "delete_notification_route") is { } agentRefusal)
            {
                return agentRefusal;
            }

            if (existing is not null && OffRouteRefusal(existing, "delete_notification_route") is { } offRefusal)
            {
                return offRefusal;
            }

            var deleted = await store.DeleteAsync(route_id);
            return deleted == 0
                ? await RefusedOrMissingAsync(store, route_id, "delete_notification_route", true)
                : JsonSerializer.Serialize(new
                {
                    status = "deleted",
                    route_id,
                    previous = existing is null ? null : RouteWritePayload(existing),
                    undo = existing is null ? null : RouteRecreateUndo(existing),
                }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("delete_notification_route", ex);
        }
    }

    /// <summary>
    /// The undo of delete_notification_route (#6403): the create_notification_route call carrying the deleted route's match, scope,
    /// enabled flag, resolution override, fallback and recipients. A webhook URL or key was sealed and never readable, so the answer says
    /// to pass them again. The route comes back under a new route_id.
    /// </summary>
    private static object RouteRecreateUndo(PgNotificationRouteStore.RouteSummary route)
    {
        var args = new Dictionary<string, object?>
        {
            ["metric_match"] = route.MetricMatch,
            ["enabled"] = route.Enabled,
            ["send_resolutions"] = route.SendResolutions switch { true => "always", false => "never", _ => "inherit" },
            ["severities"] = route.Severities,
            ["report_notice"] = route.ReportNotice,
        };
        if (route.ScopeServerId.HasValue)
        {
            args["scope_server_id"] = route.ScopeServerId.Value;
        }
        else if (route.ScopeTagId.HasValue)
        {
            args["scope_tag_id"] = route.ScopeTagId.Value;
        }

        if (route.FallbackRouteId.HasValue)
        {
            args["fallback_route_id"] = route.FallbackRouteId.Value;
        }

        if (!string.IsNullOrWhiteSpace(route.SlackBotChannel))
        {
            args["slack_bot_channel"] = route.SlackBotChannel;
        }

        if (!string.IsNullOrWhiteSpace(route.EmailRecipients))
        {
            args["email_recipients"] = route.EmailRecipients;
        }

        return new
        {
            tool = "create_notification_route",
            arguments = args,
            destinations = "The route comes back with a new route_id. A webhook URL or key is sealed and never shown, so it is not in the arguments: pass each one again in its own field.",
        };
    }

    /// <summary>The ONE Darling route projection (#5750): <c>get_notification_routes</c> lists it and
    /// <c>set_notification_route_enabled</c> returns it, so the two cannot drift apart again. Field names mirror Lite's
    /// payload (<c>McpAlertTools.RoutePayload</c>); <see cref="NotificationRouteKinds"/> spells <c>match_kind</c> and
    /// <c>family</c> for both products, so a <c>*</c> route reads as <c>wildcard</c> with no family.</summary>
    internal static object RoutePayload(PgNotificationRouteStore.RouteSummary r) => RoutePayload(r, null);

    /// <summary>The route projection with its agent use (#5632): the requests the route opened in the last hour and the last
    /// day, beside the limits they count against. Null when <paramref name="agentUse"/> was not read.</summary>
    internal static object RoutePayload(PgNotificationRouteStore.RouteSummary r, IReadOnlyDictionary<int, (int LastHour, int LastDay)>? agentUse,
        (string? Status, DateTime? LastSeenUtc) matchStatus = default) => new
    {
        route_id = r.RouteId,
        metric_match = r.MetricMatch,
        match_kind = NotificationRouteKinds.MatchKind(r.MetricMatch),
        family = NotificationRouteKinds.FamilyOf(r.MetricMatch),
        /* #12401: for an exact-metric route only (null for a family, prefix, wildcard or analysis route and on a write's echo): in_taxonomy,
           seen_in_history (last_seen_utc is the newest alert that carried the metric) or no_alert_carries (it matches nothing today). */
        match_status = matchStatus.Status,
        last_seen_utc = McpHelpers.FormatUtcInstant(matchStatus.LastSeenUtc),
        configured_channels = r.ConfiguredChannels,
        smtp_recipients = r.EmailRecipients,
        enabled = r.Enabled,
        modified_at_utc = r.ModifiedAtUtc,
        /* The scope, labelled, and what it covers now. Null ids = fleet-wide. expanded_server_count is null for a fleet-wide route and for a scoped route whose scope could not be read (scope_unreadable tells the two apart). Orphaned = the server or tag is gone: the row stays, matching nothing. */
        scope_server_id = r.ScopeServerId,
        scope_server_name = r.ScopeServerName,
        scope_tag_id = r.ScopeTagId,
        scope_tag_name = r.ScopeTagName,
        expanded_server_count = r.ExpandedServerCount,
        orphaned = r.Orphaned,
        scope_unreadable = r.ScopeUnreadable,
        /* #5632: the agent channel. agent_level null inherits, 0 is off and stops the lookup, 1 opens investigation requests;
           the limits apply only where the level is 1. Darling only: Lite has no agent channel. */
        agent_level = r.AgentLevel,
        agent_max_per_hour = r.AgentMaxPerHour,
        agent_max_per_day = r.AgentMaxPerDay,
        agent_lease_minutes = r.AgentLeaseMinutes,
        agent_expiry_minutes = r.AgentExpiryMinutes,
        /* #5825: null follows each channel's "send resolutions" setting (get_alert_settings, delivery.send_resolutions);
           true or false overrides it for this route's destinations. */
        send_resolutions = r.SendResolutions,
        /* #6928 (V229): which alerts the route takes by severity: both, critical or warning. */
        severities = r.Severities,
        /* #6979 (V233): whether the route posts a chat notice when an agent files a report: off, needs_person_or_change or all. */
        report_notice = r.ReportNotice,
        /* #7109 (V238): whether a Level 3 action on the route waits for a person's approval (required or off), and whether the asker may approve it. */
        action_approval = r.ActionApproval,
        approval_single_person = r.ApprovalSinglePerson,
        /* #7656 (V252): the Slack channel id the bot posts the route's request threads into; blank is none. */
        slack_bot_channel = r.SlackBotChannel,
        /* #6036 (D8 of #5632 Phase C): the route an expired investigation request goes to first. Null = none; the name is the
           fallback route's metric_match. */
        fallback_route_id = r.FallbackRouteId,
        fallback_route_name = r.FallbackRouteName,
        agent_requests_last_hour = agentUse is null ? (int?)null : agentUse.TryGetValue(r.RouteId, out var hourUse) ? hourUse.LastHour : 0,
        agent_requests_last_day = agentUse is null ? (int?)null : agentUse.TryGetValue(r.RouteId, out var dayUse) ? dayUse.LastDay : 0,
    };

    /// <summary>#12401: each exact-metric route's <c>match_status</c>. The stored custom rules are read only when a route names a
    /// <c>Custom:</c> metric, and the alert history is read ONCE for every metric no family names (never per route), and only when
    /// there is one. A custom rule read or a history read that fails (a store or timeout error, not a cancellation) leaves the routes it
    /// decides without a status and <c>historyRead</c> false: the route list is still answered. A <c>Custom:</c> route whose rules could
    /// not be read is never looked up in the history as an unknown name, so it never reads <c>no_alert_carries</c> by mistake.</summary>
    private static async Task<(Func<string, (string? Status, DateTime? LastSeenUtc)> Status, bool HistoryRead)> ReadMatchStatusAsync(
        NpgsqlDataSource postgres, IReadOnlyList<PgNotificationRouteStore.RouteSummary> routes, CancellationToken cancellationToken)
    {
        var matches = routes.Select(r => r.MetricMatch).ToList();
        IReadOnlyList<string> customNames = Array.Empty<string>();
        var customRead = true;
        if (matches.Any(IsCustomMatch))
        {
            try
            {
                var rules = await new CustomAlertRuleStore(postgres, McpCommandDeadlines.ReadSeconds).ListAsync(cancellationToken);
                customNames = rules.Select(r => CustomAlertEvaluator.MetricNameFor(r.Id)).ToList();
            }
            catch (Exception ex) when (ex is NpgsqlException or TimeoutException)
            {
                customRead = false;
            }
        }

        /* #12401: without the rules a Custom: name cannot be told from an unknown one, so it is neither looked up in the history nor
           given a status. */
        var unknown = NotificationRouteKinds.UnknownExactMetrics(matches.Where(m => customRead || !IsCustomMatch(m)), customNames);
        IReadOnlyDictionary<string, DateTime>? lastSeen = new Dictionary<string, DateTime>(StringComparer.OrdinalIgnoreCase);
        if (unknown.Count > 0)
        {
            try
            {
                lastSeen = await new PgNotificationRouteStore(postgres).LoadLastSeenByMetricAsync(unknown, cancellationToken);
            }
            catch (Exception ex) when (ex is NpgsqlException or TimeoutException)
            {
                lastSeen = null;
            }
        }

        return (match => !customRead && IsCustomMatch(match)
            ? (null, null)
            : NotificationRouteKinds.MatchStatus(match, customNames, lite: false, lastSeen), customRead && lastSeen is not null);
    }

    private static bool IsCustomMatch(string? match) =>
        (match ?? string.Empty).TrimStart().StartsWith("Custom:", StringComparison.OrdinalIgnoreCase);

    /// <summary>Each route's investigation requests in the last hour and day (#5632), or null when the read fails: the
    /// route list is still answered, with the use unknown.</summary>
    private static async Task<IReadOnlyDictionary<int, (int LastHour, int LastDay)>?> ReadAgentUseAsync(
        NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        try
        {
            return await new InvestigationRequestStore(postgres, ServiceCommandDeadlines.SerialLoopSeconds).RouteUseAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is NpgsqlException or TimeoutException)
        {
            return null;
        }
    }

    /// <summary>
    /// The refusal for an agent route (#5632): a route whose agent_level is 1 or more decides which alerts open investigations, and the
    /// agent tools are served over this same listener, so only a person changes it in the Viewer or on the web dashboard.
    /// Null for any other route, including agent_level 0 (the explicit Off). Turning it off or deleting it is <see cref="OffRouteRefusal"/>'s (#6281).
    /// <para>#6542: an operator-class caller (<paramref name="operatorActor"/>: a named operator token, or the legacy token with writes)
    /// passes, so update_notification_route changes every field of an agent route. The store functions take the same actor.
    /// set_notification_route_enabled and set_notification_route_fallback hand an operator's change to update_notification_route.
    /// delete_notification_route still refuses an agent route for every caller.</para>
    /// </summary>
    internal static string? AgentRouteRefusal(PgNotificationRouteStore.RouteSummary route, string tool, string? operatorActor = null) =>
        route.AgentLevel is null or < 1 || operatorActor is not null
            ? null
            : Outcome("refused",
                $"Route {route.RouteId} is an agent route (agent_level {route.AgentLevel}): {tool} does not change it over MCP. " +
                "Change it in the Viewer's Settings window (Notifications, routes) or on the web dashboard's admin notification routes page.");

    /// <summary>The answer when a write that holds back a route with an agent setting changed no row (#6281): the route is read again,
    /// and one that still exists is refused with the sentence the first check gives, one that is gone is not found.</summary>
    private static async Task<string> RefusedOrMissingAsync(PgNotificationRouteStore store, int routeId, string tool, bool turnsOffOrDeletes)
    {
        var now = (await store.LoadSummariesAsync()).FirstOrDefault(r => r.RouteId == routeId);
        if (now is null)
        {
            return Outcome("not_found", $"No notification route with route_id {routeId}.");
        }

        return AgentRouteRefusal(now, tool)
            ?? (turnsOffOrDeletes ? OffRouteRefusal(now, tool) : null)
            ?? Outcome("refused", $"Route {routeId} was not changed: its agent setting changed while this call ran. Read it again with get_notification_routes.");
    }

    /// <summary>
    /// The refusal for turning off or deleting a route with an explicit Off setting (agent_level 0, #6281). An Off route keeps servers
    /// away from a broader agent route, so removing it from force widens what the agent route covers. Turning it on stays open over MCP.
    /// Null for a route with no agent setting and for an agent route (<see cref="AgentRouteRefusal"/> answers those first).
    /// </summary>
    internal static string? OffRouteRefusal(PgNotificationRouteStore.RouteSummary route, string tool) =>
        route.AgentLevel is 0
            ? Outcome("refused",
                $"Route {route.RouteId} has an agent setting (Off): {tool} does not turn it off or delete it over MCP, because that widens which servers an agent route covers. " +
                "Turn it off or delete it in the Viewer's Settings window (Notifications, routes) or on the web dashboard's admin notification routes page. Turning it on can still be done here.")
            : null;

    /// <summary>
    /// The tighten-only rule for action approval over MCP (#7109): MCP can turn approval on but never off. It extends
    /// <see cref="OffRouteRefusal"/>'s rule, and keeps an alert from moving off a route whose Level 3 actions wait for a person.
    /// <list type="bullet">
    /// <item><c>action_approval</c> goes only to required, and <c>approval_single_person</c> only to false.</item>
    /// <item>A Level 3 route with approval required cannot be disabled, put back to Inherit, or have its match, scope or severities
    /// changed, because an alert could fall through to a route with approval off. Its level can still go down to 0, 1 or 2.</item>
    /// <item>A route with approval off cannot be raised to Level 3 (unless the same call sets required), and at Level 3 it cannot be enabled
    /// or have its match, scope or severities changed, because it could take a metric from a route with approval required.</item>
    /// <item>While another enabled route is at Level 3 with approval off (<paramref name="levelThreeOff"/>), a route with any agent level
    /// cannot be disabled, put back to Inherit, or reshaped, because a metric could move onto that route, whose actions run with no
    /// proposal. Otherwise a Level 3 route is lowered to Level 2 (allowed) and then reshaped by a second call.</item>
    /// </list>
    /// Checked on the stored row before anything is written. Only an operator token reaches a Level 3 route over MCP
    /// (<see cref="AgentRouteRefusal"/> and the store function refuse the rest). Null when the change may go on.
    /// </summary>
    internal static string? ApprovalRouteRefusal(
        PgNotificationRouteStore.RouteSummary route, DarlingMcpAlertTools.RouteAgentRequest agent, IReadOnlyCollection<string> columns, bool enabledNow, string tool,
        PgNotificationRouteStore.RouteSummary? levelThreeOff = null)
    {
        const string person = "A person can make this change in the Viewer's Settings window (Notifications, routes) or on the web dashboard's admin notification routes page.";
        var storedApproval = NotificationRouteKinds.NormalizeActionApproval(route.ActionApproval);
        if (agent.ActionApproval is { } wanted && NotificationRouteKinds.NormalizeActionApproval(wanted) == NotificationRouteKinds.ActionApprovalOff)
        {
            return Outcome("refused", $"Route {route.RouteId}: {tool} turns action approval on (required) over MCP, never off. " + person);
        }

        if (agent.SinglePerson == true)
        {
            return Outcome("refused", $"Route {route.RouteId}: {tool} sets approval_single_person to false over MCP, never to true, so an asker never approves their own request's action through MCP. " + person);
        }

        var reshapes = columns.Any(c => c is "metric_match" or "scope" or "severities");
        if (route.AgentLevel == NotificationRoute.AgentLevelServerAct && storedApproval == NotificationRouteKinds.ActionApprovalRequired)
        {
            const string why = "because an alert would then fall through to a route whose Level 3 actions run without a person's approval. Lowering its level to 0, 1 or 2 can still be done here. ";
            if (columns.Contains("enabled") && !enabledNow)
            {
                return Outcome("refused", $"Route {route.RouteId} is a Level 3 route with action approval required: {tool} does not disable it over MCP, " + why + person);
            }

            if (agent.ClearLevel)
            {
                return Outcome("refused", $"Route {route.RouteId} is a Level 3 route with action approval required: {tool} does not put its level back to Inherit over MCP, " + why + person);
            }

            if (reshapes)
            {
                return Outcome("refused", $"Route {route.RouteId} is a Level 3 route with action approval required: {tool} does not change its match, scope or severities over MCP, " + why + person);
            }
        }

        /* #7109: the second call of a lower-then-disable pair. Any route with a level answers ResolveAgent for its metrics, so taking it out of the
           lookup hands them to the next matching route, which can be the Level 3 route with approval off. */
        if (route.AgentLevel is not null && levelThreeOff is not null
            && ((columns.Contains("enabled") && !enabledNow) || agent.ClearLevel || reshapes))
        {
            return Outcome("refused",
                $"Route {route.RouteId} has an agent level ({route.AgentLevel}), and route {levelThreeOff.RouteId} is an enabled Level 3 route with action approval off: "
                + $"{tool} does not disable this route, put its level back to Inherit, or change its match, scope or severities over MCP, because an alert could then "
                + $"move to route {levelThreeOff.RouteId}, whose Level 3 actions run without a person's approval. Setting action_approval to required on route "
                + $"{levelThreeOff.RouteId} can still be done here. " + person);
        }

        if (storedApproval == NotificationRouteKinds.ActionApprovalOff)
        {
            const string why = "because it would then take alerts from a route whose Level 3 actions wait for a person's approval. Setting action_approval to required can still be done here. ";
            var approvalAfter = agent.ActionApproval is null ? storedApproval : NotificationRouteKinds.NormalizeActionApproval(agent.ActionApproval);
            var levelAfter = agent.ClearLevel ? null : agent.Level ?? route.AgentLevel;
            if (levelAfter == NotificationRoute.AgentLevelServerAct && route.AgentLevel != NotificationRoute.AgentLevelServerAct
                && approvalAfter == NotificationRouteKinds.ActionApprovalOff)
            {
                return Outcome("refused", $"Route {route.RouteId} has action approval off: {tool} does not raise it to Level 3 over MCP, " + why + person);
            }

            if (route.AgentLevel == NotificationRoute.AgentLevelServerAct && columns.Contains("enabled") && enabledNow)
            {
                return Outcome("refused", $"Route {route.RouteId} is a Level 3 route with action approval off: {tool} does not enable it over MCP, " + why + person);
            }

            if (route.AgentLevel == NotificationRoute.AgentLevelServerAct && reshapes)
            {
                return Outcome("refused", $"Route {route.RouteId} is a Level 3 route with action approval off: {tool} does not change its match, scope or severities over MCP, " + why + person);
            }
        }

        return null;
    }

    /// <summary>The undo of set_notification_route_fallback: the same tool with the previous fallback, or with none when there was none (omitting it clears).</summary>
    private static object FallbackUndo(int routeId, int? previousFallback) =>
        previousFallback is { } id
            ? UndoCall("set_notification_route_fallback", new { route_id = routeId, fallback_route_id = id })
            : UndoCall("set_notification_route_fallback", new { route_id = routeId });
}
