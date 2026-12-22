/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Where one route's destination for one channel came from, most specific last. Persisted by NAME in the
/// alert-history row's <c>Route</c> member, so the spelling is the contract.
/// </summary>
public enum RouteSource
{
    /// <summary>No route and no parent default: the channel is not delivered for this alert.</summary>
    None,

    /// <summary>The parent <c>config_notification</c> row's own destination — what every alert got before
    /// routes existed.</summary>
    Default,

    /// <summary>A route whose <c>metric_match</c> is the alert's family.</summary>
    Family,

    /// <summary>A route whose <c>metric_match</c> is the alert's exact metric name (or its paired firing).</summary>
    Exact,

    /// <summary>A scoped route whose <c>metric_match</c> is <c>*</c> (#5750): every metric for its server or tag.
    /// The lowest metric level; added last so the existing names keep their meaning.</summary>
    Wildcard,

    /// <summary>A route whose <c>metric_match</c> is <c>Analysis: {category}</c> (#5632, ruling R5): every analysis
    /// finding of that category. Between the exact level and the family level; added last because the names persist.</summary>
    Category,

    /// <summary>A route whose <c>metric_match</c> is <c>Analysis: *</c> (#7999): every analysis finding, whatever its category.
    /// Between the category level and the family level; appended last because the names persist.</summary>
    AnalysisAll,
}

/// <summary>
/// How narrowly a route is scoped (#5750). Lower is more specific, and resolution tries the tiers in this order:
/// a server-scoped route beats a tag-scoped one, which beats a fleet-wide one, whatever their metric levels.
/// </summary>
public enum RouteScopeTier
{
    /// <summary>The route names one server.</summary>
    Server = 0,

    /// <summary>The route names a tag and its subtree.</summary>
    Tag = 1,

    /// <summary>No scope: the route applies to every server (and to a firing with no server).</summary>
    Fleet = 2,
}

/// <summary>One channel's resolved destination for one firing, and the provenance the ledger records.</summary>
/// <param name="Channel">The channel name as the fan-out spells it in <c>send_error</c>.</param>
/// <param name="Destination">The destination, or null when nothing supplies one (not delivered).</param>
/// <param name="RouteId">The supplying route, null for the parent default or none.</param>
/// <param name="Source">Which metric level answered.</param>
/// <param name="Tier">The supplying route's scope tier (#5750), null for the parent default or none.</param>
public readonly record struct RoutedDestination(
    string Channel, string? Destination, int? RouteId, RouteSource Source, RouteScopeTier? Tier = null)
{
    /// <summary>Whether the channel is delivered at all for this firing.</summary>
    public bool IsDelivered => !string.IsNullOrWhiteSpace(Destination);

    /// <summary>#8246: a route that matched this firing turns the channel off (<see cref="NotificationRoute.OffChannels"/>):
    /// no destination, and no fall-through to a less specific route or to the settings row's own.</summary>
    public bool IsOff => Destination is null && RouteId is not null;
}

/// <summary>
/// The whole routing decision for one firing (#3598): the metric's family, the most specific matching route, and one
/// <see cref="RoutedDestination"/> per channel type.
/// </summary>
public sealed record NotificationRouteDecision(
    string MetricName,
    string Family,
    int? RouteId,
    RoutedDestination Teams,
    RoutedDestination Slack,
    RoutedDestination Generic,
    RoutedDestination PagerDuty,
    RoutedDestination Email)
{
    /// <summary>The scope tier of the winning route (#5750) - the one <see cref="RouteId"/> names - or null when no
    /// route matched. Not part of the persisted <see cref="ToDto"/> projection.</summary>
    public RouteScopeTier? RouteTier { get; init; }

    /// <summary>The five channels in fan-out order.</summary>
    public IEnumerable<RoutedDestination> All
    {
        get
        {
            yield return Teams;
            yield return Slack;
            yield return Generic;
            yield return PagerDuty;
            yield return Email;
        }
    }

    /// <summary>Whether any webhook-class channel resolved to a destination.</summary>
    public bool AnyWebhookDelivered => Teams.IsDelivered || Slack.IsDelivered || Generic.IsDelivered || PagerDuty.IsDelivered;

    /// <summary>Whether every channel answered from the parent row or not at all — i.e. no route touched this
    /// firing, and the fan-out is exactly what it was before routes existed.</summary>
    public bool IsAllDefaults => All.All(d => d.Source is RouteSource.Default or RouteSource.None);

    /// <summary>The alert-history context projection: family, winning route, and each channel that has a destination.
    /// <para>#4750: each channel's result in <paramref name="outcomes"/> is stored as one word, never the error text, which can carry
    /// a webhook URL, a secret. <c>send_error</c> is the only place a reason is written. Without it the outcome stays null.</para>
    /// <para>#6718: <paramref name="genericSentKey"/> and <paramref name="pagerDutySentKey"/> are the dedup keys the posts carried,
    /// stored as <see cref="AlertRouteDestinationDto.SentKey"/>.</para></summary>
    public AlertRouteDto ToDto(
        IReadOnlyDictionary<string, AlertChannelOutcome>? outcomes = null, string? genericSentKey = null,
        string? pagerDutySentKey = null) => new(
        Family,
        RouteId,
        All.Where(d => d.IsDelivered)
           .Select(d => new AlertRouteDestinationDto(
               d.Channel, d.RouteId, d.Source.ToString(), OutcomeText(d.Channel, outcomes),
               d.Channel == NotificationRouter.GenericChannel ? genericSentKey
                   : d.Channel == NotificationRouter.PagerDutyChannel ? pagerDutySentKey
                   : null))
           .ToList());

    private static string? OutcomeText(string channel, IReadOnlyDictionary<string, AlertChannelOutcome>? outcomes)
    {
        if (outcomes is null)
        {
            return null;
        }

        return outcomes.TryGetValue(channel, out var outcome)
            ? outcome switch
            {
                AlertChannelOutcome.Delivered => AlertRouteOutcomes.Delivered,
                AlertChannelOutcome.Failed => AlertRouteOutcomes.Failed,
                _ => AlertRouteOutcomes.NotAttempted,
            }
            : AlertRouteOutcomes.NotAttempted;
    }
}

/// <summary>
/// Pure alert-route resolution (#3598): metric, routes and parent defaults to one destination per channel, with no I/O or state,
/// so the email and webhook paths agree on where a firing lands.
/// <para>Per channel (#5750): scope tier (server, tag, fleet), then metric level (exact name, then a recovery's paired firing,
/// <c>Analysis: {category}</c> #5632, <c>Analysis: *</c> #7999, family, <c>*</c>), then deeper tag, lowest <c>route_id</c>, and last
/// the parent default. A scoped route needs the firing's server id. Orphaned routes and a fleet-wide <c>*</c> never match.
/// A route with nothing for a channel is transparent for it, so one channel never gets two destinations.</para>
/// <para>With no routes every answer is <see cref="RouteSource.Default"/>.</para>
/// </summary>
public static class NotificationRouter
{
    /// <summary>The channel names, spelled as the fan-out's <c>Record(...)</c> calls and health getters spell them.</summary>
    public const string TeamsChannel = "Teams";
    public const string SlackChannel = "Slack";
    public const string GenericChannel = "Generic";
    public const string PagerDutyChannel = "PagerDuty";
    public const string EmailChannel = "Email";

    /// <summary>
    /// Resolves one firing's destinations, the parent defaults when <paramref name="routes"/> is null or empty. A null
    /// <paramref name="serverId"/> (#5750, a fleet-level preview) matches only fleet-wide routes. A route whose severity filter excludes
    /// <paramref name="severity"/> is dropped (#6928), and a null severity is taken by every route.
    /// </summary>
    public static NotificationRouteDecision Resolve(
        string metricName,
        IReadOnlyList<NotificationRoute>? routes,
        IAlertSettings defaults,
        int? serverId = null,
        AlertSeverityLevel? severity = null)
    {
        if (metricName is null)
        {
            throw new ArgumentNullException(nameof(metricName));
        }

        if (defaults is null)
        {
            throw new ArgumentNullException(nameof(defaults));
        }

        var family = AlertFamily.Of(metricName);
        var ordered = OrderedCandidates(metricName, routes, serverId, severity);

        /* The winning route for the ledger's headline: the most specific one that matched at all, whether
           or not it ended up supplying every channel. Per-channel provenance sits on each destination. */
        int? routeId = ordered.Count > 0 ? ordered[0].Route.RouteId : null;
        RouteScopeTier? routeTier = ordered.Count > 0 ? ordered[0].Tier : null;

        var teams = ResolveChannel(
            TeamsChannel, ordered, r => r.TeamsUrl,
            defaults.TeamsWebhookEnabled ? defaults.TeamsWebhookUrl : null);
        var slack = ResolveChannel(
            SlackChannel, ordered, r => r.SlackUrl,
            defaults.SlackWebhookEnabled ? defaults.SlackWebhookUrl : null);
        var generic = ResolveChannel(
            GenericChannel, ordered, r => r.GenericUrl,
            defaults.GenericWebhookEnabled ? defaults.GenericWebhookUrl : null);
        var pagerDuty = ResolveChannel(
            PagerDutyChannel, ordered, r => r.PagerDutyRoutingKey,
            defaults.PagerDutyEnabled ? defaults.PagerDutyRoutingKey : null);
        /* #4751: SmtpEnabled no longer implies a non-blank default recipient list, so the default arm can be
           blank here; ResolveChannel's last arm turns a blank default into a null destination, and the email
           path reads null (or blank) as "no recipients for this firing". */
        var email = ResolveChannel(
            EmailChannel, ordered, r => r.SmtpRecipients,
            defaults.SmtpEnabled ? defaults.SmtpRecipients : null);

        return new NotificationRouteDecision(metricName, family, routeId, teams, slack, generic, pagerDuty, email)
        {
            RouteTier = routeTier,
        };
    }

    /// <summary>
    /// The route whose agent channel answers for one firing (#5632), or null when no investigation is due: the first match in
    /// <see cref="Resolve"/>'s order with a <see cref="NotificationRoute.AgentLevel"/> (Act: #5912).
    /// <see cref="NotificationRoute.AgentLevelOff"/> stops the lookup, so a specific route can turn off what a broader one turns on.
    /// A route with no level is transparent. There is no parent default.
    /// </summary>
    public static NotificationRoute? ResolveAgent(
        string metricName,
        IReadOnlyList<NotificationRoute>? routes,
        int? serverId = null,
        AlertSeverityLevel? severity = null)
    {
        if (metricName is null)
        {
            throw new ArgumentNullException(nameof(metricName));
        }

        foreach (var (route, _, _, _) in OrderedCandidates(metricName, routes, serverId, severity))
        {
            if (route.AgentLevel is { } level)
            {
                return level is NotificationRoute.AgentLevelInvestigate or NotificationRoute.AgentLevelAct or NotificationRoute.AgentLevelServerAct ? route : null;
            }
        }

        return null;
    }

    /// <summary>
    /// The matching routes, most specific first (scope tier, metric level, deeper tag, route id), shared by <see cref="Resolve"/> and
    /// <see cref="ResolveAgent"/>. Disabled, orphaned, wrong-server and fleet-wide <c>*</c> routes are dropped.
    /// <para>Levels: 0 delivered name, 1 a recovery's paired firing (so a recovery lands where the firing did unless named),
    /// 2 analysis category (#5632), 3 every finding (#7999), 4 family, 5 <c>*</c>.</para>
    /// </summary>
    private static List<(NotificationRoute Route, RouteScopeTier Tier, int Level, RouteSource Source)> OrderedCandidates(
        string metricName,
        IReadOnlyList<NotificationRoute>? routes,
        int? serverId,
        AlertSeverityLevel? severity)
    {
        var candidates = new List<(NotificationRoute Route, RouteScopeTier Tier, int Level, RouteSource Source)>();
        if (routes is not null)
        {
            foreach (var route in routes)
            {
                if (route is null || !route.CanMatch || !route.AppliesTo(serverId) || !route.AcceptsSeverity(severity))
                {
                    continue;
                }

                if (route.MatchesName(metricName))
                {
                    candidates.Add((route, route.ScopeTier, 0, RouteSource.Exact));
                }
                else if (route.MatchesFiring(metricName))
                {
                    candidates.Add((route, route.ScopeTier, 1, RouteSource.Exact));
                }
                else if (route.MatchesCategory(metricName))
                {
                    candidates.Add((route, route.ScopeTier, 2, RouteSource.Category));
                }
                else if (route.MatchesAnalysisAll(metricName))
                {
                    candidates.Add((route, route.ScopeTier, 3, RouteSource.AnalysisAll));
                }
                else if (route.MatchesFamily(metricName))
                {
                    candidates.Add((route, route.ScopeTier, 4, RouteSource.Family));
                }
                else if (route.IsWildcard)
                {
                    candidates.Add((route, route.ScopeTier, 5, RouteSource.Wildcard));
                }
            }
        }

        return candidates
            .OrderBy(c => (int)c.Tier)
            .ThenBy(c => c.Level)
            .ThenByDescending(c => c.Tier == RouteScopeTier.Tag ? c.Route.ScopeTagDepth : 0)
            .ThenBy(c => c.Route.RouteId)
            .ToList();
    }

    /// <summary>Parses the string server id the send paths carry (Lite: the hash id; Darling: the registry id) into
    /// the int the router matches scopes against (#5750). Null for a blank or non-numeric id - a self-alert or a
    /// fleet-level firing - so only fleet-wide routes apply.</summary>
    public static int? ParseServerId(string? serverId) =>
        int.TryParse(serverId, System.Globalization.NumberStyles.AllowLeadingSign, System.Globalization.CultureInfo.InvariantCulture, out var id)
            ? id
            : null;

    /// <summary>Whether any enabled route could make the webhook fan-out attempt something the parent's
    /// configuration alone would not — the routes half of <c>WebhookAlertService.AnyWebhookConfigured</c>.
    /// Configuration only; never resolves a metric.</summary>
    public static bool AnyRouteConfiguresAWebhook(IReadOnlyList<NotificationRoute>? routes) =>
        routes is not null && routes.Any(r => r is not null && r.CanMatch && r.HasAnyWebhookDestination);

    /// <summary>Whether the route <paramref name="routeId"/> still names a destination for ONE webhook channel and can
    /// match (#4750): the per-route counterpart of <see cref="AnyRouteConfiguresAWebhook"/>, for "does this route's
    /// destination still exist to send to". A route that is gone, disabled, orphaned, or whose destination for the
    /// channel is off or empty does not. Configuration only; never resolves a metric.</summary>
    public static bool RouteConfiguresWebhookChannel(IReadOnlyList<NotificationRoute>? routes, int routeId, string channel) =>
        routes is not null && routes.Any(r =>
            r is not null && r.RouteId == routeId && r.CanMatch && r.HasWebhookDestinationFor(channel) && !r.IsOffFor(channel));

    /// <summary>Whether any enabled route names email recipients (#4751) — the email path's counterpart of
    /// <see cref="AnyRouteConfiguresAWebhook"/>: with a blank default recipient list, a route's recipients are
    /// what make email worth attempting at all. Configuration only; never resolves a metric.</summary>
    public static bool AnyRouteConfiguresEmail(IReadOnlyList<NotificationRoute>? routes) =>
        routes is not null && routes.Any(r => r is not null && r.CanMatch && r.HasEmailDestination);

    private static RoutedDestination ResolveChannel(
        string channel,
        List<(NotificationRoute Route, RouteScopeTier Tier, int Level, RouteSource Source)> ordered,
        Func<NotificationRoute, string> column,
        string? parentDefault)
    {
        foreach (var (route, tier, _, source) in ordered)
        {
            /* #5366: a destination the route set but that could not be read is off, not inherited. */
            if (route.IsOffFor(channel))
            {
                return new RoutedDestination(channel, null, route.RouteId, RouteSource.None, tier);
            }

            var value = column(route);
            if (!string.IsNullOrWhiteSpace(value))
            {
                return new RoutedDestination(channel, value.Trim(), route.RouteId, source, tier);
            }
        }

        /* The parent default is handed in UNTRIMMED, exactly as the fan-out read it before routes existed —
           the byte-identity pin compares this destination to the settings member, so no normalization may
           happen on the default arm. */
        return string.IsNullOrWhiteSpace(parentDefault)
            ? new RoutedDestination(channel, null, null, RouteSource.None)
            : new RoutedDestination(channel, parentDefault, null, RouteSource.Default);
    }
}
