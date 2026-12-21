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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// What a route's <c>metric_match</c> is, in the words the MCP read tools report it in (#5750). One definition for
/// Lite's and Darling's <c>get_notification_routes</c> and <c>set_notification_route_enabled</c>, so the two products
/// cannot name the same route differently. A <c>*</c> route is the LEAST specific scoped route; before this it fell
/// through <see cref="AlertFamily.Of"/> to the Performance family and read as an exact performance metric.
/// </summary>
public static class NotificationRouteKinds
{
    /// <summary><c>match_kind</c> for the <c>*</c> route (every metric for its server or tag).</summary>
    public const string Wildcard = "wildcard";

    /// <summary><c>match_kind</c> for a route that names one alert metric.</summary>
    public const string ExactMetric = "exact_metric";

    /// <summary><c>match_kind</c> for a route that names an <see cref="AlertFamily"/>.</summary>
    public const string FamilyKind = "family";

    /// <summary><c>match_kind</c> for a route that names an analysis finding category, <c>Analysis: {category}</c> (#5632):
    /// every finding of that category, whatever its hash.</summary>
    public const string AnalysisCategoryKind = "analysis_category";

    /// <summary><c>match_kind</c> for the every-analysis-finding route, <c>Analysis: *</c> (#7999): every finding of every category.</summary>
    public const string AnalysisAllKind = "analysis_all";

    /// <summary>The label of the every-analysis-finding choice in both edit dialogs' Matches list (#7999). Offered at every scope,
    /// unlike the every-metric choice. Its combo tag is <see cref="NotificationRoute.AnalysisAllMatch"/>.</summary>
    public const string AnalysisAllChoiceLabel = "Every analysis finding (Analysis: *)";

    /// <summary>The line the edit dialogs show under the Matches list for <see cref="AnalysisAllChoiceLabel"/> (#7999).</summary>
    public const string AnalysisAllChoiceDescription =
        "Every analysis finding of any category, at any scope. Within the same scope, a route for one category (Analysis: <category>) or for the finding's own name wins over it, and a family route or * loses to it.";

    /// <summary>The <c>metric_match</c> text an edit dialog stores (#7999): the chosen combo tag, or the typed exact name when the
    /// tag is null. An exact name that is really a family spelled by hand becomes the family, and any spelling of the
    /// every-analysis-finding match becomes <see cref="NotificationRoute.AnalysisAllMatch"/>, so the list and the router agree
    /// about what kind of route it is. No validation: a refusal is the writer's.</summary>
    public static string MatchToSave(string? chosenTag, string? typedExact)
    {
        var match = chosenTag ?? (typedExact ?? "").Trim();
        if (chosenTag is null && AlertFamily.NormalizeFamily(match) is { } family)
        {
            match = family;
        }

        return NotificationRoute.CanonicalMatch(match);
    }

    private const string CustomMetricPrefix = "Custom:";

    /// <summary>The names an exact-metric route can match: the census names and the two delivered recoveries. The router compares a
    /// route's trimmed match to the alert's metric name without regard to case (<see cref="NotificationRoute.MatchesName"/>), so the
    /// set does too.</summary>
    private static readonly HashSet<string> s_knownMetricNames = new(
        AlertFamily.MetricFamilies.Keys.Concat(AlertFamily.RecoveryPairs.Keys), StringComparer.OrdinalIgnoreCase);

    /// <summary>Whether <paramref name="metricMatch"/> is an exact-name match that no alert can carry (#12001): it is not a family, the
    /// every-metric or analysis match, or a census metric or recovery name, it does not start with a dynamic prefix whose names cannot be
    /// listed (<c>External:</c>, <c>Analysis: </c>), and it is not the <c>Custom:&lt;rule id&gt;</c> name of one of
    /// <paramref name="customMetricNames"/>. A custom rule's alerts carry <c>Custom:&lt;id&gt;</c>, never the rule's own name
    /// (<c>CustomAlertEvaluator.MetricNameFor</c>), so that is the name a route has to spell. The name an agent dispatch resolves its route
    /// under, <see cref="InvestigationTriggerKinds.ChangeWatchMetric"/>, is known too: it is no alert metric, but the route does match it
    /// (<c>InvestigationDispatchCore.OpenChangeWatchAsync</c>, the only dispatch that is not an alert row). A route is still saved either way:
    /// a custom rule or an external source can use any name, so this only words a hint for the writer's answer.</summary>
    /// <param name="customMetricNames">The <c>Custom:&lt;rule id&gt;</c> names of the stored custom alert rules, or null for a product with none.</param>
    /// <param name="lite">True for Lite, which has no custom alert rules and never opens a change watch, so neither name is known there.</param>
    public static bool IsUnknownExactMetric(string? metricMatch, IEnumerable<string>? customMetricNames = null, bool lite = false)
    {
        var match = (metricMatch ?? string.Empty).Trim();
        if (match.Length == 0 || MatchKind(match) != ExactMetric || s_knownMetricNames.Contains(match)
            || (!lite && string.Equals(match, InvestigationTriggerKinds.ChangeWatchMetric, StringComparison.OrdinalIgnoreCase)))
        {
            return false;
        }

        foreach (var (prefix, _) in AlertFamily.PrefixFamilies)
        {
            if (!match.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            return prefix == CustomMetricPrefix
                && !(customMetricNames ?? Array.Empty<string>()).Contains(match, StringComparer.OrdinalIgnoreCase);
        }

        return true;
    }

    /// <summary>The sentence a route write adds to its answer for <see cref="IsUnknownExactMetric"/> (#12001), or null for a match that
    /// can match an alert. <paramref name="lite"/> leaves the custom alert rule words out, as Lite has none.</summary>
    public static string? UnknownMetricNote(string? metricMatch, IEnumerable<string>? customMetricNames = null, bool lite = false) =>
        IsUnknownExactMetric(metricMatch, customMetricNames, lite)
            ? $"No known alert metric{(lite ? "" : " or custom alert rule")} is named '{(metricMatch ?? string.Empty).Trim()}', so the route is saved but matches nothing until an alert is raised under exactly that name (get_notification_routes lists the metric names{(lite ? "" : ", and a custom alert rule's alerts are named Custom:<rule id>")})."
            : null;

    /// <summary>The route's <c>match_status</c> when its exact metric is named in a family, a dynamic prefix or a stored custom rule (#12401).</summary>
    public const string StatusInTaxonomy = "in_taxonomy";

    /// <summary>The route's <c>match_status</c> when no family names its exact metric but an alert in the retained history carried it (#12401).</summary>
    public const string StatusSeenInHistory = "seen_in_history";

    /// <summary>The route's <c>match_status</c> when neither a family nor the retained alert history carries its exact metric (#12401).</summary>
    public const string StatusNoAlertCarries = "no_alert_carries";

    /// <summary>The distinct exact-metric names (trimmed, case-insensitive) among <paramref name="metricMatches"/> that
    /// <see cref="IsUnknownExactMetric"/> calls unknown (#12401): the names the one history read looks up. Empty when every route is a
    /// family, prefix, wildcard, analysis or taxonomy match, so that read is skipped.</summary>
    public static IReadOnlyList<string> UnknownExactMetrics(IEnumerable<string?> metricMatches, IEnumerable<string>? customMetricNames = null, bool lite = false)
    {
        var customs = customMetricNames?.ToList();
        return metricMatches
            .Where(m => IsUnknownExactMetric(m, customs, lite))
            .Select(m => m!.Trim())
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToList();
    }

    /// <summary>A route's <c>match_status</c> and the newest alert time that carried its metric (#12401). Null status for a route that is
    /// not an exact-metric match (a family, prefix, wildcard or analysis route is never flagged). <paramref name="lastSeenUtc"/> maps
    /// each unknown exact name to its newest alert time in the retained history, or is null when that read failed: a metric not named in
    /// a family then has no status, rather than a wrong <c>no_alert_carries</c>.</summary>
    public static (string? Status, DateTime? LastSeenUtc) MatchStatus(
        string? metricMatch, IEnumerable<string>? customMetricNames, bool lite, IReadOnlyDictionary<string, DateTime>? lastSeenUtc)
    {
        if (MatchKind(metricMatch) != ExactMetric)
        {
            return (null, null);
        }

        if (!IsUnknownExactMetric(metricMatch, customMetricNames, lite))
        {
            return (StatusInTaxonomy, null);
        }

        if (lastSeenUtc is null)
        {
            return (null, null);
        }

        return lastSeenUtc.TryGetValue(metricMatch!.Trim(), out var seen)
            ? (StatusSeenInHistory, DateTime.SpecifyKind(seen, DateTimeKind.Utc))
            : (StatusNoAlertCarries, null);
    }

    /// <summary>Whether <paramref name="metricMatch"/> is the <c>*</c> match (the same rule as <see cref="NotificationRoute.IsWildcard"/>).</summary>
    public static bool IsWildcard(string? metricMatch) =>
        string.Equals(metricMatch?.Trim(), NotificationRoute.WildcardMatch, StringComparison.Ordinal);

    /// <summary>The route's <c>match_kind</c>: <see cref="Wildcard"/>, <see cref="FamilyKind"/>, <see cref="AnalysisAllKind"/>,
    /// <see cref="AnalysisCategoryKind"/> or <see cref="ExactMetric"/>.</summary>
    public static string MatchKind(string? metricMatch) =>
        IsWildcard(metricMatch) ? Wildcard
        : AlertFamily.NormalizeFamily(metricMatch) is not null ? FamilyKind
        : NotificationRoute.IsAnalysisAllMatch(metricMatch) ? AnalysisAllKind
        : NotificationRoute.AnalysisCategoryOf(metricMatch) is not null ? AnalysisCategoryKind
        : ExactMetric;

    /// <summary>The route's reported <c>family</c>: null for <c>*</c> (it spans every family), the family itself for a family
    /// route, and the family the exact metric belongs to otherwise.</summary>
    public static string? FamilyOf(string? metricMatch) =>
        IsWildcard(metricMatch) ? null
        : AlertFamily.NormalizeFamily(metricMatch) ?? AlertFamily.Of(metricMatch ?? string.Empty);

    /// <summary><c>severities</c> value (#6928): a route that takes Warning and Critical alerts alike. The default, and what every route was before the filter existed.</summary>
    public const string SeveritiesBoth = "both";

    /// <summary><c>severities</c> value (#6928): a route that takes Critical alerts only.</summary>
    public const string SeveritiesCritical = "critical";

    /// <summary><c>severities</c> value (#6928): a route that takes Warning alerts only. Every alert that is not Critical counts as Warning here, except a recovery delivered as an alert of its own (<see cref="AlertFamily.RecoveryPairs"/>), which is routed at the tier of the firing it closes.</summary>
    public const string SeveritiesWarning = "warning";

    /// <summary>The stored word for a route's severity filter: <c>both</c>, <c>critical</c> or <c>warning</c>. Blank, null or
    /// anything unknown reads as <c>both</c>, so a value this build does not know widens to today's behaviour and never hides a route.</summary>
    public static string NormalizeSeverities(string? value) =>
        value?.Trim().ToLowerInvariant() switch
        {
            SeveritiesCritical => SeveritiesCritical,
            SeveritiesWarning => SeveritiesWarning,
            _ => SeveritiesBoth,
        };

    /// <summary><c>report_notice</c> value (#6979): the route posts no chat notice when an agent files a report. The default, and what every route did before the setting existed.</summary>
    public const string ReportNoticeOff = "off";

    /// <summary><c>report_notice</c> value (#6979): the route posts a notice for a report with the needs_person verdict, or whose request made at least one agent change.</summary>
    public const string ReportNoticeNeedsPersonOrChange = "needs_person_or_change";

    /// <summary><c>report_notice</c> value (#6979): the route posts a notice for every report.</summary>
    public const string ReportNoticeAll = "all";

    /// <summary>The stored word for a route's report notice setting: <c>off</c>, <c>needs_person_or_change</c> or <c>all</c>. Blank, null or
    /// anything unknown reads as <c>off</c>, so a value this build does not know never starts a notice.</summary>
    public static string NormalizeReportNotice(string? value) =>
        value?.Trim().ToLowerInvariant() switch
        {
            ReportNoticeNeedsPersonOrChange => ReportNoticeNeedsPersonOrChange,
            ReportNoticeAll => ReportNoticeAll,
            _ => ReportNoticeOff,
        };

    /// <summary><c>action_approval</c> value (#7109): a Level 3 action on this route waits for a person to approve it. The column default.</summary>
    public const string ActionApprovalRequired = "required";

    /// <summary><c>action_approval</c> value (#7109): a Level 3 action on this route runs without a person's approval.</summary>
    public const string ActionApprovalOff = "off";

    /// <summary>The stored word for a route's action approval setting: <c>required</c> or <c>off</c>. Blank, null or anything unknown reads
    /// as <c>required</c>, so a value this build does not know never lets an action run without approval.</summary>
    public static string NormalizeActionApproval(string? value) =>
        string.Equals(value?.Trim(), ActionApprovalOff, StringComparison.OrdinalIgnoreCase) ? ActionApprovalOff : ActionApprovalRequired;

    /// <summary>Whether a route with severity filter <paramref name="severities"/> takes an alert of <paramref name="severity"/>.
    /// A null severity (a caller that does not know the alert's tier) is taken by every route.</summary>
    public static bool SeveritiesAccept(string? severities, AlertSeverityLevel? severity) =>
        severity is null || NormalizeSeverities(severities) switch
        {
            SeveritiesCritical => severity == AlertSeverityLevel.Critical,
            SeveritiesWarning => severity == AlertSeverityLevel.Warning,
            _ => true,
        };
}
