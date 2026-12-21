/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// Builds the per-alert triage-page URL every webhook channel links to (#2710, option 2).
/// <para>
/// The URL is computed, never provisioned. The link carries (server, metric, firing instant, dedup key) and the Darling
/// web host's <c>GET /api/triage</c> assembles the page on read, so nothing is written or garbage collected. The key is
/// dedup-key plus timestamp, not an alert-history row id, because the history row is written after delivery
/// (<c>DarlingAlertDeliverer.SendAndRecordAsync</c>).
/// </para>
/// <para>
/// The base URL comes from <see cref="IAlertSettings.TriageBaseUrl"/> (Darling: <c>web.publicBaseUrl</c> in darling.json,
/// Lite always supplies empty). Empty or invalid gives null and every channel omits the link, so a link is never the reason
/// an alert fails to deliver.
/// </para>
/// </summary>
public static class TriageLink
{
    /// <summary>The SPA hash route the link lands on; the query after it is parsed client-side and echoed to
    /// <c>GET /api/triage</c>. A hash route so the static SPA serves it with no server-side route addition.</summary>
    private const string TriageRoute = "/#/triage";

    /// <summary>The SPA hash route the Fleet Sweep Rollup links to instead of a triage page (#4223) — the
    /// sweep-with-memory timeline (#3466), which takes no query: the rollup names no one server or metric, so
    /// there is nothing for <c>server=</c>/<c>metric=</c>/<c>at=</c> to carry.</summary>
    private const string SweepsRoute = "/#/sweeps";

    /// <summary>The exact <c>MetricName</c> the Fleet Sweep Rollup self-alert fires under (see
    /// <see cref="AlertFamily.MetricFamilies"/>). This project cannot reference Darling's
    /// <c>DarlingSelfAlertEvaluator.FleetSweepRollupMetric</c>, so <c>AlertFamilyCensusTests</c> keeps the two equal.</summary>
    internal const string FleetSweepRollupMetric = "Fleet Sweep Rollup";

    /// <summary>
    /// PURE: the link for one alert firing, or null when there is nothing to link to. Callers treat null as "omit the
    /// link", so a blank or garbage <c>web.publicBaseUrl</c> ships no dead href. <see cref="AlertFamily.Reports"/> metrics
    /// other than the rollup return null: a scheduled document names no single incident to anchor on.
    /// <para>#4223: the Fleet Sweep Rollup links to the sweep timeline, <c>#/sweeps</c>, which takes no query. Every other
    /// metric keeps the triage-page URL below.</para>
    /// <para>Only absolute http/https bases are accepted, and a trailing slash is trimmed. <paramref name="firedUtc"/>
    /// stamps the firing instant (second precision, trailing Z) so the page anchors its windows at the incident, not at
    /// click time. <paramref name="dedupKey"/> is the #1140 fingerprint (the key PagerDuty dedups on) and is optional,
    /// because an incident-less alert (CPU, low disk) has only the metric and server identity.</para>
    /// </summary>
    public static string? Build(string? baseUrl, string serverName, string metricName, DateTime firedUtc, string? dedupKey = null)
    {
        var trimmed = baseUrl?.Trim().TrimEnd('/');
        if (string.IsNullOrEmpty(trimmed))
        {
            return null;
        }

        if (!Uri.TryCreate(trimmed, UriKind.Absolute, out var uri)
            || (!string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase)
                && !string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase)))
        {
            return null;
        }

        if (AlertFamily.Of(metricName) == AlertFamily.Reports)
        {
            return string.Equals(metricName, FleetSweepRollupMetric, StringComparison.Ordinal)
                ? trimmed + SweepsRoute
                : null;
        }

        var builder = new StringBuilder(trimmed.Length + 96);
        builder.Append(trimmed).Append(TriageRoute)
            .Append("?server=").Append(Uri.EscapeDataString(serverName ?? ""))
            .Append("&metric=").Append(Uri.EscapeDataString(metricName ?? ""))
            .Append("&at=").Append(Uri.EscapeDataString(
                firedUtc.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture)));

        if (!string.IsNullOrEmpty(dedupKey))
        {
            builder.Append("&dedup=").Append(Uri.EscapeDataString(dedupKey));
        }

        return builder.ToString();
    }

    /// <summary>
    /// PURE: the host component of <paramref name="baseUrl"/> when it has the absolute http/https shape
    /// <see cref="Build"/> accepts, or null. No port, scheme or credentials.
    /// <para>#4220: the web host passes this to its Host-header allowlist as one extra admitted value (see
    /// <c>DarlingHostBinding.IsAllowedHost</c>). The configured host is not attacker-reachable, and without it the guard
    /// would refuse every request naming the DNS name <c>darling.sample.json</c> suggests for <c>publicBaseUrl</c>.</para>
    /// </summary>
    public static string? TryGetHost(string? baseUrl)
    {
        var trimmed = baseUrl?.Trim();
        if (string.IsNullOrEmpty(trimmed)
            || !Uri.TryCreate(trimmed, UriKind.Absolute, out var uri)
            || (!string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase)
                && !string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase)))
        {
            return null;
        }

        return uri.Host;
    }

    /// <summary>
    /// PURE: the label for a URL <see cref="Build"/> returned: "Open sweep timeline" for the Fleet Sweep Rollup's
    /// <c>#/sweeps</c> link (#4223), else "Open triage page". Callers pass the url they received from
    /// <see cref="Build"/>.
    /// </summary>
    public static string LinkLabel(string? triageUrl)
    {
        return triageUrl is not null && triageUrl.Contains(SweepsRoute, StringComparison.Ordinal)
            ? "Open sweep timeline"
            : "Open triage page";
    }

    /// <summary>
    /// PURE: a one-line startup warning when <paramref name="baseUrl"/> is shaped like it carries a credential (a query
    /// string, a fragment, or userinfo, such as the dashboard's own sign-in link pasted in by mistake). Null otherwise.
    /// <para>Ruled (#4220, 2026-09-25): sending the link is the operator's decision, so <see cref="Build"/> does not refuse
    /// such a base. The message never echoes the configured value, which would put the credential into the log.</para>
    /// </summary>
    public static string? DescribeCredentialShapedBaseWarning(string? baseUrl)
    {
        var trimmed = baseUrl?.Trim().TrimEnd('/');
        if (string.IsNullOrEmpty(trimmed)
            || !Uri.TryCreate(trimmed, UriKind.Absolute, out var uri)
            || (!string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase)
                && !string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase)))
        {
            /* Not a shape Build ever turns into a link (same absolute-http/https gate as Build) — nothing
               will ever carry this value, so there is nothing to warn about. */
            return null;
        }

        if (string.IsNullOrEmpty(uri.Query) && string.IsNullOrEmpty(uri.Fragment) && string.IsNullOrEmpty(uri.UserInfo))
        {
            return null;
        }

        return "web.publicBaseUrl includes a query string, fragment, or embedded sign-in details — that text is "
            + "sent verbatim in every alert's triage link (Slack, Teams, PagerDuty, generic, email). If it is a "
            + "token or credential, treat every channel that receives alerts as having it. This is not refused; "
            + "edit web.publicBaseUrl if that was not intended.";
    }
}
