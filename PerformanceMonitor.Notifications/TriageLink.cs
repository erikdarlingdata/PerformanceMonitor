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
/// Builds the per-alert triage-page URL every webhook channel links to (#2710).
/// <para>
/// Computed, never provisioned: <c>GET /api/triage</c> assembles the page on read. The key is dedup key plus timestamp,
/// not an alert-history row id, because that row is written after delivery
/// (<c>DarlingAlertDeliverer.SendAndRecordAsync</c>).
/// </para>
/// <para>
/// The base is <see cref="IAlertSettings.TriageBaseUrl"/> (Darling: <c>web.publicBaseUrl</c>, Lite: empty). Empty or
/// invalid omits the link, so a link never stops an alert delivering.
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
    /// PURE: the link for one alert firing, or null when there is nothing to link to: a bad base URL, or a
    /// <see cref="AlertFamily.Reports"/> metric other than the rollup.
    /// <para>#4223: the Fleet Sweep Rollup links to <c>#/sweeps</c>, which takes no query.</para>
    /// <para>Only absolute http/https bases. <paramref name="firedUtc"/> anchors the page's windows at the incident, not at
    /// click time, and its milliseconds tell two alerts of one second apart. <paramref name="dedupKey"/> (the #1140 fingerprint) is optional: an incident-less alert has none.</para>
    /// <para><paramref name="serverKey"/> is the alert's server id as text. It goes into the link as <c>sid</c>, because a
    /// display name can belong to several servers (#14199). A key that holds no server id is left out.</para>
    /// </summary>
    public static string? Build(
        string? baseUrl, string serverName, string? serverKey, string metricName, DateTime firedUtc, string? dedupKey = null)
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
                firedUtc.ToString("yyyy-MM-ddTHH:mm:ss.FFFZ", CultureInfo.InvariantCulture)));

        if (!string.IsNullOrEmpty(dedupKey))
        {
            builder.Append("&dedup=").Append(Uri.EscapeDataString(dedupKey));
        }

        if (AlertHistoryServerIdentity.StorageId(serverKey ?? "") is var serverId and not 0)
        {
            builder.Append("&sid=").Append(serverId.ToString(CultureInfo.InvariantCulture));
        }

        return builder.ToString();
    }

    /// <summary>PURE: the server id in <paramref name="text"/>, or null. Ids can be negative, and 0 is the bucket of alerts with no
    /// server.</summary>
    public static int? ParseServerId(string? text) =>
        int.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var id) && id != 0 ? id : null;

    /// <summary>
    /// PURE: the host of <paramref name="baseUrl"/> when <see cref="Build"/> would accept its shape, else null.
    /// <para>#4220: the web host admits it in its Host-header allowlist (<c>DarlingHostBinding.IsAllowedHost</c>). It is
    /// operator config, not attacker input, and without it requests naming that DNS name are refused.</para>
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
