/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The spellings and grading the forced-plan-failure alert reasons about (#2157), so the engine, both apps' stores and
/// the mute-rule surface share one string each, as <see cref="DatabaseStateTokens"/> does.
/// </summary>
public static class ForcePlanTokens
{
    /// <summary>The metric name every forced-plan-failure alert fires under (the AlertSeverity map key).</summary>
    public const string MetricName = "Forced Plan Failing";

    /// <summary>
    /// Per-object alert key prefix. The unit is one forced plan, not one server: two failing plans on one database
    /// resolve independently, so the cooldown and active-set keys carry the plan identity.
    /// </summary>
    public const string KeyPrefix = "forceplan:";

    /// <summary>The forcing types Query Store reports, both of which this alert covers.</summary>
    public const string Manual = "MANUAL";
    public const string Auto = "AUTO";

    /// <summary>
    /// Query Store's sentinel for "no failure recorded" in <c>last_force_failure_reason_desc</c>. Treated as no reason,
    /// because a row can carry it while the counter still rose and "Reason: NONE" reads as the engine declining to say.
    /// </summary>
    public const string NoFailureReason = "NONE";

    /// <summary>
    /// Severity for a failure rise: Warning for every rise, with no Critical tier. A failing force is not an outage, the
    /// query still runs on the optimizer's plan, and a Critical tier would need evidence of which reasons or rates
    /// correlate with harm.
    /// </summary>
    public static AlertSeverityLevel SeverityFor(ForcePlanFailureInfo _) => AlertSeverityLevel.Warning;

    /// <summary>A human-friendly rendering of a failure reason (NO_INDEX → "NO INDEX"), or "unspecified"
    /// when Query Store recorded none.</summary>
    public static string HumanizeReason(string? reason)
    {
        var trimmed = reason?.Trim();
        if (string.IsNullOrEmpty(trimmed)
            || string.Equals(trimmed, NoFailureReason, System.StringComparison.OrdinalIgnoreCase))
        {
            return "unspecified";
        }

        return trimmed.Replace('_', ' ');
    }

    /// <summary>
    /// The per-plan identity used in alert keys and mute contexts. Includes the database because
    /// <c>query_id</c>/<c>plan_id</c> are only unique within one database's Query Store.
    /// </summary>
    public static string PlanKey(string databaseName, long queryId, long planId) =>
        $"{KeyPrefix}{databaseName}:{queryId}:{planId}";

    /// <summary>The database a <see cref="PlanKey"/> names; null when the text is not such a key. The ids are cut from
    /// the end, because a database name can hold a colon.</summary>
    public static string? DatabaseOfPlanKey(string? planKey)
    {
        if (planKey is null || !planKey.StartsWith(KeyPrefix, StringComparison.Ordinal))
        {
            return null;
        }

        var parts = planKey[KeyPrefix.Length..].Split(':');
        return parts.Length >= 3 && long.TryParse(parts[^1], out _) && long.TryParse(parts[^2], out _)
            && string.Join(':', parts[..^2]) is { Length: > 0 } database
                ? database
                : null;
    }
}
