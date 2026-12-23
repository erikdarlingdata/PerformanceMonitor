/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Notifications;

/// <summary>One pattern box of a mute rule.</summary>
public enum MutePatternField
{
    Database,
    QueryText,
    WaitType,
    JobName,
    ClientApp,
}

/// <summary>
/// Which pattern fields a mute rule can use for a given metric (#9639, #12952), for both apps' dialogs and the write tools.
/// A pattern for a value the metric's alert never carries matches nothing. A null, "(any)" or unlisted metric (custom,
/// external and analysis alerts) allows every field.
/// </summary>
public static class MuteRulePatternFields
{
    private static readonly HashSet<string> Known = new(AlertFamily.MetricFamilies.Keys, StringComparer.OrdinalIgnoreCase);

    private static readonly Dictionary<MutePatternField, HashSet<string>> Carried = new()
    {
        [MutePatternField.Database] = new(StringComparer.OrdinalIgnoreCase)
        {
            "Blocking Detected", "Blocking Wait Time", "Deadlocks Detected", "Long-Running Query", "Database State",
            "Forced Plan Failing", "Version Store (PVS)", "Database File Growth", "Severe Error", "Report Failure",
            AlertFamily.ClientTimeoutsMetric,
            "PostgreSQL Wraparound Risk", "PostgreSQL Vacuum Horizon Blocked", "PostgreSQL Replication Slot Retention",
            "PostgreSQL Sequence Exhaustion", "PostgreSQL WAL Archiving Failing", "PostgreSQL pg_cron Job Failed",
            "PostgreSQL Idle In Transaction",
        },
        [MutePatternField.QueryText] = new(StringComparer.OrdinalIgnoreCase)
        {
            "Blocking Detected", "Blocking Wait Time", "Deadlocks Detected", "Long-Running Query", "Report Failure",
        },
        [MutePatternField.WaitType] = new(StringComparer.OrdinalIgnoreCase) { "Poison Wait", "Long-Running Query", "Wait Pile-up" },
        [MutePatternField.JobName] = new(StringComparer.OrdinalIgnoreCase) { "Long-Running Job", "Failed Agent Job" },
        [MutePatternField.ClientApp] = new(StringComparer.OrdinalIgnoreCase) { AlertFamily.ClientTimeoutsMetric },
    };

    public static bool Allows(MutePatternField field, string? metric) =>
        metric is null or "(any)" || !Known.Contains(metric) || Carried[field].Contains(metric);

    public static bool AllowsDatabase(string? metric) => Allows(MutePatternField.Database, metric);

    public static bool AllowsQueryText(string? metric) => Allows(MutePatternField.QueryText, metric);

    public static bool AllowsWaitType(string? metric) => Allows(MutePatternField.WaitType, metric);

    public static bool AllowsJobName(string? metric) => Allows(MutePatternField.JobName, metric);

    public static bool AllowsClientApp(string? metric) => Allows(MutePatternField.ClientApp, metric);

    /// <summary>
    /// The first pattern <paramref name="rule"/> sets that its metric cannot use, or null. With <paramref name="stored"/> (an
    /// edit), a pattern left as it was on an unchanged metric is not reported, so an older rule stays editable.
    /// </summary>
    public static MutePatternField? Unusable(MuteRule rule, MuteRule? stored = null)
    {
        var sameMetric = stored is not null && string.Equals(stored.MetricName, rule.MetricName, StringComparison.Ordinal);
        foreach (var field in Enum.GetValues<MutePatternField>())
        {
            var value = Pattern(rule, field);
            if (value is null || Allows(field, rule.MetricName))
                continue;
            if (sameMetric && string.Equals(Pattern(stored!, field), value, StringComparison.Ordinal))
                continue;
            return field;
        }

        return null;
    }

    /// <summary>The refusal both dialogs show, naming the box by its label.</summary>
    public static string DialogRefusal(MutePatternField field, string? metric) =>
        $"{Label(field)} does not apply to the metric '{metric}', whose alerts carry no such value, so clear that box or pick another metric.";

    public static string Label(MutePatternField field) => field switch
    {
        MutePatternField.Database => "Database (substring)",
        MutePatternField.QueryText => "Query Text (substring)",
        MutePatternField.WaitType => "Wait Type (substring)",
        MutePatternField.JobName => "Job Name (substring)",
        _ => "Client Application (substring)",
    };

    /// <summary>The field's name in the MCP tools and web routes.</summary>
    public static string WireName(MutePatternField field) => field switch
    {
        MutePatternField.Database => "database_pattern",
        MutePatternField.QueryText => "query_text_pattern",
        MutePatternField.WaitType => "wait_type_pattern",
        MutePatternField.JobName => "job_name_pattern",
        _ => "client_app_pattern",
    };

    private static string? Pattern(MuteRule rule, MutePatternField field) => field switch
    {
        MutePatternField.Database => rule.DatabasePattern,
        MutePatternField.QueryText => rule.QueryTextPattern,
        MutePatternField.WaitType => rule.WaitTypePattern,
        MutePatternField.JobName => rule.JobNamePattern,
        _ => rule.ClientAppPattern,
    };
}
