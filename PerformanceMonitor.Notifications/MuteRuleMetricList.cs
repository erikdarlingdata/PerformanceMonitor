/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// The metric names a mute rule editor offers (#8350), read from <see cref="AlertFamily.MetricFamilies"/> so the
/// editors and the engines hold one list. An editor takes the families its app raises: the Viewer every family,
/// Lite the performance and agent-job families without the PostgreSQL names, since only Darling raises those.
/// </summary>
public static class MuteRuleMetricList
{
    /// <summary>
    /// Every censused metric name, grouped by <see cref="AlertFamily.All"/> family order. The dynamic shapes
    /// (<c>Custom:</c>, <c>External:</c>, <c>Analysis:</c>) have no fixed names, so an editor opened from one
    /// adds the alert's own name.
    /// </summary>
    public static IReadOnlyList<string> Names { get; } = For(AlertFamily.All, sqlServerOnly: false);

    /// <summary>
    /// The censused names of <paramref name="families"/>, in family and census order.
    /// <paramref name="sqlServerOnly"/> leaves out the PostgreSQL alerts, which only Darling raises.
    /// </summary>
    public static IReadOnlyList<string> For(IReadOnlyList<string> families, bool sqlServerOnly)
    {
        var names = new List<string>(AlertFamily.MetricFamilies.Count);
        foreach (var family in AlertFamily.All)
        {
            if (!families.Contains(family))
                continue;
            foreach (var pair in AlertFamily.MetricFamilies)
            {
                if (!string.Equals(pair.Value, family, System.StringComparison.Ordinal))
                    continue;
                if (sqlServerOnly && pair.Key.StartsWith("PostgreSQL ", System.StringComparison.Ordinal))
                    continue;
                names.Add(pair.Key);
            }
        }

        return names;
    }
}
