/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>The words and severity of the server card's Database state row, one copy for Darling and Lite (#7647, #12805).</summary>
public static class DatabaseStateCardRules
{
    /// <summary>How many database names the reason names before "and N more".</summary>
    public const int NamesShown = 3;

    private static readonly TimeSpan s_minimumFreshness = TimeSpan.FromHours(2);

    /// <summary>
    /// How far back a database-state snapshot may be and still count for a card. Older than this the state is not collected. Just before a run
    /// the previous snapshot is two intervals old, so the limit is two intervals and half an hour for a late run, and never under two hours (#13441).
    /// </summary>
    public static TimeSpan Freshness(int? intervalMinutes)
    {
        var twoRuns = TimeSpan.FromMinutes((2.0 * (intervalMinutes ?? 0)) + 30);
        return twoRuns > s_minimumFreshness ? twoRuns : s_minimumFreshness;
    }

    /// <summary>The row's detail when no snapshot is fresh enough to judge.</summary>
    public const string NotCollected = "Database state is not collected on this server.";

    /// <summary>The row's value, "1 database" or "N databases".</summary>
    public static string CountText(int count) =>
        count == 1 ? "1 database" : string.Create(CultureInfo.InvariantCulture, $"{count} databases");

    /// <summary>The deviations the alert grades Critical (<see cref="DatabaseStateTokens.SeverityFor"/>), in the order given.</summary>
    public static IReadOnlyList<T> Critical<T>(IReadOnlyList<T> deviations, Func<T, string> state) =>
        deviations.Where(d => DatabaseStateTokens.SeverityFor(state(d)) == AlertSeverityLevel.Critical).ToList();

    /// <summary>The Needs attention clause. Critical states lead. At most <see cref="NamesShown"/> databases are named, then "and N more".</summary>
    public static string Reason<T>(IReadOnlyList<T> deviations, Func<T, string> database, Func<T, string> state)
    {
        var critical = Critical(deviations, state);
        var ordered = critical.Concat(deviations.Where(d => !critical.Contains(d))).ToList();
        var named = ordered.Take(NamesShown).Select(d => database(d) + " " + state(d)).ToList();
        var more = ordered.Count - named.Count;
        var list = string.Join(", ", named) + (more > 0 ? string.Create(CultureInfo.InvariantCulture, $" and {more} more") : string.Empty);
        return (critical.Count > 0 ? "Database state critical (" : "Database state deviates (") + list + ")";
    }
}
