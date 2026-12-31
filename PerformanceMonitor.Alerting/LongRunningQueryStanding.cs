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

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The long queries at the last capture of an open Long-Running Query alert (#13779), read when no capture in reach shows one.
/// </summary>
/// <param name="RunEnds">The end of each successful <c>query_snapshots</c> run of the last <see cref="WaitPileupEvaluator.ReadLookbackMinutes"/>
/// minutes. A run that found no request stores no row, so only this says it ran.</param>
/// <param name="PerDatabase">True when the sessions are from each database's own last capture, false when from the server's newest one.</param>
/// <param name="Sessions">The sessions over the threshold there, under the alert's filters.</param>
public sealed record LongRunningQueryLastCaptures(IReadOnlyList<DateTime> RunEnds, bool PerDatabase, IReadOnlyList<LongRunningQueryInfo> Sessions);

/// <summary>Whether an open Long-Running Query alert may clear when its read returns no session (#13779).</summary>
public static class LongRunningQueryStanding
{
    /// <summary>An open alert resolves, with the reason, once its last capture is this many minutes old.</summary>
    public const int StaleIncidentMinutes = RunnableQueueEvaluator.StaleIncidentMinutes;

    /// <summary>The result of <see cref="Judge"/>.</summary>
    /// <param name="StaysOpen">A long query's last capture is within the limit and nothing has read past it.</param>
    /// <param name="Reason">Why the alert resolves unread, or null when the captures show no long query.</param>
    public sealed record Verdict(bool StaysOpen, string? Reason);

    /// <summary>
    /// Judges <paramref name="last"/> at <paramref name="now"/>. A session stands until a later capture reads its database: a per-database
    /// read already took the last one, and otherwise any later successful run read the whole server.
    /// </summary>
    public static Verdict Judge(LongRunningQueryLastCaptures last, DateTime now)
    {
        ArgumentNullException.ThrowIfNull(last);

        /* A capture is stamped as its run starts and one server's runs never overlap, so the first run to end after it is its own.
           When that run has no successful log row, the next one stands for it and the clear waits for one more run. */
        bool RanAfter(DateTime capture) => last.RunEnds.Count(end => end >= capture) > 1;

        var unread = last.Sessions
            .Where(s => s.NewestSampleUtc is { } capture && (last.PerDatabase || !RanAfter(capture)))
            .ToList();
        if (unread.Any(s => now - s.NewestSampleUtc!.Value < TimeSpan.FromMinutes(StaleIncidentMinutes)))
        {
            return new Verdict(true, null);
        }

        if (last.RunEnds.Count == 0 || (unread.Count > 0 && !RanAfter(unread.Max(s => s.NewestSampleUtc!.Value))))
        {
            return new Verdict(false, string.Create(CultureInfo.InvariantCulture,
                $"no fresh active query snapshots for {StaleIncidentMinutes} minutes, so the queries could not be re-checked (the query_snapshots collector may be disabled, slow or failing, or its interval is longer than that)"));
        }

        if (unread.Count == 0)
        {
            return new Verdict(false, null);
        }

        var databases = unread.Select(s => s.DatabaseName).Distinct(StringComparer.Ordinal).ToList();
        var more = databases.Count - WaitPileupEvaluator.DetailTopCount;
        var names = string.Join(", ", databases.Take(WaitPileupEvaluator.DetailTopCount))
            + (more > 0 ? string.Create(CultureInfo.InvariantCulture, $" and {more} more") : "");
        return new Verdict(false, string.Create(CultureInfo.InvariantCulture,
            $"the active query snapshots did not read {names} for {StaleIncidentMinutes} minutes, so the queries there could not be re-checked"));
    }
}
