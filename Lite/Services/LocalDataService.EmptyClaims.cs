/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Services;

/// <summary>#13021: what an empty window may claim, from the runs of the collector behind it.</summary>
public partial class LocalDataService
{
    /// <summary>
    /// The sentence for an empty read whose range was not watched to its end, in <paramref name="zone"/>, or null for a watched range.
    /// The range is the one the read itself takes from the same arguments.
    /// </summary>
    internal async Task<string?> EmptyRangeClaimAsync(
        int serverId, string collectorName, int hoursBack, DateTime? fromDate, DateTime? toDate, TimeZoneInfo zone)
    {
        var (start, end) = GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);
        return (await JudgeWatchedRangeAsync(serverId, collectorName, start, end, EmptyClaimTime(zone))).Sentence;
    }

    /// <summary>
    /// The "No Block Chain" message. A range with no blocking rows that neither blocking collector watched says so (#13021). A range with
    /// rows keeps the plain text, because the sentence says nothing was found.
    /// </summary>
    internal async Task<string> NoBlockChainTextAsync(int serverId, int spid, int pairRows, DateTime startUtc, DateTime endUtc, TimeZoneInfo zone)
    {
        string? unwatched = null;
        if (pairRows == 0)
        {
            var verdict = await JudgeWatchedRangeAsync(serverId, "blocked_process_report", startUtc, endUtc, EmptyClaimTime(zone));
            unwatched = verdict.IsAllClear
                ? null
                : WatchVerdict.Either(verdict, await JudgeWatchedRangeAsync(serverId, "dmv_blocking_snapshot", startUtc, endUtc, EmptyClaimTime(zone))).Sentence;
        }

        return $"No reconstructable blocking chain for SPID {spid} in the selected range.\n\n" +
            (unwatched ?? "The session may not have been blocked (or blocking) in any captured blocked-process " +
                "report or DMV blocking snapshot in this window.");
    }

    private static Func<DateTime, string> EmptyClaimTime(TimeZoneInfo zone) => t => DisplayZone.Format(t, zone, "yyyy-MM-dd HH:mm:ss");
}
