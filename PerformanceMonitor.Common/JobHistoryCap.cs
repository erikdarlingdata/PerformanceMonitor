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

namespace PerformanceMonitor.Common;

/// <summary>
/// The Job History tab's row-cap label (#4478). Pure, no WPF, so its tests run on macOS: a test class that references the WPF
/// <c>JobHistoryTab</c> fails there on <c>PresentationFramework</c> even when the method under test touches no WPF type.
/// </summary>
public static class JobHistoryCap
{
    /// <summary>The label's text: stated ONLY when the read actually reached the cap, so a reader who sees
    /// fewer rows than the cap never wonders whether more were silently dropped, and a reader who sees exactly
    /// the cap knows there could be more outside the window.</summary>
    public static string Label(int rowCount, int cap) =>
        rowCount >= cap ? $"showing the newest {cap:N0}" : "";

    /// <summary>
    /// The count text beside the grid (#4966): "12 runs", with the cap label in brackets whenever the READ reached the cap,
    /// and empty when the grid shows nothing. <paramref name="shownCount"/> is what the grid shows after the column filters,
    /// <paramref name="readCount"/> what the read returned, after the Status and Category filters (applied ahead of the row cap,
    /// #5703) and before the column filters. The cap belongs to the read, so a column filter that narrows the grid must not take
    /// the label away while the read is still cut at the cap. Every writer of the count text builds it here.
    /// </summary>
    public static string CountText(int shownCount, int readCount, int cap) =>
        CountText(shownCount, readCount, cap, "run");

    /// <summary>
    /// <see cref="CountText(int, int, int)"/> for any list whose read is cut at a row cap, with the noun it counts in the
    /// singular ("run", "alert"). The Alert History tab reads its newest 500, and a bare "500 alerts" reads as the whole answer,
    /// so the text says "500 alerts (showing the newest 500)" whenever the read reached the cap, however a column filter narrows the grid.
    /// </summary>
    public static string CountText(int shownCount, int readCount, int cap, string noun)
    {
        if (shownCount <= 0)
        {
            return "";
        }

        var label = Label(readCount, cap);
        var count = global::PerformanceMonitor.Common.CountText.Plural(shownCount, noun);
        return label.Length > 0 ? $"{count} ({label})" : count;
    }

    /// <summary>
    /// #13514: from which time on a cut All Servers page holds every run, or null when the page is not cut or holds one server
    /// (the oldest row then says it). A server with less than its share of rows lost none; the others lost only runs older than
    /// their own oldest row, or in the same second (msdb keeps whole seconds), so the time is the second after it. A share rounded up
    /// can cost a server some of it, hence the slack.
    /// </summary>
    public static DateTime? SharedCompleteFrom(IEnumerable<(int ServerId, DateTime? TimeUtc)> rows, int cap)
    {
        var servers = rows.GroupBy(r => r.ServerId).Select(g => (Count: g.Count(), Oldest: g.Min(r => r.TimeUtc))).ToList();
        if (servers.Count < 2 || servers.Sum(s => s.Count) < cap)
        {
            return null;
        }

        var share = PerServerShare(cap, servers.Count);
        var floor = share - Math.Max(0, (share * servers.Count) - cap);
        return servers.Where(s => s.Count >= floor).Max(s => s.Oldest)?.AddSeconds(1);
    }

    /// <summary>The count text of a cut All Servers page (#13514), which is not the newest rows of the fleet.</summary>
    public static string SharedCountText(int shownCount, int cap) => shownCount <= 0
        ? ""
        : $"{(global::PerformanceMonitor.Common.CountText.Plural(shownCount, "run"))} (page of {cap:N0}, shared between servers)";

    /// <summary>The note over a cut All Servers page (#13514). <paramref name="from"/> is the worded time.</summary>
    public static string SharedCutNote(string from) =>
        $"Complete from {from}. Each server has a share of the page, so older runs of some servers are listed too.";

    /// <summary>
    /// #8133: the share of the All Servers read's cap each server gets, so one server that runs a job every minute cannot fill
    /// the page. The cap divided by the servers the read can see, rounded up, never below one. The whole cap when no server count is known.
    /// </summary>
    public static int PerServerShare(int cap, int serverCount) =>
        serverCount <= 0 ? cap : Math.Max(1, (cap + serverCount - 1) / serverCount);
}
