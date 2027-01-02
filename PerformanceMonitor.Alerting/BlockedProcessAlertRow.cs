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
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// One blocked-process event as the alert engine consumes it: the fields the shared
/// <see cref="AlertContextBuilders.BuildBlockingContext"/> builder, the <c>BlockingIncidentGrouper</c> projection, the
/// excluded-database count filter and the XE-to-DMV fallback merge (<see cref="BlockedProcessReportMerge"/>) touch.
/// Lite's grid row (<c>BlockedProcessReportRow</c>) derives from this. Store-specific display members stay on the derived types.
/// </summary>
public class BlockedProcessAlertRow
{
    /// <summary>Source tag for rows captured by the blocked-process-report XE session.</summary>
    public const string XeReportSource = "blocked-process-report";

    /// <summary>Source tag for rows from the always-on DMV blocking-snapshot fallback.</summary>
    public const string DmvSnapshotSource = "DMV snapshot";

    public DateTime? EventTime { get; set; }
    public string DatabaseName { get; set; } = "";

    /// <summary>What the two session ids are unique in (#13667): the database on Azure SQL Database, where each database numbers its own
    /// sessions, and empty elsewhere. Two rows with different scopes never describe the same session.</summary>
    public string SessionScope { get; set; } = "";
    public int BlockedSpid { get; set; }
    public int BlockingSpid { get; set; }
    public long WaitTimeMs { get; set; }
    public string LockMode { get; set; } = "";
    public string BlockedSqlText { get; set; } = "";
    public string BlockingSqlText { get; set; } = "";
    public string BlockedProcessReportXml { get; set; } = "";
    public string ContentiousObject { get; set; } = "";

    /// <summary>
    /// Where this row came from: the blocked-process-report XE or the DMV snapshot fallback. Surfaced as a grid badge so a
    /// row captured when the blocked-process threshold was unset (e.g. AWS RDS) is distinguishable.
    /// </summary>
    public string Source { get; set; } = XeReportSource;

    public bool HasReportXml => !string.IsNullOrEmpty(BlockedProcessReportXml);

    /// <summary>#10168: true for a parallel query's thread waiting on its own session (the same non-zero spid on both sides). Read from the store's
    /// <c>BlockingWaits.SelfWaitSql</c> column, the text the counting reads negate, so the raw lists mark exactly the rows the counts leave out.</summary>
    public bool SelfWait { get; set; }

    /// <summary>The blocking session's status at the capture, such as <c>sleeping</c> or <c>running</c>.</summary>
    public string? BlockingStatus { get; set; }

    /// <summary>The blocking session's open transaction count: a report's own <c>trancount</c> (#7497) or the snapshot's
    /// <c>open_transaction_count</c> (#5632). Null when the row did not measure it.</summary>
    public int? BlockingOpenTransactionCount { get; set; }

    /// <summary>When the blocking session's last batch (report) or last request (snapshot) ended, on the monitored server's own clock.
    /// Only the alert reads fill it. Null also when the stored value is the engine's "never" date.</summary>
    public DateTime? BlockingLastBatchEndServerLocal { get; set; }

    /// <summary>The newest DMV-snapshot row that the merge dropped for this report row (same pair, same minute).</summary>
    public BlockedProcessAlertRow? NewestSnapshot { get; internal set; }

    /// <summary><see cref="IdleBlockerLastBatchEndServerLocal"/> in UTC. Null when the server's clock is not known.</summary>
    public DateTime? BlockerLastBatchEndUtc { get; set; }

    /// <summary>The end the card shows, for a blocker that <see cref="BlockerForCard"/> gives as asleep with an open transaction, else null.</summary>
    public DateTime? IdleBlockerLastBatchEndServerLocal
    {
        get
        {
            var (row, count, end) = LatestKnownBlocker();
            return BlockingIncidentGrouper.IsIdleInTransaction(row.BlockingStatus, count) ? end : null;
        }
    }

    /// <summary>#13880: the blocking session for the alert card, from the later of this row and <see cref="NewestSnapshot"/> whose blocker is
    /// known. The grids show this row's own values.</summary>
    public BlockingIncidentGrouper.BlockerFacts BlockerForCard()
    {
        var (row, count, _) = LatestKnownBlocker();
        return new(row.EventTime, BlockedSpid, BlockingSpid, row.BlockingStatus, count, BlockerLastBatchEndUtc, row.BlockingSqlText);
    }

    /// <summary>A count or an end that one row lacks comes from the other only when both saw the same status, so a status never gets the
    /// count of another state.</summary>
    private (BlockedProcessAlertRow Row, int? OpenTransactionCount, DateTime? LastBatchEndServerLocal) LatestKnownBlocker()
    {
        var own = (Row: this, OpenTransactionCount: BlockingOpenTransactionCount, LastBatchEndServerLocal: BlockingLastBatchEndServerLocal);
        if (NewestSnapshot is not { } snapshot)
            return own;

        var other = (Row: snapshot, OpenTransactionCount: snapshot.BlockingOpenTransactionCount, LastBatchEndServerLocal: snapshot.BlockingLastBatchEndServerLocal);
        if (string.Equals(BlockingStatus?.Trim(), snapshot.BlockingStatus?.Trim(), StringComparison.OrdinalIgnoreCase))
        {
            own.OpenTransactionCount ??= snapshot.BlockingOpenTransactionCount;
            own.LastBatchEndServerLocal ??= snapshot.BlockingLastBatchEndServerLocal;
            other.OpenTransactionCount ??= BlockingOpenTransactionCount;
            other.LastBatchEndServerLocal ??= BlockingLastBatchEndServerLocal;
        }

        if (!BlockingIncidentGrouper.IsKnown(snapshot.BlockingStatus, other.OpenTransactionCount))
            return own;
        if (!BlockingIncidentGrouper.IsKnown(BlockingStatus, own.OpenTransactionCount))
            return other;
        if (snapshot.EventTime == EventTime)
            return IsIdle(other) && !IsIdle(own) ? other : own;
        return snapshot.EventTime > EventTime ? other : own;

        static bool IsIdle((BlockedProcessAlertRow Row, int? OpenTransactionCount, DateTime? LastBatchEndServerLocal) sample) =>
            BlockingIncidentGrouper.IsIdleInTransaction(sample.Row.BlockingStatus, sample.OpenTransactionCount);
    }

    /// <summary>
    /// The head blocker's session facts (login time, last request end, open transaction count, last transaction start,
    /// transaction log bytes used) come from a DMV-snapshot row. The report XML carries only the blocking process's
    /// trancount (#7497). When the merge drops a DMV row because a report row covers the same pair in the same minute,
    /// it calls this on the report row so the facts are not lost. A field the report row already has is kept. The base
    /// type does nothing, and each row type that stores them overrides.
    /// </summary>
    public virtual void FillHeadEvidenceFrom(BlockedProcessAlertRow dmvRow) { }
}

/// <summary>
/// The XE-to-DMV blocking fallback merge, shared so the Lite and Darling <see cref="IAlertReadAdapter"/> implementations
/// agree: keep all blocked-process-report rows, append a DMV-snapshot row only when no BPR row covers the same (blocked,
/// blocker) SPID pair within the same minute (BPR has the richer report XML), then re-cap to the newest
/// <paramref name="cap"/> rows. OrderByDescending is stable, so BPR rows (added first) win ties at the same event time.
/// </summary>
public static class BlockedProcessReportMerge
{
    /// <summary>Lite's grid LIMIT — both stores' grid reads fetch and re-cap at 200 rows.</summary>
    public const int DefaultCap = 200;

    /// <summary>
    /// #12630: the alert read over one blocking source, one row per wait with no row cap, because the alert's count is the
    /// number of waits in the hour. <paramref name="source"/> selects the alert row's columns, with
    /// <c>blocked_process_report_xml</c> (NULL for a source that has none), and <c>session_scope</c>, what a session id is unique
    /// in: waits of two scopes stay apart. <c>blocking_last_batch_end</c> is on the monitored server's own clock. Only the newest <see cref="DefaultCap"/> waits
    /// carry that XML, which is what the card attaches.
    /// </summary>
    public static string AlertWaitsSql(PerformanceMonitor.Common.BlockingWaits.SqlDialect dialect, string source) => @"
WITH " + PerformanceMonitor.Common.BlockingWaits.WaitsCteSql(dialect, "w", source, ["session_scope"], grouping: PerformanceMonitor.Common.BlockingWaits.WaitGrouping.PerBlocker) + @"
SELECT
    event_time,
    database_name,
    blocked_spid,
    blocking_spid,
    wait_time_ms,
    lock_mode,
    blocked_sql_text,
    blocking_sql_text,
    CASE WHEN ROW_NUMBER() OVER (ORDER BY event_time DESC) <= " + DefaultCap.ToString(System.Globalization.CultureInfo.InvariantCulture) + @"
         THEN blocked_process_report_xml END AS blocked_process_report_xml,
    contentious_object,
    session_scope,
    blocking_status,
    blocking_open_transaction_count,
    blocking_last_batch_end
FROM w
ORDER BY event_time DESC";

    /// <summary>What makes a report and a DMV snapshot the same wait: the session scope, both session ids and the minute of the event.</summary>
    public static (string Scope, int BlockedSpid, int BlockingSpid, long Minute) PairInMinute(
        string scope, int blockedSpid, int blockingSpid, DateTime? eventTime) =>
        (scope, blockedSpid, blockingSpid, (eventTime?.Ticks ?? 0) / TimeSpan.TicksPerMinute);

    /// <summary>All <paramref name="reports"/>, then each snapshot whose key no report has. A report that has a snapshot's key is
    /// replaced by <paramref name="cover"/> of the two.</summary>
    public static List<T> AddUncoveredSnapshots<T>(
        IReadOnlyList<T> reports, IReadOnlyList<T> snapshots,
        Func<T, (string Scope, int BlockedSpid, int BlockingSpid, long Minute)> keyOf, Func<T, T, T> cover)
    {
        ArgumentNullException.ThrowIfNull(reports);
        ArgumentNullException.ThrowIfNull(snapshots);
        ArgumentNullException.ThrowIfNull(keyOf);
        ArgumentNullException.ThrowIfNull(cover);

        var merged = new List<T>(reports);
        var reportsByKey = Enumerable.Range(0, reports.Count).ToLookup(i => keyOf(reports[i]));
        foreach (var snapshot in snapshots)
        {
            var key = keyOf(snapshot);
            if (!reportsByKey.Contains(key))
                merged.Add(snapshot);
            foreach (var i in reportsByKey[key])
                merged[i] = cover(merged[i], snapshot);
        }

        return merged;
    }

    /// <summary>The longest wait of one pair of sessions. A snapshot gives way to a report of the same wait, which carries the XML, and the
    /// report then shows the longer time. Two rows are the same wait when the times they cover overlap: a pair can block twice in a window.</summary>
    public static T LongestWait<T>(
        IEnumerable<T> waits, Func<T, bool> isReport, Func<T, DateTime> eventTime, Func<T, long> waitMs, Func<T, long, T> withWait)
    {
        ArgumentNullException.ThrowIfNull(waits);
        ArgumentNullException.ThrowIfNull(isReport);
        ArgumentNullException.ThrowIfNull(eventTime);
        ArgumentNullException.ThrowIfNull(waitMs);
        ArgumentNullException.ThrowIfNull(withWait);

        var longestFirst = waits.OrderByDescending(waitMs).ThenByDescending(isReport).ThenByDescending(eventTime).ToList();
        var longest = longestFirst[0];
        var report = longestFirst.FindIndex(w => isReport(w) && StartOf(w) <= eventTime(longest) && StartOf(longest) <= eventTime(w));
        return report < 0 ? longest : withWait(longestFirst[report], waitMs(longest));

        DateTime StartOf(T wait) => eventTime(wait).AddMilliseconds(-waitMs(wait));
    }

    public static void AppendDmvFallbackRows<TRow>(List<TRow> items, List<TRow> dmvItems, int cap = DefaultCap)
        where TRow : BlockedProcessAlertRow
    {
        if (items is null) throw new ArgumentNullException(nameof(items));
        if (dmvItems is null || dmvItems.Count == 0) return;

        // Dedup: keep all BPR rows; add a DMV row only if no BPR row covers the same (blocked, blocker)
        // SPID within the same minute. BPR is preferred (richer report XML), but the report XML has no head-blocker
        // session facts, so a dropped DMV row hands its facts to the report rows it lost to.
        var seen = new HashSet<(string, int, int, long)>();
        var reportRows = new Dictionary<(string, int, int, long), List<TRow>>();
        foreach (var b in items)
            if (b.EventTime.HasValue)
            {
                var reportKey = PairInMinute(b.SessionScope, b.BlockedSpid, b.BlockingSpid, b.EventTime);
                seen.Add(reportKey);
                if (!reportRows.TryGetValue(reportKey, out var sameKey))
                    reportRows[reportKey] = sameKey = new List<TRow>();
                sameKey.Add(b);
            }

        foreach (var d in dmvItems)
        {
            var key = PairInMinute(d.SessionScope, d.BlockedSpid, d.BlockingSpid, d.EventTime);
            if (seen.Add(key))
                items.Add(d);
            else if (reportRows.TryGetValue(key, out var covering))
                foreach (var report in covering)
                {
                    report.FillHeadEvidenceFrom(d);
                    if (report.NewestSnapshot is not { } kept || d.EventTime > kept.EventTime)
                        report.NewestSnapshot = d;
                }
        }

        // Re-cap to the grid's LIMIT, newest first. OrderByDescending is stable, so BPR rows (added
        // first) win ties over DMV rows at the same event time — matching the Dashboard grid.
        var merged = items.OrderByDescending(i => i.EventTime ?? DateTime.MinValue).Take(cap).ToList();
        items.Clear();
        items.AddRange(merged);
    }
}
