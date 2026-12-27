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

namespace PerformanceMonitor.Common;

/// <summary>
/// Classifies wait types for drill-down behavior and walks blocking chains
/// to find head blockers. Used by WaitDrillDownWindow.
/// </summary>
public static class WaitDrillDownHelper
{
    public enum WaitCategory
    {
        /// <summary>Wait is too brief to appear in snapshots. Show all queries sorted by correlated metric.</summary>
        Correlated,
        /// <summary>Walk blocking chain to find head blockers (LCK_M_*).</summary>
        Chain,
        /// <summary>Sessions may lack worker threads, unlikely to appear in snapshots.</summary>
        Uncapturable,
        /// <summary>Attempt direct wait_type filter; may return empty for brief waits.</summary>
        Filtered
    }

    public sealed record WaitClassification(
        WaitCategory Category,
        string SortProperty,
        string Description
    );

    /// <summary>
    /// Lightweight result from the chain walker — just the head blocker identity and blocked count.
    /// Callers look up the original full row by (CollectionTime, SessionId). <c>HasRequest</c> is false for a head with no row in its
    /// snapshot: a session that holds its locks in an open transaction and runs nothing (#13459).
    /// </summary>
    public sealed record HeadBlockerInfo(
        DateTime CollectionTime,
        int SessionId,
        int BlockedSessionCount,
        string BlockingPath,
        bool HasRequest = true
    );

    public sealed record SnapshotInfo
    {
        public int SessionId { get; init; }
        public int BlockingSessionId { get; init; }
        public DateTime CollectionTime { get; init; }
        public string DatabaseName { get; init; } = "";
        public string Status { get; init; } = "";
        public string QueryText { get; init; } = "";
        public string? WaitType { get; init; }
        public long WaitTimeMs { get; init; }
        public long CpuTimeMs { get; init; }
        public long Reads { get; init; }
        public long Writes { get; init; }
        public long LogicalReads { get; init; }
        /// <summary>The stored row's collection_id, by which a caller reads the full row.</summary>
        public long RowKey { get; init; }
        /// <summary>The request waits on the drill-down's own wait type.</summary>
        public bool IsWaiter { get; init; }
    }

    /// <summary>The blocking rows of the snapshots <see cref="BlockingChainSql"/> picked, with the range's own counts (#13459).</summary>
    public sealed record BlockingChainRead(List<SnapshotInfo> Rows, long SnapshotCount, long WaiterCount)
    {
        public List<HeadBlockerInfo> Heads { get; } = WalkBlockingChains(Rows.Where(r => r.IsWaiter), Rows);

        /// <summary>The heads a drill-down shows, those with the most blocked sessions first.</summary>
        public List<HeadBlockerInfo> ShownHeads => Heads.Take(HeadBlockerCap).ToList();

        /// <summary>The stored rows of the shown heads' sessions, every request of them.</summary>
        public long[] ShownRowKeys()
        {
            var shown = ShownHeads.Select(h => (h.CollectionTime, h.SessionId)).ToHashSet();
            return Rows.Where(r => shown.Contains((r.CollectionTime, r.SessionId))).Select(r => r.RowKey).Distinct().ToArray();
        }

        /// <summary>What the caps left out, or an empty text.</summary>
        public string CutText()
        {
            var parts = new List<string>(2);
            if (SnapshotCount > ChainSnapshotCap)
                parts.Add(string.Create(CultureInfo.InvariantCulture, $"blocking chains read from the {ChainSnapshotCap:N0} snapshots with the most waiting requests of {SnapshotCount:N0}"));
            if (Heads.Count > HeadBlockerCap)
                parts.Add(string.Create(CultureInfo.InvariantCulture, $"showing the {HeadBlockerCap:N0} head blockers with the most blocked sessions of {Heads.Count:N0}"));
            return string.Join(", ", parts);
        }
    }

    /// <summary>The snapshots a lock drill-down reads its chains from. Each is read whole, so a chain is never cut in two.</summary>
    public const int ChainSnapshotCap = 500;

    /// <summary>The head blockers a lock drill-down shows.</summary>
    public const int HeadBlockerCap = 1000;

    /// <summary>The status of a head blocker that has no request in the snapshot.</summary>
    public const string NoRequestStatus = "no running request";

    /// <summary>
    /// The blocking rows of the snapshots with waiters, for PostgreSQL and DuckDB alike: every request that is blocked or waits on $4, and the
    /// sessions they name. $1 server, $2/$3 window, $4 wait type. <paramref name="waiterFilter"/> (<c>AND ...</c> over <c>w</c>) narrows the
    /// waiters only, never the chain above them. Narrow columns only: the caller reads the heads' full rows by collection_id.
    /// </summary>
    public static string BlockingChainSql(string waiterFilter) => $"""
        WITH blocked AS MATERIALIZED (
            SELECT
                w.collection_time,
                w.session_id,
                w.request_id,
                COALESCE(w.blocking_session_id, 0) AS blocking_session_id,
                w.collection_id,
                COALESCE(upper(w.wait_type) IN (upper($4), upper($4) || ' ') {waiterFilter}, FALSE) AS is_waiter
            FROM query_snapshots AS w
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
            AND   (w.blocking_session_id <> 0 OR upper(w.wait_type) IN (upper($4), upper($4) || ' '))
        ),
        waiting AS MATERIALIZED (
            SELECT collection_time, COUNT(*) AS waiters
            FROM blocked
            WHERE is_waiter
            GROUP BY collection_time
        ),
        picked AS MATERIALIZED (
            SELECT collection_time
            FROM waiting
            ORDER BY waiters DESC, collection_time DESC
            LIMIT {ChainSnapshotCap}
        ),
        chain AS MATERIALIZED (
            SELECT b.*
            FROM blocked AS b
            WHERE b.collection_time IN (SELECT collection_time FROM picked)
        )
        SELECT
            r.collection_time,
            r.session_id,
            r.request_id,
            r.blocking_session_id,
            r.collection_id,
            r.is_waiter,
            (SELECT COUNT(*) FROM waiting) AS snapshot_count,
            (SELECT COUNT(*) FROM blocked WHERE is_waiter) AS waiter_count
        FROM (
            SELECT * FROM chain
            UNION ALL
            SELECT
                w.collection_time,
                w.session_id,
                w.request_id,
                0 AS blocking_session_id,
                w.collection_id,
                FALSE AS is_waiter
            FROM query_snapshots AS w
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
            AND   w.collection_time >= (SELECT MIN(collection_time) FROM picked)
            AND   COALESCE(w.blocking_session_id, 0) = 0
            AND   (w.collection_time, w.session_id) IN (SELECT collection_time, blocking_session_id FROM chain)
        ) AS r
        """;

    /// <summary>The query_snapshots column behind <see cref="WaitClassification.SortProperty"/>.</summary>
    public static string SortColumn(string sortProperty) => sortProperty switch
    {
        "CpuTimeMs" => "cpu_time_ms",
        "Reads" => "reads",
        "Writes" => "writes",
        "Dop" => "dop",
        "GrantedQueryMemoryGb" => "granted_query_memory_gb",
        _ => "wait_time_ms",
    };

    /// <summary>The cut of a read that keeps the highest <paramref name="shown"/> rows by the drill-down's figure, or an empty text.</summary>
    public static string RankedCutText(string sortProperty, long shown, long total)
    {
        if (shown >= total) return "";
        var figure = sortProperty switch
        {
            "CpuTimeMs" => "CPU",
            "Reads" => "reads",
            "Writes" => "writes",
            "Dop" => "DOP",
            "GrantedQueryMemoryGb" => "granted memory",
            _ => "wait time",
        };
        return string.Create(CultureInfo.InvariantCulture, $"showing the {shown:N0} rows with the highest {figure} of {total:N0}");
    }

    private const int MaxChainDepth = 20;

    public static WaitClassification Classify(string waitType)
    {
        if (string.IsNullOrEmpty(waitType))
            return new WaitClassification(WaitCategory.Filtered, "WaitTimeMs", "Unknown");

        return waitType switch
        {
            "SOS_SCHEDULER_YIELD" =>
                new(WaitCategory.Correlated, "CpuTimeMs", "CPU pressure — showing high-CPU queries active during this period"),
            "WRITELOG" =>
                new(WaitCategory.Correlated, "Writes", "Transaction log writes — showing high-write queries active during this period"),
            "CXPACKET" or "CXCONSUMER" =>
                new(WaitCategory.Correlated, "Dop", "Parallelism — showing parallel queries active during this period"),
            "RESOURCE_SEMAPHORE" or "RESOURCE_SEMAPHORE_QUERY_COMPILE" =>
                new(WaitCategory.Correlated, "GrantedQueryMemoryGb", "Memory grant pressure — showing high-memory queries active during this period"),
            "THREADPOOL" =>
                new(WaitCategory.Uncapturable, "CpuTimeMs", "Thread pool starvation — sessions may not appear in snapshots"),
            "LATCH_EX" or "LATCH_UP" =>
                new(WaitCategory.Correlated, "CpuTimeMs", "Latch contention — showing high-CPU queries active during this period"),
            _ when waitType.StartsWith("PAGEIOLATCH_", StringComparison.OrdinalIgnoreCase) =>
                new(WaitCategory.Correlated, "Reads", "Disk I/O — showing high-read queries active during this period"),
            _ when waitType.StartsWith("LCK_M_", StringComparison.OrdinalIgnoreCase) =>
                new(WaitCategory.Chain, "", "Lock contention — showing head blockers"),
            _ =>
                new(WaitCategory.Filtered, "WaitTimeMs", "Filtered by wait type")
        };
    }

    /// <summary>
    /// Walks blocking chains to find head blockers. Returns lightweight HeadBlockerInfo records, so callers look up the
    /// full rows by (CollectionTime, SessionId). A session can have several requests in one snapshot (MARS), and is blocked when one
    /// of them is. Each snapshot in <paramref name="allSnapshots"/> has to be complete: a blocker with no row in it is taken as a session that runs nothing.
    /// </summary>
    public static List<HeadBlockerInfo> WalkBlockingChains(
        IEnumerable<SnapshotInfo> waiters,
        IEnumerable<SnapshotInfo> allSnapshots)
    {
        var byTime = allSnapshots
            .GroupBy(s => s.CollectionTime)
            .ToDictionary(g => g.Key, g => g.ToLookup(s => s.SessionId));

        var blockedByHead = new Dictionary<(DateTime Time, int SessionId), HashSet<int>>();

        foreach (var waiter in waiters)
        {
            if (!byTime.TryGetValue(waiter.CollectionTime, out var sessionsAtTime))
                continue;

            foreach (var head in FindHeadBlockers(waiter, sessionsAtTime))
            {
                if (!blockedByHead.TryGetValue((waiter.CollectionTime, head), out var blocked))
                    blockedByHead[(waiter.CollectionTime, head)] = blocked = new HashSet<int>();
                blocked.Add(waiter.SessionId);
            }
        }

        return blockedByHead
            .Select(hb =>
            {
                var hasRequest = byTime[hb.Key.Time].Contains(hb.Key.SessionId);
                return new HeadBlockerInfo(
                    hb.Key.Time,
                    hb.Key.SessionId,
                    hb.Value.Count,
                    $"Head SPID {hb.Key.SessionId} blocking {CountText.Plural(hb.Value.Count, "session")}" + (hasRequest ? "" : $" ({NoRequestStatus})"),
                    hasRequest);
            })
            .OrderByDescending(r => r.BlockedSessionCount)
            .ThenByDescending(r => r.CollectionTime)
            .ThenBy(r => r.SessionId)
            .ToList();
    }

    /// <summary>
    /// The sessions at the top of <paramref name="waiter"/>'s chain. More than one when two requests of a session above it wait on different
    /// blockers. None for a request that is not blocked, for a cycle, and past <see cref="MaxChainDepth"/>: a blocked session is never a head.
    /// </summary>
    private static List<int> FindHeadBlockers(SnapshotInfo waiter, ILookup<int, SnapshotInfo> sessionsAtTime)
    {
        var heads = new List<int>();
        var visited = new HashSet<int> { waiter.SessionId };
        var level = BlockersOf([waiter]);

        for (var depth = 0; depth < MaxChainDepth && level.Count > 0; depth++)
        {
            var next = new List<int>();
            foreach (var sessionId in level)
            {
                if (!visited.Add(sessionId)) continue;
                var blockers = BlockersOf(sessionsAtTime[sessionId]);
                if (blockers.Count == 0) heads.Add(sessionId);
                next.AddRange(blockers);
            }

            level = next;
        }

        return heads;
    }

    /// <summary>The other sessions these requests wait on. -2 (an orphaned distributed transaction) and -3 (a deferred recovery) hold locks
    /// too. The other negative ids name no lock holder.</summary>
    private static List<int> BlockersOf(IEnumerable<SnapshotInfo> requests) =>
        requests
            .Where(r => r.BlockingSessionId != r.SessionId && r.BlockingSessionId is (> 0 or -2 or -3))
            .Select(r => r.BlockingSessionId)
            .Distinct()
            .ToList();
}
