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
    /// Callers look up the original full row by <see cref="BlockingChainRead.Key"/>. <c>HasRequest</c> is false for a head with no row in its
    /// snapshot: a session that holds its locks in an open transaction and runs nothing (#13459).
    /// </summary>
    public sealed record HeadBlockerInfo(
        DateTime CollectionTime,
        int SessionId,
        int BlockedSessionCount,
        string BlockingPath,
        bool HasRequest = true
    )
    {
        /// <summary>The database a head belongs to on Azure SQL Database, empty on every other engine (#13661).</summary>
        public string DatabaseName { get; init; } = "";

        /// <summary>The status a head without a row is shown with. -2 and -3 are lock holders that are no session.</summary>
        public string StatusWithoutRequest => LockHolderName(SessionId) ?? NoRequestStatus;
    }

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
        /// <summary>What a session id is unique in beside its snapshot: the database on Azure SQL Database, else empty (#13661).</summary>
        public string SessionScope { get; init; } = "";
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

        /// <summary>The waiting requests of the snapshots the heads come from. <c>WaiterCount</c> counts the whole range.</summary>
        public int WalkedWaiterCount => Rows.Count(r => r.IsWaiter);

        private bool Scoped { get; } = Rows.Any(r => r.SessionScope.Length > 0);

        /// <summary>The key of a head and of its stored rows. The database counts on Azure SQL Database only (#13661).</summary>
        public (DateTime, int, string) Key(DateTime collectionTime, int sessionId, string? databaseName) =>
            (collectionTime, sessionId, Scoped ? databaseName ?? "" : "");

        /// <summary>The stored rows of the shown heads' sessions, every request of them, with the first and last snapshot that holds one.</summary>
        public (long[] Keys, DateTime First, DateTime Last) ShownRows()
        {
            var shown = ShownHeads.Select(h => (h.CollectionTime, h.SessionId, h.DatabaseName)).ToHashSet();
            var rows = Rows.Where(r => shown.Contains((r.CollectionTime, r.SessionId, r.SessionScope))).ToList();
            return rows.Count == 0 ? ([], default, default)
                : (rows.Select(r => r.RowKey).Distinct().ToArray(), rows.Min(r => r.CollectionTime), rows.Max(r => r.CollectionTime));
        }

        /// <summary>What the caps left out, or an empty text.</summary>
        public string CutText(string lead = "showing")
        {
            var parts = new List<string>(2);
            if (SnapshotCount > ChainSnapshotCap)
                parts.Add(string.Create(CultureInfo.InvariantCulture, $"blocking chains read from the {ChainSnapshotCap:N0} snapshots with the most waiting requests of {SnapshotCount:N0}, so {SnapshotCount - ChainSnapshotCap:N0} {CountText.WasOrWere(SnapshotCount - ChainSnapshotCap)} left out"));
            if (Heads.Count > HeadBlockerCap)
                parts.Add(string.Create(CultureInfo.InvariantCulture, $"{lead} the {HeadBlockerCap:N0} head blockers with the most blocked sessions of {Heads.Count:N0}"));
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
    /// waiters only, never the chain above them. <paramref name="sessionScope"/> gives, for a table prefix, the text a session id is unique in
    /// beside its snapshot (#13661). Narrow columns only: the caller reads the heads' full rows by collection_id.
    /// </summary>
    public static string BlockingChainSql(string waiterFilter, Func<string, string> sessionScope) => $"""
        WITH blocked AS MATERIALIZED (
            SELECT
                w.collection_time,
                w.session_id,
                w.request_id,
                {sessionScope("w.")} AS session_scope,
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
            (SELECT COUNT(*) FROM blocked WHERE is_waiter) AS waiter_count,
            r.session_scope
        FROM (
            SELECT * FROM chain
            UNION ALL
            SELECT
                w.collection_time,
                w.session_id,
                w.request_id,
                {sessionScope("w.")} AS session_scope,
                0 AS blocking_session_id,
                w.collection_id,
                FALSE AS is_waiter
            FROM query_snapshots AS w
            WHERE w.server_id = $1
            AND   w.collection_time > $2
            AND   w.collection_time <= $3
            AND   w.collection_time >= (SELECT MIN(collection_time) FROM picked)
            AND   COALESCE(w.blocking_session_id, 0) = 0
            AND   (w.collection_time, w.session_id, {sessionScope("w.")}) IN (SELECT collection_time, blocking_session_id, session_scope FROM chain)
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

    /// <summary>The cut of a read that keeps the highest <paramref name="kept"/> rows by the drill-down's figure, or an empty text.
    /// <paramref name="lead"/> is "ranked from" where the answer can be a shorter page of them.</summary>
    public static string RankedCutText(string sortProperty, long kept, long total, string lead = "showing")
    {
        if (kept >= total) return "";
        var figure = sortProperty switch
        {
            "CpuTimeMs" => "CPU",
            "Reads" => "reads",
            "Writes" => "writes",
            "Dop" => "DOP",
            "GrantedQueryMemoryGb" => "granted memory",
            _ => "wait time",
        };
        return string.Create(CultureInfo.InvariantCulture, $"{lead} the {kept:N0} rows with the highest {figure} of {total:N0}");
    }

    /// <summary>#13833: a lock wait's description where no chain was found, so the rows are the waiters.</summary>
    public const string NoChainDescription = "Lock contention";

    /// <summary>The line over the drill-down's grid. Only a wait that is picked by its type says the queries experience it (#13833).</summary>
    public static string HeaderText(string waitType, WaitCategory category) => category switch
    {
        WaitCategory.Correlated => $"Queries active during {waitType} spike",
        WaitCategory.Uncapturable => $"Queries active during {waitType} waits",
        WaitCategory.Chain => $"Blocking behind {waitType} waits",
        _ => $"Queries experiencing {waitType}",
    };

    /// <summary>The window's banner: what the summary line above it does not say (#13833). Empty for a filtered wait.</summary>
    public static string BannerText(string waitType, WaitCategory category) => category switch
    {
        WaitCategory.Correlated => $"The rows are not picked by wait type, so a row here may not have waited on {waitType}.",
        WaitCategory.Uncapturable => $"{waitType} waiters may not appear in snapshots.",
        WaitCategory.Chain => $"The cause of a {waitType} wait is the session at the head of its blocking chain.",
        _ => "",
    };

    /// <summary>The description as a sentence for get_active_queries, which has no banner and so carries the snapshot caveat.</summary>
    public static string AnswerText(string description, WaitCategory category) =>
        description.Replace(" \u2014 showing ", ": ").Replace(" \u2014 ", ": ") + "."
        + (category == WaitCategory.Uncapturable ? " Sessions that wait for a worker thread may not appear in snapshots." : "");

    public static WaitClassification Classify(string waitType)
    {
        if (string.IsNullOrEmpty(waitType))
            return new WaitClassification(WaitCategory.Filtered, "WaitTimeMs", "Unknown");

        return waitType switch
        {
            "SOS_SCHEDULER_YIELD" =>
                new(WaitCategory.Correlated, "CpuTimeMs", "CPU pressure — queries active during this period, whatever they wait on, highest CPU first"),
            "WRITELOG" =>
                new(WaitCategory.Correlated, "Writes", "Transaction log writes — queries active during this period, whatever they wait on, highest writes first"),
            "CXPACKET" or "CXCONSUMER" =>
                new(WaitCategory.Correlated, "Dop", "Parallelism — queries active during this period, whatever they wait on, highest DOP first"),
            "RESOURCE_SEMAPHORE" or "RESOURCE_SEMAPHORE_QUERY_COMPILE" =>
                new(WaitCategory.Correlated, "GrantedQueryMemoryGb", "Memory grant pressure — queries active during this period, whatever they wait on, highest granted memory first"),
            "THREADPOOL" =>
                new(WaitCategory.Uncapturable, "CpuTimeMs", "Thread pool starvation — queries active during this period, whatever they wait on, highest CPU first"),
            "LATCH_EX" or "LATCH_UP" =>
                new(WaitCategory.Correlated, "CpuTimeMs", "Latch contention — queries active during this period, whatever they wait on, highest CPU first"),
            _ when waitType.StartsWith("PAGEIOLATCH_", StringComparison.OrdinalIgnoreCase) =>
                new(WaitCategory.Correlated, "Reads", "Disk I/O — queries active during this period, whatever they wait on, highest reads first"),
            _ when waitType.StartsWith("LCK_M_", StringComparison.OrdinalIgnoreCase) =>
                new(WaitCategory.Chain, "", "Lock contention — showing head blockers"),
            _ =>
                new(WaitCategory.Filtered, "WaitTimeMs", "Filtered by wait type")
        };
    }

    /// <summary>
    /// #13662: the wait type when a drill-down on it lists the requests that wait on it, else null. The other kinds list every query of the
    /// window or the head blockers, so naming them as a filter does not reach a row of that wait.
    /// </summary>
    public static string? ListedByItsWait(string? waitType) =>
        !string.IsNullOrEmpty(waitType) && Classify(waitType.ToUpperInvariant()).Category == WaitCategory.Filtered ? waitType : null;

    /// <summary>
    /// Walks blocking chains to find head blockers. Returns lightweight HeadBlockerInfo records, so callers look up the
    /// full rows by <see cref="BlockingChainRead.Key"/>. A chain stays inside one <see cref="SnapshotInfo.SessionScope"/>. A session can have several requests in one snapshot (MARS), and is blocked when one
    /// of them is. Each snapshot in <paramref name="allSnapshots"/> has to be complete: a blocker with no row in it is taken as a session that runs nothing.
    /// </summary>
    public static List<HeadBlockerInfo> WalkBlockingChains(
        IEnumerable<SnapshotInfo> waiters,
        IEnumerable<SnapshotInfo> allSnapshots)
    {
        var byTime = allSnapshots.ToLookup(s => (s.CollectionTime, s.SessionScope));
        var blockedByHead = new Dictionary<(DateTime Time, int SessionId, string Scope), HashSet<int>>();
        var withRequest = new HashSet<(DateTime, int, string)>();

        foreach (var snapshot in waiters.GroupBy(w => (w.CollectionTime, w.SessionScope)))
        {
            var requests = byTime[snapshot.Key].ToList();
            if (requests.Count == 0)
                continue;

            withRequest.UnionWith(requests.Select(r => (r.CollectionTime, r.SessionId, r.SessionScope)));
            var headsBySession = HeadsBySession(requests);
            foreach (var waiter in snapshot)
            {
                if (BlockerOf(waiter) is not int blocker || !headsBySession.TryGetValue(blocker, out var heads))
                    continue;

                foreach (var head in heads)
                {
                    if (!blockedByHead.TryGetValue((snapshot.Key.CollectionTime, head, snapshot.Key.SessionScope), out var blocked))
                        blockedByHead[(snapshot.Key.CollectionTime, head, snapshot.Key.SessionScope)] = blocked = new HashSet<int>();
                    blocked.Add(waiter.SessionId);
                }
            }
        }

        return blockedByHead
            .Select(hb =>
            {
                var hasRequest = withRequest.Contains(hb.Key);
                var count = CountText.Plural(hb.Value.Count, "session");
                return new HeadBlockerInfo(
                    hb.Key.Time,
                    hb.Key.SessionId,
                    hb.Value.Count,
                    LockHolderName(hb.Key.SessionId) is { } holder
                        ? $"{char.ToUpperInvariant(holder[0])}{holder[1..]} blocking {count}"
                        : $"Head SPID {hb.Key.SessionId} blocking {count}" + (hasRequest ? "" : $" ({NoRequestStatus})"),
                    hasRequest) { DatabaseName = hb.Key.Scope };
            })
            .OrderByDescending(r => r.BlockedSessionCount)
            .ThenByDescending(r => r.CollectionTime)
            .ThenBy(r => r.SessionId)
            .ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>
    /// For each session of one snapshot and scope, the sessions at the top of its chain, itself when nothing blocks it. More than one when two requests
    /// of a session wait on different blockers. Each head is walked down once, so a queue of any length costs one pass, and a cycle with no
    /// way out has no head: a blocked session is never one.
    /// </summary>
    private static Dictionary<int, List<int>> HeadsBySession(List<SnapshotInfo> requests)
    {
        var edges = requests
            .Select(r => (r.SessionId, Blocker: BlockerOf(r)))
            .Where(e => e.Blocker != null)
            .Select(e => (e.SessionId, Blocker: e.Blocker!.Value))
            .Distinct()
            .ToList();
        var blockedSessions = edges.Select(e => e.SessionId).ToHashSet();
        var waitingOn = edges.ToLookup(e => e.Blocker, e => e.SessionId);

        var headsBySession = new Dictionary<int, List<int>>();
        foreach (var head in edges.Select(e => e.Blocker).Distinct().Where(b => !blockedSessions.Contains(b)))
        {
            var visited = new HashSet<int> { head };
            var pending = new Queue<int>([head]);
            while (pending.TryDequeue(out var session))
            {
                if (!headsBySession.TryGetValue(session, out var heads))
                    headsBySession[session] = heads = new List<int>();
                heads.Add(head);
                foreach (var next in waitingOn[session].Where(visited.Add))
                    pending.Enqueue(next);
            }
        }

        return headsBySession;
    }

    /// <summary>The other session a request waits on, or null. -2 and -3 hold locks too (<see cref="LockHolderName"/>). The other negative ids
    /// name no lock holder.</summary>
    private static int? BlockerOf(SnapshotInfo request) =>
        request.BlockingSessionId != request.SessionId && request.BlockingSessionId is (> 0 or -2 or -3) ? request.BlockingSessionId : null;

    private static string? LockHolderName(int sessionId) => sessionId switch
    {
        -2 => "orphaned distributed transaction",
        -3 => "deferred recovery transaction",
        _ => null,
    };
}
