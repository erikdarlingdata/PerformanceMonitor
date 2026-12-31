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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12276: rebuilds one capture's blocking trees from its stored (blocked, blocking) pid pairs. Pure.
/// <para>A pid is drawn once, under the first blocker that reaches it: drawing a waiter under both its blockers would make the
/// node count exponential on a lattice. Each cycle is one <see cref="PgBlockingTreeNode"/> of kind <c>cycle</c> holding its
/// members, never entered by the walk, with sessions queued behind it hung under it.</para>
/// </summary>
public static class PgBlockingTreeBuilder
{
    /// <summary>The deepest level drawn (the root is level 1), the same cap the chain read walks to.</summary>
    public const int DepthLimit = 32;

    /// <summary>One stored pair of one capture. The blocker side is nullable text and numbers as stored: a blocker that had already
    /// left <c>pg_stat_activity</c> has backend id 0 and no state.</summary>
    public sealed record Edge(
        int BlockedPid, long BlockedBackendId, string? BlockedState, string? BlockedQuery, long? BlockedXactMs,
        string? BlockedWaitEventType, string? BlockedWaitEvent, long? BlockedQueryMs,
        int BlockingPid, long BlockingBackendId, string? BlockingState, string? BlockingQuery, long? BlockingXactMs,
        PgBlockingLock? BlockedLock = null);

    /// <summary>The lock a blocked backend waited for when the collector read it (#12276, V391): its type and mode, the relation oid and, when the
    /// lock's database was the one the collector was connected to, the relation name. A transaction id wait has a type and a mode and no relation.</summary>
    public sealed record PgBlockingLock(string? Type, string? Mode, long? RelationOid, string? RelationName)
    {
        /// <summary>Whether the collector stored a lock at all: false for a row from before V391 and for a waiter with no ungranted lock row.</summary>
        public bool IsCaptured => Type is not null || Mode is not null;
    }

    public sealed record PgBlockingTreeNode(
        string Kind,
        string? BackendId,
        int Pid,
        string? State,
        string? Query,
        long? XactAgeMs,
        string? WaitEvent,
        long? WaitAgeMs,
        IReadOnlyList<PgBlockingTreeNode> Members,
        IReadOnlyList<PgBlockingTreeNode> Children,
        PgBlockingLock? Lock = null);

    public sealed record PgBlockingTree(IReadOnlyList<PgBlockingTreeNode> Roots, bool Truncated);

    public const string SessionKind = "session";
    public const string CycleKind = "cycle";

    /// <summary>The state shown for blocker pid 0: <c>pg_blocking_pids()</c> gives 0 for a prepared transaction, which has no session (#13449).</summary>
    public const string PreparedTransactionState = "prepared transaction";

    /// <summary>What ends a prepared transaction, for every reader of a blocking chain.</summary>
    public const string PreparedTransactionAction = "Find it in pg_prepared_xacts, then run COMMIT PREPARED or ROLLBACK PREPARED.";

    /// <summary>The blocker's stored state, or <see cref="PreparedTransactionState"/> for pid 0. A gone session keeps its null.</summary>
    public static string? BlockerState(int pid, string? storedState) => pid == 0 ? PreparedTransactionState : storedState;

    private sealed record Info(
        string? BackendId, string? State, string? Query, long? XactAgeMs, string? WaitEvent, long? WaitAgeMs, PgBlockingLock? Lock = null);

    public static PgBlockingTree Build(IReadOnlyCollection<Edge> edges)
    {
        ArgumentNullException.ThrowIfNull(edges);

        var blockedBy = new Dictionary<int, SortedSet<int>>();   // blocker -> the pids it blocks
        var blockedPids = new HashSet<int>();
        var info = new Dictionary<int, Info>();
        var blockedSideSeen = new HashSet<int>();

        foreach (var e in edges)
        {
            if (!blockedBy.TryGetValue(e.BlockingPid, out var victims))
            {
                blockedBy[e.BlockingPid] = victims = new SortedSet<int>();
            }

            victims.Add(e.BlockedPid);
            blockedPids.Add(e.BlockedPid);

            /* The blocked side carries the wait, so a pid that is both blocked and blocking keeps the blocked row's figures. */
            if (blockedSideSeen.Add(e.BlockedPid))
            {
                info[e.BlockedPid] = new Info(
                    BackendIdText(e.BlockedBackendId), e.BlockedState, e.BlockedQuery, e.BlockedXactMs,
                    WaitText(e.BlockedWaitEventType, e.BlockedWaitEvent), e.BlockedQueryMs, e.BlockedLock);
            }

            if (!info.ContainsKey(e.BlockingPid))
            {
                info[e.BlockingPid] = new Info(BackendIdText(e.BlockingBackendId), BlockerState(e.BlockingPid, e.BlockingState), e.BlockingQuery, e.BlockingXactMs, null, null);
            }
        }

        var cycles = FindCycles(blockedBy);
        var cycleOf = new Dictionary<int, int[]>();
        foreach (var members in cycles)
        {
            foreach (var pid in members)
            {
                cycleOf[pid] = members;
            }
        }

        var drawn = new HashSet<int>();
        var drawnCycles = new HashSet<int[]>(ReferenceEqualityComparer.Instance);
        var truncated = false;

        PgBlockingTreeNode Session(int pid, int depth)
        {
            drawn.Add(pid);
            return Node(pid, depth);
        }

        PgBlockingTreeNode Node(int pid, int depth)
        {
            var i = info.TryGetValue(pid, out var found) ? found : new Info(null, null, null, null, null, null);
            return new PgBlockingTreeNode(SessionKind, i.BackendId, pid, i.State, i.Query, i.XactAgeMs, i.WaitEvent, i.WaitAgeMs,
                Array.Empty<PgBlockingTreeNode>(), ChildrenOf(new[] { pid }, depth), i.Lock);
        }

        /* The nodes under the given blockers, one level down. A victim that is a cycle member becomes (once) its cycle's node. */
        List<PgBlockingTreeNode> ChildrenOf(IEnumerable<int> blockers, int depth)
        {
            var victims = blockers
                .Where(blockedBy.ContainsKey)
                .SelectMany(b => blockedBy[b])
                .Distinct()
                .OrderBy(p => p)
                .ToList();
            var children = new List<PgBlockingTreeNode>();
            if (victims.Count == 0)
            {
                return children;
            }

            if (depth >= DepthLimit)
            {
                truncated = true;
                return children;
            }

            foreach (var victim in victims)
            {
                if (cycleOf.TryGetValue(victim, out var cycle))
                {
                    if (drawnCycles.Add(cycle))
                    {
                        children.Add(CycleNode(cycle, depth + 1));
                    }

                    continue;
                }

                if (drawn.Contains(victim))
                {
                    continue;
                }

                children.Add(Session(victim, depth + 1));
            }

            return children;
        }

        PgBlockingTreeNode CycleNode(int[] members, int depth)
        {
            foreach (var pid in members)
            {
                drawn.Add(pid);
            }

            var memberNodes = members.Select(pid =>
            {
                var i = info.TryGetValue(pid, out var found) ? found : new Info(null, null, null, null, null, null);
                return new PgBlockingTreeNode(SessionKind, i.BackendId, pid, i.State, i.Query, i.XactAgeMs, i.WaitEvent, i.WaitAgeMs,
                    Array.Empty<PgBlockingTreeNode>(), Array.Empty<PgBlockingTreeNode>(), i.Lock);
            }).ToList();

            /* Sessions queued behind the cycle but not in it: drawn under the cycle node, never inside it. */
            var behind = new List<PgBlockingTreeNode>();
            var queued = members.SelectMany(m => blockedBy.TryGetValue(m, out var v) ? v : Enumerable.Empty<int>())
                .Where(p => !cycleOf.TryGetValue(p, out var own) || !ReferenceEquals(own, members))
                .Distinct()
                .OrderBy(p => p)
                .ToList();
            if (queued.Count > 0 && depth >= DepthLimit)
            {
                truncated = true;
            }
            else
            {
                foreach (var pid in queued)
                {
                    if (cycleOf.TryGetValue(pid, out var other))
                    {
                        if (drawnCycles.Add(other))
                        {
                            behind.Add(CycleNode(other, depth + 1));
                        }
                    }
                    else if (!drawn.Contains(pid))
                    {
                        behind.Add(Session(pid, depth + 1));
                    }
                }
            }

            return new PgBlockingTreeNode(CycleKind, null, members[0], null, null, null, null, null, memberNodes, behind);
        }

        var roots = new List<PgBlockingTreeNode>();
        foreach (var pid in blockedBy.Keys.Where(p => !blockedPids.Contains(p) && !cycleOf.ContainsKey(p)).OrderBy(p => p))
        {
            roots.Add(Session(pid, 1));
        }

        /* A cycle nothing else leads into has no root by absence: it is a root of its own. Two chained cycles are drawn upstream
           first, so the downstream one hangs under it instead of standing as a root that hides it is queued behind (#12309). */
        var undrawn = cycles.Where(c => !drawnCycles.Contains(c)).OrderBy(c => c[0]).ToList();
        var reach = undrawn.ToDictionary(c => c, c => ReachableFrom(blockedBy, c));
        while (undrawn.Count > 0)
        {
            var next = undrawn.FirstOrDefault(c => !undrawn.Any(o => !ReferenceEquals(o, c) && c.Any(reach[o].Contains))) ?? undrawn[0];
            undrawn.Remove(next);
            if (drawnCycles.Add(next))
            {
                roots.Add(CycleNode(next, 1));
            }

            undrawn.RemoveAll(c => drawnCycles.Contains(c));
        }

        return new PgBlockingTree(roots, truncated);
    }

    /// <summary>Every pid the given blockers reach by following blocker-to-victim edges.</summary>
    private static HashSet<int> ReachableFrom(Dictionary<int, SortedSet<int>> blockedBy, int[] start)
    {
        var seen = new HashSet<int>();
        var queue = new Queue<int>(start);
        while (queue.Count > 0)
        {
            var pid = queue.Dequeue();
            if (!blockedBy.TryGetValue(pid, out var victims))
            {
                continue;
            }

            foreach (var v in victims)
            {
                if (seen.Add(v))
                {
                    queue.Enqueue(v);
                }
            }
        }

        return seen;
    }

    /// <summary>The strongly connected sets of two or more pids (or one pid blocking itself), members ascending, found without recursion.</summary>
    private static List<int[]> FindCycles(Dictionary<int, SortedSet<int>> blockedBy)
    {
        var index = new Dictionary<int, int>();
        var low = new Dictionary<int, int>();
        var onStack = new HashSet<int>();
        var stack = new Stack<int>();
        var result = new List<int[]>();
        var next = 0;

        foreach (var start in blockedBy.Keys.OrderBy(p => p))
        {
            if (index.ContainsKey(start))
            {
                continue;
            }

            var work = new Stack<(int Node, IEnumerator<int> Victims)>();
            index[start] = low[start] = next++;
            stack.Push(start);
            onStack.Add(start);
            work.Push((start, VictimsOf(blockedBy, start).GetEnumerator()));

            while (work.Count > 0)
            {
                var (node, victims) = work.Peek();
                if (victims.MoveNext())
                {
                    var w = victims.Current;
                    if (!index.TryGetValue(w, out var wIndex))
                    {
                        index[w] = low[w] = next++;
                        stack.Push(w);
                        onStack.Add(w);
                        work.Push((w, VictimsOf(blockedBy, w).GetEnumerator()));
                    }
                    else if (onStack.Contains(w))
                    {
                        low[node] = Math.Min(low[node], wIndex);
                    }

                    continue;
                }

                work.Pop();
                if (work.Count > 0)
                {
                    var parent = work.Peek().Node;
                    low[parent] = Math.Min(low[parent], low[node]);
                }

                if (low[node] == index[node])
                {
                    var members = new List<int>();
                    int member;
                    do
                    {
                        member = stack.Pop();
                        onStack.Remove(member);
                        members.Add(member);
                    }
                    while (member != node);

                    var selfBlocking = members.Count == 1 && blockedBy.TryGetValue(node, out var own) && own.Contains(node);
                    if (members.Count > 1 || selfBlocking)
                    {
                        members.Sort();
                        result.Add(members.ToArray());
                    }
                }
            }
        }

        return result;
    }

    private static SortedSet<int> VictimsOf(Dictionary<int, SortedSet<int>> blockedBy, int pid) =>
        blockedBy.TryGetValue(pid, out var victims) ? victims : new SortedSet<int>();

    /// <summary>The collector's vanished-blocker sentinel (0) is an unknown id, not a backend.</summary>
    private static string? BackendIdText(long id) => id <= 0 ? null : id.ToString(System.Globalization.CultureInfo.InvariantCulture);

    private static string? WaitText(string? type, string? name) =>
        string.IsNullOrEmpty(type) ? (string.IsNullOrEmpty(name) ? null : name)
        : string.IsNullOrEmpty(name) ? type
        : type + ": " + name;
}
