using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The sets of backends that block each other in one capture: the strongly connected components of the waits-for graph, plus a
/// backend waiting on itself. Linear in the pairs, and without recursion, so a long queue never depends on the thread's stack.
/// </summary>
internal static class PgBlockingCycleFinder
{
    /// <summary>One distinct pair. A null blocker is on no cycle but its waiter's names still count.</summary>
    internal readonly record struct Edge(
        int Blocked, int? Blocking, string? Database = null, long DatabaseRank = 0, string? Application = null, long ApplicationRank = 0);

    /// <summary>Each set's pids ascending, sets ordered by their lowest pid.</summary>
    internal static List<int[]> FindSets(IReadOnlyList<Edge> edges)
    {
        var waitsFor = new Dictionary<int, List<int>>();
        var waitsOnSelf = new HashSet<int>();
        foreach (var edge in edges)
        {
            if (edge.Blocking is not { } blocking)
            {
                continue;
            }

            if (blocking == edge.Blocked)
            {
                waitsOnSelf.Add(blocking);
            }

            Add(waitsFor, edge.Blocked, blocking);
        }

        /* Tarjan's method, with its call stack held in "calls". */
        var sets = new List<int[]>();
        var index = new Dictionary<int, int>();
        var low = new Dictionary<int, int>();
        var open = new Stack<int>();
        var isOpen = new HashSet<int>();
        var calls = new Stack<(int Pid, int Next)>();

        void Visit(int pid)
        {
            low[pid] = index[pid] = index.Count;
            open.Push(pid);
            isOpen.Add(pid);
            calls.Push((pid, 0));
        }

        foreach (var first in waitsFor.Keys)
        {
            if (index.ContainsKey(first))
            {
                continue;
            }

            Visit(first);
            while (calls.Count > 0)
            {
                var (pid, next) = calls.Pop();
                if (waitsFor.TryGetValue(pid, out var blockers) && next < blockers.Count)
                {
                    calls.Push((pid, next + 1));
                    var blocker = blockers[next];
                    if (!index.TryGetValue(blocker, out var reached))
                    {
                        Visit(blocker);
                    }
                    else if (isOpen.Contains(blocker))
                    {
                        low[pid] = Math.Min(low[pid], reached);
                    }

                    continue;
                }

                if (calls.Count > 0)
                {
                    var caller = calls.Peek().Pid;
                    low[caller] = Math.Min(low[caller], low[pid]);
                }

                if (low[pid] != index[pid])
                {
                    continue;
                }

                var members = new List<int>();
                int member;
                do
                {
                    member = open.Pop();
                    isOpen.Remove(member);
                    members.Add(member);
                }
                while (member != pid);

                if (members.Count > 1 || waitsOnSelf.Contains(pid))
                {
                    members.Sort();
                    sets.Add(members.ToArray());
                }
            }
        }

        sets.Sort((a, b) => a[0].CompareTo(b[0]));
        return sets;
    }

    /// <summary>
    /// Appends one row per set of the capture until <paramref name="rows"/> holds <paramref name="limit"/>. Behind a set is
    /// every backend that waits on a member, directly or through others, without being a member.
    /// </summary>
    internal static void AddRows(
        List<DarlingPgBlockingReader.PgBlockingCycleRow> rows, DateTime capturedAt, IReadOnlyList<Edge> edges, int limit)
    {
        var sets = FindSets(edges);
        if (sets.Count == 0)
        {
            return;
        }

        var waitersOn = new Dictionary<int, List<int>>();
        var waits = new Dictionary<int, List<Edge>>();
        foreach (var edge in edges)
        {
            Add(waits, edge.Blocked, edge);
            if (edge.Blocking is { } blocking)
            {
                Add(waitersOn, blocking, edge.Blocked);
            }
        }

        foreach (var members in sets)
        {
            if (rows.Count >= limit)
            {
                return;
            }

            var inSet = new HashSet<int>(members);
            var behind = new HashSet<int>();
            var queue = new Queue<int>(members);
            while (queue.Count > 0)
            {
                if (!waitersOn.TryGetValue(queue.Dequeue(), out var waiters))
                {
                    continue;
                }

                foreach (var waiter in waiters)
                {
                    if (!inSet.Contains(waiter) && behind.Add(waiter))
                    {
                        queue.Enqueue(waiter);
                    }
                }
            }

            var own = members.SelectMany(member => waits[member]).ToList();
            rows.Add(new DarlingPgBlockingReader.PgBlockingCycleRow(
                capturedAt,
                members.Length,
                members,
                own.Where(e => e.Database is not null).OrderBy(e => e.DatabaseRank).Select(e => e.Database).FirstOrDefault(),
                own.Where(e => e.Application is not null).OrderBy(e => e.ApplicationRank).Select(e => e.Application).FirstOrDefault(),
                behind.Count,
                behind.Order().ToArray()));
        }
    }

    private static void Add<T>(Dictionary<int, List<T>> map, int key, T value)
    {
        if (!map.TryGetValue(key, out var list))
        {
            map[key] = list = new List<T>();
        }

        list.Add(value);
    }
}
