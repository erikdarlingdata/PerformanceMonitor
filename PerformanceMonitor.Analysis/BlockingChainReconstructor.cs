/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor analysis engine.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// One blocked/blocker pair from blocked_process_reports — the raw input to reconstruction.
/// </summary>
internal sealed class BlockingPairRow
{
    public DateTime EventTime { get; init; }
    public string DatabaseName { get; init; } = string.Empty;
    public int BlockedSpid { get; init; }
    public DateTime? BlockedTranStarted { get; init; }
    public int BlockingSpid { get; init; }
    public DateTime? BlockingTranStarted { get; init; }
    /// <summary>The blocked-process-report's monitorLoop — the episode (one monitor scan) the row belongs to.
    /// Nullable: a row without one is scoped by its event second when the reconstruction scopes by monitor_loop.</summary>
    public int? MonitorLoop { get; init; }
    /// <summary>Execution-context id of each side; with spid it forms the session identity the reconstruction
    /// keys on (mirrors sp_HumanEventsBlockViewer's spid:ecid). 0 for the common non-parallel case.</summary>
    public int BlockedEcid { get; init; }
    public int BlockingEcid { get; init; }
    public long WaitTimeMs { get; init; }
    public string LockMode { get; init; } = string.Empty;
    public string BlockingStatus { get; init; } = string.Empty;
    public string BlockedSqlText { get; init; } = string.Empty;
    public string BlockingSqlText { get; init; } = string.Empty;
    // Session identity for each side (login / host / client app). Carried so the viewer can show WHO a
    // session is, not just a SPID. Threaded the same way as the SQL text.
    public string BlockedLoginName { get; init; } = string.Empty;
    public string BlockedHostName { get; init; } = string.Empty;
    public string BlockedClientApp { get; init; } = string.Empty;
    // Blocker-side identity is settable (not init) so the Dashboard viewer can enrich it after Read from
    // the correlated activity='blocking' row — its table denormalizes only the blocked side (see Dashboard
    // BlockingPairRowQuery.ReadWithBlockerIdentity). Lite sets all six in its Read object initializer.
    public string BlockingLoginName { get; set; } = string.Empty;
    public string BlockingHostName { get; set; } = string.Empty;
    public string BlockingClientApp { get; set; } = string.Empty;
    /// <summary>The contended object (schema.object where resolvable) — the blocked row's contentious_object.</summary>
    public string ContentiousObject { get; init; } = string.Empty;
    /// <summary>What this row's session ids are unique in beside the scan: its database on Azure SQL Database, where each database
    /// numbers its own sessions, and empty on every other engine (#13667).</summary>
    public string SessionScope { get; init; } = string.Empty;

    /// <summary>This row's <see cref="PairRowKey"/> (#5361).</summary>
    public PairRowKey Key => new(EventTime, BlockedSpid, BlockedEcid, BlockingSpid, BlockingEcid, SessionScope);
}

/// <summary>
/// Stable session identity mirroring sp_HumanEventsBlockViewer: spid:ecid scoped to a monitor_loop (one scan = one
/// episode, #6931). MonitorLoop is null only when the caller does not scope by it. ecid distinguishes parallel workers.
/// Transaction start is not part of the identity: the blocking-process node omits it. Scope is <see cref="BlockingPairRow.SessionScope"/>.
/// </summary>
internal readonly record struct SessionKey(int? MonitorLoop, int Spid, int Ecid, string Scope);

/// <summary>One level (one blocked/blocker edge) of a reconstructed chain, for drill-down.</summary>
internal sealed class ChainLevel
{
    /// <summary>The event time of the pair-row this level was built from (#5361). With the two spid:ecid pairs it is the
    /// level's <see cref="Key"/>: the drill-downs read the pair-rows without statement text and fetch the whole text of
    /// only the levels they show, by this key.</summary>
    public DateTime EventTime { get; init; }
    public int Level { get; init; }
    public int BlockingSpid { get; init; }
    public int BlockingEcid { get; init; }
    /// <summary>Transaction start of the blocking side — display only (sentinel-normalized); not part of the
    /// session identity, which is spid:ecid within monitor_loop.</summary>
    public DateTime? BlockingTranStarted { get; init; }
    public int BlockedSpid { get; init; }
    public int BlockedEcid { get; init; }
    public DateTime? BlockedTranStarted { get; init; }
    public string LockMode { get; init; } = string.Empty;
    public long WaitTimeMs { get; init; }
    public string DatabaseName { get; init; } = string.Empty;
    public string BlockingSqlText { get; init; } = string.Empty;
    public string BlockedSqlText { get; init; } = string.Empty;
    public string BlockedLoginName { get; init; } = string.Empty;
    public string BlockedHostName { get; init; } = string.Empty;
    public string BlockedClientApp { get; init; } = string.Empty;
    public string BlockingLoginName { get; init; } = string.Empty;
    public string BlockingHostName { get; init; } = string.Empty;
    public string BlockingClientApp { get; init; } = string.Empty;
    /// <summary>The contended object for this edge — the blocked side's contentious_object.</summary>
    public string ContentiousObject { get; init; } = string.Empty;

    /// <summary><see cref="BlockingPairRow.SessionScope"/> of the row this level was built from.</summary>
    public string SessionScope { get; init; } = string.Empty;

    /// <summary>The key that finds this level's pair-row again (#5361): the same values as
    /// <see cref="BlockingPairRow.Key"/>, from the row the level was built from.</summary>
    public PairRowKey Key => new(EventTime, BlockedSpid, BlockedEcid, BlockingSpid, BlockingEcid, SessionScope);
}

/// <summary>
/// The event key of one pair-row (#5361): its event time, both sides' spid:ecid and their scope (#13667), a missing spid or ecid read as 0 as
/// <c>Read</c> maps it. The drill-downs fetch statement text by it for the levels they show.
/// </summary>
internal readonly record struct PairRowKey(DateTime EventTime, int BlockedSpid, int BlockedEcid, int BlockingSpid, int BlockingEcid, string Scope);

/// <summary>A single reconstructed blocking chain, rooted at an apex head blocker.</summary>
internal sealed class ReconstructedChain
{
    public int ApexSpid { get; init; }
    public int ApexEcid { get; init; }
    /// <summary>The chain's episode (monitor_loop) when scoped per-scan; null when the reconstruction is not scoped.
    /// All nodes in a scoped chain share it (one report's two sides carry the same monitor_loop).</summary>
    public int? MonitorLoop { get; init; }
    /// <summary><see cref="BlockingPairRow.SessionScope"/>, shared by every session of the chain.</summary>
    public string SessionScope { get; init; } = string.Empty;
    /// <summary>Transaction start of the apex — display only (null for a blocker, which has none).</summary>
    public DateTime? ApexTranStarted { get; init; }
    public bool ApexSleeping { get; init; }
    public int Depth { get; init; }
    public int VictimCount { get; init; }
    public long MaxWaitMs { get; init; }
    public double Magnitude { get; init; }
    /// <summary>The BLOCKING_CHAIN grade for this chain (<see cref="FactScorer.ScoreBlockingChainShape"/>): structure
    /// and the longest wait. <see cref="Magnitude"/> (structure only) keeps ordering <see cref="BlockingReconstruction.Chains"/>
    /// and the viewer tree; the fact's worst-chain pick and both drill-downs rank by this, so they agree.</summary>
    public double Grade { get; init; }
    public IReadOnlyList<ChainLevel> Levels { get; init; } = Array.Empty<ChainLevel>();
}

/// <summary>Result of a reconstruction pass — chains ranked worst-first, plus cap flags.</summary>
internal sealed class BlockingReconstruction
{
    public IReadOnlyList<ReconstructedChain> Chains { get; init; } = Array.Empty<ReconstructedChain>();
    public bool DepthCapped { get; init; }
    public bool TraversalTruncated { get; init; }
    public bool CycleDetected { get; init; }
}

/// <summary>
/// Reconstructs blocking chains (apex head blocker, depth, victim count) from the per-pair blocked_process_reports rows.
/// Pure, so the collector and drill-down collector share it and it is unit-testable.
/// </summary>
internal static class BlockingChainReconstructor
{
    /// <summary>
    /// The blocked-process report emits lasttranstarted="1900-01-01T00:00:00" (parseable, not NULL) for a session with no open
    /// transaction. A transaction start at or before this floor means "no transaction".
    /// </summary>
    private static readonly DateTime SentinelFloor = new(1900, 1, 2);

    // Holds the deduped winning row for an edge, so every per-pair field (wait, lock, SQL, identity) is
    // available when building the ChainLevel without re-listing each one here.
    private sealed record EdgeInfo(BlockingPairRow Row);

    /// <summary>The scope of a row that carries no monitor_loop: its event second, as a negative number the way the
    /// DMV snapshot collector synthesizes its per-cycle loop, so it can never collide with a real (non-negative)
    /// blocked-process-report loop (#6931).</summary>
    private static int SyntheticScope(DateTime eventTime)
    {
        var seconds = (long)(eventTime - new DateTime(2020, 1, 1)).TotalSeconds;
        return -(int)Math.Clamp(seconds, 1, int.MaxValue);
    }

    /// <summary>Builds a session key. MonitorLoop is null only when not scoping by monitor_loop.</summary>
    public static SessionKey MakeKey(int? monitorLoop, int spid, int ecid, string scope) => new(monitorLoop, spid, ecid, scope);

    /// <summary>
    /// The <see cref="BlockingPairRow.SessionScope"/> of a clicked session in <paramref name="databaseName"/>, for
    /// <see cref="FindChainForSession"/>. Only an Azure SQL Database's rows carry a scope, so the rows tell the engine. Null stays null.
    /// </summary>
    public static string? ScopeOf(IReadOnlyList<BlockingPairRow> rows, string? databaseName) =>
        databaseName is null ? null
        : rows.Any(r => r.SessionScope.Length > 0) ? databaseName
        : string.Empty;

    /// <summary>Normalizes the 1900-01-01 sentinel to NULL for display tran values.</summary>
    private static DateTime? NormalizeTran(DateTime? tranStarted) =>
        tranStarted.HasValue && tranStarted.Value > SentinelFloor ? tranStarted : null;

    /// <summary>
    /// Finds the single reconstructed chain that contains the clicked session, matched by spid:ecid within its episode
    /// (monitor_loop). When the monitor_loop is unavailable (a lead-blocker grid row) it falls back to a loop-agnostic
    /// spid:ecid match, which still lands on the right chain because the window is tight. Null when no chain holds the
    /// session. A given <paramref name="scope"/> (<see cref="ScopeOf"/>) must match, null matches any.
    /// </summary>
    public static ReconstructedChain? FindChainForSession(
        BlockingReconstruction reconstruction, int? monitorLoop, int spid, int ecid, string? scope = null)
    {
        var chains = reconstruction.Chains.Where(c => scope is null || c.SessionScope == scope).ToList();

        foreach (var chain in chains)
            if ((!monitorLoop.HasValue || chain.MonitorLoop == monitorLoop) &&
                ChainContainsSpidEcid(chain, spid, ecid))
                return chain;

        if (monitorLoop.HasValue)
            foreach (var chain in chains)
                if (ChainContainsSpidEcid(chain, spid, ecid))
                    return chain;

        return null;
    }

    /// <summary>True if the session (spid:ecid) appears anywhere in the chain — apex, a blocker, or a victim.</summary>
    private static bool ChainContainsSpidEcid(ReconstructedChain chain, int spid, int ecid)
    {
        if (chain.ApexSpid == spid && chain.ApexEcid == ecid)
            return true;

        foreach (var l in chain.Levels)
        {
            if (l.BlockingSpid == spid && l.BlockingEcid == ecid) return true;
            if (l.BlockedSpid == spid && l.BlockedEcid == ecid) return true;
        }

        return false;
    }

    public static BlockingReconstruction Reconstruct(
        IEnumerable<BlockingPairRow> rows, int maxDepth, int maxPairs, int stepBudget, bool scopeByMonitorLoop)
    {
        var pairs = rows.Take(maxPairs).ToList();
        if (pairs.Count == 0)
            return new BlockingReconstruction();

        // Directed graph: blocker -> blocked. Edges deduped by max wait time (a pair
        // re-fires every few seconds with a growing wait), keeping the worst row's detail.
        var adjacency = new Dictionary<SessionKey, Dictionary<SessionKey, EdgeInfo>>();
        var allNodes = new HashSet<SessionKey>();
        var blockedNodes = new HashSet<SessionKey>();
        var sleepingBlockers = new HashSet<SessionKey>();

        foreach (var row in pairs)
        {
            // #6645: a parallel query's threads write reports with blocked spid = blocking spid (different ecid).
            // That is the query waiting on itself, not blocking: make no node, so no edge or cycle either.
            if (row.BlockingSpid == row.BlockedSpid)
                continue;

            // #6931: every caller scopes per scan (monitor_loop). Over a window of hours SQL Server reuses spid
            // numbers for unrelated sessions, so keying on spid:ecid alone linked sessions from different minutes
            // into chains and cycles that never existed. A scan lists every session blocked at that moment, so its
            // depth and victim count are the real ones. A row with no monitor_loop is scoped by its own event second.
            int? loop = scopeByMonitorLoop ? row.MonitorLoop ?? SyntheticScope(row.EventTime) : null;
            var blocker = MakeKey(loop, row.BlockingSpid, row.BlockingEcid, row.SessionScope);
            var blocked = MakeKey(loop, row.BlockedSpid, row.BlockedEcid, row.SessionScope);

            allNodes.Add(blocker);
            allNodes.Add(blocked);
            blockedNodes.Add(blocked);

            if (string.Equals(row.BlockingStatus, "sleeping", StringComparison.OrdinalIgnoreCase))
                sleepingBlockers.Add(blocker);

            if (blocker.Equals(blocked))
                continue; // a session cannot block itself — guard against degenerate data

            if (!adjacency.TryGetValue(blocker, out var dests))
                adjacency[blocker] = dests = new Dictionary<SessionKey, EdgeInfo>();

            if (!dests.TryGetValue(blocked, out var existing) || row.WaitTimeMs > existing.Row.WaitTimeMs)
            {
                dests[blocked] = new EdgeInfo(row);
            }
        }

        var cycleDetected = HasCycle(allNodes, adjacency);

        // Roots: apexes (blockers that are never blocked). Subgraphs that are pure cycles
        // have no apex — give each a fallback root so the chain is not silently dropped.
        var roots = allNodes.Where(n => adjacency.ContainsKey(n) && !blockedNodes.Contains(n)).ToList();
        AddFallbackRoots(roots, allNodes, blockedNodes, adjacency);

        var depthCapped = false;
        var truncated = false;
        var depthMemo = new Dictionary<SessionKey, int>();

        var chains = new List<ReconstructedChain>(roots.Count);
        foreach (var root in roots)
        {
            // #6931: each root gets its own budgets, one for the depth search and one for the walk. A shared budget
            // let the first root on a cyclic graph use it all, so every later chain walked zero steps and
            // reported 0 victims and 0 ms. A cut search still sets TraversalTruncated.
            var depthSteps = stepBudget;
            var walkSteps = stepBudget;
            var depth = LongestDepth(root, adjacency, maxDepth, !cycleDetected, depthMemo,
                new HashSet<SessionKey>(), ref depthSteps, ref depthCapped, ref truncated);
            var (victimCount, maxWait, levels) = WalkChain(root, adjacency, ref walkSteps, ref truncated);

            var magnitude = Math.Max(
                FactScorer.ApplyThresholdFormula(depth, 3, 8),
                FactScorer.ApplyThresholdFormula(victimCount, 5, 25));

            // Apex display tran comes from its first outgoing edge's blocking side (the apex never appears as a
            // blocked row); a blocker has no tran on Dashboard (null) but Lite carries it.
            var apexTran = adjacency.TryGetValue(root, out var apexDests) && apexDests.Count > 0
                ? NormalizeTran(apexDests.Values.First().Row.BlockingTranStarted)
                : null;

            chains.Add(new ReconstructedChain
            {
                ApexSpid = root.Spid,
                ApexEcid = root.Ecid,
                MonitorLoop = root.MonitorLoop,
                SessionScope = root.Scope,
                ApexTranStarted = apexTran,
                ApexSleeping = sleepingBlockers.Contains(root),
                Depth = depth,
                VictimCount = victimCount,
                MaxWaitMs = maxWait,
                Magnitude = magnitude,
                Grade = FactScorer.ScoreBlockingChainShape(depth, victimCount, maxWait),
                Levels = levels
            });
        }

        return new BlockingReconstruction
        {
            Chains = chains.OrderByDescending(c => c.Magnitude)
                           .ThenByDescending(c => c.Depth)
                           .ToList(),
            DepthCapped = depthCapped,
            TraversalTruncated = truncated,
            CycleDetected = cycleDetected
        };
    }

    /// <summary>Kahn's algorithm — true if the graph is not a DAG.</summary>
    private static bool HasCycle(
        HashSet<SessionKey> allNodes,
        Dictionary<SessionKey, Dictionary<SessionKey, EdgeInfo>> adjacency)
    {
        var inDegree = allNodes.ToDictionary(n => n, _ => 0);
        foreach (var dests in adjacency.Values)
            foreach (var dest in dests.Keys)
                inDegree[dest]++;

        var queue = new Queue<SessionKey>(inDegree.Where(kv => kv.Value == 0).Select(kv => kv.Key));
        var removed = 0;
        while (queue.Count > 0)
        {
            var node = queue.Dequeue();
            removed++;
            if (adjacency.TryGetValue(node, out var dests))
                foreach (var dest in dests.Keys)
                    if (--inDegree[dest] == 0)
                        queue.Enqueue(dest);
        }

        return removed != allNodes.Count;
    }

    /// <summary>
    /// For any subgraph with no apex (a pure cycle), adds the highest-wait node as a
    /// fallback root so the chain is reconstructed rather than silently dropped.
    /// </summary>
    private static void AddFallbackRoots(
        List<SessionKey> roots,
        HashSet<SessionKey> allNodes,
        HashSet<SessionKey> blockedNodes,
        Dictionary<SessionKey, Dictionary<SessionKey, EdgeInfo>> adjacency)
    {
        var reached = new HashSet<SessionKey>();
        foreach (var root in roots)
            MarkReachable(root, adjacency, reached);

        var orphans = allNodes.Where(n => adjacency.ContainsKey(n) && !reached.Contains(n)).ToList();
        while (orphans.Count > 0)
        {
            // Pick the orphan with the largest outgoing wait time as the fallback root.
            var fallback = orphans
                .OrderByDescending(n => adjacency[n].Values.Max(e => e.Row.WaitTimeMs))
                .First();
            roots.Add(fallback);
            MarkReachable(fallback, adjacency, reached);
            orphans = orphans.Where(n => !reached.Contains(n)).ToList();
        }
    }

    private static void MarkReachable(
        SessionKey start,
        Dictionary<SessionKey, Dictionary<SessionKey, EdgeInfo>> adjacency,
        HashSet<SessionKey> reached)
    {
        var stack = new Stack<SessionKey>();
        if (reached.Add(start))
            stack.Push(start);
        while (stack.Count > 0)
        {
            var node = stack.Pop();
            if (adjacency.TryGetValue(node, out var dests))
                foreach (var dest in dests.Keys)
                    if (reached.Add(dest))
                        stack.Push(dest);
        }
    }

    /// <summary>
    /// Longest downward path (in edges) from a node. Memoized on a DAG. On a cyclic graph memo is disabled (it is
    /// path-dependent there) and the per-path visited set plus the global step budget bound the traversal.
    /// </summary>
    private static int LongestDepth(
        SessionKey node,
        Dictionary<SessionKey, Dictionary<SessionKey, EdgeInfo>> adjacency,
        int maxDepth,
        bool useMemo,
        Dictionary<SessionKey, int> memo,
        HashSet<SessionKey> path,
        ref int steps,
        ref bool depthCapped,
        ref bool truncated)
    {
        if (useMemo && memo.TryGetValue(node, out var cached))
            return cached;

        if (steps-- <= 0)
        {
            truncated = true;
            return 0;
        }

        if (path.Count >= maxDepth)
        {
            depthCapped = true;
            return 0;
        }

        var best = 0;
        if (adjacency.TryGetValue(node, out var dests))
        {
            path.Add(node);
            foreach (var child in dests.Keys)
            {
                if (path.Contains(child))
                    continue; // cycle guard

                var childDepth = LongestDepth(child, adjacency, maxDepth, useMemo, memo, path,
                    ref steps, ref depthCapped, ref truncated);
                if (1 + childDepth > best)
                    best = 1 + childDepth;
            }
            path.Remove(node);
        }

        if (useMemo)
            memo[node] = best;
        return best;
    }

    /// <summary>
    /// Walks the subtree under a root: distinct transitive victim count, the worst edge
    /// wait time, and a BFS-ordered level list for drill-down.
    /// </summary>
    private static (int VictimCount, long MaxWaitMs, List<ChainLevel> Levels) WalkChain(
        SessionKey root,
        Dictionary<SessionKey, Dictionary<SessionKey, EdgeInfo>> adjacency,
        ref int steps,
        ref bool truncated)
    {
        var victims = new HashSet<SessionKey>();
        var levels = new List<ChainLevel>();
        long maxWait = 0;

        var queue = new Queue<(SessionKey Node, int Level)>();
        var enqueued = new HashSet<SessionKey> { root };
        queue.Enqueue((root, 0));

        while (queue.Count > 0)
        {
            if (steps-- <= 0)
            {
                truncated = true;
                break;
            }

            var (node, level) = queue.Dequeue();
            if (!adjacency.TryGetValue(node, out var dests))
                continue;

            foreach (var (child, edge) in dests)
            {
                victims.Add(child);
                var row = edge.Row;
                if (row.WaitTimeMs > maxWait)
                    maxWait = row.WaitTimeMs;

                levels.Add(new ChainLevel
                {
                    EventTime = row.EventTime,
                    Level = level + 1,
                    BlockingSpid = node.Spid,
                    BlockingEcid = node.Ecid,
                    BlockingTranStarted = NormalizeTran(row.BlockingTranStarted),
                    BlockedSpid = child.Spid,
                    BlockedEcid = child.Ecid,
                    BlockedTranStarted = NormalizeTran(row.BlockedTranStarted),
                    LockMode = row.LockMode ?? string.Empty,
                    WaitTimeMs = row.WaitTimeMs,
                    DatabaseName = row.DatabaseName ?? string.Empty,
                    BlockingSqlText = row.BlockingSqlText ?? string.Empty,
                    BlockedSqlText = row.BlockedSqlText ?? string.Empty,
                    BlockedLoginName = row.BlockedLoginName ?? string.Empty,
                    BlockedHostName = row.BlockedHostName ?? string.Empty,
                    BlockedClientApp = row.BlockedClientApp ?? string.Empty,
                    BlockingLoginName = row.BlockingLoginName ?? string.Empty,
                    BlockingHostName = row.BlockingHostName ?? string.Empty,
                    BlockingClientApp = row.BlockingClientApp ?? string.Empty,
                    ContentiousObject = row.ContentiousObject ?? string.Empty,
                    SessionScope = row.SessionScope
                });

                if (enqueued.Add(child))
                    queue.Enqueue((child, level + 1));
            }
        }

        return (victims.Count, maxWait, levels);
    }
}
