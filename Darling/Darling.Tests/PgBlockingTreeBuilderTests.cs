/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static PerformanceMonitor.Darling.Storage.PgBlockingTreeBuilder;

namespace Darling.Tests;

/// <summary>
/// #12276: the shape rules of the blocking tree rebuilt from one capture's stored pairs: a session behind two blockers is drawn once,
/// sessions queued behind a lock cycle hang under the cycle node and never inside it, and a chain deeper than the limit is cut and
/// flagged.
/// </summary>
public sealed class PgBlockingTreeBuilderTests
{
    private static Edge Pair(int blocked, int blocking) =>
        new(blocked, blocked * 10L, "active", "select " + blocked, 100, "Lock", "relation", 200, blocking, blocking * 10L, "idle in transaction", "select " + blocking, 300);

    private static int[] Pids(IEnumerable<PgBlockingTreeNode> nodes) => nodes.Select(n => n.Pid).ToArray();

    [Fact]
    public void ASessionBehindTwoBlockers_IsDrawnOnce_UnderTheFirstThatReachesIt()
    {
        var tree = Build(new[] { Pair(3, 1), Pair(3, 2), Pair(4, 3) });

        Assert.Equal(new[] { 1, 2 }, Pids(tree.Roots));
        Assert.Equal(new[] { 3 }, Pids(tree.Roots[0].Children));
        Assert.Empty(tree.Roots[1].Children);
        Assert.Equal(new[] { 4 }, Pids(tree.Roots[0].Children[0].Children));
    }

    [Fact]
    public void SessionsQueuedBehindACycle_HangUnderTheCycleNode_WhoseMembersAreNotWalked()
    {
        /* 5 and 6 block each other, 7 waits on 5, and 8 holds the lock 5 waits for before the cycle closes. */
        var tree = Build(new[] { Pair(5, 6), Pair(6, 5), Pair(7, 5), Pair(5, 8) });

        /* 8 is the only root: the cycle has no root by absence, and here it is led into, so it is not a root of its own. */
        Assert.Equal(new[] { 8 }, Pids(tree.Roots));
        var cycle = Assert.Single(tree.Roots[0].Children);
        Assert.Equal(CycleKind, cycle.Kind);
        Assert.Equal(new[] { 5, 6 }, Pids(cycle.Members));
        Assert.All(cycle.Members, m => Assert.Empty(m.Children));
        Assert.Equal(new[] { 7 }, Pids(cycle.Children));
    }

    [Fact]
    public void TwoChainedCycles_DrawTheUpstreamOneFirst_AndTheDownstreamOneHangsUnderIt()
    {
        /* 5 and 6 block each other and 5 also blocks 1, which is in a second cycle with 2. The second cycle holds the lowest pid, so a plain
           pid order would draw it as a root of its own and hide that it is queued behind the first. */
        var tree = Build(new[] { Pair(5, 6), Pair(6, 5), Pair(1, 2), Pair(2, 1), Pair(1, 5) });

        var upstream = Assert.Single(tree.Roots);
        Assert.Equal(CycleKind, upstream.Kind);
        Assert.Equal(new[] { 5, 6 }, Pids(upstream.Members));
        var downstream = Assert.Single(upstream.Children);
        Assert.Equal(CycleKind, downstream.Kind);
        Assert.Equal(new[] { 1, 2 }, Pids(downstream.Members));
    }

    [Fact]
    public void AChainPastTheDepthLimit_IsCut_AndSaysSo()
    {
        var pairs = Enumerable.Range(1, DepthLimit + 3).Select(i => Pair(i + 1, i)).ToArray();
        var tree = Build(pairs);

        Assert.True(tree.Truncated);
        var depth = 1;
        for (var node = Assert.Single(tree.Roots); node.Children.Count > 0; node = node.Children[0])
            depth++;
        Assert.Equal(DepthLimit, depth);
    }

    [Fact]
    public void ARootWithPidZero_IsAPreparedTransaction_AndAGoneSessionHasNoState()
    {
        var tree = Build(new[]
        {
            Pair(3, 0) with { BlockingBackendId = 0, BlockingState = null, BlockingQuery = null },
            Pair(4, 9) with { BlockingBackendId = 0, BlockingState = null, BlockingQuery = null },
        });

        Assert.Equal("prepared transaction", tree.Roots.Single(r => r.Pid == 0).State);
        Assert.Null(tree.Roots.Single(r => r.Pid == 9).State);
    }
}
