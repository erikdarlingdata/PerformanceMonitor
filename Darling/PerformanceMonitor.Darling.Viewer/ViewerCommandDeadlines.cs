/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The explicit command deadlines for the viewer's store reads (#2874). Npgsql's 30 s default surfaces as
/// <c>Exception while reading from stream</c>, which reads as a network fault (#2810, #2871, #2796).
/// <para>Three regimes: interactive and refresh reads (the same <c>ViewerDataService</c> methods), the command
/// plane, and the connect-time gate. Long operations are commands, not reads.</para>
/// <para>Not <c>StorageCommandDeadlines.McpReadSeconds</c>: the viewer's permits are scarcer
/// (<see cref="ViewerStorePool.MaxPoolSize"/>) and one control fans out to many concurrent reads.</para>
/// </summary>
public static class ViewerCommandDeadlines
{
    /// <summary>
    /// The deadline for an interactive or refresh store read issued ALONE (#3004). A read in a fan-out takes
    /// <see cref="FanOutReadSeconds"/>. The regime is decided per command site, not per file.
    /// <para>Above the measured worst solo read, and short because a stalled read holds a store pool permit and starves
    /// the other panels (#2882, #2888). <c>ViewerCommandTimeoutTests</c> holds literal fan-out widths at or under
    /// <see cref="MeasuredFanOutWidth"/>. A read that cannot get a permit fails on <c>ConnectionTimeoutSeconds</c> first
    /// (#3016).</para>
    /// <para>Stays below the managed viewer role's 60 s <c>statement_timeout</c> (#4442), so a user sees the client
    /// timeout, not <c>57014</c>.</para>
    /// </summary>
    public const int InteractiveReadSeconds = 15;

    /// <summary>
    /// Per-lane contention allowance for a concurrent read, derived from a concurrent measurement (#2901). Per lane, so an
    /// uncontended read does not get the wide batch's deadline. The timers' fan-outs are single-flight (#2907).
    /// </summary>
    public const int FanOutLaneSeconds = 7;

    /// <summary>
    /// The width <see cref="FanOutLaneSeconds"/> was measured at, the widest fan-out priced from data. It equals
    /// <see cref="ViewerSettings.ManagedMaxPoolSize"/> because ten permits bounded #2901's rig, but the two are separate facts
    /// named apart so a sweep at another width can move one without the other (#3016). Exceeding ten needs the width sweep #3004 asked for.
    /// </summary>
    public const int MeasuredFanOutWidth = ViewerSettings.ManagedMaxPoolSize;

    /// <summary>
    /// The deadline for a read issued as one of <paramref name="concurrentReads"/> reads running together, covering contention
    /// with its siblings. Priced against the pool this seat has (<see cref="ViewerStorePool.MaxPoolSize"/>), because the managed
    /// constant is a guess on a bring-your-own store (#3016). Floored at <see cref="InteractiveReadSeconds"/>, so it never
    /// grants less than a solo read.
    /// </summary>
    public static int FanOutReadSeconds(int concurrentReads) =>
        FanOutReadSeconds(concurrentReads, ViewerStorePool.MaxPoolSize);

    /// <summary>
    /// The same ceiling against an explicit pool size, for tests.
    /// <para>Lanes are bounded by permits (<paramref name="maxPoolSize"/>, a wait no deadline helps) and by
    /// <see cref="MeasuredFanOutWidth"/>, since a wider allowance is unmeasured. <c>ViewerReadFanOut</c> holds concurrency
    /// to the same bound (#3016).</para>
    /// </summary>
    public static int FanOutReadSeconds(int concurrentReads, int maxPoolSize)
    {
        var permits = Math.Max(1, maxPoolSize);
        var priced = Math.Min(permits, MeasuredFanOutWidth);
        var lanes = Math.Clamp(concurrentReads, 1, priced);

        return Math.Max(InteractiveReadSeconds, FanOutLaneSeconds * lanes);
    }

    /// <summary>
    /// What every interactive command site stamps: <see cref="FanOutReadSeconds"/> for the width <see cref="ViewerReadFanOut"/>
    /// declared, else <see cref="InteractiveReadSeconds"/>. Read at command construction. Sites use it uniformly so a
    /// later <c>Task.WhenAll</c> is bounded (<c>ViewerCommandTimeoutTests</c> pins it).
    /// </summary>
    public static int CurrentInteractiveReadSeconds => FanOutReadSeconds(ViewerReadFanOut.CurrentWidth);

    /// <summary>
    /// #8549: the deadline for the Query Store interval-table read of the grid, the slicer and the regressions (#13010), whose cold first run is long. On the
    /// larger field store a cold 30-day read took 15.3 s (1.8 s warm), missed <see cref="InteractiveReadSeconds"/>, and the Viewer
    /// then paid 11 s more for the raw-history fallback. This lets a cold table read under about 22 s answer from the table. Only
    /// the three table statements take it. It stays under the managed store's 60 s server ceiling.
    /// </summary>
    public const int QueryStoreTableReadSeconds = 25;

    /// <summary><see cref="QueryStoreTableReadSeconds"/>, or the fan-out deadline <see cref="CurrentInteractiveReadSeconds"/> when a declared
    /// fan-out grants more, so this read never gets less time than any other interactive read in the same scope.</summary>
    public static int CurrentQueryStoreTableReadSeconds => Math.Max(QueryStoreTableReadSeconds, CurrentInteractiveReadSeconds);

    /// <summary>
    /// The store-service command plane (<c>ViewerDataService.Commands.cs</c>: enqueue, poll, delete). Single-row
    /// operations on <c>config_command</c>. The delete removes a credential-bearing row and should not give up early.
    /// <para>Short so <c>PollCommandResultAsync</c>'s budget, checked only between iterations, is the binding one. Too
    /// short and the poll throws where the caller expects null.</para>
    /// </summary>
    public const int CommandPlaneSeconds = 5;

    /// <summary>
    /// The connect-time gate (<c>ReadOnlyProbeSql</c>, <c>ReadStoreVersionAsync</c>): the first statements after connect,
    /// with no splash. Both probes catch their own failures (the version reads as unknown, read-only fails safe), so a blown
    /// deadline silently classifies a writable store read-only. That beats a startup that never finishes.
    /// </summary>
    public const int ConnectGateSeconds = 10;
}
