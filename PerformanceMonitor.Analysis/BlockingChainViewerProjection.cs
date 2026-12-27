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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Projects the engine's internal <see cref="BlockingReconstruction"/> into the public <see cref="BlockingChainModel"/> the
/// Block Chain window renders. Lite and the Darling viewer share it, so both build the same tree and empty-state text.
/// </summary>
public static class BlockingChainViewerProjection
{
    /// <summary>What the Block Chain window shows when no reconstructed chain holds the clicked session.</summary>
    public const string EmptyStateDetail =
        "No blocking was captured for this session in this window, from either the " +
        "blocked-process-report Extended Event or the always-on DMV blocking snapshot. Its wait may not " +
        "have overlapped a collection in this window.";

    /// <summary>
    /// Builds the model for the one chain that contains the clicked session (apex, mid-level blocker or leaf victim), rooted
    /// at its apex. Null when the session is in no reconstructed chain. <paramref name="scope"/> is the clicked row's
    /// <see cref="BlockingChainReconstructor.ScopeOf"/>. Internal because <see cref="BlockingReconstruction"/> is.
    /// </summary>
    internal static BlockingChainModel? BuildModelForSession(
        BlockingReconstruction reconstruction,
        int? monitorLoop, int spid, int ecid,
        Func<DateTime, DateTime>? tranStampForDisplay = null,
        string? scope = null)
    {
        var chain = BlockingChainReconstructor.FindChainForSession(
            reconstruction, monitorLoop, spid, ecid, scope);
        if (chain == null)
            return null;

        return BlockingChainTreeBuilder.Build(
            new[] { ToInput(chain, tranStampForDisplay) },
            reconstruction.CycleDetected,
            reconstruction.DepthCapped,
            reconstruction.TraversalTruncated);
    }

    /// <summary>The window's transaction-start stamps are the monitored server's own wall clock, and the window prints
    /// them as they are, so it was the one place that ignored the Server / Local / UTC display mode the grids honour (#6292).
    /// <paramref name="display"/> is the app's server-clock-to-display conversion; null leaves the stamps as stored.</summary>
    private static DateTime? Shown(DateTime? stamp, Func<DateTime, DateTime>? display) =>
        stamp.HasValue && display != null ? display(stamp.Value) : stamp;

    private static BlockingChainInput ToInput(ReconstructedChain c, Func<DateTime, DateTime>? display) => new()
    {
        ApexSpid = c.ApexSpid,
        ApexEcid = c.ApexEcid,
        ApexTranStarted = Shown(c.ApexTranStarted, display),
        ApexSleeping = c.ApexSleeping,
        Magnitude = c.Magnitude,
        Edges = c.Levels.Select(l => new BlockingEdgeInput
        {
            Level = l.Level,
            BlockingSpid = l.BlockingSpid,
            BlockingEcid = l.BlockingEcid,
            BlockingTranStarted = Shown(l.BlockingTranStarted, display),
            BlockedSpid = l.BlockedSpid,
            BlockedEcid = l.BlockedEcid,
            BlockedTranStarted = Shown(l.BlockedTranStarted, display),
            LockMode = l.LockMode,
            WaitTimeMs = l.WaitTimeMs,
            DatabaseName = l.DatabaseName,
            BlockingSqlText = l.BlockingSqlText,
            BlockedSqlText = l.BlockedSqlText,
            BlockedLoginName = l.BlockedLoginName,
            BlockedHostName = l.BlockedHostName,
            BlockedClientApp = l.BlockedClientApp,
            BlockingLoginName = l.BlockingLoginName,
            BlockingHostName = l.BlockingHostName,
            BlockingClientApp = l.BlockingClientApp,
            ContentiousObject = l.ContentiousObject
        }).ToList()
    };
}
