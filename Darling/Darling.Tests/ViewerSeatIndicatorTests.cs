/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The global read-only seat indicator (#2479, items 3 and 4).
///
/// <para><b>What it replaces.</b> #2400 asked why a viewer on a jumpbox refuses "Current Active Queries",
/// and #2403 answered by rewriting the individual refusals — four better messages, and the same discovery
/// model: you learn your seat at the moment a write is denied. The probe has existed since V8 and its
/// answer was never shown anywhere you could look on purpose.</para>
///
/// <para><b>The half these tests exist to protect.</b> <c>DetectReadOnlyAsync</c> fails safe to read-only
/// for an unexpected RESPONSE but raises <see cref="ViewerStoreUnreachableException"/> for a failure to
/// REACH the store — a split #2117 built deliberately, because collapsing them told an operator whose
/// service was simply down to go and change a database role. A status field is exactly where that
/// distinction gets quietly re-collapsed, so both the state machine and the connect flow's arms are
/// pinned.</para>
/// </summary>
public class ViewerSeatIndicatorTests
{
    /// <summary>
    /// Four states, four distinct labels, and "unreachable" must never read as "read-only" — the whole
    /// point of keeping <see cref="ViewerStoreUnreachableException"/> a separate arm.
    /// </summary>
    [Fact]
    public void EveryState_HasItsOwnLabel_AndUnreachableNeverReadsAsReadOnly()
    {
        var texts = new List<string>();
        foreach (ViewerSeatState state in Enum.GetValues<ViewerSeatState>())
        {
            var text = ViewerSeatIndicator.Text(state);
            Assert.StartsWith("Access:", text, StringComparison.Ordinal);
            texts.Add(text);
        }

        Assert.Equal(texts.Count, new HashSet<string>(texts, StringComparer.Ordinal).Count);

        Assert.Equal("Access: read-only", ViewerSeatIndicator.Text(ViewerSeatState.ReadOnly));
        Assert.Equal("Access: read-write", ViewerSeatIndicator.Text(ViewerSeatState.ReadWrite));
        Assert.DoesNotContain("read-only", ViewerSeatIndicator.Text(ViewerSeatState.Unreachable), StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// The unreachable tooltip must actively DENY the read-only reading, and must not send the operator
    /// at a role. Nothing about the seat was measured, so nothing about the seat is claimed.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void UnreachableToolTip_DeniesTheReadOnlyReading_AndNamesNoRole(bool storeIsOnThisMachine)
    {
        var tip = ViewerSeatIndicator.ToolTip(ViewerSeatState.Unreachable, storeIsOnThisMachine);

        Assert.Contains("NOT read-only access", tip, StringComparison.Ordinal);
        Assert.DoesNotContain("connectAs", tip, StringComparison.Ordinal);
        Assert.DoesNotContain("network.role", tip, StringComparison.Ordinal);
    }

    /// <summary>
    /// The read-only tooltip is where #2479 item 4's answer lives: the seat is read-only BY DESIGN on a
    /// remote seat, because <c>postgres.network.role</c> defaults to the restricted role while local
    /// <c>postgres.connectAs</c> defaults to <c>admin</c>. Both defaults are named in both placements —
    /// a tooltip that names only the likely one is wrong exactly when the operator most needs it.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ReadOnlyToolTip_NamesBothDefaults_WhatIsBlocked_AndHowToChangeIt(bool storeIsOnThisMachine)
    {
        var tip = ViewerSeatIndicator.ToolTip(ViewerSeatState.ReadOnly, storeIsOnThisMachine);

        Assert.Contains("postgres.network.role", tip, StringComparison.Ordinal);
        Assert.Contains("defaults to \"viewer\"", tip, StringComparison.Ordinal);
        Assert.Contains("postgres.connectAs", tip, StringComparison.Ordinal);
        Assert.Contains("defaults to \"admin\"", tip, StringComparison.Ordinal);

        /* The #2400 misconception, answered before it is formed: the blocked write is a row in the
           MONITORING store, and the monitored server is never written to at all. */
        Assert.Contains("Nothing is ever written to a monitored SQL Server", tip, StringComparison.Ordinal);
        Assert.Contains("MONITORING store", tip, StringComparison.Ordinal);

        Assert.Contains("To change it:", tip, StringComparison.Ordinal);
    }

    /// <summary>
    /// <c>StoreIsOnThisMachine</c> may only ORDER the two sentences, never claim which default decided
    /// this seat. A non-loopback store host does not prove a remote seat (#2279 — a bring-your-own store
    /// on another host, reached from the service host, reads identically), so the likelier default leads
    /// and both are stated.
    /// </summary>
    [Fact]
    public void StoreLocation_OnlyOrdersTheTwoDefaults_AndClaimsNeither()
    {
        var remote = ViewerSeatIndicator.ToolTip(ViewerSeatState.ReadOnly, storeIsOnThisMachine: false);
        var local = ViewerSeatIndicator.ToolTip(ViewerSeatState.ReadOnly, storeIsOnThisMachine: true);

        Assert.True(
            remote.IndexOf("postgres.network.role", StringComparison.Ordinal)
            < remote.IndexOf("postgres.connectAs", StringComparison.Ordinal),
            "a store that is not on this machine should lead with the network-role default");

        Assert.True(
            local.IndexOf("postgres.connectAs", StringComparison.Ordinal)
            < local.IndexOf("postgres.network.role", StringComparison.Ordinal),
            "a store on this machine should lead with the connectAs default");

        Assert.Contains("The store is not on this machine", remote, StringComparison.Ordinal);
        Assert.Contains("The store is on this machine", local, StringComparison.Ordinal);
    }

    /// <summary>Every state answers with something. A blank tooltip on the one field an operator now
    /// hovers first is the silence this change exists to end.</summary>
    [Fact]
    public void EveryState_HasANonEmptyToolTip_InBothPlacements()
    {
        foreach (ViewerSeatState state in Enum.GetValues<ViewerSeatState>())
        {
            Assert.False(string.IsNullOrWhiteSpace(ViewerSeatIndicator.ToolTip(state, true)), $"{state} / local");
            Assert.False(string.IsNullOrWhiteSpace(ViewerSeatIndicator.ToolTip(state, false)), $"{state} / remote");
        }
    }



}
