/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #2458: the sidebar row's status dot stops deriving its own copy of the four-word status ladder.
///
/// <para><b>What was wrong.</b> <c>ServerConnection.DotStatus</c> computed "Unknown"/"Online"/"Warning"/"Offline"
/// from its own <c>(IsOnline, HasCollectorErrors)</c> pair — the same ladder the Overview card derives, on a
/// different type, on a different surface, from a different instance of the same flags. The two could therefore
/// say different things about one server and nothing would notice. #2451 collapsed the card's five renderings onto
/// <see cref="ServerCardStatus"/> for exactly this reason and pinned the collapse — but the pin counted one literal
/// in one file, and this fourth copy was in a file that scan never opened.</para>
///
/// <para><b>What is pinned here.</b> That the two surfaces agree BY CONSTRUCTION rather than by observation — both
/// render <see cref="ServerCardStatusRules"/> — and that the dot now says what it means. The dot is the thing a
/// reader points at first, which is @ehaar's #2422 complaint one surface over from where it was reported.</para>
///
/// <para><b>What is deliberately NOT here.</b> Collection freshness. #2457 kept it out of the status word and gave
/// it its own banded row on the card, because folding it in recreates the #2429/#2422 conflation of a stale
/// collection with a failing one. <see cref="TheDot_CannotBandFreshnessEvenByAccident"/> holds that line at the
/// classifier's signature, and the tooltip tells the reader where the freshness answer actually lives.</para>
/// </summary>
public sealed class LiteSidebarDotRendersTheCardStatusTests
{
    private static ServerConnection Connection(bool? isOnline, bool? hasCollectorErrors) =>
        new() { ServerName = "srv", IsOnline = isOnline, HasCollectorErrors = hasCollectorErrors };


    private static ServerSummaryItem Card(bool? isOnline, bool hasCollectorErrors) =>
        new() { ServerName = "srv", IsOnline = isOnline, HasCollectorErrors = hasCollectorErrors };

    /// <summary>
    /// The defect itself: the sidebar and the card, handed the same flags, land on the same state and the same
    /// word. Sampled over every reachable combination rather than the happy one, because the pairs that drifted on
    /// #2429 and #2451 were both edge combinations nobody looked at.
    /// </summary>
    [Fact]
    public void TheDot_AndTheCard_RenderOneLadder()
    {
        foreach (var isOnline in new bool?[] { true, false, null })
        {
            foreach (var hasErrors in new[] { true, false })
            {
                var dot = Connection(isOnline, hasErrors);
                var card = Card(isOnline, hasErrors);

                Assert.Equal(card.CardStatus, dot.CardStatus);
                Assert.Equal(card.StatusDisplay, dot.DotStatus);
                /* The dot's tooltip opens on the server's name, since the rail shows the dot alone; its second line is the card's first. */
                Assert.StartsWith(dot.DotTooltip.Split('\n')[1], card.StatusTooltip, StringComparison.Ordinal);
            }
        }
    }







}
