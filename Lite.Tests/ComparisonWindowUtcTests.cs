/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #4284: <c>GetQueryStatsComparisonAsync</c>/<c>GetProcedureStatsComparisonAsync</c>/<c>GetQueryStoreComparisonAsync</c>
/// (<c>Lite/Services/LocalDataService.QueryStats.cs</c> and <c>.QueryStore.cs</c>) compare their bounds straight
/// against UTC <c>collection_time</c>, with no offset conversion of their own. Two callers used to hand them a
/// server-local window instead: a custom range (ServerTab.Comparison.cs's old parameterless
/// <c>GetComparisonRange()</c>, and ServerTab.Refresh.cs's <c>cStart</c>/<c>cEnd</c>) and a slicer drag
/// (ServerTab.Slicers.cs's <c>fromServer</c>/<c>toServer</c>). On a server not on UTC, that shifted the
/// comparison window by the server's offset. These tests call <see cref="ServerTab.ShiftComparisonRange"/>'s
/// pure day-shift arithmetic directly.
/// </summary>
public sealed class ComparisonWindowUtcTests
{
    /// <summary>
    /// #4284 ruling item 2/6: the shift is a fixed duration (1 or 7 days), so it commutes with whatever UTC
    /// offset built the "current" window -- a server at UTC+5 and one at UTC-7 both get a baseline that is
    /// exactly their own current window moved back by the same number of days, covering the SAME span
    /// (ruling item 3: after a slicer drag, the baseline is the dragged window shifted back, not the whole
    /// preset range).
    /// </summary>
    [Fact]
    public void ShiftComparisonRange_MatchesGridsUtcWindow_ShiftedByOneOrSevenDays()
    {
        // The same derivation CompareToCombo_SelectionChanged and the ServerTab.Refresh.cs call sites
        // now use for "current": the tab's held UTC pair, handed to LocalDataService.GetQueriesTabWindowUtc as it is (#4766).
        var fromUtc = new DateTime(2026, 3, 10, 9, 0, 0, DateTimeKind.Unspecified);
        var toUtc = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        var (currentStartUtc, currentEndUtc) = LocalDataService.GetQueriesTabWindowUtc(24, fromUtc, toUtc);

        var yesterday = ServerTab.ShiftComparisonRange(1, currentStartUtc, currentEndUtc);
        Assert.NotNull(yesterday);
        Assert.Equal(currentStartUtc.AddDays(-1), yesterday!.Value.From);
        Assert.Equal(currentEndUtc.AddDays(-1), yesterday.Value.To);
        Assert.Equal(currentEndUtc - currentStartUtc, yesterday.Value.To - yesterday.Value.From);

        var lastWeek = ServerTab.ShiftComparisonRange(2, currentStartUtc, currentEndUtc);
        Assert.NotNull(lastWeek);
        Assert.Equal(currentStartUtc.AddDays(-7), lastWeek!.Value.From);
        Assert.Equal(currentEndUtc.AddDays(-7), lastWeek.Value.To);

        var sameDayLastWeek = ServerTab.ShiftComparisonRange(3, currentStartUtc, currentEndUtc);
        Assert.Equal(lastWeek, sameDayLastWeek);

        Assert.Null(ServerTab.ShiftComparisonRange(0, currentStartUtc, currentEndUtc));
        Assert.Null(ServerTab.ShiftComparisonRange(-1, currentStartUtc, currentEndUtc));
    }

    /// <summary>A window longer than the shift (seven days compared with Yesterday, thirty days compared with Last
    /// week) ends its baseline where the current window starts, so the two periods never share a sample. A straight
    /// shift overlapped the window by all but one day of it, and the grid compared the window mostly with itself.</summary>
    [Fact]
    public void ShiftComparisonRange_OnAWindowLongerThanTheShift_EndsWhereTheCurrentWindowStarts()
    {
        var endUtc = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);

        var sevenDays = endUtc.AddDays(-7);
        var yesterday = ServerTab.ShiftComparisonRange(1, sevenDays, endUtc);
        Assert.NotNull(yesterday);
        Assert.Equal(sevenDays.AddDays(-1), yesterday!.Value.From);
        Assert.Equal(sevenDays, yesterday.Value.To);

        var thirtyDays = endUtc.AddDays(-30);
        var lastWeek = ServerTab.ShiftComparisonRange(2, thirtyDays, endUtc);
        Assert.NotNull(lastWeek);
        Assert.Equal(thirtyDays.AddDays(-7), lastWeek!.Value.From);
        Assert.Equal(thirtyDays, lastWeek.Value.To);

        /* A window no longer than the shift is still the straight shift. */
        var eightHours = endUtc.AddHours(-8);
        Assert.Equal((eightHours.AddDays(-1), endUtc.AddDays(-1)), ServerTab.ShiftComparisonRange(1, eightHours, endUtc));
    }
}
