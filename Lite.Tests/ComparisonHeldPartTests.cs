/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Mcp;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #13201: a baseline the store holds only in part is named with its start. One held in full, held not at all, shortened only by the
/// window's own length, or of unknown start is not.
/// </summary>
public sealed class ComparisonHeldPartTests
{
    /* startsAfter is where the server's data starts, in hours after the baseline's start. Null is a start that could not be read. */
    [Theory]
    [InlineData(24, null, true, false)]
    [InlineData(24, -30.0, true, false)]
    [InlineData(24, 1.0, true, false)]
    [InlineData(24, 16.0, true, true)]
    [InlineData(24, 16.0, false, false)]
    [InlineData(24, 24.0, true, false)]
    [InlineData(168, -30.0, true, false)]
    [InlineData(168, 16.0, true, true)]
    public void OnlyABaselineHeldInPart_IsNamedWithItsStart(int windowHours, double? startsAfter, bool hasBaselineRows, bool heldInPart)
    {
        var end = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        var baseline = ServerTab.ShiftComparisonRange(1, end.AddHours(-windowHours), end)!.Value;
        Assert.Equal(24, (baseline.To - baseline.From).TotalHours, 6);
        DateTime? dataStart = startsAfter is { } after ? baseline.From.AddHours(after) : null;

        var heldFrom = ComparisonBaselineNote.HeldFrom(hasBaselineRows, baseline, dataStart, (floor, from) => McpQueryTools.IsWindowTruncated(floor, from));

        Assert.Equal(heldInPart ? dataStart : null, heldFrom);
        Assert.Contains("03-09 09:00", ComparisonBaselineNote.PartlyHeld("03-09 09:00"), StringComparison.Ordinal);
    }
}
