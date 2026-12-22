/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4966: the Job History count text keeps its cap label whenever the READ reached the cap, whatever a column filter leaves
/// shown. Every writer of the text builds it in <see cref="JobHistoryCap.CountText(int, int, int)"/> from the last read's row
/// count. The tabs' own writes are covered by <c>ViewerTabScopeLiveTests</c> and <c>JobHistoryPickerDataStartTests</c>.
/// </summary>
public sealed class JobHistoryCountTextTests
{
    private const int Cap = 2000;

    [Fact]
    public void NothingShown_IsEmpty()
    {
        Assert.Equal("", JobHistoryCap.CountText(0, Cap, Cap));
        Assert.Equal("", JobHistoryCap.CountText(0, 3, Cap));
    }

    [Fact]
    public void ReadBelowTheCap_IsJustTheCount()
    {
        Assert.Equal("12 runs", JobHistoryCap.CountText(12, 1500, Cap));
    }

    [Fact]
    public void ACountOfFourDigits_ReadsWithAThousandsSeparator_LikeTheCapLabel()
    {
        /* The cap label says "2,000", so the count beside it says "2,000" too, and so does every other count label. */
        Assert.Equal("1,500 runs", JobHistoryCap.CountText(1500, 1500, Cap));
        Assert.Equal("12,345 events", PerformanceMonitor.Common.CountText.Plural(12345, "event"));
        Assert.Equal("1,000 queries", PerformanceMonitor.Common.CountText.Plural(1000, "query", "queries"));
        Assert.Equal("999 alerts", PerformanceMonitor.Common.CountText.Plural(999, "alert"));
    }

    [Fact]
    public void ReadAtTheCap_KeepsTheLabel_WhateverTheFiltersLeaveShown()
    {
        /* The load's own count, and what a column filter leaves of the same read: the label is about the read. */
        Assert.Equal("2,000 runs (showing the newest 2,000)", JobHistoryCap.CountText(2000, 2000, Cap));
        Assert.Equal("7 runs (showing the newest 2,000)", JobHistoryCap.CountText(7, 2000, Cap));
        Assert.Equal("1 run (showing the newest 2,000)", JobHistoryCap.CountText(1, 2000, Cap));
    }
}
