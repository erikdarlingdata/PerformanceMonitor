/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the Job History tab's row-cap label (#4478): the read's 2,000-row cap used to show as a bare "2000",
/// which a reader could mistake for the total instead of a cap. The label states the cap ONLY when the
/// underlying read actually reached it — a reader who sees fewer rows than the cap never wonders whether more
/// were dropped.
///
/// <para>The label lives in <see cref="JobHistoryCap"/>, not the WPF <c>JobHistoryTab</c> UserControl, so this
/// pin runs on macOS: loading a WPF UserControl-derived class fails there on <c>PresentationFramework</c> even
/// when the one method under test touches no WPF type.</para>
/// </summary>
public sealed class JobHistoryCapLabelTests
{
    /// <summary>#13514: a busy server over its share and a quiet one with old runs. The page is complete from the busy server's
    /// oldest row, not from the quiet server's, and from the second after it: more of its runs can have started in that second.
    /// A page under the cap, or of one server, has no such time.</summary>
    [Fact]
    public void ACutSharedPage_IsCompleteFromTheOldestRowOfTheServersThatWereCut()
    {
        var noon = new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Utc);
        var rows = Enumerable.Range(0, 8).Select(i => (1, (DateTime?)noon.AddMinutes(-i)))
            .Append((2, noon.AddDays(-3))).Append((2, noon.AddDays(-4))).ToList();

        Assert.Equal(noon.AddMinutes(-7).AddSeconds(1), JobHistoryCap.SharedCompleteFrom(rows, cap: 10));
        Assert.Null(JobHistoryCap.SharedCompleteFrom(rows, cap: 11));
        Assert.Null(JobHistoryCap.SharedCompleteFrom(rows.Where(r => r.Item1 == 1), cap: 8));
    }

    [Fact]
    public void BelowCap_NoLabel()
    {
        Assert.Equal("", JobHistoryCap.Label(1500, 2000));
    }

    [Fact]
    public void AtCap_LabelsTheNewestN()
    {
        Assert.Equal("showing the newest 2,000", JobHistoryCap.Label(2000, 2000));
    }

    [Fact]
    public void AboveCap_StillLabels()
    {
        /* Not reachable from LoadJobsAsync's own read (the store never returns more than the cap it was asked
           for), but the label logic itself must not require an exact match — "at or over" is the right test. */
        Assert.Equal("showing the newest 2,000", JobHistoryCap.Label(2001, 2000));
    }
}
