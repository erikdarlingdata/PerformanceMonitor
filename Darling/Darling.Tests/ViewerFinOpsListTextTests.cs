/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#13906: a FinOps list says when it is cut at its cap, and a row says when the store holds no text for its query.</summary>
public sealed class ViewerFinOpsListTextTests
{
    [Fact]
    public void TheLockingCount_NamesATopList_OnlyWhenTheReadFillsItsCap()
    {
        Assert.Equal("", IndexLockingListText.Count(0));
        Assert.Equal("199 indexes", IndexLockingListText.Count(199));
        Assert.StartsWith("Top 200 ", IndexLockingListText.Count(200), StringComparison.Ordinal);
    }

    [Fact]
    public void ARowWithoutAText_SaysSoWithItsHash_AndItsTextStaysEmpty()
    {
        var blank = new HighImpactQueryRow { QueryHash = "0xAB" };
        Assert.Contains("0xAB", blank.MissingTextNote, StringComparison.Ordinal);
        Assert.Equal("", blank.SampleQueryText);
        Assert.NotNull(new ExpensiveQueryRow().MissingTextNote);
        /* A batch that starts with 200 blanks has a blank preview and a stored text. */
        Assert.Null(new ExpensiveQueryRow { QueryPreview = "   ", FullQueryText = "   SELECT 1" }.MissingTextNote);
        Assert.Null(new HighImpactQueryRow { SampleQueryText = "   ", FullQueryText = "   SELECT 1" }.MissingTextNote);
        Assert.Null(new HighImpactQueryRow { QueryHash = "0xAB", SampleQueryText = "SELECT 1" }.MissingTextNote);
        Assert.Null(new HighImpactQueryRow { QueryHash = "0xAB", SampleQueryText = SensitiveStatements.PlaceholderText }.MissingTextNote);
    }
}
