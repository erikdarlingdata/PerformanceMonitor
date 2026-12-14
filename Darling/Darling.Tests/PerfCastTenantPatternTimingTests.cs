/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Diagnostics;
using System.Globalization;
using PerformanceMonitor.Analysis.PerfCast;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10539: <see cref="TenantGrowthEngine.MatchesPattern"/> matches a tenant list's LIKE pattern in at most the product of the name's
/// and the pattern's lengths, never exponential time, so a pattern of many percents against a long name that fails returns at once. It
/// times the match against a ceiling, so it runs in the timing collection (#5602).
/// </summary>
[Collection("timing")]
public sealed class PerfCastTenantPatternTimingTests
{
    [Fact]
    public void MatchesPattern_APatternOfManyPercents_AgainstALongNameThatFails_ReturnsFalseFast()
    {
        // A backtracking matcher takes exponential time here. The ceiling is loose: this match, bounded by the product of the two lengths, takes well under a millisecond.
        string name = new string('a', 257);
        var watch = Stopwatch.StartNew();
        bool matched = TenantGrowthEngine.MatchesPattern(name, "%a%a%a%a%a%a%a%a%a%a%a%a%b");
        watch.Stop();

        Assert.False(matched);
        Assert.True(watch.ElapsedMilliseconds < 50, watch.ElapsedMilliseconds.ToString(CultureInfo.InvariantCulture));
    }
}
