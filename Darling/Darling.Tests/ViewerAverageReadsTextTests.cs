/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13312: an average of reads shows the decimals it needs below 10 and none from there on, in the culture of its column.</summary>
public sealed class ViewerAverageReadsTextTests
{
    [Theory]
    [InlineData(0.0, "en-US", "0")]
    [InlineData(0.0004, "en-US", "0.0004")]
    [InlineData(0.046, "en-US", "0.046")]
    [InlineData(0.046, "de-DE", "0,046")]
    [InlineData(2.345, "en-US", "2.35")]
    [InlineData(7.0, "en-US", "7")]
    [InlineData(12.4, "en-US", "12")]
    [InlineData(1234.6, "en-US", "1,235")]
    [InlineData(null, "en-US", null)]
    public void AnAverageBelowTen_ShowsItsDecimals(double? average, string culture, string? expected) =>
        Assert.Equal(expected, AverageReadsConverter.Instance.Convert(average, typeof(string), null, CultureInfo.GetCultureInfo(culture)));

    /// <summary>#13834: a number that is not 0 never reads so. Every other number keeps its fixed decimals, and a copy gets the number itself.</summary>
    [Fact]
    public void ASmallNumber_ReadsAsLessThanTheLastPlace()
    {
        static object? Shown(SmallNumberConverter converter, object? value, string culture = "en-US", Type? target = null) =>
            converter.Convert(value, target ?? typeof(string), null, CultureInfo.GetCultureInfo(culture));

        Assert.Equal(new object?[] { "0.00", "<0.01", "<0,01", "0.01", "1,234.50", null },
            new[]
            {
                Shown(SmallNumberConverter.TwoDecimals, 0.0), Shown(SmallNumberConverter.TwoDecimals, 0.003), Shown(SmallNumberConverter.TwoDecimals, 0.003, "de-DE"),
                Shown(SmallNumberConverter.TwoDecimals, 0.006), Shown(SmallNumberConverter.TwoDecimals, 1234.5), Shown(SmallNumberConverter.TwoDecimals, null),
            });
        Assert.Equal(new object?[] { "0.0", "<0.1", "4.2" },
            new[] { 0m, 0.0417m, 4.2m }.Select(v => Shown(SmallNumberConverter.OneDecimal, v)));
        Assert.Equal(0.003, Shown(SmallNumberConverter.TwoDecimals, 0.003, target: typeof(object)));
    }
}
