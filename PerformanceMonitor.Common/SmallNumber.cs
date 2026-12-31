/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Common;

/// <summary>A number shown with fixed decimals that must not read as 0 when it is not (#13834).</summary>
public static class SmallNumber
{
    /// <summary><paramref name="value"/> to <paramref name="decimals"/> places, or unrounded when the rounding would leave 0.</summary>
    public static decimal Rounded(decimal value, int decimals)
    {
        var rounded = Math.Round(value, decimals, MidpointRounding.AwayFromZero);
        return rounded == 0m && value != 0m ? value : rounded;
    }

    /// <summary><paramref name="value"/> with <paramref name="decimals"/> places. A positive one that would read 0 is "&lt;0.01", the smallest number of that width.</summary>
    public static string Text(double value, int decimals, CultureInfo culture)
    {
        var format = "N" + decimals.ToString(CultureInfo.InvariantCulture);
        var text = value.ToString(format, culture);
        return value > 0 && text == 0d.ToString(format, culture) ? "<" + Math.Pow(10, -decimals).ToString(format, culture) : text;
    }
}
