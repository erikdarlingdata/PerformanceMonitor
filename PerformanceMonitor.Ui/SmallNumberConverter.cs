/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Windows.Data;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>
/// Shows a number with fixed decimals in a grid cell, and "&lt;0.01" for one that is not 0 but would read so (#13834). Bind it to the
/// number itself: sorting, filters, copies and exports keep the exact value.
/// </summary>
public sealed class SmallNumberConverter : IValueConverter
{
    /// <summary>For counts per capture or per execution.</summary>
    public static readonly SmallNumberConverter OneDecimal = new(1);

    /// <summary>For milliseconds per execution.</summary>
    public static readonly SmallNumberConverter TwoDecimals = new(2);

    private readonly int _decimals;

    private SmallNumberConverter(int decimals) => _decimals = decimals;

    /// <summary>Like a binding's StringFormat, it formats for a text target only: the grid's own Ctrl+C reads the cell into an object and gets the number.</summary>
    public object? Convert(object? value, Type targetType, object? parameter, CultureInfo culture) =>
        value is double or decimal && targetType == typeof(string)
            ? SmallNumber.Text(System.Convert.ToDouble(value, CultureInfo.InvariantCulture), _decimals, culture)
            : value;

    public object ConvertBack(object? value, Type targetType, object? parameter, CultureInfo culture) =>
        throw new NotSupportedException();
}
