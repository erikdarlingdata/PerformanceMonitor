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

namespace PerformanceMonitor.Ui;

/// <summary>
/// Shows an average of reads per execution in a grid cell (#13312): a whole number from 10 up, and below that the decimals the
/// value needs, so a fraction of a read does not read "0". Bind it to the number itself: sorting, filters, copies and exports
/// keep the exact value.
/// </summary>
public sealed class AverageReadsConverter : IValueConverter
{
    /// <summary>The converter is stateless, so one instance serves every cell in both apps.</summary>
    public static readonly AverageReadsConverter Instance = new();

    /// <summary>Like a binding's StringFormat, it formats for a text target only: the grid's own Ctrl+C reads the cell into an object and gets the number.</summary>
    public object? Convert(object? value, Type targetType, object? parameter, CultureInfo culture) =>
        value is double average && targetType == typeof(string) ? Text(average, culture) : value;

    public object ConvertBack(object? value, Type targetType, object? parameter, CultureInfo culture) =>
        throw new NotSupportedException();

    internal static string Text(double average, CultureInfo culture) =>
        Math.Abs(average) >= 10 ? average.ToString("N0", culture) : CorrelatedCrosshairManager.FormatLaneValue(average, culture);
}
