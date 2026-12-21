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

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #8919: shows a stored naive-UTC time in the tab's display zone, to the second (<see cref="PgDisplay.SnapshotTime"/>), while
/// the column stays bound to the instant so a header click orders by time.
/// </summary>
public sealed class PgUtcTimeConverter : IValueConverter
{
    public object Convert(object? value, Type targetType, object? parameter, CultureInfo culture) =>
        value is DateTime utc ? PgDisplay.SnapshotTime(utc) : string.Empty;

    public object ConvertBack(object? value, Type targetType, object? parameter, CultureInfo culture) =>
        throw new NotSupportedException();
}
