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
/// #13855: an elapsed-time cell's text (<see cref="ElapsedTimeText.Shown"/>). The column names the property itself as its
/// <c>ClipboardContentBinding</c>, so copy and export keep the value.
/// </summary>
public sealed class ElapsedTimeShownConverter : IValueConverter
{
    public static ElapsedTimeShownConverter Instance { get; } = new();

    public object Convert(object value, Type targetType, object parameter, CultureInfo culture) => ElapsedTimeText.Shown(value as string);

    public object ConvertBack(object value, Type targetType, object parameter, CultureInfo culture) => Binding.DoNothing;
}
