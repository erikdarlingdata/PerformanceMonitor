/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows.Media;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>The CPU of all queries of one database over a range, with the page's filters. An empty name is a statement without a database.</summary>
public sealed record DatabaseCpu(string DatabaseName, double CpuMs)
{
    internal const string NoneText = "No query CPU was collected for this range and these filters.";

    /// <summary>The bars, largest first. A database's color is its alphabetical index, so it keeps the color whatever the ranking.</summary>
    internal static List<MetricBarItem> Bars(IEnumerable<DatabaseCpu> databases)
    {
        var used = databases.Where(d => d.CpuMs > 0).ToList();
        var names = used.Select(d => d.DatabaseName).OrderBy(n => n, StringComparer.OrdinalIgnoreCase).ToList();
        var max = used.Count == 0 ? 1.0 : used.Max(d => d.CpuMs);
        return used
            .OrderByDescending(d => d.CpuMs)
            .Select(d => new MetricBarItem
            {
                Label = d.DatabaseName.Length == 0 ? "(unknown)" : d.DatabaseName,
                Value = d.CpuMs,
                Maximum = max,
                ValueText = d.CpuMs.ToString("N0"),
                BarBrush = BrushOf(ChartPalette.CyclingColor(names.IndexOf(d.DatabaseName))),
            })
            .ToList();
    }

    private static SolidColorBrush BrushOf(string hex)
    {
        var brush = new SolidColorBrush((Color)ColorConverter.ConvertFromString(hex));
        brush.Freeze();
        return brush;
    }
}
