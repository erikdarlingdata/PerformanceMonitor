/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Data;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Chooses the sidebar row template (group header or server row) so one <see cref="ListBox"/> renders the mixed
/// <see cref="FleetView"/> projection. Set as <c>ServerList.ItemTemplateSelector</c>.
/// </summary>
internal sealed class FleetRowTemplateSelector : DataTemplateSelector
{
    /// <summary>Template for a <see cref="FleetHeaderRow"/> (tag / Favorites / Untagged).</summary>
    public DataTemplate? HeaderTemplate { get; set; }

    /// <summary>Template for a <see cref="FleetServerRow"/> (the ported Lite server row).</summary>
    public DataTemplate? ServerTemplate { get; set; }

    public override DataTemplate? SelectTemplate(object item, DependencyObject container) => item switch
    {
        FleetHeaderRow => HeaderTemplate,
        FleetServerRow => ServerTemplate,
        _ => base.SelectTemplate(item, container)
    };
}

/// <summary>
/// Turns a <see cref="FleetRow.Depth"/> into a left indent. The step is small so the deepest server (4-level nesting cap)
/// still fits a narrow sidebar without truncating names.
/// </summary>
[ValueConversion(typeof(int), typeof(Thickness))]
internal sealed class FleetDepthToIndentConverter : IValueConverter
{
    private const double StepPixels = 14;

    public object Convert(object value, Type targetType, object parameter, CultureInfo culture) =>
        new Thickness(value is int depth ? depth * StepPixels : 0, 0, 0, 0);

    public object ConvertBack(object value, Type targetType, object parameter, CultureInfo culture) =>
        throw new NotSupportedException();
}
