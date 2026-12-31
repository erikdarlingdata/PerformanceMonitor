/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Media;
using System.Windows.Media.Imaging;
using PerformanceMonitor.Ui;

namespace Darling.Tests;

/// <summary>
/// #8223: reads a grid as it renders at a given width: each column's header (its text, whether it carries a filter button, where its text
/// ends) and the first row's cell (where its value ends, whether the text is trimmed with an ellipsis and what the tooltip holds). Every
/// figure comes from the realized controls, never from the XAML. Shared by Lite.Tests (by <c>Compile Include</c>) and Darling.Tests,
/// because the two apps carry the same grids.
/// </summary>
internal static class GridPolishProbe
{
    /// <summary>What one column looks like once the grid has rendered.</summary>
    internal sealed class Col
    {
        internal string Header = "";
        internal bool Filter;
        /// <summary>Left edge of the header, from the left edge of the grid.</summary>
        internal double Left;
        internal double Width;
        /// <summary>Gap between the end of the header's content and the header's right edge.</summary>
        internal double HeaderGapRight;
        /// <summary>Gap between the end of the first row's value and its cell's right edge; null when the cell shows no text.</summary>
        internal double? ValueGapRight;
        internal bool Trimmed;
        internal string? Tooltip;
        internal string? Value;
        internal double ValueNaturalWidth;
        internal double ValueBoxWidth;
        internal double CellWidth;
        /// <summary>How far the grid scrolls sideways (the same for every column of one grid): a column ending past the viewport is reachable when it ends within this much more.</summary>
        internal double Scrollable;

        public override string ToString() => $"'{Header}' left {Left:0} width {Width:0} filter {Filter}";
    }

    /// <summary>Shows <paramref name="grid"/> alone at <paramref name="width"/> px with <paramref name="rows"/> bound and reads its columns.</summary>
    internal static List<Col> Measure(DataGrid grid, IList rows, double width, string? png = null) =>
        Layout(grid, rows, width, Read, png);

    /// <summary>The grid's trailing filler header (the blank header cell right of the last column, when the columns do not fill the grid): its width and the right border it draws.</summary>
    internal sealed record Filler(double Width, double BorderRight);

    /// <summary>Shows the grid, binds <paramref name="rows"/>, and reads the filler header; null when the grid has none (its columns fill it).</summary>
    internal static Filler? MeasureFiller(DataGrid grid, IList rows, double width, string? png = null) =>
        Layout(grid, rows, width, ReadFiller, png);

    private static Filler? ReadFiller(DataGrid grid)
    {
        var header = ClippedTextProbe.Descendants(grid).OfType<DataGridColumnHeader>().FirstOrDefault(h => h.Column is null);
        if (header is null || header.ActualWidth < 1)
        {
            return null;
        }

        var border = ClippedTextProbe.Descendants(header).OfType<Border>().FirstOrDefault();
        return new Filler(header.ActualWidth, border?.BorderThickness.Right ?? 0);
    }

    private static T Layout<T>(DataGrid grid, IList rows, double width, Func<DataGrid, T> read, string? png)
    {
        var window = new Window { Content = grid, Width = width, Height = 600, Left = 0, Top = 0 };
        StaTestThread.ShowOffScreen(window);
        try
        {
            ClippedTextProbe.Settle(window);
            grid.ItemsSource = rows;
            ClippedTextProbe.Settle(window);
            var found = read(grid);
            if (png is not null)
            {
                Png(grid, png);
            }

            return found;
        }
        finally
        {
            window.Content = null;
            window.Close();
        }
    }

    /// <summary>
    /// #11847: a grid that virtualizes its columns keeps a header element for a column past the viewport whose content (a StackPanel with the filter button and
    /// the title) is not in the visual tree or not laid out yet, so such a header is not one the probe can read: it is scrolled into view like a column with no header at all.
    /// </summary>
    private static bool Laid(DataGridColumnHeader header) => header.Content is not UIElement content || (VisualTreeHelper.GetParent(content) is not null && content.IsMeasureValid && content.IsArrangeValid);

    private static bool IsInside(DependencyObject element, DependencyObject ancestor)
    {
        for (var parent = VisualTreeHelper.GetParent(element); parent is not null; parent = VisualTreeHelper.GetParent(parent))
        {
            if (parent == ancestor)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// #10111: a grid with column virtualization (the Query Store grid) realizes only the columns in the viewport, so a column past the right edge has
    /// no header and no cell until it is scrolled into view. Each column is scrolled into view before it is read, and its left edge is reported from
    /// the unscrolled grid, so a figure means the same with or without column virtualization.
    /// </summary>
    private static List<Col> Read(DataGrid grid)
    {
        var found = new List<Col>();
        var scroller = grid.Template?.FindName("DG_ScrollViewer", grid) as ScrollViewer;
        var scrollable = scroller?.ScrollableWidth ?? 0;

        var all = ClippedTextProbe.Descendants(grid).ToList();

        foreach (var column in grid.Columns.OrderBy(c => c.DisplayIndex))
        {
            var header = all.OfType<DataGridColumnHeader>().FirstOrDefault(h => ReferenceEquals(h.Column, column) && Laid(h));

            if (header is null && column.Visibility == Visibility.Visible && grid.Items.Count > 0 && Window.GetWindow(grid) is { } window)
            {
                grid.ScrollIntoView(grid.Items[0], column);
                ClippedTextProbe.Settle(window);
                all = ClippedTextProbe.Descendants(grid).ToList();
                header = all.OfType<DataGridColumnHeader>().FirstOrDefault(h => ReferenceEquals(h.Column, column) && Laid(h));
            }

            if (header is null)
            {
                continue;
            }

            var row = all.OfType<DataGridRow>().OrderBy(r => r.GetIndex()).FirstOrDefault();
            var cells = row is null ? new List<DataGridCell>() : ClippedTextProbe.Descendants(row).OfType<DataGridCell>().ToList();
            var buttons = ClippedTextProbe.Descendants(header).OfType<Button>().ToList();
            var texts = ClippedTextProbe.Descendants(header).OfType<TextBlock>().Where(b => b.Text.Length > 0 && !buttons.Any(x => IsInside(b, x))).ToList();
            var col = new Col
            {
                Header = texts.FirstOrDefault()?.Text ?? header.Content?.ToString() ?? "",
                Filter = ClippedTextProbe.Descendants(header).OfType<Button>().Any(b => b.Tag is string),
                Left = header.TransformToAncestor(grid).Transform(new Point(0, 0)).X + (scroller?.HorizontalOffset ?? 0),
                Width = header.ActualWidth,
                Scrollable = scrollable,
            };

            var contentRight = 0.0;
            foreach (var block in texts)
            {
                contentRight = Math.Max(contentRight, block.TransformToAncestor(header).TransformBounds(new Rect(0, 0, block.ActualWidth, block.ActualHeight)).Right);
            }

            foreach (var button in ClippedTextProbe.Descendants(header).OfType<Button>())
            {
                contentRight = Math.Max(contentRight, button.TransformToAncestor(header).TransformBounds(new Rect(0, 0, button.ActualWidth, button.ActualHeight)).Right);
            }

            col.HeaderGapRight = header.ActualWidth - contentRight;

            var cell = cells.FirstOrDefault(c => c.Column == header.Column);
            var block1 = cell is null ? null : ClippedTextProbe.Descendants(cell).OfType<TextBlock>().FirstOrDefault(b => b.Text.Length > 0);
            if (cell is not null && block1 is not null)
            {
                col.Value = block1.Text;
                col.ValueNaturalWidth = ClippedTextProbe.NaturalWidth(block1);
                col.ValueBoxWidth = block1.ActualWidth;
                col.CellWidth = cell.ActualWidth;
                var rightAligned = block1.TextAlignment == TextAlignment.Right || block1.HorizontalAlignment == HorizontalAlignment.Right;
                var box = block1.TransformToAncestor(cell).TransformBounds(new Rect(0, 0, block1.ActualWidth, block1.ActualHeight));
                var end = rightAligned ? box.Right : box.Left + Math.Min(col.ValueNaturalWidth, box.Width);
                col.ValueGapRight = cell.ActualWidth - end;
                col.Trimmed = block1.TextTrimming != TextTrimming.None;
                col.Tooltip = block1.ToolTip is { } own ? TooltipText(own, block1) : TooltipText(cell.ToolTip, cell);
            }

            found.Add(col);
        }

        return found;
    }

    /// <summary>The text a tooltip shows on <paramref name="target"/>. A wrapping tooltip reads it from its placement target, which WPF sets only when it opens.</summary>
    private static string? TooltipText(object? tooltip, FrameworkElement target)
    {
        if (tooltip is not ToolTip tip)
        {
            return tooltip as string;
        }

        if (tip.Content is not TextBlock content)
        {
            return tip.Content as string;
        }

        tip.PlacementTarget = target;
        target.Dispatcher.Invoke(() => { }, System.Windows.Threading.DispatcherPriority.Background);
        return content.Text;
    }

    /// <summary>What a column header paints with: the header control's own background, text colour and padding, as rendered.</summary>
    internal sealed record HeaderLook(string Header, string Background, string Foreground, Thickness Padding);

    private static string Paint(Brush? brush) => brush is SolidColorBrush solid ? solid.Color.ToString(CultureInfo.InvariantCulture) : brush?.GetType().Name ?? "none";

    internal static List<HeaderLook> ReadHeaderLooks(DataGrid grid) =>
        ClippedTextProbe.Descendants(grid).OfType<DataGridColumnHeader>().Where(h => h.Column is not null).OrderBy(h => h.Column.DisplayIndex)
            .Select(h => new HeaderLook(
                ClippedTextProbe.Descendants(h).OfType<TextBlock>().FirstOrDefault(b => b.Text.Length > 0 && !ClippedTextProbe.Descendants(h).OfType<Button>().Any(x => IsInside(b, x)))?.Text ?? h.Content?.ToString() ?? "",
                Paint(h.Background), Paint(h.Foreground), h.Padding))
            .ToList();

    /// <summary>
    /// Shows <paramref name="grid"/> alone with <paramref name="rows"/> bound, as built under the theme already loaded, then switches the live theme
    /// through <see cref="ThemeManager.Apply"/> to each of <paramref name="switchTo"/> in turn (what Settings does), reading every header's look after each
    /// one. The first entry is the grid as built. The caller sets <see cref="ThemeManager.ThemeUriProvider"/> to its app's theme files first.
    /// </summary>
    internal static List<(string Theme, List<HeaderLook> Looks)> HeaderLooksAfterThemeSwitches(DataGrid grid, IList rows, double width, string built, IEnumerable<string> switchTo, Func<string, string?>? png = null)
    {
        var window = new Window { Content = grid, Width = width, Height = 600, Left = 0, Top = 0 };
        StaTestThread.ShowOffScreen(window);
        try
        {
            ClippedTextProbe.Settle(window);
            grid.ItemsSource = rows;
            ClippedTextProbe.Settle(window);
            var found = new List<(string, List<HeaderLook>)> { (built, ReadHeaderLooks(grid)) };
            if (png?.Invoke(built) is { } builtPng)
            {
                Png(grid, builtPng);
            }

            foreach (var theme in switchTo)
            {
                ThemeManager.Apply(theme);
                ClippedTextProbe.Settle(window);
                found.Add((theme, ReadHeaderLooks(grid)));
                if (png?.Invoke(theme) is { } themePng)
                {
                    Png(grid, themePng);
                }
            }

            return found;
        }
        finally
        {
            window.Content = null;
            window.Close();
        }
    }

    /// <summary>The visible width of the grid's cells: columns whose left edge is at or past this are off screen until the grid scrolls.</summary>
    internal static double Viewport(DataGrid grid) =>
        (grid.Template?.FindName("DG_ScrollViewer", grid) as ScrollViewer)?.ViewportWidth ?? grid.ActualWidth;

    /// <summary>Sample rows for a row type: a string property reads as its own name, a number grows by row, so a column's cells hold realistic text.</summary>
    internal static List<object> Rows(Type type, int count, IDictionary<string, object?>? values = null)
    {
        var rows = new List<object>();
        for (var i = 0; i < count; i++)
        {
            rows.Add(Make(type, i, values));
        }

        return rows;
    }

    /// <summary>
    /// A sample instance of <paramref name="type"/>: through its parameterless constructor with every writable property set, or through its widest
    /// constructor (a record's, or a row class over a record) with each argument sampled by its own name and type.
    /// </summary>
    private static object Make(Type type, int i, IDictionary<string, object?>? values)
    {
        var ctor = type.GetConstructor(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance, Type.EmptyTypes)
            ?? type.GetConstructors().OrderByDescending(c => c.GetParameters().Length).First();
        var args = ctor.GetParameters().Select(p => Sample(p.ParameterType, p.Name ?? "", i, values, constructorArgument: true)).ToArray();
        var instance = ctor.Invoke(args);
        foreach (var property in type.GetProperties(BindingFlags.Public | BindingFlags.Instance).Where(p => p.CanWrite && p.GetIndexParameters().Length == 0))
        {
            var value = Sample(property.PropertyType, property.Name, i, values, constructorArgument: false);
            if (value is not null)
            {
                property.SetValue(instance, value);
            }
        }

        return instance;
    }

    private static object? Sample(Type propertyType, string name, int i, IDictionary<string, object?>? values, bool constructorArgument)
    {
        var target = Nullable.GetUnderlyingType(propertyType) ?? propertyType;
        if (values is not null)
        {
            var key = values.Keys.FirstOrDefault(k => string.Equals(k, name, StringComparison.OrdinalIgnoreCase));
            if (key is not null)
            {
                var fixedValue = values[key];
                return fixedValue is null || fixedValue.GetType() == target ? fixedValue : Convert.ChangeType(fixedValue, target, CultureInfo.InvariantCulture);
            }
        }

        if (target == typeof(string))
        {
            return $"{name} {i + 1}";
        }

        if (target == typeof(int))
        {
            return 1234 * (i + 1);
        }

        if (target == typeof(long))
        {
            return 1234567L * (i + 1);
        }

        if (target == typeof(double))
        {
            return 12.3456 * (i + 1);
        }

        if (target == typeof(decimal))
        {
            return 12.3456m * (i + 1);
        }

        if (target == typeof(bool))
        {
            return true;
        }

        if (target == typeof(DateTime))
        {
            return new DateTime(2026, 11, 7, 9, 30, 0, DateTimeKind.Utc).AddMinutes(-i);
        }

        if (target.IsEnum)
        {
            return Enum.GetValues(target).GetValue(0);
        }

        /* A constructor argument that is itself a class (the record a row class is built over) is sampled the same way; a property that is none of the types above stays as it is. */
        return constructorArgument && target.IsClass && target.Namespace is not null && !target.Namespace.StartsWith("System", StringComparison.Ordinal)
            ? Make(target, i, values)
            : null;
    }

    /// <summary>Writes the grid as a PNG, for a person to look at.</summary>
    internal static void Png(FrameworkElement element, string path)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        var dpi = VisualTreeHelper.GetDpi(element);
        var bitmap = new RenderTargetBitmap(
            Math.Max(1, (int)Math.Ceiling(element.ActualWidth * dpi.DpiScaleX)), Math.Max(1, (int)Math.Ceiling(element.ActualHeight * dpi.DpiScaleY)),
            dpi.PixelsPerInchX, dpi.PixelsPerInchY, PixelFormats.Pbgra32);
        bitmap.Render(element);
        var encoder = new PngBitmapEncoder();
        encoder.Frames.Add(BitmapFrame.Create(bitmap));
        using var stream = File.Create(path);
        encoder.Save(stream);
    }

    /// <summary>The folder PNGs go to when a person asks for them (an environment variable), otherwise none are written.</summary>
    internal static string? PngPath(string tab, string grid, string theme, double width)
    {
        var dir = Environment.GetEnvironmentVariable("GRID_POLISH_PNG_DIR");
        return string.IsNullOrEmpty(dir) ? null : Path.Combine(dir, $"{tab}-{grid}-{theme}-{width.ToString("0", CultureInfo.InvariantCulture)}.png");
    }
}
