/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Data;
using System.Windows.Media;
using Microsoft.Win32;
using ScottPlot.WPF;
using PerformanceMonitor.Ui;
using static PerformanceMonitor.Ui.DataGridHelpers;

namespace PerformanceMonitorLite.Helpers;

/// <summary>
/// Shared context menu helpers for DataGrid copy/export and chart save/export operations.
/// </summary>
public static class ContextMenuHelper
{
    public static string GetCellValue(DataGridColumn col, object item)
    {
        if (col is DataGridBoundColumn boundCol
            && boundCol.Binding is Binding binding)
        {
            var prop = item.GetType().GetProperty(binding.Path.Path);
            return FormatForExport(prop?.GetValue(item));
        }

        if (col is DataGridTemplateColumn templateCol && templateCol.CellTemplate != null)
        {
            var content = templateCol.CellTemplate.LoadContent();
            if (content is TextBlock textBlock)
            {
                var textBinding = BindingOperations.GetBinding(textBlock, TextBlock.TextProperty);
                if (textBinding != null)
                {
                    var prop = item.GetType().GetProperty(textBinding.Path.Path);
                    return FormatForExport(prop?.GetValue(item));
                }
            }
        }

        return "";
    }

    /* One cell is copied exactly as it is: it is often query text on its way into SSMS, where a leading
       apostrophe would break it. Copy Row and Copy All Rows also turn a tab or line break inside a cell into a space and neutralize; the CSV
       export quotes such a cell and neutralizes. */
    public static void CopyCell(object sender)
    {
        var grid = FindParentDataGrid(sender);
        if (grid?.CurrentCell.Column == null || grid.CurrentItem == null) return;

        var value = DataGridExport.GetRawCellValue(grid.CurrentCell.Column, grid.CurrentItem);
        if (value.Length > 0) ClipboardText.TrySetDataObject(value);
    }

    public static void CopyRow(object sender)
    {
        var grid = FindParentDataGrid(sender);
        if (grid?.CurrentItem == null) return;

        var sb = new StringBuilder();
        foreach (var col in grid.Columns)
        {
            sb.Append(DataGridExport.GetClipboardCellValue(col, grid.CurrentItem));
            sb.Append('\t');
        }
        ClipboardText.TrySetDataObject(sb.ToString().TrimEnd('\t'));
    }

    public static void CopyAllRows(object sender)
    {
        var grid = FindParentDataGrid(sender);
        if (grid?.Items == null) return;

        var sb = new StringBuilder();

        foreach (var col in grid.Columns)
        {
            sb.Append(DataGridClipboardBehavior.GetHeaderText(col));
            sb.Append('\t');
        }
        sb.AppendLine();

        foreach (var item in grid.Items)
        {
            foreach (var col in grid.Columns)
            {
                sb.Append(DataGridExport.GetClipboardCellValue(col, item));
                sb.Append('\t');
            }
            sb.AppendLine();
        }

        ClipboardText.TrySetDataObject(sb.ToString());
    }

    public static void ExportToCsv(object sender, string defaultFilePrefix)
    {
        var grid = FindParentDataGrid(sender);
        if (grid?.Items == null || grid.Items.Count == 0) return;

        var dialog = new SaveFileDialog
        {
            Filter = "CSV files (*.csv)|*.csv|All files (*.*)|*.*",
            DefaultExt = ".csv",
            FileName = $"{defaultFilePrefix}_{DateTime.Now:yyyyMMdd_HHmmss}.csv"
        };

        if (dialog.ShowDialog() != true) return;

        var sb = new StringBuilder();
        var sep = App.CsvSeparator;

        var headers = new List<string>();
        foreach (var col in grid.Columns)
        {
            headers.Add(CsvEscape(DataGridClipboardBehavior.GetHeaderText(col), sep));
        }
        sb.AppendLine(string.Join(sep, headers));

        foreach (var item in grid.Items)
        {
            var values = new List<string>();
            foreach (var col in grid.Columns)
            {
                values.Add(CsvEscape(GetCellValue(col, item), sep));
            }
            sb.AppendLine(string.Join(sep, values));
        }

        try
        {
            File.WriteAllText(dialog.FileName, sb.ToString(), Encoding.UTF8);
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Could not write {dialog.FileName}: {ex.Message}", "Export Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    /* One formatter and one quoting rule for every grid copy and CSV export. The shared DataGridExport
       versions neutralize text that starts with a formula character (SpreadsheetText), so a cell of collected
       text is not evaluated when the copy or the CSV is opened in a spreadsheet. */
    private static string FormatForExport(object? value) => DataGridExport.FormatForExport(value);

    private static string CsvEscape(string value, string separator) => DataGridExport.CsvEscape(value, separator);

    /// <summary>The time text of a chart CSV export line, the format the export has always used.</summary>
    private const string ChartCsvTimeFormat = "yyyy-MM-dd HH:mm:ss";

    /// <summary>The name of the last column of a chart CSV export, the UTC offset of each row's instant.</summary>
    private const string ChartCsvOffsetColumn = "UTC offset";

    /// <summary>
    /// The header line of a chart's CSV export (#4766). The time column names its zone ("DateTime (UTC)"), and the last column, "UTC offset",
    /// tells apart the two rows that read the same wall time in the repeated hour of a fall-back day. Pure, so a test calls it without the WPF handler.
    /// </summary>
    internal static string ChartCsvHeader(string separator, TimeZoneInfo displayZone)
    {
        var time = $"DateTime ({displayZone.Id})";
        return string.Join(separator, new[] { CsvEscape(time, separator), "Series", "Value", ChartCsvOffsetColumn });
    }

    /// <summary>
    /// One data line of a chart's CSV export (#4766). The time is the naive-UTC plotted instant read in the zone (<see cref="DisplayZone.ToDisplay"/>),
    /// the wall time the chart's axis shows, as a plain date and time. The last cell is that instant's UTC offset (<see cref="DisplayZone.UtcOffsetText"/>):
    /// "-04:00" for the first 01:30 and "-05:00" for the second on a US Eastern change day. Pure, so a test calls it without the WPF handler.
    /// </summary>
    internal static string ChartCsvLine(double x, string seriesName, double y, string separator, TimeZoneInfo displayZone)
    {
        var plotted = DateTime.FromOADate(x);
        var shown = DisplayZone.ToDisplay(plotted, displayZone);
        return string.Join(separator, new[]
        {
            shown.ToString(ChartCsvTimeFormat, CultureInfo.InvariantCulture),
            CsvEscape(SpreadsheetText.Neutralize(seriesName), separator),
            y.ToString(CultureInfo.InvariantCulture),
            DisplayZone.UtcOffsetText(plotted, displayZone)
        });
    }

    /// <summary>
    /// Sets up a context menu for a ScottPlot chart: copy, save, open in a window, revert, export CSV.
    /// <paramref name="revertAction"/> lets a windowed caller (ServerTab) re-pin the X axis to its time window instead of
    /// AutoScale(), which re-introduces ScottPlot's side dead-space.
    /// <paramref name="displayZone"/> is the zone of the axis labels, which the CSV export writes times in and names in the header
    /// (#4766). It is a function so it is read at click time, and required because every chart plots naive UTC as X.
    /// </summary>
    public static ContextMenu SetupChartContextMenu(WpfPlot chart, string chartName, Func<TimeZoneInfo> displayZone, string? dataSource = null, Action<WpfPlot>? revertAction = null)
    {
        var contextMenu = new ContextMenu();

        // Copy Image
        var copyItem = new MenuItem { Header = "_Copy Image", Icon = new TextBlock { Text = "\U0001f4cb" } };
        copyItem.Click += (s, e) =>
        {
            var tempFile = Path.Combine(Path.GetTempPath(), $"chart_copy_{Guid.NewGuid()}.png");
            try
            {
                chart.Plot.SavePng(tempFile, (int)chart.ActualWidth, (int)chart.ActualHeight);
                var bitmap = new System.Windows.Media.Imaging.BitmapImage();
                bitmap.BeginInit();
                bitmap.CacheOption = System.Windows.Media.Imaging.BitmapCacheOption.OnLoad;
                bitmap.UriSource = new Uri(tempFile);
                bitmap.EndInit();
                bitmap.Freeze();
                ClipboardText.TrySetDataObject(new DataObject(DataFormats.Bitmap, bitmap));
            }
            finally
            {
                if (File.Exists(tempFile)) File.Delete(tempFile);
            }
        };
        contextMenu.Items.Add(copyItem);

        // Save Image As
        var saveItem = new MenuItem { Header = "_Save Image As...", Icon = new TextBlock { Text = "\U0001f4be" } };
        saveItem.Click += (s, e) =>
        {
            var timestamp = DateTime.Now.ToString("yyyy-MM-dd_HH-mm-ss", CultureInfo.InvariantCulture);
            var defaultFileName = $"{chartName}_{timestamp}.png";
            var saveDialog = new SaveFileDialog
            {
                Filter = "PNG Image|*.png|JPEG Image|*.jpg|BMP Image|*.bmp",
                FileName = defaultFileName,
                DefaultExt = ".png"
            };
            if (saveDialog.ShowDialog() == true)
            {
                chart.Plot.SavePng(saveDialog.FileName, (int)chart.ActualWidth, (int)chart.ActualHeight);
            }
        };
        contextMenu.Items.Add(saveItem);

        // Open in New Window
        var openWindowItem = new MenuItem { Header = "_Open in New Window", Icon = new TextBlock { Text = "\U0001f5d7" } };
        openWindowItem.Click += (s, e) =>
        {
            var newWindow = new Window
            {
                Title = chartName.Replace("_", " ", StringComparison.Ordinal),
                Width = 800,
                Height = 600
            };
            var tempFile = Path.Combine(Path.GetTempPath(), $"chart_temp_{Guid.NewGuid()}.png");
            try
            {
                chart.Plot.SavePng(tempFile, 800, 600);
                var image = new System.Windows.Controls.Image();
                var bitmap = new System.Windows.Media.Imaging.BitmapImage();
                bitmap.BeginInit();
                bitmap.CacheOption = System.Windows.Media.Imaging.BitmapCacheOption.OnLoad;
                bitmap.UriSource = new Uri(tempFile);
                bitmap.EndInit();
                bitmap.Freeze();
                image.Source = bitmap;
                newWindow.Content = image;
            }
            finally
            {
                if (File.Exists(tempFile)) File.Delete(tempFile);
            }
            newWindow.Show();
        };
        contextMenu.Items.Add(openWindowItem);

        contextMenu.Items.Add(new Separator());

        // Revert (re-pin to the settable window when a revertAction is supplied; AutoScale otherwise)
        var autoscaleItem = new MenuItem { Header = "_Revert (or double-click)", Icon = new TextBlock { Text = "\u21a9" } };
        autoscaleItem.Click += (s, e) => RevertChart(chart, revertAction);
        contextMenu.Items.Add(autoscaleItem);

        contextMenu.Items.Add(new Separator());

        // Export Data to CSV
        var exportCsvItem = new MenuItem { Header = "_Export Data to CSV...", Icon = new TextBlock { Text = "\U0001f4ca" } };
        exportCsvItem.Click += (s, e) =>
        {
            var timestamp = DateTime.Now.ToString("yyyy-MM-dd_HH-mm-ss", CultureInfo.InvariantCulture);
            var defaultFileName = $"{chartName}_data_{timestamp}.csv";
            var saveDialog = new SaveFileDialog
            {
                Filter = "CSV Files|*.csv|All Files|*.*",
                FileName = defaultFileName,
                DefaultExt = ".csv"
            };
            if (saveDialog.ShowDialog() == true)
            {
                try
                {
                    var sb = new StringBuilder();
                    var sep = App.CsvSeparator;
                    var zone = displayZone();
                    sb.AppendLine(ChartCsvHeader(sep, zone));
                    var headerLength = sb.Length;

                    var plottables = chart.Plot.GetPlottables();
                    int seriesIndex = 1;
                    foreach (var plottable in plottables)
                    {
                        if (plottable is ScottPlot.Plottables.Scatter scatter)
                        {
                            var seriesName = scatter.LegendText ?? $"Series{seriesIndex}";
                            var points = PerformanceMonitor.Ui.EventSeries.DataPoints(scatter);

                            foreach (var point in points)
                            {
                                /* #1944's gap markers are fabricated mid-gap timestamps with NaN values -
                                   rendering artifacts, never collected data. Since #3653 A7 the perfmon chart
                                   also plots an UNKNOWABLE point (a stored interval of 0 - a restart's fabricated
                                   delta) as NaN at its real timestamp; it is a collection with no value, and
                                   exporting it as 0 would be the lie the chart stopped telling. Exports carry
                                   only real rows. */
                                if (double.IsNaN(point.Y))
                                {
                                    continue;
                                }

                                sb.AppendLine(ChartCsvLine(point.X, seriesName, point.Y, sep, zone));
                            }
                            seriesIndex++;
                        }
                    }

                    ChartHoverHelper.TryGetForChart(chart, out var hover);
                    foreach (var bar in ChartBarRows.Of(chart.Plot, hover is null ? null : hover.TimesFor))
                    {
                        sb.AppendLine(ChartCsvLine(bar.X, bar.Series, bar.Value, sep, zone));
                    }

                    if (sb.Length == headerLength)
                    {
                        MessageBox.Show("This chart has no data to export.", "Export Data to CSV", MessageBoxButton.OK, MessageBoxImage.Information);
                        return;
                    }

                    File.WriteAllText(saveDialog.FileName, sb.ToString(), Encoding.UTF8);
                    MessageBox.Show($"Data exported to:\n{saveDialog.FileName}", "Export Complete", MessageBoxButton.OK, MessageBoxImage.Information);
                }
                catch (Exception ex)
                {
                    MessageBox.Show($"Could not write {saveDialog.FileName}:\n\n{ex.Message}", "Export Error", MessageBoxButton.OK, MessageBoxImage.Error);
                }
            }
        };
        contextMenu.Items.Add(exportCsvItem);

        // Show Data Source (if provided)
        if (!string.IsNullOrEmpty(dataSource))
        {
            contextMenu.Items.Add(new Separator());

            var dataSourceItem = new MenuItem { Header = "Show _Data Source", Icon = new TextBlock { Text = "\u2139" } };
            dataSourceItem.Click += (s, e) =>
            {
                MessageBox.Show(
                    $"Data Source:\n\n{dataSource}",
                    "Chart Data Source",
                    MessageBoxButton.OK,
                    MessageBoxImage.Information);
            };
            contextMenu.Items.Add(dataSourceItem);
        }

        // Disable ScottPlot's default right-click context menu handling
        chart.UserInputProcessor.UserActionResponses.RemoveAll(r =>
            r.GetType().Name.Contains("Context", StringComparison.Ordinal) ||
            r.GetType().Name.Contains("RightClick", StringComparison.Ordinal) ||
            r.GetType().Name.Contains("Menu", StringComparison.Ordinal));

        // Use PreviewMouseRightButtonDown to show context menu before ScottPlot handles it
        chart.PreviewMouseRightButtonDown += (s, e) =>
        {
            e.Handled = true;
            contextMenu.PlacementTarget = chart;
            contextMenu.Placement = PlacementMode.MousePoint;
            contextMenu.IsOpen = true;
        };

        // Disable ScottPlot's default double-click behaviors
        chart.UserInputProcessor.UserActionResponses.RemoveAll(r =>
            r.GetType().Name.Contains("DoubleClick", StringComparison.Ordinal));

        // Use PreviewMouseDoubleClick for revert/autoscale
        chart.PreviewMouseDoubleClick += (s, e) =>
        {
            e.Handled = true;
            RevertChart(chart, revertAction);
        };

        return contextMenu;
    }

    /// <summary>
    /// Shared Revert body for the menu item and double-click. A ServerTab caller's <paramref name="revertAction"/> re-pins X to the settable window
    /// (and auto-fits Y). Windowless callers fall back to AutoScale. Both clear any click-isolate.
    /// </summary>
    private static void RevertChart(WpfPlot chart, Action<WpfPlot>? revertAction)
    {
        if (revertAction != null)
        {
            revertAction(chart);
            return;
        }

        // Clear an active click-isolate first so it doesn't leave series dimmed / state stale.
        if (ChartHoverHelper.TryGetForChart(chart, out var h)) h.Restore();
        chart.Plot.Axes.AutoScale();
        chart.Refresh();
    }
}
