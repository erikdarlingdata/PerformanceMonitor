/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Input;
using System.Windows.Media;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Queries, Query Heatmap sub-tab: query counts per (5-minute bin x per-execution magnitude bucket), copied from Lite's
/// <c>ServerTab.Charts.cs</c> (<c>UpdateQueryHeatmapChart</c>) and read from <see cref="ViewerDataService.GetQueryHeatmapAsync"/>.
/// X is the column index, so bin starts are text labels through <see cref="ViewerTimeHelper.ForDisplay"/>. The right-click menu
/// is built inline (Lite's <c>ContextMenuHelper</c> is Lite-only) with ScottPlot's default responses removed
/// (<see cref="RemoveScottPlotContextMenuResponses"/>).
/// </summary>
public partial class ViewerServerTab
{
    private HeatmapResult? _lastHeatmapResult;

    /// <summary>The newest heatmap read that has drawn, so a failure after its draw leaves the chart.</summary>
    private int _heatmapDrawnClaim;
    private ScottPlot.Plottables.Heatmap? _heatmapPlottable;
    private Popup? _heatmapPopup;
    private TextBlock? _heatmapPopupText;
    private DateTime _lastHeatmapHoverUpdate;

    /// <summary>Themes the heatmap chart up front, builds the hover popup, and wires the drill-down
    /// context menu. Called from <see cref="InitializeQueriesTab"/> after InitializeComponent.</summary>
    private void InitializeQueryHeatmap()
    {
        ApplyTheme(QueryHeatmapChart);
        QueryHeatmapChart.Refresh();

        /* Query heatmap hover popup (copied from Lite's ServerTab.xaml.cs). */
        _heatmapPopupText = new TextBlock
        {
            Foreground = new SolidColorBrush(Color.FromRgb(0xE0, 0xE0, 0xE0)),
            FontSize = 13,
            MaxWidth = 450,
            TextTrimming = TextTrimming.CharacterEllipsis,
        };
        _heatmapPopup = new Popup
        {
            PlacementTarget = QueryHeatmapChart,
            Placement = PlacementMode.Relative,
            IsHitTestVisible = false,
            AllowsTransparency = true,
            Child = new Border
            {
                Background = new SolidColorBrush(Color.FromRgb(0x33, 0x33, 0x33)),
                BorderBrush = new SolidColorBrush(Color.FromRgb(0x55, 0x55, 0x55)),
                BorderThickness = new Thickness(1),
                CornerRadius = new CornerRadius(3),
                Padding = new Thickness(8, 4, 8, 4),
                Child = _heatmapPopupText,
            },
        };

        WireHeatmapDrillDownMenu();
    }

    /// <summary>
    /// Builds the heatmap's right-click menu: the "Show Active Queries at This Time" item at the TOP of the chart's copy/save/export
    /// menu (<see cref="BuildChartContextMenu"/>, which already takes right-click over from ScottPlot). The Opened handler
    /// resolves the time bin under the cursor and the Click routes it to <see cref="OnHeatmapDrillDown"/>.
    /// </summary>
    private void WireHeatmapDrillDownMenu()
    {
        var menu = BuildChartContextMenu(QueryHeatmapChart, "Query_Heatmap",
            exportRows: () => _lastHeatmapResult is { } shown ? ChartExportRows.OfHeatmap(shown.TimeBuckets, shown.BucketLabels, shown.Intensities) : []);
        var drillItem = new MenuItem { Header = "Show _Active Queries at This Time" };
        menu.Items.Insert(0, drillItem);
        menu.Items.Insert(1, new Separator());

        menu.Opened += (_, _) =>
        {
            if (_lastHeatmapResult == null || _heatmapPlottable == null || _lastHeatmapResult.TimeBuckets.Length == 0)
            {
                drillItem.IsEnabled = false;
                return;
            }

            var pos = Mouse.GetPosition(QueryHeatmapChart);
            var dpi = VisualTreeHelper.GetDpi(QueryHeatmapChart);
            var pixel = new ScottPlot.Pixel((float)(pos.X * dpi.DpiScaleX), (float)(pos.Y * dpi.DpiScaleY));
            var coords = QueryHeatmapChart.Plot.GetCoordinates(pixel);
            var (col, _) = _heatmapPlottable.GetIndexes(coords);
            if (col >= 0 && col < _lastHeatmapResult.TimeBuckets.Length)
            {
                drillItem.Tag = _lastHeatmapResult.TimeBuckets[col];
                drillItem.IsEnabled = true;
            }
            else
            {
                drillItem.IsEnabled = false;
            }
        };

        drillItem.Click += (_, _) =>
        {
            if (drillItem.Tag is DateTime bucketTime)
                _ = OnHeatmapDrillDown(bucketTime);
        };
    }

    /// <summary>Loads the Query Heatmap sub-tab for the combo's current metric over the window.</summary>
    private async Task LoadQueryHeatmapAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        /* #9887: the slow-load line names this sub-tab and its reads (see LoadQueryStoreRegressionsAsync). */
        timer?.Surface = "Queries > Query Heatmap";
        await ReadAndDrawQueryHeatmapAsync((HeatmapMetric)HeatmapMetricCombo.SelectedIndex, startUtc, endUtc, timer);
    }

    /// <summary>
    /// Reads the heatmap for <paramref name="metric"/> over the window, draws it, and raises the "Showing since" banner (#4966).
    /// The chart draws one column per 5-minute bin that holds a row, so a stretch with no row cannot tell a server that did not
    /// exist yet from a quiet one. The banner names the earlier of the coverage start and the first column drawn. The read has
    /// no row cap, so only that rule applies.
    /// </summary>
    private async Task ReadAndDrawQueryHeatmapAsync(HeatmapMetric metric, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        var gen = _loads.Claim(nameof(ReadAndDrawQueryHeatmapAsync));
        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await ReadAndDrawQueryHeatmapAsync(gen, metric, startUtc, endUtc, timer);
        }
        catch (Exception ex) when (_loads.Superseded(nameof(ReadAndDrawQueryHeatmapAsync), gen))
        {
            _ = ViewerRefreshFailure.Report($"{_server.DisplayName}: Queries > Query Heatmap", null, clock.ElapsedMilliseconds, ex, hasRange: true);
        }
        catch (Exception ex) when (_heatmapDrawnClaim != gen && !ViewerReadScope.Current.IsCancellationRequested)
        {
            EmptyFailedQueryHeatmap(NotLoadedText("Queries > Query Heatmap", timer?.FailedRead(ex)?.Phase, ex));
            throw;
        }
    }

    private async Task ReadAndDrawQueryHeatmapAsync(int gen, HeatmapMetric metric, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var dataStartTask = Timed(timer, "data start", QueriesReadsOverride?.HeatmapDataStart?.Invoke(startUtc, endUtc) ?? _dataService.GetQueryHeatmapDataStartAsync(_server.ServerId, startUtc, endUtc));
        var dataReadTask = Timed(timer, "heatmap read", QueriesReadsOverride?.Heatmap?.Invoke(metric, startUtc, endUtc) ?? _dataService.GetQueryHeatmapAsync(_server.ServerId, metric, startUtc, endUtc, databaseNames: SelectedDatabaseFilter));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Query Heatmap");
        var result = dataReadTask.Result;
        /* The hourly cell table holds no hour raw lacks, so the raw rows judged here are the ones the chart can draw. */
        var unwatched = result.TimeBuckets.Length == 0
            ? await _dataService.EmptyRangeClaimAsync(_server.ServerId, "query_stats", startUtc, endUtc, readRaw: true)
            : null;
        if (_loads.Superseded(nameof(ReadAndDrawQueryHeatmapAsync), gen))
        {
            return;
        }

        _heatmapDrawnClaim = gen;
        UpdateQueryHeatmapChart(result);
        ChartPanel.ShowUnwatched(QueryHeatmapChart, unwatched);
        await Task.WhenAny(dataStartTask);
        if (_loads.Superseded(nameof(ReadAndDrawQueryHeatmapAsync), gen))
        {
            return;
        }

        await ShowEventDataStartAsync(QueryHeatmapTruncationBanner, dataStartTask, "Query Heatmap", startUtc, result.TimeBuckets.Select(t => (DateTime?)t));
    }

    /// <summary>#13846: a failed read leaves no cell of the earlier range or metric, also not for the hover, the drill-down and the export.</summary>
    private void EmptyFailedQueryHeatmap(string text)
    {
        _lastHeatmapResult = null;
        _heatmapPlottable = null;
        _heatmapPopup?.IsOpen = false;
        MarkNotLoaded(QueryHeatmapChart, text);
        QueryHeatmapTruncationBanner.Visibility = Visibility.Collapsed;
    }

    private async void HeatmapMetric_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!IsLoaded) return;
        var timer = new ViewerLoadTimer();
        try
        {
            var (startUtc, endUtc) = GetWindowUtc();
            var metric = (HeatmapMetric)HeatmapMetricCombo.SelectedIndex;
            await ReadAndDrawQueryHeatmapAsync(metric, startUtc, endUtc, timer);
        }
        catch (Exception ex)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: Queries > Query Heatmap", timer, ex, hasRange: true));
        }
    }

    /// <summary>#8224: how far below the data the heatmap's colour range starts, as a share of the data's span, so the smallest count is not drawn at the colormap's dark end.</summary>
    private const double HeatmapLowCountLift = 0.5;

    private void UpdateQueryHeatmapChart(HeatmapResult result)
    {
        ClearChart(QueryHeatmapChart);
        ApplyTheme(QueryHeatmapChart);

        _lastHeatmapResult = result;

        if (result.TimeBuckets.Length == 0 || result.BucketLabels.Length == 0)
        {
            RefreshEmptyChart(QueryHeatmapChart, "Query Heatmap", "");
            return;
        }

        int numRows = result.Intensities.GetLength(0);
        int numCols = result.Intensities.GetLength(1);

        // Log1p scaling; NaN for empty cells so they render as background.
        var scaled = new double[numRows, numCols];
        for (int r = 0; r < numRows; r++)
        {
            for (int c = 0; c < numCols; c++)
            {
                scaled[r, c] = result.Intensities[r, c] > 0
                    ? Math.Log(1 + result.Intensities[r, c])
                    : double.NaN;
            }
        }

        var heatmap = QueryHeatmapChart.Plot.Add.Heatmap(scaled);
        _heatmapPlottable = heatmap;
        heatmap.FlipVertically = true; // row 0 ("0-1ms") at bottom, row 6 (">100s") at top
        heatmap.Colormap = new ScottPlot.Colormaps.Viridis();
        heatmap.NaNCellColor = QueryHeatmapChart.Plot.DataBackground.Color;
        /* #8224: an empty cell is the background, so no cell is at 0, and a count of one at the colormap's dark end was all but
           invisible on the Dark data background. The colour range starts below the data by half its span, so the smallest
           count is drawn a third of the way up the ramp (a visible blue in every theme) and the largest keeps the top. */
        double maxScaled = 0;
        for (int r = 0; r < numRows; r++)
            for (int c = 0; c < numCols; c++)
                if (!double.IsNaN(scaled[r, c]) && scaled[r, c] > maxScaled) maxScaled = scaled[r, c];
        heatmap.ManualRange = new ScottPlot.Range(-maxScaled * HeatmapLowCountLift, maxScaled > 0 ? maxScaled : 1);

        // Let ScottPlot use default extent (0..numCols, 0..numRows).
        // Use manual tick labels for both axes instead.
        ReapplyAxisColors(QueryHeatmapChart);

        // X-axis: time labels at column positions
        // #8220: one line per label, and as many labels as the axis has room for at the moment of each render (a fixed ~12 touched at 900x600).
        var xTicks = new PerformanceMonitor.Ui.HeatmapLabelTicks(numCols, i =>
        {
            var t = ViewerTimeHelper.ForDisplay(result.TimeBuckets[i]);
            return t.ToString("M/d HH:mm");
        }, horizontal: true, timeOf: i => ViewerTimeHelper.ForDisplay(result.TimeBuckets[i]));
        QueryHeatmapChart.Plot.Axes.Bottom.TickGenerator = xTicks;
        QueryHeatmapChart.Plot.Axes.Bottom.TickLabelStyle.ForeColor = QueryHeatmapChart.Plot.Axes.Left.TickLabelStyle.ForeColor;

        // Y-axis: bucket labels
        var yTicks = new PerformanceMonitor.Ui.HeatmapLabelTicks(result.BucketLabels.Length, i => result.BucketLabels[i], horizontal: false);
        QueryHeatmapChart.Plot.Axes.Left.TickGenerator = yTicks;

        // Axis limits match default heatmap extent
        QueryHeatmapChart.Plot.Axes.SetLimitsX(-0.5, numCols - 0.5);
        QueryHeatmapChart.Plot.Axes.SetLimitsY(-0.5, numRows - 0.5);

        // Colorbar with real query counts (undo log1p for tick labels)
        var colorBar = new ScottPlot.Panels.ColorBar(heatmap, ScottPlot.Edge.Right);
        colorBar.Label = "Query Count";
        colorBar.LabelStyle.ForeColor = QueryHeatmapChart.Plot.Axes.Bottom.TickLabelStyle.ForeColor;
        colorBar.LabelStyle.Bold = false; // #8224: the same style as every axis unit (ChartStyle.ApplyAxisTitleStyle)
        colorBar.LabelStyle.FontSize = (float)PerformanceMonitor.Ui.ChartAxisTitle.BaseFontSize;
        colorBar.Axis.TickLabelStyle.ForeColor = QueryHeatmapChart.Plot.Axes.Bottom.TickLabelStyle.ForeColor;
        colorBar.Axis.TickLabelStyle.FontSize = 13;
        double maxRaw = 0;
        for (int r = 0; r < numRows; r++)
            for (int c = 0; c < numCols; c++)
                if (result.Intensities[r, c] > maxRaw) maxRaw = result.Intensities[r, c];
        /* No "0": an empty cell is the background, not the ramp's floor. #8224: the round values present and the maximum, with a round
           value left out when its label would touch the maximum's or its neighbour's at the bar's length at each render. */
        int[] niceValues = { 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000 };
        var roundTicks = niceValues.Where(n => n <= maxRaw).Select(n => (Math.Log(1 + n), n.ToString("N0"))).ToList();
        colorBar.Axis.TickGenerator = new PerformanceMonitor.Ui.ColorBarCountTicks(roundTicks, (Math.Log(1 + maxRaw), ((int)maxRaw).ToString("N0")));
        QueryHeatmapChart.Plot.Axes.AddPanel(colorBar);
        _chartHelper.SetLegendPanel(QueryHeatmapChart, colorBar);

        /* #8224: the card names the chart and the metric picker names the metric, so the plot draws no title of its own. */
        QueryHeatmapChart.Refresh();
    }

    private void HeatmapChart_MouseLeave(object sender, MouseEventArgs e)
    {
        if (_heatmapPopup != null) _heatmapPopup.IsOpen = false;
    }

    private void HeatmapChart_MouseMove(object sender, MouseEventArgs e)
    {
        if (_heatmapPopup == null || _heatmapPopupText == null || _heatmapPlottable == null) return;
        if (_lastHeatmapResult == null || _lastHeatmapResult.TimeBuckets.Length == 0) return;

        var now = DateTime.UtcNow;
        if ((now - _lastHeatmapHoverUpdate).TotalMilliseconds < 50) return;
        _lastHeatmapHoverUpdate = now;

        var pos = e.GetPosition(QueryHeatmapChart);
        var dpi = VisualTreeHelper.GetDpi(QueryHeatmapChart);
        var pixel = new ScottPlot.Pixel(
            (float)(pos.X * dpi.DpiScaleX),
            (float)(pos.Y * dpi.DpiScaleY));
        var coords = QueryHeatmapChart.Plot.GetCoordinates(pixel);

        int numRows = _lastHeatmapResult.Intensities.GetLength(0);
        int numCols = _lastHeatmapResult.Intensities.GetLength(1);

        // Default heatmap extent (no custom Position): cols = 0..numCols, rows = 0..numRows.
        // GetIndexes returns bitmap indices. With FlipVertically=true, flip row for data index.
        var (col, rowIdx) = _heatmapPlottable.GetIndexes(coords);
        int row = (numRows - 1) - rowIdx;

        if (row < 0 || row >= numRows || col < 0 || col >= numCols)
        {
            _heatmapPopup.IsOpen = false;
            return;
        }

        long count = (long)_lastHeatmapResult.Intensities[row, col];
        if (count == 0)
        {
            _heatmapPopup.IsOpen = false;
            return;
        }

        var cell = _lastHeatmapResult.CellDetails[row, col];
        /* Worded in the display zone with the UTC offset added in the repeated hour of an autumn change, so two
           bins an hour apart do not both read 01:30:00 (#4766; Lite's heatmap hover does the same). */
        var time = DisplayZone.Format(_lastHeatmapResult.TimeBuckets[col], ViewerTimeHelper.CurrentDisplayZone(), "HH:mm:ss");
        var bucketLabel = row < _lastHeatmapResult.BucketLabels.Length
            ? _lastHeatmapResult.BucketLabels[row]
            : "?";

        var tipText = $"{time}  |  {bucketLabel}  |  {PerformanceMonitor.Common.QueryHeatmapCellText.CountText(count)}";
        if (cell != null && !string.IsNullOrEmpty(cell.TopQueryText))
        {
            // Single line, collapse whitespace, truncate
            var flat = System.Text.RegularExpressions.Regex.Replace(cell.TopQueryText, @"\s+", " ").Trim();
            if (flat.Length > 60) flat = flat[..60] + "...";
            tipText += $"\n{flat}";
        }
        _heatmapPopupText.Text = tipText;

        _heatmapPopup.HorizontalOffset = pos.X + 15;
        _heatmapPopup.VerticalOffset = pos.Y + 15;
        _heatmapPopup.IsOpen = true;
    }

    /// <summary>The store's naive-UTC window a heatmap drill opens: 5 minutes before the clicked bin to 10 minutes
    /// after it, so the bin and its neighbours are covered (pure, unit-tested).</summary>
    internal static (DateTime FromUtc, DateTime ToUtc) HeatmapDrillWindowUtc(DateTime bucketTimeUtc)
    {
        return (bucketTimeUtc.AddMinutes(-5), bucketTimeUtc.AddMinutes(10));
    }

    /// <summary>
    /// Heatmap to Active Queries drill-down: opens Active Queries over a window around the clicked 5-minute bin (-5/+10 min, so
    /// the bin and its neighbours). The bin time is naive UTC (date_bin over collection_time), which the Active Queries read takes
    /// as is, and only the indicator's words are in the display zone (<see cref="DrillDownIndicatorText"/>).
    /// </summary>
    private async Task OnHeatmapDrillDown(DateTime bucketTimeUtc)
    {
        var (fromUtc, toUtc) = HeatmapDrillWindowUtc(bucketTimeUtc);
        var indicator = DrillDownIndicatorText(fromUtc, toUtc, ViewerTimeHelper.CurrentDisplayZone());
        await NavigateToActiveQueriesForWindowAsync(fromUtc, toUtc, indicator);
    }
}
