/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Per-tab chart-helper forwarders. The stateful shapes (legend-panel tracking, the empty-state chart) live in
/// <see cref="ChartRenderHelper"/> and these instance forwarders keep the Render* call sites unchanged. The stateless theme,
/// axis-color and y-limit shapes delegate to <see cref="ChartStyle"/>.
/// </summary>
public partial class ViewerServerTab
{
    private readonly ChartRenderHelper _chartHelper = new();
    private FirstPaintLoading? _firstPaint;
    /// <summary>#8647: "Loading..." where a sub-tab's empty-state sentence goes until its first read returns.</summary>
    private FirstPaintLoading FirstPaint => _firstPaint ??= new FirstPaintLoading(_chartHelper, ApplyTheme,
        QueriesSubTabControl, FileIoSubTabs, BlockingSubTabs, SystemEventsSubTabControl);

    private void ShowFirstPaintLoading() => FirstPaint.Show((InnerTabs.SelectedItem as TabItem)?.Content as DependencyObject);

    private void ClearChart(ScottPlot.WPF.WpfPlot chart)
    {
        NoteDrawn(chart);
        _chartHelper.ClearChart(chart);
        ViewerChartCards.AttachChart(chart); // #8151: the clear swapped in a new plot
    }

    private void ShowChartLegend(ScottPlot.WPF.WpfPlot chart, bool oneRow = false) => _chartHelper.ShowChartLegend(chart, oneRow);

    private void RefreshEmptyChart(ScottPlot.WPF.WpfPlot chart, string legendText, string yAxisLabel)
    {
        NoteDrawn(chart);
        _chartHelper.RefreshEmptyChart(chart, legendText, yAxisLabel);
    }

    private static void ApplyTheme(ScottPlot.WPF.WpfPlot chart) => ChartStyle.ApplyThemeToChart(chart);

    private static void ReapplyAxisColors(ScottPlot.WPF.WpfPlot chart) => ChartStyle.ReapplyAxisColors(chart);

    private static void SetChartYLimitsWithLegendPadding(ScottPlot.WPF.WpfPlot chart, double dataYMin = 0, double dataYMax = 0)
        => ChartStyle.SetChartYLimitsWithLegendPadding(chart, dataYMin, dataYMax);
}
