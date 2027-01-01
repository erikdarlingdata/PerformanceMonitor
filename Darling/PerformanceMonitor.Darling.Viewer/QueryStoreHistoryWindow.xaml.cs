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
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Query Store per-row double-click history window, from Lite's <c>Windows/QueryStoreHistoryWindow.xaml.cs</c>. Shows the
/// selected query's (by query_id, across every plan) metric trend, one chart series per plan_id so plan switches are visible,
/// plus a filterable grid of snapshots. Reads come from <see cref="ViewerDataService.GetQueryStoreHistoryAsync"/>. "View Plan"
/// and Download show the STORED plan for the row's plan_id (<see cref="ViewerDataService.GetQueryStorePlanTextAsync"/>), and
/// "Get Actual Plan (re-run)" asks the service to RE-EXECUTE by QueryId.
/// </summary>
public partial class QueryStoreHistoryWindow : Window
{
    private readonly ViewerDataService _dataService;
    private readonly int _serverId;
    private readonly string _serverName;
    private readonly string _databaseName;
    private readonly long _queryId;
    private readonly long _planId;
    private readonly string _queryText;
    private readonly DateTime _startUtc;
    private readonly DateTime _endUtc;
    private List<ViewerQueryStoreHistoryRow> _historyData = new();
    private ChartHoverHelper? _chartHover;
    private ScottPlot.IPanel? _legendPanel;
    private readonly DataGridFilterManager<ViewerQueryStoreHistoryRow> _filterManager;
    private Popup? _filterPopup;
    private ColumnFilterPopup? _filterPopupContent;
    private BackgroundCancelSource? _actualPlanCts;

    /// <summary>View Plan's read of one stored plan, the store's unless a test sets it.</summary>
    internal Func<ViewerQueryStoreHistoryRow?, Task<string?>> ReadPlanText { get; set; }

    public QueryStoreHistoryWindow(
        ViewerDataService dataService, int serverId, string serverName, string databaseName, long queryId, long planId,
        string queryText, DateTime startUtc, DateTime endUtc)
    {
        InitializeComponent();
        /* Opens taller than a 768 screen's work area, so cap it to the work area of the monitor it is on the way the Add Server
           dialog does, once there is an HWND to ask which monitor, and again when the window is dragged to another. */
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        LocationChanged += (_, _) => WindowWorkArea.Clamp(this);
        _dataService = dataService;
        _serverId = serverId;
        _serverName = serverName;
        _databaseName = databaseName;
        _queryId = queryId;
        ReadPlanText = row => _dataService.GetQueryStorePlanTextAsync(_serverId, _databaseName, _queryId, row?.PlanId ?? _planId, row?.QueryPlanHash);
        _planId = planId;
        _queryText = queryText;
        if (queryText == QueryStoreTextStore.TextNotKept)
        {
            /* The id belongs to another statement now, so a re-run is not of the query this window shows (#14224). */
            HistoryDataGrid.ContextMenu!.Items.OfType<MenuItem>().Single(item => item.Tag is "ActualPlan").IsEnabled = false;
        }

        _startUtc = startUtc;
        _endUtc = endUtc;

        _filterManager = new DataGridFilterManager<ViewerQueryStoreHistoryRow>(HistoryDataGrid);
        DataGridFilterColumns.AddFilterButtons(HistoryDataGrid, Filter_Click);
        _filterManager.UpdateFilterButtonStyles();

        var displayText = queryText.Length > 120 ? queryText[..120] + "..." : queryText;
        QueryIdentifierText.Text = $"Query Store History: Query {queryId} in [{databaseName}]";
        SummaryText.Text = displayText;
        Loaded += async (_, _) => await LoadHistoryAsync();
        ThemeManager.ThemeChanged += OnThemeChanged;
        Closed += (_, _) => { ThemeManager.ThemeChanged -= OnThemeChanged; _actualPlanCts?.Cancel(); };
    }

    private async Task LoadHistoryAsync()
    {
        try
        {
            DateTime? rawStart = null;
            _historyData = await _dataService.GetQueryStoreHistoryAsync(_serverId, _databaseName, _queryId, _startUtc, _endUtc, at => rawStart = at, default);
            _filterManager.UpdateData(_historyData);
            ApplyDefaultDescendingByCollectionTime();

            if (_historyData.Count > 0)
            {
                /* #5306: each Query Store interval counts once, at its latest snapshot. The grid lists every snapshot
                   (an interval collected N times is N rows with a growing count), so adding the column up counted it
                   about N times. The samples count, the first and last times and the plan count below are not totals
                   of the counts: they read the rows as they are. */
                var totalExec = ViewerQueryStoreHistoryRow.TotalExecutions(_historyData);
                var planCount = _historyData.Select(r => r.PlanId).Distinct().Count();
                var first = ViewerTimeHelper.FormatForDisplay(_historyData.First().CollectionTime, "MM/dd HH:mm");
                var last = ViewerTimeHelper.FormatForDisplay(_historyData.Last().CollectionTime, "MM/dd HH:mm");
                SummaryText.Text = $"{PerformanceMonitor.Ui.HistorySampleSummary.Span(_historyData.Count, first, last)}, " +
                                   $"Total Executions: {totalExec:N0}, " +
                                   (planCount > 1 ? $"{planCount} different plans" : "Single plan");
            }
            else
            {
                /* #13021: a range the collector did not watch says so. A start older than raw can read the interval table. */
                PerformanceMonitor.Ui.EmptyState.SetMessage(SummaryText, await _dataService.EmptyRangeClaimAsync(_serverId, "query_store", _startUtc, _endUtc, readRaw: !QueryStoreIntervalWide.StartIsOlderThanRaw(_startUtc))
                    ?? "No history data found for this query in this window.");
            }

            /* #13010: raw answered a range it holds only part of. */
            if (rawStart is { } since)
            {
                SummaryText.Text += $" | Showing since {ViewerServerTab.BannerTime(since)}";
            }

            UpdateChart();
        }
        catch (Exception ex)
        {
            SummaryText.Text = $"Error loading history: {ex.Message}";
        }
    }

    /// <summary>
    /// Defaults the history grid to newest-first, reordering ONLY the grid's view. The SQL read stays ascending because the chart
    /// re-sorts per plan group and the summary reads <c>First()</c>/<c>Last()</c>. Skipped when a sort exists.
    /// </summary>
    private void ApplyDefaultDescendingByCollectionTime()
    {
        if (HistoryDataGrid.Items.SortDescriptions.Count != 0)
            return;

        HistoryDataGrid.Items.SortDescriptions.Add(new System.ComponentModel.SortDescription(
            nameof(ViewerQueryStoreHistoryRow.CollectionTime), System.ComponentModel.ListSortDirection.Descending));
    }

    private void UpdateChart()
    {
        if (_historyData == null || _historyData.Count == 0)
        {
            HistoryChart.Plot.Clear();
            HistoryChart.Refresh();
            return;
        }

        if (_legendPanel != null)
        {
            HistoryChart.Plot.Axes.Remove(_legendPanel);
            _legendPanel = null;
        }
        HistoryChart.Plot.Clear();

        var selected = MetricSelector.SelectedItem as ComboBoxItem;
        var tag = selected?.Tag?.ToString() ?? "AvgCpuTimeMs";
        var label = selected?.Content?.ToString() ?? "Avg CPU (ms)";

        var unit = tag.Contains("Ms") ? "ms" : "";
        if (_chartHover == null)
            _chartHover = new ChartHoverHelper(HistoryChart, unit, displayZone: ViewerTimeHelper.CurrentDisplayZone);
        else
            _chartHover.Unit = unit;
        _chartHover.Clear();

        // One series per plan so plan switches/regressions are visible — same as Lite / the Dashboard drilldown.
        var planGroups = _historyData.GroupBy(r => r.PlanId).OrderBy(g => g.Key).ToList();
        var colors = ChartPalette.CyclingPalette.Select(ScottPlot.Color.FromHex).ToArray();

        int colorIndex = 0;
        foreach (var planGroup in planGroups)
        {
            var ordered = planGroup.OrderBy(r => r.CollectionTime).ToList();
            var xs = ordered.Select(r => r.CollectionTime.ToOADate()).ToArray();
            var ys = ordered.Select(r => GetMetricValue(r, tag)).ToArray();

            var scatter = HistoryChart.Plot.Add.TimeSeries(xs, ys);
            scatter.Color = colors[colorIndex % colors.Length];
            ChartStyle.StyleScatter(scatter);
            var seriesLabel = planGroups.Count > 1 ? $"Plan {planGroup.Key}" : label;
            scatter.LegendText = seriesLabel;
            _chartHover.Add(scatter, seriesLabel);
            colorIndex++;
        }

        HistoryChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        if (planGroups.Count > 1)
        {
            _legendPanel = HistoryChart.Plot.ShowLegend(ScottPlot.Edge.Bottom);
            HistoryChart.Plot.Legend.FontSize = 12;
        }
        ApplyTheme(HistoryChart);

        HistoryChart.Refresh();
    }

    /// <summary>Projects one history row to the metric the selector shows — the chart's Y value. Pure +
    /// static for unit testing (mirrors Lite's GetMetricValue switch).</summary>
    internal static double GetMetricValue(ViewerQueryStoreHistoryRow row, string tag) => tag switch
    {
        "AvgCpuTimeMs" => row.AvgCpuTimeMs,
        "AvgDurationMs" => row.AvgDurationMs,
        "AvgLogicalReads" => row.AvgLogicalReads,
        "AvgRowcount" => row.AvgRowcount,
        "ExecutionCount" => row.ExecutionCount,
        "TotalCpuMs" => row.TotalCpuMs,
        "TotalDurationMs" => row.TotalDurationMs,
        _ => row.AvgCpuTimeMs
    };

    private void MetricSelector_SelectionChanged(object sender, SelectionChangedEventArgs e) { if (IsLoaded) UpdateChart(); }

    private static void ApplyTheme(ScottPlot.WPF.WpfPlot chart) => ChartStyle.ApplyMinimalChartTheme(chart);

    private void OnThemeChanged(string _)
    {
        ApplyTheme(HistoryChart);
        HistoryChart.Refresh();
        _filterManager.UpdateFilterButtonStyles();
    }

    // ── Stored plan surface (viewer has no live server — Lite's live fetch becomes a stored read) ──

    private async void DownloadPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn) return;
        // Rows can span multiple plans — download the plan for THIS row, not the launching one.
        var row = btn.DataContext as ViewerQueryStoreHistoryRow;
        var rowPlanId = row?.PlanId ?? _planId;
        if (string.IsNullOrEmpty(_databaseName) || rowPlanId == 0) return;

        btn.IsEnabled = false;
        btn.Content = "...";
        try
        {
            var plan = await _dataService.GetQueryStorePlanTextAsync(_serverId, _databaseName, _queryId, rowPlanId, row?.QueryPlanHash);
            /* A closed window shows no dialog (#13503, #13834). */
            if (this.IsGone()) return;

            if (string.IsNullOrEmpty(plan))
            {
                MessageBox.Show(this, "No plan stored for this plan ID.",
                    "Plan Not Found", MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }

            if (FileSaveHelper.SavePlanFile(plan, $"qs_plan_{_queryId}_{rowPlanId}")) btn.Content = "Saved";
            return;
        }
        catch (Exception ex)
        {
            if (this.IsGone()) return;

            MessageBox.Show(this, $"Could not read this Query Store plan from the store: {ex.Message}. If this repeats, check the Viewer log (sidebar: View Log).", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            if (btn.Content is "...")
                btn.Content = "Download";
            btn.IsEnabled = true;
        }
    }

    private ViewerQueryStoreHistoryRow? SelectedRow =>
        (HistoryDataGrid.CurrentItem ?? HistoryDataGrid.SelectedItem) as ViewerQueryStoreHistoryRow;

    /// <summary>"View Plan" — shows the selected row's stored Query Store plan in a shared
    /// <see cref="PlanViewerControl"/> floated above this window. No live "Get Actual Plan".</summary>
    private async void ViewPlan_Click(object sender, RoutedEventArgs e)
    {
        var row = SelectedRow;
        var planId = row?.PlanId ?? _planId;
        string? planXml;
        try
        {
            planXml = await ReadPlanText(row);
        }
        catch (Exception ex)
        {
            if (this.IsGone()) return;

            MessageBox.Show(this, $"Could not read this Query Store plan from the store: {ex.Message}. If this repeats, check the Viewer log (sidebar: View Log).", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
            return;
        }

        if (this.IsGone())
        {
            return;
        }

        if (string.IsNullOrEmpty(planXml))
        {
            InAppMessage.Show(this, "No Plan Available",
                "No plan stored for this plan ID.");
            return;
        }

        var label = $"Est Plan - QS {_queryId}/{planId}";
        var viewer = new PlanViewerControl();
        viewer.AnalyzerConfig = ViewerSettings.CurrentAnalyzerConfig;
        try
        {
            viewer.ServerMetadata = await _dataService.GetPlanAnalysisServerMetadataAsync(_serverId, _databaseName);
            await viewer.LoadPlan(planXml, label, _queryText);
        }
        catch (Exception ex)
        {
            viewer.Cleanup();
            if (this.IsGone()) return;
            MessageBox.Show(this, $"Failed to load the execution plan:\n\n{ex.Message}",
                "Plan Load Error", MessageBoxButton.OK, MessageBoxImage.Warning);
            return;
        }

        if (GraphViewerWindow.ShowGraph(this, viewer, label) is not { } window)
        {
            viewer.Cleanup();
            return;
        }

        window.Closed += (_, _) => viewer.Cleanup();
    }

    /// <summary>"Get Actual Plan" — asks the SERVICE to RE-EXECUTE this Query Store query (SET STATISTICS XML) and
    /// floats the captured actual plan. The request holds the id, the database and the digest of the text the prompt shows, and
    /// the service runs its stored text only when that matches (#14224). Shared consent + data-modification flag + read-only guard via
    /// <see cref="ViewerActualPlanFlow"/>.</summary>
    private async void GetActualPlan_Click(object sender, RoutedEventArgs e)
    {
        if (_queryId == 0) return;

        var planId = SelectedRow?.PlanId ?? _planId;
        var label = $"Actual Plan - QS {_queryId}/{planId}";

        _actualPlanCts?.Dispose();
        _actualPlanCts = new BackgroundCancelSource();

        var capture = await ViewerActualPlanFlow.RequestActualPlanAsync(
            this, _dataService, _serverId, _serverName, _databaseName,
            queryText: null, fetchPlanXml: null, argsJson: "",
            onStarted: () => System.Windows.Input.Mouse.OverrideCursor = System.Windows.Input.Cursors.Wait,
            onFinished: () => System.Windows.Input.Mouse.OverrideCursor = null,
            _actualPlanCts.Token,
            queryStoreQueryId: _queryId);

        if (capture != null)
            await ViewerActualPlanFlow.OpenFloatingPlanAsync(this, _dataService, _serverId, capture.PlanXml, label, capture.QueryText, _databaseName);
    }

    // ── Column Filter Popup (mirrors WaitDrillDownWindow / ViewerServerTab.Filters.cs) ──

    private void EnsureFilterPopup()
    {
        if (_filterPopup == null)
        {
            _filterPopupContent = new ColumnFilterPopup();
            _filterPopup = new Popup
            {
                Child = _filterPopupContent,
                StaysOpen = false,
                Placement = PlacementMode.Bottom,
                AllowsTransparency = true
            };
        }
    }

    private void Filter_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button button || button.Tag is not string columnName) return;

        EnsureFilterPopup();

        _filterPopupContent!.FilterApplied -= FilterPopup_FilterApplied;
        _filterPopupContent.FilterCleared -= FilterPopup_FilterCleared;
        _filterPopupContent.FilterApplied += FilterPopup_FilterApplied;
        _filterPopupContent.FilterCleared += FilterPopup_FilterCleared;

        _filterManager.Filters.TryGetValue(columnName, out var existingFilter);
        _filterPopupContent.Initialize(columnName, existingFilter, columnHeader: ColumnFilterPopup.ColumnHeaderFor(button));

        _filterPopup!.PlacementTarget = button;
        _filterPopup.IsOpen = true;
    }

    private void FilterPopup_FilterApplied(object? sender, FilterAppliedEventArgs e)
    {
        if (_filterPopup != null) _filterPopup.IsOpen = false;
        _filterManager.SetFilter(e.FilterState);
    }

    private void FilterPopup_FilterCleared(object? sender, EventArgs e)
    {
        if (_filterPopup != null) _filterPopup.IsOpen = false;
    }

    // ── Copy / Export / Close ──

    private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);
    private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);
    private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);
    private void ExportToCsv_Click(object sender, RoutedEventArgs e) => DataGridExport.ExportToCsv(sender, "query_store_history", ViewerExportSettings.CsvSeparator);

    private void Close_Click(object sender, RoutedEventArgs e) => Close();
}
