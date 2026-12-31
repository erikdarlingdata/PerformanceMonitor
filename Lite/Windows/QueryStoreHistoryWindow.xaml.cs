/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Services;
using ScottPlot;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitorLite.Windows;

public partial class QueryStoreHistoryWindow : Window
{
    private readonly LocalDataService _dataService;
    private readonly int _serverId;
    private readonly string _databaseName;
    private readonly long _queryId;
    private readonly long _planId;
    private readonly int _hoursBack;
    /// <summary>The range the grid was read over when it is not hours back from now (naive UTC), else null.</summary>
    private readonly DateTime? _fromUtc;
    private readonly DateTime? _toUtc;
    private readonly string? _connectionString;
    private readonly string _queryText;
    /// <summary>The zone the tab shows times in: the tick labels and the hover read it each time they draw, and the summary reads it when the history loads.</summary>
    private readonly Func<TimeZoneInfo> _displayZone;
    private readonly PlanNavigationController _planActions;
    private List<QueryStoreHistoryRow> _historyData = new();
    private ChartHoverHelper? _chartHover;
    private ScottPlot.IPanel? _legendPanel;
    private DataGridFilterManager<QueryStoreHistoryRow>? _filterManager;
    private Popup? _filterPopup;
    private ColumnFilterPopup? _filterPopupContent;

    public QueryStoreHistoryWindow(LocalDataService dataService, int serverId, string serverName, string databaseName, long queryId, long planId, string queryText, int hoursBack, string? connectionString, Func<TimeZoneInfo> displayZone, DateTime? fromUtc = null, DateTime? toUtc = null)
    {
        InitializeComponent();
        /* Opens taller than a 768 screen's work area, so cap it to the work area of the monitor it is on the way the Add Server
           dialog does, once there is an HWND to ask which monitor, and again when the window is dragged to another. */
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        LocationChanged += (_, _) => WindowWorkArea.Clamp(this);
        _dataService = dataService;
        _serverId = serverId;
        _databaseName = databaseName;
        _queryId = queryId;
        _planId = planId;
        _hoursBack = hoursBack;
        _fromUtc = fromUtc;
        _toUtc = toUtc;
        _connectionString = connectionString;
        _displayZone = displayZone;
        _queryText = queryText;

        _planActions = new PlanNavigationController(
            this,
            async (xml, label, qt) => await PlanViewerWindow.ShowPlanAsync(
                this, xml, label, qt, await System.Threading.Tasks.Task.Run(() => _dataService.GetServerMetadataForPlanAnalysisAsync(_serverId))),
            /* #4348: the re-run's plan comes from the monitored server, not the collected rows, so it is judged here. */
            async (db, qt, est, iso, ct) => await LivePlanDisplay.FilterAsync(await ActualPlanExecutor.ExecuteForActualPlanAsync(
                _connectionString ?? "", db, qt, est, iso, isAzureSqlDb: false, timeoutSeconds: 0, ct,
                productName: "SQL Server Performance Monitor Lite")),
            serverName);

        _filterManager = new DataGridFilterManager<QueryStoreHistoryRow>(HistoryDataGrid);
        DataGridFilterColumns.AddFilterButtons(HistoryDataGrid, Filter_Click);
        _filterManager.UpdateFilterButtonStyles();

        var displayText = queryText.Length > 120 ? queryText[..120] + "..." : queryText;
        QueryIdentifierText.Text = $"Query Store History: Query {queryId} in [{databaseName}]";
        SummaryText.Text = displayText;
        Loaded += async (_, _) => await LoadHistoryAsync();
        ThemeManager.ThemeChanged += OnThemeChanged;
        Closed += (s, e) => ThemeManager.ThemeChanged -= OnThemeChanged;
    }

    private async System.Threading.Tasks.Task LoadHistoryAsync()
    {
        try
        {
            /* #5457: off the UI thread: the read takes the store read lock, which an archive or compaction pass can hold. */
            _historyData = await System.Threading.Tasks.Task.Run(() => _dataService.GetQueryStoreHistoryAsync(_serverId, _databaseName, _queryId, _hoursBack, _fromUtc, _toUtc));
            /* #4766: the grid words each row's times in this window's own zone, as the chart and the summary below do,
               not in whichever server's tab is selected when the row is drawn (this window stays open after another
               tab is selected). Set before the rows reach the grid. */
            foreach (var row in _historyData)
            {
                row.Zone = _displayZone;
            }

            _filterManager!.UpdateData(_historyData);
            ApplyDefaultDescendingByCollectionTime();

            if (_historyData.Count > 0)
            {
                /* #5306: each Query Store interval counts once, at its latest snapshot. The grid lists every snapshot
                   (an interval collected N times is N rows with a growing count), so adding the column up counted it
                   about N times. The samples count, the first and last times and the plan count below are not totals
                   of the counts: they read the rows as they are. */
                var totalExec = QueryStoreHistoryRow.TotalExecutions(_historyData);
                var planCount = _historyData.Select(r => r.PlanId).Distinct().Count();
                var zone = _displayZone();
                var first = ServerTimeHelper.FormatInstant(_historyData.First().CollectionTime, zone, "MM/dd HH:mm");
                var last = ServerTimeHelper.FormatInstant(_historyData.Last().CollectionTime, zone, "MM/dd HH:mm");
                SummaryText.Text = $"{PerformanceMonitor.Ui.HistorySampleSummary.Span(_historyData.Count, first, last)}, " +
                                   $"Total Executions: {totalExec:N0}, " +
                                   (planCount > 1 ? $"{planCount} different plans" : "Single plan");
            }
            else
            {
                /* #13021: a range the collector did not watch says so. */
                var emptyZone = _displayZone();
                PerformanceMonitor.Ui.EmptyState.SetMessage(SummaryText, await System.Threading.Tasks.Task.Run(() => _dataService.EmptyRangeClaimAsync(_serverId, "query_store", _hoursBack, _fromUtc, _toUtc, emptyZone))
                    ?? "No history data found for this query in this window.");
            }

            UpdateChart();
        }
        catch (Exception ex)
        {
            SummaryText.Text = $"Error loading history: {DuckDbMemoryLimitSetting.Describe(ex)}";
        }
    }

    /// <summary>
    /// #12805: the grid opens newest first, as the Viewer's does. Only the grid's view is reordered: the read stays ascending for
    /// the chart and the summary. Skipped when a sort exists.
    /// </summary>
    private void ApplyDefaultDescendingByCollectionTime()
    {
        if (HistoryDataGrid.Items.SortDescriptions.Count != 0)
            return;

        HistoryDataGrid.Items.SortDescriptions.Add(new System.ComponentModel.SortDescription(
            nameof(QueryStoreHistoryRow.CollectionTime), System.ComponentModel.ListSortDirection.Descending));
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
            _chartHover = new ChartHoverHelper(HistoryChart, unit, displayZone: _displayZone);
        else
            _chartHover.Unit = unit;
        _chartHover.Clear();

        // One series per plan so plan switches/regressions are visible — same as the Dashboard drilldown.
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

        /* #4766: X is the collection time as stored, the naive-UTC instant. The display mode reaches only the
           text: the tick labels here, the hover, and the summary's first and last times. */
        HistoryChart.Plot.Axes.DateTimeTicksBottomUtc(_displayZone);
        if (planGroups.Count > 1)
        {
            _legendPanel = HistoryChart.Plot.ShowLegend(ScottPlot.Edge.Bottom);
            HistoryChart.Plot.Legend.FontSize = 12;
        }
        ApplyTheme(HistoryChart);

        HistoryChart.Refresh();
    }

    private static double GetMetricValue(QueryStoreHistoryRow row, string tag) => tag switch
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

    private async void DownloadPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn) return;
        // Rows can now span multiple plans — download the plan for THIS row, not the launching one.
        var rowPlanId = (btn.DataContext as QueryStoreHistoryRow)?.PlanId ?? _planId;
        if (string.IsNullOrEmpty(_connectionString) || string.IsNullOrEmpty(_databaseName) || rowPlanId == 0) return;

        btn.IsEnabled = false;
        btn.Content = "...";
        try
        {
            var plan = await LivePlanDisplay.FilterAsync(await LocalDataService.FetchQueryStorePlanAsync(_connectionString, _databaseName, rowPlanId));
            /* A closed window shows no dialog (#13503, #13834). */
            if (this.IsGone()) return;

            if (string.IsNullOrEmpty(plan))
            {
                MessageBox.Show("No query plan found in Query Store for this plan ID.", "Plan Not Found", MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }

            FileSaveHelper.SavePlanFile(plan, $"qs_plan_{_queryId}_{rowPlanId}");
        }
        catch (Exception ex)
        {
            if (this.IsGone()) return;

            MessageBox.Show($"Could not download the plan: {DuckDbMemoryLimitSetting.Describe(ex)}. If this repeats, check the Lite log.", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            btn.Content = "Download Plan";
            btn.IsEnabled = true;
        }
    }

    private static void ApplyTheme(ScottPlot.WPF.WpfPlot chart) => ChartStyle.ApplyMinimalChartTheme(chart);

    private void OnThemeChanged(string _)
    {
        ApplyTheme(HistoryChart);
        HistoryChart.Refresh();
        _filterManager?.UpdateFilterButtonStyles();
    }

    #region Column Filter Popup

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
        if (_filterManager == null) return;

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
        if (_filterPopup != null)
            _filterPopup.IsOpen = false;
        _filterManager?.SetFilter(e.FilterState);
    }

    private void FilterPopup_FilterCleared(object? sender, EventArgs e)
    {
        if (_filterPopup != null)
            _filterPopup.IsOpen = false;
    }

    #endregion

    private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);
    private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);
    private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);
    private void ExportToCsv_Click(object sender, RoutedEventArgs e) => DataGridExport.ExportToCsv(sender, "query_store_history", App.CsvSeparator);

    private long SelectedPlanId =>
        ((HistoryDataGrid.CurrentItem ?? HistoryDataGrid.SelectedItem) as QueryStoreHistoryRow)?.PlanId ?? _planId;

    private async System.Threading.Tasks.Task<string?> FetchPlanAsync(long planId)
    {
        if (string.IsNullOrEmpty(_connectionString) || planId == 0) return null;
        return await LivePlanDisplay.FilterAsync(await LocalDataService.FetchQueryStorePlanAsync(_connectionString, _databaseName, planId));
    }

    private async void ViewPlan_Click(object sender, RoutedEventArgs e)
    {
        var planId = SelectedPlanId;
        await _planActions.ViewPlanAsync(() => FetchPlanAsync(planId), $"Est Plan - QS {_queryId}/{planId}", _queryText);
    }

    private async void GetActualPlan_Click(object sender, RoutedEventArgs e)
    {
        /* #5639: the selected row's plan feeds the data-modification check, read before the prompt (read-only);
           a failed lookup is the same as no plan, and the warning shows. */
        var planId = SelectedPlanId;
        await _planActions.GetActualPlanAsync(_queryText, _databaseName, $"Actual Plan - QS {_queryId}",
            fetchPlanXml: () => FetchPlanAsync(planId));
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();
}

