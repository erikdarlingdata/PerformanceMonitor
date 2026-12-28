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
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Services;
using ScottPlot;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitorLite.Windows;

public partial class QueryStatsHistoryWindow : Window
{
    private readonly LocalDataService _dataService;
    private readonly int _serverId;
    private readonly string _databaseName;
    private readonly string _queryHash;
    private readonly int _hoursBack;
    /// <summary>The range the grid was read over when it is not hours back from now (naive UTC), else null.</summary>
    private readonly DateTime? _fromUtc;
    private readonly DateTime? _toUtc;
    private readonly string? _connectionString;
    private readonly string? _queryText;
    /// <summary>The zone the tab shows times in: the tick labels and the hover read it each time they draw, and the summary reads it when the history loads.</summary>
    private readonly Func<TimeZoneInfo> _displayZone;
    /// <summary>The opening tab's own server clock (#4766), read each time a server wall-clock column draws, so those columns stay on that server's clock while another server's tab is selected.</summary>
    private readonly Func<ServerClock> _serverClock;
    private readonly PlanNavigationController _planActions;
    private List<QueryStatsHistoryRow> _historyData = new();
    private ChartHoverHelper? _chartHover;
    private DataGridFilterManager<QueryStatsHistoryRow>? _filterManager;
    private Popup? _filterPopup;
    private ColumnFilterPopup? _filterPopupContent;

    public QueryStatsHistoryWindow(LocalDataService dataService, int serverId, string serverName, string databaseName, string queryHash, int hoursBack, string? queryText, string? connectionString, Func<TimeZoneInfo> displayZone, Func<ServerClock> serverClock, DateTime? fromUtc = null, DateTime? toUtc = null)
    {
        InitializeComponent();
        /* Opens taller than a 768 screen's work area, so cap it to the work area of the monitor it is on the way the Add Server
           dialog does, once there is an HWND to ask which monitor, and again when the window is dragged to another. */
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        LocationChanged += (_, _) => WindowWorkArea.Clamp(this);
        _dataService = dataService;
        _serverId = serverId;
        _databaseName = databaseName;
        _queryHash = queryHash;
        _hoursBack = hoursBack;
        _fromUtc = fromUtc;
        _toUtc = toUtc;
        _queryText = queryText;
        _connectionString = connectionString;
        _displayZone = displayZone;
        _serverClock = serverClock;

        _planActions = new PlanNavigationController(
            this,
            async (xml, label, qt) => await PlanViewerWindow.ShowPlanAsync(
                this, xml, label, qt, await System.Threading.Tasks.Task.Run(() => _dataService.GetServerMetadataForPlanAnalysisAsync(_serverId))),
            /* #4348: the re-run's plan comes from the monitored server, not the collected rows, so it is judged here. */
            async (db, qt, est, iso, ct) => await LivePlanDisplay.FilterAsync(await ActualPlanExecutor.ExecuteForActualPlanAsync(
                _connectionString ?? "", db, qt, est, iso, isAzureSqlDb: false, timeoutSeconds: 0, ct,
                productName: "SQL Server Performance Monitor Lite")),
            serverName,
            describeError: ex => DuckDbMemoryLimitSetting.Describe(ex));

        _filterManager = new DataGridFilterManager<QueryStatsHistoryRow>(HistoryDataGrid);
        DataGridFilterColumns.AddFilterButtons(HistoryDataGrid, Filter_Click);
        _filterManager.UpdateFilterButtonStyles();

        QueryIdentifierText.Text = $"Query Stats History: {queryHash} in [{databaseName}]";
        Loaded += async (_, _) => await LoadHistoryAsync();
        ThemeManager.ThemeChanged += OnThemeChanged;
        Closed += (s, e) => ThemeManager.ThemeChanged -= OnThemeChanged;
    }

    private async System.Threading.Tasks.Task LoadHistoryAsync()
    {
        try
        {
            /* #5457: off the UI thread: the read takes the store read lock, which an archive or compaction pass can hold. */
            _historyData = await System.Threading.Tasks.Task.Run(() => _dataService.GetQueryStatsHistoryAsync(_serverId, _databaseName, _queryHash, _hoursBack, _fromUtc, _toUtc));
            /* #4766: the grid words each row's times in this window's own zone, as the chart and the summary below do,
               not in whichever server's tab is selected when the row is drawn (this window stays open after another
               tab is selected). The columns that hold the server's own wall clock are converted on the opening tab's
               clock for the same reason. Set before the rows reach the grid. */
            foreach (var row in _historyData)
            {
                row.Zone = _displayZone;
                row.Clock = _serverClock;
            }

            _filterManager!.UpdateData(_historyData);
            ApplyDefaultDescendingByCollectionTime();

            if (_historyData.Count > 0)
            {
                var totalExec = _historyData.Sum(r => r.DeltaExecutions);
                var totalCpu = _historyData.Sum(r => r.DeltaCpuMs);
                var zone = _displayZone();
                var first = ServerTimeHelper.FormatInstant(_historyData.First().CollectionTime, zone, "MM/dd HH:mm");
                var last = ServerTimeHelper.FormatInstant(_historyData.Last().CollectionTime, zone, "MM/dd HH:mm");
                SummaryText.Text = $"{PerformanceMonitor.Ui.HistorySampleSummary.Span(_historyData.Count, first, last)}, " +
                                   $"Total Executions: {totalExec:N0}, Total CPU: {totalCpu:N1} ms";
            }
            else
            {
                /* #13021: a range the collector did not watch says so. */
                var emptyZone = _displayZone();
                PerformanceMonitor.Ui.EmptyState.SetMessage(SummaryText, await System.Threading.Tasks.Task.Run(() => _dataService.EmptyRangeClaimAsync(_serverId, "query_stats", _hoursBack, _fromUtc, _toUtc, emptyZone))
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
            nameof(QueryStatsHistoryRow.CollectionTime), System.ComponentModel.ListSortDirection.Descending));
    }

    private void UpdateChart()
    {
        if (_historyData == null || _historyData.Count == 0)
        {
            HistoryChart.Plot.Clear();
            HistoryChart.Refresh();
            return;
        }

        HistoryChart.Plot.Clear();

        var selected = MetricSelector.SelectedItem as ComboBoxItem;
        var tag = selected?.Tag?.ToString() ?? "AvgCpuMs";
        var label = selected?.Content?.ToString() ?? "Avg CPU (ms)";

        var xs = _historyData.Select(r => r.CollectionTime.ToOADate()).ToArray();
        var ys = _historyData.Select(r => GetMetricValue(r, tag)).ToArray();

        var scatter = HistoryChart.Plot.Add.TimeSeries(xs, ys);
        scatter.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("MetricTrend"));
        ChartStyle.StyleScatter(scatter);
        scatter.LegendText = label;

        var unit = tag.Contains("Ms") ? "ms" : "";
        if (_chartHover == null)
            _chartHover = new ChartHoverHelper(HistoryChart, unit, displayZone: _displayZone);
        else
            _chartHover.Unit = unit;
        _chartHover.Clear();
        _chartHover.Add(scatter, label);

        /* #4766: X is the collection time as stored, the naive-UTC instant. The display mode reaches only the
           text: the tick labels here, the hover, and the summary's first and last times. */
        HistoryChart.Plot.Axes.DateTimeTicksBottomUtc(_displayZone);
        ApplyTheme(HistoryChart);

        HistoryChart.Refresh();
    }

    private static double GetMetricValue(QueryStatsHistoryRow row, string tag) => tag switch
    {
        "AvgCpuMs" => row.AvgCpuMs,
        "AvgElapsedMs" => row.AvgElapsedMs,
        "AvgReads" => row.AvgReads,
        "DeltaExecutions" => row.DeltaExecutions,
        "DeltaCpuMs" => row.DeltaCpuMs,
        "DeltaLogicalReads" => row.DeltaLogicalReads,
        "DeltaSpills" => row.DeltaSpills,
        _ => row.AvgCpuMs
    };

    private void MetricSelector_SelectionChanged(object sender, SelectionChangedEventArgs e) { if (IsLoaded) UpdateChart(); }

    private async void DownloadPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn) return;
        if (string.IsNullOrEmpty(_queryHash)) return;

        btn.IsEnabled = false;
        btn.Content = "...";
        try
        {
            var source = "collected data";
            var read = await FetchRowPlanAsync(RowOf(sender), () => source = "live server");
            /* A closed window shows no dialog (#13503, #13834). */
            if (this.IsGone()) return;

            var plan = read.PlanXml;

            if (string.IsNullOrEmpty(plan))
            {
                MessageBox.Show(QueryHashIdentity.IsUnknown(_queryHash)
                    ? "Several statements without a query hash share this row, so no plan is looked up for it."
                    : "No plan stored for this query, and none in the live plan cache.", "Plan Not Found", MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }

            /* A plan the statement filter withheld whole is the marker, not a plan: say so before any note, save nothing. */
            if (WithheldPlanGuard.RefuseSave(plan)) return;

            if (read.IsOther)
            {
                MessageBox.Show(HistoryRowPlan.OtherPlanText, "Showing Another Plan", MessageBoxButton.OK, MessageBoxImage.Information);
            }

            if (FileSaveHelper.SavePlanFile(plan, $"query_plan_{_queryHash}")) btn.Content = $"Saved ({source})";
            return;
        }
        catch (Exception ex)
        {
            if (this.IsGone()) return;

            MessageBox.Show($"Could not download the plan: {DuckDbMemoryLimitSetting.Describe(ex)}. If this repeats, check the Lite log.", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            if (btn.Content is "...")
                btn.Content = "Download";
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
    private void ExportToCsv_Click(object sender, RoutedEventArgs e) => DataGridExport.ExportToCsv(sender, "query_stats_history", App.CsvSeparator);

    /// <summary>The row a plan action was raised for: the Download button's own row, else the grid's current one.</summary>
    private QueryStatsHistoryRow? RowOf(object sender) =>
        (sender as Button)?.DataContext as QueryStatsHistoryRow
        ?? (HistoryDataGrid.CurrentItem ?? HistoryDataGrid.SelectedItem) as QueryStatsHistoryRow;

    /// <summary>The row's plan from the collected data, then the live server, before any other plan of the query (#13520).</summary>
    private async System.Threading.Tasks.Task<HistoryRowPlan> FetchRowPlanAsync(QueryStatsHistoryRow? row, Action? onLive = null)
    {
        if (QueryHashIdentity.IsUnknown(_queryHash)) return new HistoryRowPlan(null, IsOther: false);
        return await HistoryRowPlan.FetchAsync(row?.QueryPlanHash, async planHash =>
        {
            return await HistoryRowPlan.StoredThenLiveAsync(
                () => System.Threading.Tasks.Task.Run(() => _dataService.GetCachedQueryPlanAsync(_serverId, _queryHash, planHash, DatabaseOf(planHash))),
                async () =>
                {
                    if (string.IsNullOrEmpty(_connectionString)) return null;
                    var plan = await LivePlanDisplay.FilterAsync(await LocalDataService.FetchQueryPlanOnDemandAsync(_connectionString, _queryHash, planHash, DatabaseOf(planHash)));
                    if (!string.IsNullOrEmpty(plan)) onLive?.Invoke();
                    return plan;
                });
        });
    }

    /// <summary>The row's own plan is one of the window's database. Another plan, shown as such, can be of any.</summary>
    private string? DatabaseOf(string? planHash) => planHash is null ? null : _databaseName;

    private async System.Threading.Tasks.Task<string?> FetchPlanAsync() => (await FetchRowPlanAsync(row: null)).PlanXml;

    private async void ViewPlan_Click(object sender, RoutedEventArgs e)
    {
        var row = RowOf(sender);
        await ViewRowPlanAsync(() => FetchRowPlanAsync(row), $"Est Plan - {_queryHash}");
    }

    /* #12805: the plan the server's cache holds now, not the stored one. */
    private async System.Threading.Tasks.Task<HistoryRowPlan> FetchCachedPlanAsync(QueryStatsHistoryRow? row)
    {
        if (QueryHashIdentity.IsUnknown(_queryHash) || string.IsNullOrEmpty(_connectionString)) return new HistoryRowPlan(null, IsOther: false);
        return await HistoryRowPlan.FetchAsync(row?.QueryPlanHash, async planHash =>
            await LivePlanDisplay.FilterAsync(await LocalDataService.FetchQueryPlanOnDemandAsync(_connectionString, _queryHash, planHash, DatabaseOf(planHash))));
    }

    private async void ViewCachedPlan_Click(object sender, RoutedEventArgs e)
    {
        var row = RowOf(sender);
        await ViewRowPlanAsync(() => FetchCachedPlanAsync(row), $"Cached Plan - {_queryHash}");
    }

    private async System.Threading.Tasks.Task ViewRowPlanAsync(Func<System.Threading.Tasks.Task<HistoryRowPlan>> fetch, string label)
    {
        var isOther = false;
        await _planActions.ViewPlanAsync(async () =>
        {
            var read = await fetch();
            isOther = read.IsOther;
            return read.PlanXml;
        }, label, _queryText, () => isOther ? HistoryRowPlan.OtherPlanText : null);
    }

    private async void GetActualPlan_Click(object sender, RoutedEventArgs e)
        /* #5639: the stored plan feeds the data-modification check, read before the prompt (read-only). An empty or
           all-zero hash names no particular query, so no plan is looked up by it: the check shows the warning. */
        => await _planActions.GetActualPlanAsync(_queryText, _databaseName, $"Actual Plan - {_queryHash}",
            fetchPlanXml: QueryModificationDetector.IsUsableQueryHash(_queryHash) ? FetchPlanAsync : null);

    private void Close_Click(object sender, RoutedEventArgs e) => Close();
}

