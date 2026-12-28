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

public partial class ProcedureHistoryWindow : Window
{
    private readonly LocalDataService _dataService;
    private readonly int _serverId;
    private readonly string _databaseName;
    private readonly string _schemaName;
    private readonly string _objectName;
    private readonly int _hoursBack;
    /// <summary>The range the grid was read over when it is not hours back from now (naive UTC), else null.</summary>
    private readonly DateTime? _fromUtc;
    private readonly DateTime? _toUtc;
    private readonly string? _connectionString;
    /// <summary>The zone the tab shows times in: the tick labels and the hover read it each time they draw, and the summary reads it when the history loads.</summary>
    private readonly Func<TimeZoneInfo> _displayZone;
    /// <summary>The opening tab's own server clock (#4766), read each time a server wall-clock column draws, so those columns stay on that server's clock while another server's tab is selected.</summary>
    private readonly Func<ServerClock> _serverClock;
    private readonly PlanNavigationController _planActions;
    private List<ProcedureStatsHistoryRow> _historyData = new();
    /* #5449: the rows the chart plots: _historyData plus a zero row at each collector run that stored nothing for this procedure. */
    private List<ProcedureStatsHistoryRow> _chartData = new();
    private ChartHoverHelper? _chartHover;
    private DataGridFilterManager<ProcedureStatsHistoryRow>? _filterManager;
    private Popup? _filterPopup;
    private ColumnFilterPopup? _filterPopupContent;

    public ProcedureHistoryWindow(LocalDataService dataService, int serverId, string serverName, string databaseName, string schemaName, string objectName, int hoursBack, string? connectionString, Func<TimeZoneInfo> displayZone, Func<ServerClock> serverClock, DateTime? fromUtc = null, DateTime? toUtc = null)
    {
        InitializeComponent();
        /* Opens taller than a 768 screen's work area, so cap it to the work area of the monitor it is on the way the Add Server
           dialog does, once there is an HWND to ask which monitor, and again when the window is dragged to another. */
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        LocationChanged += (_, _) => WindowWorkArea.Clamp(this);
        _dataService = dataService;
        _serverId = serverId;
        _databaseName = databaseName;
        _schemaName = schemaName;
        _objectName = objectName;
        _hoursBack = hoursBack;
        _fromUtc = fromUtc;
        _toUtc = toUtc;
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
            serverName);

        _filterManager = new DataGridFilterManager<ProcedureStatsHistoryRow>(HistoryDataGrid);
        DataGridFilterColumns.AddFilterButtons(HistoryDataGrid, Filter_Click);
        _filterManager.UpdateFilterButtonStyles();

        var fullName = string.IsNullOrEmpty(schemaName) ? objectName : $"{schemaName}.{objectName}";
        ProcIdentifierText.Text = $"Procedure History: {fullName} in [{databaseName}]";
        Loaded += async (_, _) => await LoadHistoryAsync();
        ThemeManager.ThemeChanged += OnThemeChanged;
        Closed += (s, e) => ThemeManager.ThemeChanged -= OnThemeChanged;
    }

    private async System.Threading.Tasks.Task LoadHistoryAsync()
    {
        try
        {
            /* #5457: off the UI thread: the read takes the store read lock, which an archive or compaction pass can hold. */
            _historyData = await System.Threading.Tasks.Task.Run(() => _dataService.GetProcedureStatsHistoryAsync(_serverId, _databaseName, _schemaName, _objectName, _hoursBack, _fromUtc, _toUtc));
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
                PerformanceMonitor.Ui.EmptyState.SetMessage(SummaryText, await System.Threading.Tasks.Task.Run(() => _dataService.EmptyRangeClaimAsync(_serverId, "procedure_stats", _hoursBack, _fromUtc, _toUtc, emptyZone))
                    ?? "No history data found for this procedure in this window.");
            }

            /* #5449: the chart also plots a 0 for each collector run that stored nothing for this procedure, so a quiet
               minute is a 0 as it is on an older store, not a gap. The grid and summary keep the stored rows. */
            var historyForChart = _historyData;
            _chartData = await System.Threading.Tasks.Task.Run(() => _dataService.GetProcedureStatsHistoryChartRowsAsync(_serverId, historyForChart));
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
            nameof(ProcedureStatsHistoryRow.CollectionTime), System.ComponentModel.ListSortDirection.Descending));
    }

    private void UpdateChart()
    {
        if (_chartData == null || _chartData.Count == 0)
        {
            HistoryChart.Plot.Clear();
            HistoryChart.Refresh();
            return;
        }

        HistoryChart.Plot.Clear();

        var selected = MetricSelector.SelectedItem as ComboBoxItem;
        var tag = selected?.Tag?.ToString() ?? "AvgCpuMs";
        var label = selected?.Content?.ToString() ?? "Avg CPU (ms)";

        var xs = _chartData.Select(r => r.CollectionTime.ToOADate()).ToArray();
        var ys = _chartData.Select(r => GetMetricValue(r, tag)).ToArray();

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

    private static double GetMetricValue(ProcedureStatsHistoryRow row, string tag) => tag switch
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

    private async void DownloadPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn) return;
        if (string.IsNullOrEmpty(_connectionString) || string.IsNullOrEmpty(_objectName)) return;

        btn.IsEnabled = false;
        btn.Content = "...";
        try
        {
            var read = await FetchRowPlanAsync(RowOf(sender));
            /* A closed window shows no dialog (#13503, #13834). */
            if (this.IsGone()) return;

            var plan = read.PlanXml;
            if (string.IsNullOrEmpty(plan))
            {
                MessageBox.Show("No plan found in the plan cache for this procedure. The plan may have been evicted.", "Plan Not Found", MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }

            /* A plan the statement filter withheld whole is the marker, not a plan: say so before any note, save nothing. */
            if (WithheldPlanGuard.RefuseSave(plan)) return;

            if (read.IsOther)
            {
                MessageBox.Show(HistoryRowPlan.OtherPlanText, "Showing Another Plan", MessageBoxButton.OK, MessageBoxImage.Information);
            }

            FileSaveHelper.SavePlanFile(plan, $"proc_plan_{_objectName}");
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

    private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);
    private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);
    private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);
    private void ExportToCsv_Click(object sender, RoutedEventArgs e) => DataGridExport.ExportToCsv(sender, "procedure_history", App.CsvSeparator);

    // Procedures are View Plan only — re-executing a proc without parameter values is unsafe,
    // matching the main Procedure grid (no Get Actual case in its switch).
    private async System.Threading.Tasks.Task<HistoryRowPlan> FetchRowPlanAsync(ProcedureStatsHistoryRow? row)
    {
        if (string.IsNullOrEmpty(_connectionString) || string.IsNullOrEmpty(_objectName)) return new HistoryRowPlan(null, IsOther: false);
        return await HistoryRowPlan.FetchAsync(row?.PlanHandle, async planHandle =>
            await LivePlanDisplay.FilterAsync(await LocalDataService.FetchProcedurePlanOnDemandAsync(_connectionString, _databaseName, _schemaName, _objectName, planHandle)));
    }

    /// <summary>The row a plan action was raised for: the Download button's own row, else the grid's current one.</summary>
    private ProcedureStatsHistoryRow? RowOf(object sender) =>
        (sender as Button)?.DataContext as ProcedureStatsHistoryRow
        ?? (HistoryDataGrid.CurrentItem ?? HistoryDataGrid.SelectedItem) as ProcedureStatsHistoryRow;

    private async void ViewPlan_Click(object sender, RoutedEventArgs e)
    {
        var fullName = string.IsNullOrEmpty(_schemaName) ? _objectName : $"{_schemaName}.{_objectName}";
        var row = RowOf(sender);
        var isOther = false;
        await _planActions.ViewPlanAsync(async () =>
        {
            var read = await FetchRowPlanAsync(row);
            isOther = read.IsOther;
            return read.PlanXml;
        }, $"Est Plan - {fullName}", queryText: null, () => isOther ? HistoryRowPlan.OtherPlanText : null);
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();
}

