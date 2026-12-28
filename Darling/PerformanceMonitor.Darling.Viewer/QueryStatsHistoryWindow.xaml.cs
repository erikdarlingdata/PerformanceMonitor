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
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Top Queries per-row double-click history window, from Lite's <c>Windows/QueryStatsHistoryWindow.xaml.cs</c>. Shows the
/// selected query's (by query_hash) metric trend plus a filterable grid of its per-collection snapshots. Reads come from
/// <see cref="ViewerDataService.GetQueryStatsHistoryAsync"/>. Unlike Lite, the viewer never opens a SqlClient, so "View Stored
/// Plan" and the Download button show the STORED plan (<see cref="ViewerDataService.GetQueryStatsPlanXmlAsync"/>), and "Get Actual
/// Plan (re-run)" asks the service to RE-EXECUTE the query.
/// </summary>
public partial class QueryStatsHistoryWindow : Window
{
    private readonly ViewerDataService _dataService;
    private readonly int _serverId;
    private readonly string _serverName;
    private readonly string _databaseName;
    private readonly string _queryHash;
    private readonly string _queryText;
    private readonly DateTime _startUtc;
    private readonly DateTime _endUtc;
    private List<ViewerQueryStatsHistoryRow> _historyData = new();
    private ChartHoverHelper? _chartHover;
    private readonly DataGridFilterManager<ViewerQueryStatsHistoryRow> _filterManager;
    private Popup? _filterPopup;
    private ColumnFilterPopup? _filterPopupContent;
    private System.Threading.CancellationTokenSource? _actualPlanCts;

    public QueryStatsHistoryWindow(
        ViewerDataService dataService, int serverId, string serverName, string databaseName, string queryHash,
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
        _queryHash = queryHash;
        _queryText = queryText;
        _startUtc = startUtc;
        _endUtc = endUtc;

        _filterManager = new DataGridFilterManager<ViewerQueryStatsHistoryRow>(HistoryDataGrid);
        DataGridFilterColumns.AddFilterButtons(HistoryDataGrid, Filter_Click);
        _filterManager.UpdateFilterButtonStyles();

        QueryIdentifierText.Text = $"Query Stats History: {queryHash} in [{databaseName}]";
        Loaded += async (_, _) => await LoadHistoryAsync();
        ThemeManager.ThemeChanged += OnThemeChanged;
        Closed += (_, _) => { ThemeManager.ThemeChanged -= OnThemeChanged; _actualPlanCts?.Cancel(); };
    }

    private async Task LoadHistoryAsync()
    {
        try
        {
            _historyData = await _dataService.GetQueryStatsHistoryAsync(_serverId, _databaseName, _queryHash, _startUtc, _endUtc);
            _filterManager.UpdateData(_historyData);
            ApplyDefaultDescendingByCollectionTime();

            if (_historyData.Count > 0)
            {
                var totalExec = _historyData.Sum(r => r.DeltaExecutions);
                var totalCpu = _historyData.Sum(r => r.DeltaCpuMs);
                var first = ViewerTimeHelper.FormatForDisplay(_historyData.First().CollectionTime, "MM/dd HH:mm");
                var last = ViewerTimeHelper.FormatForDisplay(_historyData.Last().CollectionTime, "MM/dd HH:mm");
                SummaryText.Text = $"{PerformanceMonitor.Ui.HistorySampleSummary.Span(_historyData.Count, first, last)}, " +
                                   $"Total Executions: {totalExec:N0}, Total CPU: {totalCpu:N1} ms";
            }
            else
            {
                /* #13021: a range the collector did not watch says so. */
                PerformanceMonitor.Ui.EmptyState.SetMessage(SummaryText, await _dataService.EmptyRangeClaimAsync(_serverId, "query_stats", _startUtc, _endUtc, readRaw: true)
                    ?? "No history data found for this query in this window.");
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
    /// plots <c>_historyData</c> in reader order and the summary reads <c>First()</c>/<c>Last()</c>. Skipped when a sort exists.
    /// </summary>
    private void ApplyDefaultDescendingByCollectionTime()
    {
        if (HistoryDataGrid.Items.SortDescriptions.Count != 0)
            return;

        HistoryDataGrid.Items.SortDescriptions.Add(new System.ComponentModel.SortDescription(
            nameof(ViewerQueryStatsHistoryRow.CollectionTime), System.ComponentModel.ListSortDirection.Descending));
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
            _chartHover = new ChartHoverHelper(HistoryChart, unit, displayZone: ViewerTimeHelper.CurrentDisplayZone);
        else
            _chartHover.Unit = unit;
        _chartHover.Clear();
        _chartHover.Add(scatter, label);

        HistoryChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        ApplyTheme(HistoryChart);

        HistoryChart.Refresh();
    }

    /// <summary>Projects one history row to the metric the selector shows — the chart's Y value. Pure +
    /// static for unit testing (mirrors Lite's GetMetricValue switch).</summary>
    internal static double GetMetricValue(ViewerQueryStatsHistoryRow row, string tag) => tag switch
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
        _filterManager.UpdateFilterButtonStyles();
    }

    // ── Stored plan surface (viewer has no live server — Lite's live fetch becomes a stored read) ──

    /// <summary>#13865: a zero or missing hash is shared by several statements, so a plan stored under it can be another statement's.</summary>
    private Task<StoredPlanRead?> ReadStoredPlanAsync(ViewerQueryStatsHistoryRow? row) =>
        QueryHashIdentity.IsUnknown(_queryHash)
            ? Task.FromResult<StoredPlanRead?>(null)
            : _dataService.GetQueryStatsPlanAsync(_serverId, _databaseName, _queryHash, row?.QueryPlanHash, row?.PlanHandle);

    private string NoPlanText => QueryHashIdentity.IsUnknown(_queryHash)
        ? "Several statements without a query hash share this row, so no plan is looked up for it."
        : "No plan stored for this query.";

    private async void DownloadPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button btn) return;
        if (string.IsNullOrEmpty(_queryHash)) return;

        /* #7175: the clicked row's own plan, not the newest plan for the query hash. */
        var row = HistoryRowPlanTarget.Resolve<ViewerQueryStatsHistoryRow>(sender, HistoryDataGrid);

        btn.IsEnabled = false;
        btn.Content = "...";
        try
        {
            var read = await ReadStoredPlanAsync(row);
            /* A closed window shows no dialog (#13503, #13834). */
            if (this.IsGone()) return;

            var plan = read?.PlanXml;
            /* The file is named for the plan inside it, which on a fallback is not the clicked row's plan. */
            var planHash = read?.PlanId;
            if (string.IsNullOrEmpty(plan))
            {
                MessageBox.Show(this, NoPlanText,
                    "Plan Not Found", MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }

            /* #5320: a plan the statement filter withheld whole is the marker, not a plan: say so, save nothing. */
            if (WithheldPlanGuard.RefuseSave(plan)) return;

            if (read!.IsFallback)
            {
                MessageBox.Show(this, StoredPlanNotice.Text, "Showing Another Plan", MessageBoxButton.OK, MessageBoxImage.Information);
            }

            var saveName = string.IsNullOrEmpty(planHash) ? $"query_plan_{_queryHash}" : $"query_plan_{_queryHash}_{planHash}";
            if (FileSaveHelper.SavePlanFile(plan, saveName)) btn.Content = "Saved";
            return;
        }
        catch (Exception ex)
        {
            if (this.IsGone()) return;

            MessageBox.Show(this, $"Could not read the plan for this query from the store: {ex.Message}. If this repeats, check the Viewer log (sidebar: View Log).", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            if (btn.Content is "...")
                btn.Content = "Download";
            btn.IsEnabled = true;
        }
    }

    /// <summary>"View Stored Plan" — shows the row's stored estimated plan in a shared <see cref="PlanViewerControl"/>
    /// floated above this window. "Get Actual Plan (re-run)" (a separate menu item) re-executes via the service.</summary>
    private async void ViewPlan_Click(object sender, RoutedEventArgs e)
    {
        string? planXml;
        var row = HistoryRowPlanTarget.Resolve<ViewerQueryStatsHistoryRow>(sender, HistoryDataGrid);
        StoredPlanRead? read;
        try
        {
            read = await ReadStoredPlanAsync(row);
            planXml = read?.PlanXml;
        }
        catch (Exception ex)
        {
            if (this.IsGone()) return;

            MessageBox.Show(this, $"Could not read the plan for this query from the store: {ex.Message}. If this repeats, check the Viewer log (sidebar: View Log).", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
            return;
        }

        if (this.IsGone())
        {
            return;
        }

        if (string.IsNullOrEmpty(planXml))
        {
            InAppMessage.Show(this, "No Plan Available",
                NoPlanText);
            return;
        }

        /* #7175: name the plan that was read. On a fallback, say the clicked row's plan is not stored. */
        var planHash = read!.PlanId;
        var label = string.IsNullOrEmpty(planHash) ? $"Est Plan - {_queryHash}" : $"Est Plan - {_queryHash} ({planHash})";
        if (read.IsFallback) label += " - " + StoredPlanNotice.Text;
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

    /// <summary>"Get Actual Plan" — asks the SERVICE to RE-EXECUTE this query (SET STATISTICS XML) and floats the
    /// captured actual plan. Identifier-only: the service resolves the text from query_stats by (query_hash,
    /// database). Shared consent + data-modification flag + read-only guard via <see cref="ViewerActualPlanFlow"/>.</summary>
    private async void GetActualPlan_Click(object sender, RoutedEventArgs e)
    {
        if (string.IsNullOrEmpty(_queryHash)) return;

        /* #5639: an empty or all-zero hash names no particular query. The flow reads the text the service will run
           (the latest stored text for the hash and database, which can differ from this window's text) and uses
           it for the prompt, the modification check and the digest in the request. */
        if (!ViewerActualPlanFlow.TryCheckQueryStatsHash(this, _queryHash))
        {
            return;
        }

        var label = $"Actual Plan - {_queryHash}";

        _actualPlanCts?.Dispose();
        _actualPlanCts = new System.Threading.CancellationTokenSource();

        var capture = await ViewerActualPlanFlow.RequestActualPlanAsync(
            this, _dataService, _serverId, _serverName, _databaseName,
            queryText: null, fetchPlanXml: null, argsJson: "",
            onStarted: () => System.Windows.Input.Mouse.OverrideCursor = System.Windows.Input.Cursors.Wait,
            onFinished: () => System.Windows.Input.Mouse.OverrideCursor = null,
            _actualPlanCts.Token,
            queryStatsHash: _queryHash);

        if (capture != null)
        {
            /* The plan window gets the statement that ran, not this window's text. */
            await ViewerActualPlanFlow.OpenFloatingPlanAsync(this, _dataService, _serverId, capture.PlanXml, label, capture.QueryText, _databaseName);
        }
    }

    /// <summary>"View Cached Plan" — asks the service to read the RIGHT-CLICKED snapshot's plan from the target's
    /// LIVE cache by its plan_handle (headless-safe: a cached read via the fetch_plan command, no re-execution),
    /// mirroring the parent grid's FetchLiveQueryPlan_Click. Distinct from "View Plan" (the stored plan XML).
    /// Gated per row on HasLivePlanHandle; the same plan_handle-bearing row gets it on the parent Top Queries grid.</summary>
    private async void FetchLivePlan_Click(object sender, RoutedEventArgs e)
    {
        if (HistoryDataGrid.CurrentItem is not ViewerQueryStatsHistoryRow row || string.IsNullOrEmpty(row.PlanHandle))
            return;

        var label = $"Cached Plan - {_queryHash}";
        var argsJson = ViewerDataService.BuildPlanFetchArgsByPlanHandle(row.PlanHandle, _databaseName);
        await FetchAndShowLivePlanAsync(argsJson, label, _queryText);
    }

    /// <summary>Runs a fetch_plan round-trip and shows the plan in a shared PlanViewerControl floated above this
    /// window (a read-only seat / not-in-cache / failure surfaces the service's message). Mirrors
    /// ViewerServerTab.FetchAndOpenLivePlanAsync, adapted to this window's GraphViewerWindow plan host.</summary>
    private async Task FetchAndShowLivePlanAsync(string argsJson, string label, string? queryText)
    {
        LivePlanFetchResult result;
        try
        {
            result = await _dataService.FetchLivePlanAsync(_serverId, argsJson);
        }
        catch (ViewerReadOnlyException)
        {
            if (this.IsGone()) return;

            MessageBox.Show(this, "This viewer is connected with a read-only store login, so it cannot ask the service to fetch a live plan. " +
                ViewerReadOnlyException.HowToConnectAsAdmin,
                "Read-Only", MessageBoxButton.OK, MessageBoxImage.Information);
            return;
        }
        catch (Exception ex)
        {
            if (this.IsGone()) return;

            MessageBox.Show(this, $"The service could not fetch the live plan for server {_serverName}: {ex.Message}", "Cached Plan Error",
                MessageBoxButton.OK, MessageBoxImage.Error);
            return;
        }

        if (this.IsGone())
        {
            return;
        }

        if (result.Status != LivePlanFetchStatus.Fetched || string.IsNullOrEmpty(result.PlanXml))
        {
            MessageBox.Show(this, result.Message ?? "The live plan could not be fetched.",
                "Cached Plan", MessageBoxButton.OK, MessageBoxImage.Information);
            return;
        }

        var viewer = new PlanViewerControl();
        viewer.AnalyzerConfig = ViewerSettings.CurrentAnalyzerConfig;
        try
        {
            viewer.ServerMetadata = await _dataService.GetPlanAnalysisServerMetadataAsync(_serverId, _databaseName);
            await viewer.LoadPlan(result.PlanXml, label, queryText);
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
    private void ExportToCsv_Click(object sender, RoutedEventArgs e) => DataGridExport.ExportToCsv(sender, "query_stats_history", ViewerExportSettings.CsvSeparator);

    private void Close_Click(object sender, RoutedEventArgs e) => Close();
}
