/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using static PerformanceMonitor.Common.WaitDrillDownHelper;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitorLite.Windows;

public partial class WaitDrillDownWindow : Window
{
    private readonly LocalDataService _dataService;
    private readonly bool _isAzureSqlDb;
    private readonly int _serverId;
    private readonly string _waitType;
    private readonly int _hoursBack;
    private readonly TimeZoneInfo _displayZone;
    private readonly DateTime? _fromDate;
    private readonly DateTime? _toDate;
    private readonly string? _connectionString;
    private readonly PlanNavigationController _planActions;

    // Filter state
    private DataGridFilterManager<QuerySnapshotRow>? _filterManager;
    private Popup? _filterPopup;
    private ColumnFilterPopup? _filterPopupContent;

    /// <param name="displayZone">#4766: the zone the opening server tab words its times in (its own clock or the
    /// display mode's zone), so the range line names the same wall times the tab does. It is required, so no caller
    /// can leave the window on whichever server's clock happens to be the active one.</param>
    public WaitDrillDownWindow(
        LocalDataService dataService,
        int serverId,
        string serverName,
        string waitType,
        int hoursBack,
        TimeZoneInfo displayZone,
        DateTime? fromDate = null,
        DateTime? toDate = null,
        string? connectionString = null,
        bool isAzureSqlDb = false)
    {
        InitializeComponent();
        /* Opens taller than a 768 screen's work area, so cap it to the work area of the monitor it is on the way the Add Server
           dialog does, once there is an HWND to ask which monitor, and again when the window is dragged to another. */
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        LocationChanged += (_, _) => WindowWorkArea.Clamp(this);
        _dataService = dataService;
        _serverId = serverId;
        _waitType = waitType;
        _hoursBack = hoursBack;
        _displayZone = displayZone;
        _fromDate = fromDate;
        _toDate = toDate;
        _connectionString = connectionString;
        _isAzureSqlDb = isAzureSqlDb;

        _planActions = new PlanNavigationController(
            this,
            async (xml, label, qt) => await PlanViewerWindow.ShowPlanAsync(
                this, xml, label, qt, await System.Threading.Tasks.Task.Run(() => _dataService.GetServerMetadataForPlanAnalysisAsync(_serverId))),
            /* #4348: the re-run's plan comes from the monitored server, not the collected rows, so it is judged here. */
            async (db, qt, est, iso, ct) => await LivePlanDisplay.FilterAsync(await ActualPlanExecutor.ExecuteForActualPlanAsync(
                _connectionString ?? "", db, qt, est, iso, isAzureSqlDb: false, timeoutSeconds: 0, ct,
                productName: "SQL Server Performance Monitor Lite")),
            serverName,
            describeError: ex =>
            {
                AppLogger.Warn("WaitDrillDown", $"[{serverName}] The plan of a row could not be read: {ex.Message}");
                return DuckDbMemoryLimitSetting.Describe(ex);
            });

        _filterManager = new DataGridFilterManager<QuerySnapshotRow>(ResultsDataGrid);

        Title = $"Wait Drill-Down: {waitType}";

        var classification = Classify(waitType);
        HeaderText.Text = classification.Category == WaitCategory.Correlated
            ? $"Queries active during {waitType} spike"
            : $"Queries experiencing {waitType}";

        Loaded += async (_, _) => await LoadDataAsync();
        ThemeManager.ThemeChanged += OnThemeChanged;
        Closed += (_, _) => ThemeManager.ThemeChanged -= OnThemeChanged;
    }

    private async System.Threading.Tasks.Task LoadDataAsync()
    {
        SummaryText.Text = "Loading...";

        try
        {
            var classification = Classify(_waitType);
            SetWarningBanner(classification);

            if (classification.Category == WaitCategory.Chain)
            {
                await LoadChainDataAsync(classification);
            }
            else if (classification.Category == WaitCategory.Correlated || classification.Category == WaitCategory.Uncapturable)
            {
                await LoadCorrelatedDataAsync(classification);
            }
            else
            {
                await LoadDirectDataAsync(classification);
            }
        }
        catch (Exception ex)
        {
            SummaryText.Text = $"Error: {DuckDbMemoryLimitSetting.Describe(ex)}";
        }
    }

    /// <summary>#13021: a range the snapshot collector did not watch says so in place of <paramref name="ownText"/>.</summary>
    private async System.Threading.Tasks.Task<string> EmptyTextAsync(string ownText) =>
        await System.Threading.Tasks.Task.Run(() => _dataService.EmptyRangeClaimAsync(
            _serverId, "query_snapshots", _hoursBack, _fromDate, _toDate, _displayZone)) ?? ownText;

    /* #5457: the three loads below read on the pool, not the dispatcher: each read takes the store read lock, which an archive or
       compaction pass can hold, and the window would stop pumping input for as long. */
    private async System.Threading.Tasks.Task LoadDirectDataAsync(WaitClassification classification)
    {
        var data = await System.Threading.Tasks.Task.Run(() => _dataService.GetQuerySnapshotsByWaitTypeAsync(
            _serverId, _waitType, _hoursBack, _fromDate, _toDate));

        if (data.Count == 0)
        {
            PerformanceMonitor.Ui.EmptyState.SetMessage(SummaryText, await EmptyTextAsync($"No query-level data found for {_waitType} in this window."));
            return;
        }

        // Sort by the classified column
        data = SortByProperty(data, classification.SortProperty);

        _filterManager!.UpdateData(data);

        var timeRange = GetTimeRangeDescription(data, _displayZone);
        var truncated = Appended(RankedCutText(classification.SortProperty, data.Count, data[0].MatchedRowCount));
        SummaryText.Text = $"{CountText.Plural(data.Count, "snapshot")}, {classification.Description}, {timeRange}{truncated}";

        // Set initial sort on the DataGrid
        ApplyInitialSort(classification.SortProperty);
    }

    private async System.Threading.Tasks.Task LoadCorrelatedDataAsync(WaitClassification classification)
    {
        // Fetch ALL queries in the time range (no wait type filter)
        var data = await System.Threading.Tasks.Task.Run(() => _dataService.GetAllQuerySnapshotsInRangeAsync(
            _serverId, _hoursBack, _fromDate, _toDate, sortProperty: classification.SortProperty));

        if (data.Count == 0)
        {
            PerformanceMonitor.Ui.EmptyState.SetMessage(SummaryText, await EmptyTextAsync("No query snapshots found in this window."));
            return;
        }

        data = SortByProperty(data, classification.SortProperty);
        _filterManager!.UpdateData(data);

        var timeRange = GetTimeRangeDescription(data, _displayZone);
        var truncated = Appended(RankedCutText(classification.SortProperty, data.Count, data[0].MatchedRowCount));
        SummaryText.Text = $"{CountText.Plural(data.Count, "snapshot")}, {classification.Description}, {timeRange}{truncated}";

        ApplyInitialSort(classification.SortProperty);
    }

    private async System.Threading.Tasks.Task LoadChainDataAsync(WaitClassification classification)
    {
        var (chains, headBlockerRows) = await System.Threading.Tasks.Task.Run(() => _dataService.GetHeadBlockersAsync(
            _serverId, _waitType, _hoursBack, _fromDate, _toDate));

        if (headBlockerRows.Count == 0)
        {
            List<QuerySnapshotRow> waiters = chains.WaiterCount == 0 ? [] : await System.Threading.Tasks.Task.Run(() => _dataService.GetQuerySnapshotsByWaitTypeAsync(
                _serverId, _waitType, _hoursBack, _fromDate, _toDate));
            if (waiters.Count == 0)
            {
                PerformanceMonitor.Ui.EmptyState.SetMessage(SummaryText, await EmptyTextAsync($"No query-level data found for {_waitType} in this window."));
                return;
            }

            _filterManager!.UpdateData(waiters);
            SummaryText.Text = $"{CountText.Plural(waiters.Count, "snapshot")}, {classification.Description}, {GetTimeRangeDescription(waiters, _displayZone)}, No blocking chains found, showing waiters" +
                               Appended(chains.CutText()) + Appended(RankedCutText("WaitTimeMs", waiters.Count, waiters[0].MatchedRowCount));
            return;
        }

        // Add chain columns to the existing XAML-defined columns
        InsertChainColumns();

        _filterManager!.UpdateData(headBlockerRows);

        var timeRangeDesc = GetTimeRangeDescription(headBlockerRows, _displayZone);
        SummaryText.Text = $"{CountText.Plural(headBlockerRows.Count, "head blocker")} from {CountText.Plural(chains.WalkedWaiterCount, "waiting request")}, " +
                           $"{classification.Description}, {timeRangeDesc}{Appended(chains.CutText())}";
    }

    private void InsertChainColumns()
    {
        // Insert "Blocking Path" at the beginning — "Blocked Sessions" is a static XAML column now
        var blockingPathCol = CreateFilterColumn("Blocking Path", "ChainBlockingPath", 250);
        ResultsDataGrid.Columns.Insert(0, blockingPathCol);
    }

    private DataGridTextColumn CreateFilterColumn(string headerText, string bindingPath, int width,
        bool isNumeric = false, string? stringFormat = null)
    {
        var filterButton = new Button { Tag = bindingPath, Margin = new Thickness(0, 0, 4, 0) };
        filterButton.SetResourceReference(StyleProperty, "ColumnFilterButtonStyle");
        filterButton.Click += Filter_Click;

        var header = new StackPanel { Orientation = Orientation.Horizontal };
        header.Children.Add(filterButton);
        header.Children.Add(new System.Windows.Controls.TextBlock
        {
            Text = headerText,
            FontWeight = FontWeights.Bold,
            VerticalAlignment = VerticalAlignment.Center
        });

        var binding = new System.Windows.Data.Binding(bindingPath);
        if (stringFormat != null) binding.StringFormat = stringFormat;

        var column = new DataGridTextColumn
        {
            Header = header,
            Binding = binding,
            Width = new DataGridLength(width)
        };

        if (isNumeric)
        {
            var numericStyle = (Style?)FindResource("NumericCell");
            if (numericStyle != null) column.ElementStyle = numericStyle;
        }

        return column;
    }

    internal void SetWarningBanner(WaitClassification classification)
    {
        if (classification.Category == WaitCategory.Uncapturable)
        {
            WarningText.Text = $"{_waitType} waiters may not appear in snapshots. Showing all queries in this range.";
            WarningText.ToolTip = "These sessions may lack assigned worker threads.";
            WarningBanner.Visibility = Visibility.Visible;
        }
        else if (classification.Category == WaitCategory.Correlated)
        {
            WarningText.Text = $"{_waitType} waits are too brief to appear in query snapshots. " +
                               "Showing all queries active during this period, sorted by the most correlated metric.";
            ShowInfoBanner();
        }
        else if (classification.Category == WaitCategory.Chain)
        {
            WarningText.Text = $"Showing head blockers (the cause of {_waitType} waits), not the waiting sessions themselves.";
            ShowInfoBanner();
        }
    }

    private void ShowInfoBanner()
    {
        // #6773: theme brushes by reference (not new SolidColorBrush), so the light themes get a readable
        // blue and a theme switch while the window is open still applies.
        WarningBanner.Visibility = Visibility.Visible;
        WarningBanner.SetResourceReference(Border.BorderBrushProperty, "InfoBrush");
        WarningText.SetResourceReference(TextBlock.ForegroundProperty, "InfoTextBrush");
    }

    private static string Appended(string cut) => cut.Length == 0 ? "" : ", " + cut;

    private static List<QuerySnapshotRow> SortByProperty(List<QuerySnapshotRow> data, string property) =>
        property switch
        {
            "CpuTimeMs" => data.OrderByDescending(r => r.CpuTimeMs).ToList(),
            "Reads" => data.OrderByDescending(r => r.Reads).ToList(),
            "Writes" => data.OrderByDescending(r => r.Writes).ToList(),
            "Dop" => data.OrderByDescending(r => r.Dop).ToList(),
            "GrantedQueryMemoryGb" => data.OrderByDescending(r => r.GrantedQueryMemoryGb).ToList(),
            "WaitTimeMs" => data.OrderByDescending(r => r.WaitTimeMs).ToList(),
            _ => data
        };

    private void ApplyInitialSort(string property)
    {
        var columnHeader = property switch
        {
            "CpuTimeMs" => "CPU (ms)",
            "Reads" => "Reads",
            "Writes" => "Writes",
            "Dop" => "DOP",
            "GrantedQueryMemoryGb" => "Memory (GB)",
            "WaitTimeMs" => "Wait (ms)",
            _ => null
        };

        if (columnHeader == null) return;

        foreach (var column in ResultsDataGrid.Columns)
        {
            if (column.Header is StackPanel sp)
            {
                var textBlock = sp.Children.OfType<System.Windows.Controls.TextBlock>().FirstOrDefault();
                if (textBlock?.Text == columnHeader)
                {
                    column.SortDirection = ListSortDirection.Descending;
                    break;
                }
            }
        }
    }

    /// <summary>
    /// The window's range line (#4766): the earliest and latest collection instant of <paramref name="data"/>, as wall times
    /// of <paramref name="zone"/> via <see cref="DisplayZone.Format"/>. Two instants an hour apart on a US Eastern autumn change
    /// day both read 01:30, and the line says which is which.
    /// </summary>
    internal static string GetTimeRangeDescription(List<QuerySnapshotRow> data, TimeZoneInfo zone)
    {
        if (data.Count == 0) return "";
        var first = data.Min(r => r.CollectionTime);
        var last = data.Max(r => r.CollectionTime);
        return $"{DisplayZone.Format(first, zone, RangeTimeFormat)} to {DisplayZone.Format(last, zone, RangeTimeFormat)}";
    }

    private const string RangeTimeFormat = "yyyy-MM-dd HH:mm:ss";


    private void OnThemeChanged(string _)
    {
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

        // Detach/reattach to avoid double-fire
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
    private void ExportToCsv_Click(object sender, RoutedEventArgs e) => DataGridExport.ExportToCsv(sender, "wait_drill_down", App.CsvSeparator);

    /// <summary>Live-if-present, else estimated (#4239) — mirrors the old in-row <c>LiveQueryPlan ?? QueryPlan</c>
    /// read. <c>ResolveSnapshot*PlanAsync</c> reads the in-row XML first when a caller already populated it
    /// (the ServerTab Live Snapshot path builds rows that are never written to the store), and only falls
    /// back to a capture-key fetch when the row's flag says a plan exists but the payload is null.</summary>
    private System.Threading.Tasks.Task<string?> FetchSnapshotPlanAsync(QuerySnapshotRow row) =>
        System.Threading.Tasks.Task.Run(async () => await _dataService.ResolveSnapshotLivePlanAsync(_serverId, row)
            ?? await _dataService.ResolveSnapshotEstimatedPlanAsync(_serverId, row));

    private async void ViewPlan_Click(object sender, RoutedEventArgs e)
    {
        if ((ResultsDataGrid.CurrentItem ?? ResultsDataGrid.SelectedItem) is not QuerySnapshotRow row) return;
        await _planActions.ViewPlanAsync(
            () => FetchSnapshotPlanAsync(row),
            $"Est Plan - SPID {row.SessionId}", row.QueryText);
    }

    /// <summary>A row without query text has nothing to build a script from, so its menu leaves the entry out (#13834).</summary>
    private void ContextMenu_Opened(object sender, RoutedEventArgs e)
    {
        foreach (var item in ((ContextMenu)sender).Items.OfType<MenuItem>().Where(i => i.Tag is "ReproScript"))
        {
            item.Visibility = (ResultsDataGrid.CurrentItem ?? ResultsDataGrid.SelectedItem) is QuerySnapshotRow { QueryText.Length: > 0 }
                ? Visibility.Visible : Visibility.Collapsed;
        }
    }

    /// <summary>"Copy Repro Script" as in the Active Queries grid: the stored plan adds the parameters, and without one the script is built from the row.</summary>
    private async void CopyReproScript_Click(object sender, RoutedEventArgs e)
    {
        if ((ResultsDataGrid.CurrentItem ?? ResultsDataGrid.SelectedItem) is not QuerySnapshotRow { QueryText.Length: > 0 } row) return;
        string? planXml = null;
        Exception? planNotRead = null;
        if (row.HasQueryPlan)
        {
            try
            {
                planXml = await System.Threading.Tasks.Task.Run(() => _dataService.ResolveSnapshotEstimatedPlanAsync(_serverId, row));
            }
            catch (Exception ex)
            {
                planNotRead = ex;
            }
        }

        ClipboardText.TrySetDataObject(ReproScriptBuilder.BuildReproScript(row.QueryText, row.DatabaseName, planXml, row.TransactionIsolationLevel,
            "Active Queries", _isAzureSqlDb, "SQL Server Performance Monitor Lite"));

        if (planNotRead is null) return;
        const string what = "The script was built without the plan of this row, which could not be read";
        AppLogger.Warn("WaitDrillDown", $"{what}: {planNotRead.Message}");
        if (!this.IsGone()) InAppMessage.Show(this, "Plan Not Read", $"{what}: {DuckDbMemoryLimitSetting.Describe(planNotRead)}");
    }

    private async void GetActualPlan_Click(object sender, RoutedEventArgs e)
    {
        if ((ResultsDataGrid.CurrentItem ?? ResultsDataGrid.SelectedItem) is not QuerySnapshotRow row) return;
        /* #4239: the plan is read before the prompt, not passed as null — it feeds ReproScriptBuilder's SET-options
           extraction (ActualPlanExecutor, #233). #5639: it also feeds the data-modification check; the controller
           reads it (a stored-plan read, nothing runs), says when the read failed (#13796) and then counts it as no plan, which shows the warning. */
        await _planActions.GetActualPlanAsync(row.QueryText, row.DatabaseName ?? "",
            $"Actual Plan - SPID {row.SessionId}",
            fetchPlanXml: () => FetchSnapshotPlanAsync(row),
            isolationLevel: row.TransactionIsolationLevel);
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();
}
