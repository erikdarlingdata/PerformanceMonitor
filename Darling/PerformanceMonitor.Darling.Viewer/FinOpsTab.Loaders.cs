/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The FinOps tab, a copy of Lite's with reads through <see cref="ViewerDataService"/> and its own server selector.
/// Per-server sub-tabs scope to the selected server, Server Inventory is cross-server, and a
/// <c>servers.monthly_cost_usd</c> of 0 hides cost. Index Analysis (#1387) and Recommendations read the collected store.
/// </summary>
public partial class FinOpsTab
{
    /* FinOps sub-tab order (matches the task's port list; Lite's Recommendations + Index Analysis omitted). */
    private const int FinOpsUtilizationSubTabIndex = 0;
    private const int FinOpsDatabaseResourcesSubTabIndex = 1;
    private const int FinOpsStorageGrowthSubTabIndex = 2;
    private const int FinOpsLockingSubTabIndex = 3;
    private const int FinOpsDatabaseSizesSubTabIndex = 4;
    /* #1951 inserted Version Store (PVS) directly after Database Sizes, so every index below shifted by
       one. These are POSITIONAL — they must track the TabItem order in FinOpsTab.xaml, not the load order. */
    private const int FinOpsPvsStatsSubTabIndex = 5;
    private const int FinOpsOptimizationSubTabIndex = 6;
    private const int FinOpsHighImpactSubTabIndex = 7;
    private const int FinOpsApplicationConnectionsSubTabIndex = 8;
    private const int FinOpsServerInventorySubTabIndex = 9;
    private const int FinOpsIndexAnalysisSubTabIndex = 10;
    private const int FinOpsRecommendationsSubTabIndex = 11;

    private DataGridFilterManager<DatabaseResourceUsageRow>? _finopsDbResourcesFilterMgr;
    private DataGridFilterManager<StorageGrowthRow>? _finopsStorageGrowthFilterMgr;
    private DataGridFilterManager<DatabaseSizeRow>? _finopsDbSizesFilterMgr;
    private DataGridFilterManager<PvsStatsRow>? _finopsPvsStatsFilterMgr;
    private DataGridFilterManager<ApplicationConnectionRow>? _finopsAppConnectionsFilterMgr;
    private DataGridFilterManager<ServerPropertyRow>? _finopsServerInventoryFilterMgr;
    private DataGridFilterManager<HighImpactQueryRow>? _finopsHighImpactFilterMgr;
    private DataGridFilterManager<IdleDatabaseRow>? _finopsIdleDbsFilterMgr;
    private DataGridFilterManager<TempdbSummaryRow>? _finopsTempdbFilterMgr;
    private DataGridFilterManager<WaitCategorySummaryRow>? _finopsWaitCategoryFilterMgr;
    private DataGridFilterManager<ExpensiveQueryRow>? _finopsExpensiveQueriesFilterMgr;
    private DataGridFilterManager<MemoryGrantEfficiencyRow>? _finopsMemoryGrantFilterMgr;
    private DataGridFilterManager<IndexLockingRow>? _finopsIndexLockingFilterMgr;
    private DataGridFilterManager<IndexCleanupRollupRow>? _finopsIndexAnalysisRollupFilterMgr;
    private DataGridFilterManager<IndexCleanupRecommendationRow>? _finopsIndexAnalysisFilterMgr;
    private DataGridFilterManager<RecommendationRow>? _finopsRecommendationsFilterMgr;

    /// <summary>
    /// Registers the FinOps grids' column-filter managers into the shared <c>_filterManagers</c> map
    /// (<c>ViewerServerTab.Filters.cs</c>). Called from the constructor after InitializeComponent.
    /// </summary>
    private void InitializeFinOpsTab()
    {
        _finopsDbResourcesFilterMgr = new DataGridFilterManager<DatabaseResourceUsageRow>(FinOpsDatabaseResourcesDataGrid);
        _finopsStorageGrowthFilterMgr = new DataGridFilterManager<StorageGrowthRow>(FinOpsStorageGrowthDataGrid);
        _finopsDbSizesFilterMgr = new DataGridFilterManager<DatabaseSizeRow>(FinOpsDatabaseSizesDataGrid);
        _finopsPvsStatsFilterMgr = new DataGridFilterManager<PvsStatsRow>(FinOpsPvsStatsDataGrid);
        _finopsAppConnectionsFilterMgr = new DataGridFilterManager<ApplicationConnectionRow>(FinOpsApplicationConnectionsDataGrid);
        _finopsServerInventoryFilterMgr = new DataGridFilterManager<ServerPropertyRow>(FinOpsServerInventoryDataGrid);
        _finopsHighImpactFilterMgr = new DataGridFilterManager<HighImpactQueryRow>(FinOpsHighImpactDataGrid);
        _finopsIdleDbsFilterMgr = new DataGridFilterManager<IdleDatabaseRow>(FinOpsIdleDatabasesDataGrid);
        _finopsTempdbFilterMgr = new DataGridFilterManager<TempdbSummaryRow>(FinOpsTempdbPressureDataGrid);
        _finopsWaitCategoryFilterMgr = new DataGridFilterManager<WaitCategorySummaryRow>(FinOpsWaitCategorySummaryDataGrid);
        _finopsExpensiveQueriesFilterMgr = new DataGridFilterManager<ExpensiveQueryRow>(FinOpsExpensiveQueriesDataGrid);
        _finopsMemoryGrantFilterMgr = new DataGridFilterManager<MemoryGrantEfficiencyRow>(FinOpsMemoryGrantEfficiencyDataGrid);
        _finopsIndexLockingFilterMgr = new DataGridFilterManager<IndexLockingRow>(FinOpsIndexLockingDataGrid);
        _finopsIndexAnalysisRollupFilterMgr = new DataGridFilterManager<IndexCleanupRollupRow>(FinOpsIndexAnalysisRollupGrid);
        _finopsIndexAnalysisFilterMgr = new DataGridFilterManager<IndexCleanupRecommendationRow>(FinOpsIndexAnalysisDetailGrid);
        _finopsRecommendationsFilterMgr = new DataGridFilterManager<RecommendationRow>(FinOpsRecommendationsDataGrid);

        _filterManagers[FinOpsDatabaseResourcesDataGrid] = _finopsDbResourcesFilterMgr;
        _filterManagers[FinOpsStorageGrowthDataGrid] = _finopsStorageGrowthFilterMgr;
        _filterManagers[FinOpsDatabaseSizesDataGrid] = _finopsDbSizesFilterMgr;
        _filterManagers[FinOpsPvsStatsDataGrid] = _finopsPvsStatsFilterMgr;
        _filterManagers[FinOpsApplicationConnectionsDataGrid] = _finopsAppConnectionsFilterMgr;
        _filterManagers[FinOpsServerInventoryDataGrid] = _finopsServerInventoryFilterMgr;
        _filterManagers[FinOpsHighImpactDataGrid] = _finopsHighImpactFilterMgr;
        _filterManagers[FinOpsIdleDatabasesDataGrid] = _finopsIdleDbsFilterMgr;
        _filterManagers[FinOpsTempdbPressureDataGrid] = _finopsTempdbFilterMgr;
        _filterManagers[FinOpsWaitCategorySummaryDataGrid] = _finopsWaitCategoryFilterMgr;
        _filterManagers[FinOpsExpensiveQueriesDataGrid] = _finopsExpensiveQueriesFilterMgr;
        _filterManagers[FinOpsMemoryGrantEfficiencyDataGrid] = _finopsMemoryGrantFilterMgr;
        _filterManagers[FinOpsIndexLockingDataGrid] = _finopsIndexLockingFilterMgr;
        _filterManagers[FinOpsIndexAnalysisRollupGrid] = _finopsIndexAnalysisRollupFilterMgr;
        _filterManagers[FinOpsIndexAnalysisDetailGrid] = _finopsIndexAnalysisFilterMgr;
        _filterManagers[FinOpsRecommendationsDataGrid] = _finopsRecommendationsFilterMgr;
    }

    /// <summary>
    /// A sub-tab switch reloads through the overlap-guarded <see cref="RefreshActiveSubTabAsync"/>. Build-time and
    /// bubbled child selections are ignored (<see cref="FrameworkElement.IsLoaded"/> and the sub-TabControl's own selection).
    /// The loads of the page that was left are cancelled (#13974). A return to that page loads it again.
    /// </summary>
    private async void FinOpsSubTabs_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!ReferenceEquals(e.OriginalSource, FinOpsSubTabControl) || !IsLoaded)
        {
            return;
        }

        ApplyServerGate();
        _serverLoads.Leave();
        _fleetLoads.Leave();
        if (_dataService is not null && ServerSelector.SelectedItem is DarlingServer server && !SelectedSubTabIsNotCollected)
        {
            SayFirstLoad(server, FinOpsSubTabControl.SelectedIndex);
        }

        await RefreshActiveSubTabAsync();
    }

    /// <summary>True when the picked server has no data for the active sub-tab, which then shows one line that says so and reads nothing.</summary>
    private bool SelectedSubTabIsNotCollected
        => FinOpsServerChoice.NotCollectedLine(ServerSelector.SelectedItem as DarlingServer, crossServer: SelectedSubTabIsCrossServer,
            recommendations: FinOpsSubTabControl.SelectedIndex == FinOpsRecommendationsSubTabIndex) is not null;

    /// <summary>
    /// Loads the FinOps tab's ACTIVE sub-tab only (Lite's visible-only rule). The shell's
    /// <see cref="LoadInnerTabAsync"/> owns the try/catch that surfaces failures on the status bar.
    /// </summary>
    /// <returns>False when every answer was dropped, so the load showed nothing. Each loader answers the same.</returns>
    private async Task<bool> LoadFinOpsAsync(ViewerLoadTimer? timer = null)
    {
        /* A PostgreSQL target has no SQL Server data for any single-server panel: run none of their reads (ApplyServerGate
           shows the one line). Server Inventory lists the fleet and always runs. */
        if (SelectedSubTabIsNotCollected)
        {
            return true;
        }

        /* #8549: every sub-tab's reads are booked on this load's clock by name, and the line leads with the sub-tab's own name. */
        timer?.Surface = ActiveSubTabSurface;
        SayFirstLoad(_server, FinOpsSubTabControl.SelectedIndex);
        switch (FinOpsSubTabControl.SelectedIndex)
        {
            case FinOpsDatabaseResourcesSubTabIndex:
                return await LoadFinOpsDatabaseResourcesAsync(timer);
            case FinOpsStorageGrowthSubTabIndex:
                return await LoadFinOpsStorageGrowthActiveAsync(timer);
            case FinOpsLockingSubTabIndex:
                return await LoadFinOpsIndexLockingAsync(timer);
            case FinOpsDatabaseSizesSubTabIndex:
                return await LoadFinOpsDatabaseSizesAsync(timer);
            case FinOpsPvsStatsSubTabIndex:
                return await LoadFinOpsPvsStatsAsync(timer);
            case FinOpsOptimizationSubTabIndex:
                return await LoadFinOpsOptimizationAsync(timer);
            case FinOpsHighImpactSubTabIndex:
                return await LoadFinOpsHighImpactAsync(timer);
            case FinOpsApplicationConnectionsSubTabIndex:
                return await LoadFinOpsApplicationConnectionsAsync(timer);
            case FinOpsServerInventorySubTabIndex:
                return await LoadFinOpsServerInventoryAsync(timer);
            case FinOpsIndexAnalysisSubTabIndex:
                return await LoadFinOpsIndexAnalysisAsync(timer);
            case FinOpsRecommendationsSubTabIndex:
                return await LoadFinOpsRecommendationsAsync(timer);
            case FinOpsUtilizationSubTabIndex:
            default:
                return await LoadFinOpsUtilizationAsync(timer);
        }
    }

    /// <summary>#8549: what a slow load's line calls the active sub-tab: "FinOps > " and the sub-tab's header, or "FinOps" before one is selected.</summary>
    private string ActiveSubTabSurface
        => (FinOpsSubTabControl.SelectedItem as TabItem)?.Header is string header && !string.IsNullOrWhiteSpace(header) ? "FinOps > " + header.Trim() : "FinOps";

    /// <summary>True while Server Inventory, the one sub-tab that reads the whole fleet rather than the picker's server, is the active sub-tab.</summary>
    private bool SelectedSubTabIsCrossServer => FinOpsSubTabControl.SelectedIndex == FinOpsServerInventorySubTabIndex;

    // ── Utilization ──

    /// <summary>#8549: each store read of the page is booked on the load's clock by name, and the client's own stretches (the summary cards, the grid and
    /// chart binds) as steps. The load logged "no store phase timed" and 3.5 s of "client work" in the field, which could not say whether the time was the
    /// six reads (they run one after another) or the page.</summary>
    private async Task<bool> LoadFinOpsUtilizationAsync(ViewerLoadTimer? timer)
    {
        var server = _server;
        var token = _finopsUtilizationLoads.Begin();
        var sizeChartFilter = BeginUtilizationRead(server);
        bool Picked() => IsPicked(server);

        UtilizationEfficiencyRow? data = null;
        var answered = await _finopsUtilizationLoads.ApplyAsync(token,
            () => ViewerServerTab.Timed(timer, "utilization read", _dataService.GetUtilizationEfficiencyAsync(server.ServerId, cancellationToken: ViewerReadScope.Current)),
            row =>
            {
                data = row;
                if (row is null)
                {
                    ViewerServerTab.ClientStep(timer, "utilization summary", () => ShowNoUtilization(server));
                }
            },
            Picked, () => ShowFailedRead(server, FinOpsSummaryContent, FinOpsTopTotalGrid, FinOpsTopAvgGrid, FinOpsDbSizeChart, FinOpsProvisioningTrendGrid));
        if (!answered || data is null || ViewerReadScope.Current.IsCancellationRequested)
        {
            return answered;
        }

        /* Per-server FinOps budget (0 = hide the cost cards, like Lite). */
        data.MonthlyCost = server.MonthlyCostUsd;

        /* #8549: the four reads below do not depend on each other, so they run side by side and the page waits for the
           slowest one. The trend reads its display zone first. */
        using var readFanOut = ViewerReadFanOut.Of(4);

        /* #5312: deliberately NOT narrowed by the saved database filter. The free-space figure is the server's volume headroom, a
           server-level health score, not a per-database size, so it reads every database's files whatever the filter says. */
        var sizesRead = ViewerServerTab.Timed(timer, "database sizes read", _dataService.GetDatabaseSizeLatestAsync(server.ServerId, cancellationToken: ViewerReadScope.Current));
        /* #4227: one round trip feeds both grids instead of two independent 24h query_stats scans. */
        var topRead = ViewerServerTab.Timed(timer, "top consumers read", _dataService.GetTopResourceConsumersAsync(server.ServerId, cancellationToken: ViewerReadScope.Current));
        var summaryRead = ViewerServerTab.Timed(timer, "database size summary read", _dataService.GetDatabaseSizeSummaryAsync(server.ServerId, databaseNames: sizeChartFilter, cancellationToken: ViewerReadScope.Current));
        var trendRead = ReadProvisioningTrendAsync(server, timer);

        var applied = await Task.WhenAll(
            _finopsUtilizationLoads.ApplyAsync(token, () => sizesRead, dbSizes => ViewerServerTab.ClientStep(timer, "utilization summary", () =>
            {
                /* Free space % for the storage health score, from the latest database sizes. */
                data.FreeSpacePct = FinOpsUtilizationFigures.FreeSpacePct(DatabaseSizeRow.AllocatedTotalMb(dbSizes), DatabaseSizeRow.FreeTotalMb(dbSizes));
                UpdateUtilizationSummary(data);
                FinOpsNoUtilizationMessage.Visibility = Visibility.Collapsed;
                FinOpsSummaryContent.Visibility = Visibility.Visible;
                MarkShown(FinOpsSummaryContent, server);
            }), Picked, () => ShowFailedRead(server, FinOpsSummaryContent)),
            _finopsUtilizationLoads.ApplyAsync(token, () => topRead, topConsumers => ViewerServerTab.ClientStep(timer, "top consumer grids bind", () =>
            {
                FinOpsTopTotalGrid.ItemsSource = topConsumers.ByTotal;
                FinOpsTopAvgGrid.ItemsSource = topConsumers.ByAvg;
                FinOpsTopTotalMessage.Visibility = FinOpsTopAvgMessage.Visibility = Visibility.Collapsed;
                MarkShown(FinOpsTopTotalGrid, server);
                MarkShown(FinOpsTopAvgGrid, server);
            }), Picked, () => ShowFailedRead(server, FinOpsTopTotalGrid, FinOpsTopAvgGrid)),
            _finopsUtilizationLoads.ApplyAsync(token, async () =>
            {
                await Task.WhenAll(sizesRead, summaryRead);
                return (DbSizes: await sizesRead, Bars: await summaryRead);
            }, sizes => ViewerServerTab.ClientStep(timer, "database size chart bind", () =>
            {
                FinOpsDbSizeChart.ItemsSource = sizes.Bars;
                /* A server with no CPU sample in the window is stale or not collecting: its latest sizes can be days old, so the chart is
                   hidden rather than shown as if they were current. */
                FinOpsDbSizeChartGroup.Visibility = data.ShowsDatabaseSizeChart ? Visibility.Visible : Visibility.Collapsed;
                /* The caption names only the databases that have a bar, so it is built from the list the chart is painted from. */
                var chartCaption = DatabaseSizeRow.ChartCaption(sizes.DbSizes, sizes.Bars.Select(b => b.DatabaseName));
                FinOpsDbSizeChartCaption.Text = chartCaption ?? "";
                FinOpsDbSizeChartCaption.Visibility = chartCaption is null ? Visibility.Collapsed : Visibility.Visible;
                MarkShown(FinOpsDbSizeChart, server);
            }), Picked, () => ShowFailedRead(server, FinOpsDbSizeChart)),
            _finopsUtilizationLoads.ApplyAsync(token, () => trendRead, trend => ViewerServerTab.ClientStep(timer, "provisioning trend bind", () =>
            {
                FinOpsProvisioningTrendGrid.ItemsSource = trend;
                FinOpsProvisioningTrendMessage.Visibility = Visibility.Collapsed;
                MarkShown(FinOpsProvisioningTrendGrid, server);
            }), Picked, () => ShowFailedRead(server, FinOpsProvisioningTrendGrid)));
        return applied.Contains(true);
    }

    /// <summary>The panels of the page that hold no figures of <paramref name="server"/> say that they are loading. Returns the size chart's database filter.</summary>
    private IReadOnlyList<string>? BeginUtilizationRead(DarlingServer server)
    {
        var sizeChartFilter = BeginFilteredRead(server, db: null, FinOpsDbSizeChart);
        if (ReadParts[FinOpsSummaryContent].Loading(server.ServerId))
        {
            FinOpsProvisioningStatusBorder.Visibility = Visibility.Collapsed;
        }

        /* #13957: the panels below the figures say so too. They bind after the summary shows. */
        foreach (var panel in new FrameworkElement[] { FinOpsTopTotalGrid, FinOpsTopAvgGrid, FinOpsProvisioningTrendGrid })
        {
            ReadParts[panel].Loading(server.ServerId);
        }

        return sizeChartFilter;
    }

    /// <summary>The page of a server with no utilization row: the empty text, and no figure of an earlier read.</summary>
    private void ShowNoUtilization(DarlingServer server)
    {
        UpdateUtilizationSummary(null);
        FinOpsNoUtilizationMessage.Visibility = Visibility.Visible;
        FinOpsSummaryContent.Visibility = Visibility.Collapsed;
        EmptyDatabaseSizeChart();
        MarkShown(FinOpsSummaryContent, server);
        MarkShown(FinOpsDbSizeChart, server);
        /* Their reads did not run, so the next load is their first. */
        ReadParts[FinOpsTopTotalGrid].Clear();
        ReadParts[FinOpsTopAvgGrid].Clear();
        ReadParts[FinOpsProvisioningTrendGrid].Clear();
    }

    private void EmptyDatabaseSizeChart()
    {
        FinOpsDbSizeChart.ItemsSource = null;
        FinOpsDbSizeChartGroup.Visibility = Visibility.Collapsed;
        FinOpsDbSizeChartCaption.Text = "";
        FinOpsDbSizeChartCaption.Visibility = Visibility.Collapsed;
    }

    /// <summary>The provisioning trend: the display zone its days are counted in, then the trend read. The trend's days are counted in the selected time
    /// display on this server's clock, as every other time on the page reads.</summary>
    private async Task<List<ProvisioningTrendRow>> ReadProvisioningTrendAsync(DarlingServer server, ViewerLoadTimer? timer)
    {
        var dayZone = await ViewerServerTab.Timed(timer, "display zone read", _dataService.DisplayDayZoneAsync(server.ServerId, cancellationToken: ViewerReadScope.Current));
        return await ViewerServerTab.Timed(timer, "provisioning trend read", _dataService.GetProvisioningTrendAsync(server.ServerId, dayZone, cancellationToken: ViewerReadScope.Current));
    }

    private void UpdateUtilizationSummary(UtilizationEfficiencyRow? data)
    {
        /* The trend is read on its own and its card lies under the page's empty text, so it shows only with the summary. */
        FinOpsProvisioningTrendCard.Visibility = data is null ? Visibility.Collapsed : Visibility.Visible;
        if (data == null)
        {
            FinOpsProvisioningStatusBorder.Visibility = Visibility.Visible;
            FinOpsProvisioningStatusText.Text = "No Data";
            FinOpsProvisioningStatusBorder.Background = new SolidColorBrush(Colors.Gray);
            FinOpsAvgCpuText.Text = FinOpsP95CpuText.Text = FinOpsMaxCpuText.Text = FinOpsCpuSamplesText.Text = "-";
            FinOpsCpuCountText.Text = "-";
            FinOpsCpuCountUnitText.Text = ServerHardwareScope.CpuCountUnit(null);
            FinOpsWorkerThreadsText.Text = "-";
            FinOpsWorkerThreadsUnitText.Text = " workers, ";
            FinOpsAvgCpuBar.Width = FinOpsP95CpuBar.Width = FinOpsMaxCpuBar.Width = 0;
            FinOpsMemoryUtilBar.Width = FinOpsMemoryRatioBar.Width = 0;
            FinOpsMemoryUtilText.Text = FinOpsMemoryRatioText.Text = "-";
            FinOpsMemoryUtilText.ToolTip = FinOpsMemoryUtilBar.ToolTip = null;
            FinOpsPhysicalMemoryText.Text = FinOpsTargetMemoryText.Text = FinOpsTotalMemoryText.Text = FinOpsBufferPoolText.Text = "-";
            FinOpsClassificationExplanation.Text = "";
            FinOpsUtilizationContent.Visibility = Visibility.Collapsed;
            FinOpsHealthScoreBorder.Visibility = Visibility.Collapsed;
            FinOpsComputeCostCard.Visibility = Visibility.Collapsed;
            FinOpsTotalCostCard.Visibility = Visibility.Collapsed;
            return;
        }

        FinOpsUtilizationContent.Visibility = Visibility.Visible;

        /* An empty status is "no verdict" (no CPU sample in the window), not a blank label. */
        FinOpsProvisioningStatusBorder.Visibility = Visibility.Visible;
        FinOpsProvisioningStatusText.Text = ProvisioningVerdict.StatusLabel(data.ProvisioningStatus, data.CpuSamples);
        switch (data.ProvisioningStatus)
        {
            case "RIGHT_SIZED":
                FinOpsProvisioningStatusBorder.Background = new SolidColorBrush((Color)ColorConverter.ConvertFromString("#27AE60"));
                break;
            case "OVER_PROVISIONED":
                FinOpsProvisioningStatusBorder.Background = new SolidColorBrush((Color)ColorConverter.ConvertFromString("#F39C12"));
                break;
            case "UNDER_PROVISIONED":
                FinOpsProvisioningStatusBorder.Background = new SolidColorBrush((Color)ColorConverter.ConvertFromString("#E74C3C"));
                break;
            default:
                FinOpsProvisioningStatusBorder.Background = new SolidColorBrush(Colors.Gray);
                break;
        }

        /* CPU text + bars */
        /* A window with no CPU sample shows dashes and empty bars: the 0s the read returns came from nothing. */
        FinOpsAvgCpuText.Text = data.AvgCpuText;
        FinOpsP95CpuText.Text = data.P95CpuText;
        FinOpsMaxCpuText.Text = data.MaxCpuText;
        FinOpsCpuSamplesText.Text = data.CpuSamples.ToString("N0");
        /* On an Azure SQL Database the count is its vCores, named as vCores, and n/a where its service objective names none: the
           scheduler count it can see is never shown as the CPU it is given. */
        FinOpsCpuCountText.Text = ServerHardwareScope.CpuCountText(data.EngineEdition, data.CpuCount);
        FinOpsCpuCountUnitText.Text = ServerHardwareScope.CpuCountUnit(data.EngineEdition);
        /* The in-use count is n/a where it was not collected (NULL on an Azure SQL Database), never 0; the maximum shows as stored. */
        FinOpsWorkerThreadsText.Text = ServerHardwareScope.WorkerThreadsPart(data.CurrentWorkersCount, data.MaxWorkersCount);
        FinOpsWorkerThreadsUnitText.Text = ServerHardwareScope.WorkerThreadsUnit(data.MaxWorkersCount);

        SetBar(FinOpsAvgCpuBar, FinOpsAvgCpuFilled, FinOpsAvgCpuEmpty, data.HasCpuSample ? (double)data.AvgCpuPct : 0);
        SetBar(FinOpsP95CpuBar, FinOpsP95CpuFilled, FinOpsP95CpuEmpty, data.HasCpuSample ? (double)data.P95CpuPct : 0);
        SetBar(FinOpsMaxCpuBar, FinOpsMaxCpuFilled, FinOpsMaxCpuEmpty, data.HasCpuSample ? data.MaxCpuPct : 0);

        /* Stolen Memory % = (Total Server Memory - Buffer Pool) / Total Server Memory */
        var stolen = new StolenMemory(data.TotalMemoryMb, data.TargetMemoryMb, data.BufferPoolMb);
        var stolenPct = (double)stolen.Percent;
        FinOpsMemoryUtilText.Text = $"{stolenPct:N1}%"; /* one decimal, as the tooltip and the web tile say it (#7562) */
        SetBar(FinOpsMemoryUtilBar, FinOpsMemUtilFilled, FinOpsMemUtilEmpty, stolenPct, flagHigh: !data.MemoryIsStale && ProvisioningVerdict.StolenMemoryIsHigh(stolen, data.EngineEdition));
        /* A figure that reads amber or red says why (#6139); otherwise there is nothing to say. */
        var stolenNote = data.MemoryIsStale ? "" : ProvisioningVerdict.StolenMemoryNote(stolen, data.EngineEdition, System.Globalization.CultureInfo.CurrentCulture);
        FinOpsMemoryUtilText.ToolTip = FinOpsMemoryUtilBar.ToolTip = stolenNote.Length == 0 ? null : stolenNote;

        /* Buffer Pool % = Buffer Pool / Physical Memory */
        var bpPct = FinOpsUtilizationFigures.BufferPoolPct(data.BufferPoolMb, data.PhysicalMemoryMb);

        /* Physical memory and the buffer pool's share of it come from memory_stats, which on an Azure SQL Database is the
           database's own (its memory limit, from committed_target_kb), not the host's RAM. So both are shown on every
           edition, and only the caption and the verdict's wording change there. */
        FinOpsMemoryRatioText.Text = $"{bpPct:N1}%";
        SetBar(FinOpsMemoryRatioBar, FinOpsMemRatioFilled, FinOpsMemRatioEmpty, bpPct);

        FinOpsPhysicalMemoryCaption.Text = ServerHardwareScope.PhysicalMemoryCaption(data.EngineEdition);
        FinOpsPhysicalMemoryText.Text = $"{data.PhysicalMemoryMb:N0} MB";
        FinOpsTargetMemoryText.Text = $"{data.TargetMemoryMb:N0} MB";
        FinOpsTotalMemoryText.Text = $"{data.TotalMemoryMb:N0} MB";
        FinOpsBufferPoolText.Text = $"{data.BufferPoolMb:N0} MB";

        FinOpsClassificationExplanation.Text = FinOpsUtilizationFigures.Explanation(data.ToDto(), CultureInfo.CurrentCulture);

        /* Cost summary cards — shown only when a monthly budget is configured (0 = hidden, like Lite). */
        if (data.MonthlyCost > 0)
        {
            FinOpsAnnualComputeCostText.Text = $"${data.MonthlyCost:N0}/mo";
            FinOpsAnnualTotalCostText.Text = $"${data.AnnualCost:N0}/yr";
            FinOpsComputeCostCard.Visibility = Visibility.Visible;
            FinOpsTotalCostCard.Visibility = Visibility.Visible;
        }
        else
        {
            FinOpsComputeCostCard.Visibility = Visibility.Collapsed;
            FinOpsTotalCostCard.Visibility = Visibility.Collapsed;
        }

        /* Health score: CPU, memory and storage on every edition. The memory term reads memory_stats, which on an Azure SQL
           Database is the database's own. */
        data.HealthScore = data.ComputeHealthScore();
        /* A window with no CPU or no memory sample has no score: the other terms alone could read a full 100.
           It shows a dash on a gray badge, and the tooltip says why. */
        FinOpsHealthScoreBorder.ToolTip = data.HealthScoreNote;
        FinOpsHealthScoreText.Text = data.HealthScoreText;
        FinOpsHealthScoreBorder.Background = new SolidColorBrush((Color)ColorConverter.ConvertFromString(data.HealthScoreColor));
        FinOpsHealthScoreBorder.Visibility = Visibility.Visible;
    }

    private static void SetBar(Border bar, ColumnDefinition filled, ColumnDefinition empty, double pct, bool flagHigh = true)
    {
        var clamped = Math.Max(0, Math.Min(100, pct));

        var color = clamped switch
        {
            > 85 when flagHigh => "#E74C3C",
            > 60 when flagHigh => "#F39C12",
            _ => "#27AE60"
        };
        bar.Background = new SolidColorBrush((Color)ColorConverter.ConvertFromString(color));

        /* #13510: a load with no data sets the bar's own width to 0, so the bar takes its column's width again here. */
        bar.Width = double.NaN;
        filled.Width = new GridLength(Math.Max(clamped, 0.1), GridUnitType.Star);
        empty.Width = new GridLength(Math.Max(100 - clamped, 0.1), GridUnitType.Star);
    }

    /// <summary>The hours-back a FinOps list reads for its picker (#5562 R5). These reads take "hours back from now", so the
    /// pickers are rolling-only in whole hours (<see cref="RollingUnitRule"/>): the span is the hours back, exactly. The
    /// round-up in <see cref="ViewerTimeRangeWindow.HoursBack"/> is only a guard; the picker never offers a finished period
    /// or a span under an hour.</summary>
    private static int HoursBackFromPicker(TimeRangePicker picker)
    {
        var now = DateTime.UtcNow;
        var (startUtc, _, _) = ViewerTimeRangeWindow.Window(picker.Value, now, ViewerTimeHelper.CurrentDisplayZone());
        return ViewerTimeRangeWindow.HoursBack(startUtc, now);
    }

    // ── Database Resources ──

    /* #13050, #13605: newest load wins, one sequence per loader. */
    private readonly FinOpsLoadSequence _finopsUtilizationLoads = new();
    private readonly FinOpsLoadSequence _finopsDatabaseSizesLoads = new();
    private readonly FinOpsLoadSequence _finopsPvsLoads = new();
    private readonly FinOpsLoadSequence _finopsAppConnectionsLoads = new();
    private readonly FinOpsLoadSequence _finopsIdleDatabasesLoads = new();
    private readonly FinOpsLoadSequence _finopsTempdbLoads = new();
    private readonly FinOpsLoadSequence _finopsMemoryGrantLoads = new();
    private readonly FinOpsLoadSequence _finopsDatabaseResourcesLoads = new();
    private readonly FinOpsLoadSequence _finopsHighImpactLoads = new();
    private readonly FinOpsLoadSequence _finopsWaitCategoryLoads = new();
    private readonly FinOpsLoadSequence _finopsExpensiveQueriesLoads = new();

    /// <summary>What a ranged panel's load checks before it binds: its server and its range are both still picked.</summary>
    private Func<bool> StillPicked(DarlingServer server, TimeRangePicker picker)
    {
        var range = picker.Value;
        return () => IsPicked(server) && Equals(picker.Value, range);
    }

    private async Task<bool> LoadFinOpsDatabaseResourcesAsync() => await LoadFinOpsDatabaseResourcesAsync(null);

    private async Task<bool> LoadFinOpsDatabaseResourcesAsync(ViewerLoadTimer? timer)
    {
        var server = _server;
        var hoursBack = HoursBackFromPicker(FinOpsResourceUsageTimeRangeCombo);
        ReadParts[FinOpsDatabaseResourcesDataGrid].Reading(FinOpsResourceUsageTimeRangeCombo.Value);
        return await _finopsDatabaseResourcesLoads.RunAsync(
            () => ViewerServerTab.Timed(timer, "database resources read", _dataService.GetDatabaseResourceUsageWithNoteAsync(server.ServerId, hoursBack, cancellationToken: ViewerReadScope.Current)),
            read => ViewerServerTab.ClientStep(timer, "database resources bind", () =>
            {
                var data = read.Rows;
                FinOpsDbResourcesNote.Text = read.Note?.Text ?? "";
                FinOpsDbResourcesNote.ToolTip = read.Note?.Detail;
                _finopsDbResourcesFilterMgr!.UpdateData(data);
                FinOpsNoDatabaseResourcesMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
                FinOpsDbResourcesCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "database") : "";
                MarkShown(FinOpsDatabaseResourcesDataGrid, server);
            }),
            StillPicked(server, FinOpsResourceUsageTimeRangeCombo), () => ShowFailedRead(server, FinOpsDatabaseResourcesDataGrid));
    }

    // ── Database Sizes ──

    private async Task<bool> LoadFinOpsDatabaseSizesAsync() => await LoadFinOpsDatabaseSizesAsync(null);

    private async Task<bool> LoadFinOpsDatabaseSizesAsync(ViewerLoadTimer? timer)
    {
        var server = _server;
        /* #8549: the table sizes read does not depend on the database sizes read, so it starts beside it. It started only after the sizes grid was
           bound, which put its whole round trip behind the first one. The sizes grid is still bound as soon as its own read is in. */
        using var readFanOut = ViewerReadFanOut.Of(3);

        /* Proportional cost share by size (mirrors Lite's LoadDatabaseSizesAsync). The share is of the whole server's allocated size,
           so a database filter narrows the rows without shrinking the total (#7174). A row with no allocated size (the Hyperscale
           log file, in the log service) takes no share. */
        var filter = BeginFilteredRead(server, db: null, FinOpsDatabaseSizesDataGrid, FinOpsTableSizesDataGrid);
        var sizesRead = ViewerServerTab.Timed(timer, "database sizes read", _dataService.GetDatabaseSizeLatestWithCostShareAsync(server.ServerId, filter, server.MonthlyCostUsd, cancellationToken: ViewerReadScope.Current));
        var tablesRead = ViewerServerTab.Timed(timer, "table sizes read", _dataService.GetTableSizesAsync(server.ServerId, filter, cancellationToken: ViewerReadScope.Current));
        var drivesRead = ViewerServerTab.Timed(timer, "fixed drives read", _dataService.GetFixedDrivesAsync(server.ServerId, cancellationToken: ViewerReadScope.Current));

        var token = _finopsDatabaseSizesLoads.Begin();
        var applied = await Task.WhenAll(
            _finopsDatabaseSizesLoads.ApplyAsync(token, () => sizesRead, data => ViewerServerTab.ClientStep(timer, "database sizes bind", () =>
            {
                _finopsDbSizesFilterMgr!.UpdateData(data);
                FinOpsNoDbSizesMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
                FinOpsDbSizeCountIndicator.Text = DatabaseSizeRow.Caption(data);

                /* The Note column holds words only for a row that has a note, so a server with none gets no empty column. */
                FinOpsDatabaseSizesNoteColumn.Visibility = data.Any(r => r.Note != null) ? Visibility.Visible : Visibility.Collapsed;
                MarkShown(FinOpsDatabaseSizesDataGrid, server);
            }), () => IsPicked(server), () => ShowFailedRead(server, FinOpsDatabaseSizesDataGrid)),
            _finopsDatabaseSizesLoads.ApplyAsync(token, () => tablesRead,
                rows => ViewerServerTab.ClientStep(timer, "table sizes bind", () => BindFinOpsTableSizes(rows, server)),
                () => IsPicked(server), () => ShowFailedRead(server, FinOpsTableSizesDataGrid)),
            _finopsDatabaseSizesLoads.ApplyAsync(token, () => drivesRead,
                drives => ViewerServerTab.ClientStep(timer, "fixed drives bind", () =>
                {
                    BindFinOpsFixedDrives(drives);
                    MarkShown(FinOpsFixedDrivesDataGrid, server);
                }),
                () => IsPicked(server), () => ShowFailedRead(server, FinOpsFixedDrivesDataGrid)));
        return applied.Contains(true);
    }

    /// <summary>The drives with no database files under the files grid (#13309). A server with none shows nothing.</summary>
    private void BindFinOpsFixedDrives(List<FixedDriveRow> drives)
    {
        FinOpsFixedDrivesDataGrid.ItemsSource = drives;
        FinOpsFixedDrivesPanel.Visibility = drives.Count == 0 ? Visibility.Collapsed : Visibility.Visible;
        FinOpsFixedDrivesNote.Text = drives.Count == 0
            ? ""
            : $"No files of online databases on {(drives.Count == 1 ? "this drive" : "these drives")}. Collected {HistoryTime.SnapshotCollected(drives[0].CollectionTimeUtc, "--")}.";
    }

    /// <summary>#6388: Table &amp; Index Sizes under the database files, the same shared read as the web's <c>get_table_index_sizes</c>
    /// (one page of the largest tables, one row past it observing truncation). A moment, not the toolbar's window. The caller starts
    /// the read (#8549) so it runs beside the database sizes read.</summary>
    private void BindFinOpsTableSizes(List<TableSizeGrowthRow> rows, DarlingServer server)
    {
        var truncated = rows.Count > DarlingTableSizeGrowthReader.TopTables;
        var page = truncated ? rows.Take(DarlingTableSizeGrowthReader.TopTables).ToList() : rows;

        FinOpsTableSizesDataGrid.ItemsSource = page;
        FinOpsNoTableSizesMessage.Visibility = page.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        FinOpsTableSizesNote.Text = page.Count == 0
            ? ""
            : $"{CountText.Plural(page.Count, "table")}, largest first, at the {HistoryTime.SnapshotCollected(page[0].LatestSnapshotTime, "--")} snapshot"
              + (truncated ? $"; the {DarlingTableSizeGrowthReader.TopTables} largest of more" : "")
              + (page[0].DaysOfData < 30 ? $"; the store holds {CountText.Plural(page[0].DaysOfData, "day")} of snapshots, so growth the history does not reach shows n/a" : "");
        MarkShown(FinOpsTableSizesDataGrid, server);
    }

    // ── Version Store (PVS) ──

    private async Task<bool> LoadFinOpsPvsStatsAsync() => await LoadFinOpsPvsStatsAsync(null);

    private async Task<bool> LoadFinOpsPvsStatsAsync(ViewerLoadTimer? timer)
    {
        var server = _server;
        /* #8549: the trend read does not depend on the grid's, so it starts beside it (it started only once the grid was bound). The grid is
           still bound as soon as its own read is in. */
        using var readFanOut = ViewerReadFanOut.Of(2);
        var filter = BeginFilteredRead(server, db: null, FinOpsPvsStatsDataGrid, FinOpsPvsTrendChart);
        var statsRead = ViewerServerTab.Timed(timer, "version store read", _dataService.GetPvsStatsLatestWithNoteAsync(server, filter, cancellationToken: ViewerReadScope.Current));
        /* #1984 stage 2: the trend beside the grid — "when did it start growing" on the same axis
           family as Storage Growth. Top-5 databases by current PVS size, 7 days of hourly points. */
        var trendRead = ViewerServerTab.Timed(timer, "version store trend read", _dataService.GetPvsTrendAsync(server.ServerId, DateTime.UtcNow.AddDays(-7), filter, cancellationToken: ViewerReadScope.Current));

        var token = _finopsPvsLoads.Begin();
        var applied = await Task.WhenAll(
            _finopsPvsLoads.ApplyAsync(token, () => statsRead, stats => ViewerServerTab.ClientStep(timer, "version store grid bind", () =>
            {
                var (data, secondaryNote) = stats;
                /* #7706: a database held only as an availability group secondary copy has no row here; the strip says so, as the web page does. */
                FinOpsPvsSecondaryNote.Text = secondaryNote ?? "";
                FinOpsPvsSecondaryNote.Visibility = secondaryNote is null ? Visibility.Collapsed : Visibility.Visible;
                _finopsPvsStatsFilterMgr!.UpdateData(data);
                FinOpsNoPvsStatsMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
                FinOpsPvsCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "database") : "";
                MarkShown(FinOpsPvsStatsDataGrid, server);
            }), () => IsPicked(server), () => ShowFailedRead(server, FinOpsPvsStatsDataGrid)),
            _finopsPvsLoads.ApplyAsync(token, () => trendRead, trend => ViewerServerTab.ClientStep(timer, "version store trend chart", () =>
            {
                RenderPvsTrendChart(trend);
                MarkShown(FinOpsPvsTrendChart, server);
            }), () => IsPicked(server), () => ShowFailedRead(server, FinOpsPvsTrendChart)));
        return applied.Contains(true);
    }

    /// <summary>
    /// One line per database, legend labels carrying each database's latest %-of-database. Hidden when there are no
    /// points. Series colours rotate the shared chart palette by series index so a redraw is stable.
    /// </summary>
    private readonly ChartRenderHelper _chartHelper = new();

    private void RenderPvsTrendChart(List<PvsTrendPoint> trend)
    {
        if (trend.Count == 0)
        {
            FinOpsPvsTrendChart.Visibility = Visibility.Collapsed;
            return;
        }

        FinOpsPvsTrendChart.Visibility = Visibility.Visible;
        _chartHelper.ClearChart(FinOpsPvsTrendChart); // #8086: a reset also removes the last refresh's legend panel
        ViewerChartCards.AttachChart(FinOpsPvsTrendChart); // #8151: the reset swapped in a new plot
        ChartStyle.ApplyThemeToChart(FinOpsPvsTrendChart);

        var seriesIndex = 0;
        foreach (var series in trend.GroupBy(t => t.DatabaseName).OrderByDescending(g => g.Max(t => t.PvsSizeMb)))
        {
            var points = series.OrderBy(t => t.CollectionTime).ToList();
            var times = points.Select(t => t.CollectionTime.ToOADate()).ToArray();
            var values = points.Select(t => t.PvsSizeMb).ToArray();

            var line = FinOpsPvsTrendChart.Plot.Add.TimeSeries(times, values);
            line.Color = ScottPlot.Color.FromHex(ChartPalette.CyclingColor(seriesIndex++));
            ChartStyle.StyleScatter(line);
            var latestPct = points[^1].PctOfDatabase;
            line.LegendText = latestPct is double pct
                ? $"{series.Key} ({pct:0.0}% of DB)"
                : series.Key;
        }

        FinOpsPvsTrendChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        ChartStyle.ReapplyAxisColors(FinOpsPvsTrendChart); // #13798: the time axis is a new one, in the library's colours
        FinOpsPvsTrendChart.Plot.Axes.AutoScale();
        FinOpsPvsTrendChart.Plot.YLabel("MB");
        _chartHelper.ShowChartLegend(FinOpsPvsTrendChart); // #8086: beside or under the plot, never over it
        FinOpsPvsTrendChart.Refresh();
    }

    // ── Application Connections ──

    private async Task<bool> LoadFinOpsApplicationConnectionsAsync() => await LoadFinOpsApplicationConnectionsAsync(null);

    private async Task<bool> LoadFinOpsApplicationConnectionsAsync(ViewerLoadTimer? timer)
    {
        var server = _server;
        return await _finopsAppConnectionsLoads.RunAsync(
            () => ViewerServerTab.Timed(timer, "application connections read", _dataService.GetApplicationConnectionsAsync(server.ServerId, cancellationToken: ViewerReadScope.Current)),
            data => ViewerServerTab.ClientStep(timer, "application connections bind", () =>
            {
                _finopsAppConnectionsFilterMgr!.UpdateData(data);
                FinOpsNoAppConnectionsMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
                FinOpsAppConnectionsCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "application") : "";
                MarkShown(FinOpsApplicationConnectionsDataGrid, server);
            }),
            () => IsPicked(server), () => ShowFailedRead(server, FinOpsApplicationConnectionsDataGrid));
    }

    // ── High Impact ──

    /// <summary>#12948: the empty text of a panel over raw rows, which says so when its collector did not watch the whole range. Null when the panel has rows.</summary>
    private async Task<string?> WatchedEmptyTextAsync(DarlingServer server, string collectorName, string usual, int rowCount, int hoursBack)
    {
        if (rowCount > 0)
        {
            return null;
        }

        var now = DateTime.UtcNow;
        return await _dataService.EmptyRangeClaimAsync(server.ServerId, collectorName, now.AddHours(-hoursBack), now, readRaw: true, cancellationToken: ViewerReadScope.Current) ?? usual;
    }

    private async Task<bool> LoadFinOpsHighImpactAsync() => await LoadFinOpsHighImpactAsync(null);

    private async Task<bool> LoadFinOpsHighImpactAsync(ViewerLoadTimer? timer)
    {
        var server = _server;
        var hoursBack = HoursBackFromPicker(FinOpsHighImpactTimeRangeCombo);
        ReadParts[FinOpsHighImpactDataGrid].Reading(FinOpsHighImpactTimeRangeCombo.Value);
        return await _finopsHighImpactLoads.RunAsync(
            async () =>
            {
                var data = await ViewerServerTab.Timed(timer, "high impact queries read", _dataService.GetHighImpactQueriesAsync(server.ServerId, hoursBack, cancellationToken: ViewerReadScope.Current));
                foreach (var row in data) row.Server = server;
                return (Data: data, EmptyText: await WatchedEmptyTextAsync(server, "query_stats", "No high-impact queries found for this time range.", data.Count, hoursBack));
            },
            answer => ViewerServerTab.ClientStep(timer, "high impact queries bind", () =>
            {
                var (data, emptyText) = answer;
                if (emptyText != null) PerformanceMonitor.Ui.EmptyState.SetMessage(FinOpsHighImpactNoDataMessage, emptyText);
                _finopsHighImpactFilterMgr!.UpdateData(data);
                FinOpsHighImpactNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
                FinOpsHighImpactCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "high-impact query", "high-impact queries") : "";
                MarkShown(FinOpsHighImpactDataGrid, server);
            }),
            StillPicked(server, FinOpsHighImpactTimeRangeCombo), () => ShowFailedRead(server, FinOpsHighImpactDataGrid));
    }

    // ── Optimization (idle DBs + tempdb + wait categories + expensive queries + memory grants) ──

    private async Task<bool> LoadFinOpsOptimizationAsync() => await LoadFinOpsOptimizationAsync(null);

    /// <summary>#8549: the five panels load side by side, and each is booked on the load's clock by name (its read and its grid bind), so a slow
    /// Optimization says which panel was slow.</summary>
    private async Task<bool> LoadFinOpsOptimizationAsync(ViewerLoadTimer? timer)
    {
        using var readFanOut = ViewerReadFanOut.Of(5);

        var applied = await Task.WhenAll(
            ViewerServerTab.Timed(timer, "idle databases panel", LoadFinOpsIdleDatabasesAsync()),
            ViewerServerTab.Timed(timer, "tempdb summary panel", LoadFinOpsTempdbSummaryAsync()),
            ViewerServerTab.Timed(timer, "wait categories panel", LoadFinOpsWaitCategorySummaryAsync()),
            ViewerServerTab.Timed(timer, "expensive queries panel", LoadFinOpsExpensiveQueriesAsync()),
            ViewerServerTab.Timed(timer, "memory grants panel", LoadFinOpsMemoryGrantEfficiencyAsync()));
        return applied.Contains(true);
    }

    private async Task<bool> LoadFinOpsIdleDatabasesAsync()
    {
        var server = _server;
        return await _finopsIdleDatabasesLoads.RunAsync(
            () => _dataService.GetIdleDatabaseReadAsync(server.ServerId, cancellationToken: ViewerReadScope.Current),
            answer =>
            {
                var (covered, data) = answer;
                _finopsIdleDbsFilterMgr!.UpdateData(data);
                FinOpsIdleDatabasesNoDataMessage.Text = DarlingFinOpsOptimizationReader.IdleDatabasesEmptyText(covered);
                FinOpsIdleDatabasesNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
                FinOpsIdleDatabasesCountIndicator.Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "idle database") : "";
                MarkShown(FinOpsIdleDatabasesDataGrid, server);
            },
            () => IsPicked(server), () => ShowFailedRead(server, FinOpsIdleDatabasesDataGrid));
    }

    private async Task<bool> LoadFinOpsTempdbSummaryAsync()
    {
        var server = _server;
        return await _finopsTempdbLoads.RunAsync(
            () => _dataService.GetTempdbSummaryAsync(server.ServerId, cancellationToken: ViewerReadScope.Current),
            data =>
            {
                _finopsTempdbFilterMgr!.UpdateData(data);
                FinOpsTempdbPressureNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
                MarkShown(FinOpsTempdbPressureDataGrid, server);
            },
            () => IsPicked(server), () => ShowFailedRead(server, FinOpsTempdbPressureDataGrid));
    }

    private async Task<bool> LoadFinOpsWaitCategorySummaryAsync()
    {
        var server = _server;
        var hoursBack = HoursBackFromPicker(FinOpsWaitStatsTimeRangeCombo);
        ReadParts[FinOpsWaitCategorySummaryDataGrid].Reading(FinOpsWaitStatsTimeRangeCombo.Value);
        return await _finopsWaitCategoryLoads.RunAsync(
            async () =>
            {
                var data = await _dataService.GetWaitCategorySummaryAsync(server.ServerId, hoursBack, cancellationToken: ViewerReadScope.Current);
                return (Data: data, EmptyText: await WatchedEmptyTextAsync(server, "wait_stats", "No wait stats data available", data.Count, hoursBack));
            },
            answer =>
            {
                ShowWaitCategorySummary(answer.Data, answer.EmptyText, hoursBack);
                MarkShown(FinOpsWaitCategorySummaryDataGrid, server);
            },
            StillPicked(server, FinOpsWaitStatsTimeRangeCombo), () => ShowFailedRead(server, FinOpsWaitCategorySummaryDataGrid));
    }

    private void ShowWaitCategorySummary(List<WaitCategorySummaryRow> data, string? emptyText, int hoursBack)
    {
        /* Proportional cost share scaled to the window (mirrors Lite: the monthly budget scaled by the window hours). */
        if (_server.MonthlyCostUsd > 0 && data.Count > 0)
        {
            var windowBudget = FinOpsCost.WindowBudget(_server.MonthlyCostUsd, hoursBack);
            var totalWait = data.Sum(w => w.TotalWaitTimeMs);
            if (totalWait > 0)
            {
                foreach (var w in data)
                    w.MonthlyCostShare = FinOpsCost.Share(w.TotalWaitTimeMs, (decimal)totalWait, windowBudget);
            }
        }

        if (emptyText != null) PerformanceMonitor.Ui.EmptyState.SetMessage(FinOpsWaitCategorySummaryNoDataMessage, emptyText);
        _finopsWaitCategoryFilterMgr!.UpdateData(data);
        FinOpsWaitCategorySummaryNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    private async Task<bool> LoadFinOpsExpensiveQueriesAsync()
    {
        var server = _server;
        var hoursBack = HoursBackFromPicker(FinOpsExpensiveQueriesTimeRangeCombo);
        ReadParts[FinOpsExpensiveQueriesDataGrid].Reading(FinOpsExpensiveQueriesTimeRangeCombo.Value);
        return await _finopsExpensiveQueriesLoads.RunAsync(
            async () =>
            {
                var data = await _dataService.GetExpensiveQueriesAsync(server.ServerId, hoursBack, cancellationToken: ViewerReadScope.Current);
                return (Data: data, EmptyText: await WatchedEmptyTextAsync(server, "query_stats", "No expensive queries found", data.Count, hoursBack));
            },
            answer =>
            {
                ShowExpensiveQueries(answer.Data, answer.EmptyText, hoursBack);
                MarkShown(FinOpsExpensiveQueriesDataGrid, server);
            },
            StillPicked(server, FinOpsExpensiveQueriesTimeRangeCombo), () => ShowFailedRead(server, FinOpsExpensiveQueriesDataGrid));
    }

    private void ShowExpensiveQueries(List<ExpensiveQueryRow> data, string? emptyText, int hoursBack)
    {
        ExpensiveQueryRow.SetCostShares(data, _server.MonthlyCostUsd, hoursBack, DateTime.UtcNow);

        if (emptyText != null) PerformanceMonitor.Ui.EmptyState.SetMessage(FinOpsExpensiveQueriesNoDataMessage, emptyText);
        _finopsExpensiveQueriesFilterMgr!.UpdateData(data);
        FinOpsExpensiveQueriesNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;

        /* #1661: query text and plans live only in the raw tier, so this panel cannot answer a window wider than
           the raw horizon no matter what the picker offers. Say so rather than presenting a few days of data as
           though it were the month that was asked for — the aggregate FinOps panels DO reach further back via the
           rollups, so without this note the two would look inconsistent for no visible reason. */
        var now = DateTime.UtcNow;
        var (_, clamped) = RetentionTierRouter.ClampToTextHorizon(now, now.AddHours(-hoursBack));
        var coverageNote = clamped
            ? $", showing the last {RetentionTierRouter.RawTextHorizon.TotalDays:N0} days; query text and plans are not retained beyond that"
            : "";

        FinOpsExpensiveQueriesCountIndicator.Text = data.Count > 0
            ? $"{PerformanceMonitor.Common.CountText.Plural(data.Count, "query", "queries")}{coverageNote}"
            : clamped ? coverageNote.TrimStart(',', ' ') : "";
    }

    private async Task<bool> LoadFinOpsMemoryGrantEfficiencyAsync()
    {
        var server = _server;
        return await _finopsMemoryGrantLoads.RunAsync(
            async () =>
            {
                /* The rows' days are counted in the selected time display on this server's clock, as every other time on the page reads. */
                var dayZone = await _dataService.DisplayDayZoneAsync(server.ServerId, cancellationToken: ViewerReadScope.Current);
                return await _dataService.GetMemoryGrantEfficiencyAsync(server.ServerId, dayZone, cancellationToken: ViewerReadScope.Current);
            },
            data =>
            {
                _finopsMemoryGrantFilterMgr!.UpdateData(data);
                FinOpsMemoryGrantEfficiencyNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
                MarkShown(FinOpsMemoryGrantEfficiencyDataGrid, server);
            },
            () => IsPicked(server), () => ShowFailedRead(server, FinOpsMemoryGrantEfficiencyDataGrid));
    }

    // ── Server Inventory (cross-server) ──

    /* Newest Server Inventory load wins: a read that finishes after a later one began is dropped (#5492 round 2). */
    private readonly FinOpsLoadSequence _finopsInventoryLoads = new();

    /// <summary>The "Show removed servers" choice the list on screen was read for, null when no list is shown.</summary>
    private bool? _finopsInventoryShown;

    /// <summary>The count line over the rows on screen. <paramref name="refreshing"/> is true while the newest load runs (#14010).</summary>
    private void ShowInventoryCount(bool refreshing) =>
        FinOpsServerInventoryCountIndicator.Text = FinOpsServerChoice.InventoryCountText(
            _finopsServerInventoryFilterMgr?.UnfilteredRows?.Count ?? 0, _finopsInventoryShown == true, refreshing);

    /// <summary>The page says that it is loading while it shows no list.</summary>
    private void SayInventoryLoads()
    {
        if (_finopsInventoryShown is null)
        {
            FinOpsNoServerInventoryMessage.Text = ReadPart.LoadingText;
            FinOpsNoServerInventoryMessage.Visibility = Visibility.Visible;
        }
    }

    private async Task<bool> LoadFinOpsServerInventoryAsync() { return await LoadFinOpsServerInventoryAsync(null); }

    /// <summary>#8549: the inventory read and the fleet metrics read are each booked on the load's clock by name.</summary>
    private async Task<bool> LoadFinOpsServerInventoryAsync(ViewerLoadTimer? timer)
    {
        var includeRemoved = FinOpsServerChoice.IncludeRemoved(FinOpsShowRemovedCheck.IsChecked);
        var token = _finopsInventoryLoads.Begin();
        SayInventoryLoads();
        ShowInventoryCount(refreshing: true);
        try
        {
            return await ApplyServerInventoryAsync(token, includeRemoved, timer);
        }
        finally
        {
            /* A load that a newer one replaced leaves the line to that one. */
            if (_finopsInventoryLoads.IsCurrent(token)) ShowInventoryCount(refreshing: false);
        }
    }

    private async Task<bool> ApplyServerInventoryAsync(int token, bool includeRemoved, ViewerLoadTimer? timer)
    {
        /* The list holds the whole fleet, so another picked server does not drop it. */
        var applied = await _finopsInventoryLoads.ApplyAsync(
            token,
            () => ReadServerInventoryAsync(includeRemoved, timer),
            servers =>
            {
                _finopsServerInventoryFilterMgr!.UpdateData(servers);
                FinOpsNoServerInventoryMessage.Text = FinOpsServerChoice.InventoryEmptyText((ServerSelector.ItemsSource as IEnumerable<DarlingServer>)?.ToList());
                FinOpsNoServerInventoryMessage.Visibility = servers.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
                _finopsInventoryShown = includeRemoved;
            },
            () => FinOpsServerChoice.IncludeRemoved(FinOpsShowRemovedCheck.IsChecked) == includeRemoved,
            () =>
            {
                /* The list of the other choice would contradict the box, so it goes. The same choice's list stays. */
                if (_finopsInventoryShown != includeRemoved)
                {
                    _finopsInventoryShown = null;
                    EmptyRows(_finopsServerInventoryFilterMgr);
                    FinOpsNoServerInventoryMessage.Text = FinOpsServerInventoryText.ReadFailed;
                    FinOpsNoServerInventoryMessage.Visibility = Visibility.Visible;
                }
            });

        /* A cancelled load answers nothing. With no newer load to replace it, the loading text would stay. */
        if (!applied && _finopsInventoryLoads.IsCurrent(token) && FinOpsNoServerInventoryMessage.Text == ReadPart.LoadingText)
        {
            HideNote(FinOpsNoServerInventoryMessage);
        }

        return applied;
    }

    private async Task<List<ServerPropertyRow>> ReadServerInventoryAsync(bool includeRemoved, ViewerLoadTimer? timer)
    {
        /* Five statements at once: the list, and the four the metrics read starts together. */
        using var readFanOut = ViewerReadFanOut.Of(5);
        var serversRead = ViewerServerTab.Timed(timer, "server inventory read", _dataService.GetServerInventoryAsync(includeRemoved, ViewerReadScope.Current));

        /* Overlay each server's collected metrics + health score (mirrors Lite's LoadServerInventoryAsync minus the live query).
           #4227: one fleet round trip reads every server's metrics. It needs nothing from the list, so the two reads run together. */
        var metricsRead = ViewerServerTab.Timed(timer, "server metrics read", _dataService.GetServerMetricsAsync(ViewerReadScope.Current));
        await Task.WhenAll(serversRead, metricsRead);

        var servers = await serversRead;
        var metrics = await metricsRead;
        foreach (var item in servers)
        {
            if (metrics.TryGetValue(item.ServerId, out var row))
            {
                if (row.AvgCpuPct.HasValue) item.AvgCpuPct = row.AvgCpuPct;
                if (row.StorageTotalGb.HasValue) item.StorageTotalGb = row.StorageTotalGb;
                if (row.IdleDbCount.HasValue) item.IdleDbCount = row.IdleDbCount;
                if (row.ProvisioningStatus != null) item.ProvisioningStatus = row.ProvisioningStatus;

                /* The Utilization view's own score for this server (same p95 CPU, buffer pool and free space); null (the cell says Not collected) with no CPU sample. */
                item.HealthScore = row.HealthScore;
            }
        }

        return servers;
    }

    // ── Refresh buttons + time-range combos (all route through the shell's overlap-guarded loop where they
    //    reload the active sub-tab, or call the specific loader directly for a non-active grid) ──

    private async void FinOpsRefreshDatabaseResources_Click(object sender, RoutedEventArgs e) => await RunFinOpsLoad(LoadFinOpsDatabaseResourcesAsync);
    private async void FinOpsRefreshDatabaseSizes_Click(object sender, RoutedEventArgs e) => await RunFinOpsLoad(LoadFinOpsDatabaseSizesAsync);

    private async void FinOpsRefreshPvsStats_Click(object sender, RoutedEventArgs e) => await RunFinOpsLoad(LoadFinOpsPvsStatsAsync);
    private async void FinOpsRefreshApplicationConnections_Click(object sender, RoutedEventArgs e) => await RunFinOpsLoad(LoadFinOpsApplicationConnectionsAsync);
    private async void FinOpsRefreshHighImpact_Click(object sender, RoutedEventArgs e) => await RunFinOpsLoad(LoadFinOpsHighImpactAsync);
    private async void FinOpsRefreshServerInventory_Click(object sender, RoutedEventArgs e) => await RunFinOpsLoad(LoadFinOpsServerInventoryAsync, wholeFleet: true);

    /// <summary>Ticking or clearing "Show removed servers" reloads the list, and its "3 servers" count follows the list it shows. Ignored until the tab is loaded, so the XAML's own initial state does not read.</summary>
    private async void FinOpsShowRemoved_Changed(object sender, RoutedEventArgs e)
    {
        if (!IsLoaded) return;
        await RunFinOpsLoad(LoadFinOpsServerInventoryAsync, wholeFleet: true);
    }
    private async void FinOpsOptimizationRefresh_Click(object sender, RoutedEventArgs e) => await RunFinOpsLoad(LoadFinOpsOptimizationAsync);

    private async void FinOpsResourceUsageTimeRange_Changed(object? sender, TimeRangeChangedEventArgs e)
    {
        if (!IsLoaded) return;
        await RunFinOpsLoad(LoadFinOpsDatabaseResourcesAsync);
    }

    private async void FinOpsWaitStatsTimeRange_Changed(object? sender, TimeRangeChangedEventArgs e)
    {
        if (!IsLoaded) return;
        await RunFinOpsLoad(LoadFinOpsWaitCategorySummaryAsync);
    }

    private async void FinOpsExpensiveQueriesTimeRange_Changed(object? sender, TimeRangeChangedEventArgs e)
    {
        if (!IsLoaded) return;
        await RunFinOpsLoad(LoadFinOpsExpensiveQueriesAsync);
    }

    private async void FinOpsHighImpactTimeRange_Changed(object? sender, TimeRangeChangedEventArgs e)
    {
        if (!IsLoaded) return;
        await RunFinOpsLoad(LoadFinOpsHighImpactAsync);
    }

    /// <summary>
    /// "View Plan" for the High Impact and Expensive Queries grids: opens the stored <c>query_stats.query_plan_xml</c>
    /// the row carries by raising <see cref="PlanRequested"/>, which the shell routes to the standalone Plan Viewer
    /// (this tab has no per-server plan host). No live SQL.
    /// </summary>
    private void FinOpsViewPlan_Click(object sender, RoutedEventArgs e)
    {
        switch (FinOpsRowFromMenu(sender))
        {
            case HighImpactQueryRow hi when hi.HasQueryPlan:
                PlanRequested?.Invoke(hi.QueryPlanXml!, $"Plan - {hi.QueryHash}", hi.FullQueryText);
                break;
            case ExpensiveQueryRow ex when ex.HasQueryPlan:
                PlanRequested?.Invoke(ex.QueryPlanXml!, "Plan - Expensive Query", ex.FullQueryText);
                break;
            case HighImpactQueryRow:
            case ExpensiveQueryRow:
                InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                "No execution plan stored for this query. The plan may not have been collected yet, " +
                    "or it aged out of the store's retention window.");
                break;
        }
    }

    /// <summary>
    /// "Get Actual Plan" for the High Impact grid: re-executes the row's query on the target (service command
    /// <c>execute_actual_plan</c>) and routes the actual plan to the Plan Viewer. Only High Impact rows carry a
    /// query_hash (the Expensive Queries grid groups by text), so the item stays disabled elsewhere (<c>CanGetActualPlan</c>).
    /// Consent, the data-modification flag and the read-only guard live in <see cref="ViewerActualPlanFlow"/>.
    /// </summary>
    private async void FinOpsGetActualPlan_Click(object sender, RoutedEventArgs e)
    {
        if (FinOpsRowFromMenu(sender) is not HighImpactQueryRow { Server: { } server } hi || string.IsNullOrEmpty(hi.QueryHash))
        {
            return;
        }

        /* #5639: an empty or all-zero hash names no particular query. The row holds a SAMPLE text, so the flow
           reads the text the service will run (the latest stored text for the hash and database) and the
           prompt, the modification check and the request's digest all use that text. */
        if (!ViewerActualPlanFlow.TryCheckQueryStatsHash(Window.GetWindow(this)!, hi.QueryHash))
        {
            return;
        }

        var label = $"Actual Plan - {hi.QueryHash}";

        var capture = await ViewerActualPlanFlow.RequestActualPlanAsync(
            Window.GetWindow(this)!, _dataService, server.ServerId, server.DisplayName, hi.DatabaseName,
            queryText: null, fetchPlanXml: null, argsJson: "",
            onStarted: () => System.Windows.Input.Mouse.OverrideCursor = System.Windows.Input.Cursors.Wait,
            onFinished: () => System.Windows.Input.Mouse.OverrideCursor = null,
            System.Threading.CancellationToken.None,
            queryStatsHash: hi.QueryHash,
            databaseCount: hi.DatabaseCount);

        if (capture != null)
        {
            /* The plan host gets the statement that ran, not the row's sample text. */
            PlanRequested?.Invoke(capture.PlanXml, label, capture.QueryText);
        }
    }

    /// <summary>Runs a FinOps loader with the same status-bar error surfacing the shell's <see cref="LoadInnerTabAsync"/> uses. The loader marks its own panels.</summary>
    /// <param name="loader">The load.</param>
    /// <param name="wholeFleet">The load reads every server, so a switch of the server does not cancel it.</param>
    private async Task RunFinOpsLoad(Func<Task<bool>> loader, bool wholeFleet = false)
    {
        if (ServerSelector.SelectedItem is not DarlingServer server)
        {
            return;
        }

        await (wholeFleet ? _fleetLoads : _serverLoads).RunAsync(left => RunFinOpsLoad(loader, server, left));
    }

    private async Task RunFinOpsLoad(Func<Task<bool>> loader, DarlingServer server, CancellationToken left)
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            var applied = await loader();
            ReportRefreshed(server, applied && !left.IsCancellationRequested);
        }
        catch (Exception) when (left.IsCancellationRequested || !IsPicked(server))
        {
            /* The new server's load owns the panels. */
        }
        catch (Exception ex)
        {
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{server.DisplayName}: FinOps", null, clock.ElapsedMilliseconds, ex));
        }
    }
}
