/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>What a failed read does to the figures already on a FinOps panel (#13501). Twin of the Darling viewer's file.</summary>
public partial class FinOpsTab
{
    private Dictionary<FrameworkElement, ReadPart>? _readPartsField;
    private Dictionary<FrameworkElement, ReadPart> ReadParts => _readPartsField ??= BuildReadParts();

    /// <summary>Records that <paramref name="panel"/> holds a read of <paramref name="serverId"/>. Called right after the paint.</summary>
    internal void MarkShown(FrameworkElement panel, int serverId, int generation) => ReadParts[panel].Bound(serverId, generation);

    /// <summary>
    /// The load <paramref name="generation"/> of <paramref name="surface"/> failed. Panels of another server are emptied, the same
    /// server's stay with a note. A superseded load touches nothing: the newer one paints.
    /// </summary>
    private void ShowFailedRead(string surface, int generation, int serverId, params FrameworkElement[] panels)
    {
        if (_loads.Superseded(surface, generation)) return;
        foreach (var panel in panels)
        {
            ReadParts[panel].Failed(serverId, generation - 1);
        }
    }

    /// <summary>
    /// A read of panels that follow the server tab's database filter begins (#13934). A panel that holds no rows, or rows of another filter,
    /// says that it is loading. Returns the filter, for the read.
    /// </summary>
    private IReadOnlyList<string>? BeginFilteredRead(int serverId, params FrameworkElement[] panels)
    {
        var filter = SelectedDatabaseFilter();
        var key = DatabaseFilterSelection.Key(filter);
        foreach (var panel in panels)
        {
            ReadParts[panel].Reading(key, (serverId, key));
        }

        return filter;
    }

    /// <summary><see cref="BeginFilteredRead"/> for the locking grid and its note, which also follow the database picked over them.</summary>
    private IReadOnlyList<string>? BeginLockingRead(int serverId, string? db)
    {
        var filter = SelectedDatabaseFilter();
        var pick = (db ?? "", DatabaseFilterSelection.Key(filter));
        ReadParts[IndexLockingDataGrid].Reading(pick, (serverId, pick));
        ReadParts[OptimizedLockingNoteText].Reading(pick, (serverId, pick));
        return filter;
    }

    /// <summary>The panels that no filter changes say that they are loading until the first answer for <paramref name="serverId"/> (#13934).</summary>
    private void SayFirstLoad(int serverId)
    {
        foreach (var panel in new[] { DatabaseResourcesDataGrid, ApplicationConnectionsDataGrid, IdleDatabasesDataGrid, TempdbPressureDataGrid,
            WaitCategorySummaryDataGrid, ExpensiveQueriesDataGrid, MemoryGrantEfficiencyDataGrid, HighImpactDataGrid })
        {
            ReadParts[panel].Loading(serverId);
        }
    }

    private string? _loadedFilter;

    /// <summary>True when the picked server's database filter is another one than the last whole load read with.</summary>
    private bool FilterChangedSinceLoad => _loadedFilter is not null && _loadedFilter != DatabaseFilterSelection.Key(SelectedDatabaseFilter());

    private static void EmptyRows<T>(DataGridFilterManager<T>? manager) where T : class => manager!.UpdateData(new List<T>());

    private static void HideNote(TextBlock note)
    {
        note.Text = "";
        note.Visibility = Visibility.Collapsed;
    }

    private void EmptySizeChart()
    {
        DbSizeChart.ItemsSource = null;
        DbSizeChartGroup.Visibility = Visibility.Collapsed;
        HideNote(DbSizeChartCaption);
    }

    private Dictionary<FrameworkElement, ReadPart> BuildReadParts() => new()
    {
        [SummaryContent] = new(NoUtilizationMessage, null, () =>
        {
            UpdateUtilizationSummary(null);
            SummaryContent.Visibility = Visibility.Collapsed;
            TopTotalGrid.ItemsSource = null;
            TopAvgGrid.ItemsSource = null;
            EmptySizeChart();
            ProvisioningTrendGrid.ItemsSource = null;
        }),
        [DbSizeChart] = new(null, null, EmptySizeChart),
        [DatabaseResourcesDataGrid] = new(NoDatabaseResourcesMessage, DbResourcesCountIndicator, () => EmptyRows(_dbResourcesFilterMgr)),
        [StorageGrowthDataGrid] = new(NoStorageGrowthMessage, StorageCount(StorageDrillLevel.Parent), () => EmptyRows(_storageGrowthFilterMgr)),
        [ObjectGrowthDetailGrid] = new(ObjectGrowthNoDataMessage, StorageCount(StorageDrillLevel.Objects), () =>
        {
            ObjectGrowthDetailGrid.ItemsSource = null;
            EmptyObjectHeatmap();
        }),
        [ObjectIndexDetailGrid] = new(ObjectIndexNoDataMessage, StorageCount(StorageDrillLevel.Indexes), () => ObjectIndexDetailGrid.ItemsSource = null),
        [LockingDbSelector] = new(null, null, () => BindLockingDbSelector([])),
        [IndexLockingDataGrid] = new(NoIndexLockingMessage, IndexLockingCountIndicator, () =>
        {
            EmptyRows(_indexLockingFilterMgr);
            IndexLockingDataGrid.HorizontalScrollBarVisibility = ScrollBarVisibility.Hidden;
        }),
        [OptimizedLockingNoteText] = new(null, null, () =>
        {
            HideNote(OptimizedLockingNoteText);
            HideNote(LockingSeparatelyMonitoredNoteText);
        }),
        [DatabaseSizesDataGrid] = new(NoDbSizesMessage, DbSizeCountIndicator, () => EmptyRows(_dbSizesFilterMgr)),
        [PvsStatsDataGrid] = new(NoPvsStatsMessage, PvsCountIndicator, () =>
        {
            HideNote(PvsSecondaryNoteText);
            EmptyRows(_pvsStatsFilterMgr);
            PvsStatsDataGrid.Visibility = Visibility.Collapsed;
        }),
        [PvsTrendChart] = new(null, null, () => PvsTrendCard.Visibility = Visibility.Collapsed),
        [IndexAnalysisDatabaseInput] = new(null, null, () =>
        {
            var typed = IndexAnalysisDatabaseInput.Text;
            IndexAnalysisDatabaseInput.ItemsSource = null;
            IndexAnalysisDatabaseInput.Text = typed;
            IndexAnalysisDatabaseInput.ToolTip = null;
            IndexAnalysisDatabaseInput.ClearValue(ItemsControl.ItemContainerStyleProperty);
        }),
        /* The count is null: RunIndexAnalysis_Click writes the failure in its status text itself. */
        [IndexAnalysisDetailGrid] = new(IndexAnalysisNoDataMessage, null, () =>
        {
            EmptyRows(_indexSummaryFilterMgr);
            EmptyRows(_indexDetailFilterMgr);
            IndexAnalysisGridsHoldRows(false);
        }),
        /* The count is null: LoadRecommendationsAsync writes the failure there itself. */
        [RecommendationsDataGrid] = new(RecommendationsNoDataMessage, null, () =>
        {
            HideNote(RecommendationsSecondaryNoteText);
            EmptyRows(_recommendationsFilterMgr);
        }),
        [IdleDatabasesDataGrid] = new(IdleDatabasesNoDataMessage, IdleDatabasesCountIndicator, () => EmptyRows(_idleDbsFilterMgr)),
        [TempdbPressureDataGrid] = new(TempdbPressureNoDataMessage, null, () => EmptyRows(_tempdbFilterMgr)),
        [WaitCategorySummaryDataGrid] = new(WaitCategorySummaryNoDataMessage, null, () => EmptyRows(_waitCategoryFilterMgr)),
        [ExpensiveQueriesDataGrid] = new(ExpensiveQueriesNoDataMessage, ExpensiveQueriesCountIndicator, () => EmptyRows(_expensiveQueriesFilterMgr)),
        [MemoryGrantEfficiencyDataGrid] = new(MemoryGrantEfficiencyNoDataMessage, null, () => EmptyRows(_memoryGrantFilterMgr)),
        [HighImpactDataGrid] = new(HighImpactNoDataMessage, HighImpactCountIndicator, () => EmptyRows(_highImpactFilterMgr)),
        [ApplicationConnectionsDataGrid] = new(NoAppConnectionsMessage, AppConnectionsCountIndicator, () => EmptyRows(_appConnectionsFilterMgr)),
    };
}
