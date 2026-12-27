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

    /// <summary>A server switch empties these grids before their reload, so a failed reload has no rows of its own server to keep.</summary>
    private void ForgetClearedGrids()
    {
        foreach (var grid in _filterManagers.Keys)
        {
            if (grid != IndexAnalysisDetailGrid && ReadParts.TryGetValue(grid, out var part))
            {
                part.Forget();
            }
        }
    }

    private static void EmptyRows<T>(DataGridFilterManager<T>? manager) where T : class => manager!.UpdateData(new List<T>());

    private static void HideNote(TextBlock note)
    {
        note.Text = "";
        note.Visibility = Visibility.Collapsed;
    }

    private Dictionary<FrameworkElement, ReadPart> BuildReadParts() => new()
    {
        [SummaryContent] = new(NoUtilizationMessage, null, () =>
        {
            UpdateUtilizationSummary(null);
            SummaryContent.Visibility = Visibility.Collapsed;
            TopTotalGrid.ItemsSource = null;
            TopAvgGrid.ItemsSource = null;
            DbSizeChart.ItemsSource = null;
            DbSizeChartGroup.Visibility = Visibility.Collapsed;
            HideNote(DbSizeChartCaption);
            ProvisioningTrendGrid.ItemsSource = null;
        }),
        [DatabaseResourcesDataGrid] = new(NoDatabaseResourcesMessage, DbResourcesCountIndicator, () => EmptyRows(_dbResourcesFilterMgr)),
        [StorageGrowthDataGrid] = new(NoStorageGrowthMessage, StorageGrowthCountIndicator, () =>
        {
            EmptyRows(_storageGrowthFilterMgr);
            _storageCounts[(int)StorageDrillLevel.Parent] = "";
        }, () => _storageLevel == StorageDrillLevel.Parent),
        [ObjectGrowthDetailGrid] = new(ObjectGrowthNoDataMessage, StorageGrowthCountIndicator, () =>
        {
            ObjectGrowthDetailGrid.ItemsSource = null;
            if (_objHeatmapHandle is not null)
            {
                RenderObjectHeatmap(_objDrillDb, [], []);
            }

            _storageCounts[(int)StorageDrillLevel.Objects] = "";
        }, () => _storageLevel == StorageDrillLevel.Objects),
        [ObjectIndexDetailGrid] = new(ObjectIndexNoDataMessage, StorageGrowthCountIndicator, () =>
        {
            ObjectIndexDetailGrid.ItemsSource = null;
            _storageCounts[(int)StorageDrillLevel.Indexes] = "";
        }, () => _storageLevel == StorageDrillLevel.Indexes),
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
