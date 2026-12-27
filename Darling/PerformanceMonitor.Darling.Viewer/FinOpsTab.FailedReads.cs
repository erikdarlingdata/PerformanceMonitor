/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>What a failed read does to the figures already on a FinOps sub-tab (#13501).</summary>
public partial class FinOpsTab
{
    private Dictionary<FrameworkElement, ReadPart>? _readPartsField;
    private Dictionary<FrameworkElement, ReadPart> ReadParts => _readPartsField ??= BuildReadParts();
    private int _bindCount;

    /// <summary>Records that <paramref name="panel"/> holds a read of <paramref name="server"/>. Called after the bind.</summary>
    internal void MarkShown(FrameworkElement panel, DarlingServer server) => ReadParts[panel].Bound(server.ServerId, ++_bindCount);

    /// <summary>True while the picker shows the server a load began with. By id: a rebuilt list holds new objects.</summary>
    private bool IsPicked(DarlingServer server) => (ServerSelector.SelectedItem as DarlingServer)?.ServerId == server.ServerId;

    /// <summary>
    /// A load of <paramref name="panels"/> for <paramref name="server"/> failed. Another server's figures on them are emptied,
    /// the same server's stay with a note. The load names its own panels (#13605), so a switch to another sub-tab does not move the note.
    /// </summary>
    private void ShowFailedRead(DarlingServer server, params FrameworkElement[] panels)
    {
        foreach (var panel in panels)
        {
            ReadParts[panel].Failed(server.ServerId, _bindCount);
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
        [FinOpsSummaryContent] = new(FinOpsUtilizationSubTabIndex, FinOpsNoUtilizationMessage, null, () =>
        {
            UpdateUtilizationSummary(null);
            FinOpsSummaryContent.Visibility = Visibility.Collapsed;
        }),
        [FinOpsTopTotalGrid] = new(FinOpsUtilizationSubTabIndex, null, null, EmptyTopConsumers),
        [FinOpsDbSizeChart] = new(FinOpsUtilizationSubTabIndex, null, null, EmptyDatabaseSizeChart),
        [FinOpsProvisioningTrendGrid] = new(FinOpsUtilizationSubTabIndex, null, null, () => FinOpsProvisioningTrendGrid.ItemsSource = null),
        [FinOpsDatabaseResourcesDataGrid] = new(FinOpsDatabaseResourcesSubTabIndex, FinOpsNoDatabaseResourcesMessage, FinOpsDbResourcesCountIndicator, () =>
        {
            FinOpsDbResourcesNote.Text = "";
            FinOpsDbResourcesNote.ToolTip = null;
            EmptyRows(_finopsDbResourcesFilterMgr);
        }),
        [FinOpsStorageGrowthDataGrid] = new(FinOpsStorageGrowthSubTabIndex, FinOpsNoStorageGrowthMessage, FinOpsStorageGrowthCountIndicator,
            () =>
            {
                EmptyRows(_finopsStorageGrowthFilterMgr);
                _finopsStorageCounts[(int)FinOpsStorageDrillLevel.Parent] = "";
            }, () => _finopsStorageLevel == FinOpsStorageDrillLevel.Parent),
        [FinOpsObjectGrowthDetailGrid] = new(FinOpsStorageGrowthSubTabIndex, FinOpsObjectGrowthNoDataMessage, FinOpsStorageGrowthCountIndicator, () =>
        {
            if (FinOpsObjectGrowthDetailGrid.ItemsSource is not null)
            {
                BindFinOpsObjectGrowth(_finopsObjDrillDb ?? "", [], []);
            }

            _finopsStorageCounts[(int)FinOpsStorageDrillLevel.Objects] = "";
        }, () => _finopsStorageLevel == FinOpsStorageDrillLevel.Objects),
        [FinOpsObjectIndexDetailGrid] = new(FinOpsStorageGrowthSubTabIndex, FinOpsObjectIndexNoDataMessage, FinOpsStorageGrowthCountIndicator,
            () =>
            {
                FinOpsObjectIndexDetailGrid.ItemsSource = null;
                _finopsStorageCounts[(int)FinOpsStorageDrillLevel.Indexes] = "";
            }, () => _finopsStorageLevel == FinOpsStorageDrillLevel.Indexes),
        [FinOpsIndexLockingDataGrid] = new(FinOpsLockingSubTabIndex, FinOpsNoIndexLockingMessage, FinOpsIndexLockingCountIndicator, () =>
        {
            EmptyRows(_finopsIndexLockingFilterMgr);
            FinOpsIndexLockingDataGrid.HorizontalScrollBarVisibility = ScrollBarVisibility.Hidden;
        }),
        [FinOpsLockingDbSelector] = new(FinOpsLockingSubTabIndex, null, null, () => BindFinOpsLockingDbSelector([])),
        [FinOpsOptimizedLockingNote] = new(FinOpsLockingSubTabIndex, null, null, () => HideNote(FinOpsOptimizedLockingNote)),
        [FinOpsSeparatelyMonitoredNote] = new(FinOpsLockingSubTabIndex, null, null, () => HideNote(FinOpsSeparatelyMonitoredNote)),
        [FinOpsDatabaseSizesDataGrid] = new(FinOpsDatabaseSizesSubTabIndex, FinOpsNoDbSizesMessage, FinOpsDbSizeCountIndicator,
            () => EmptyRows(_finopsDbSizesFilterMgr)),
        [FinOpsTableSizesDataGrid] = new(FinOpsDatabaseSizesSubTabIndex, FinOpsNoTableSizesMessage, FinOpsTableSizesNote,
            () => FinOpsTableSizesDataGrid.ItemsSource = null),
        [FinOpsPvsStatsDataGrid] = new(FinOpsPvsStatsSubTabIndex, FinOpsNoPvsStatsMessage, FinOpsPvsCountIndicator, () =>
        {
            HideNote(FinOpsPvsSecondaryNote);
            EmptyRows(_finopsPvsStatsFilterMgr);
        }),
        [FinOpsPvsTrendChart] = new(FinOpsPvsStatsSubTabIndex, null, null, () => RenderPvsTrendChart([])),
        [FinOpsIdleDatabasesDataGrid] = new(FinOpsOptimizationSubTabIndex, FinOpsIdleDatabasesNoDataMessage, FinOpsIdleDatabasesCountIndicator,
            () => EmptyRows(_finopsIdleDbsFilterMgr)),
        [FinOpsTempdbPressureDataGrid] = new(FinOpsOptimizationSubTabIndex, FinOpsTempdbPressureNoDataMessage, null,
            () => EmptyRows(_finopsTempdbFilterMgr)),
        [FinOpsWaitCategorySummaryDataGrid] = new(FinOpsOptimizationSubTabIndex, FinOpsWaitCategorySummaryNoDataMessage, null,
            () => EmptyRows(_finopsWaitCategoryFilterMgr)),
        [FinOpsExpensiveQueriesDataGrid] = new(FinOpsOptimizationSubTabIndex, FinOpsExpensiveQueriesNoDataMessage, FinOpsExpensiveQueriesCountIndicator,
            () => EmptyRows(_finopsExpensiveQueriesFilterMgr)),
        [FinOpsMemoryGrantEfficiencyDataGrid] = new(FinOpsOptimizationSubTabIndex, FinOpsMemoryGrantEfficiencyNoDataMessage, null,
            () => EmptyRows(_finopsMemoryGrantFilterMgr)),
        [FinOpsHighImpactDataGrid] = new(FinOpsHighImpactSubTabIndex, FinOpsHighImpactNoDataMessage, FinOpsHighImpactCountIndicator,
            () => EmptyRows(_finopsHighImpactFilterMgr)),
        [FinOpsApplicationConnectionsDataGrid] = new(FinOpsApplicationConnectionsSubTabIndex, FinOpsNoAppConnectionsMessage, FinOpsAppConnectionsCountIndicator,
            () => EmptyRows(_finopsAppConnectionsFilterMgr)),
        [FinOpsIndexAnalysisDetailGrid] = new(FinOpsIndexAnalysisSubTabIndex, FinOpsIndexAnalysisNoDataMessage, FinOpsIndexAnalysisCountIndicator, EmptyIndexAnalysis),
        /* The count is null: LoadFinOpsRecommendationsAsync writes the failure there itself. */
        [FinOpsRecommendationsDataGrid] = new(FinOpsRecommendationsSubTabIndex, FinOpsRecommendationsNoDataMessage, null, () =>
        {
            HideNote(FinOpsRecommendationsSecondaryNote);
            FinOpsRecommendationsNoCostNote.Visibility = Visibility.Collapsed;
            EmptyRows(_finopsRecommendationsFilterMgr);
        }),
    };
}
