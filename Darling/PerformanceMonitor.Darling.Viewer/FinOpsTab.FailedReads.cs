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

    /// <summary>
    /// A read of panels that follow the server tab's database filter begins (#13934). A panel that holds no rows, or rows of another filter,
    /// says that it is loading. <paramref name="db"/> is a database picked over the panel. Returns the filter, for the read.
    /// </summary>
    private IReadOnlyList<string>? BeginFilteredRead(DarlingServer server, string? db, params FrameworkElement[] panels)
    {
        var filter = SelectedDatabaseFilter;
        var pick = (db ?? "", DatabaseFilterSelection.Key(filter));
        foreach (var panel in panels)
        {
            ReadParts[panel].Reading(pick, (server.ServerId, pick));
        }

        return filter;
    }

    /// <summary>A sub-tab without an answer for <paramref name="server"/> and its database filter says that it is loading (#13934, #13974).
    /// It starts no read, and rows that the coming read would keep stay.</summary>
    private void SayFirstLoad(DarlingServer server, int subTab)
    {
        switch (subTab)
        {
            case FinOpsUtilizationSubTabIndex:
                BeginUtilizationRead(server);
                break;
            case FinOpsStorageGrowthSubTabIndex:
                /* An open drill keeps its own rows or loading text. */
                if (_finopsStorageLevel == FinOpsStorageDrillLevel.Parent)
                {
                    BeginFilteredRead(server, db: null, FinOpsStorageGrowthDataGrid);
                }

                break;
            case FinOpsLockingSubTabIndex:
                ResetFinOpsLockingPage();
                BeginFilteredRead(server, db: null, FinOpsIndexLockingDataGrid);
                break;
            case FinOpsDatabaseSizesSubTabIndex:
                BeginFilteredRead(server, db: null, FinOpsDatabaseSizesDataGrid, FinOpsTableSizesDataGrid);
                break;
            case FinOpsPvsStatsSubTabIndex:
                BeginFilteredRead(server, db: null, FinOpsPvsStatsDataGrid, FinOpsPvsTrendChart);
                break;
            case FinOpsServerInventorySubTabIndex:
                SayInventoryLoads();
                break;
            case FinOpsRecommendationsSubTabIndex:
                FinOpsRecommendationsCountIndicator.Text = FinOpsRecommendationsCountText.Loading;
                break;
            default:
                foreach (var part in ReadParts.Values.Where(p => p.SubTab == subTab))
                {
                    part.Loading(server.ServerId);
                }

                break;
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
        [FinOpsTopTotalGrid] = new(FinOpsUtilizationSubTabIndex, FinOpsTopTotalMessage, null, () => FinOpsTopTotalGrid.ItemsSource = null),
        [FinOpsTopAvgGrid] = new(FinOpsUtilizationSubTabIndex, FinOpsTopAvgMessage, null, () => FinOpsTopAvgGrid.ItemsSource = null),
        [FinOpsDbSizeChart] = new(FinOpsUtilizationSubTabIndex, null, null, EmptyDatabaseSizeChart),
        [FinOpsProvisioningTrendGrid] = new(FinOpsUtilizationSubTabIndex, FinOpsProvisioningTrendMessage, null, () => FinOpsProvisioningTrendGrid.ItemsSource = null),
        [FinOpsDatabaseResourcesDataGrid] = new(FinOpsDatabaseResourcesSubTabIndex, FinOpsNoDatabaseResourcesMessage, FinOpsDbResourcesCountIndicator, () =>
        {
            FinOpsDbResourcesNote.Text = "";
            FinOpsDbResourcesNote.ToolTip = null;
            EmptyRows(_finopsDbResourcesFilterMgr);
        }),
        [FinOpsStorageGrowthDataGrid] = new(FinOpsStorageGrowthSubTabIndex, FinOpsNoStorageGrowthMessage, FinOpsStorageCount(FinOpsStorageDrillLevel.Parent),
            () => EmptyRows(_finopsStorageGrowthFilterMgr)),
        [FinOpsObjectGrowthDetailGrid] = new(FinOpsStorageGrowthSubTabIndex, FinOpsObjectGrowthNoDataMessage, FinOpsStorageCount(FinOpsStorageDrillLevel.Objects),
            EmptyFinOpsObjectGrowth),
        [FinOpsObjectIndexDetailGrid] = new(FinOpsStorageGrowthSubTabIndex, FinOpsObjectIndexNoDataMessage, FinOpsStorageCount(FinOpsStorageDrillLevel.Indexes),
            () => FinOpsObjectIndexDetailGrid.ItemsSource = null),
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
        [FinOpsFixedDrivesDataGrid] = new(FinOpsDatabaseSizesSubTabIndex, null, null, () => BindFinOpsFixedDrives([])),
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
