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
    /// <summary>One panel that is bound from a read of its own, and how it is emptied. A null message or count means it has none.</summary>
    private sealed class ReadPart(int subTab, TextBlock? message, TextBlock? count, Action empty)
    {
        private string? _ownMessage;
        private int _boundAt;

        internal int SubTab { get; } = subTab;

        internal ShownServer Shown { get; } = new();

        internal void Bound(int serverId, int at)
        {
            Shown.Read(serverId);
            _boundAt = at;
            if (_ownMessage is not null && message!.Text == ShownServer.EmptiedText)
            {
                message.Text = _ownMessage;
            }

            _ownMessage = null;
        }

        internal void Failed(int serverId, int boundBefore)
        {
            if (!Shown.MustEmpty(serverId))
            {
                /* A panel this load did bind is current: another panel's read is the one that failed. */
                if (count is not null && _boundAt <= boundBefore)
                {
                    count.Text = ShownServer.WithKeptNote(count.Text);
                }

                return;
            }

            empty();
            if (count is not null)
            {
                count.Text = "";
            }

            if (message is not null)
            {
                _ownMessage ??= message.Text;
                message.Text = ShownServer.EmptiedText;
                message.Visibility = Visibility.Visible;
            }
        }
    }

    private Dictionary<FrameworkElement, ReadPart>? _readPartsField;
    private Dictionary<FrameworkElement, ReadPart> ReadParts => _readPartsField ??= BuildReadParts();
    private int _bindCount;

    /// <summary>Records that <paramref name="panel"/> holds a read of <paramref name="server"/>. Called after the bind.</summary>
    internal void MarkShown(FrameworkElement panel, DarlingServer server) => ReadParts[panel].Bound(server.ServerId, ++_bindCount);

    /// <summary>
    /// A load that began after <paramref name="boundBefore"/> binds failed. Panels of another server are emptied, the picked server's own
    /// stay with a note. No <paramref name="panels"/> means every panel of the active sub-tab.
    /// </summary>
    private void ShowFailedRead(int boundBefore, params FrameworkElement[] panels)
    {
        var parts = panels.Length > 0
            ? panels.Select(p => ReadParts[p])
            : ReadParts.Values.Where(p => p.SubTab == FinOpsSubTabControl.SelectedIndex);
        foreach (var part in parts)
        {
            part.Failed(_server.ServerId, boundBefore);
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
            EmptyUtilizationGrids();
        }),
        [FinOpsDatabaseResourcesDataGrid] = new(FinOpsDatabaseResourcesSubTabIndex, FinOpsNoDatabaseResourcesMessage, FinOpsDbResourcesCountIndicator,
            () => EmptyRows(_finopsDbResourcesFilterMgr)),
        [FinOpsStorageGrowthDataGrid] = new(FinOpsStorageGrowthSubTabIndex, FinOpsNoStorageGrowthMessage, FinOpsStorageGrowthCountIndicator,
            () => EmptyRows(_finopsStorageGrowthFilterMgr)),
        [FinOpsObjectGrowthDetailGrid] = new(FinOpsStorageGrowthSubTabIndex, FinOpsObjectGrowthNoDataMessage, FinOpsStorageGrowthCountIndicator, () =>
        {
            if (FinOpsObjectGrowthDetailGrid.ItemsSource is not null)
            {
                BindFinOpsObjectGrowth(_finopsObjDrillDb ?? "", [], []);
            }
        }),
        [FinOpsObjectIndexDetailGrid] = new(FinOpsStorageGrowthSubTabIndex, FinOpsObjectIndexNoDataMessage, FinOpsStorageGrowthCountIndicator,
            () => FinOpsObjectIndexDetailGrid.ItemsSource = null),
        [FinOpsIndexLockingDataGrid] = new(FinOpsLockingSubTabIndex, FinOpsNoIndexLockingMessage, FinOpsIndexLockingCountIndicator, () =>
        {
            EmptyRows(_finopsIndexLockingFilterMgr);
            FinOpsIndexLockingDataGrid.HorizontalScrollBarVisibility = ScrollBarVisibility.Hidden;
        }),
        [FinOpsLockingDbSelector] = new(FinOpsLockingSubTabIndex, null, null, () => BindFinOpsLockingDbSelector([])),
        [FinOpsOptimizedLockingNote] = new(FinOpsLockingSubTabIndex, null, null, () =>
        {
            HideNote(FinOpsOptimizedLockingNote);
            HideNote(FinOpsSeparatelyMonitoredNote);
        }),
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
            EmptyRows(_finopsRecommendationsFilterMgr);
        }),
    };
}
