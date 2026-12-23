/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// FinOps Index Analysis sub-tab: runs the shared <c>IndexCleanupAnalyzer</c> over the latest collected
/// <c>v_index_object_stats</c> snapshot (no live proc) and shows the rollup grid, the recommendations grid and the
/// analyzer's warning and notes banners. REVIEW rows carry no destructive script.
/// </summary>
public partial class FinOpsTab
{
    /// <summary>
    /// Runs the analysis over the latest snapshot and repaints the grids and banners. With no index statistics collected,
    /// shows the empty hint instead. The grids and their titles show only while a read has rows, so the one message over
    /// them (Grid.RowSpan 4) is the whole empty state (#8621). The grids are wider than the page, so the horizontal scroll
    /// bar follows the same rule.
    /// </summary>
    private void IndexAnalysisGridsHoldRows(bool hasRows)
    {
        var scroll = hasRows ? ScrollBarVisibility.Auto : ScrollBarVisibility.Hidden;
        var visibility = hasRows ? Visibility.Visible : Visibility.Collapsed;
        FinOpsIndexAnalysisRollupGrid.HorizontalScrollBarVisibility = scroll;
        FinOpsIndexAnalysisDetailGrid.HorizontalScrollBarVisibility = scroll;
        FinOpsIndexAnalysisRollupGrid.Visibility = visibility;
        FinOpsIndexAnalysisDetailGrid.Visibility = visibility;
        FinOpsIndexAnalysisRollupTitle.Visibility = visibility;
        FinOpsIndexAnalysisDetailTitle.Visibility = visibility;
    }

    private async Task LoadFinOpsIndexAnalysisAsync() => await LoadFinOpsIndexAnalysisAsync(null);

    /// <summary>#8549: the read is booked on the load's clock by name, and the projection of its rows and the grid and banner binds as a client step.</summary>
    private async Task LoadFinOpsIndexAnalysisAsync(ViewerLoadTimer? timer)
    {
        var read = await ViewerServerTab.Timed(timer, "index analysis read", _dataService.GetIndexAnalysisWithSnapshotTimesAsync(_server.ServerId));
        ViewerServerTab.ClientStep(timer, "index analysis bind", () => BindIndexAnalysis(read));
    }

    private void BindIndexAnalysis(PerformanceMonitor.Darling.Storage.FinOps.IndexAnalysisWithSnapshotTimes read)
    {
        var result = read.Result;

        var nothingCollected = result.DatabaseRollups.Count == 0;

        /* #12805: these grids have no time window, so the shared default empty text never shows over them. */
        PerformanceMonitor.Ui.EmptyState.SetText(FinOpsIndexAnalysisRollupGrid, "");
        PerformanceMonitor.Ui.EmptyState.SetText(FinOpsIndexAnalysisDetailGrid, nothingCollected ? "" : "No cleanup recommendations, indexes look clean.");

        if (nothingCollected)
        {
            _finopsIndexAnalysisRollupFilterMgr!.UpdateData(new List<IndexCleanupRollupRow>());
            _finopsIndexAnalysisFilterMgr!.UpdateData(new List<IndexCleanupRecommendationRow>());
            IndexAnalysisGridsHoldRows(false);
            FinOpsIndexAnalysisBannerPanel.Children.Clear();
            FinOpsIndexAnalysisBannerScroller.Visibility = Visibility.Collapsed;
            FinOpsIndexAnalysisNoDataMessage.Visibility = Visibility.Visible;
            FinOpsIndexAnalysisCountIndicator.Text = "";
            return;
        }

        var recs = ViewerDataService.ProjectRecommendations(result, read.SnapshotTimes, read.LeftOverDatabaseIds);
        var rollups = ViewerDataService.ProjectRollups(result, read.SnapshotTimes, read.LeftOverDatabaseIds);

        _finopsIndexAnalysisRollupFilterMgr!.UpdateData(rollups);
        _finopsIndexAnalysisFilterMgr!.UpdateData(recs);
        IndexAnalysisGridsHoldRows(rollups.Count > 0 || recs.Count > 0);

        BuildIndexAnalysisBanners(result);

        FinOpsIndexAnalysisNoDataMessage.Visibility = Visibility.Collapsed;
        FinOpsIndexAnalysisCountIndicator.Text = recs.Count > 0
            ? PerformanceMonitor.Common.CountText.Plural(recs.Count, "recommendation")
            : "no cleanup recommendations: indexes look clean";
    }

    /// <summary>Rebuilds the banner strip: the &lt;14-day uptime caveat, the dedupe-only notice, and every analyzer Note (its stated limitations).</summary>
    private void BuildIndexAnalysisBanners(IndexCleanupAnalysisResult result)
    {
        FinOpsIndexAnalysisBannerPanel.Children.Clear();

        /* #6653: dedupe-only mode flags no unused index, so the uptime caveat about them is left out beside its notice. */
        if (result.ShowUptimeCaveat)
        {
            AddIndexAnalysisBanner(
                "Server uptime is under 14 days: index usage data may be incomplete, so some \"Unused Index\" findings could be premature.",
                "#F39C12", "#33290F");
        }

        if (result.DedupeOnlyApplied)
        {
            AddIndexAnalysisBanner(
                "Dedupe-only mode is in effect: unused indexes were NOT flagged (server uptime is 7 days or less). Only duplicate/consolidation and compression findings are shown.",
                "#3498DB", "#0F2433");
        }

        foreach (var note in result.Notes)
        {
            AddIndexAnalysisBanner(note, "#7F8C8D", "#202628");
        }

        /* #2300: visibility lives on the scroller — the element that occupies the layout row. The panel
           inside it stays visible; collapsing only the panel would leave an empty scroller holding the row. */
        FinOpsIndexAnalysisBannerScroller.Visibility =
            FinOpsIndexAnalysisBannerPanel.Children.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>Adds one left-accented banner row to the Index Analysis banner strip.</summary>
    private void AddIndexAnalysisBanner(string text, string accentHex, string backgroundHex)
    {
        var border = new Border
        {
            Background = new SolidColorBrush((Color)ColorConverter.ConvertFromString(backgroundHex)),
            BorderBrush = new SolidColorBrush((Color)ColorConverter.ConvertFromString(accentHex)),
            BorderThickness = new Thickness(3, 0, 0, 0),
            CornerRadius = new CornerRadius(2),
            Margin = new Thickness(0, 0, 0, 4),
            Padding = new Thickness(8, 5, 8, 5),
            Child = new TextBlock
            {
                Text = text,
                TextWrapping = TextWrapping.Wrap,
                FontSize = 12,
                Foreground = new SolidColorBrush(Color.FromRgb(0xE0, 0xE0, 0xE0)),
            },
        };

        FinOpsIndexAnalysisBannerPanel.Children.Add(border);
    }

    /// <summary>Refresh button — re-runs the analysis over the latest snapshot with the shell's status-bar error surfacing.</summary>
    private async void FinOpsRefreshIndexAnalysis_Click(object sender, RoutedEventArgs e)
        => await RunFinOpsLoad(LoadFinOpsIndexAnalysisAsync);
}
