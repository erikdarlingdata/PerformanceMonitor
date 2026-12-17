/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using System.Windows.Controls;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    private async void CompareToCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        /* #5371: a Compare-to change made while a refresh pass is running used to be dropped here (`_isRefreshing`), so the
           combo showed the new baseline while the grids kept the old one. It goes through the coordinator like the tab
           switch and the range change: remembered when a pass is running (latest wins) and replayed when it ends, the
           replay reading the combo's selection at its own start. The overview and the visible Top Queries / Top Procedures /
           Query Store grid read the combo in that pass (#4284's UTC window per grid, #2933's per-grid generations in
           _loads), and a grid that is not showing reads it when its sub-tab is switched to. A change the program
           makes (UpdateCompareDropdownState resetting the combo on a tab with no comparison) sets
           _suppressRangeRefresh and starts nothing: the tab switch that caused it is already loading. */
        if (!IsLoaded || _suppressRangeRefresh) return;

        await RefreshVisibleTabOnlyAsync();
    }

    /// <summary>
    /// #4284: pure day-shift for the Compare-to selection -- Yesterday is 1 day back, Last week and Same day
    /// last week are 7 days back, None (index &lt;= 0) is no comparison. Basis-agnostic: the shift is a fixed
    /// duration, so it commutes with whatever basis (UTC or server-local) the caller's start/end are already
    /// in. The baseline ends where the current window starts when the window is longer than the shift (a 7-day
    /// window compared with Yesterday): a straight shift there overlaps the window by all but one day, so the
    /// grid compares the window mostly with itself and every row reads as unchanged. The comparison reads
    /// aggregate per-execution averages, so a baseline shorter than the window still compares like with like.
    /// Pulled out of <see cref="GetComparisonRange"/> as a static helper, the way #4279 pulled
    /// <see cref="LocalDataService.GetQueriesTabWindowUtc"/> out of its instance callers, so a test can drive
    /// it directly without constructing the WPF UserControl.
    /// </summary>
    internal static (DateTime From, DateTime To)? ShiftComparisonRange(int selectedIndex, DateTime currentStart, DateTime currentEnd)
    {
        var shiftDays = selectedIndex switch
        {
            1 => 1,   // Yesterday
            2 => 7,   // Last week
            3 => 7,   // Same day last week
            _ => 0
        };
        if (shiftDays == 0) return null;

        var to = currentEnd.AddDays(-shiftDays);
        return (currentStart.AddDays(-shiftDays), to < currentStart ? to : currentStart);
    }

    /// <summary>
    /// #4284: computes the comparison baseline for the Queries tab's three comparison reads
    /// (GetQueryStatsComparisonAsync / GetProcedureStatsComparisonAsync / GetQueryStoreComparisonAsync), which
    /// compare their bounds straight against UTC collection_time with no offset conversion of their own.
    /// <paramref name="currentStartUtc"/>/<paramref name="currentEndUtc"/> MUST be the same UTC window the
    /// grid beside the caller read (<see cref="LocalDataService.GetQueriesTabWindowUtc"/>, or a slicer's own
    /// <c>SlicerRangeEventArgs.StartUtc</c>/<c>EndUtc</c>) -- a server-local pair here silently shifts the
    /// baseline by the server's UTC offset, which is what #4284 fixed. Returns null if "None" is selected.
    ///
    /// <para>Not used by <c>RefreshOverviewAsync</c>'s correlated-lanes comparison (ServerTab.Refresh.cs): the
    /// lanes plot the UTC instant and compare against the same wall-clock hours N days earlier on this tab's server
    /// clock, so that caller takes its range from <see cref="CorrelatedTimelineLanesControl.GetOverviewComparisonRange"/>
    /// instead of calling through here.</para>
    /// </summary>
    private (DateTime From, DateTime To)? GetComparisonRange(DateTime currentStartUtc, DateTime currentEndUtc)
        => CompareToCombo == null ? null : ShiftComparisonRange(CompareToCombo.SelectedIndex, currentStartUtc, currentEndUtc);

    /* #2933: CompareToCombo_SelectionChanged used to set no in-flight flag, so two Compare changes overlap and
       the LATER-STARTING read can land first, leaving the grid showing the baseline the operator moved
       off. The grids are on screen while that happens, so no visibility change comes along to repaint
       them. A scope re-verify cannot separate Yesterday -> Last week -> Yesterday: the third read's
       range equals the first's, so the first still compares current and lands last. Each comparison
       grid gets its own generation instead, which compares identity rather than range.

       Only the comparison loaders take this. ServerTab's main-tab Refresh*Async loaders are deliberately
       NOT here: their races used to route through the bail-only _isRefreshing, where the user-visible half
       was the DROPPED trigger (a time-range change mid-pass left the charts on the old window while the
       combo showed the new one), and a generation cannot fix a load that never started. #5371 gave them
       the viewer's coalescing replay instead (RefreshCoordinator, ServerTab.Refresh.cs), with the
       event-suppression duty split off into _suppressRangeRefresh. */
    private readonly PerformanceMonitor.Ui.ScopedLoadGenerations _loads = new();

    /// <summary>
    /// The baseline banner's text (#4766): both ends of the baseline window worded in <paramref name="zone"/>, the
    /// tab's own display zone (<see cref="GetPickerZone"/>). Never the active server's clock: a tab that refreshes
    /// while another server's tab is selected would put that other server's zone into its own banner.
    /// </summary>
    internal static string BaselineBannerText((DateTime From, DateTime To) baseline, TimeZoneInfo zone) =>
        $"Comparing against baseline: {DisplayZone.Format(baseline.From, zone, BaselineTimeFormat)} → {DisplayZone.Format(baseline.To, zone, BaselineTimeFormat)}";

    private const string BaselineTimeFormat = "yyyy-MM-dd HH:mm:ss";

    private void SetQueryStatsComparisonMode(bool active, (DateTime From, DateTime To)? baselineRange = null)
    {
        QueryStatsGrid.Visibility = active ? System.Windows.Visibility.Collapsed : System.Windows.Visibility.Visible;
        QueryStatsComparisonGrid.Visibility = active ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;
        QueryStatsComparisonBanner.Visibility = active ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;

        if (active && baselineRange.HasValue)
        {
            QueryStatsComparisonBanner.Text = BaselineBannerText(baselineRange.Value, GetPickerZone());
        }
    }

    private async System.Threading.Tasks.Task RefreshQueryStatsComparisonAsync(DateTime currentStart, DateTime currentEnd)
    {
        var gen = _loads.Claim(nameof(RefreshQueryStatsComparisonAsync));
        var baselineRange = GetComparisonRange(currentStart, currentEnd);
        if (baselineRange == null)
        {
            SetQueryStatsComparisonMode(false);
            return;
        }

        SetQueryStatsComparisonMode(true, baselineRange);

        var items = await Task.Run(() => _dataService.GetQueryStatsComparisonAsync(
            _serverId, currentStart, currentEnd,
            baselineRange.Value.From, baselineRange.Value.To, SelectedDatabaseFilter));
        if (_loads.Superseded(nameof(RefreshQueryStatsComparisonAsync), gen)) return;

        /* #11995: the lengths of the window and of the baseline that was really read, so Exec Delta compares executions per hour when they differ. */
        ComparisonItemBase.StampWindows(items, currentStart, currentEnd, baselineRange.Value.From, baselineRange.Value.To);

        // Sort: NEW first, then by duration delta descending, GONE last
        var sorted = items
            .OrderBy(x => x.SortGroup)
            .ThenByDescending(x => x.SortableDurationDelta)
            .ToList();

        /* Release walk V12d: a baseline period the store holds nothing for (Yesterday on a store a few hours old) says so. */
        QueryStatsComparisonBanner.Text = ComparisonBaselineNote.Banner(QueryStatsComparisonBanner.Text, items);
        QueryStatsComparisonGrid.ItemsSource = sorted;
    }

    private void SetProcStatsComparisonMode(bool active, (DateTime From, DateTime To)? baselineRange = null)
    {
        ProcedureStatsGrid.Visibility = active ? System.Windows.Visibility.Collapsed : System.Windows.Visibility.Visible;
        ProcStatsComparisonGrid.Visibility = active ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;
        ProcStatsComparisonBanner.Visibility = active ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;

        if (active && baselineRange.HasValue)
        {
            ProcStatsComparisonBanner.Text = BaselineBannerText(baselineRange.Value, GetPickerZone());
        }
    }

    private async System.Threading.Tasks.Task RefreshProcStatsComparisonAsync(DateTime currentStart, DateTime currentEnd)
    {
        var gen = _loads.Claim(nameof(RefreshProcStatsComparisonAsync));
        var baselineRange = GetComparisonRange(currentStart, currentEnd);
        if (baselineRange == null)
        {
            SetProcStatsComparisonMode(false);
            return;
        }

        SetProcStatsComparisonMode(true, baselineRange);

        var items = await Task.Run(() => _dataService.GetProcedureStatsComparisonAsync(
            _serverId, currentStart, currentEnd,
            baselineRange.Value.From, baselineRange.Value.To, SelectedDatabaseFilter));
        if (_loads.Superseded(nameof(RefreshProcStatsComparisonAsync), gen)) return;

        /* #11995: the lengths of the window and of the baseline that was really read, so Exec Delta compares executions per hour when they differ. */
        ComparisonItemBase.StampWindows(items, currentStart, currentEnd, baselineRange.Value.From, baselineRange.Value.To);

        var sorted = items
            .OrderBy(x => x.SortGroup)
            .ThenByDescending(x => x.SortableDurationDelta)
            .ToList();

        /* Release walk V12d: a baseline period the store holds nothing for (Yesterday on a store a few hours old) says so. */
        ProcStatsComparisonBanner.Text = ComparisonBaselineNote.Banner(ProcStatsComparisonBanner.Text, items);
        ProcStatsComparisonGrid.ItemsSource = sorted;
    }

    private void SetQueryStoreComparisonMode(bool active, (DateTime From, DateTime To)? baselineRange = null)
    {
        QueryStoreGrid.Visibility = active ? System.Windows.Visibility.Collapsed : System.Windows.Visibility.Visible;
        QueryStoreComparisonGrid.Visibility = active ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;
        QueryStoreComparisonBanner.Visibility = active ? System.Windows.Visibility.Visible : System.Windows.Visibility.Collapsed;

        if (active && baselineRange.HasValue)
        {
            QueryStoreComparisonBanner.Text = BaselineBannerText(baselineRange.Value, GetPickerZone());
        }
    }

    private async System.Threading.Tasks.Task RefreshQueryStoreComparisonAsync(DateTime currentStart, DateTime currentEnd)
    {
        var gen = _loads.Claim(nameof(RefreshQueryStoreComparisonAsync));
        var baselineRange = GetComparisonRange(currentStart, currentEnd);
        if (baselineRange == null)
        {
            SetQueryStoreComparisonMode(false);
            return;
        }

        SetQueryStoreComparisonMode(true, baselineRange);

        var items = await Task.Run(() => _dataService.GetQueryStoreComparisonAsync(
            _serverId, currentStart, currentEnd,
            baselineRange.Value.From, baselineRange.Value.To, SelectedDatabaseFilter));
        if (_loads.Superseded(nameof(RefreshQueryStoreComparisonAsync), gen)) return;

        /* #11995: the lengths of the window and of the baseline that was really read, so Exec Delta compares executions per hour when they differ. */
        ComparisonItemBase.StampWindows(items, currentStart, currentEnd, baselineRange.Value.From, baselineRange.Value.To);

        var sorted = items
            .OrderBy(x => x.SortGroup)
            .ThenByDescending(x => x.SortableDurationDelta)
            .ToList();

        /* Release walk V12d: a baseline period the store holds nothing for (Yesterday on a store a few hours old) says so. */
        QueryStoreComparisonBanner.Text = ComparisonBaselineNote.Banner(QueryStoreComparisonBanner.Text, items);
        QueryStoreComparisonGrid.ItemsSource = sorted;
    }

    /// <summary>
    /// What the disabled Compare box says when the pointer rests on it (walk finding V10b: it was greyed with a tooltip that WPF never
    /// showed on a disabled control, so nobody could tell why). It names the tabs <see cref="IsComparisonSupportedOnCurrentTab"/> accepts.
    /// </summary>
    internal const string CompareUnavailableToolTip =
        "Compare works on the Overview tab and on the Top Queries, Top Procedures and Query Store sub-tabs of Queries. It is off on this tab.";

    private bool IsComparisonSupportedOnCurrentTab()
    {
        return MainTabControl.SelectedIndex switch
        {
            0 => true, // Overview — correlated timeline lanes
            QueriesTabIndex => QueriesSubTabControl.SelectedIndex is 2 or 3 or 4, // Top Queries / Top Procedures / Query Store
            _ => false
        };
    }

    private void UpdateCompareDropdownState()
    {
        var supported = IsComparisonSupportedOnCurrentTab();

        if (supported)
        {
            CompareToCombo.IsEnabled = true;
            CompareToCombo.Opacity = 1.0;
            CompareToCombo.ToolTip = "Compare current period against a baseline";
        }
        else
        {
            /* The program writes the combo here, not the user: no refresh from it (see CompareToCombo_SelectionChanged).
               The flag's old value is put back, not cleared, because the drill-down holds it across a tab switch. */
            var wasSuppressed = _suppressRangeRefresh;
            _suppressRangeRefresh = true;
            try
            {
                CompareToCombo.SelectedIndex = 0;
            }
            finally
            {
                _suppressRangeRefresh = wasSuppressed;
            }

            CompareToCombo.IsEnabled = false;
            CompareToCombo.Opacity = 0.5;
            CompareToCombo.ToolTip = CompareUnavailableToolTip;
        }
    }
}
