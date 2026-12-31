/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Models;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    /* #5847: the positions of the tabs the drills and the alert link select, in ServerTab.xaml's order. One copy, so a
       reordered tab is fixed here once instead of at every site that switched to it by a bare number (the viewer keeps
       the same names, ViewerServerTab.xaml.cs and ViewerServerTab.Blocking.cs). */
    internal const int QueriesTabIndex = 2;
    internal const int BlockingTabIndex = 8;
    internal const int ActiveQueriesSubTabIndex = 1;
    internal const int TopQueriesByDurationSubTabIndex = 2;
    internal const int BlockedProcessReportsSubTabIndex = 2;
    internal const int DeadlocksSubTabIndex = 3;

    /// <summary>
    /// The main tab and Blocking sub-tab the Alert Details link opens for <paramref name="view"/> (#5847): the Deadlocks
    /// grid for a Deadlocks alert, the Blocked Process Reports grid for a Blocking one.
    /// </summary>
    internal static (int MainTab, int BlockingSubTab) IncidentTabs(AlertChainView view) =>
        (BlockingTabIndex, view == AlertChainView.Deadlocks ? DeadlocksSubTabIndex : BlockedProcessReportsSubTabIndex);

    /// <summary>
    /// The window a drill opens around a clicked instant: <paramref name="minutesBefore"/> and <paramref name="minutesAfter"/>
    /// real minutes either side of <paramref name="centerUtc"/> (naive UTC), as a UTC pair (#4766). It is arithmetic on the
    /// instant, so a drill in the repeated hour opens sixty real minutes instead of collapsing to one instant.
    /// </summary>
    internal static (DateTime From, DateTime To) GetDrillWindow(
        DateTime centerUtc, int minutesBefore, int minutesAfter)
        => TimeWindows.Drill(centerUtc, minutesBefore, minutesAfter);

    private void AddWaitDrillDownMenuItem(ScottPlot.WPF.WpfPlot chart, ContextMenu contextMenu)
    {
        contextMenu.Items.Insert(0, new Separator());
        var drillDownItem = new MenuItem { Header = "Show _Queries With This Wait" };
        drillDownItem.Click += ShowQueriesForWaitType_Click;
        contextMenu.Items.Insert(0, drillDownItem);

        contextMenu.Opened += (s, _) =>
        {
            if (s is not ContextMenu cm) return;
            var pos = System.Windows.Input.Mouse.GetPosition(chart);
            var nearest = _waitStatsHover?.GetNearestSeries(pos);
            if (nearest.HasValue)
            {
                drillDownItem.Tag = (nearest.Value.Label, nearest.Value.Time);
                drillDownItem.Header = $"Show _Queries With {nearest.Value.Label.Replace("_", "__")}";
                drillDownItem.IsEnabled = true;
            }
            else
            {
                drillDownItem.Tag = null;
                drillDownItem.Header = "Show _Queries With This Wait";
                drillDownItem.IsEnabled = false;
            }
        };
    }

    private void ShowQueriesForWaitType_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem) return;
        if (menuItem.Tag is not (string waitType, DateTime time)) return;

        // ±30 minute window around the clicked point (the chart plots the UTC instant, so the point is the centre as it is)
        var (fromDate, toDate) = GetDrillWindow(time, 30, 30);

        var window = new Windows.WaitDrillDownWindow(
            _dataService, _serverId, _server.ServerName, waitType, 1, GetPickerZone(), fromDate, toDate,
            _credentialResolver.GetConnectionString(_server), _isAzureSqlDatabase);
        window.Owner = Window.GetWindow(this);
        window.ShowDialog();
    }

    // ── Generic Chart Drill-Down (#682) ──

    private void AddChartDrillDownMenuItem(
        ScottPlot.WPF.WpfPlot chart, ContextMenu contextMenu,
        ChartHoverHelper? hover, string label, Action<DateTime> handler)
    {
        contextMenu.Items.Insert(0, new Separator());
        var item = new MenuItem { Header = label };
        contextMenu.Items.Insert(0, item);

        contextMenu.Opened += (s, _) =>
        {
            var pos = System.Windows.Input.Mouse.GetPosition(chart);
            var nearest = hover?.GetNearestSeries(pos);
            if (nearest.HasValue)
            {
                item.Tag = nearest.Value.Time;
                item.IsEnabled = true;
            }
            else
            {
                item.Tag = null;
                item.IsEnabled = false;
            }
        };

        item.Click += (s, _) =>
        {
            if (item.Tag is DateTime time)
                handler(time);
        };
    }

    /// <summary>
    /// Navigates to Queries, Active Queries for a drill-down without the MainTabControl_SelectionChanged auto-refresh, which
    /// would clobber the caller's own filtered snapshot in an async race.
    /// </summary>
    private void SelectActiveQueriesForDrillDown()
    {
        _suppressActiveQueriesAutoRefresh = true;
        try
        {
            MainTabControl.SelectedIndex = QueriesTabIndex;
            QueriesSubTabControl.SelectedIndex = ActiveQueriesSubTabIndex;
        }
        finally
        {
            _suppressActiveQueriesAutoRefresh = false;
        }
    }

    /// <summary>
    /// The live-snapshot indicator's text while a drill-down window is shown (#4766): both ends as hours and minutes of
    /// <paramref name="zone"/>, the tab's own display zone, so it never claims "server time" when the mode shows another zone.
    /// </summary>
    internal static string DrillDownIndicatorText(DateTime fromUtc, DateTime toUtc, TimeZoneInfo zone) =>
        $"Drill-down: {DisplayZone.Format(fromUtc, zone, "HH:mm")} → {DisplayZone.Format(toUtc, zone, "HH:mm")}";

    /// <summary>
    /// Generic "Show Active Queries at This Time" drill-down for resource charts with no more specific target (memory, tempdb,
    /// file I/O, current waits, perfmon). The "Showing since" banner is refreshed for the drill window over the same UTC pair
    /// the grid read takes (#4953), or it keeps describing the last range read.
    /// </summary>
    private async void OnActiveQueriesDrillDown(DateTime time)
    {
        var (fromDate, toDate) = GetDrillWindow(time, 30, 30);
        SetDrillDownTimeRange(fromDate, toDate);

        SelectActiveQueriesForDrillDown();
        ShowPickedChoice();
        /* #13019: an older read draws nothing over this, and this draws nothing over a newer one. */
        var mine = _activeQueriesReads.BeginLoad(fromDate, toDate);
        var (includeMonitor, databases) = (ActiveQueriesIncludeMonitor, SelectedDatabaseFilter);
        List<QuerySnapshotRow> snapshots;
        try
        {
            snapshots = await StripReadAsync("ActiveQueries", fromDate, () => Task.Run(() => _dataService.GetLatestQuerySnapshotsAsync(_serverId, 0, fromDate, toDate, databases, includeMonitor: includeMonitor)));
        }
        catch (Exception ex)
        {
            if (FailQueriesLoad(ActiveQueriesSubTabIndex, mine, ActiveQueriesSlicer, ex) is { } failure && !mine.NewerPickDrew) SayQueriesPick(ActiveQueriesSubTabIndex, failure);
            return;
        }

        var emptyText = await SnapshotGridTextAsync(mine, snapshots.Count, (fromDate, toDate));
        if (mine.TakeGrid())
        {
            EndQueriesFailure(ActiveQueriesSubTabIndex, snapshots.Count);
            PerformanceMonitor.Ui.EmptyState.SetText(QuerySnapshotsGrid, emptyText);
            _querySnapshotsFilterMgr!.UpdateData(snapshots);
            LiveLine.StoredRows(mine, DrillDownIndicatorText(fromDate, toDate, GetPickerZone()));
            LiveSnapshotIndicator.Text = LiveLine.Text;
        }

        _ = LoadActiveQueriesSlicerAsync(mine);
        if (!mine.IsNewest) return;
        /* fromDate/toDate are the naive-UTC pair GetDrillWindow built (#4766). The grid read above took them as they
           are (GetTimeRange's custom-range branch) and the banner probe compares against the same UTC collection_time,
           so they go through unconverted, as the slicer handler's e.StartUtc/e.EndUtc do (#4279). */
        await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QuerySnapshots, ActiveQueriesWindowTruncatedBanner, fromDate, toDate, overRows: snapshots.Count > 0, mine: mine);
        if (!mine.IsNewest) return;
        HideBannerSaidByStrip(ActiveQueriesSlicer, ActiveQueriesWindowTruncatedBanner, snapshots.Count);
    }

    private async void OnBlockingDrillDown(DateTime time)
    {
        var (fromDate, toDate) = GetDrillWindow(time, 30, 30);
        SetDrillDownTimeRange(fromDate, toDate);

        MainTabControl.SelectedIndex = BlockingTabIndex;
        BlockingSubTabControl.SelectedIndex = BlockedProcessReportsSubTabIndex;
        ShowPickedChoice();
        var mine = _blockedProcessReads.BeginLoad(fromDate, toDate);
        try
        {
            var databases = SelectedDatabaseFilter;
            var bprRead = await StripReadAsync("BlockedProcess", fromDate, () => Task.Run(() => _dataService.ReadRecentBlockedProcessReportsAsync(_serverId, 0, fromDate, toDate, databases)));
            var emptyText = await BlockedProcessGridTextAsync(bprRead.Rows.Count, (fromDate, toDate), mine);
            if (!mine.TakeGrid()) return;
            EndBlockingFailure(BlockedProcessReportsSubTabIndex, bprRead.Rows.Count, emptyText);
            _blockedProcessFilterMgr!.UpdateData(bprRead.Rows);
            /* The drill window is the naive-UTC pair GetDrillWindow built (#4766), which the grid read above took as it is: the
               banner follows it, so it stops describing the last range read (#4966). */
            await RefreshCappedGridBannerAsync(QueryWindowRelation.BlockedProcessReports, BlockedProcessReportsWindowTruncatedBanner, fromDate, toDate, bprRead.Rows, LocalDataService.BlockedProcessReportGridCap, BlockedProcessRowTimeUtc, bprRead.CappedSourceStartUtc, mine: mine);
            if (!mine.IsNewest) return;
            /* #12948: the strip carries the grid's empty text. #13019: it is read with rows too, for a drill that no
               later load follows. */
            if (await LoadBlockingSlicerAsync(mine) is { } stripFailure) SayBlockingPick(BlockedProcessReportsSubTabIndex, stripFailure);
        }
        catch (Exception ex)
        {
            if (FailBlockingLoad(BlockedProcessReportsSubTabIndex, mine, ex) is { } failure) SayBlockingPick(BlockedProcessReportsSubTabIndex, failure);
        }
    }

    private async void OnDeadlockDrillDown(DateTime time)
    {
        var (fromDate, toDate) = GetDrillWindow(time, 30, 30);
        SetDrillDownTimeRange(fromDate, toDate);

        MainTabControl.SelectedIndex = BlockingTabIndex;
        BlockingSubTabControl.SelectedIndex = DeadlocksSubTabIndex;
        ShowPickedChoice();
        var mine = _deadlockReads.BeginLoad(fromDate, toDate);
        try
        {
            var dlr = await StripReadAsync("Deadlock", fromDate, () => Task.Run(() => _dataService.GetRecentDeadlocksAsync(_serverId, 0, fromDate, toDate)));
            var (details, ownText) = await ParseDeadlocksOffUiThreadAsync(dlr);
            var emptyText = await WatchedGridTextAsync(mine, "deadlocks", dlr.Count, ownText, (fromDate, toDate));
            if (!mine.TakeGrid()) return;
            EndBlockingFailure(DeadlocksSubTabIndex, details.Count, emptyText);
            _deadlockFilterMgr!.UpdateData(details);
            /* Same as OnBlockingDrillDown (#4966): the banner follows the drill window's UTC pair. */
            await RefreshCappedGridBannerAsync(QueryWindowRelation.Deadlocks, DeadlocksWindowTruncatedBanner, fromDate, toDate, dlr, LocalDataService.DeadlockGridCap, DeadlockRowTimeUtc, mine: mine);
            if (!mine.IsNewest) return;
            if (await LoadDeadlockSlicerAsync(mine) is { } stripFailure) SayBlockingPick(DeadlocksSubTabIndex, stripFailure);
        }
        catch (Exception ex)
        {
            if (FailBlockingLoad(DeadlocksSubTabIndex, mine, ex) is { } failure) SayBlockingPick(DeadlocksSubTabIndex, failure);
        }
    }

    private async void OnHeatmapDrillDown(DateTime bucketTimeUtc)
    {
        var (fromDate, toDate) = GetDrillWindow(bucketTimeUtc, 5, 10);

        AppLogger.Info("DrillDown", $"OnHeatmapDrillDown: bucketTimeUtc={bucketTimeUtc:O}, OffsetMinutesAtBucket={_serverClock.OffsetMinutesAt(bucketTimeUtc)}, serverTime={_serverClock.ToServerLocal(bucketTimeUtc):O}, fromDate={fromDate:O}, toDate={toDate:O}");

        SetDrillDownTimeRange(fromDate, toDate);

        SelectActiveQueriesForDrillDown();
        ShowPickedChoice();

        AppLogger.Info("DrillDown", $"Calling GetLatestQuerySnapshotsAsync with fromDate={fromDate:O}, toDate={toDate:O}");
        var mine = _activeQueriesReads.BeginLoad(fromDate, toDate);
        var (includeMonitor, databases) = (ActiveQueriesIncludeMonitor, SelectedDatabaseFilter);
        List<QuerySnapshotRow> snapshots;
        try
        {
            snapshots = await StripReadAsync("ActiveQueries", fromDate, () => Task.Run(() => _dataService.GetLatestQuerySnapshotsAsync(_serverId, 0, fromDate, toDate, databases, includeMonitor: includeMonitor)));
        }
        catch (Exception ex)
        {
            if (FailQueriesLoad(ActiveQueriesSubTabIndex, mine, ActiveQueriesSlicer, ex) is { } failure && !mine.NewerPickDrew) SayQueriesPick(ActiveQueriesSubTabIndex, failure);
            return;
        }

        AppLogger.Info("DrillDown", $"Got {snapshots.Count} snapshots");

        var emptyText = await SnapshotGridTextAsync(mine, snapshots.Count, (fromDate, toDate));
        if (mine.TakeGrid())
        {
            EndQueriesFailure(ActiveQueriesSubTabIndex, snapshots.Count);
            PerformanceMonitor.Ui.EmptyState.SetText(QuerySnapshotsGrid, emptyText);
            _querySnapshotsFilterMgr!.UpdateData(snapshots);
            LiveLine.StoredRows(mine, DrillDownIndicatorText(fromDate, toDate, GetPickerZone()));
            LiveSnapshotIndicator.Text = LiveLine.Text;
        }

        _ = LoadActiveQueriesSlicerAsync(mine);
        if (!mine.IsNewest) return;
        /* The heatmap drill's window is the same naive-UTC pair the grid read took (see OnActiveQueriesDrillDown):
           the banner follows it, so it stops describing the last range read (#4953). */
        await RefreshWindowTruncatedBannerAsync(QueryWindowRelation.QuerySnapshots, ActiveQueriesWindowTruncatedBanner, fromDate, toDate, overRows: snapshots.Count > 0, mine: mine);
        if (!mine.IsNewest) return;
        HideBannerSaidByStrip(ActiveQueriesSlicer, ActiveQueriesWindowTruncatedBanner, snapshots.Count);
    }

    /// <summary>
    /// #5847: the Alert Details window's "open the full chain" link: shows the Blocked Process Reports or Deadlocks grid over a
    /// window around the alert's time. It holds the window on the toolbar, switches tabs under
    /// <see cref="_suppressActiveQueriesAutoRefresh"/>, then loads the visible tab once through the refresh coordinator.
    /// A tab the shell has just created passes <paramref name="reload"/> false, since its first refresh reads the held window.
    /// </summary>
    internal async Task ShowIncidentAsync(AlertChainView view, DateTime fromUtc, DateTime toUtc, bool reload)
    {
        SetDrillDownTimeRange(fromUtc, toUtc);

        _suppressActiveQueriesAutoRefresh = true;
        try
        {
            var (mainTab, blockingSubTab) = IncidentTabs(view);
            MainTabControl.SelectedIndex = mainTab;
            BlockingSubTabControl.SelectedIndex = blockingSubTab;
        }
        finally
        {
            _suppressActiveQueriesAutoRefresh = false;
        }

        ShowPickedChoice();
        if (reload)
        {
            await RefreshVisibleTabOnlyAsync();
        }
    }

    /// <summary>
    /// Holds the drilled window as the toolbar's range (a fixed range on the picker)
    /// so the user can navigate other tabs at the same time window. It says nothing on the grids: the caller selects its tab
    /// and then calls <see cref="ShowPickedChoice"/>, because the tab can be on screen already (#13885).
    /// </summary>
    private void SetDrillDownTimeRange(DateTime fromUtc, DateTime toUtc)
    {
        /* The drill's window is held as the instants it names (#4766, #5562): a fixed range, which the picker shows in the
           display zone. It is held exactly as handed and never widened (R3): every drill caller passes 15 minutes or more. */

        _chartHelper.ForgetUserViews(); // #10090: the drill's window is not the view the user zoomed
        // Hold it without triggering a refresh (Value raises no RangeChanged; the flag covers a handler that might)
        _suppressRangeRefresh = true;
        try
        {
            RangePicker.Value = TimeRangeSpec.FixedRange(fromUtc, toUtc);
        }
        finally
        {
            _suppressRangeRefresh = false;
        }
    }
}
