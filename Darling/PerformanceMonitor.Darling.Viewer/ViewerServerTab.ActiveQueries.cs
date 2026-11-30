/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using PerformanceMonitor.Ui;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using static PerformanceMonitor.Ui.DataGridHelpers;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Queries → Active Queries sub-tab (W1f-2): the <c>ActiveQueriesSlicer</c> + <c>QuerySnapshotsGrid</c>
/// of captured running-query snapshots, copied from Lite's <c>ServerTab</c> (Slicers / Grids / Refresh
/// partials) with reads rewired to <see cref="ViewerDataService"/> Postgres. The grid loads every stored
/// snapshot over the toolbar's settable window (newest first); dragging the slicer re-reads the grid over the
/// selection, and sorting the grid re-labels the slicer's aggregate curve (Lite's <c>QuerySnapshotsGrid_Sorting</c>).
/// Two deliberate deviations from Lite:
///   (1) The "Latest Snapshot" button (Lite's "Live Snapshot") no longer queries the monitored server —
///       per Erik's decision the viewer reads only stored data, so it re-reads the newest persisted
///       snapshot batch (<see cref="ViewerDataService.GetLatestQuerySnapshotBatchAsync"/>).
///   (2) The Estimated / Actual plan buttons open the stored plan through the <see cref="OpenPlanTab"/>
///       partial hook (the plan-host wave supplies the body) rather than Lite's save-to-file.
/// </summary>
public partial class ViewerServerTab
{
    private string _activeQueriesSlicerMetric = "Sessions";
    private List<TimeSliceBucket>? _activeQueriesSlicerData;

    /* Set around a programmatic drill-down navigation (heatmap / per-chart "Show Active Queries at This
       Time" / Overview lane) so the inner-tab AND sub-tab SelectionChanged auto-refreshes don't clobber the
       drill-down's own filtered read via an async race — Lite's _suppressActiveQueriesAutoRefresh. Gated in
       InnerTabs_SelectionChanged, QueriesSubTabs_SelectionChanged, and BlockingSubTabs_SelectionChanged
       (the Blocking/Deadlock chart drills target the Blocking tab). */
    private bool _suppressDrillDownAutoRefresh;

    /* A one-shot Active Queries window "shield" for the aggregate-tab deep-link (the "Open in Active
       Queries" button on a Recommendations card). Unlike the within-tab drills (heatmap / per-chart /
       Overview lane), the deep-link opens/focuses THIS server tab from the aggregate Recommendations tab,
       which triggers MainWindow's tab-activation refresh — and that path (RefreshActiveInnerTabAsync ->
       LoadQueriesAsync -> LoadActiveQueriesAsync) is NOT gated by _suppressDrillDownAutoRefresh, so it
       would reload the grid over the toolbar window and clobber the targeted read via an async race. While
       this is set, the next Active Queries load (whichever path wins) uses THIS narrow window + indicator
       instead; it is consumed once, so a later auto-refresh reverts to the toolbar window like the other
       drills. Set by DeepLinkToActiveQueriesAsync, consumed by LoadActiveQueriesAsync. */
    private (DateTime FromUtc, DateTime ToUtc, string Indicator)? _pendingActiveQueriesWindow;
    /* OpenPlanTab is implemented by the plan-host partial (ViewerServerTab.Plans.cs). */

    /// <summary>Wires the Active Queries slicer's RangeChanged (drag re-reads the grid). Called from
    /// <see cref="InitializeQueriesTab"/> after InitializeComponent so the named slicer exists.</summary>
    private void InitializeActiveQueriesTab()
    {
        ActiveQueriesSlicer.RangeChanged += OnActiveQueriesSlicerChanged;
    }

    /// <summary>Loads the Active Queries sub-tab: every stored snapshot over the window (newest first)
    /// plus the hourly slicer. Mirrors Lite's Queries sub-tab-1 refresh.</summary>
    private async Task LoadActiveQueriesAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        timer?.Surface = "Queries > Active Queries";
        /* Deep-link shield (aggregate-tab "Open in Active Queries"): opening this server tab triggers the
           tab-activation refresh, which lands here over the toolbar window and would clobber the targeted
           read. Honor a pending deep-link window instead so a concurrent activation load uses the SAME
           narrow window + indicator; consumed once (a later refresh reverts to the toolbar window, matching
           the heatmap / per-chart drills). The ±1h slicer padding mirrors NavigateToActiveQueriesForWindowAsync. */
        if (_pendingActiveQueriesWindow is { } pending)
        {
            _pendingActiveQueriesWindow = null;
            var pendingDataStartTask = _dataService.GetQuerySnapshotsDataStartAsync(_server.ServerId, pending.FromUtc, pending.ToUtc);
            var pendingReadTask = _dataService.GetLatestQuerySnapshotsAsync(_server.ServerId, pending.FromUtc, pending.ToUtc, databaseNames: SelectedDatabaseFilter, includeMonitor: ActiveQueriesIncludeMonitor);
            _ = timer?.Track("snapshot read", pendingReadTask);
            _ = timer?.Track("snapshot data start read", pendingDataStartTask);
            await AwaitReadWatchingProbeAsync(pendingReadTask, pendingDataStartTask, "Active Queries");
            var (pendingTotalCount, pendingSnapshots) = pendingReadTask.Result;
            _querySnapshotsFilterMgr!.UpdateData(pendingSnapshots);
            LatestSnapshotIndicator.Text = pendingSnapshots.Count < pendingTotalCount
                ? $"{pending.Indicator}: Showing the newest 1,000 of {pendingTotalCount:N0}"
                : pending.Indicator;
            UpdateTruncationBanner(QuerySnapshotsTruncationBanner, await DataStartOrNullAsync(pendingDataStartTask, "Active Queries"), pending.FromUtc);
            await LoadActiveQueriesSlicerAsync(pending.FromUtc.AddHours(-1), pending.ToUtc.AddHours(1), timer);
            return;
        }

        /* query_snapshots keeps 7 days by default, and a custom range can reach past it, or past a server added
           since: say where coverage starts (the Queries tab's "Showing since" banner) rather than draw a shorter
           range as if it were the whole. */
        var dataStartTask = _dataService.GetQuerySnapshotsDataStartAsync(_server.ServerId, startUtc, endUtc);
        var dataReadTask = _dataService.GetLatestQuerySnapshotsAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter, includeMonitor: ActiveQueriesIncludeMonitor);
        _ = timer?.Track("snapshot read", dataReadTask);
        _ = timer?.Track("snapshot data start read", dataStartTask);
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Active Queries");
        var (totalCount, snapshots) = dataReadTask.Result;
        ClientStep(timer, "snapshot grid bind", () => _querySnapshotsFilterMgr!.UpdateData(snapshots));
        LatestSnapshotIndicator.Text = snapshots.Count < totalCount ? $"Showing the newest 1,000 of {totalCount:N0}" : "";
        UpdateTruncationBanner(QuerySnapshotsTruncationBanner, await DataStartOrNullAsync(dataStartTask, "Active Queries"), startUtc);
        await LoadActiveQueriesSlicerAsync(startUtc, endUtc, timer);
    }

    private async Task LoadActiveQueriesSlicerAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        var data = await Timed(timer, "slicer read", _dataService.GetActiveQuerySlicerDataAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter, includeMonitor: ActiveQueriesIncludeMonitor));
        _activeQueriesSlicerData = data;
        _activeQueriesSlicerMetric = "Sessions";
        if (data.Count == 0)
            ActiveQueriesSlicer.ShowEmpty("No active query samples in the selected time window.");
        else
            ActiveQueriesSlicer.LoadData(data, "Sessions", startUtc, endUtc, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(startUtc, endUtc));
    }

    private async void OnActiveQueriesSlicerChanged(object? sender, SlicerRangeEventArgs e)
    {
        var timer = new ViewerLoadTimer();
        try
        {
            var dataStartTask = _dataService.GetQuerySnapshotsDataStartAsync(_server.ServerId, e.StartUtc, e.EndUtc);
            var dataReadTask = Timed(timer, "grid read", _dataService.GetLatestQuerySnapshotsAsync(_server.ServerId, e.ReadStartUtc, e.EndUtc, databaseNames: SelectedDatabaseFilter, includeMonitor: ActiveQueriesIncludeMonitor));
            await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Active Queries");
            var (totalCount, snapshots) = dataReadTask.Result;
            _querySnapshotsFilterMgr!.UpdateData(snapshots);
            LatestSnapshotIndicator.Text = snapshots.Count < totalCount ? $"Showing the newest 1,000 of {totalCount:N0}" : "";
            UpdateTruncationBanner(QuerySnapshotsTruncationBanner, await DataStartOrNullAsync(dataStartTask, "Active Queries"), e.StartUtc);
        }
        catch (Exception ex)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: Active Queries", timer, ex, hasRange: true));
        }
    }

    /// <summary>Sorting the snapshot grid swaps the slicer's aggregate curve to match the sorted column
    /// (Lite's <c>QuerySnapshotsGrid_Sorting</c>).</summary>
    private void QuerySnapshotsGrid_Sorting(object sender, DataGridSortingEventArgs e)
    {
        if (_activeQueriesSlicerData == null || _activeQueriesSlicerData.Count == 0) return;

        var col = SortColumnPath(e.Column);
        var (metric, label) = col switch
        {
            "CpuTimeMs" => ("TotalCpu", "Total CPU (ms)"),
            "TotalElapsedTimeMs" => ("TotalElapsed", "Total Elapsed (ms)"),
            "Reads" => ("TotalReads", "Total Reads"),
            "LogicalReads" => ("TotalLogicalReads", "Total Logical Reads"),
            "Writes" => ("TotalWrites", "Total Writes"),
            _ => ("Sessions", "Sessions"),
        };

        if (metric == _activeQueriesSlicerMetric) return;
        _activeQueriesSlicerMetric = metric;

        foreach (var bucket in _activeQueriesSlicerData)
        {
            bucket.Value = metric switch
            {
                "TotalCpu" => bucket.TotalCpu,
                "TotalElapsed" => bucket.TotalElapsed,
                "TotalReads" => bucket.TotalReads,
                "TotalLogicalReads" => bucket.TotalLogicalReads,
                "TotalWrites" => bucket.TotalWrites,
                _ => bucket.SessionCount,
            };
        }

        ActiveQueriesSlicer.UpdateMetric(label);
    }

    /// <summary>
    /// "Latest Snapshot" button (Stage 3b) — asks the Darling service to CAPTURE a fresh snapshot NOW via a
    /// <c>snapshot_now</c> command, then re-reads the newest stored batch to show it. This restores Lite's
    /// "Live Snapshot" intent (a capture on demand) through the command plane rather than a direct hit on the
    /// monitored server. <c>snapshot_now</c> runs even while the service is paused (explicit operator intent —
    /// the service honors it), so the button stays enabled while paused. A read-only seat cannot command the
    /// service, so it degrades to simply re-reading the most recent stored batch (the pre-3b behavior).
    /// </summary>
    private async void LatestSnapshot_Click(object sender, RoutedEventArgs e)
    {
        LatestSnapshotButton.IsEnabled = false;
        var timer = new ViewerLoadTimer();
        try
        {
            if (!_dataService.IsReadOnly)
            {
                LatestSnapshotIndicator.Text = "Capturing...";
                try
                {
                    var result = await Timed(timer, "snapshot capture", _dataService.RequestSnapshotNowAsync(_server.ServerId));
                    if (result is null)
                    {
                        StatusChanged?.Invoke("snapshot: still running, showing the latest stored capture");
                    }
                    else if (result.Status != ViewerDataService.StatusSucceeded)
                    {
                        StatusChanged?.Invoke($"snapshot: the service reported {result.ResultStatus}, showing the latest stored capture");
                    }
                }
                catch (ViewerReadOnlyException)
                {
                    /* Grants changed under us — fall back to reading whatever is stored. */
                }
            }

            LatestSnapshotIndicator.Text = "Loading...";
            var (batchTime, rows) = await Timed(timer, "latest snapshot read", _dataService.GetLatestQuerySnapshotBatchAsync(_server.ServerId, databaseNames: SelectedDatabaseFilter, includeMonitor: ActiveQueriesIncludeMonitor));
            _querySnapshotsFilterMgr!.UpdateData(rows);
            /* #4953: the grid now holds the newest stored batch, not the range the "Showing since" banner described, so the
               banner comes down (collapsed, text cleared). The next range read raises it again through UpdateTruncationBanner.
               A failed read never reaches this line: the range rows stay in the grid, and so does the banner that describes them. */
            QuerySnapshotsTruncationBanner.Visibility = Visibility.Collapsed;
            QuerySnapshotsTruncationBanner.Text = string.Empty;
            LatestSnapshotIndicator.Text = batchTime.HasValue
                ? $"Latest snapshot: {ViewerTimeHelper.FormatForDisplay(batchTime.Value, "yyyy-MM-dd HH:mm:ss")}"
                : "No snapshots stored";
        }
        catch (Exception ex)
        {
            LatestSnapshotIndicator.Text = "";
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: Active Queries", timer, ex, hasRange: true));
        }
        finally
        {
            LatestSnapshotButton.IsEnabled = true;
        }
    }

    /// <summary>Opens the snapshot's stored ESTIMATED plan in the Plan Viewer (gated on HasQueryPlan). Wired to
    /// the in-row "Estimated" button (DataContext is the row).</summary>
    private void OpenSnapshotEstimatedPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is FrameworkElement { DataContext: ViewerQuerySnapshotRow row })
            _ = OpenSnapshotEstimatedPlan(row);
    }

    /// <summary>Opens the snapshot's stored ACTUAL (live) plan in the Plan Viewer (gated on HasLiveQueryPlan).
    /// Wired to the in-row "Actual" button (DataContext is the row).</summary>
    private void OpenSnapshotActualPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is FrameworkElement { DataContext: ViewerQuerySnapshotRow row })
            _ = OpenSnapshotActualPlan(row);
    }

    /// <summary>Right-click "View Estimated Plan" on the snapshot grid — resolves the right-clicked row from the
    /// grid (menu items are outside the visual tree, so DataContext doesn't flow) and opens its stored plan,
    /// mirroring the in-row button (Lite parity).</summary>
    private void ViewSnapshotEstimatedPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is MenuItem menuItem && FindParentDataGrid(menuItem)?.CurrentItem is ViewerQuerySnapshotRow row)
            _ = OpenSnapshotEstimatedPlan(row);
    }

    /// <summary>Right-click "View Actual Plan" on the snapshot grid (see <see cref="ViewSnapshotEstimatedPlan_Click"/>).</summary>
    private void ViewSnapshotActualPlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is MenuItem menuItem && FindParentDataGrid(menuItem)?.CurrentItem is ViewerQuerySnapshotRow row)
            _ = OpenSnapshotActualPlan(row);
    }

    /// <summary>Opens the snapshot row's estimated plan (shared by the button + context-menu handlers):
    /// in-row first (the live "Current Active Queries" grid already carries it inline), else fetches it by
    /// the row's natural key (#4239 — a stored-row read no longer carries plan XML in every row).</summary>
    private async Task OpenSnapshotEstimatedPlan(ViewerQuerySnapshotRow row)
    {
        if (!row.HasQueryPlan) return;
        await OpenSnapshotPlanAsync(live: false, row);
    }

    /// <summary>Opens the snapshot row's actual (live) plan (shared by the button + context-menu handlers).
    /// See <see cref="OpenSnapshotEstimatedPlan"/> for the in-row-first / fetch-fallback rule.</summary>
    private async Task OpenSnapshotActualPlan(ViewerQuerySnapshotRow row)
    {
        if (!row.HasLiveQueryPlan) return;
        await OpenSnapshotPlanAsync(live: true, row);
    }

    /// <summary>
    /// In-row-first / fetch-fallback plan open for one Active-Queries snapshot row (#4239). The live "Current
    /// Active Queries" grid's rows already carry their plan XML in-row (<see cref="ViewerQuerySnapshotRow.QueryPlan"/>
    /// / <see cref="ViewerQuerySnapshotRow.LiveQueryPlan"/>, set straight from the live DMV read) — that row
    /// was never persisted at that exact collection_time, so a keyed store fetch would find nothing for it.
    /// The stored QuerySnapshotsGrid's rows carry only the has-plan flags, so those fetch on demand by the
    /// row's natural key. Mirrors <see cref="ViewPlan_Click"/>'s loading-overlay / cancellation pattern.
    /// </summary>
    private async Task OpenSnapshotPlanAsync(bool live, ViewerQuerySnapshotRow row)
    {
        var label = ViewerActiveQueriesText.PlanTabLabel(live, row.SessionId);
        var planXml = live ? row.LiveQueryPlan : row.QueryPlan;

        if (string.IsNullOrEmpty(planXml))
        {
            ShowPlanLoading(label);
            _planLoadCts?.Dispose();
            _planLoadCts = new CancellationTokenSource();

            try
            {
                planXml = await _dataService.GetQuerySnapshotPlanXmlAsync(
                    _server.ServerId, row.CollectionTime, row.SessionId, row.RequestId, live, _planLoadCts.Token);
            }
            catch (OperationCanceledException)
            {
                HidePlanLoading();
                return;
            }
            catch (Exception ex)
            {
                HidePlanLoading();
                MessageBox.Show($"Failed to load the execution plan:\n\n{ex.Message}", "Plan Load Error", MessageBoxButton.OK, MessageBoxImage.Warning);
                return;
            }

            if (string.IsNullOrEmpty(planXml))
            {
                HidePlanLoading();
                InAppMessage.Show(Window.GetWindow(this), "No Plan Available",
                "No execution plan was captured for this row. The plan may not have been collected yet, " +
                    "or it aged out of the store's retention window.");
                return;
            }
        }

        _ = OpenPlanTab(planXml, label, row.QueryText);
    }

    /// <summary>
    /// Deep-link entry from the aggregate Recommendations tab's "Open in Active Queries" button: navigate
    /// this (possibly freshly-opened) server tab straight to Active Queries scoped to a finding's window.
    /// The shell opens/focuses the tab first (its existing per-server-tab path); this then points the
    /// process-wide time helper at THIS server's clock (so the grid/indicator render in the tab's own
    /// time), sets a one-shot window <see cref="_pendingActiveQueriesWindow">shield</see> so the concurrent
    /// tab-activation refresh loads the SAME narrow window (race-free — see the field comment), builds the
    /// indicator, then reuses the shared <see cref="NavigateToActiveQueriesForWindowAsync"/> the within-tab
    /// drills use. The raw UTC window comes from the card (the finding's own range, or #1409's ±30-minute
    /// band around a degenerate point).
    /// </summary>
    internal async Task DeepLinkToActiveQueriesAsync(DateTime fromUtc, DateTime toUtc)
    {
        /* Read + apply this server's clock before rendering (the tab may be freshly opened and not yet
           refreshed). */
        await RefreshServerClockAsync();
        ApplyServerClockToHelper();

        var indicator = $"Finding window: {ViewerTimeHelper.FormatForDisplay(fromUtc, "yyyy-MM-dd HH:mm")} → {ViewerTimeHelper.FormatForDisplay(toUtc, "HH:mm")}";
        _pendingActiveQueriesWindow = (fromUtc, toUtc, indicator);
        await NavigateToActiveQueriesForWindowAsync(fromUtc, toUtc, indicator);
    }

    /// <summary>
    /// Switches to the Active Queries sub-tab and loads the grid + slicer for a narrow window — the target
    /// of the heatmap drill-down. The suppress flag skips the sub-tab auto-refresh so it doesn't clobber
    /// this filtered read (Lite's SelectActiveQueriesForDrillDown). The slicer window is padded ±1h so the
    /// hourly buckets still overlap a narrow drill window (Lite's LoadActiveQueriesSlicerAsync padding). The
    /// "Showing since" banner is set for the drill window too, as every other read of this grid sets it for the
    /// window it draws (#4953); left alone it would keep describing the last range read.
    /// </summary>
    private async Task NavigateToActiveQueriesForWindowAsync(DateTime fromUtc, DateTime toUtc, string indicator, ViewerLoadTimer? timer = null)
    {
        _suppressDrillDownAutoRefresh = true;
        try
        {
            /* Switch to the Queries inner tab first (a no-op when the caller is already there — the heatmap
               sub-tab lives ON the Queries tab; a CPU/Memory/tempdb/Perfmon chart or an Overview lane does
               not), then to the Active Queries sub-tab. Both switches are suppressed so the shell's generic
               inner-tab loader and the sub-tab loader don't race this targeted read. */
            InnerTabs.SelectedIndex = QueriesInnerTabIndex;
            QueriesSubTabControl.SelectedIndex = ActiveQueriesSubTabIndex;
        }
        finally
        {
            _suppressDrillDownAutoRefresh = false;
        }

        /* The drill window can start before what query_snapshots still holds (retention, or a server added since), and
           the banner the last range read raised describes THAT range, so it could claim a cut this window does not have
           or miss one it does: ask the probe about the window drawn here (fromUtc, not the toolbar's start), beside the
           rows read, and set the banner once they are bound, as the deep-link branch of LoadActiveQueriesAsync does for
           the same window (a deep link reaches both, and the two writes agree). */
        var dataStartTask = Timed(timer, "data start", _dataService.GetQuerySnapshotsDataStartAsync(_server.ServerId, fromUtc, toUtc));
        var dataReadTask = Timed(timer, "grid read", _dataService.GetLatestQuerySnapshotsAsync(_server.ServerId, fromUtc, toUtc, databaseNames: SelectedDatabaseFilter, includeMonitor: ActiveQueriesIncludeMonitor));
        await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Active Queries");
        var (totalCount, snapshots) = dataReadTask.Result;
        _querySnapshotsFilterMgr!.UpdateData(snapshots);
        LatestSnapshotIndicator.Text = snapshots.Count < totalCount
            ? $"{indicator}: Showing the newest 1,000 of {totalCount:N0}"
            : indicator;
        UpdateTruncationBanner(QuerySnapshotsTruncationBanner, await DataStartOrNullAsync(dataStartTask, "Active Queries"), fromUtc);

        await LoadActiveQueriesSlicerAsync(fromUtc.AddHours(-1), toUtc.AddHours(1), timer);
    }
}
