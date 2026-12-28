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
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using PerformanceMonitor.Ui;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using static PerformanceMonitor.Ui.DataGridHelpers;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Queries Active Queries sub-tab, copied from Lite's <c>ServerTab</c> with reads on <see cref="ViewerDataService"/>. Two deviations
/// from Lite:
///   (1) "Latest Snapshot" re-reads the newest stored batch (<see cref="ViewerDataService.GetLatestQuerySnapshotBatchAsync"/>), not the
///       monitored server.
///   (2) Plan buttons open the stored plan through <see cref="OpenPlanTab"/> rather than save to file.
/// </summary>
public partial class ViewerServerTab
{
    private string _activeQueriesSlicerMetric = "Sessions";
    private List<TimeSliceBucket>? _activeQueriesSlicerData;

    /// <summary>The newest load or drag of the snapshot grid: an older drag that finishes late writes nothing (#12948).</summary>
    private readonly StripGridReads _activeQueriesReads;

    /// <summary>Counts drags, drill-downs and Latest Snapshot clicks: a Latest Snapshot answer draws only while its click is the newest.</summary>
    private int _activeQueriesChoice;

    /// <summary>The choice number of the Latest Snapshot click that still waits for its rows, 0 when none does.</summary>
    private int _latestSnapshotWaiting;

    /// <summary>The words beside the button that belong to the rows on screen. A Latest Snapshot click that ends without rows puts them back.</summary>
    private string _activeQueriesRowsLabel = "";

    private void LabelActiveQueriesRows(string text) => LatestSnapshotIndicator.Text = _activeQueriesRowsLabel = text;

    /// <summary>A strip selection carried over a reload was held back for the waiting Latest Snapshot click.</summary>
    private bool _carriedPickHeld;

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
           the heatmap / per-chart drills). */
        if (_pendingActiveQueriesWindow is { } pending)
        {
            _pendingActiveQueriesWindow = null;
            await ReadAndDrawActiveQueriesAsync(pending.FromUtc, pending.ToUtc, pending.Indicator, timer);
            return;
        }

        await ReadAndDrawActiveQueriesAsync(startUtc, endUtc, null, timer);
    }

    /// <summary>
    /// One load of the snapshot grid and its strip. A drag, a drill-down or a load that began later keeps its rows (#13502).
    /// query_snapshots can start after the range does (retention, or a server added since), so the banner says where coverage starts.
    /// </summary>
    private async Task ReadAndDrawActiveQueriesAsync(DateTime startUtc, DateTime endUtc, string? indicator, ViewerLoadTimer? timer)
    {
        var mine = _activeQueriesReads.BeginLoad(startUtc, endUtc);
        try
        {
            var dataStartTask = _dataService.GetQuerySnapshotsDataStartAsync(_server.ServerId, startUtc, endUtc);
            var dataReadTask = QueriesReadsOverride?.ActiveQueriesLoad?.Invoke(startUtc, endUtc) ?? _dataService.GetLatestQuerySnapshotsAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter, includeMonitor: ActiveQueriesIncludeMonitor);
            _ = timer?.Track("snapshot read", dataReadTask);
            _ = timer?.Track("snapshot data start read", dataStartTask);
            await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Active Queries");
            var (totalCount, snapshots) = dataReadTask.Result;
            var note = ActiveQueriesNote(startUtc, endUtc, timer);
            if (snapshots.Count == 0)
            {
                await note.Value;
            }

            if (mine.TakeGrid())
            {
                ClearActiveQueriesNotLoadedText();
                await SetActiveQueriesEmptyTextAsync(snapshots.Count, note);
                ClientStep(timer, "snapshot grid bind", () => _querySnapshotsFilterMgr!.UpdateData(snapshots));
                var capped = snapshots.Count < totalCount ? $"Showing the newest 1,000 of {totalCount:N0}" : null;
                LabelActiveQueriesRows(indicator is not null && capped is not null ? $"{indicator}: {capped}" : indicator ?? capped ?? "");
            }

            var dataStart = await DataStartOrNullAsync(dataStartTask, "Active Queries");
            if (mine.IsNewest)
            {
                UpdateTruncationBanner(QuerySnapshotsTruncationBanner, dataStart, startUtc);
            }

            if (!mine.OwnsStrip)
            {
                return;
            }

            await LoadActiveQueriesSlicerAsync(mine, startUtc, endUtc, dataStart, note, timer);
            if (mine.GridNeedsWholeRange(ActiveQueriesSlicer.IsNarrowed))
            {
                await PickActiveQueriesAsync(new SlicerRangeEventArgs(startUtc, endUtc), _activeQueriesReads.BeginPick(carried: true));
            }
        }
        catch (Exception ex)
        {
            if (!EmptyAfterFailedRead(mine, ex, isLoad: true, ActiveQueriesSlicer, () => EmptyFailedActiveQueriesGrid(indicator)))
            {
                SettleFailedStrip(mine, ActiveQueriesSlicer);
            }

            throw;
        }
    }

    /// <summary>#13806: the rows, the banner and the row count of the earlier range go. <paramref name="indicator"/> names the window of a drill-down.</summary>
    private void EmptyFailedActiveQueriesGrid(string? indicator)
    {
        EmptyState.SetText(QuerySnapshotsGrid, GridNotLoadedText);
        _querySnapshotsFilterMgr!.UpdateData([]);
        QuerySnapshotsTruncationBanner.Visibility = Visibility.Collapsed;
        _activeQueriesRowsLabel = indicator ?? "";
        if (_latestSnapshotWaiting == 0)
        {
            LatestSnapshotIndicator.Text = _activeQueriesRowsLabel;
        }
    }

    /// <summary>Call it once a read of the grid has answered, before the rows are bound.</summary>
    private void ClearActiveQueriesNotLoadedText()
    {
        if (EmptyState.GetText(QuerySnapshotsGrid) == GridNotLoadedText)
        {
            EmptyState.SetText(QuerySnapshotsGrid, NoActiveQueriesText);
        }

        if (ActiveQueriesSlicer.EmptyText == GridNotLoadedText)
        {
            ActiveQueriesEmptyMessage.Visibility = Visibility.Collapsed;
        }
    }

    /// <summary>
    /// The newest stored batch, and what its run did not read (#13682, #13703). Only a server read database by database has a run
    /// that can leave some out. A failed read of that says nothing and leaves the batch.
    /// </summary>
    private async Task<(LatestSnapshotRead Batch, PerformanceMonitor.Collectors.SnapshotRunReach? Reach)> ReadLatestSnapshotAsync(bool includeMonitor)
    {
        LatestSnapshotRead batch;
        if (QueriesReadsOverride?.ActiveQueriesLatest is { } latest)
        {
            var (time, rows) = await latest();
            batch = new LatestSnapshotRead(time, rows);
        }
        else
        {
            batch = await _dataService.GetLatestQuerySnapshotBatchAsync(_server.ServerId, databaseNames: SelectedDatabaseFilter, includeMonitor: includeMonitor);
        }

        if (batch.BatchTime is not { } captured || _server.EngineEdition != PerformanceMonitor.Collectors.CollectorEngineCapability.AzureSqlDatabaseEngineEdition)
        {
            return (batch, null);
        }

        try
        {
            return (batch, await (QueriesReadsOverride?.ActiveQueriesLatestReach?.Invoke(captured) ?? _dataService.GetSnapshotRunReachAsync(_server.ServerId, captured)));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (batch, null);
        }
    }

    private const string NoActiveQueriesText = "No active queries in this window.";

    /// <summary>Why an empty Active Queries range is no all-clear: its <see cref="EmptyRangeNoteAsync"/>, and what its runs did not read (#13720).</summary>
    private sealed record ActiveQueriesEmptyNote(string? Note, PerformanceMonitor.Collectors.SnapshotRangeReach Reach)
    {
        public string Words(string ownText) => Reach.EmptyText(Note, ownText);
    }

    /// <summary>The range's <see cref="ActiveQueriesEmptyNote"/>, read at most once: a grid and a slicer over one range share it. A strip
    /// selection hands its <paramref name="readStartUtc"/>, so a run at the left edge counts for the note as it does for the rows.</summary>
    private Lazy<Task<ActiveQueriesEmptyNote>> ActiveQueriesNote(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer, DateTime? readStartUtc = null)
    {
        var picked = SelectedDatabaseFilter ?? [];
        return new(async () => new ActiveQueriesEmptyNote(
            await Timed(timer, "watched range read", EmptyRangeNoteAsync("query_snapshots", startUtc, endUtc)),
            await ActiveQueriesRangeReachAsync(readStartUtc ?? startUtc, endUtc, picked)));
    }

    /// <summary>Only a server read database by database has a run that can leave some out. A failed read says nothing.</summary>
    private async Task<PerformanceMonitor.Collectors.SnapshotRangeReach> ActiveQueriesRangeReachAsync(DateTime startUtc, DateTime endUtc, IReadOnlyList<string> picked)
    {
        if (_server.EngineEdition != PerformanceMonitor.Collectors.CollectorEngineCapability.AzureSqlDatabaseEngineEdition)
        {
            return PerformanceMonitor.Collectors.SnapshotRangeReach.Complete;
        }

        try
        {
            return await (QueriesReadsOverride?.ActiveQueriesRangeReach?.Invoke(startUtc, endUtc, picked)
                ?? _dataService.GetSnapshotRangeReachAsync(_server.ServerId, startUtc, endUtc, picked));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return PerformanceMonitor.Collectors.SnapshotRangeReach.Complete;
        }
    }

    /// <summary>Words an empty grid before its rows are bound, as <see cref="SetGridEmptyTextAsync"/> does.</summary>
    private async Task SetActiveQueriesEmptyTextAsync(int rowCount, Lazy<Task<ActiveQueriesEmptyNote>> note)
    {
        if (rowCount == 0)
        {
            EmptyState.SetText(QuerySnapshotsGrid, (await note.Value).Words(NoActiveQueriesText));
        }
    }

    private async Task LoadActiveQueriesSlicerAsync(StripGridReads.Ticket mine, DateTime startUtc, DateTime endUtc, DateTime? dataStart, Lazy<Task<ActiveQueriesEmptyNote>> note, ViewerLoadTimer? timer = null)
    {
        var data = await Timed(timer, "slicer read", _dataService.GetActiveQuerySlicerDataAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter, includeMonitor: ActiveQueriesIncludeMonitor));
        var emptyNote = data.Count == 0 ? await note.Value : null;
        var runs = await StripRunsAsync("query_snapshots", startUtc, endUtc, data.Count, timer);
        /* A newer load owns the strip. */
        if (!mine.TakeStrip())
        {
            return;
        }

        _activeQueriesSlicerData = data;
        _activeQueriesSlicerMetric = "Sessions";
        if (data.Count == 0)
            ActiveQueriesSlicer.ShowEmpty(emptyNote!.Words("No active query samples in this window."));
        else
            ActiveQueriesSlicer.LoadData(data, "Sessions", startUtc, endUtc, PerformanceMonitor.Common.SlicerBuckets.MinutesFor(startUtc, endUtc), runs, StripStoredStart(dataStart, startUtc));
    }

    private async void OnActiveQueriesSlicerChanged(object? sender, SlicerRangeEventArgs e)
    {
        if (e.Carried && _latestSnapshotWaiting != 0 && _latestSnapshotWaiting == _activeQueriesChoice)
        {
            _carriedPickHeld = true;
            return;
        }

        if (e.Carried && _activeQueriesReads.ShowsRowsWithoutStrip)
        {
            return;
        }

        if (!_activeQueriesReads.TryBeginPick(e.Carried, out var mine))
        {
            return;
        }

        if (!e.Carried)
        {
            _activeQueriesChoice++;
        }

        await PickActiveQueriesAsync(e, mine);
    }

    private async Task PickActiveQueriesAsync(SlicerRangeEventArgs e, StripGridReads.Ticket mine)
    {
        var timer = new ViewerLoadTimer();
        try
        {
            var dataStartTask = _dataService.GetQuerySnapshotsDataStartAsync(_server.ServerId, e.StartUtc, e.EndUtc);
            var dataReadTask = Timed(timer, "grid read", QueriesReadsOverride?.ActiveQueriesPick?.Invoke(e.ReadStartUtc, e.EndUtc) ?? _dataService.GetLatestQuerySnapshotsAsync(_server.ServerId, e.ReadStartUtc, e.EndUtc, databaseNames: SelectedDatabaseFilter, includeMonitor: ActiveQueriesIncludeMonitor));
            await AwaitReadWatchingProbeAsync(dataReadTask, dataStartTask, "Active Queries");
            var (totalCount, snapshots) = dataReadTask.Result;
            var note = ActiveQueriesNote(e.StartUtc, e.EndUtc, timer, e.ReadStartUtc);
            if (snapshots.Count == 0)
            {
                await note.Value;
            }

            /* #12948: a newer drag, or a newer load that has drawn, owns the grid, so this one's rows and words are dropped. */
            if (!mine.TakeGrid())
            {
                return;
            }

            ClearActiveQueriesNotLoadedText();
            await SetActiveQueriesEmptyTextAsync(snapshots.Count, note);
            _querySnapshotsFilterMgr!.UpdateData(snapshots);
            LabelActiveQueriesRows(snapshots.Count < totalCount ? $"Showing the newest 1,000 of {totalCount:N0}" : "");
            var dataStart = await DataStartOrNullAsync(dataStartTask, "Active Queries");
            if (mine.IsNewest)
            {
                UpdateTruncationBanner(QuerySnapshotsTruncationBanner, dataStart, e.StartUtc);
            }
        }
        catch (Exception ex)
        {
            EmptyAfterFailedRead(mine, ex, isLoad: false, ActiveQueriesSlicer, () => EmptyFailedActiveQueriesGrid(null));
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            var failure = ViewerRefreshFailure.Report($"{_server.DisplayName}: Active Queries", timer, ex, hasRange: true);
            /* #13019: an older drag's failure is logged only, a newer read owns the grid. */
            if (mine.IsNewest)
            {
                StatusChanged?.Invoke(failure);
            }
        }
        finally
        {
            mine.EndPick();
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
    /// "Latest Snapshot" button: asks the service to capture a fresh snapshot via a <c>snapshot_now</c> command, then re-reads
    /// the newest stored batch. <c>snapshot_now</c> runs even while the service is paused (explicit operator intent), so the
    /// button stays enabled. A read-only seat cannot command the service and only re-reads the latest stored batch.
    /// </summary>
    private async void LatestSnapshot_Click(object sender, RoutedEventArgs e)
    {
        LatestSnapshotButton.IsEnabled = false;
        var choice = _latestSnapshotWaiting = ++_activeQueriesChoice;
        _carriedPickHeld = false;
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

            if (choice != _activeQueriesChoice)
            {
                return;
            }

            LatestSnapshotIndicator.Text = "Loading...";
            LatestSnapshotRead batch;
            PerformanceMonitor.Collectors.SnapshotRunReach? reach;
            IReadOnlyList<string> databases;
            bool includeMonitor;
            do
            {
                databases = SelectedDatabaseFilter ?? [];
                includeMonitor = ActiveQueriesIncludeMonitor;
                (batch, reach) = await Timed(timer, "latest snapshot read", ReadLatestSnapshotAsync(includeMonitor), read => read.Batch.Rows.Count);
                if (choice != _activeQueriesChoice)
                {
                    return;
                }
            }
            while (includeMonitor != ActiveQueriesIncludeMonitor || !Enumerable.SequenceEqual<string>(databases, SelectedDatabaseFilter ?? []));

            _activeQueriesReads.DrawWithoutStrip();
            ClearActiveQueriesNotLoadedText();
            var emptyText = batch.Rows.Count > 0 ? NoActiveQueriesText : ViewerActiveQueriesText.LatestSnapshotEmptyText(
                batch.BatchTime.HasValue, batch.OnlyMonitorCaptures, databases, includeMonitor, reach);
            EmptyState.SetText(QuerySnapshotsGrid, emptyText); /* a range's watched note does not describe the newest batch */
            _querySnapshotsFilterMgr!.UpdateData(batch.Rows);
            /* #4953: the grid now holds the newest stored batch, not the range the "Showing since" banner described, so the
               banner comes down (collapsed, text cleared). The next range read raises it again through UpdateTruncationBanner.
               A failed read never reaches this line: the range rows stay in the grid, and so does the banner that describes them. */
            QuerySnapshotsTruncationBanner.Visibility = Visibility.Collapsed;
            QuerySnapshotsTruncationBanner.Text = string.Empty;
            LabelActiveQueriesRows(ViewerActiveQueriesText.LatestSnapshotLabel(
                batch.BatchTime is { } captured ? ViewerTimeHelper.FormatForDisplay(captured, "yyyy-MM-dd HH:mm:ss") : null, batch.OnlyMonitorCaptures, databases, reach));
            /* #13682: a range or a newer click that drew meanwhile owns the grid's words, also when it has no rows. */
            await ShowGridNoteAsync(QuerySnapshotsGrid, "query_snapshots", batch.Rows.Count, emptyText,
                () => choice == _activeQueriesChoice && _activeQueriesReads.ShowsRowsWithoutStrip);
        }
        catch (Exception ex)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            var failure = ViewerRefreshFailure.Report($"{_server.DisplayName}: Active Queries", timer, ex, hasRange: true);
            if (choice == _activeQueriesChoice)
            {
                LatestSnapshotIndicator.Text = _activeQueriesRowsLabel;
                StatusChanged?.Invoke(failure);
                _latestSnapshotWaiting = 0;
                if (_carriedPickHeld && ActiveQueriesSlicer.IsNarrowed)
                {
                    ActiveQueriesSlicer.RaiseSelection();
                }
            }
        }
        finally
        {
            _latestSnapshotWaiting = 0;
            if (LatestSnapshotIndicator.Text is "Capturing..." or "Loading...")
            {
                LatestSnapshotIndicator.Text = _activeQueriesRowsLabel;
            }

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
    /// Plan open for one Active Queries snapshot row (#4239): in-row first, store fetch as fallback. Live grid rows carry
    /// plan XML in-row (<see cref="ViewerQuerySnapshotRow.QueryPlan"/>, <see cref="ViewerQuerySnapshotRow.LiveQueryPlan"/>)
    /// and were never persisted at that collection_time, so a keyed fetch finds nothing. Stored grid rows carry only
    /// has-plan flags and fetch by natural key. Follows <see cref="ViewPlan_Click"/>'s overlay and cancellation pattern.
    /// </summary>
    private async Task OpenSnapshotPlanAsync(bool live, ViewerQuerySnapshotRow row)
    {
        var label = ViewerActiveQueriesText.PlanTabLabel(live, row.SessionId);
        var planXml = live ? row.LiveQueryPlan : row.QueryPlan;

        if (string.IsNullOrEmpty(planXml))
        {
            ShowPlanLoading(label);
            _planLoadCts?.Dispose();
            _planLoadCts = new BackgroundCancelSource();

            try
            {
                planXml = await _planLoadCts.ReadAsync(ct => _dataService.GetQuerySnapshotPlanXmlAsync(
                    _server.ServerId, row.CollectionTime, row.SessionId, row.RequestId, live, row.DatabaseName, ct));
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
    /// Deep link from the Recommendations tab's "Open in Active Queries": scopes this server tab's Active Queries to a finding's window. It
    /// sets the server clock and a one-shot <see cref="_pendingActiveQueriesWindow">shield</see> so the concurrent
    /// tab-activation refresh loads the
    /// same narrow window. The UTC window is the finding's range, or #1409's 30-minute band either side of a point.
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
    /// Switches to Active Queries and loads the grid and slicer for a narrow window, the heatmap drill-down target. The
    /// suppress flag skips the sub-tab auto-refresh so it does not clobber this read. The slicer spans the same
    /// window as the grid. The "Showing since" banner is set for the drill window as every read of
    /// this grid does (#4953).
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

        _activeQueriesChoice++;
        await ReadAndDrawActiveQueriesAsync(fromUtc, toUtc, indicator, timer);
    }
}
