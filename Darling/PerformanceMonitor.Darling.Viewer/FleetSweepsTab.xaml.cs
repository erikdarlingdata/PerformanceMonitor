/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Fleet Sweeps (#6390): the Viewer twin of the web's Fleet Sweeps page, read only. It shows the sweeps inside the picked
/// span (default one hour), the selected sweep in full (the newest until one is selected) and the watch-item worklist,
/// through the same store reads and presentation builders the web serves. Load failures surface via <see cref="StatusChanged"/>.
/// </summary>
public partial class FleetSweepsTab : UserControl
{
    private ViewerDataService? _dataService;
    private readonly ScopedLoadGenerations _loads = new();

    /// <summary>The selected sweep's id (a string, as on the web: a tick-scale id is past what a double holds). Null = the newest.</summary>
    private string? _selectedSweepId;
    private bool _binding;

    /// <summary>Raised with a short status message on load outcomes so the shell can show it.</summary>
    public event Action<string>? StatusChanged;

    public FleetSweepsTab()
    {
        InitializeComponent();
        TimeRangePickerControl.ZoneProvider = ViewerTimeHelper.FleetWideZone;
        /* The web page's default span: one hour, which at the shipped hourly cadence lands on the newest sweep. */
        TimeRangePickerControl.Value = TimeRangeSpec.Relative(TimeSpan.FromHours(1));
    }

    /// <summary>The least height of the four detail tabs under the sweep's header and banners.</summary>
    private const double DetailTabsMinHeight = 130;

    private void PagePart_SizeChanged(object sender, SizeChangedEventArgs e) => SizePage();

    /// <summary>Keeps <see cref="DetailTabsMinHeight"/> under the header, and gives the page its rows' least height when the window is shorter (#12805).</summary>
    private void SizePage()
    {
        DetailRow.MinHeight = Math.Max(160, DetailHeaderPanel.ActualHeight + DetailTabsMinHeight);
        var least = PageGrid.RowDefinitions.Sum(row => row.Height.IsAuto ? row.ActualHeight : row.MinHeight);
        PageGrid.Height = Math.Max(PageScrollViewer.ActualHeight, least);
    }

    /// <summary>Wires the data service.</summary>
    public void Initialize(ViewerDataService dataService) => _dataService = dataService;

    /// <summary>Reloads the timeline, the selected sweep and the worklist (the shell calls this when the tab becomes visible / on the timer).</summary>
    public async Task RefreshAsync()
    {
        /* The store host is asked of the service once per tab, then only by Refresh, never by the timer (#12805). */
        var storeHost = _storeHostAsked ? Task.CompletedTask : LoadStoreHostAsync();
        await LoadTimelineAsync();
        await Task.WhenAll(LoadDetailAsync(), LoadWatchItemsAsync());
        StampIfLoaded();
        await storeHost;
    }

    private bool _storeHostAsked;

    private async Task LoadStoreHostAsync()
    {
        if (_dataService == null)
        {
            return;
        }

        _storeHostAsked = true;
        var gen = _loads.Claim(nameof(LoadStoreHostAsync));
        StoreHost.ShowMessage("Loading...");
        StoreHostView view;
        try
        {
            view = await _dataService.RequestStoreHostAsync();
        }
        catch (ViewerReadOnlyException)
        {
            view = StoreHostView.Only(ViewerDataService.StoreHostNeedsEditText);
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("FleetSweeps", "store host read failed", ex);
            view = StoreHostView.Only(ViewerDataService.StoreHostFailedText);
        }

        if (!_loads.Superseded(nameof(LoadStoreHostAsync), gen))
        {
            StoreHost.Show(view);
        }
    }

    private void StoreHostScroll_PreviewMouseWheel(object sender, System.Windows.Input.MouseWheelEventArgs e) => PageScroll.ForwardWheel(sender, e);

    /// <summary>Each load's last outcome: true once its read put its content on screen, false once a read failed. A load that a newer one
    /// superseded leaves its outcome to that newer load.</summary>
    private bool _timelineLoaded;
    private bool _detailLoaded;
    private bool _watchItemsLoaded;

    /// <summary>Raises "fleet sweeps: refreshed …" when all three loads last finished. Each load reports its own failure, so the stamp
    /// never writes over one, and a load that finishes after a failure replaces the failure line it answers.</summary>
    private void StampIfLoaded()
    {
        if (_timelineLoaded && _detailLoaded && _watchItemsLoaded)
        {
            StatusChanged?.Invoke($"fleet sweeps: refreshed {ViewerTimeHelper.RefreshedStamp()}");
        }
    }

    /// <summary>Reads the timeline into the runs grid and records whether it is on screen.</summary>
    private async Task LoadTimelineAsync()
    {
        if (_dataService == null)
        {
            return;
        }

        var gen = _loads.Claim(nameof(LoadTimelineAsync));
        var timer = new ViewerLoadTimer();
        NoRunsMessage.Visibility = Visibility.Collapsed;
        LoadingMessage.Visibility = Visibility.Visible;
        try
        {
            var (startUtc, endUtc, _) = ViewerTimeRangeWindow.Window(
                TimeRangePickerControl.Value, DateTime.UtcNow, ViewerTimeHelper.FleetWideZone());
            var node = await ViewerServerTab.Timed(timer, "sweep timeline read", _dataService.GetFleetSweepTimelineAsync(startUtc, endUtc));
            if (_loads.Superseded(nameof(LoadTimelineAsync), gen)) return;

            /* The cadence line is display only, from the same alert settings the web page reads; a failed read leaves it blank and never costs the timeline. */
            try
            {
                CadenceIndicator.Text = FleetSweepsRows.CadenceText(await _dataService.GetAlertSettingsAsync());
            }
            catch (Exception)
            {
                CadenceIndicator.Text = "";
            }

            if (_loads.Superseded(nameof(LoadTimelineAsync), gen)) return;

            var rows = FleetSweepsRows.Runs(node);
            _binding = true;
            try
            {
                RunsDataGrid.ItemsSource = rows;
                RunsDataGrid.SelectedItem = rows.FirstOrDefault(r => r.SweepId == _selectedSweepId);
            }
            finally
            {
                _binding = false;
            }

            PerformanceMonitor.Ui.EmptyState.SetMessage(NoRunsMessage, "No sweeps in this span. Widen it, or check that fleet_sweep.enabled is on. The service log says why a sweep was missed.");
            NoRunsMessage.Visibility = rows.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            LastRefreshedIndicator.Text = "Last refreshed " + ViewerTimeHelper.RefreshedStamp();
            _timelineLoaded = true;
        }
        catch (Exception ex)
        {
            /* A load the operator has moved past does not report its failure over the newer load's status. */
            if (_loads.Superseded(nameof(LoadTimelineAsync), gen)) return;

            _timelineLoaded = false;
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Fleet Sweeps", timer, ex, hasRange: true));
        }
        finally
        {
            if (!_loads.Superseded(nameof(LoadTimelineAsync), gen))
            {
                LoadingMessage.Visibility = Visibility.Collapsed;
            }
        }
    }

    /// <summary>Reads the selected sweep into the detail panes and records whether it, or the note that there is none, is on screen.</summary>
    private async Task LoadDetailAsync()
    {
        if (_dataService == null)
        {
            return;
        }

        var gen = _loads.Claim(nameof(LoadDetailAsync));
        var timer = new ViewerLoadTimer();
        try
        {
            long? id = _selectedSweepId is { } s && long.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed) ? parsed : null;
            var detail = await ViewerServerTab.Timed(timer, "sweep detail read", _dataService.GetFleetSweepDetailAsync(id));
            if (_loads.Superseded(nameof(LoadDetailAsync), gen)) return;

            if (detail is null)
            {
                /* Absence is not a fault: no sweep yet (fresh install / engine off), or a selected sweep that retention has pruned. */
                DetailHeaderPanel.Visibility = Visibility.Collapsed;
                DetailTabs.Visibility = Visibility.Collapsed;
                PerformanceMonitor.Ui.EmptyState.SetMessage(NoDetailMessage, (id is null ? "No sweep has been recorded yet." : "Sweep not found.")
                    + " Sweeps appear here once fleet_sweep.enabled is on and the cadence elapses.");
                NoDetailMessage.Visibility = Visibility.Visible;
                _detailLoaded = true;
                return;
            }

            ShowDetail(detail);
            _detailLoaded = true;
        }
        catch (Exception ex)
        {
            /* A load the operator has moved past does not report its failure over the newer load's status. */
            if (_loads.Superseded(nameof(LoadDetailAsync), gen)) return;

            _detailLoaded = false;
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Fleet Sweeps", timer, ex, hasRange: true));
        }
    }

    private void ShowDetail(JsonObject detail)
    {
        var names = _dataService?.SharedNames;
        NoDetailMessage.Visibility = Visibility.Collapsed;
        DetailHeaderPanel.Visibility = Visibility.Visible;
        DetailTabs.Visibility = Visibility.Visible;

        DetailTitle.Text = "Sweep at " + FleetSweepsRows.Local(detail["swept_at"]?.GetValue<string>() ?? "");
        DetailSummary.Text = FleetSweepsRows.DetailSummary(detail);
        MutedBanner.Visibility = FleetSweepsRows.Bool(detail, "alerts_enabled", true) ? Visibility.Collapsed : Visibility.Visible;
        DeadBanner.Visibility = FleetSweepsRows.Bool(detail, "instruments_alive", true) ? Visibility.Collapsed : Visibility.Visible;
        RestartNotice.Visibility = detail["report"] is JsonObject report && FleetSweepsRows.Bool(report, "post_restart_window", false)
            ? Visibility.Visible : Visibility.Collapsed;

        TransitionsDataGrid.ItemsSource = FleetSweepsRows.Transitions(detail, names);
        PerformanceMonitor.Ui.EmptyState.SetMessage(ChangesNote, FleetSweepsRows.ChangesNote(detail));
        /* An empty grid's note stands in its middle. Under rows it stays at the bottom, off them. */
        var noRows = TransitionsDataGrid.Items.Count == 0;
        ChangesNote.HorizontalAlignment = noRows ? HorizontalAlignment.Center : HorizontalAlignment.Stretch;
        ChangesNote.VerticalAlignment = noRows ? VerticalAlignment.Center : VerticalAlignment.Bottom;

        /* The ledger tab shows whenever the sweep carries one (every master-off sweep), empty included: the operator sees what silence cost,
           or that it cost nothing. An alerts-on sweep carries none, because no such check was made. */
        var ledger = FleetSweepsRows.WouldHavePaged(detail, names);
        WouldHavePagedTabItem.Visibility = ledger is null ? Visibility.Collapsed : Visibility.Visible;
        WouldHavePagedDataGrid.ItemsSource = ledger;
        WouldHavePagedEmpty.Visibility = ledger is { Count: 0 } ? Visibility.Visible : Visibility.Collapsed;

        var verdicts = FleetSweepsRows.Verdicts(detail, names);
        VerdictsDataGrid.ItemsSource = verdicts;
        VerdictsEmpty.Visibility = verdicts.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        LivenessText.Text = FleetSweepsRows.Liveness(detail);

        if (DetailTabs.SelectedItem is TabItem { Visibility: Visibility.Collapsed })
        {
            DetailTabs.SelectedIndex = 0;
        }
    }

    /// <summary>Reads the watch items into their grid and records whether they are on screen.</summary>
    private async Task LoadWatchItemsAsync()
    {
        if (_dataService == null)
        {
            return;
        }

        var gen = _loads.Claim(nameof(LoadWatchItemsAsync));
        var timer = new ViewerLoadTimer();
        try
        {
            var closed = ShowClosedCheckBox.IsChecked == true;
            var node = await ViewerServerTab.Timed(timer, "watch items read", _dataService.GetFleetSweepWatchItemsAsync(closed ? "closed" : null));
            if (_loads.Superseded(nameof(LoadWatchItemsAsync), gen)) return;

            var rows = FleetSweepsRows.WatchItems(node, _dataService.SharedNames);
            WatchItemsDataGrid.ItemsSource = rows;
            WatchLabel.Text = closed ? "Closed watch items" : "Open and carried";
            PerformanceMonitor.Ui.EmptyState.SetMessage(NoWatchMessage, closed
                ? "No closed watch items."
                : "No watch items are open or carried.");
            NoWatchMessage.Visibility = rows.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            _watchItemsLoaded = true;
        }
        catch (Exception ex)
        {
            /* A load the operator has moved past does not report its failure over the newer load's status. */
            if (_loads.Superseded(nameof(LoadWatchItemsAsync), gen)) return;

            _watchItemsLoaded = false;
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Fleet Sweeps", timer, ex, hasRange: true));
        }
    }

    private async void TimeRangePicker_RangeChanged(object? sender, TimeRangeChangedEventArgs e)
    {
        if (IsLoaded)
        {
            await LoadTimelineAsync();
            StampIfLoaded();
        }
    }

    private async void RunsDataGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_binding)
        {
            return;
        }

        /* A cleared selection (a refresh that no longer lists the sweep) keeps the id, so the sweep stays on screen; a pick replaces it. */
        if (RunsDataGrid.SelectedItem is FleetSweepRunRow row)
        {
            _selectedSweepId = row.SweepId;
            await LoadDetailAsync();
            StampIfLoaded();
        }
    }

    private async void ShowClosedCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        if (IsLoaded)
        {
            await LoadWatchItemsAsync();
            StampIfLoaded();
        }
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e)
    {
        /* A first open asks inside RefreshAsync, so only a later press asks here. */
        var storeHost = _storeHostAsked ? LoadStoreHostAsync() : Task.CompletedTask;
        await RefreshAsync();
        await storeHost;
    }
}
