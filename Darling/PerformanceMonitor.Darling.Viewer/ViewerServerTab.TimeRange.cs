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
using System.Windows.Threading;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The per-server toolbar's time window, auto-refresh and time-display state. The window is the shared <see cref="TimeRangePicker"/>
/// (#5562) as a <see cref="TimeRangeSpec"/> in this tab's display zone. A fixed range holds naive-UTC instants, so a display-mode
/// switch only redraws the text (#4766). No reach limit on the desktop: long periods go through the retention routers.
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>Guards the range handlers while the picker or the display-mode box is set programmatically (Apply-to-all,
    /// the day drill, the default seed) so one external change drives exactly one reload, not a cascade.</summary>
    private bool _suppressRangeEvents;

    private DispatcherTimer? _autoRefreshTimer;

    /* #8367: the window whose Closed event stops _autoRefreshTimer; see HookHostWindowClosed. */
    private Window? _hostWindow;

    /// <summary>
    /// Raised on "Apply to All": MainWindow broadcasts the range to every other open tab
    /// (<see cref="TimeRangePresets.ForBroadcast"/>). The source tab is carried so the broadcast skips it.
    /// </summary>
    public event Action<ViewerServerTab, TimeRangeSpec>? ApplyTimeRangeRequested;

    /// <summary>
    /// Raised when the user changes the display picker. MainWindow persists the mode to
    /// <see cref="ViewerAppSettings.TimeDisplayMode"/> and syncs the other tabs. The raising tab has already updated
    /// <see cref="ViewerTimeHelper.CurrentDisplayMode"/> and reloaded.
    /// </summary>
    public event Action<TimeDisplayMode>? DisplayModeChanged;

    /// <summary>This server's clock (from <c>server_properties</c>: its time zone id on SQL Server 2022 or later, else
    /// <c>utc_offset_minutes</c>), applied to <see cref="ViewerTimeHelper.ActiveServerClock"/> before this tab renders.
    /// Seeds to the viewer machine's offset until the first read, and is read again on every refresh (#4766).</summary>
    private ServerClock _serverClock =
        ServerClock.FixedOffset((int)TimeZoneInfo.Local.GetUtcOffset(DateTime.UtcNow).TotalMinutes);

    /// <summary>The zone the picker draws and reads typed times in: the current display mode's, on THIS tab's own
    /// server clock rather than the process-wide one another tab may have set last.</summary>
    private TimeZoneInfo TabDisplayZone => ViewerTimeHelper.DisplayZoneFor(ViewerTimeHelper.CurrentDisplayMode, _serverClock);

    /// <summary>The range the toolbar holds (rolling, calendar period, fixed or since).</summary>
    internal TimeRangeSpec HeldRange => RangePicker.Value;

    /// <summary>Preset combo index → hours back, the legacy mapping the preferences file still uses
    /// (<see cref="ViewerTimeRangeWindow.LegacyIndexToHours"/>). Index 5 (the old Custom slot) and any stray value fall to
    /// the viewer's historical 24-hour default. Pure + static so the mapping is unit-testable.</summary>
    internal static int TimeRangeIndexToHours(int index) => ViewerTimeRangeWindow.LegacyIndexToHours(index);

    /// <summary>Wires the picker to this tab: its display zone and the range it starts on (the persisted default).
    /// Called from the constructor after <c>InitializeComponent</c>.</summary>
    private void InitializeRangePicker(ViewerPreferences preferences)
    {
        RangePicker.ZoneProvider = () => TabDisplayZone;
        RangePicker.Value = ViewerTimeRangeWindow.DefaultFor(preferences);
    }

    /// <summary>The picker raised a pick (preset, period, typed text or calendar): reload the active inner tab, which
    /// reads the new window through <see cref="GetWindowUtc"/>.</summary>
    private async void RangePicker_RangeChanged(object? sender, TimeRangeChangedEventArgs e)
    {
        if (!IsLoaded || _suppressRangeEvents)
        {
            return;
        }

        _chartHelper.ForgetUserViews(); // #10090: a new range is not a refresh of the view the user zoomed

        /* #8549: a read can take half a minute (Query Store by Duration over 30 days), and a pick made while a refresh is reading is only
           queued. The status line names the range that loads. */
        StatusChanged?.Invoke(ViewerRangeRefreshStatus.Loading(_server.DisplayName, e.Spec));
        /* A PostgreSQL tab draws section by section, so a load for the old range is cancelled and draws nothing more. */
        if (_server.IsPostgres)
        {
            _loadPass?.Cancel();
            _pgActivityPass?.Cancel();
        }

        ShowPickedChoice();
        await RefreshActiveInnerTabAsync();
    }

    /// <summary>Wires the auto-refresh timer (default 1 minute, matching the old fixed 60-second cadence)
    /// and starts it when the toolbar's checkbox is checked. Called from the constructor.</summary>
    private void InitializeAutoRefreshTimer()
    {
        _autoRefreshTimer = new DispatcherTimer();
        UpdateAutoRefreshInterval();
        _autoRefreshTimer.Tick += OnAutoRefreshTick;
        if (AutoRefreshCheckBox.IsChecked == true)
        {
            _autoRefreshTimer.Start();
        }

        /* #8367: a DispatcherTimer is rooted by its dispatcher, so a tab whose window has closed would otherwise keep ticking on
           that thread for the life of the process. Unloaded cannot tell that apart from a tab switch (a TabControl unloads the
           tab it switches away from, and the tab stays in its window), so the window's own Closed event is what stops it. */
        Loaded += HookHostWindowClosed;
        /* A rebuild of the layout hides the tab for a moment, so the check waits until that has ended. */
        IsVisibleChanged += (_, _) => _ = Dispatcher.InvokeAsync(OnShownOrHidden);
    }

    /* #13891: the tab was left and nothing has asked for a load since. A refresh that is between two reads then starts no load. */
    private bool _left;
    private bool _stoppedLoad;

    /// <summary>The page went to the tray between its trigger and its load. The load is then due on the return, and none starts now.</summary>
    internal bool OweWhileLeft() => _left && (_stoppedLoad = true);

    /// <summary>#13891: the tab is on screen again and hiding it stopped a load. A selection of the tab does not raise this, since the shell loads the
    /// tab then. A window that comes back from the tray does.</summary>
    internal event Action? StoppedLoadDue;

    private void OnShownOrHidden()
    {
        if (IsVisible)
        {
            _left = false;
            if (_stoppedLoad)
            {
                _stoppedLoad = false;
                StoppedLoadDue?.Invoke();
            }

            return;
        }

        _left = true;
        _stoppedLoad |= _refreshRequested || _loadPass is not null || _pgActivityPass is not null;
        _refreshRequested = false;
        _loadPass?.Cancel();
        _pgActivityPass?.Cancel();
    }

    /* #8367: Loaded fires again on every switch back to this tab, so the window is hooked once; a tab that moves to another
       window lets go of the first. */
    private void HookHostWindowClosed(object sender, RoutedEventArgs e)
    {
        var window = Window.GetWindow(this);
        if (window is null || ReferenceEquals(window, _hostWindow)) return;
        if (_hostWindow is not null) _hostWindow.Closed -= HostWindow_Closed;
        _hostWindow = window;
        window.Closed += HostWindow_Closed;
    }

    private void HostWindow_Closed(object? sender, EventArgs e) => _autoRefreshTimer?.Stop();

    private async void OnAutoRefreshTick(object? sender, EventArgs e) => await AutoRefreshTickAsync();

    /// <summary>
    /// The auto-refresh tick (#8810). A poll: while a load is running it starts and queues nothing, because a queued
    /// tick would rerun the whole load the moment the first ended. Lite does the same in <c>RefreshCoordinator.PollAsync</c> (#5371).
    /// </summary>
    internal Task AutoRefreshTickAsync()
    {
        /* Only the VISIBLE server tab auto-refreshes (the viewer's visible-only rule); a background tab's
           timer no-ops until the user switches to it, at which point MainWindow reloads it on activation. */
        if (!IsVisible || _refreshInFlight)
        {
            return Task.CompletedTask;
        }

        return RefreshActiveInnerTabAsync();
    }


    // ── Window computation ───────────────────────────────────────────────────────────

    /// <summary>
    /// The current window as naive-UTC bounds for every inner-tab load. A live range ends now and slides on each call. A
    /// sub-hour span passes through unchanged: the reads take two instants and size buckets in minutes.
    /// </summary>
    private (DateTime startUtc, DateTime endUtc) GetWindowUtc()
    {
        var (startUtc, endUtc, _) = ViewerTimeRangeWindow.Window(RangePicker.Value, DateTime.UtcNow, TabDisplayZone);
        return (startUtc, endUtc);
    }

    /// <summary><see cref="GetWindowUtc"/> plus the clock the duration trends' tier decision measures against (#5725): the window's own
    /// end for a live range (one clock read serves both), null for a fixed or finished range
    /// (<see cref="ViewerTimeRangeWindow.TierNowUtc"/>).</summary>
    private (DateTime startUtc, DateTime endUtc, DateTime? tierNowUtc) GetWindowUtcWithTierClock()
    {
        var (startUtc, endUtc, isLive) = ViewerTimeRangeWindow.Window(RangePicker.Value, DateTime.UtcNow, TabDisplayZone);
        return (startUtc, endUtc, ViewerTimeRangeWindow.TierNowUtc(isLive, endUtc));
    }

    /// <summary>True when the window ends in the past (a fixed range, or a calendar period that has finished), so a read
    /// that is start-only server-side must bound its end itself (the CPU chart). A window that slides with now is not.</summary>
    private bool IsCustomRange => !ViewerTimeRangeWindow.Window(RangePicker.Value, DateTime.UtcNow, TabDisplayZone).IsLive;

    /// <summary>Hours-back for the reads that take an integer window: the window's span rounded up to whole hours, at
    /// least one (<see cref="ViewerTimeRangeWindow.HoursBack"/>).</summary>
    private int GetWindowHoursBack()
    {
        var (startUtc, endUtc) = GetWindowUtc();
        return ViewerTimeRangeWindow.HoursBack(startUtc, endUtc);
    }

    /// <summary>The window's two bounds for the Overview lanes, ALWAYS as the explicit pair: the lanes then plot exactly the
    /// window (a 15-minute or a calendar-period window is not rounded to whole hours back from now).</summary>
    private (DateTime? fromUtc, DateTime? toUtc) GetOverviewCustomRange()
    {
        var (startUtc, endUtc) = GetWindowUtc();
        return (startUtc, endUtc);
    }

    /// <summary>The collector schedule rows this tab resolves cadences from: the picker's "collected every N minutes" note and the
    /// panel notes that say how often a collector runs share one read every five minutes.</summary>
    private ViewerScheduleOverridesCache _scheduleOverrides = null!;

    /// <summary>Redraws the picker's resolved text from the clock, the zone and the notes. Run when the display zone moved
    /// and on every refresh, so a range that slides with now shows the window it is reading.</summary>
    private void RefreshRangePicker() => RangePicker.Refresh();

    /// <summary>The main collector of the page on screen: the inner tab's header and, when that tab holds a sub-tab control, the
    /// selected sub-tab's (<see cref="ViewerTimeRangeWindow.MainCollectorFor(string?, string?)"/>). Never widens the range.</summary>
    private string? CurrentMainCollector()
    {
        if (InnerTabs?.SelectedItem is not TabItem top)
        {
            return null;
        }

        string? sub = null;
        if (top.Content is DependencyObject content && FindFirstTabControl(content) is { SelectedItem: TabItem selected })
        {
            sub = selected.Header as string;
        }

        return ViewerTimeRangeWindow.MainCollectorFor(top.Header as string, sub);
    }

    private static TabControl? FindFirstTabControl(DependencyObject parent)
    {
        foreach (var child in LogicalTreeHelper.GetChildren(parent))
        {
            if (child is TabControl tabs)
            {
                return tabs;
            }

            if (child is DependencyObject next && FindFirstTabControl(next) is { } found)
            {
                return found;
            }
        }

        return null;
    }

    /// <summary>
    /// Sets the picker's "collected every N minutes" note (#5562) from the on-screen tab's main collector and its actual
    /// interval on this server. A failed read leaves the shipped default. A tab with no main collector shows no note.
    /// </summary>
    private async Task UpdateSampleIntervalAsync()
    {
        try
        {
            var collector = CurrentMainCollector();
            var overrides = collector is not null ? await _scheduleOverrides.GetAsync() : null;

            RangePicker.SampleInterval = ViewerTimeRangeWindow.SampleIntervalFor(collector, _server.ServerId, overrides);
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("ViewerServerTab", $"time range note failed | {ex.GetType().Name}: {ex.Message}");
        }
    }

    private async void RefreshDataButton_Click(object sender, RoutedEventArgs e)
    {
        RefreshDataButton.IsEnabled = false;
        _alertReadsAsked = false; // #12805: the automatic refresh leaves it set
        try
        {
            await RefreshActiveInnerTabAsync();
        }
        finally
        {
            RefreshDataButton.IsEnabled = true;
        }
    }

    private void AutoRefreshCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        if (_autoRefreshTimer == null)
        {
            return;
        }

        if (AutoRefreshCheckBox.IsChecked == true)
        {
            UpdateAutoRefreshInterval();
            _autoRefreshTimer.Start();
        }
        else
        {
            _autoRefreshTimer.Stop();
        }
    }

    private void AutoRefreshInterval_Changed(object sender, SelectionChangedEventArgs e)
    {
        if (_autoRefreshTimer == null)
        {
            return;
        }

        UpdateAutoRefreshInterval();
    }

    private void UpdateAutoRefreshInterval()
    {
        if (_autoRefreshTimer == null || AutoRefreshIntervalCombo == null)
        {
            return;
        }

        _autoRefreshTimer.Interval = AutoRefreshIntervalCombo.SelectedIndex switch
        {
            0 => TimeSpan.FromSeconds(30),
            1 => TimeSpan.FromMinutes(1),
            2 => TimeSpan.FromMinutes(5),
            _ => TimeSpan.FromMinutes(1),
        };
    }


    private void ApplyTimeRangeToAll_Click(object sender, RoutedEventArgs e)
    {
        /* A calendar period goes as the instants it names in THIS tab's zone, a fixed range as its held instants: every
           other tab draws them in its own server's zone, so all of them window on the same period (#4766, #5562). */
        ApplyTimeRangeRequested?.Invoke(this, TimeRangePresets.ForBroadcast(RangePicker.Value, DateTime.UtcNow, TabDisplayZone));
    }

    // ── Time-display mode (Server / Local / UTC) ─────────────────────────────────────

    /// <summary>Maps a picker item's Tag to the mode; unknown/absent falls to Server-time (Lite's default).</summary>
    private static TimeDisplayMode ParseDisplayMode(string? tag) => tag switch
    {
        "LocalTime" => TimeDisplayMode.LocalTime,
        "UTC" => TimeDisplayMode.UTC,
        _ => TimeDisplayMode.ServerTime,
    };

    /// <summary>
    /// Reads this server's clock from <c>server_properties</c> before each render, so the visible tab uses its own
    /// server's clock. Read every time so a zone change or an upgrade that reports a zone id is picked up (#4766).
    /// A failure or an empty read keeps the current clock.
    /// </summary>
    internal async Task RefreshServerClockAsync()
    {
        try
        {
            if (_server.IsPostgres)
            {
                await RefreshPgServerClockAsync();
            }
            else
            {
                var clock = await _dataService.GetServerClockAsync(_server.ServerId);
                if (clock is not null)
                {
                    _serverClock = clock;
                }
            }
        }
        catch
        {
            /* No collected offset yet (or a read hiccup): keep the clock the tab already has so Server mode
               degrades gracefully to ~Local until server_properties.utc_offset_minutes is populated. */
        }

        /* The picker draws the held range in this tab's zone, and the clock is what may just have changed it (the
           first read after a range was applied from another tab, or a server that moved zone), so draw it again. A
           range that slides with now is redrawn from the clock too (#4766, #5562). */
        RefreshRangePicker();
    }

    private DateTime? _serverDataStartUtc;

    /// <summary>When the server was first collected (#7386), the start the charts' X axis may not go before. The picker's
    /// "Data starts" note names it too, or an older hourly row (<see cref="ViewerDataService.GetPickerDataStartAsync"/>, #13313): the note
    /// previews whatever range a reader types, so it takes the server's oldest row, not the
    /// floor a surface's window probe found (a probe is bounded to the window it was asked about, which for a covered window
    /// is the window's own start). Null until the first read, or when the server has no row yet, and then the note is hidden.</summary>
    internal DateTime? ServerDataStartUtc
    {
        get => _serverDataStartUtc;
        set
        {
            _serverDataStartUtc = value;
            RangePicker.DataStartUtc = value;
        }
    }

    private DateTime _serverDataStartReadUtc = DateTime.MinValue;

    /// <summary>How long a read of the server's data start stands. The start only moves later, when old rows are purged, so the
    /// charts re-read it with the normal refresh at most this often, not once per chart.</summary>
    internal static readonly TimeSpan ServerDataStartMaxAge = TimeSpan.FromMinutes(10);

    /// <summary>The running read of the picker's data start, which no load waits for. It never faults.</summary>
    internal Task PickerDataStartRead { get; private set; } = Task.CompletedTask;

    /// <summary>Test seam: stands in for the read of the picker's data start. It is given the server's own start.</summary>
    internal Func<DateTime?, Task<DateTime?>>? PickerDataStartReadOverride { get; set; }

    /// <summary>Reads the server's data start for the charts (#7386), one read for the whole tab, at most once per
    /// <see cref="ServerDataStartMaxAge"/>. A failed read drops the start (null means the axis stays as picked), the same as Lite, and the next refresh reads again.</summary>
    internal async Task RefreshServerDataStartAsync()
    {
        if (DateTime.UtcNow - _serverDataStartReadUtc < ServerDataStartMaxAge)
        {
            if (_pickerDataStartCancelled)
            {
                StartPickerDataStartRead(_serverDataStartUtc);
            }

            return;
        }

        DateTime? start;
        try
        {
            start = await _dataService.GetServerDataStartAsync(_server.ServerId, _server.IsPostgres);
        }
        catch
        {
            /* The start only trims empty width off a chart. A read that failed makes no claim, so the charts fall back to the
               picked range (as Lite does) rather than trust a start the failed read could not confirm. The read time stays
               old, so the next refresh tries again. */
            _pickerDataStartGeneration++;
            ServerDataStartUtc = null;
            OverviewLanes.ServerDataStartUtc = null;
            return;
        }

        /* Not through the property: an older hourly row may be stored, so the picker keeps its note until its own read answers. */
        _serverDataStartUtc = start;
        OverviewLanes.ServerDataStartUtc = start;
        _serverDataStartReadUtc = DateTime.UtcNow;
        StartPickerDataStartRead(start);
    }

    /* Counts the picker's reads, so one that ends after a newer read, a failed refresh or the tab's close writes nothing. */
    private int _pickerDataStartGeneration;
    private bool _pickerDataStartCancelled;
    private bool _pickerDataStartClosed;

    private void StartPickerDataStartRead(DateTime? start)
    {
        if (_pickerDataStartClosed)
        {
            return;
        }

        var generation = ++_pickerDataStartGeneration;
        _pickerDataStartCancelled = false;
        if (_server.IsPostgres)
        {
            RangePicker.DataStartUtc = start;
            return;
        }

        PickerDataStartRead = ReadPickerDataStartAsync(start, generation);
    }

    private async Task ReadPickerDataStartAsync(DateTime? start, int generation)
    {
        DateTime? pickerStart = null;
        try
        {
            /* It runs beside the charts' reads, so it takes the deadline of a full fan-out. */
            using var fanOut = ViewerReadFanOut.Of(ViewerReadFanOut.MaxConcurrentReads);
            pickerStart = await (PickerDataStartReadOverride?.Invoke(start)
                ?? _dataService.GetPickerDataStartAsync(_server.ServerId, _server.IsPostgres, start));
        }
        catch (OperationCanceledException)
        {
            _pickerDataStartCancelled |= generation == _pickerDataStartGeneration;
            return;
        }
        catch (Exception ex)
        {
            /* The note is left out, because an older row may be stored. The next read waits its turn, so a read that times out does not
               run at every refresh. */
            ViewerLogger.Warn("Viewer", $"the picker's data start read failed: {ex.Message}");
        }

        if (generation == _pickerDataStartGeneration)
        {
            RangePicker.DataStartUtc = pickerStart;
        }
    }

    /// <summary>Called when the tab closes: a picker read that is still out writes nothing, and none starts.</summary>
    private void DisposePickerDataStartRead()
    {
        _pickerDataStartClosed = true;
        _pickerDataStartGeneration++;
    }

    /// <summary>The X axis start of a time chart over [start, end] (#7386), in the charts' OLE automation dates.</summary>
    internal double ChartXStart(double startOa, double endOa) => ChartAxisStart.XStart(startOa, endOa, ServerDataStartUtc);

    /// <summary><see cref="ChartXStart(double, double)"/> for a window held as instants.</summary>
    internal double ChartXStart(DateTime startUtc, DateTime endUtc) => ChartXStart(startUtc.ToOADate(), endUtc.ToOADate());

    /// <summary>The X axis start of a chart whose series are already on <paramref name="plot"/> (#7386): never later than the earliest
    /// point it drew, whichever relation fed it (an hourly tier, a collector with its own retention), so no plotted point is hidden.</summary>
    internal double ChartXStart(ScottPlot.Plot plot, double startOa, double endOa) => ChartAxisStart.XStart(startOa, endOa, ServerDataStartUtc, plot);

    /// <summary><see cref="ChartXStart(ScottPlot.Plot, double, double)"/> for a window held as instants.</summary>
    internal double ChartXStart(ScottPlot.Plot plot, DateTime startUtc, DateTime endUtc) => ChartXStart(plot, startUtc.ToOADate(), endUtc.ToOADate());

    /// <summary>For a chart a shared renderer drew with the axis start it was given up front: moves the left edge back when the
    /// renderer plotted a point older than that start (#7386), and refreshes the chart.</summary>
    internal void KeepPlottedInView(ScottPlot.WPF.WpfPlot chart, DateTime startUtc, DateTime endUtc)
    {
        if (ChartAxisStart.WidenToPlotted(chart.Plot, startUtc.ToOADate(), endUtc.ToOADate(), ServerDataStartUtc))
        {
            chart.Refresh();
        }
    }

    /// <summary>Pushes this tab's server clock onto the process-wide helper. Called before every render so
    /// the visible tab (only it renders) drives the conversions with its own server's clock.</summary>
    internal void ApplyServerClockToHelper() => ViewerTimeHelper.ActiveServerClock = _serverClock;

    /// <summary>
    /// The display picker changed: applies this tab's clock, sets the global mode, redraws the custom range in the new
    /// zone (same instants), raises <see cref="DisplayModeChanged"/> and reloads the visible tab. No-op while
    /// loading, suppressed or unchanged.
    /// </summary>
    private async void TimeDisplayMode_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!IsLoaded || _suppressRangeEvents)
        {
            return;
        }
        if (TimeDisplayModeBox.SelectedItem is not ComboBoxItem item)
        {
            return;
        }

        var mode = ParseDisplayMode(item.Tag?.ToString());
        if (mode == ViewerTimeHelper.CurrentDisplayMode)
        {
            return;
        }

        _chartHelper.ForgetUserViews(); // #10090: the same data is drawn on another clock, so a saved view is in the old one

        /* Server-mode conversions (and the picker drawing below) need this server's clock. */
        await RefreshServerClockAsync();
        ApplyServerClockToHelper();

        /* The same held instants stay selected across the switch: only the text the pickers show changes, so
           nothing is parsed back and a range that crosses a daylight saving change returns to the instants it
           had (#4766). Suppress range events while drawing them so this drives exactly one reload (below), not
           a cascade. */
        _suppressRangeEvents = true;
        try
        {
            ViewerTimeHelper.CurrentDisplayMode = mode;
            RefreshRangePicker();
        }
        finally
        {
            _suppressRangeEvents = false;
        }

        DisplayModeChanged?.Invoke(mode);
        await RefreshActiveInnerTabAsync();
    }

    /// <summary>
    /// Sets the display-mode picker without raising a change, so MainWindow can sync every open tab and seed the
    /// persisted mode on construction. Drives no reload or persist.
    /// </summary>
    public void SetDisplayModeSelection(TimeDisplayMode mode)
    {
        if (TimeDisplayModeBox is null)
        {
            return;
        }

        var tag = mode.ToString();
        _suppressRangeEvents = true;
        try
        {
            foreach (var candidate in TimeDisplayModeBox.Items)
            {
                if (candidate is ComboBoxItem item && item.Tag?.ToString() == tag)
                {
                    TimeDisplayModeBox.SelectedItem = item;
                    break;
                }
            }

            /* The mode is process-wide, so a range this tab holds is drawn in the new mode's zone here too,
               not left showing the old mode's text until the tab reloads (#4766). The picker reads the zone from
               ViewerTimeHelper.CurrentDisplayMode, which the caller has already set to this mode. */
            RefreshRangePicker();
        }
        finally
        {
            _suppressRangeEvents = false;
        }
    }

    /// <summary>
    /// Applies a range chosen on another tab ("Apply to All"). The spec already holds fixed instants where it must
    /// (<see cref="TimeRangePresets.ForBroadcast"/>), and this tab draws it in its own zone (#4766). The picker is set under
    /// the suppress guard so the copy cascades no reloads. The visible tab reloads once. A hidden tab holds the range
    /// until selected, so it never sets its server's clock on <see cref="ViewerTimeHelper"/> while another tab is on screen.
    /// </summary>
    public void ApplyExternalTimeRange(TimeRangeSpec range)
    {
        _chartHelper.ForgetUserViews(); // #10090
        _suppressRangeEvents = true;
        try
        {
            RangePicker.Value = range;
        }
        finally
        {
            _suppressRangeEvents = false;
        }

        /* Apply to All calls this on every open tab, hidden ones too. A reload writes this server's clock onto the
           process-wide ViewerTimeHelper, so a hidden tab reloading here would leave ITS clock on the visible tab's
           hover and ticks (the last one to finish wins). Only the visible tab reloads; a hidden one reloads when it
           is selected (MainWindow's tab switch), and shows the range it now holds then. Same rule as
           OnAutoRefreshTick (#4766). */
        if (IsVisible)
        {
            ShowPickedChoice();
            _ = RefreshActiveInnerTabAsync();
        }
    }

    /// <summary>
    /// Scopes the toolbar to an explicit naive-UTC <c>[from, to)</c> window for the Performance Calendar day drill. Holds
    /// it as a fixed range drawn in the display zone, so <see cref="GetWindowUtc"/> returns exactly that window.
    /// Runs under <see cref="_suppressRangeEvents"/>: no reload, the caller loads the target tab. Like
    /// <see cref="ApplyExternalTimeRange"/> without the reload. The caller selects its tab and then calls <see cref="ShowPickedChoice"/>,
    /// because the tab can be on screen already (#13885).
    /// </summary>
    internal void SetToolbarWindowUtc(DateTime fromUtc, DateTime toUtc)
    {
        _chartHelper.ForgetUserViews(); // #10090
        _suppressRangeEvents = true;
        try
        {
            RangePicker.Value = TimeRangeSpec.FixedRange(fromUtc, toUtc);
        }
        finally
        {
            _suppressRangeEvents = false;
        }
    }
}
