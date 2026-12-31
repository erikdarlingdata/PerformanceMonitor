/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Text;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using System.Windows.Controls.Primitives;
using System.ComponentModel;
using System.Windows.Data;
using System.Windows.Threading;
using Microsoft.Data.SqlClient;
using Microsoft.Win32;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using ScottPlot;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    /// <summary>
    /// The range the toolbar picker holds, resolved against the clock now (#5562), so a live range slides. A calendar period is
    /// exempt from the 5-minute floor. When the held range cannot be used yet (a 'since' start in the future) the last window
    /// that resolved is read, or four hours when none has.
    /// </summary>
    private ResolvedTimeRange CurrentRange()
    {
        if (RangePicker.Resolve() is { } resolved)
        {
            _lastResolvedRange = resolved;
            return resolved;
        }

        if (_lastResolvedRange != null)
        {
            return _lastResolvedRange;
        }

        LiteTimeRange.Default.TryResolve(DateTime.UtcNow, GetPickerZone(), out var fallback, out _);
        return fallback!;
    }

    private ResolvedTimeRange? _lastResolvedRange;

    /// <summary>
    /// How often the main collector of the page on screen samples (#5562): the picker shows 'Data here is collected every N
    /// minutes.' when a span holds fewer than 3 samples. The argument is the collector's name (<see cref="CurrentMainCollector"/>),
    /// the answer its actual interval on this server. Set by MainWindow, which owns the schedule. A tab without one shows no note.
    /// </summary>
    private Func<string, TimeSpan?>? _sampleIntervalProvider;
    private bool _sampleNoteWired;

    /// <summary>Hands the tab the way to read a collector's actual interval on this server.</summary>
    public void SetSampleIntervalSource(Func<string, TimeSpan?> provider)
    {
        _sampleIntervalProvider = provider;
        if (!_sampleNoteWired)
        {
            _sampleNoteWired = true;

            /* A tab or sub-tab change moves the page on screen, so the note names that page's collector. */
            AddHandler(System.Windows.Controls.Primitives.Selector.SelectionChangedEvent, new SelectionChangedEventHandler((_, e) =>
            {
                if (e.OriginalSource is TabControl)
                {
                    RefreshRangeNotes();
                }
            }));
        }

        RefreshRangeNotes();
    }

    /// <summary>
    /// The main collector of the sub-tab on screen (<see cref="LiteTimeRange.MainCollectorFor"/>): the top tab's header and,
    /// when that tab holds a sub-tab control, the selected sub-tab's. Never widens the range; <c>null</c> shows no note.
    /// </summary>
    internal string? CurrentMainCollector()
    {
        if (MainTabControl.SelectedItem is not TabItem top)
        {
            return null;
        }

        string? sub = null;
        if (top.Content is DependencyObject content && FindFirstTabControl(content) is { SelectedItem: TabItem selected })
        {
            sub = selected.Header as string;
        }

        return LiteTimeRange.MainCollectorFor(top.Header as string, sub);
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
    /// Points the picker's "Data starts" note at the oldest data the store holds for this server (<see cref="OldestRetainedUtc"/>),
    /// else the archive's retention edge. A window-floor probe cannot supply it: it reads the oldest row inside the asked window,
    /// which for a covered window is the window's own start.
    /// </summary>
    private void ApplyDataStart() =>
        RangePicker.DataStartUtc = _nothingCollected ? null : LiteTimeRange.DataStartFor(OldestRetainedUtc, DateTime.UtcNow);

    /// <summary>Redraws the picker's resolved text and its sample-interval note (a live range slides; the schedule can be edited).</summary>
    private void RefreshRangeNotes()
    {
        ApplyDataStart();
        RangePicker.SampleInterval = CurrentMainCollector() is { } collector ? _sampleIntervalProvider?.Invoke(collector) : null;
        RangePicker.Refresh();
    }

    /// <summary>
    /// Hours back from now that cover the range (#5562): the preset's own hours for a whole-hour rolling range, else the whole
    /// hours from the range's start to now rounded up (at least 1). Readers that carry instants use <see cref="GetCurrentWindowUtc"/>.
    /// </summary>
    private int GetHoursBack() => LiteTimeRange.WindowFor(CurrentRange()).hoursBack;

    /// <summary>
    /// True during a synchronous, programmatic write to the range controls (a display-mode switch, a drill setting Custom), so
    /// the write is not read as the user choosing a range and starts no refresh (#5371). An in-flight refresh is the refresh
    /// coordinator's, not this flag's.
    /// </summary>
    private bool _suppressRangeRefresh;

    /// <summary>
    /// The zone the pickers show and are read in for <paramref name="mode"/>: UTC, this machine's zone, or the tab's own server
    /// clock (<paramref name="tabClock"/>, not the selected tab's). A server with no collected clock keeps the fixed offset the
    /// connect probe read.
    /// </summary>
    internal static TimeZoneInfo PickerZone(TimeDisplayMode mode, ServerClock tabClock) =>
        ServerTimeHelper.DisplayZoneFor(mode, tabClock);

    private TimeZoneInfo GetPickerZone() => PickerZone(ServerTimeHelper.CurrentDisplayMode, _serverClock);

    /// <summary>
    /// The chart axis window as UTC instants (#4766): the custom range when set, else the last <paramref name="hoursBack"/> real
    /// hours ending now (<see cref="TimeWindows.ChartAxis"/>), so a 24 hour preset is 24 hours across a daylight saving change.
    /// The display mode and server clock decide only the tick and hover wording (<see cref="GetPickerZone"/>).
    /// <paramref name="utcNow"/> is a parameter so a test can drive either side of a clock change.
    /// </summary>
    internal static (DateTime Start, DateTime End) GetChartWindow(
        int hoursBack, DateTime? fromUtc, DateTime? toUtc, DateTime utcNow) =>
        TimeWindows.ChartAxis(hoursBack, fromUtc, toUtc, utcNow);

    /// <summary>The chart axis window, as of now.</summary>
    private (DateTime Start, DateTime End) GetChartWindow(int hoursBack, DateTime? fromDate, DateTime? toDate) =>
        GetChartWindow(hoursBack, fromDate, toDate, DateTime.UtcNow);

    /// <summary>
    /// Holds <paramref name="spec"/> on this tab as if the user picked it (used by Apply to All): the picker redraws, and its
    /// RangeChanged handler persists the choice and refreshes. A range this tab cannot use right now is left as it was.
    /// </summary>
    public void SetTimeRange(TimeRangeSpec spec)
    {
        RangePicker.Select(spec);
    }

    private void ApplyTimeRangeToAll_Click(object sender, RoutedEventArgs e)
    {
        /* #5562 M2: a calendar period goes as the instants it names in THIS tab's zone, a fixed range as its held instants. Every
           other tab resolves in its own server's clock in Server mode, so "Today" sent unresolved would be a different day on each
           (#4766 settled that they window on the same period; the Viewer does the same through the same helper). */
        ApplyTimeRangeRequested?.Invoke(TimeRangePresets.ForBroadcast(RangePicker.Value, DateTime.UtcNow, GetPickerZone()));
    }

    /* The _refreshTimer null guard in both handlers below is doing two jobs. It always absorbed the
       events InitializeComponent fires while applying the XAML defaults; since #3479 it is also what
       lets the constructor restore the saved values through these same handlers without persisting
       them back or touching a timer that is not built yet — the timer is constructed AFTER the
       restore, so "timer exists" is exactly "a change is the user's". */

    private void AutoRefreshCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        if (_refreshTimer == null) return;

        if (AutoRefreshCheckBox.IsChecked == true)
        {
            UpdateAutoRefreshInterval();
            _refreshTimer.Start();
        }
        else
        {
            _refreshTimer.Stop();
        }

        PersistAutoRefresh();
    }

    private void AutoRefreshInterval_Changed(object sender, SelectionChangedEventArgs e)
    {
        if (_refreshTimer == null) return;
        UpdateAutoRefreshInterval();
        PersistAutoRefresh();
    }

    private void UpdateAutoRefreshInterval()
    {
        if (AutoRefreshIntervalCombo == null) return;

        _refreshTimer.Interval = TimeSpan.FromSeconds(
            AutoRefreshSecondsForIndex(AutoRefreshIntervalCombo.SelectedIndex));
    }

    /// <summary>
    /// Seconds for each <c>AutoRefreshIntervalCombo</c> index, the one place the combo's items get meaning (#3479). The default
    /// arm is the XAML default (one minute). <c>AutoRefreshMappingTests</c> pins the arm count to the XAML item count.
    /// </summary>
    internal static int AutoRefreshSecondsForIndex(int index) => index switch
    {
        0 => 30,
        1 => 60,
        2 => 300,
        _ => 60
    };

    /// <summary>
    /// The restore direction: a stored seconds value back to a combo index. A value the combo does not offer (a hand-edited
    /// settings.json) lands on the XAML default index, so the combo never comes up blank.
    /// </summary>
    internal static int AutoRefreshIndexForSeconds(int seconds) => seconds switch
    {
        30 => 0,
        60 => 1,
        300 => 2,
        _ => 1
    };

    /// <summary>
    /// #3479: remembers both auto-refresh controls. Sets the App-level statics first, so a second tab opened this session
    /// constructs on them, then one <see cref="App.WriteSetting"/> for both keys, so the file never holds half a preference.
    /// Failure is logged by WriteSetting and never interrupts the refresh.
    /// </summary>
    private void PersistAutoRefresh()
    {
        App.AutoRefreshEnabled = AutoRefreshCheckBox.IsChecked == true;
        App.AutoRefreshIntervalSeconds = AutoRefreshSecondsForIndex(AutoRefreshIntervalCombo.SelectedIndex);

        App.WriteSetting("auto-refresh", root =>
        {
            root["auto_refresh_enabled"] = App.AutoRefreshEnabled;
            root["auto_refresh_interval_seconds"] = App.AutoRefreshIntervalSeconds;
        });
    }

    private async void RefreshDataButton_Click(object sender, RoutedEventArgs e)
    {
        RefreshDataButton.IsEnabled = false;
        try
        {
            /* #11757: the click is the pick, so the load line counts the re-collection the click waits for. */
            StampFirstLoadPick(LoadStarter.Refresh);
            var recollect = ManualRefreshRequested;
            /* Manual refresh loads all sub-tabs of the visible tab, not all 13 tabs */
            await RecollectAlongsideAsync(recollect is null ? null : () => recollect.Invoke(), () => RefreshAllDataAsync(), TabReadsRecollected());
        }
        catch (OperationCanceledException)
        {
            /* #14064: the app is closing and stopped the re-collection, so there is nothing to read again. */
        }
        finally
        {
            RefreshDataButton.IsEnabled = true;
        }
    }

    private async void TimeDisplayMode_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!IsLoaded) return;
        if (TimeDisplayModeBox.SelectedItem is not ComboBoxItem item) return;
        var tag = item.Tag?.ToString();
        var mode = tag switch
        {
            "LocalTime" => TimeDisplayMode.LocalTime,
            "UTC" => TimeDisplayMode.UTC,
            _ => TimeDisplayMode.ServerTime
        };
        if (mode == ServerTimeHelper.CurrentDisplayMode) return;

        _chartHelper.ForgetUserViews(); // #10090: the same data is drawn on another clock, so a saved view is in the old one

        /* The held range is two instants (#4766), so a switch of display zone re-renders the same pair in the new
           zone and parses nothing back: a range in the repeated hour, or one the pickers cannot spell exactly,
           returns to exactly the instants it held. Suppress refreshes while updating pickers to avoid cascading queries. */
        _suppressRangeRefresh = true;
        try
        {
            ServerTimeHelper.CurrentDisplayMode = mode;
            RangePicker.Refresh();
        }
        finally
        {
            _suppressRangeRefresh = false;
        }

        // Refresh every grid so each row's time text (ServerTimeHelper.FormatServerTime / FormatServerClock) is read again in the new mode
        QuerySnapshotsGrid.Items.Refresh();
        QueryStatsGrid.Items.Refresh();
        ProcedureStatsGrid.Items.Refresh();
        QueryStoreGrid.Items.Refresh();
        BlockedProcessReportGrid.Items.Refresh();
        DeadlockGrid.Items.Refresh();
        RunningJobsGrid.Items.Refresh();
        CollectionHealthGrid.Items.Refresh();
        CollectionLogGrid.Items.Refresh();

        // Refresh slicer labels
        ActiveQueriesSlicer.Redraw();
        QueryStatsSlicer.Redraw();
        ProcStatsSlicer.Redraw();
        QueryStoreSlicer.Redraw();
        BlockingSlicer.Redraw();
        DeadlockSlicer.Redraw();

        /* #1831: the chart axes are labelled at render time in the display zone, but nothing
           re-rendered them on a toggle flip — the new mode only showed after the next data cycle,
           which read as "refresh doesn't help" in the field. Re-plot everything, the same full
           refresh a range change does — the Viewer's toggle ends with RefreshActiveInnerTabAsync
           for the same reason. */
        await RefreshAllDataAsync(LoadStarter.Refresh);
    }

    /// <summary>
    /// The picker's choice (a preset, a calendar period, a typed range or a picked day). Remembers it
    /// (<see cref="PersistSelectedTimeRange"/>) and re-reads every grid and chart. A programmatic write that must not refresh sets
    /// <c>_suppressRangeRefresh</c>. An in-flight refresh is the coordinator's to replay (#5371).
    ///
    /// <para>#2640: a typed range is not persisted, because restoring a window that ended two days ago would show an empty chart.</para>
    /// </summary>
    private async void RangePicker_RangeChanged(object? sender, TimeRangeChangedEventArgs e)
    {
        if (_suppressRangeRefresh) return;

        _chartHelper.ForgetUserViews(); // #10090: a new range is not a refresh of the view the user zoomed
        if (!IsLoaded)
        {
            /* #13796: "Apply to All" on a server tab that is not selected. The tab reads the range when it is shown. */
            ShowPickedChoice();
            Refresher.OweTabRead();
            return;
        }

        PersistSelectedTimeRange(e.Spec);

        ShowPickedChoice();
        await RefreshAllDataAsync(LoadStarter.RangePick);
    }

    /// <summary>
    /// Writes the picked range to settings.json under the keys the Settings window writes (<see cref="LiteTimeRange.SettingsFor"/>):
    /// a whole-hour rolling range to <c>default_time_range_hours</c> (older builds read it), any other preset or calendar period
    /// to <c>default_time_range</c>. A typed range writes nothing. Failure is logged by <see cref="App.WriteSetting"/>.
    /// </summary>
    private void PersistSelectedTimeRange(TimeRangeSpec spec)
    {
        var (rangeId, hours) = LiteTimeRange.SettingsFor(spec);
        if (rangeId == null && hours == null)
        {
            return;
        }

        /* The in-memory values too, not only the file: a second server tab opened in this same session reads them in its
           constructor, and a tab that opens on a different range from the one just chosen is the same complaint. */
        App.ApplyDefaultTimeRange(rangeId, hours);

        App.WriteSetting("time range", root => App.WriteDefaultTimeRange(root, rangeId, hours));
    }
}
