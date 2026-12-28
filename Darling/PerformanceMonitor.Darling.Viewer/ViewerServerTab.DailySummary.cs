/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Daily Summary inner tab: a month heatmap of daily health (<see cref="PerformanceCalendar"/>) with a day-detail panel.
/// Drill buttons (<see cref="DailyCalendar_DayDrillRequested"/>) scope the toolbar to that day and jump to the target grid.
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>
    /// Entry point from LoadInnerTabAsync (index 14) and the auto-refresh loop: (re)load the calendar's
    /// currently displayed month. LoadInnerTabAsync owns this path's try/catch.
    /// </summary>
    private async Task LoadDailySummaryAsync(ViewerLoadTimer? timer = null)
    {
        await LoadCalendarMonthAsync(DailyCalendar.DisplayMonth, timer);
    }

    /// <summary>What the calendar says when the read of its month failed.</summary>
    internal const string MonthNotLoadedText = "This month did not load. The status bar says why.";

    /// <summary>
    /// Loads a month's daily summaries into the Performance Calendar. Days with no collection are absent, and the
    /// calendar renders them No-Data grey.
    /// </summary>
    private async Task LoadCalendarMonthAsync(DateTime month, ViewerLoadTimer? timer = null)
    {
        var gen = _loads.Claim(nameof(LoadCalendarMonthAsync));
        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await ReadAndDrawCalendarMonthAsync(month, gen, timer);
        }
        catch (Exception ex) when (_loads.Superseded(nameof(LoadCalendarMonthAsync), gen))
        {
            _ = ViewerRefreshFailure.Report($"{_server.DisplayName}: Daily Summary", null, clock.ElapsedMilliseconds, ex);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !ViewerReadScope.Current.IsCancellationRequested)
        {
            /* #13806: the days on screen are of the month before. */
            DailyCalendar.Days = [];
            DailyCalendar.ReadFailure = MonthNotLoadedText;
            throw;
        }
        finally
        {
            if (!_loads.Superseded(nameof(LoadCalendarMonthAsync), gen))
            {
                DailyCalendar.IsLoading = false; // #8647: the read returned, with rows or without
            }
        }
    }

    private async Task ReadAndDrawCalendarMonthAsync(DateTime month, int gen, ViewerLoadTimer? timer)
    {
        var start = new DateTime(month.Year, month.Month, 1);
        var end = start.AddMonths(1);

        /* #8549: the one store read is booked by name, and the calendar's cell build is a client step, so a slow Daily Summary says which it was. */
        var rows = await Timed(timer, "daily summary read", _dataService.GetDailySummaryRangeAsync(_server.ServerId, start, end));

        /* #12805: a day with no row before this horizon reads as purged in the day detail. */
        var horizonRead = await Timed(timer, "retention horizon read", _dataService.ReadRetentionHorizonAsync(System.Threading.CancellationToken.None));
        if (_loads.Superseded(nameof(LoadCalendarMonthAsync), gen))
        {
            return;
        }

        DailyCalendar.RetentionHorizon = horizonRead;
        DailyCalendar.ServerName = _server.DisplayName;
        DailyCalendar.CsvSeparator = ViewerExportSettings.CsvSeparator;

        ClientStep(timer, "calendar days build", () => DailyCalendar.Days = rows.Select(r => new PerformanceCalendarDay
        {
            Date = r.SummaryDate.Date,
            Band = r.HealthBand,
            Tooltip = $"{r.SummaryDate:MMM d, yyyy} - {r.OverallHealth}{Environment.NewLine}{r.SignalsTooltip}",
            Signals = r.ToSignals(),
            TopWaitType = r.TopWaitType,
            TotalWaitSeconds = r.TotalWaitTimeSec,
            UniqueQueries = r.UniqueQueries,
            PeakBlockMs = r.MaxBlockDurationMs,
            Purged = r.DataState == DailySummaryDataState.Purged,
            PastHorizon = r.DataState == DailySummaryDataState.PastHorizon,
            DataNote = r.RetentionHorizon is { } horizon ? DailySummaryRetention.Note(r.DataState, horizon, r.SignalSourcesPresent, r.Watch) : null,
            ShortDataNote = DailySummaryRetention.ShortNote(r.DataState, r.Watch),
            WatchSentence = r.Watch?.Sentence,
        }).ToList());
        DailyCalendar.ReadFailure = null;
    }

    private async void DailyCalendar_MonthChanged(object? sender, PerformanceCalendarMonthEventArgs e)
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await LoadCalendarMonthAsync(e.Month);
        }
        catch (Exception ex)
        {
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: Daily Summary", null, clock.ElapsedMilliseconds, ex));
        }
    }

    private async void DailySummaryRefresh_Click(object sender, RoutedEventArgs e)
    {
        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await LoadCalendarMonthAsync(DailyCalendar.DisplayMonth);
        }
        catch (Exception ex)
        {
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: Daily Summary", null, clock.ElapsedMilliseconds, ex));
        }
    }

    /// <summary>
    /// A day-detail drill button: scopes the toolbar to the day's [00:00, next-day 00:00) UTC window and loads the target tab.
    /// The tab switch runs under <see cref="_suppressDrillDownAutoRefresh"/> so the auto-refresh does not race the targeted read.
    /// </summary>
    private async void DailyCalendar_DayDrillRequested(object? sender, PerformanceCalendarDrillEventArgs e)
    {
        var timer = new ViewerLoadTimer();
        try
        {
            var (startUtc, endUtc) = DailyHealthBandCalculator.DayWindowUtc(e.Date);

            // Server-mode picker conversion needs this server's offset applied (cached; a no-op once loaded).
            await RefreshServerClockAsync();
            ApplyServerClockToHelper();

            // Scope the toolbar to the whole day so the grid the user lands on — and anywhere they navigate
            // next — stays on that day. Suppressed so it drives no reload of its own; we load the target below.
            SetToolbarWindowUtc(startUtc, endUtc);

            _suppressDrillDownAutoRefresh = true;
            try
            {
                switch (e.Target)
                {
                    case DayDrillTarget.Deadlocks:
                        InnerTabs.SelectedIndex = BlockingInnerTabIndex;
                        BlockingSubTabs.SelectedIndex = DeadlocksSubTabIndex;
                        break;
                    case DayDrillTarget.Blocking:
                        InnerTabs.SelectedIndex = BlockingInnerTabIndex;
                        BlockingSubTabs.SelectedIndex = BlockedProcessReportsSubTabIndex;
                        break;
                    case DayDrillTarget.TopQueries:
                        InnerTabs.SelectedIndex = QueriesInnerTabIndex;
                        QueriesSubTabControl.SelectedIndex = TopQueriesSubTabIndex;
                        break;
                }
            }
            finally
            {
                _suppressDrillDownAutoRefresh = false;
            }

            ShowPickedChoice();
            switch (e.Target)
            {
                case DayDrillTarget.Deadlocks:
                    await LoadDeadlocksAsync(startUtc, endUtc, timer);
                    break;
                case DayDrillTarget.Blocking:
                    await LoadBlockedProcessReportsAsync(startUtc, endUtc, timer);
                    break;
                case DayDrillTarget.TopQueries:
                    await LoadTopQueriesAsync(startUtc, endUtc, timer);
                    break;
            }
        }
        catch (Exception ex)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report($"{_server.DisplayName}: Daily Summary", timer, ex));
        }
    }
}
