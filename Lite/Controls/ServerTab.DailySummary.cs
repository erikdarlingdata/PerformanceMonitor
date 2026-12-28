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
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    /// <summary>
    /// Loads a month's daily summaries into the Performance Calendar, one banded cell per collected day. Days with no collection
    /// are absent (No-Data grey). Each day carries its signals and key metrics for the day-detail panel. The DuckDB read runs off
    /// the UI thread.
    /// </summary>
    private async Task<string?> LoadCalendarMonthAsync(DateTime month)
    {
        var gen = _loads.Claim(nameof(LoadCalendarMonthAsync));
        try
        {
            var start = new DateTime(month.Year, month.Month, 1);
            var end = start.AddMonths(1);

            var zone = GetPickerZone();
            var rows = await StripReadAsync("DailyCalendar", start, () => Task.Run(() => _dataService.GetDailySummaryRangeAsync(_serverId, start, end,
                formatTime: t => DisplayZone.Format(t, zone, "yyyy-MM-dd HH:mm:ss"))));
            if (_loads.Superseded(nameof(LoadCalendarMonthAsync), gen)) return DailyCalendar.ReadFailure;

            /* #12805: a day with no row before this horizon reads as purged in the day detail. */
            DailyCalendar.RetentionHorizon = _dataService.GetDailySummaryHorizon();
            DailyCalendar.ServerName = _server.DisplayName;
            DailyCalendar.CsvSeparator = App.CsvSeparator;
            DailyCalendar.Days = rows.Select(r => new PerformanceCalendarDay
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
            }).ToList();
            DailyCalendar.ReadFailure = null;
            SayPickOutcome(DailySummaryTabIndex, null);
            return null;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            var failure = LogReadFailure("the daily summary", ex);
            /* A newer month owns the calendar and speaks for it. */
            if (_loads.Superseded(nameof(LoadCalendarMonthAsync), gen)) return DailyCalendar.ReadFailure;
            DailyCalendar.Days = [];
            return DailyCalendar.ReadFailure = failure;
        }
        finally
        {
            /* #8647: the read returned, with rows or without; the month is no longer "Loading...". A newer month still is (#13502). */
            if (!_loads.Superseded(nameof(LoadCalendarMonthAsync), gen))
                DailyCalendar.IsLoading = false;
        }
    }

    private async void DailyCalendar_MonthChanged(object? sender, PerformanceCalendarMonthEventArgs e)
        => SayPickOutcome(DailySummaryTabIndex, await LoadCalendarMonthAsync(e.Month));

    private async void DailySummaryRefresh_Click(object sender, RoutedEventArgs e)
        => SayPickOutcome(DailySummaryTabIndex, await LoadCalendarMonthAsync(DailyCalendar.DisplayMonth));

    /// <summary>
    /// A day-detail drill button (View Deadlocks, Blocking, Top Queries): scopes the toolbar to the clicked day's
    /// [00:00, next-day 00:00) window, jumps to the target tab under <see cref="_suppressActiveQueriesAutoRefresh"/> (so the
    /// tab-switch auto-refresh does not race the targeted read), and loads it, as the per-chart drills do
    /// (<see cref="SetDrillDownTimeRange"/>). The calendar buckets days in UTC and the reads take UTC (#4766).
    /// </summary>
    private async void DailyCalendar_DayDrillRequested(object? sender, PerformanceCalendarDrillEventArgs e)
    {
        try
        {
            var (startUtc, endUtc) = DailyHealthBandCalculator.DayWindowUtc(e.Date);

            // Scope the toolbar to the whole day so the grid the user lands on — and anywhere they navigate
            // next — stays on that day (SetDrillDownTimeRange switches to Custom without triggering a reload).
            SetDrillDownTimeRange(startUtc, endUtc);

            _suppressActiveQueriesAutoRefresh = true;
            try
            {
                switch (e.Target)
                {
                    case DayDrillTarget.Deadlocks:
                        MainTabControl.SelectedIndex = BlockingTabIndex;
                        BlockingSubTabControl.SelectedIndex = DeadlocksSubTabIndex;
                        break;
                    case DayDrillTarget.Blocking:
                        MainTabControl.SelectedIndex = BlockingTabIndex;
                        BlockingSubTabControl.SelectedIndex = BlockedProcessReportsSubTabIndex;
                        break;
                    case DayDrillTarget.TopQueries:
                        MainTabControl.SelectedIndex = QueriesTabIndex;
                        QueriesSubTabControl.SelectedIndex = TopQueriesByDurationSubTabIndex;
                        break;
                }
            }
            finally
            {
                _suppressActiveQueriesAutoRefresh = false;
            }

            ShowPickedChoice();
            // One targeted load of the tab we just switched to, over the day window (grid + slicer + comparison).
            /* #5371: through the refresh coordinator like every other load, so a timer tick cannot start a second read
               beside it. SetDrillDownTimeRange just held this day as the toolbar's custom range, so the pass's own
               GetCurrentWindowUtc is exactly (startUtc, endUtc). */
            await RefreshVisibleTabOnlyAsync();
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{_server.DisplayName}] DailyCalendar_DayDrillRequested failed: {ex.Message}");
        }
    }
}
