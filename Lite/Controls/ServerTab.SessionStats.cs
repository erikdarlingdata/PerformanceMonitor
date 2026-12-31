/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Windows.Controls;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// The Session Stats tab: a trend chart of the server-wide session-status counts over the settable window and a summary strip
/// of the latest snapshot's top application, top host and distinct database count. The feed is the server-wide
/// v_session_summary_stats, not the per-application v_session_stats. The chart body is the shared
/// <see cref="SessionStatsChartRenderer"/> and the summary is shaped by <see cref="SessionStatsSummary"/>. Loads on tab
/// activation via the RefreshVisibleTabAsync switch.
/// </summary>
public partial class ServerTab : UserControl
{
    private ChartHoverHelper? _sessionStatsHover;

    private SessionStatsChartRenderer? _sessionStatsRendererField;
    /// <summary>The shared Session Stats trend-chart renderer, bound to the tab's display zone (<see cref="GetPickerZone"/>).</summary>
    private SessionStatsChartRenderer SessionStatsRenderer =>
        _sessionStatsRendererField ??= new SessionStatsChartRenderer(_chartHelper, t => t, GetPickerZone);

    /// <summary>Applies the shared chrome + hover to the Session Stats chart up front (constructor), so it
    /// doesn't flash white before the tab's first load — matching the CPU/Memory/latch charts.</summary>
    private void InitializeSessionStatsChart()
    {
        ApplyTheme(SessionStatsChart);
        SessionStatsChart.Refresh();
        _sessionStatsHover = new ChartHoverHelper(SessionStatsChart, "sessions", displayZone: GetPickerZone);
    }

    /// <summary>Loads the Session Stats tab over the toolbar's settable window: the session-summary
    /// snapshots, then renders the status-count chart and the top-app / top-host / databases summary.</summary>
    private async System.Threading.Tasks.Task<string?> RefreshSessionStatsAsync(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        try
        {
            var failed = new TabReadFailures();
            var data = await Helpers.MethodProfiler.TimeAsync("SessionStats.Trend", () => Task.Run(() => SafeQueryAsync(() => _dataService.GetSessionStatsAsync(_serverId, hoursBack, fromDate, toDate), failed.Of("session counts"))));
            GivePlotBack(SessionStatsChart, data is not null);
            UpdateSessionStatsChart(data ?? [], hoursBack, fromDate, toDate);
            if (data is null) ChartPanel.ShowUnwatched(SessionStatsChart, failed.Text("session counts"));
            return failed.First;
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            return LogReadFailure("session counts", ex);
        }
    }

    /// <summary>The session-status trend: hands the settable-window bounds + snapshots to the shared
    /// <see cref="SessionStatsChartRenderer"/>, then updates the summary strip from the latest snapshot.</summary>
    private void UpdateSessionStatsChart(List<SessionStatsPoint> data, int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        DateTime rangeStart, rangeEnd;
        if (fromDate.HasValue && toDate.HasValue)
        {
            rangeStart = fromDate.Value;
            rangeEnd = toDate.Value;
        }
        else
        {
            (rangeStart, rangeEnd) = GetChartWindow(hoursBack, null, null);
        }

        SessionStatsRenderer.Render(SessionStatsChart, _sessionStatsHover, data, ChartXStart(rangeStart, rangeEnd), rangeEnd.ToOADate());
        if (data.Count > 0)
        {
            SetYUnit(SessionStatsChart, "count");
            KeepPlottedInView(SessionStatsChart, rangeStart, rangeEnd);
        }

        /* Summary panel reflects the latest snapshot in the window (Dashboard uses the last point). */
        var ordered = data.OrderBy(d => d.CollectionTime).ToList();
        UpdateSessionStatsSummary(ordered.Count > 0 ? ordered[^1] : null);
    }

    /// <summary>Writes the latest snapshot's attribution into the summary strip (Dashboard parity: the
    /// non-chartable Top Application / Top Host / Databases values), delegating the shaping to the shared
    /// <see cref="SessionStatsSummary.Format"/>.</summary>
    private void UpdateSessionStatsSummary(SessionStatsPoint? data)
    {
        var (topApp, topHost, databases) = SessionStatsSummary.Format(data);
        SessionStatsTopAppText.Text = topApp;
        SessionStatsTopHostText.Text = topHost;
        SessionStatsDatabasesText.Text = databases;
        /* #4966: the newest collection in the last bucket (where Top Application and Top Host come from), not the bucket's grid time. */
        SessionStatsCollectedText.Text = SnapshotCollectedText(data?.LatestCollectionTime, GetPickerZone(), "--");
    }

    /// <summary>Tears down the Session Stats hover helper (mirrors the other tabs' dispose) so its tooltip
    /// popup + chart event handlers don't outlive a closed server tab.</summary>
    public void DisposeSessionStatsHelpers()
    {
        _sessionStatsHover?.Dispose();
    }
}
