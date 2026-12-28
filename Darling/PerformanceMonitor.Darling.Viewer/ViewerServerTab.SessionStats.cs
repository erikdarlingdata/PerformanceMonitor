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
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Session Stats tab: a session-status trend chart and a summary strip from the latest snapshot.
/// <para>Reads <c>v_session_summary_stats</c> (<see cref="ViewerDataService.GetSessionStatsAsync"/>), not the per-application
/// <c>v_session_stats</c> of FinOps' Application Connections. Uses the shared <see cref="SessionStatsChartRenderer"/> and
/// <see cref="SessionStatsSummary"/>.</para>
/// </summary>
public partial class ViewerServerTab
{
    private ChartHoverHelper? _sessionStatsHover;

    private SessionStatsChartRenderer? _sessionStatsRendererField;
    /// <summary>The shared Session Stats trend-chart renderer, bound to the viewer's display zone (it plots the UTC instant).</summary>
    private SessionStatsChartRenderer SessionStatsRenderer =>
        _sessionStatsRendererField ??= new SessionStatsChartRenderer(_chartHelper, static utc => utc, ViewerTimeHelper.CurrentDisplayZone);

    /// <summary>Applies the shared chrome + hover to the Session Stats chart up front (constructor), so it
    /// doesn't flash white before the tab's first load — matching the CPU/Memory/latch charts.</summary>
    private void InitializeSessionStatsChart()
    {
        ApplyTheme(SessionStatsChart);
        SessionStatsChart.Refresh();
        _sessionStatsHover = new ChartHoverHelper(SessionStatsChart, "sessions", displayZone: ViewerTimeHelper.CurrentDisplayZone);
    }

    /// <summary>Loads the Session Stats tab: the session-summary snapshots over the toolbar's settable
    /// window, then renders the status-count chart and the top-app / top-host / databases summary.</summary>
    private async Task LoadSessionStatsAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        /* #6388: Sessions by Application beside the trend, the newest per-application snapshot get_session_stats serves. */
        using var readFanOut = ViewerReadFanOut.Of(2);
        /* #9112: both reads are named on the load's clock, the chart draw is a named client step. */
        var dataTask = Timed(timer, "Session Stats read", _dataService.GetSessionStatsAsync(_server.ServerId, startUtc, endUtc));
        var applicationsTask = Timed(timer, "Sessions by Application read", _dataService.GetSessionsByApplicationAsync(_server.ServerId));
        await LoadParts.SettleAsync(Task.WhenAll(dataTask, applicationsTask));
        /* Both reads are done; the engine-gap probe below is a store read, so release or it is priced at this width. */
        readFanOut.Release();
        var parts = new LoadParts(this, timer, "Session Stats");
        if (parts.Answered(dataTask, "Session Stats read", SessionStatsChart))
        {
            ClientStep(timer, "Session Stats chart draw", () => RenderSessionStatsChart(dataTask.Result));
        }
        else
        {
            UpdateSessionStatsSummary(null);
        }

        var applications = parts.Answered(applicationsTask, "Sessions by Application read", readHasRange: false, SessionsByApplicationGrid) ? applicationsTask.Result : null;
        if (applications is null)
        {
            SessionsByApplicationCollectedText.Text = HistoryTime.SnapshotCollected(null, "--");
        }

        parts.Finish();
        if (applications is not null)
        {
            await RenderSessionsByApplicationAsync(applications, timer);
        }
    }

    /// <summary>The session-status trend: hands the settable-window bounds + snapshots to the shared
    /// <see cref="SessionStatsChartRenderer"/>, then updates the summary strip from the latest snapshot.</summary>
    private void RenderSessionStatsChart(List<SessionStatsPoint> data)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        double xMin = ChartXStart(startUtc, endUtc);
        double xMax = endUtc.ToOADate();

        NoteDrawn(SessionStatsChart);
        SessionStatsRenderer.Render(SessionStatsChart, _sessionStatsHover, data, xMin, xMax);
        if (data.Count > 0)
        {
            ViewerChartCards.SetUnit(SessionStatsChart, "count"); // #8151: the shared renderer names the axis; the card carries the name
            KeepPlottedInView(SessionStatsChart, startUtc, endUtc);
        }

        /* Summary panel reflects the latest snapshot in the window (Dashboard uses the last data point). */
        var ordered = data.OrderBy(d => d.CollectionTime).ToList();
        UpdateSessionStatsSummary(ordered.Count > 0 ? ordered[^1] : null);
    }

    /// <summary>Writes the latest snapshot's attribution into the summary strip (Dashboard parity: the
    /// non-chartable Top Application / Top Host / Databases values), delegating the formatting to the shared
    /// <see cref="SessionStatsSummary.Format"/> so the "name (count)" / -- shaping is unit-tested.</summary>
    private void UpdateSessionStatsSummary(SessionStatsPoint? data)
    {
        var (topApp, topHost, databases) = SessionStatsSummary.Format(data);
        SessionStatsTopAppText.Text = topApp;
        SessionStatsTopHostText.Text = topHost;
        SessionStatsDatabasesText.Text = databases;
        /* #4966: the newest collection in the last bucket (where Top Application and Top Host come from), not the bucket's grid time. */
        SessionStatsCollectedText.Text = HistoryTime.SnapshotCollected(data?.LatestCollectionTime, "--");
    }

    /// <summary>Tears down the Session Stats hover helper (mirrors the other tabs' dispose) so its tooltip
    /// popup + chart event handlers don't outlive a closed server tab.</summary>
    public void DisposeSessionStatsHelpers()
    {
        _sessionStatsHover?.Dispose();
    }
}
