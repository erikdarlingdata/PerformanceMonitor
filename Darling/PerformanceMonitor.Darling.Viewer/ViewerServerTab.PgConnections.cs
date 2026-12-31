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
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>#12769: the Connections sub-tab of the PostgreSQL Activity tab.</summary>
public partial class ViewerServerTab
{
    private const int PgConnectionGroupLimit = 25;

    private PgSection[] PgConnectionSections(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        /* #13135: a section can wait for its turn, so its place in the order is taken here, where its range is fixed. */
        var ticket = _pgConnectionGroupReads.Begin();
        return
        [
            TrendSection("connection trend", PgConnectionTrendNote, PgConnectionTrendHost, 2, () => LoadPgConnectionTrendAsync(startUtc, endUtc, timer)),
            Section("connections", PgConnectionsNote, () => LoadPgConnectionGroupsAtAsync(ticket, startUtc, endUtc, timer), PgConnectionsGrid),
            Section("session endings", PgSessionEndingsNote, 2, () => LoadPgSessionEndingsAsync(startUtc, endUtc, timer), PgSessionEndingsGrid),
        ];
    }

    private async Task LoadPgConnectionTrendAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        using var readFanOut = ViewerReadFanOut.Of(2);
        var gated = PgCollectorIsGatedOff("pg_connection_stats");
        var dataStartTask = gated ? Task.FromResult<DateTime?>(null) : Timed(timer, "PostgreSQL connection data start read", StartPgDataStartProbe("pg_connection_stats", startUtc, endUtc));
        var trend = gated
            ? (Points: new List<DarlingPgConnectionStatsReader.PgConnectionTrendPoint>(), Ceiling: (DarlingPgConnectionStatsReader.PgConnectionCeiling?)null)
            : await Timed(timer, "PostgreSQL connection trend read", _dataService.GetPgConnectionTrendAsync(_server.ServerId, startUtc, endUtc));

        var points = trend.Points;
        var rates = PgDisplay.ConnectionRateLines(points);
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgConnectionTrendNote, points.Count == 0
            ? await WatchedPanelNoteAsync("pg_connection_stats", 0, "No connections were captured in this window.", startUtc, endUtc, timer)
            : string.Join(" ", new[]
            {
                PgDisplay.UsableCeilingNote(PgDisplay.UsableCeiling(trend.Ceiling, endUtc)),
                rates.Count == 0 ? PgDisplay.ConnectionNoRateNote : "",
            }.Where(s => s.Length > 0)));

        static IReadOnlyList<PgTrendLine> Lines(IEnumerable<PgDisplay.ConnectionLine> lines) =>
            lines.Select(l => new PgTrendLine(l.Label, l.Times, l.Values)).ToList();

        RenderPgTrendPanels(PgConnectionTrendHost, new[]
        {
            new PgTrendPanel("PgConn_States", "Connections by State", "connections",
                Lines(PgDisplay.ConnectionStateLines(points))),
            new PgTrendPanel("PgConn_Rate", "New Sessions per Minute", "sessions/min", Lines(rates)),
        }, startUtc, endUtc);

        UpdateTruncationBanner(PgConnectionsDataStartBanner, await DataStartOrNullAsync(dataStartTask, "PostgreSQL Connections"), startUtc);
    }

    private string PgConnectionGrouping() => (PgConnectionGroupByCombo.SelectedItem as ComboBoxItem)?.Content as string ?? "User";

    private readonly PgLogLatestRead _pgConnectionGroupReads = new();

    /// <summary>Test seam: answers the connection groups read, given the range's start, in place of the store.</summary>
    internal Func<DateTime, Task<(DarlingPgConnectionStatsReader.PgConnectionTotals? Totals, List<DarlingPgConnectionStatsReader.PgConnectionGroup> Groups)>>? PgConnectionGroupsReadOverride { get; set; }

    /// <summary>The Connections grid. A load that a newer one overtook writes nothing, and its failure says nothing (#13135).</summary>
    private Task LoadPgConnectionGroupsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null) =>
        LoadPgConnectionGroupsAtAsync(_pgConnectionGroupReads.Begin(), startUtc, endUtc, timer);

    private async Task LoadPgConnectionGroupsAtAsync(int ticket, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        if (!_pgConnectionGroupReads.IsLatest(ticket))
        {
            return;
        }

        try
        {
            await ShowPgConnectionGroupsAsync(ticket, startUtc, endUtc, timer);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !_pgConnectionGroupReads.IsLatest(ticket))
        {
            /* The newer load owns the grid and the note. */
        }
    }

    private async Task ShowPgConnectionGroupsAsync(int ticket, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var label = PgConnectionGrouping();
        PgConnectionsGrid.Columns[0].Header = label;
        if (PgCollectorIsGatedOff("pg_connection_stats"))
        {
            PgConnectionsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgConnectionsNote, PanelNote("pg_connection_stats", 0, ""));
            return;
        }

        var (totals, groups) = await Timed(timer, "PostgreSQL connection groups read", PgConnectionGroupsReadOverride is { } read
            ? read(startUtc)
            : _dataService.GetPgConnectionGroupsAsync(_server.ServerId, startUtc, endUtc, label.ToLowerInvariant(), PgConnectionGroupLimit));

        if (!_pgConnectionGroupReads.IsLatest(ticket))
        {
            return;
        }

        ClientStep(timer, "PostgreSQL connections grid build", () => PgConnectionsGrid.ItemsSource = PgDisplay.ConnectionRows(groups));
        var note = groups.Count == 0
            ? await WatchedPanelNoteAsync("pg_connection_stats", 0, "No connections were captured in this window.", startUtc, endUtc, timer)
            : string.Join(" ", new[]
            {
                groups[0].GroupsTotal > groups.Count ? $"Showing {groups.Count} of {groups[0].GroupsTotal:N0} groups." : "",
                totals?.StateIsRedacted == true ? PgDisplay.ConnectionRedactedNote : "",
            }.Where(s => s.Length > 0));
        if (_pgConnectionGroupReads.IsLatest(ticket))
        {
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgConnectionsNote, note);
        }
    }

    private async Task LoadPgSessionEndingsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_database_stats"))
        {
            PgSessionEndingsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgSessionEndingsNote, PanelNote("pg_database_stats", 0, ""));
            PgSessionEndingsDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        var dataStartTask = Timed(timer, "PostgreSQL session endings data start read", StartPgDataStartProbe("pg_database_stats", startUtc, endUtc));
        var rows = PgDisplay.SessionEndingRows(
            await Timed(timer, "PostgreSQL session counters read", _dataService.GetPgDatabaseCountersAsync(_server.ServerId, startUtc, endUtc)));

        ClientStep(timer, "PostgreSQL session endings grid build", () => PgSessionEndingsGrid.ItemsSource = rows);
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgSessionEndingsNote, rows.Count == 0
            ? await WatchedPanelNoteAsync("pg_database_stats", 0, "No databases to list.", startUtc, endUtc, timer)
            : PgDisplay.SessionEndingsNote(rows));
        UpdateTruncationBanner(PgSessionEndingsDataStartBanner, await DataStartOrNullAsync(dataStartTask, "PostgreSQL Session Endings"), startUtc);
    }

    private async void PgConnectionGroupByCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!IsLoaded)
        {
            return;
        }

        EnterPickedRead();
        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            var (startUtc, endUtc) = GetWindowUtc();
            await LoadPgConnectionGroupsAsync(startUtc, endUtc);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            PgConnectionsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgConnectionsNote, ViewerRefreshFailure.Report($"{_server.DisplayName}: PostgreSQL Connections", null, clock.ElapsedMilliseconds, ex, hasRange: true));
        }
    }
}
