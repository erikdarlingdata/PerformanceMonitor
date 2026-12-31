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
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>#12844: the PgBouncer sub-tab of the PostgreSQL Activity tab.</summary>
public partial class ViewerServerTab
{
    private const int PgBouncerRowLimit = 200;

    private PgSection[] PgBouncerSections(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var section = TrendSection("PgBouncer", PgBouncerNote, PgBouncerChartHost, 1, () => LoadPgBouncerAsync(startUtc, endUtc, timer),
            PgBouncerPoolsGrid, PgBouncerTrafficGrid, PgBouncerClientsGrid, PgBouncerConsoleGrid);
        return
        [
            section with { Failed = failure => { PgBouncerTab.Visibility = Visibility.Visible; section.Failed(failure); } },
        ];
    }

    private void HidePgBouncerTab()
    {
        if (PgBouncerTab.IsSelected)
        {
            PgActivitySubTabs.SelectedIndex = PgBlockingSubTabIndex;
        }

        PgBouncerTab.Visibility = Visibility.Collapsed;
    }

    private static void ShowPgBouncerNote(TextBlock block, string text, string? detail = null)
    {
        ShowNote(block, new PanelNoteText(text, detail));
        block.Visibility = text.Length == 0 ? Visibility.Collapsed : Visibility.Visible;
    }

    private async Task LoadPgBouncerAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        if (PgCollectorIsGatedOff("pg_pgbouncer_pools"))
        {
            HidePgBouncerTab();
            return;
        }

        try
        {
            /* One cheap check first: most servers have no PgBouncer. */
            var (hasAddress, view) = await Timed(timer, "PostgreSQL PgBouncer check",
                _dataService.GetPgBouncerPresenceAsync(_server.ServerId, _server.DisplayName, startUtc, endUtc));
            var newest = view.Rows;
            var failure = view.Failure;
            if (!PgDisplay.BouncerShows(hasAddress || failure is not null, newest.Count))
            {
                HidePgBouncerTab();
                return;
            }

            var dataStartTask = Timed(timer, "PostgreSQL PgBouncer data start read", StartPgDataStartProbe("pg_pgbouncer_pools", startUtc, endUtc));
            var read = await Timed(timer, "PostgreSQL PgBouncer read",
                _dataService.GetPgBouncerAsync(_server.ServerId, startUtc, endUtc, PgBouncerRowLimit));
            var lastError = read.Run is { } run && run.Status != "SUCCESS" ? run.Error : null;
            var status = newest.Count == 0
                ? failure?.Message ?? lastError ?? DarlingPgBouncerReader.NoSample(_server.DisplayName)
                    + (read.RunRead ? "" : " " + DarlingPgBouncerReader.RunUnread)
                : null;

            PgBouncerTab.Visibility = Visibility.Visible;
            UpdateTruncationBanner(PgBouncerDataStartBanner, await DataStartOrNullAsync(dataStartTask, "PostgreSQL PgBouncer"), startUtc);
            if (status is not null)
            {
                PgBouncerContent.Visibility = Visibility.Collapsed;
                PgBouncerPoolsGrid.ItemsSource = Array.Empty<object>(); // the answer, so a refresh of the same range keeps the note
                ShowPgBouncerNote(PgBouncerNote, status);
                return;
            }

            PgBouncerContent.Visibility = Visibility.Visible;
            var stale = PgDisplay.BouncerStaleNote(newest[0].CollectionTimeUtc, endUtc, DateTime.UtcNow);
            var shared = DarlingPgBouncerReader.SharedPorts(read.Consoles);
            var (topNote, topDetail) = PgDisplay.BouncerTopNote(failure, stale, shared, read.RunRead);
            ShowPgBouncerNote(PgBouncerNote, topNote, topDetail);

            var times = Times(read.Waiting, w => w.TimeUtc);
            RenderPgTrendPanels(PgBouncerChartHost, new[]
            {
                new PgTrendPanel("PgBouncer_Waiting", "PgBouncer Clients Waiting", "clients", read.Waiting.Count == 0
                    ? []
                    : [new PgTrendLine("Clients waiting", times, Values(read.Waiting, w => w.ClientsWaiting))]),
                new PgTrendPanel("PgBouncer_LongestWait", "PgBouncer Longest Wait", "ms", read.Waiting.Count == 0
                    ? []
                    : [new PgTrendLine("Longest wait", times, Values(read.Waiting, w => w.MaxWaitUs / 1000.0))]),
            }, startUtc, endUtc);

            var allPools = DarlingPgBouncerReader.OrderPools(newest);
            var pools = allPools.Take(PgBouncerRowLimit).ToList();
            ShowPgBouncerNote(PgBouncerPoolsNote, PgDisplay.BouncerPoolsNote(
                pools.Count, allPools.Count, failure is null ? null : newest[0].CollectionTimeUtc));
            ShowPgBouncerNote(PgBouncerTrafficNote, PgDisplay.BouncerTrafficNote(read.Traffic, shared), shared?.Message);
            ShowPgBouncerNote(PgBouncerClientsNote, PgDisplay.BouncerClientsNote(read.Clients));
            var addressShown = PgDisplay.BouncerAddressColumnShown(
                read.Consoles.Select(c => c.Address)
                    .Concat(pools.Select(p => p.Address))
                    .Concat(read.Traffic.Rows.Select(t => t.Address))
                    .Concat(read.Clients.Rows.Select(c => c.Address)))
                ? Visibility.Visible
                : Visibility.Collapsed;
            PgBouncerPoolsAddressColumn.Visibility = addressShown;
            PgBouncerTrafficAddressColumn.Visibility = addressShown;
            PgBouncerClientsAddressColumn.Visibility = addressShown;

            ClientStep(timer, "PostgreSQL PgBouncer grid build", () =>
            {
                PgBouncerPoolsGrid.ItemsSource = PgDisplay.BouncerPools(pools);
                PgBouncerTrafficGrid.ItemsSource = PgDisplay.BouncerTraffic(read.Traffic.Rows);
                PgBouncerClientsGrid.ItemsSource = PgDisplay.BouncerClients(read.Clients.Rows);
                PgBouncerConsoleGrid.ItemsSource = PgDisplay.BouncerConsoles(read.Consoles);
            });
            ShowNote(PgBouncerConsoleNote, new PanelNoteText(lastError ?? "", null));
            PgBouncerConsoleNote.Visibility = string.IsNullOrEmpty(lastError) ? Visibility.Collapsed : Visibility.Visible;
        }
        /* A store older than these tables or the address column has no PgBouncer to show. */
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.UndefinedColumn)
        {
            HidePgBouncerTab();
        }
    }
}
