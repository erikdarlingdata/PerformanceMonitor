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
using System.Windows.Input;
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// FinOps Locking &amp; Contention sub-tab, a copy of Lite's <c>FinOpsTab.Locking.cs</c> (#1138): a wait-type grid with a
/// database selector and an index-detail drill. The four <c>*_wait_in_ms</c> columns are shaded per column (log) by
/// <see cref="PerformanceMonitor.Ui.HeatIntensityToBrushConverter"/> using <see cref="FinOpsHeatmapBuilder.ColumnLogIntensities"/>.
/// Cumulative snapshot, no delta.
/// </summary>
public partial class FinOpsTab
{
    private enum FinOpsLockingLevel { Parent, Detail }

    private bool _suppressFinOpsLockingDbChange;

    private readonly FinOpsLoadSequence _finopsLockingDatabasesLoads = new();
    private readonly FinOpsLoadSequence _finopsLockingGridLoads = new();

    /// <summary>The database of the newest grid load, null for all of them.</summary>
    private string? _finopsLockingGridDb;

    /// <summary>Entry point (refresh / sub-tab activate): reset to the grid, repopulate the DB selector, load.</summary>
    private async Task<bool> LoadFinOpsIndexLockingAsync() => await LoadFinOpsIndexLockingAsync(null);

    /// <summary>#8549: the selector's database list and the grid's reads do not depend on each other here, because this entry point resets the
    /// selector to "All databases", so the grid reads every database whatever the list holds. They ran one after another (the list, then the grid,
    /// then the two notes one by one); now all four start together, and each is booked on the load's clock by name.</summary>
    private async Task<bool> LoadFinOpsIndexLockingAsync(ViewerLoadTimer? timer)
    {
        var server = _server;
        ResetFinOpsLockingPage();
        using var readFanOut = ViewerReadFanOut.Of(4);
        ReadParts[FinOpsLockingDbSelector].Reading(DatabaseFilterSelection.Key(SelectedDatabaseFilter));
        var databasesRead = ViewerServerTab.Timed(timer, "locking databases read", _dataService.GetIndexLockingDatabasesAsync(server.ServerId, SelectedDatabaseFilter, cancellationToken: ViewerReadScope.Current));
        var gridLoad = LoadFinOpsIndexLockingGridAsync(timer, db: null);
        var applied = await Task.WhenAll(PopulateFinOpsLockingDbSelectorAsync(databasesRead, server, timer), gridLoad);
        return applied.Contains(true);
    }

    /// <summary>Back to the grid of every database. The selector says so from here on, so the grid's answer is for the database it shows.</summary>
    private void ResetFinOpsLockingPage()
    {
        ShowFinOpsLockingView(FinOpsLockingLevel.Parent);
        SelectFinOpsLockingDb(null);
    }

    private async Task<bool> PopulateFinOpsLockingDbSelectorAsync(Task<List<string>> databasesRead, DarlingServer server, ViewerLoadTimer? timer)
    {
        var applied = false;
        try
        {
            applied = await _finopsLockingDatabasesLoads.RunAsync(
                () => databasesRead,
                dbs => ViewerServerTab.ClientStep(timer, "locking database selector bind", () =>
                {
                    BindFinOpsLockingDbSelector(dbs);
                    MarkShown(FinOpsLockingDbSelector, server);
                }),
                () => IsPicked(server), () => ShowFailedRead(server, FinOpsLockingDbSelector));
        }
        finally
        {
            /* A database picked from the list before is not always in this one. The grid follows the selector. */
            if (!ViewerReadScope.Current.IsCancellationRequested && IsPicked(server) && _finopsLockingGridDb != SelectedFinOpsLockingDb())
            {
                applied |= await LoadFinOpsIndexLockingGridAsync(timer, SelectedFinOpsLockingDb());
            }
        }

        return applied;
    }

    /// <summary>Fills the selector. A database picked while the list was read stays picked when the list has it.</summary>
    private void BindFinOpsLockingDbSelector(List<string> dbs)
    {
        var picked = SelectedFinOpsLockingDb();
        var items = new List<string> { "All databases" };
        items.AddRange(dbs);

        _suppressFinOpsLockingDbChange = true;
        FinOpsLockingDbSelector.ItemsSource = items;
        _suppressFinOpsLockingDbChange = false;
        SelectFinOpsLockingDb(picked);
    }

    private void SelectFinOpsLockingDb(string? db)
    {
        _suppressFinOpsLockingDbChange = true;
        FinOpsLockingDbSelector.SelectedIndex = FinOpsLockingDbSelector.Items.Count == 0 ? -1 : db is null ? 0 : Math.Max(0, FinOpsLockingDbSelector.Items.IndexOf(db));
        _suppressFinOpsLockingDbChange = false;
    }

    private string? SelectedFinOpsLockingDb()
        => FinOpsLockingDbSelector.SelectedIndex <= 0 ? null : FinOpsLockingDbSelector.SelectedItem as string;

    /// <summary>The grid's own reload (a database pick, the Refresh button). It declares its own fan-out; the entry point, which starts the
    /// selector's list beside the grid, declares one for all four reads and calls <see cref="LoadFinOpsIndexLockingGridAsync(ViewerLoadTimer?, string?)"/> directly.</summary>
    private async Task<bool> LoadFinOpsIndexLockingGridAsync()
    {
        using var readFanOut = ViewerReadFanOut.Of(3);
        return await LoadFinOpsIndexLockingGridAsync(null, SelectedFinOpsLockingDb());
    }

    /// <summary>#8549: the grid's read and the two notes' reads do not depend on each other, so they start together; each is booked by name. The grid
    /// is bound as soon as its own read is in. The caller picks <paramref name="db"/> and declares the fan-out.</summary>
    private async Task<bool> LoadFinOpsIndexLockingGridAsync(ViewerLoadTimer? timer, string? db)
    {
        var server = _server;
        var token = _finopsLockingGridLoads.Begin();
        _finopsLockingGridDb = db;
        var filter = BeginFilteredRead(server, db, FinOpsIndexLockingDataGrid);
        BeginFilteredRead(server, db: null, FinOpsOptimizedLockingNote);
        var gridRead = ViewerServerTab.Timed(timer, "index locking read", _dataService.GetIndexLockingAsync(server.ServerId, IndexLockingListText.Top, db, filter, cancellationToken: ViewerReadScope.Current));
        /* Writers on an optimized-locking database wait on transaction-ID locks the grid's counters do not count. */
        var noteRead = ViewerServerTab.Timed(timer, "optimized locking note read", _dataService.GetOptimizedLockingNoteAsync(server.ServerId, filter, cancellationToken: ViewerReadScope.Current));
        /* #4925: a master target keeps its separately monitored databases' rows here; one line says why. */
        var separatelyMonitoredRead = ViewerServerTab.Timed(timer, "separately monitored read", _dataService.GetSeparatelyMonitoredAsync(server.ServerId, cancellationToken: ViewerReadScope.Current));

        var applied = await Task.WhenAll(
            _finopsLockingGridLoads.ApplyAsync(token, () => gridRead, data => ViewerServerTab.ClientStep(timer, "index locking bind", () =>
            {
                ApplyFinOpsLockingHeat(data);
                _finopsIndexLockingFilterMgr!.UpdateData(data);
                /* The grid's columns are wider than its page, so while it holds no rows a horizontal scroll bar would scroll a header row
                   over nothing: the bar shows only while there are rows to scroll. */
                FinOpsIndexLockingDataGrid.HorizontalScrollBarVisibility = data.Count > 0 ? System.Windows.Controls.ScrollBarVisibility.Auto : System.Windows.Controls.ScrollBarVisibility.Hidden;
                FinOpsNoIndexLockingMessage.Text = IndexLockingListText.Empty(db, filter);
                FinOpsNoIndexLockingMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
                FinOpsIndexLockingCountIndicator.Text = IndexLockingListText.Count(data.Count);
                MarkShown(FinOpsIndexLockingDataGrid, server);
            }), () => IsPicked(server) && SelectedFinOpsLockingDb() == db, () => ShowFailedRead(server, FinOpsIndexLockingDataGrid)),
            _finopsLockingGridLoads.ApplyAsync(token, () => noteRead, note => ShowLockingNote(FinOpsOptimizedLockingNote, note, server),
                () => IsPicked(server), () => ShowFailedRead(server, FinOpsOptimizedLockingNote)),
            _finopsLockingGridLoads.ApplyAsync(token, () => separatelyMonitoredRead,
                separate => ShowLockingNote(FinOpsSeparatelyMonitoredNote, ViewerDataService.SeparatelyMonitoredListNoteFor(separate), server),
                () => IsPicked(server), () => ShowFailedRead(server, FinOpsSeparatelyMonitoredNote)));
        return applied.Contains(true);
    }

    private void ShowLockingNote(TextBlock line, string? note, DarlingServer server)
    {
        line.Text = note ?? "";
        line.Visibility = note is null ? Visibility.Collapsed : Visibility.Visible;
        MarkShown(line, server);
    }

    /// <summary>Per-column log color-scale over the visible rows (#1138 §3B) — each wait column independent.</summary>
    private static void ApplyFinOpsLockingHeat(List<IndexLockingRow> rows)
    {
        var rowLock = FinOpsHeatmapBuilder.ColumnLogIntensities(rows.Select(r => r.RowLockWaitInMs).ToList());
        var pageLock = FinOpsHeatmapBuilder.ColumnLogIntensities(rows.Select(r => r.PageLockWaitInMs).ToList());
        var pageLatch = FinOpsHeatmapBuilder.ColumnLogIntensities(rows.Select(r => r.PageLatchWaitInMs).ToList());
        var pageIo = FinOpsHeatmapBuilder.ColumnLogIntensities(rows.Select(r => r.PageIoLatchWaitInMs).ToList());
        for (int i = 0; i < rows.Count; i++)
        {
            rows[i].RowLockHeat = rowLock[i];
            rows[i].PageLockHeat = pageLock[i];
            rows[i].PageLatchHeat = pageLatch[i];
            rows[i].PageIoLatchHeat = pageIo[i];
        }
    }

    private async void FinOpsLockingDbSelector_Changed(object sender, SelectionChangedEventArgs e)
    {
        if (_suppressFinOpsLockingDbChange || !IsLoaded) return;
        ShowFinOpsLockingView(FinOpsLockingLevel.Parent);
        await RunFinOpsLoad(LoadFinOpsIndexLockingGridAsync);
    }

    private async void FinOpsRefreshIndexLocking_Click(object sender, RoutedEventArgs e)
        => await RunFinOpsLoad(LoadFinOpsIndexLockingAsync);

    private void FinOpsIndexLockingGrid_DoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (DataGridRowHit.IsOnRow(e.OriginalSource) && FinOpsIndexLockingDataGrid.SelectedItem is IndexLockingRow row)
            ShowFinOpsLockingDetail(row);
    }

    private void FinOpsLockingBack_Click(object sender, RoutedEventArgs e)
        => ShowFinOpsLockingView(FinOpsLockingLevel.Parent);

    private void ShowFinOpsLockingView(FinOpsLockingLevel level)
    {
        FinOpsLockingParentView.Visibility = level == FinOpsLockingLevel.Parent ? Visibility.Visible : Visibility.Collapsed;
        FinOpsLockingDetailView.Visibility = level == FinOpsLockingLevel.Detail ? Visibility.Visible : Visibility.Collapsed;
        FinOpsLockingBackButton.Visibility = level == FinOpsLockingLevel.Detail ? Visibility.Visible : Visibility.Collapsed;
        var selectorVisible = level == FinOpsLockingLevel.Parent ? Visibility.Visible : Visibility.Collapsed;
        FinOpsLockingDbSelector.Visibility = selectorVisible;
        FinOpsLockingDbLabel.Visibility = selectorVisible;
        FinOpsLockingBreadcrumb.Text = level == FinOpsLockingLevel.Detail ? "Locking & Contention  ›  index detail" : "Locking & Contention";
    }

    private void ShowFinOpsLockingDetail(IndexLockingRow row)
    {
        FinOpsLockingDetailPanel.DataContext = row;

        FinOpsLockingDetailIdentity.Children.Clear();
        AddFinOpsLockingDetailRow(FinOpsLockingDetailIdentity, "Database", row.DatabaseName);
        AddFinOpsLockingDetailRow(FinOpsLockingDetailIdentity, "Schema", row.SchemaName);
        AddFinOpsLockingDetailRow(FinOpsLockingDetailIdentity, "Table", row.TableName);
        AddFinOpsLockingDetailRow(FinOpsLockingDetailIdentity, "Index", row.IndexName);
        AddFinOpsLockingDetailRow(FinOpsLockingDetailIdentity, "Type", row.IndexTypeDesc);
        AddFinOpsLockingDetailRow(FinOpsLockingDetailIdentity, "Reserved (MB)", row.ReservedMb.ToString("N1"));
        AddFinOpsLockingDetailRow(FinOpsLockingDetailIdentity, "Rows", row.TotalRows.ToString("N0"));

        FinOpsLockingDetailCounters.Children.Clear();
        AddFinOpsLockingDetailRow(FinOpsLockingDetailCounters, "Row Lock Count", row.RowLockCount.ToString("N0"));
        AddFinOpsLockingDetailRow(FinOpsLockingDetailCounters, "Row Lock Wait Count", row.RowLockWaitCount.ToString("N0"));
        AddFinOpsLockingDetailRow(FinOpsLockingDetailCounters, "Row Lock Wait (ms)", row.RowLockWaitInMs.ToString("N0"));
        AddFinOpsLockingDetailRow(FinOpsLockingDetailCounters, "Page Lock Count", row.PageLockCount.ToString("N0"));
        AddFinOpsLockingDetailRow(FinOpsLockingDetailCounters, "Page Lock Wait Count", row.PageLockWaitCount.ToString("N0"));
        AddFinOpsLockingDetailRow(FinOpsLockingDetailCounters, "Page Lock Wait (ms)", row.PageLockWaitInMs.ToString("N0"));
        AddFinOpsLockingDetailRow(FinOpsLockingDetailCounters, "Lock Escalations", row.IndexLockPromotionCount.ToString("N0"));
        AddFinOpsLockingDetailRow(FinOpsLockingDetailCounters, "Page Latch Wait Count", row.PageLatchWaitCount.ToString("N0"));
        AddFinOpsLockingDetailRow(FinOpsLockingDetailCounters, "Page Latch Wait (ms)", row.PageLatchWaitInMs.ToString("N0"));
        AddFinOpsLockingDetailRow(FinOpsLockingDetailCounters, "Page I/O Latch Wait Count", row.PageIoLatchWaitCount.ToString("N0"));
        AddFinOpsLockingDetailRow(FinOpsLockingDetailCounters, "Page I/O Latch Wait (ms)", row.PageIoLatchWaitInMs.ToString("N0"));

        ShowFinOpsLockingView(FinOpsLockingLevel.Detail);
    }

    private void AddFinOpsLockingDetailRow(Panel panel, string label, string value)
    {
        var grid = new Grid { Margin = new Thickness(0, 2, 0, 2) };
        grid.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(170) });
        grid.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(1, GridUnitType.Star) });

        var labelBlock = new TextBlock
        {
            Text = label,
            FontWeight = FontWeights.SemiBold
        };
        var valueBlock = new TextBlock
        {
            Text = value,
            HorizontalAlignment = HorizontalAlignment.Right
        };
        // Resource references, so the row's text follows a theme changed while the detail view is open (#8540).
        labelBlock.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundMutedBrush");
        valueBlock.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundBrush");
        Grid.SetColumn(labelBlock, 0);
        Grid.SetColumn(valueBlock, 1);
        grid.Children.Add(labelBlock);
        grid.Children.Add(valueBlock);
        panel.Children.Add(grid);
    }
}
