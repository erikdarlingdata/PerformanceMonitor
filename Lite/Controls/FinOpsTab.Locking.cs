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
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// #1138: the Locking &amp; Contention tab, a color-scaled wait-type grid with a database selector and an index-detail drill.
/// The *_wait_in_ms columns are shaded per column (log) by <see cref="HeatIntensityToBrushConverter"/>.
/// </summary>
public partial class FinOpsTab : UserControl
{
    private enum LockingLevel { Parent, Detail }

    private bool _suppressLockingDbChange;

    /* #13891: the database list's newest read has not ended, was stopped or failed. */
    private bool _lockingDbListDue;

    /// <summary>Entry point (refresh / server change): reset to the grid, repopulate the DB selector, load. A load that runs again after a return
    /// (#13891) keeps the detail opened since.</summary>
    private Task LoadShownLockingAsync()
    {
        ShowLockingView(LockingLevel.Parent);
        return LoadShownAsync(nameof(LoadIndexLockingAsync), LoadIndexLockingAsync);
    }

    private async Task LoadIndexLockingAsync(int serverId)
    {
        if (_dataService == null) return;
        /* The list is read before the grid. An older grid read that ends meanwhile would bind rows of another filter as this one's. */
        _loads.Claim(nameof(LoadIndexLockingGridAsync));
        BeginLockingRead(serverId, SelectedLockingDb());
        await PopulateLockingDbSelectorAsync(serverId);
        /* #13689: a grid read for a server that was left meanwhile would supersede the picked server's read. */
        if (ReadScope.IsCancelled || GetSelectedServerId() != serverId) return;
        await LoadIndexLockingGridAsync(serverId);
    }

    private async Task PopulateLockingDbSelectorAsync(int serverId)
    {
        if (_dataService == null) return;

        var gen = _loads.Claim(nameof(PopulateLockingDbSelectorAsync));
        _lockingDbListDue = true;

        try
        {
            /* #5312: the box lists only databases inside the saved database filter. */
            var lockingFilter = SelectedDatabaseFilter();
            ReadParts[LockingDbSelector].Reading(DatabaseFilterSelection.Key(lockingFilter));
            var dbs = await Task.Run(() => _dataService.GetIndexLockingDatabasesAsync(serverId, lockingFilter));
            if (_loads.Superseded(nameof(PopulateLockingDbSelectorAsync), gen)) return;
            _lockingDbListDue = false;
            BindLockingDbSelector(dbs);
            MarkShown(LockingDbSelector, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* Stopped, as in LoadUtilizationAsync. */
        }
        catch (Exception ex)
        {
            _suppressLockingDbChange = false;
            AppLogger.Error("FinOps", $"Failed to load locking databases: {ex.Message}", ex);
            ShowFailedRead(nameof(PopulateLockingDbSelectorAsync), gen, serverId, LockingDbSelector);
        }
    }

    /// <summary>Fills the selector. Keeps the picked database over a refresh, when the new list still has it (#13689).</summary>
    private void BindLockingDbSelector(List<string> databases)
    {
        var picked = SelectedLockingDb();
        var items = new List<string> { "All databases" }.Concat(databases).ToList();
        _suppressLockingDbChange = true;
        LockingDbSelector.ItemsSource = items;
        LockingDbSelector.SelectedIndex = picked is null ? 0 : Math.Max(0, items.IndexOf(picked));
        _suppressLockingDbChange = false;
    }

    private string? SelectedLockingDb()
        => LockingDbSelector.SelectedIndex <= 0 ? null : LockingDbSelector.SelectedItem as string;

    private async Task LoadIndexLockingGridAsync(int serverId)
    {
        if (_dataService == null) return;

        var gen = _loads.Claim(nameof(LoadIndexLockingGridAsync));

        try
        {
            var db = SelectedLockingDb();
            /* #5312: the saved database filter and the box both apply. */
            var lockingFilter = BeginLockingRead(serverId, db);
            var data = await Task.Run(() => _dataService.GetIndexLockingAsync(serverId, IndexLockingListText.Top, db, lockingFilter));
            if (_loads.Superseded(nameof(LoadIndexLockingGridAsync), gen)) return;
            ApplyLockingHeat(data);
            _indexLockingFilterMgr!.UpdateData(data);
            /* The grid's columns are wider than its page, so while it holds no rows a horizontal scroll bar would scroll a header
               row over nothing: the bar shows only while there are rows to scroll. */
            IndexLockingDataGrid.HorizontalScrollBarVisibility = data.Count > 0 ? System.Windows.Controls.ScrollBarVisibility.Auto : System.Windows.Controls.ScrollBarVisibility.Hidden;
            NoIndexLockingMessage.Text = IndexLockingListText.Empty(db, lockingFilter);
            NoIndexLockingMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            IndexLockingCountIndicator.Text = IndexLockingListText.Count(data.Count);
            MarkShown(IndexLockingDataGrid, serverId, gen);

            /* Writers on an optimized-locking database wait on transaction-ID locks the grid's counters do not count. */
            string? optimizedLockingNote = null;
            try
            {
                optimizedLockingNote = await Task.Run(() => _dataService.GetOptimizedLockingNoteAsync(serverId, db, lockingFilter));
            }
            catch (Exception noteEx) when (!ReadScope.IsCancelled)
            {
                /* A failed flag read leaves the note collapsed; the grid above has loaded. */
                AppLogger.Error("FinOps", $"Failed to load optimized locking note: {noteEx.Message}", noteEx);
            }
            if (_loads.Superseded(nameof(LoadIndexLockingGridAsync), gen)) return;
            var separatelyMonitoredNote = PerformanceMonitorLite.Analysis.SeparatelyMonitoredScope.ListNote(serverId);
            LockingSeparatelyMonitoredNoteText.Text = separatelyMonitoredNote ?? "";
            LockingSeparatelyMonitoredNoteText.Visibility = separatelyMonitoredNote is null ? Visibility.Collapsed : Visibility.Visible;
            OptimizedLockingNoteText.Text = optimizedLockingNote ?? "";
            OptimizedLockingNoteText.Visibility = optimizedLockingNote is null ? Visibility.Collapsed : Visibility.Visible;
            MarkShown(OptimizedLockingNoteText, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* Stopped, as in LoadUtilizationAsync. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load index locking: {ex.Message}", ex);
            ShowFailedRead(nameof(LoadIndexLockingGridAsync), gen, serverId, IndexLockingDataGrid, OptimizedLockingNoteText);
        }
    }

    /// <summary>Per-column log color-scale over the visible rows (#1138 §3B) — each wait column independent.</summary>
    private static void ApplyLockingHeat(List<IndexLockingRow> rows)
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

    private async void LockingDbSelector_Changed(object sender, SelectionChangedEventArgs e)
    {
        if (_suppressLockingDbChange || !IsLoaded || _dataService == null) return;
        if (GetSelectedServerId() == 0) return;
        ShowLockingView(LockingLevel.Parent);
        /* The same key as the whole panel: a pick takes the place of a load that still reads the grid for the pick before, and of the list read when
           that has not ended. */
        await LoadShownAsync(nameof(LoadIndexLockingAsync), _lockingDbListDue ? LoadIndexLockingAsync : LoadIndexLockingGridAsync);
    }

    private void IndexLockingGrid_DoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (DataGridRowHit.IsOnRow(e.OriginalSource) && IndexLockingDataGrid.SelectedItem is IndexLockingRow row)
            ShowLockingDetail(row);
    }

    private void LockingBack_Click(object sender, RoutedEventArgs e)
        => ShowLockingView(LockingLevel.Parent);

    private void ShowLockingView(LockingLevel level)
    {
        LockingParentView.Visibility = level == LockingLevel.Parent ? Visibility.Visible : Visibility.Collapsed;
        LockingDetailView.Visibility = level == LockingLevel.Detail ? Visibility.Visible : Visibility.Collapsed;
        LockingBackButton.Visibility = level == LockingLevel.Detail ? Visibility.Visible : Visibility.Collapsed;
        var selectorVisible = level == LockingLevel.Parent ? Visibility.Visible : Visibility.Collapsed;
        LockingDbSelector.Visibility = selectorVisible;
        LockingDbLabel.Visibility = selectorVisible;
        LockingBreadcrumb.Text = level == LockingLevel.Detail ? "Locking & Contention  ›  index detail" : "Locking & Contention";
    }

    private void ShowLockingDetail(IndexLockingRow row)
    {
        LockingDetailPanel.DataContext = row;

        LockingDetailIdentity.Children.Clear();
        AddLockingDetailRow(LockingDetailIdentity, "Database", row.DatabaseName);
        AddLockingDetailRow(LockingDetailIdentity, "Schema", row.SchemaName);
        AddLockingDetailRow(LockingDetailIdentity, "Table", row.TableName);
        AddLockingDetailRow(LockingDetailIdentity, "Index", row.IndexName);
        AddLockingDetailRow(LockingDetailIdentity, "Type", row.IndexTypeDesc);
        AddLockingDetailRow(LockingDetailIdentity, "Reserved (MB)", row.ReservedMb.ToString("N1"));
        AddLockingDetailRow(LockingDetailIdentity, "Rows", row.TotalRows.ToString("N0"));

        LockingDetailCounters.Children.Clear();
        AddLockingDetailRow(LockingDetailCounters, "Row Lock Count", row.RowLockCount.ToString("N0"));
        AddLockingDetailRow(LockingDetailCounters, "Row Lock Wait Count", row.RowLockWaitCount.ToString("N0"));
        AddLockingDetailRow(LockingDetailCounters, "Row Lock Wait (ms)", row.RowLockWaitInMs.ToString("N0"));
        AddLockingDetailRow(LockingDetailCounters, "Page Lock Count", row.PageLockCount.ToString("N0"));
        AddLockingDetailRow(LockingDetailCounters, "Page Lock Wait Count", row.PageLockWaitCount.ToString("N0"));
        AddLockingDetailRow(LockingDetailCounters, "Page Lock Wait (ms)", row.PageLockWaitInMs.ToString("N0"));
        AddLockingDetailRow(LockingDetailCounters, "Lock Escalations", row.IndexLockPromotionCount.ToString("N0"));
        AddLockingDetailRow(LockingDetailCounters, "Page Latch Wait Count", row.PageLatchWaitCount.ToString("N0"));
        AddLockingDetailRow(LockingDetailCounters, "Page Latch Wait (ms)", row.PageLatchWaitInMs.ToString("N0"));
        AddLockingDetailRow(LockingDetailCounters, "Page I/O Latch Wait Count", row.PageIoLatchWaitCount.ToString("N0"));
        AddLockingDetailRow(LockingDetailCounters, "Page I/O Latch Wait (ms)", row.PageIoLatchWaitInMs.ToString("N0"));

        ShowLockingView(LockingLevel.Detail);
    }

    private void AddLockingDetailRow(Panel panel, string label, string value)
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
