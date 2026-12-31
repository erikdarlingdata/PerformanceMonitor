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
using System.Windows.Controls.Primitives;
using System.Windows.Data;
using System.Windows.Input;
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// FinOps Storage Growth sub-tab (parent, object, index drill), a copy of Lite's <c>FinOpsTab.ObjectHeatmap.cs</c> (#1138).
/// Heatmap shaping and rendering use the shared <see cref="FinOpsHeatmapBuilder"/> and <see cref="FinOpsHeatmapRenderer"/>.
/// </summary>
public partial class FinOpsTab
{
    private enum FinOpsStorageDrillLevel { Parent, Objects, Indexes }

    private FinOpsStorageDrillLevel _finopsStorageLevel = FinOpsStorageDrillLevel.Parent;

    /* One sequence per level. */
    private readonly FinOpsLoadSequence _finopsStorageGrowthLoads = new();
    private readonly FinOpsLoadSequence _finopsObjectGrowthLoads = new();
    private readonly FinOpsLoadSequence _finopsObjectIndexLoads = new();

    /* One count text for each drill level. The label on screen is bound to the text of the level it shows. */
    private readonly TextBlock[] _finopsStorageCounts = [.. Enum.GetValues<FinOpsStorageDrillLevel>().Select(_ => new TextBlock())];
    private string _finopsObjDrillDb = "";
    private string _finopsObjDrillSchema = "";
    private string _finopsObjDrillTable = "";

    private FinOpsHeatmapMatrix? _finopsObjHeatmapMatrix;
    private FinOpsHeatmapHandle? _finopsObjHeatmapHandle;
    private ScottPlot.Plottables.Heatmap? _finopsObjHeatmapPlottable;
    private Popup? _finopsObjHeatmapPopup;
    private TextBlock? _finopsObjHeatmapPopupText;
    private DateTime _finopsLastObjHeatmapHover;

    /// <summary>Whole days back for the object heatmap (#5562 R5). The picker is rolling-only in whole days
    /// (<see cref="RollingUnitRule"/>), so the span is the days back, exactly; the round-up is only a guard. The old combo
    /// offered 7, 30 and 90 days; the picker's "1mo" is 30, and any other length is typed.</summary>
    private int GetFinOpsObjectHeatmapDaysBack()
    {
        if (FinOpsObjectHeatmapWindowCombo is null)
        {
            return 30;
        }

        var now = DateTime.UtcNow;
        var (startUtc, _, _) = ViewerTimeRangeWindow.Window(FinOpsObjectHeatmapWindowCombo.Value, now, ViewerTimeHelper.CurrentDisplayZone());
        return Math.Max(1, (int)Math.Ceiling((now - startUtc).TotalDays));
    }

    /// <summary>Refresh-aware load: reloads whichever drill level is currently showing (server tab timer / Refresh).</summary>
    private async Task<bool> LoadFinOpsStorageGrowthActiveAsync() => await LoadFinOpsStorageGrowthActiveAsync(null);

    /* #13891: the newest object growth read was stopped. Behind an open index level it is read again with that level, or by Back when that comes first. */
    private bool _finopsObjectGrowthStopped;
    private int _finopsObjectGrowthReads;

    /// <summary>#8549: each drill level books its reads on the load's clock by name.</summary>
    private async Task<bool> LoadFinOpsStorageGrowthActiveAsync(ViewerLoadTimer? timer)
    {
        switch (_finopsStorageLevel)
        {
            case FinOpsStorageDrillLevel.Objects when !string.IsNullOrEmpty(_finopsObjDrillDb):
                return await LoadFinOpsObjectGrowthTimedAsync(_finopsObjDrillDb, timer);
            case FinOpsStorageDrillLevel.Indexes when !string.IsNullOrEmpty(_finopsObjDrillTable):
                var applied = await LoadFinOpsObjectIndexDetailTimedAsync(_finopsObjDrillDb, _finopsObjDrillSchema, _finopsObjDrillTable, timer);
                return _finopsObjectGrowthStopped && !ViewerReadScope.Current.IsCancellationRequested && _finopsStorageLevel != FinOpsStorageDrillLevel.Parent
                    ? await LoadFinOpsObjectGrowthTimedAsync(_finopsObjDrillDb, timer) | applied
                    : applied;
            default:
                return await LoadFinOpsStorageGrowthAsync(timer);
        }
    }

    private async Task<bool> LoadFinOpsStorageGrowthAsync(ViewerLoadTimer? timer)
    {
        var server = _server;
        var filter = BeginFilteredRead(server, db: null, FinOpsStorageGrowthDataGrid);
        /* The answer binds behind an open drill too: Back shows these rows and starts no read. */
        return await _finopsStorageGrowthLoads.RunAsync(
            async () =>
            {
                var data = await ViewerServerTab.Timed(timer, "storage growth read", _dataService.GetStorageGrowthAsync(server.ServerId, filter, cancellationToken: ViewerReadScope.Current));
                if (data.Count == 0 || data[0].OldSnapshotUtc is not DateTime oldSnapshot) return (Data: data, OldSnapshot: (string?)null);
                var zone = await ViewerServerTab.Timed(timer, "display zone read", _dataService.DisplayDayZoneAsync(server.ServerId, cancellationToken: ViewerReadScope.Current));
                return (Data: data, OldSnapshot: ViewerTimeHelper.FormatForDisplay(oldSnapshot, zone, "yyyy-MM-dd HH:mm"));
            },
            answer => ViewerServerTab.ClientStep(timer, "storage growth bind", () =>
            {
                var data = answer.Data;
                _finopsStorageGrowthFilterMgr!.UpdateData(data);
                FinOpsNoStorageGrowthMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
                FinOpsStorageCount(FinOpsStorageDrillLevel.Parent).Text = PerformanceMonitor.Common.SizeSnapshotAge.CountLine(data.Count, answer.OldSnapshot);

                /* The Note column holds words only for a database whose size leaves its log out, so a server with none gets no
                   empty column. */
                FinOpsStorageGrowthNoteColumn.Visibility = data.Any(r => r.Note != null) ? Visibility.Visible : Visibility.Collapsed;
                MarkShown(FinOpsStorageGrowthDataGrid, server);
            }),
            () => IsPicked(server), () => ShowFailedStorageRead(server, FinOpsStorageDrillLevel.Parent));
    }

    /// <summary>The read of <paramref name="failed"/> failed. The levels that are not on screen lose another server's rows with it.</summary>
    private void ShowFailedStorageRead(DarlingServer server, FinOpsStorageDrillLevel failed)
    {
        FrameworkElement[] panels = [FinOpsStorageGrowthDataGrid, FinOpsObjectGrowthDetailGrid, FinOpsObjectIndexDetailGrid];
        for (var level = 0; level < panels.Length; level++)
        {
            if (level == (int)failed || level != (int)_finopsStorageLevel)
            {
                /* Only the count of the failed level gets the note. */
                ReadParts[panels[level]].Failed(server.ServerId, level == (int)failed ? _bindCount : -1);
            }
        }
    }

    /// <summary>A server change: back to the databases, with no count and no kept rows of the server before.</summary>
    private void ResetFinOpsStorageDrill()
    {
        foreach (var level in Enum.GetValues<FinOpsStorageDrillLevel>())
        {
            FinOpsStorageCount(level).Text = "";
        }

        foreach (var grid in new[] { FinOpsStorageGrowthDataGrid, FinOpsObjectGrowthDetailGrid, FinOpsObjectIndexDetailGrid })
        {
            ReadParts[grid].Forget();
        }

        ShowFinOpsStorageView(FinOpsStorageDrillLevel.Parent);
    }

    /// <summary>Refresh button — reloads whichever drill level is showing (mirrors Lite's RefreshStorageGrowth_Click).</summary>
    private async void FinOpsRefreshStorageGrowth_Click(object sender, RoutedEventArgs e)
        => await RunFinOpsLoad(LoadFinOpsStorageGrowthActiveAsync);

    private TextBlock FinOpsStorageCount(FinOpsStorageDrillLevel level) => _finopsStorageCounts[(int)level];

    private void BindFinOpsStorageCount(FinOpsStorageDrillLevel level) =>
        FinOpsStorageGrowthCountIndicator.SetBinding(TextBlock.TextProperty,
            new Binding(nameof(TextBlock.Text)) { Source = FinOpsStorageCount(level), Mode = BindingMode.TwoWay });

    private void ShowFinOpsStorageView(FinOpsStorageDrillLevel level)
    {
        _finopsStorageLevel = level;
        BindFinOpsStorageCount(level);
        FinOpsStorageParentView.Visibility = level == FinOpsStorageDrillLevel.Parent ? Visibility.Visible : Visibility.Collapsed;
        FinOpsStorageObjectView.Visibility = level == FinOpsStorageDrillLevel.Objects ? Visibility.Visible : Visibility.Collapsed;
        FinOpsStorageIndexView.Visibility = level == FinOpsStorageDrillLevel.Indexes ? Visibility.Visible : Visibility.Collapsed;

        FinOpsStorageBackButton.Visibility = level == FinOpsStorageDrillLevel.Parent ? Visibility.Collapsed : Visibility.Visible;
        var windowVisible = level == FinOpsStorageDrillLevel.Objects ? Visibility.Visible : Visibility.Collapsed;
        FinOpsObjectHeatmapWindowCombo.Visibility = windowVisible;
        FinOpsObjectHeatmapWindowLabel.Visibility = windowVisible;

        FinOpsStorageBreadcrumb.Text = level switch
        {
            FinOpsStorageDrillLevel.Objects => $"Storage Growth  ›  {_finopsObjDrillDb}",
            FinOpsStorageDrillLevel.Indexes => $"Storage Growth  ›  {_finopsObjDrillDb}  ›  {FinOpsHeatmapBuilder.ObjectKey(_finopsObjDrillSchema, _finopsObjDrillTable)}",
            _ => "Storage Growth"
        };
    }

    private async void FinOpsStorageGrowthGrid_DoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (DataGridRowHit.IsOnRow(e.OriginalSource) && FinOpsStorageGrowthDataGrid.SelectedItem is StorageGrowthRow row)
            await DrillFinOpsToObjectsAsync(row.DatabaseName);
    }

    private async void FinOpsStorageGrowthShowObjects_Click(object sender, RoutedEventArgs e)
    {
        if (FinOpsRowFromMenu(sender) is StorageGrowthRow row)
            await DrillFinOpsToObjectsAsync(row.DatabaseName);
    }

    private async void FinOpsObjectGrowthGrid_DoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (DataGridRowHit.IsOnRow(e.OriginalSource) && FinOpsObjectGrowthDetailGrid.SelectedItem is ObjectSizeGrowthRow row)
            await DrillFinOpsToIndexesAsync(row.DatabaseName, row.SchemaName, row.TableName);
    }

    private async void FinOpsStorageGrowthBack_Click(object sender, RoutedEventArgs e)
    {
        if (_finopsStorageLevel == FinOpsStorageDrillLevel.Indexes)
        {
            ShowFinOpsStorageView(FinOpsStorageDrillLevel.Objects);
            if (_finopsObjectGrowthStopped)
            {
                await RunFinOpsLoad(() => LoadFinOpsObjectGrowthAsync(_finopsObjDrillDb));
            }
        }
        else
            ShowFinOpsStorageView(FinOpsStorageDrillLevel.Parent);
    }

    private async void FinOpsObjectHeatmapWindow_Changed(object? sender, TimeRangeChangedEventArgs e)
    {
        if (!IsLoaded) return;
        if (_finopsStorageLevel != FinOpsStorageDrillLevel.Objects || string.IsNullOrEmpty(_finopsObjDrillDb)) return;
        await RunFinOpsLoad(() => LoadFinOpsObjectGrowthAsync(_finopsObjDrillDb));
    }

    private async Task DrillFinOpsToObjectsAsync(string databaseName)
    {
        if (string.IsNullOrEmpty(databaseName)) return;
        _finopsObjDrillDb = databaseName;
        ShowFinOpsStorageView(FinOpsStorageDrillLevel.Objects);
        await RunFinOpsLoad(() => LoadFinOpsObjectGrowthAsync(databaseName));
    }

    private async Task DrillFinOpsToIndexesAsync(string databaseName, string schemaName, string tableName)
    {
        if (string.IsNullOrEmpty(tableName)) return;
        _finopsObjDrillDb = databaseName;
        _finopsObjDrillSchema = schemaName;
        _finopsObjDrillTable = tableName;
        ShowFinOpsStorageView(FinOpsStorageDrillLevel.Indexes);
        await RunFinOpsLoad(() => LoadFinOpsObjectIndexDetailAsync(databaseName, schemaName, tableName));
    }

    /// <summary>The unclocked load. Its name stays the one callers (and tests that reach it by name) know; the clocked form is
    /// <see cref="LoadFinOpsObjectGrowthTimedAsync"/> (#8549).</summary>
    private async Task<bool> LoadFinOpsObjectGrowthAsync(string databaseName) => await LoadFinOpsObjectGrowthTimedAsync(databaseName, null);

    private async Task<bool> LoadFinOpsObjectGrowthTimedAsync(string databaseName, ViewerLoadTimer? timer)
    {
        var server = _server;
        var days = GetFinOpsObjectHeatmapDaysBack();
        /* #13957: the range names the figures too, so another range empties the part as another database does. */
        ReadParts[FinOpsObjectGrowthDetailGrid].Reading((databaseName, FinOpsObjectHeatmapWindowCombo.Value), (server.ServerId, databaseName, FinOpsObjectHeatmapWindowCombo.Value));
        var (level, drilledDb, rangePicked) = (_finopsStorageLevel, _finopsObjDrillDb, StillPicked(server, FinOpsObjectHeatmapWindowCombo));
        var read = ++_finopsObjectGrowthReads;
        _finopsObjectGrowthStopped = false;
        var applied = await _finopsObjectGrowthLoads.RunAsync(
            async () =>
            {
                /* The heatmap's columns are days of the selected time display on this server's clock, the days the FinOps day tables count. The
                   heatmap read needs the zone, so these two reads follow each other. */
                var dayZone = await ViewerServerTab.Timed(timer, "display zone read", _dataService.DisplayDayZoneAsync(server.ServerId, cancellationToken: ViewerReadScope.Current));
                return (Zone: dayZone, Heatmap: await ViewerServerTab.Timed(timer, "object growth read", _dataService.GetObjectGrowthHeatmapDataAsync(server.ServerId, databaseName, dayZone, days, cancellationToken: ViewerReadScope.Current)));
            },
            answer =>
            {
                var (objects, samples) = answer.Heatmap;
                ViewerServerTab.ClientStep(timer, "object growth grid and heatmap", () => BindFinOpsObjectGrowth(databaseName, objects, samples));
                FinOpsStorageCount(FinOpsStorageDrillLevel.Objects).Text = ObjectGrowthText.Count(objects.Count, answer.Heatmap.ObjectCount);
                FinOpsObjectGrowthSpan.Text = ObjectGrowthText.Span(answer.Heatmap.GrowthFrom, answer.Heatmap.GrowthTo,
                    at => ViewerTimeHelper.FormatForDisplay(at, answer.Zone, "yyyy-MM-dd HH:mm"));
                FinOpsObjectGrowthSpan.Visibility = FinOpsObjectGrowthSpan.Text.Length > 0 ? Visibility.Visible : Visibility.Collapsed;
                MarkShown(FinOpsObjectGrowthDetailGrid, server);
            },
            /* The index level is a drill of these rows and Back returns to them, so they bind behind it, and in front when Back comes first. */
            () => rangePicked() && _finopsObjDrillDb == drilledDb && (_finopsStorageLevel == level || _finopsStorageLevel != FinOpsStorageDrillLevel.Parent),
            () => ShowFailedStorageRead(server, FinOpsStorageDrillLevel.Objects));
        if (read == _finopsObjectGrowthReads)
        {
            _finopsObjectGrowthStopped = ViewerReadScope.Current.IsCancellationRequested;
        }

        return applied;
    }

    private void BindFinOpsObjectGrowth(string databaseName, List<ObjectSizeGrowthRow> objects, List<FinOpsObjectDaySample> samples)
    {
        /* One canonical, deterministic top-of-chart-first ranking drives BOTH the companion grid and the
           heatmap rows, so they can never disagree (and stay identical across Dashboard/Lite). */
        var orderedKeys = FinOpsHeatmapBuilder.RankTopGrowers(
            objects.Select(o => (FinOpsHeatmapBuilder.ObjectKey(o.SchemaName, o.TableName), (double)(o.Growth30dMb ?? 0m))), objects.Count);
        var byKey = objects.ToDictionary(o => FinOpsHeatmapBuilder.ObjectKey(o.SchemaName, o.TableName));
        var orderedObjects = orderedKeys.Select(k => byKey[k]).ToList();

        FinOpsObjectGrowthDetailGrid.ItemsSource = orderedObjects;
        FinOpsObjectGrowthNoDataMessage.Visibility = orderedObjects.Count == 0 ? Visibility.Visible : Visibility.Collapsed;

        /* Heatmap rows are bottom-to-top: the renderer flips vertically (row 0 = bottom), so reverse the
           top-first ranking to put the biggest grower at the TOP of the chart. */
        var rowKeysBottomToTop = Enumerable.Reverse(orderedKeys).ToList();
        _finopsObjHeatmapMatrix = FinOpsHeatmapBuilder.BuildMatrix(rowKeysBottomToTop, samples);
        _finopsObjHeatmapHandle = FinOpsHeatmapRenderer.Render(
            FinOpsObjectGrowthHeatmapChart,
            _finopsObjHeatmapMatrix,
            "Reserved (MB)",
            $"{databaseName}: Object Reserved Footprint",
            _finopsObjHeatmapHandle);
        _finopsObjHeatmapPlottable = _finopsObjHeatmapHandle.Plottable;
        /* The hover reads the matrix the chart drew, whose columns include the days with no sample. */
        _finopsObjHeatmapMatrix = _finopsObjHeatmapHandle.Matrix ?? _finopsObjHeatmapMatrix;
    }

    /// <summary>Nothing is known of the drilled database, so the chart has no title and its hover text closes.</summary>
    private void EmptyFinOpsObjectGrowth()
    {
        if (_finopsObjHeatmapPopup is not null) _finopsObjHeatmapPopup.IsOpen = false;
        HideNote(FinOpsObjectGrowthSpan);
        if (FinOpsObjectGrowthDetailGrid.ItemsSource is null) return;
        BindFinOpsObjectGrowth("", [], []);
        FinOpsObjectGrowthHeatmapChart.Plot.Title("");
        FinOpsObjectGrowthHeatmapChart.Refresh();
    }

    private async Task<bool> LoadFinOpsObjectIndexDetailAsync(string databaseName, string schemaName, string tableName)
        => await LoadFinOpsObjectIndexDetailTimedAsync(databaseName, schemaName, tableName, null);

    private async Task<bool> LoadFinOpsObjectIndexDetailTimedAsync(string databaseName, string schemaName, string tableName, ViewerLoadTimer? timer)
    {
        var server = _server;
        var table = (server.ServerId, databaseName, schemaName, tableName);
        ReadParts[FinOpsObjectIndexDetailGrid].Reading(table, table);
        var drilled = (_finopsStorageLevel, _finopsObjDrillDb, _finopsObjDrillSchema, _finopsObjDrillTable);
        return await _finopsObjectIndexLoads.RunAsync(
            () => ViewerServerTab.Timed(timer, "index detail read", _dataService.GetObjectIndexDetailWithNoteAsync(server.ServerId, databaseName, schemaName, tableName, cancellationToken: ViewerReadScope.Current)),
            read => ViewerServerTab.ClientStep(timer, "index detail bind", () =>
            {
                var data = read.Rows;
                FinOpsObjectIndexDetailGrid.ItemsSource = data;
                FinOpsStorageCount(FinOpsStorageDrillLevel.Indexes).Text = data.Count > 0 ? PerformanceMonitor.Common.CountText.Plural(data.Count, "index", "indexes") + (read.SecondaryNote is { } note ? ". " + note : "") : "";
                FinOpsObjectIndexNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
                MarkShown(FinOpsObjectIndexDetailGrid, server);
            }),
            () => IsPicked(server) && (_finopsStorageLevel, _finopsObjDrillDb, _finopsObjDrillSchema, _finopsObjDrillTable) == drilled,
            () => ShowFailedStorageRead(server, FinOpsStorageDrillLevel.Indexes));
    }

    /// <summary>Finds the row a FinOps context-menu item was opened on (menu placed on the DataGridRow via its RowStyle).</summary>
    private static object? FinOpsRowFromMenu(object sender)
    {
        if (sender is MenuItem menuItem && menuItem.Parent is ContextMenu contextMenu)
        {
            if (contextMenu.PlacementTarget is DataGridRow row) return row.DataContext;
            if (contextMenu.PlacementTarget is DataGrid grid) return grid.CurrentCell.Item ?? grid.SelectedItem;
        }
        return null;
    }

    // ── Heatmap hover (copied from Lite; the popup shows object | day | reserved MB under the cursor) ──

    private void EnsureFinOpsObjHeatmapPopup()
    {
        if (_finopsObjHeatmapPopup != null) return;
        _finopsObjHeatmapPopupText = new TextBlock
        {
            Foreground = new SolidColorBrush(Color.FromRgb(0xE0, 0xE0, 0xE0)),
            FontSize = 13,
            MaxWidth = 460,
            TextTrimming = TextTrimming.CharacterEllipsis
        };
        _finopsObjHeatmapPopup = new Popup
        {
            PlacementTarget = FinOpsObjectGrowthHeatmapChart,
            Placement = PlacementMode.Relative,
            IsHitTestVisible = false,
            AllowsTransparency = true,
            Child = new Border
            {
                Background = new SolidColorBrush(Color.FromRgb(0x33, 0x33, 0x33)),
                BorderBrush = new SolidColorBrush(Color.FromRgb(0x55, 0x55, 0x55)),
                BorderThickness = new Thickness(1),
                CornerRadius = new CornerRadius(3),
                Padding = new Thickness(8, 4, 8, 4),
                Child = _finopsObjHeatmapPopupText
            }
        };
    }

    private void FinOpsObjectHeatmapChart_MouseLeave(object sender, MouseEventArgs e)
    {
        if (_finopsObjHeatmapPopup != null) _finopsObjHeatmapPopup.IsOpen = false;
    }

    private void FinOpsObjectHeatmapChart_MouseMove(object sender, MouseEventArgs e)
    {
        EnsureFinOpsObjHeatmapPopup();
        if (_finopsObjHeatmapPopup == null || _finopsObjHeatmapPopupText == null || _finopsObjHeatmapPlottable == null) return;
        if (_finopsObjHeatmapMatrix == null || _finopsObjHeatmapMatrix.IsEmpty) return;

        var now = DateTime.UtcNow;
        if ((now - _finopsLastObjHeatmapHover).TotalMilliseconds < 50) return;
        _finopsLastObjHeatmapHover = now;

        var pos = e.GetPosition(FinOpsObjectGrowthHeatmapChart);
        var dpi = VisualTreeHelper.GetDpi(FinOpsObjectGrowthHeatmapChart);
        var pixel = new ScottPlot.Pixel((float)(pos.X * dpi.DpiScaleX), (float)(pos.Y * dpi.DpiScaleY));
        var coords = FinOpsObjectGrowthHeatmapChart.Plot.GetCoordinates(pixel);

        int numRows = _finopsObjHeatmapMatrix.Intensities.GetLength(0);
        int numCols = _finopsObjHeatmapMatrix.Intensities.GetLength(1);

        var (col, rowIdx) = _finopsObjHeatmapPlottable.GetIndexes(coords);
        int row = (numRows - 1) - rowIdx; // FlipVertically

        if (row < 0 || row >= numRows || col < 0 || col >= numCols)
        {
            _finopsObjHeatmapPopup.IsOpen = false;
            return;
        }

        double mb = _finopsObjHeatmapMatrix.Intensities[row, col];
        var day = _finopsObjHeatmapMatrix.Days[col];
        if (mb <= 0)
        {
            /* A blank cell on a day some object has a sample for says nothing. A day with no sample for any object is a
               collection gap, and the popup says so. */
            if (!FinOpsHeatmapBuilder.IsGapDay(_finopsObjHeatmapMatrix, col))
            {
                _finopsObjHeatmapPopup.IsOpen = false;
                return;
            }

            _finopsObjHeatmapPopupText.Text = $"{day:M/d}  |  no sample collected";
        }
        else
        {
            var label = row < _finopsObjHeatmapMatrix.RowLabels.Length ? _finopsObjHeatmapMatrix.RowLabels[row] : "?";
            _finopsObjHeatmapPopupText.Text = $"{label}  |  {day:M/d}  |  {mb:N1} MB reserved";
        }

        _finopsObjHeatmapPopup.HorizontalOffset = pos.X + 15;
        _finopsObjHeatmapPopup.VerticalOffset = pos.Y + 15;
        _finopsObjHeatmapPopup.IsOpen = true;
    }
}
