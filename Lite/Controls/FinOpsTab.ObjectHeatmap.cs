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
using System.Windows.Controls.Primitives;
using System.Windows.Data;
using System.Windows.Input;
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// #1138: the Storage Growth tab's parent, object and index drill. Heatmap shaping is shared via
/// <see cref="FinOpsHeatmapBuilder"/> and <see cref="FinOpsHeatmapRenderer"/> so Dashboard and Lite render identically.
/// </summary>
public partial class FinOpsTab : UserControl
{
    private enum StorageDrillLevel { Parent, Objects, Indexes }

    private StorageDrillLevel _storageLevel = StorageDrillLevel.Parent;

    /* One count text for each drill level. The label on screen is bound to the text of the level it shows. */
    private readonly TextBlock[] _storageCounts = [.. Enum.GetValues<StorageDrillLevel>().Select(_ => new TextBlock())];
    private string _objDrillDb = "";
    private string _objDrillSchema = "";
    private string _objDrillTable = "";

    private FinOpsHeatmapMatrix? _objHeatmapMatrix;
    private FinOpsHeatmapHandle? _objHeatmapHandle;
    private ScottPlot.Plottables.Heatmap? _objHeatmapPlottable;
    private Popup? _objHeatmapPopup;
    private TextBlock? _objHeatmapPopupText;
    private DateTime _lastObjHeatmapHover;

    /// <summary>The heatmap reads whole days (#5562): the picker's range rounded up to days, at least 1; 30 when it cannot be used right now.</summary>
    private int GetObjectHeatmapDaysBack() =>
        Math.Max(1, (int)Math.Ceiling(LiteTimeRange.HoursBackOf(ObjectHeatmapWindowPicker, 720) / 24.0));

    /// <summary>A server change: back to the databases, with no count and no kept rows of the server before.</summary>
    private void ResetStorageDrill()
    {
        _objDrillDb = _objDrillSchema = _objDrillTable = "";
        foreach (var level in Enum.GetValues<StorageDrillLevel>())
        {
            StorageCount(level).Text = "";
        }

        foreach (var grid in new[] { StorageGrowthDataGrid, ObjectGrowthDetailGrid, ObjectIndexDetailGrid })
        {
            ReadParts[grid].Forget();
        }

        ShowStorageView(StorageDrillLevel.Parent);
    }

    private TextBlock StorageCount(StorageDrillLevel level) => _storageCounts[(int)level];

    private void BindStorageCount(StorageDrillLevel level) =>
        StorageGrowthCountIndicator.SetBinding(TextBlock.TextProperty,
            new Binding(nameof(TextBlock.Text)) { Source = StorageCount(level), Mode = BindingMode.TwoWay });

    private void ShowStorageView(StorageDrillLevel level)
    {
        _storageLevel = level;
        BindStorageCount(level);
        StorageParentView.Visibility = level == StorageDrillLevel.Parent ? Visibility.Visible : Visibility.Collapsed;
        StorageObjectView.Visibility = level == StorageDrillLevel.Objects ? Visibility.Visible : Visibility.Collapsed;
        StorageIndexView.Visibility = level == StorageDrillLevel.Indexes ? Visibility.Visible : Visibility.Collapsed;

        StorageBackButton.Visibility = level == StorageDrillLevel.Parent ? Visibility.Collapsed : Visibility.Visible;
        var windowVisible = level == StorageDrillLevel.Objects ? Visibility.Visible : Visibility.Collapsed;
        ObjectHeatmapWindowPicker.Visibility = windowVisible;
        ObjectHeatmapWindowLabel.Visibility = windowVisible;

        StorageBreadcrumb.Text = level switch
        {
            StorageDrillLevel.Objects => $"Storage Growth  ›  {_objDrillDb}",
            StorageDrillLevel.Indexes => $"Storage Growth  ›  {_objDrillDb}  ›  {FinOpsHeatmapBuilder.ObjectKey(_objDrillSchema, _objDrillTable)}",
            _ => "Storage Growth"
        };
    }

    private async void StorageGrowthGrid_DoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (DataGridRowHit.IsOnRow(e.OriginalSource) && StorageGrowthDataGrid.SelectedItem is StorageGrowthRow row)
            await DrillToObjectsAsync(row.DatabaseName);
    }

    private async void StorageGrowthShowObjects_Click(object sender, RoutedEventArgs e)
    {
        if (GetFinOpsRow(sender) is StorageGrowthRow row)
            await DrillToObjectsAsync(row.DatabaseName);
    }

    private async void ObjectGrowthGrid_DoubleClick(object sender, MouseButtonEventArgs e)
    {
        if (DataGridRowHit.IsOnRow(e.OriginalSource) && ObjectGrowthDetailGrid.SelectedItem is ObjectSizeGrowthRow row)
            await DrillToIndexesAsync(row.DatabaseName, row.SchemaName, row.TableName);
    }

    private void StorageGrowthBack_Click(object sender, RoutedEventArgs e)
    {
        if (_storageLevel == StorageDrillLevel.Indexes)
            ShowStorageView(StorageDrillLevel.Objects);
        else
            ShowStorageView(StorageDrillLevel.Parent);
    }

    private async void ObjectHeatmapWindow_RangeChanged(object? sender, TimeRangeChangedEventArgs e)
    {
        if (!IsLoaded || _dataService == null) return;
        if (_storageLevel != StorageDrillLevel.Objects || string.IsNullOrEmpty(_objDrillDb)) return;
        await LoadShownObjectsAsync();
    }

    private async Task DrillToObjectsAsync(string databaseName)
    {
        if (string.IsNullOrEmpty(databaseName)) return;
        var serverId = GetSelectedServerId();
        if (serverId == 0) return;
        _objDrillDb = databaseName;
        ShowStorageView(StorageDrillLevel.Objects);
        await LoadShownObjectsAsync();
    }

    /* A stopped drill reads again only while its level is still open (#13891). The objects stay behind the index level. */
    private Task LoadShownObjectsAsync() => LoadShownAsync(nameof(LoadObjectGrowthAsync), serverId =>
        _storageLevel == StorageDrillLevel.Parent ? Task.CompletedTask : LoadObjectGrowthAsync(serverId, _objDrillDb));

    private Task LoadShownIndexesAsync() => LoadShownAsync(nameof(LoadObjectIndexDetailAsync), serverId =>
        _storageLevel != StorageDrillLevel.Indexes ? Task.CompletedTask : LoadObjectIndexDetailAsync(serverId, _objDrillDb, _objDrillSchema, _objDrillTable));

    private async Task DrillToIndexesAsync(string databaseName, string schemaName, string tableName)
    {
        if (string.IsNullOrEmpty(tableName)) return;
        var serverId = GetSelectedServerId();
        if (serverId == 0) return;
        _objDrillDb = databaseName;
        _objDrillSchema = schemaName;
        _objDrillTable = tableName;
        ShowStorageView(StorageDrillLevel.Indexes);
        await LoadShownIndexesAsync();
    }

    private async Task LoadObjectGrowthAsync(int serverId, string databaseName)
    {
        if (_dataService == null) return;

        var gen = _loads.Claim(nameof(LoadObjectGrowthAsync));
        /* #13957: the range names the figures too, so another range empties the part as another database does. */
        ReadParts[ObjectGrowthDetailGrid].Reading((databaseName, ObjectHeatmapWindowPicker.Value), (serverId, databaseName, ObjectHeatmapWindowPicker.Value));
        var (level, drilled) = (_storageLevel, (GetSelectedServerId(), _objDrillDb));
        /* The index level is a drill of these rows and Back returns to them, so they bind behind it. */
        bool Left() => (GetSelectedServerId(), _objDrillDb) != drilled || (_storageLevel != level && _storageLevel == StorageDrillLevel.Parent);

        try
        {
            var days = GetObjectHeatmapDaysBack();
            /* The heatmap's columns are days of the selected time display on the selected server's clock, the days the FinOps day tables count. */
            var dayZone = await SelectedServerDayZoneAsync(serverId);
            var heatmap = await Task.Run(() => _dataService.GetObjectGrowthHeatmapDataAsync(serverId, databaseName, days, dayZone: dayZone));
            if (_loads.Superseded(nameof(LoadObjectGrowthAsync), gen)) return;
            if (Left()) return;
            var (objects, samples) = heatmap;

            // One canonical, deterministic top-of-chart-first ranking drives BOTH the companion grid and
            // the heatmap rows, so they can never disagree (and stay identical across Dashboard/Lite).
            var orderedKeys = FinOpsHeatmapBuilder.RankTopGrowers(
                objects.Select(o => (FinOpsHeatmapBuilder.ObjectKey(o.SchemaName, o.TableName), (double)(o.Growth30dMb ?? 0m))), objects.Count);
            var byKey = objects.ToDictionary(o => FinOpsHeatmapBuilder.ObjectKey(o.SchemaName, o.TableName));
            var orderedObjects = orderedKeys.Select(k => byKey[k]).ToList();

            ObjectGrowthDetailGrid.ItemsSource = orderedObjects;
            StorageCount(StorageDrillLevel.Objects).Text = ObjectGrowthText.Count(orderedObjects.Count, heatmap.ObjectCount);
            ObjectGrowthSpan.Text = ObjectGrowthText.Span(heatmap.GrowthFrom, heatmap.GrowthTo,
                at => ServerTimeHelper.FormatInstant(at, dayZone, "yyyy-MM-dd HH:mm"));
            ObjectGrowthSpan.Visibility = ObjectGrowthSpan.Text.Length > 0 ? Visibility.Visible : Visibility.Collapsed;
            ObjectGrowthNoDataMessage.Visibility = orderedObjects.Count == 0 ? Visibility.Visible : Visibility.Collapsed;

            RenderObjectHeatmap(databaseName, orderedKeys, samples);
            MarkShown(ObjectGrowthDetailGrid, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* Stopped, as in LoadUtilizationAsync. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load object growth heatmap: {ex.Message}", ex);
            if (!Left()) ShowFailedRead(nameof(LoadObjectGrowthAsync), gen, serverId, ObjectGrowthDetailGrid);
        }
    }

    private void RenderObjectHeatmap(string databaseName, IReadOnlyList<string> orderedKeys, IReadOnlyList<FinOpsObjectDaySample> samples)
    {
        // Heatmap rows are bottom-to-top: the renderer flips vertically (row 0 = bottom), so reverse
        // the top-first ranking to put the biggest grower at the TOP of the chart.
        var rowKeysBottomToTop = Enumerable.Reverse(orderedKeys).ToList();
        _objHeatmapMatrix = FinOpsHeatmapBuilder.BuildMatrix(rowKeysBottomToTop, samples);
        _objHeatmapHandle = FinOpsHeatmapRenderer.Render(
            ObjectGrowthHeatmapChart,
            _objHeatmapMatrix,
            "Reserved (MB)",
            $"{databaseName}: Object Reserved Footprint",
            _objHeatmapHandle);
        _objHeatmapPlottable = _objHeatmapHandle.Plottable;
        /* The hover reads the matrix the chart drew, whose columns include the days with no sample. */
        _objHeatmapMatrix = _objHeatmapHandle.Matrix ?? _objHeatmapMatrix;
    }

    /// <summary>Nothing is known of the drilled database, so the chart has no title and its hover text closes.</summary>
    private void EmptyObjectHeatmap()
    {
        if (_objHeatmapPopup is not null) _objHeatmapPopup.IsOpen = false;
        if (_objHeatmapHandle is null) return;
        RenderObjectHeatmap("", [], []);
        ObjectGrowthHeatmapChart.Plot.Title("");
        ObjectGrowthHeatmapChart.Refresh();
    }

    private async Task LoadObjectIndexDetailAsync(int serverId, string databaseName, string schemaName, string tableName)
    {
        if (_dataService == null) return;

        var gen = _loads.Claim(nameof(LoadObjectIndexDetailAsync));
        var table = (serverId, databaseName, schemaName, tableName);
        ReadParts[ObjectIndexDetailGrid].Reading(table, table);
        var drilled = (GetSelectedServerId(), _storageLevel, _objDrillDb, _objDrillSchema, _objDrillTable);
        bool Left() => (GetSelectedServerId(), _storageLevel, _objDrillDb, _objDrillSchema, _objDrillTable) != drilled;

        try
        {
            var (data, secondaryNote) = await Task.Run(() => _dataService.GetObjectIndexDetailWithNoteAsync(serverId, databaseName, schemaName, tableName));
            if (_loads.Superseded(nameof(LoadObjectIndexDetailAsync), gen)) return;
            if (Left()) return;
            ObjectIndexDetailGrid.ItemsSource = data;
            StorageCount(StorageDrillLevel.Indexes).Text = data.Count > 0 ? CountText.Plural(data.Count, "index", "indexes") + (secondaryNote is null ? "" : ". " + secondaryNote) : "";
            ObjectIndexNoDataMessage.Visibility = data.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            MarkShown(ObjectIndexDetailGrid, serverId, gen);
        }
        catch (Exception) when (ReadScope.IsCancelled)
        {
            /* Stopped, as in LoadUtilizationAsync. */
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to load object index detail: {ex.Message}", ex);
            if (!Left()) ShowFailedRead(nameof(LoadObjectIndexDetailAsync), gen, serverId, ObjectIndexDetailGrid);
        }
    }

    // ── Heatmap hover ──

    private void EnsureObjHeatmapPopup()
    {
        if (_objHeatmapPopup != null) return;
        _objHeatmapPopupText = new TextBlock
        {
            Foreground = new SolidColorBrush(Color.FromRgb(0xE0, 0xE0, 0xE0)),
            FontSize = 13,
            MaxWidth = 460,
            TextTrimming = TextTrimming.CharacterEllipsis
        };
        _objHeatmapPopup = new Popup
        {
            PlacementTarget = ObjectGrowthHeatmapChart,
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
                Child = _objHeatmapPopupText
            }
        };
    }

    private void ObjectHeatmapChart_MouseLeave(object sender, MouseEventArgs e)
    {
        if (_objHeatmapPopup != null) _objHeatmapPopup.IsOpen = false;
    }

    private void ObjectHeatmapChart_MouseMove(object sender, MouseEventArgs e)
    {
        EnsureObjHeatmapPopup();
        if (_objHeatmapPopup == null || _objHeatmapPopupText == null || _objHeatmapPlottable == null) return;
        if (_objHeatmapMatrix == null || _objHeatmapMatrix.IsEmpty) return;

        var now = DateTime.UtcNow;
        if ((now - _lastObjHeatmapHover).TotalMilliseconds < 50) return;
        _lastObjHeatmapHover = now;

        var pos = e.GetPosition(ObjectGrowthHeatmapChart);
        var dpi = VisualTreeHelper.GetDpi(ObjectGrowthHeatmapChart);
        var pixel = new ScottPlot.Pixel((float)(pos.X * dpi.DpiScaleX), (float)(pos.Y * dpi.DpiScaleY));
        var coords = ObjectGrowthHeatmapChart.Plot.GetCoordinates(pixel);

        int numRows = _objHeatmapMatrix.Intensities.GetLength(0);
        int numCols = _objHeatmapMatrix.Intensities.GetLength(1);

        var (col, rowIdx) = _objHeatmapPlottable.GetIndexes(coords);
        int row = (numRows - 1) - rowIdx; // FlipVertically

        if (row < 0 || row >= numRows || col < 0 || col >= numCols)
        {
            _objHeatmapPopup.IsOpen = false;
            return;
        }

        double mb = _objHeatmapMatrix.Intensities[row, col];
        var day = _objHeatmapMatrix.Days[col];
        if (mb <= 0)
        {
            /* A blank cell on a day some object has a sample for says nothing. A day with no sample for any object is a
               collection gap, and the popup says so. */
            if (!FinOpsHeatmapBuilder.IsGapDay(_objHeatmapMatrix, col))
            {
                _objHeatmapPopup.IsOpen = false;
                return;
            }

            _objHeatmapPopupText.Text = $"{day:M/d}  |  no sample collected";
        }
        else
        {
            var label = row < _objHeatmapMatrix.RowLabels.Length ? _objHeatmapMatrix.RowLabels[row] : "?";
            _objHeatmapPopupText.Text = $"{label}  |  {day:M/d}  |  {mb:N1} MB reserved";
        }

        _objHeatmapPopup.HorizontalOffset = pos.X + 15;
        _objHeatmapPopup.VerticalOffset = pos.Y + 15;
        _objHeatmapPopup.IsOpen = true;
    }
}
