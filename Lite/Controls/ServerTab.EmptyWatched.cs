/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// #12948: an empty grid, panel or strip says how much of its range was watched, in place of its all-clear. The banner above does not repeat it.
/// </summary>
public partial class ServerTab : UserControl
{
    /* The newest load of each surface, so a verdict that lands late never words a newer load's rows. */
    private static readonly ConditionalWeakTable<DependencyObject, object> s_emptyLoads = new();

    /* The strips whose empty text already says what the banner would. */
    private readonly HashSet<TimeRangeSlicerControl> _unwatchedStrips = [];

    private int _queryStoreGridRows;

    private static object BeginEmptyLoad(DependencyObject surface)
    {
        var load = new object();
        s_emptyLoads.AddOrUpdate(surface, load);
        return load;
    }

    private static bool IsNewestLoad(DependencyObject surface, object load) =>
        s_emptyLoads.TryGetValue(surface, out var newest) && ReferenceEquals(newest, load);

    /// <summary>
    /// Runs <paramref name="judge"/> (the banner step). An empty surface stays blank until the verdict is there, then
    /// <paramref name="say"/> gets its sentence, or null for the surface's own text. A judge that throws leaves the unknown sentence.
    /// </summary>
    private static async Task WordWhenJudgedAsync(
        DependencyObject surface, TextBlock banner, bool empty, Func<Task<WatchVerdict?>> judge, Action<string?> say)
    {
        var load = BeginEmptyLoad(surface);
        if (!empty)
        {
            await judge();
            return;
        }

        say(" ");
        var watched = (WatchVerdict?)WatchVerdict.Unknown;
        try
        {
            watched = await judge();
        }
        finally
        {
            /* A cancelled pass is replayed, and the replay words the surface. */
            if (!ReadScope.IsCancelled && IsNewestLoad(surface, load))
            {
                say(watched?.Sentence);
                if (watched?.Sentence is not null)
                {
                    banner.Visibility = Visibility.Collapsed;
                }
            }
        }
    }

    /// <summary>Words a grid that shows its text through <see cref="EmptyState"/>. Call it right after the rows are bound.</summary>
    internal static Task ShowEmptyGridWatchedAsync(DataGrid grid, TextBlock banner, int rows, string ownText, Func<Task<WatchVerdict?>> judge) =>
        WordWhenJudgedAsync(grid, banner, rows == 0, judge, sentence =>
        {
            EmptyState.SetText(grid, sentence ?? ownText);
            EmptyState.Show(grid, isEmpty: true);
        });

    /// <summary>
    /// <see cref="ShowEmptyGridWatchedAsync(DataGrid, TextBlock, int, string, Func{Task{WatchVerdict?}})"/> for a grid whose collector can have a
    /// note (an engine gap, a skipped run, no run, nothing collected), which says more than the verdict.
    /// </summary>
    private Task ShowEmptyGridWatchedAsync(
        DataGrid grid, TextBlock banner, string collectorName, int rows, string ownText, Func<Task<WatchVerdict?>> judge)
    {
        string? note = null;
        return WordWhenJudgedAsync(grid, banner, rows == 0,
            async () =>
            {
                note = rows == 0 ? await GridNoteAsync(collectorName) : null;
                var watched = await judge();
                return note is null ? watched : null;
            },
            sentence =>
            {
                EmptyState.SetText(grid, note ?? sentence ?? ownText);
                EmptyState.Show(grid, isEmpty: true);
            });
    }

    /// <summary>
    /// Words a panel's <c>NoDataMessage</c>. Any other text already in it (an engine gap, a skipped run, a collector that never ran,
    /// nothing collected) says more and stays.
    /// </summary>
    internal static Task ShowEmptyPanelWatchedAsync(TextBlock message, TextBlock banner, Func<Task<WatchVerdict?>> judge)
    {
        if (message.Tag is not string ownText)
        {
            message.Tag = ownText = message.Text;
        }

        return WordWhenJudgedAsync(message, banner, message.Visibility == Visibility.Visible && Says(message, ownText), judge,
            sentence => EmptyState.SetMessage(message, sentence ?? ownText));
    }

    /// <summary>
    /// Words an empty strip. <paramref name="outranks"/> (an engine gap or nothing collected) says more than the verdict.
    /// <paramref name="load"/> is the strip's <see cref="BeginStripLoad"/>.
    /// </summary>
    private async Task ShowEmptyStripWatchedAsync(
        TimeRangeSlicerControl strip, object load, TextBlock banner, string ownText, string? outranks, Func<Task<WatchVerdict?>> judge)
    {
        WatchVerdict? watched = null;
        if (outranks is null)
        {
            try
            {
                watched = await judge();
            }
            catch (Exception ex) when (ex is not OperationCanceledException && !ReadScope.IsCancelled)
            {
                AppLogger.Info("ServerTab", $"[{_server.DisplayName}] the watched range read failed: {ex.Message}");
                watched = WatchVerdict.Unknown;
            }
        }

        if (ReadScope.IsCancelled || !IsNewestLoad(strip, load))
        {
            return;
        }

        strip.ShowEmpty(outranks ?? watched?.Sentence ?? ownText);
        if (watched?.Sentence is not null || NothingNote is not null)
        {
            _unwatchedStrips.Add(strip);
            banner.Visibility = Visibility.Collapsed;
        }
    }

    private object BeginStripLoad(TimeRangeSlicerControl strip)
    {
        _unwatchedStrips.Remove(strip);
        return BeginEmptyLoad(strip);
    }

    /// <summary>The banner of a grid whose empty text is its strip's: hidden when the strip already carries the sentence.</summary>
    private void HideBannerSaidByStrip(TimeRangeSlicerControl strip, TextBlock banner, int rows)
    {
        if (rows == 0 && _unwatchedStrips.Contains(strip))
        {
            banner.Visibility = Visibility.Collapsed;
        }
    }

    /// <summary>
    /// #13021: a trend's points, and for a trend without one why its chart is not an all-clear. Judged before the draw, so a refresh never
    /// flashes the plain empty chart over a range nobody watched.
    /// </summary>
    private static async Task<(List<QueryTrendPoint> Points, string? Unwatched)> WithWatchAsync(Task<List<QueryTrendPoint>> read, Func<Task<string?>> unwatched)
    {
        var points = await read;
        return (points, points.Count > 0 ? null : await unwatched());
    }

    /// <summary>What an empty trend chart says: an engine gap or nothing collected first, then how much was watched, or null for an all-clear.</summary>
    private async Task<string?> TrendUnwatchedAsync(string collectorName, DateTime startUtc, DateTime endUtc)
    {
        var outranks = EmptyPanelText(collectorName, 0, "");
        if (outranks.Length > 0)
        {
            return outranks;
        }

        var watched = await JudgeCollectorAsync(collectorName, startUtc, endUtc);
        /* A superseded pass draws nothing over the newer one. */
        ReadScope.Current.ThrowIfCancellationRequested();
        return watched?.Sentence;
    }

    /// <summary>The verdict of a collector whose relation has none of its own (query_stats, query_store), in this tab's zone.</summary>
    private Task<WatchVerdict?> JudgeCollectorAsync(string collectorName, DateTime startUtc, DateTime endUtc)
    {
        var zone = GetPickerZone();
        return Task.Run(async () => (WatchVerdict?)await _dataService.JudgeWatchedRangeAsync(_serverId, collectorName, startUtc, endUtc,
            t => DisplayZone.Format(t, zone, "yyyy-MM-dd HH:mm:ss")));
    }
}
