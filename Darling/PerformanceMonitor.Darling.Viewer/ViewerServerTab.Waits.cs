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
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Wait Stats inner tab: Lite's wait-stats picker and chart with reads on PostgreSQL, windowed on the toolbar range.
/// The picker defaults to the poison / usual-suspect / PAGELATCH_ waits, checks to the top, and has a search
/// filter and "Top Waits" / "Clear All" (which clears only the filtered set). A reentrancy guard covers programmatic checkbox
/// writes. The chart update is generation-guarded and batched, capped at <see cref="PickerLimits.WaitTypes"/> series with an ms/sec and ms/wait metric swap.
/// </summary>
public partial class ViewerServerTab
{
    /* ========== Wait Stats Picker ========== */

    /* SeriesColors (the shared cycling palette) is declared once in ViewerServerTab.Charts.cs. */

    private static readonly string[] PoisonWaits = { "THREADPOOL", "RESOURCE_SEMAPHORE", "RESOURCE_SEMAPHORE_QUERY_COMPILE" };
    private static readonly string[] UsualSuspectWaits = { "SOS_SCHEDULER_YIELD", "CXPACKET", "CXCONSUMER", "PAGEIOLATCH_SH", "PAGEIOLATCH_EX", "WRITELOG" };
    private static readonly string[] UsualSuspectPrefixes = { "PAGELATCH_" };

    private List<SelectableItem> _waitTypeItems = new();
    private List<string> _waitTypesByWaitTime = new();
    private bool _isUpdatingWaitTypeSelection;
    private int _waitStatsPickerGen;
    private ChartHoverHelper? _waitStatsHover;

    internal static HashSet<string> GetDefaultWaitTypes(List<string> availableWaitTypes)
    {
        var defaults = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var w in PoisonWaits)
            if (availableWaitTypes.Contains(w)) defaults.Add(w);
        foreach (var w in UsualSuspectWaits)
            if (availableWaitTypes.Contains(w)) defaults.Add(w);
        foreach (var prefix in UsualSuspectPrefixes)
            foreach (var w in availableWaitTypes)
                if (defaults.Count < PickerLimits.WaitTypes && w.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
                    defaults.Add(w);
        int added = 0;
        foreach (var w in availableWaitTypes)
        {
            if (defaults.Count >= PickerLimits.WaitTypes) break;
            if (added >= 10) break;
            if (defaults.Add(w)) { added++; }
        }
        return defaults;
    }

    /// <summary>
    /// Loads the Wait Stats tab: fetches the distinct wait types over the toolbar window, repopulates the picker keeping the
    /// selection, and redraws. The hover helper is created on first load.
    /// </summary>
    private async Task LoadWaitStatsAsync(ViewerLoadTimer? timer = null)
    {
        _waitStatsHover ??= new ChartHoverHelper(WaitStatsChart, "ms/sec", displayZone: ViewerTimeHelper.CurrentDisplayZone);

        /* The old note names another read's range, also when this list read fails (#13813). A chart read still running is of that range too. */
        _waitStatsPickerGen++;
        ShowNoLineNote(WaitTypeNoteText, PickerLimits.NoWaitIntervalLead, []);
        var (startUtc, endUtc) = GetWindowUtc();
        var waitTypes = await Timed(timer, "Wait Stats picker read", WaitStatsReads.DistinctWaitTypes(startUtc, endUtc));
        ClientStep(timer, "Wait Stats picker build", () => PopulateWaitTypePicker(waitTypes));
        _waitTypeListLoaded = true;
        await UpdateWaitStatsChartFromPickerAsync(timer);
    }

    /// <summary>#9112: the Wait Stats tab's two store reads, so a test can hand the tab reads that take a known time. The product uses the data service's.</summary>
    internal sealed record WaitStatsTabReads(
        Func<DateTime, DateTime, Task<List<string>>> DistinctWaitTypes,
        Func<List<string>, DateTime, DateTime, Task<Dictionary<string, List<WaitStatsTrendPoint>>>> TrendsByTypes);

    /// <summary>A test's stand-in for the Wait Stats tab's reads; null in the product.</summary>
    internal WaitStatsTabReads? WaitStatsReadsOverride { get; set; }

    private WaitStatsTabReads WaitStatsReads => WaitStatsReadsOverride ?? new WaitStatsTabReads(
        (startUtc, endUtc) => _dataService.GetDistinctWaitTypesAsync(_server.ServerId, startUtc, endUtc),
        (types, startUtc, endUtc) => _dataService.GetWaitStatsTrendsByTypesAsync(_server.ServerId, types, startUtc, endUtc));

    private void PopulateWaitTypePicker(List<string> waitTypes)
    {
        var previouslySelected = new HashSet<string>(_waitTypeItems.Where(i => i.IsSelected).Select(i => i.DisplayName));
        var topWaits = previouslySelected.Count == 0 ? GetDefaultWaitTypes(waitTypes) : null;
        _waitTypesByWaitTime = waitTypes;
        _waitTypeItems = waitTypes.Select(w => new SelectableItem
        {
            DisplayName = w,
            IsSelected = previouslySelected.Contains(w) || (topWaits != null && topWaits.Contains(w))
        }).ToList();
        /* Checked items to the top, then by name */
        _waitTypeRefresh?.Invalidate();
        RefreshWaitTypeListOrder();
    }

    private void RefreshWaitTypeListOrder()
    {
        if (_waitTypeItems == null) return;
        _waitTypeItems = _waitTypeItems
            .OrderByDescending(x => x.IsSelected)
            .ThenBy(x => x.DisplayName)
            .ToList();
        ApplyWaitTypeFilter();
        UpdateWaitTypeCount();
    }

    private void UpdateWaitTypeCount()
    {
        if (_waitTypeItems == null || WaitTypeCountText == null) return;
        int count = _waitTypeItems.Count(x => x.IsSelected);
        WaitTypeCountText.Text = PickerLimits.CountText(count, PickerLimits.WaitTypes);
        WaitTypeCountText.Foreground = count >= PickerLimits.WaitTypes
            ? new SolidColorBrush((System.Windows.Media.Color)ColorConverter.ConvertFromString("#E57373")!)
            : (System.Windows.Media.Brush)FindResource("ForegroundBrush");
    }

    private void ApplyWaitTypeFilter()
    {
        var search = WaitTypeSearchBox?.Text?.Trim() ?? "";
        WaitTypesList.ItemsSource = null;
        if (string.IsNullOrEmpty(search))
            WaitTypesList.ItemsSource = _waitTypeItems;
        else
            WaitTypesList.ItemsSource = _waitTypeItems.Where(i => i.DisplayName.Contains(search, StringComparison.OrdinalIgnoreCase)).ToList();
    }

    private void WaitTypeSearch_TextChanged(object sender, TextChangedEventArgs e) => ApplyWaitTypeFilter();

    private void WaitTypeSelectAll_Click(object sender, RoutedEventArgs e)
    {
        _isUpdatingWaitTypeSelection = true;
        var topWaits = GetDefaultWaitTypes(_waitTypesByWaitTime);
        foreach (var item in _waitTypeItems)
        {
            item.IsSelected = topWaits.Contains(item.DisplayName);
        }
        _isUpdatingWaitTypeSelection = false;
        _waitTypeRefresh?.Invalidate();
        RefreshWaitTypeListOrder();
        _ = UpdateWaitStatsChartFromPickerAsync();
    }

    private void WaitTypeClearAll_Click(object sender, RoutedEventArgs e)
    {
        _isUpdatingWaitTypeSelection = true;
        var visible = (WaitTypesList.ItemsSource as IEnumerable<SelectableItem>)?.ToList() ?? _waitTypeItems;
        foreach (var item in visible) item.IsSelected = false;
        _isUpdatingWaitTypeSelection = false;
        _waitTypeRefresh?.Invalidate();
        RefreshWaitTypeListOrder();
        _ = UpdateWaitStatsChartFromPickerAsync();
    }

    private void WaitStatsMetric_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        /* #13074: the markup's SelectedIndex raises this while the tab is still loading, before the chart exists. The first load draws it. */
        if (WaitStatsChart is null) return;

        _ = UpdateWaitStatsChartFromPickerAsync();
    }

    private PickerRefreshCoalescer? _waitTypeRefresh;

    /* The checkbox is INSIDE this list, so the re-order cannot run in its toggle event (WPF: "Cannot modify
       the Visual children ... a tree walk is in progress"); one deferred refresh covers a burst of toggles. */
    private void WaitType_CheckChanged(object sender, RoutedEventArgs e)
    {
        if (_isUpdatingWaitTypeSelection) return;
        if (sender is CheckBox { IsChecked: true, DataContext: SelectableItem ticked } box
            && PickerLimits.Refuses(_waitTypeItems.Count(i => i.IsSelected && i != ticked), PickerLimits.WaitTypes))
        {
            box.IsChecked = false;
            return;
        }
        (_waitTypeRefresh ??= new PickerRefreshCoalescer(
            a => Dispatcher.BeginInvoke(a, System.Windows.Threading.DispatcherPriority.Background),
            () =>
            {
                RefreshWaitTypeListOrder();
                _ = UpdateWaitStatsChartFromPickerAsync();
            },
            // A regenerated container's first Checked must not start another refresh: skip when the
            // selection is what the last pass applied.
            () => PickerRefreshCoalescer.SignatureOf(_waitTypeItems.Where(i => i.IsSelected).Select(i => i.DisplayName)))).Request();
    }

    /* Until the list is read, an empty list says nothing about the range. */
    private bool _waitTypeListLoaded;

    /// <summary>Shows the ticked items with no line under their picker, all of them on hover, or hides the note (#13813).</summary>
    private static void ShowNoLineNote(TextBlock note, string lead, List<string> names)
    {
        note.Text = PickerLimits.NoLineNote(lead, names);
        note.ToolTip = names.Count > 0 ? string.Join("\n", names) : null;
        note.Visibility = names.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    private async Task UpdateWaitStatsChartFromPickerAsync(ViewerLoadTimer? timer = null)
    {
        /* Bump a generation on entry; after each (now genuinely async) query, bail if a newer
           invocation has started — rapid checkbox toggling otherwise interleaves two runs and
           double-plots the series. */
        var gen = ++_waitStatsPickerGen;
        try
        {
            var selected = PickerLimits.Drawn(_waitTypeItems.Where(i => i.IsSelected), i => i.DisplayName, _waitTypesByWaitTime, PickerLimits.WaitTypes);

            ClearChart(WaitStatsChart);
            ApplyTheme(WaitStatsChart);
            _waitStatsHover?.Clear();
            ShowNoLineNote(WaitTypeNoteText, PickerLimits.NoWaitIntervalLead, []);

            if (selected.Count == 0)
            {
                /* #13021: no type to pick means the range has no waits. Types with none ticked is the user's own choice. */
                string? noTypes = null;
                if (_waitTypeListLoaded && _waitTypeItems.Count == 0)
                {
                    var (fromUtc, toUtc) = GetWindowUtc();
                    noTypes = await Timed(timer, "Wait Stats watched range read", UnwatchedSentenceAsync("wait_stats", fromUtc, toUtc));
                    if (gen != _waitStatsPickerGen) return;
                }

                RefreshEmptyChart(WaitStatsChart, "Wait Stats", "");
                ChartPanel.ShowUnwatched(WaitStatsChart, noTypes);
                return;
            }

            bool useAvgPerWait = WaitStatsMetricCombo?.SelectedIndex == 1;
            if (_waitStatsHover != null) _waitStatsHover.Unit = useAvgPerWait ? "ms/wait" : "ms/sec";

            /* The per-server toolbar's settable window (preset or custom From/To). The store is naive-UTC and the chart
               plots it as is; the labels are drawn in ViewerTimeHelper.CurrentDisplayZone. */
            var (startUtc, endUtc) = GetWindowUtc();
            double globalMax = 0;

            // Batched fetch: one query for all selected wait types (mirrors Lite's batched read).
            var trendsByType = await Timed(timer, "Wait Stats trend read",
                WaitStatsReads.TrendsByTypes(selected.Select(s => s.DisplayName).ToList(), startUtc, endUtc));
            if (gen != _waitStatsPickerGen) return;

            /* Before the watched-range read, so a failed one does not take the note with it. */
            ShowNoLineNote(WaitTypeNoteText, PickerLimits.NoWaitIntervalLead, selected.Select(s => s.DisplayName)
                .Where(name => !trendsByType.TryGetValue(name, out var points) || points.Count == 0).ToList());

            string? unwatched = null;
            if (!selected.Any(s => trendsByType.TryGetValue(s.DisplayName, out var points) && points.Count > 0))
            {
                unwatched = await Timed(timer, "Wait Stats watched range read", UnwatchedSentenceAsync("wait_stats", startUtc, endUtc));
                if (gen != _waitStatsPickerGen) return;
            }

            ClientStep(timer, "Wait Stats chart draw", () =>
            {
                for (int i = 0; i < selected.Count; i++)
                {
                    if (!trendsByType.TryGetValue(selected[i].DisplayName, out var trend) || trend.Count == 0) continue;

                    var times = trend.Select(t => t.CollectionTime.ToOADate()).ToArray();
                    var values = useAvgPerWait
                        ? trend.Select(t => t.AvgMsPerWait).ToArray()
                        : trend.Select(t => t.WaitTimeMsPerSecond).ToArray();

                    var plot = WaitStatsChart.Plot.Add.TimeSeries(times, values);
                    plot.LegendText = selected[i].DisplayName;
                    plot.Color = ScottPlot.Color.FromHex(SeriesColors[i % SeriesColors.Length]);
                    ChartStyle.StyleScatter(plot);
                    /* The colours repeat past the palette's end, so those lines are dashed */
                    if (i >= SeriesColors.Length) plot.LinePattern = ScottPlot.LinePattern.Dashed;
                    _waitStatsHover?.Add(plot, selected[i].DisplayName);

                    if (values.Length > 0) globalMax = Math.Max(globalMax, values.Max());
                }

                WaitStatsChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
                var rangeStart = startUtc;
                var rangeEnd = endUtc;
                WaitStatsChart.Plot.Axes.SetLimitsX(ChartXStart(WaitStatsChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
                ReapplyAxisColors(WaitStatsChart);
                WaitStatsChart.Plot.YLabel(useAvgPerWait ? "ms/wait" : "ms/sec");
                SetChartYLimitsWithLegendPadding(WaitStatsChart, 0, globalMax > 0 ? globalMax : 100);
                ShowChartLegend(WaitStatsChart);
                WaitStatsChart.Refresh();
                ChartPanel.ShowUnwatched(WaitStatsChart, unwatched);
            });
        }
        catch (Exception ex)
        {
            /* The chart was cleared above, so a failed read reaches the status line, as a slicer's does; a superseded run says nothing. */
            var status = PickerChartReadFailure.StatusText("wait-stats", ex, gen, _waitStatsPickerGen);
            if (status is not null)
            {
                ChartPanel.ShowUnwatched(WaitStatsChart, null);
                StatusChanged?.Invoke(status);
            }
        }
    }

    /// <summary>Tears down the hover helper so its tooltip popup and chart handlers do not outlive a closed tab.</summary>
    public void DisposeChartHelpers()
    {
        _waitStatsHover?.Dispose();
    }
}
