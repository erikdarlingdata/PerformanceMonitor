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
using System.Windows.Media;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using ScottPlot;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    private static readonly HashSet<string> _defaultPerfmonCounters = new(
        PerfmonPacks.Packs["General Throughput"],
        StringComparer.OrdinalIgnoreCase);

    /* ========== Wait Stats Picker ========== */

    private static readonly string[] PoisonWaits = { "THREADPOOL", "RESOURCE_SEMAPHORE", "RESOURCE_SEMAPHORE_QUERY_COMPILE" };
    private static readonly string[] UsualSuspectWaits = { "SOS_SCHEDULER_YIELD", "CXPACKET", "CXCONSUMER", "PAGEIOLATCH_SH", "PAGEIOLATCH_EX", "WRITELOG" };
    private static readonly string[] UsualSuspectPrefixes = { "PAGELATCH_" };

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

    private bool _isUpdatingWaitTypeSelection;
    private bool _waitTypeListLoaded;
    private bool _memoryClerkListLoaded;
    private bool _perfmonCounterListLoaded;

    private void PopulateWaitTypePicker(List<string> waitTypes)
    {
        _waitTypeListLoaded = true; // #8647: from here on, nothing ticked means nothing picked, not "not read yet"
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

    private int _waitStatsPickerGen;

    /// <summary>Shows the ticked items with no line under their picker, all of them on hover, or hides the note (#13813).</summary>
    private static void ShowNoLineNote(TextBlock note, string lead, List<string> names)
    {
        note.Text = PickerLimits.NoLineNote(lead, names);
        note.ToolTip = names.Count > 0 ? string.Join("\n", names) : null;
        note.Visibility = names.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    private async System.Threading.Tasks.Task UpdateWaitStatsChartFromPickerAsync()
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
                    noTypes = await WaitStatsUnwatchedAsync();
                    if (gen != _waitStatsPickerGen || ReadScope.IsCancelled) return;
                }

                _chartHelper.RefreshNothingToPlotChart(WaitStatsChart, _waitTypeListLoaded, _waitTypeItems.Count, "Wait Stats", "wait types", ""); // #8647
                PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(WaitStatsChart, noTypes);
                return;
            }

            bool useAvgPerWait = WaitStatsMetricCombo?.SelectedIndex == 1;
            if (_waitStatsHover != null) _waitStatsHover.Unit = useAvgPerWait ? "ms/wait" : "ms/sec";

            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();
            double globalMax = 0;
            var drawn = 0;
            var noLine = new List<string>();

            // Batched fetch: one query for all selected wait types (was an N+1 query-per-type loop).
            var trendsByType = await Task.Run(() => _dataService.GetWaitStatsTrendsByTypesAsync(_serverId, selected.Select(s => s.DisplayName).ToList(), hoursBack, fromDate, toDate));
            if (gen != _waitStatsPickerGen) return;

            for (int i = 0; i < selected.Count; i++)
            {
                if (!trendsByType.TryGetValue(selected[i].DisplayName, out var trend) || trend.Count == 0) { noLine.Add(selected[i].DisplayName); continue; }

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
                drawn++;

                if (values.Length > 0) globalMax = Math.Max(globalMax, values.Max());
            }

            ShowNoLineNote(WaitTypeNoteText, PickerLimits.NoWaitIntervalLead, noLine);

            /* #8644: types are ticked but none has a row in the window: the empty look, not the default axes with no legend. */
            if (drawn == 0)
            {
                var unwatched = await WaitStatsUnwatchedAsync();
                if (gen != _waitStatsPickerGen || ReadScope.IsCancelled) return;
                RefreshEmptyChart(WaitStatsChart, "Wait Stats", "");
                PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(WaitStatsChart, unwatched);
                return;
            }

            PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(WaitStatsChart, null);

            WaitStatsChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            DateTime rangeStart, rangeEnd;
            if (IsCustomRange && fromDate.HasValue && toDate.HasValue)
            {
                rangeStart = fromDate.Value;
                rangeEnd = toDate.Value;
            }
            else
            {
                (rangeStart, rangeEnd) = GetChartWindow(hoursBack, null, null);
            }
            WaitStatsChart.Plot.Axes.SetLimitsX(ChartXStart(WaitStatsChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(WaitStatsChart);
            WaitStatsChart.Plot.YLabel(useAvgPerWait ? "ms/wait" : "ms/sec");
            SetChartYLimitsWithLegendPadding(WaitStatsChart, 0, globalMax > 0 ? globalMax : 100);
            ShowChartLegend(WaitStatsChart);
            WaitStatsChart.Refresh();
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            /* The chart was cleared above, so a failed read reaches the status line; a superseded run says nothing. */
            var status = PickerChartReadFailure.StatusText("wait-stats", ex, gen, _waitStatsPickerGen);
            if (status is not null)
            {
                PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(WaitStatsChart, null);
                ConnectionStatusText.Text = status;
            }
        }
    }

    /// <summary>Why a Wait Stats chart with no series is not an all-clear, or null for a watched window (#13021).</summary>
    private async System.Threading.Tasks.Task<string?> WaitStatsUnwatchedAsync()
    {
        if (NothingNote is { } nothing) return nothing;
        var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();
        var endUtc = toDate ?? DateTime.UtcNow;
        return (await JudgeCollectorAsync("wait_stats", fromDate ?? endUtc.AddHours(-hoursBack), endUtc))?.Sentence;
    }

    /* ========== Memory Clerks Picker ========== */

    private void PopulateMemoryClerkPicker(List<string> clerkTypes)
    {
        _memoryClerkListLoaded = true; // #8647
        var previouslySelected = new HashSet<string>(_memoryClerkItems.Where(i => i.IsSelected).Select(i => i.DisplayName));
        var topClerks = previouslySelected.Count == 0 ? new HashSet<string>(clerkTypes.Take(5)) : null;
        _memoryClerksBySize = clerkTypes;
        _memoryClerkItems = clerkTypes.Select(c => new SelectableItem
        {
            DisplayName = c,
            IsSelected = previouslySelected.Contains(c) || (topClerks != null && topClerks.Contains(c))
        }).ToList();
        _memoryClerkRefresh?.Invalidate();
        RefreshMemoryClerkListOrder();
    }

    private void RefreshMemoryClerkListOrder()
    {
        if (_memoryClerkItems == null) return;
        _memoryClerkItems = _memoryClerkItems
            .OrderByDescending(x => x.IsSelected)
            .ThenBy(x => x.DisplayName)
            .ToList();
        ApplyMemoryClerkFilter();
        UpdateMemoryClerkCount();
    }

    private void UpdateMemoryClerkCount()
    {
        if (_memoryClerkItems == null || MemoryClerkCountText == null) return;
        int count = _memoryClerkItems.Count(x => x.IsSelected);
        MemoryClerkCountText.Text = PickerLimits.CountText(count, PickerLimits.MemoryClerks);
    }

    private void ApplyMemoryClerkFilter()
    {
        var search = MemoryClerkSearchBox?.Text?.Trim() ?? "";
        MemoryClerksList.ItemsSource = null;
        if (string.IsNullOrEmpty(search))
            MemoryClerksList.ItemsSource = _memoryClerkItems;
        else
            MemoryClerksList.ItemsSource = _memoryClerkItems.Where(i => i.DisplayName.Contains(search, StringComparison.OrdinalIgnoreCase)).ToList();
    }

    private void MemoryClerkSearch_TextChanged(object sender, TextChangedEventArgs e) => ApplyMemoryClerkFilter();

    private void MemoryClerkSelectTop_Click(object sender, RoutedEventArgs e)
    {
        _isUpdatingMemoryClerkSelection = true;
        var topClerks = new HashSet<string>(_memoryClerksBySize.Take(5));
        foreach (var item in _memoryClerkItems)
        {
            item.IsSelected = topClerks.Contains(item.DisplayName);
        }
        _isUpdatingMemoryClerkSelection = false;
        _memoryClerkRefresh?.Invalidate();
        RefreshMemoryClerkListOrder();
        _ = UpdateMemoryClerksChartFromPickerAsync();
    }

    private void MemoryClerkClearAll_Click(object sender, RoutedEventArgs e)
    {
        _isUpdatingMemoryClerkSelection = true;
        var visible = (MemoryClerksList.ItemsSource as IEnumerable<SelectableItem>)?.ToList() ?? _memoryClerkItems;
        foreach (var item in visible) item.IsSelected = false;
        _isUpdatingMemoryClerkSelection = false;
        _memoryClerkRefresh?.Invalidate();
        RefreshMemoryClerkListOrder();
        _ = UpdateMemoryClerksChartFromPickerAsync();
    }

    private PickerRefreshCoalescer? _memoryClerkRefresh;

    /* The checkbox is INSIDE this list, so the re-order cannot run in its toggle event (WPF: "Cannot modify
       the Visual children ... a tree walk is in progress"); one deferred refresh covers a burst of toggles. */
    private void MemoryClerk_CheckChanged(object sender, RoutedEventArgs e)
    {
        if (_isUpdatingMemoryClerkSelection) return;
        if (sender is CheckBox { IsChecked: true, DataContext: SelectableItem ticked } box
            && PickerLimits.Refuses(_memoryClerkItems.Count(i => i.IsSelected && i != ticked), PickerLimits.MemoryClerks))
        {
            box.IsChecked = false;
            return;
        }
        (_memoryClerkRefresh ??= new PickerRefreshCoalescer(
            a => Dispatcher.BeginInvoke(a, System.Windows.Threading.DispatcherPriority.Background),
            () =>
            {
                RefreshMemoryClerkListOrder();
                _ = UpdateMemoryClerksChartFromPickerAsync();
            },
            // A regenerated container's first Checked must not start another refresh: skip when the
            // selection is what the last pass applied.
            () => PickerRefreshCoalescer.SignatureOf(_memoryClerkItems.Where(i => i.IsSelected).Select(i => i.DisplayName)))).Request();
    }

    private int _memoryClerksPickerGen;

    private async System.Threading.Tasks.Task UpdateMemoryClerksChartFromPickerAsync()
    {
        var gen = ++_memoryClerksPickerGen;
        try
        {
            var selected = PickerLimits.Drawn(_memoryClerkItems.Where(i => i.IsSelected), i => i.DisplayName, _memoryClerksBySize, PickerLimits.MemoryClerks);

            ClearChart(MemoryClerksChart);
            ApplyTheme(MemoryClerksChart);
            _memoryClerksHover?.Clear();

            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();
            var (rangeStart, rangeEnd) = GetChartWindow(hoursBack, fromDate, toDate);
            double xMin = rangeStart.ToOADate();
            double xMax = rangeEnd.ToOADate();

            if (selected.Count == 0)
            {
                MemoryClerksTotalText.Text = "--";
                MemoryClerksTopText.Text = "--";
                _chartHelper.RefreshNothingToPlotChart(MemoryClerksChart, _memoryClerkListLoaded, _memoryClerkItems.Count, "Memory Clerks", "clerks", "MB"); // #8644, #8647
                return;
            }

            double globalMax = 0;
            var drawn = 0;
            double nonBpTotal = 0;
            string topNonBpClerk = "";
            double topNonBpMb = 0;

            // Batched fetch: one query for all selected clerk types (was an N+1 query-per-clerk loop).
            var trendsByType = await Task.Run(() => _dataService.GetMemoryClerkTrendsByTypesAsync(_serverId, selected.Select(s => s.DisplayName).ToList(), hoursBack, fromDate, toDate));
            if (gen != _memoryClerksPickerGen) return;

            for (int i = 0; i < selected.Count; i++)
            {
                if (!trendsByType.TryGetValue(selected[i].DisplayName, out var trend) || trend.Count == 0) continue;

                var times = trend.Select(t => t.CollectionTime.ToOADate()).ToArray();
                var values = trend.Select(t => t.MemoryMb).ToArray();

                var plot = MemoryClerksChart.Plot.Add.TimeSeries(times, values);
                plot.LegendText = selected[i].DisplayName;
                plot.Color = ScottPlot.Color.FromHex(SeriesColors[i % SeriesColors.Length]);
                ChartStyle.StyleScatter(plot);
                _memoryClerksHover?.Add(plot, selected[i].DisplayName);
                drawn++;

                if (values.Length > 0) globalMax = Math.Max(globalMax, values.Max());

                /* Summary: use latest value, exclude buffer pool */
                var latestMb = values.Last();
                if (!selected[i].DisplayName.Contains("BUFFERPOOL", StringComparison.OrdinalIgnoreCase))
                {
                    nonBpTotal += latestMb;
                    if (latestMb > topNonBpMb)
                    {
                        topNonBpMb = latestMb;
                        topNonBpClerk = selected[i].DisplayName;
                    }
                }
            }

            /* #8644: clerks are ticked but none has a row in the window: the empty look, and the summary says nothing was read. */
            if (drawn == 0)
            {
                MemoryClerksTotalText.Text = "--";
                MemoryClerksTopText.Text = "--";
                RefreshEmptyChart(MemoryClerksChart, "Memory Clerks", "MB");
                return;
            }

            MemoryClerksChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            MemoryClerksChart.Plot.Axes.SetLimitsX(ChartXStart(MemoryClerksChart.Plot, xMin, xMax), xMax);
            ReapplyAxisColors(MemoryClerksChart);
            MemoryClerksChart.Plot.YLabel("MB");
            SetChartYLimitsWithLegendPadding(MemoryClerksChart, 0, globalMax > 0 ? globalMax : 100);
            ShowChartLegend(MemoryClerksChart);
            MemoryClerksChart.Refresh();

            /* Update summary panel */
            MemoryClerksTotalText.Text = nonBpTotal >= 1024 ? $"{nonBpTotal / 1024:F1} GB" : $"{nonBpTotal:N0} MB";
            if (!string.IsNullOrEmpty(topNonBpClerk))
            {
                var name = topNonBpClerk;
                if (name.StartsWith("MEMORYCLERK_", StringComparison.OrdinalIgnoreCase))
                    name = name.Substring(12);
                MemoryClerksTopText.Text = topNonBpMb >= 1024 ? $"{name} ({topNonBpMb / 1024:F1} GB)" : $"{name} ({topNonBpMb:N0} MB)";
            }
            else
            {
                MemoryClerksTopText.Text = "--";
            }
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            /* The chart was cleared above, so a failed read reaches the status line; a superseded run says nothing. */
            var status = PickerChartReadFailure.StatusText("memory-clerks", ex, gen, _memoryClerksPickerGen);
            if (status is not null)
                ConnectionStatusText.Text = status;
        }
    }

    /* ========== Perfmon Picker ========== */

    private bool _isUpdatingPerfmonSelection;

    private void PopulatePerfmonPicker(List<string> counters)
    {
        /* Initialize pack ComboBox once */
        if (PerfmonPackCombo.Items.Count == 0)
        {
            PerfmonPackCombo.ItemsSource = PerfmonPacks.PackNames;
            PerfmonPackCombo.SelectedItem = "General Throughput";
        }

        _perfmonCounterListLoaded = true; // #8647
        var previouslySelected = new HashSet<string>(_perfmonCounterItems.Where(i => i.IsSelected).Select(i => i.DisplayName));
        if (!_perfmonCounterItems.Select(i => i.DisplayName).ToHashSet().SetEquals(counters)) _perfmonLeftOut = default;
        _perfmonCounterItems = counters.Select(c => new SelectableItem
        {
            DisplayName = c,
            IsSelected = previouslySelected.Contains(c)
                || (previouslySelected.Count == 0 && _defaultPerfmonCounters.Contains(c))
        }).ToList();
        _perfmonRefresh?.Invalidate();
        RefreshPerfmonListOrder();
    }

    private void PerfmonPack_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_perfmonCounterItems == null || _perfmonCounterItems.Count == 0) return;
        if (PerfmonPackCombo.SelectedItem is not string pack) return;

        _isUpdatingPerfmonSelection = true;
        int notTicked = 0;

        /* Clear search so all counters are visible */
        if (PerfmonSearchBox != null)
            PerfmonSearchBox.Text = "";

        /* Uncheck everything first */
        foreach (var item in _perfmonCounterItems)
            item.IsSelected = false;

        if (pack == PerfmonPacks.AllCounters)
        {
            /* "All Counters" selects the General Throughput defaults */
            foreach (var item in _perfmonCounterItems)
            {
                if (_defaultPerfmonCounters.Contains(item.DisplayName))
                    item.IsSelected = true;
            }
        }
        else if (PerfmonPacks.Packs.TryGetValue(pack, out var packCounters))
        {
            var packSet = new HashSet<string>(packCounters, StringComparer.OrdinalIgnoreCase);
            int count = 0;
            foreach (var item in _perfmonCounterItems)
            {
                if (!packSet.Contains(item.DisplayName)) continue;
                if (count >= PickerLimits.PerfmonCounters) { notTicked++; continue; }
                item.IsSelected = true;
                count++;
            }
        }

        _isUpdatingPerfmonSelection = false;
        _perfmonRefresh?.Invalidate();
        RefreshPerfmonListOrder();
        SetPerfmonLeftOut(notTicked);
        _ = UpdatePerfmonChartFromPickerAsync();
    }

    private void RefreshPerfmonListOrder()
    {
        if (_perfmonCounterItems == null) return;
        _perfmonCounterItems = _perfmonCounterItems
            .OrderByDescending(x => x.IsSelected)
            .ThenBy(x => _perfmonCounterItems.IndexOf(x))
            .ToList();
        ApplyPerfmonFilter();
        UpdatePerfmonCount();
    }

    /* What the last pack or Select All left unticked, for the ticks it left. A re-order keeps it, a new counter list clears it. */
    private (string Selection, int NotTicked) _perfmonLeftOut;

    private string PerfmonSelection() => string.Join("\n",
        _perfmonCounterItems.Where(x => x.IsSelected).Select(x => x.DisplayName).OrderBy(n => n, StringComparer.Ordinal));

    /// <summary>A pack or Select All finished: its number replaces the last one, 0 included (#13813).</summary>
    private void SetPerfmonLeftOut(int notTicked)
    {
        _perfmonLeftOut = (PerfmonSelection(), notTicked);
        UpdatePerfmonCount();
    }

    private void UpdatePerfmonCount()
    {
        if (PerfmonCountText == null) return;
        PerfmonCountText.Text = PickerLimits.CountText(_perfmonCounterItems.Count(x => x.IsSelected), PickerLimits.PerfmonCounters,
            _perfmonLeftOut.Selection == PerfmonSelection() ? _perfmonLeftOut.NotTicked : 0);
    }

    private void ApplyPerfmonFilter()
    {
        var search = PerfmonSearchBox?.Text?.Trim() ?? "";
        PerfmonCountersList.ItemsSource = null;
        if (string.IsNullOrEmpty(search))
            PerfmonCountersList.ItemsSource = _perfmonCounterItems;
        else
            PerfmonCountersList.ItemsSource = _perfmonCounterItems.Where(i => i.DisplayName.Contains(search, StringComparison.OrdinalIgnoreCase)).ToList();
    }

    private void PerfmonSearch_TextChanged(object sender, TextChangedEventArgs e) => ApplyPerfmonFilter();

    private void PerfmonSelectAll_Click(object sender, RoutedEventArgs e)
    {
        _isUpdatingPerfmonSelection = true;
        var visible = (PerfmonCountersList.ItemsSource as IEnumerable<SelectableItem>)?.ToList() ?? _perfmonCounterItems;
        /* Ticks hidden by the search count against the limit too */
        int count = _perfmonCounterItems.Count(i => i.IsSelected);
        int notTicked = 0;
        foreach (var item in visible.Where(i => !i.IsSelected))
        {
            if (count >= PickerLimits.PerfmonCounters) { notTicked++; continue; }
            item.IsSelected = true;
            count++;
        }
        _isUpdatingPerfmonSelection = false;
        _perfmonRefresh?.Invalidate();
        RefreshPerfmonListOrder();
        SetPerfmonLeftOut(notTicked);
        _ = UpdatePerfmonChartFromPickerAsync();
    }

    private void PerfmonClearAll_Click(object sender, RoutedEventArgs e)
    {
        _isUpdatingPerfmonSelection = true;
        var visible = (PerfmonCountersList.ItemsSource as IEnumerable<SelectableItem>)?.ToList() ?? _perfmonCounterItems;
        foreach (var item in visible) item.IsSelected = false;
        _isUpdatingPerfmonSelection = false;
        _perfmonRefresh?.Invalidate();
        RefreshPerfmonListOrder();
        _ = UpdatePerfmonChartFromPickerAsync();
    }

    private PickerRefreshCoalescer? _perfmonRefresh;

    /* The checkbox is INSIDE this list, so the re-order cannot run in its toggle event (WPF: "Cannot modify
       the Visual children ... a tree walk is in progress"); one deferred refresh covers a burst of toggles. */
    private void PerfmonCounter_CheckChanged(object sender, RoutedEventArgs e)
    {
        if (_isUpdatingPerfmonSelection) return;
        if (sender is CheckBox { IsChecked: true, DataContext: SelectableItem ticked } box
            && PickerLimits.Refuses(_perfmonCounterItems.Count(i => i.IsSelected && i != ticked), PickerLimits.PerfmonCounters))
        {
            box.IsChecked = false;
            return;
        }
        (_perfmonRefresh ??= new PickerRefreshCoalescer(
            a => Dispatcher.BeginInvoke(a, System.Windows.Threading.DispatcherPriority.Background),
            () =>
            {
                RefreshPerfmonListOrder();
                _ = UpdatePerfmonChartFromPickerAsync();
            },
            // A regenerated container's first Checked must not start another refresh: skip when the
            // selection is what the last pass applied.
            () => PickerRefreshCoalescer.SignatureOf(_perfmonCounterItems.Where(i => i.IsSelected).Select(i => i.DisplayName)))).Request();
    }

    private int _perfmonPickerGen;

    /// <summary>
    /// Redraws the picker's selected counters through <see cref="DeltaSeriesShaping"/> (#3653 A7, twin of the viewer's
    /// <c>ViewerServerTab.Perfmon.cs</c>), by STORED <c>cntr_type</c> (v62): a rate plots delta / interval, a gauge its raw value, anything
    /// else its raw delta with " (Δ/interval)" in the legend. A series with no stored type (older rows, mixed instances) falls back to the
    /// name suffix <c>/sec</c> (#3702) and never says "gauge". A type does not change, so ANY point's non-null type counts. A stored
    /// interval of 0 plots NaN on a delta series, so a restart draws as a gap. A level ignores the interval. The Y
    /// ceiling ignores NaNs.
    /// </summary>
    private async System.Threading.Tasks.Task UpdatePerfmonChartFromPickerAsync()
    {
        var gen = ++_perfmonPickerGen;
        try
        {
            /* Counters have no common unit to rank by, so a selection over the limit keeps list order */
            var selected = _perfmonCounterItems.Where(i => i.IsSelected).Take(PickerLimits.PerfmonCounters).ToList();

            ClearChart(PerfmonChart);
            _perfmonHover?.Clear();
            ApplyTheme(PerfmonChart);
            ShowNoLineNote(PerfmonNoteText, PickerLimits.NoCounterValueLead, []);

            if (selected.Count == 0) { _chartHelper.RefreshNothingToPlotChart(PerfmonChart, _perfmonCounterListLoaded, _perfmonCounterItems.Count, "Perfmon", "counters", ""); return; } // #8644, #8647

            var (hoursBack, fromDate, toDate) = GetCurrentWindowUtc();
            double globalMax = 0;
            var plottedBases = new List<DeltaBasis>();
            var noLine = new List<string>();
            var storedNoValue = false;

            // Batched fetch: one query for all selected counters (was an N+1 query-per-counter loop).
            var trendsByCounter = await Task.Run(() => _dataService.GetPerfmonTrendsByCountersAsync(_serverId, selected.Select(s => s.DisplayName).ToList(), hoursBack, fromDate, toDate));
            if (gen != _perfmonPickerGen) return;

            for (int i = 0; i < selected.Count; i++)
            {
                if (!trendsByCounter.TryGetValue(selected[i].DisplayName, out var trend) || trend.Count == 0) { noLine.Add(selected[i].DisplayName); continue; }

                var counterName = selected[i].DisplayName;
                /* The series' type is any point's non-null type — a counter's type does not change, and the
                   read reports one only where the point's instance rows agree. Null on every point means
                   pre-rung rows or a mixed-type family: the name proxy decides, as it did before v62. */
                var seriesType = trend.Select(t => t.CntrType).LastOrDefault(t => t.HasValue);
                var basis = DeltaSeriesShaping.BasisFor(counterName, seriesType);
                var times = trend.Select(t => t.CollectionTime.ToOADate()).ToArray();
                var values = DeltaSeriesShaping.Shape(
                    trend.Select(t => new DeltaSample(t.CollectionTime, t.DeltaValue, t.SampleIntervalSeconds, t.Value)).ToList(),
                    basis);
                /* A rate seen once has a point and no rate: no line and no legend entry (#13813). */
                if (!values.Any(double.IsFinite)) { noLine.Add(counterName); storedNoValue = true; continue; }
                var label = DeltaSeriesShaping.LegendLabel(counterName, basis);

                var plot = PerfmonChart.Plot.Add.TimeSeries(times, values);
                plot.LegendText = label;
                plot.Color = ScottPlot.Color.FromHex(SeriesColors[i % SeriesColors.Length]);
                ChartStyle.StyleScatter(plot);
                _perfmonHover?.Add(plot, label);
                plottedBases.Add(basis);

                globalMax = Math.Max(globalMax, DeltaSeriesShaping.MaxFinite(values, 0));
            }

            ShowNoLineNote(PerfmonNoteText, PickerLimits.NoCounterValueLead, noLine);

            /* #8644: counters are ticked but none has a row in the window, so nothing was drawn: the empty look, not the default
               -10 to 10 axes with no legend and no message. */
            if (plottedBases.Count == 0)
            {
                /* Stored points with no rate or value are not an empty window (#13813). */
                if (storedNoValue)
                {
                    _chartHelper.RefreshSentenceChart(PerfmonChart, PickerLimits.NoCounterLineText, "");
                    MarkAllZero(PerfmonChart);
                }
                else RefreshEmptyChart(PerfmonChart, "Perfmon", "");
                return;
            }

            PerfmonChart.Plot.Axes.DateTimeTicksBottomUtc(GetPickerZone);
            DateTime rangeStart, rangeEnd;
            if (IsCustomRange && fromDate.HasValue && toDate.HasValue)
            {
                rangeStart = fromDate.Value;
                rangeEnd = toDate.Value;
            }
            else
            {
                (rangeStart, rangeEnd) = GetChartWindow(hoursBack, null, null);
            }
            PerfmonChart.Plot.Axes.SetLimitsX(ChartXStart(PerfmonChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(PerfmonChart);
            PerfmonChart.Plot.YLabel(DeltaSeriesShaping.YAxisLabel(plottedBases));
            SetChartYLimitsWithLegendPadding(PerfmonChart, 0, globalMax > 0 ? globalMax : 100);
            ShowChartLegend(PerfmonChart);

            /* #4476: a chart-chrome title naming how many one-sample Wait Statistics spikes this window's
               plotted counters set aside — null when none, so nothing is shown for the common case. Mirrors
               the Darling viewer's ViewerServerTab.Perfmon.cs. */
            var artifactsSetAside = selected
                .Where(s => trendsByCounter.ContainsKey(s.DisplayName))
                .SelectMany(s => trendsByCounter[s.DisplayName])
                .Sum(t => t.ArtifactsSetAside);
            var caption = WaitStatisticsArtifact.ChartCaption(artifactsSetAside);
            if (caption != null)
            {
                PerfmonChart.Plot.Title(caption);
                PerfmonChart.Plot.Axes.Title.Label.ForeColor = PerfmonChart.Plot.Axes.Bottom.TickLabelStyle.ForeColor;
                PerfmonChart.Plot.Axes.Title.Label.FontSize = 11;
                PerfmonChart.Plot.Axes.Title.Label.Bold = false;
            }

            PerfmonChart.Refresh();
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            /* The chart was cleared above, so a failed read reaches the status line; a superseded run says nothing. */
            var status = PickerChartReadFailure.StatusText("perfmon", ex, gen, _perfmonPickerGen);
            if (status is not null)
                ConnectionStatusText.Text = status;
        }
    }
}
