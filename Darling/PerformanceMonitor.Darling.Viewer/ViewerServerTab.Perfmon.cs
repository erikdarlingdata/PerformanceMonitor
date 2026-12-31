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
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Perfmon inner tab, copied from Lite's perfmon picker and chart with reads from Postgres, using the SHARED
/// <see cref="PerfmonPacks"/>. "Clear All" clears only the FILTERED visible set. A reentrancy guard covers programmatic checkbox
/// writes, and the chart update is generation-guarded (<see cref="UpdatePerfmonChartFromPickerAsync"/>). Lite's per-chart
/// drill-down context menu is not ported.
/// </summary>
public partial class ViewerServerTab
{
    /* The default counter set is the shared "General Throughput" pack (mirrors Lite's
       _defaultPerfmonCounters). */
    private static readonly HashSet<string> _defaultPerfmonCounters = new(
        PerfmonPacks.Packs["General Throughput"],
        StringComparer.OrdinalIgnoreCase);

    private List<SelectableItem> _perfmonCounterItems = new();
    private bool _isUpdatingPerfmonSelection;
    private int _perfmonPickerGen;
    private ChartHoverHelper? _perfmonHover;

    /// <summary>A test's stand-in for the Perfmon chart's read; null in the product.</summary>
    internal Func<List<string>, DateTime, DateTime, Task<Dictionary<string, List<PerfmonTrendPoint>>>>? PerfmonTrendsReadOverride { get; set; }

    /// <summary>
    /// The Perfmon tab load (Lite's <c>RefreshPerfmonAsync</c>): fetches the distinct counters over the toolbar's window,
    /// repopulates the picker keeping the current selection, and redraws. The hover helper is created on first load.
    /// </summary>
    private async Task LoadPerfmonAsync(ViewerLoadTimer? timer = null)
    {
        _perfmonHover ??= new ChartHoverHelper(PerfmonChart, "", displayZone: ViewerTimeHelper.CurrentDisplayZone);

        /* The old note names another read's range, also when this list read fails (#13813). A chart read still running is of that range too. */
        _perfmonPickerGen++;
        ShowNoLineNote(PerfmonNoteText, PickerLimits.NoCounterValueLead, []);
        var (startUtc, endUtc) = GetWindowUtc();
        /* #8549: the counter list read, the picker build and the chart's own read are each named, so a slow Perfmon says which step it was. */
        var counters = await Timed(timer, "counter list read", _dataService.GetDistinctPerfmonCountersAsync(_server.ServerId, startUtc, endUtc));
        ClientStep(timer, "counter picker build", () => PopulatePerfmonPicker(counters));
        /* One step that reads the picked counters' series and then draws them: its own method answers both, so the line names the pair. */
        await Timed(timer, "chart read and draw", UpdatePerfmonChartFromPickerAsync());
    }

    private void PopulatePerfmonPicker(List<string> counters)
    {
        /* Initialize pack ComboBox once */
        if (PerfmonPackCombo.Items.Count == 0)
        {
            PerfmonPackCombo.ItemsSource = PerfmonPacks.PackNames;
            PerfmonPackCombo.SelectedItem = "General Throughput";
        }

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

    /// <summary>
    /// Redraws the selected counters via <see cref="DeltaSeriesShaping"/> by stored <c>cntr_type</c> (#3653 A7, V132): a rate
    /// is delta / interval, a gauge raw value, else raw delta labelled " (Δ/interval)". No stored type: the #3702 <c>/sec</c>
    /// suffix means rate, never "gauge". A series takes any point's type. Interval 0 plots NaN on deltas (a restart reads as a
    /// break, with #1944's gap rule), levels ignore it. The Y label names the bases plotted and the ceiling ignores NaNs.
    /// </summary>
    private async Task UpdatePerfmonChartFromPickerAsync()
    {
        /* Bump a generation on entry; after each (now genuinely async) query, bail if a newer
           invocation has started — rapid checkbox toggling otherwise interleaves two runs and
           double-plots the series. */
        var gen = ++_perfmonPickerGen;
        try
        {
            /* Counters have no common unit to rank by, so a selection over the limit keeps list order */
            var selected = _perfmonCounterItems.Where(i => i.IsSelected).Take(PickerLimits.PerfmonCounters).ToList();

            ClearChart(PerfmonChart);
            _perfmonHover?.Clear();
            ApplyTheme(PerfmonChart);
            ShowNoLineNote(PerfmonNoteText, PickerLimits.NoCounterValueLead, []);

            if (selected.Count == 0) { RefreshEmptyChart(PerfmonChart, "Perfmon", ""); return; }

            /* The per-server toolbar's settable window (preset or custom From/To). The store is naive-UTC and the chart
               plots it as is; the labels are drawn in ViewerTimeHelper.CurrentDisplayZone. */
            var (startUtc, endUtc) = GetWindowUtc();
            double globalMax = 0;
            var plottedBases = new List<DeltaBasis>();
            var noLine = new List<string>();
            var storedNoValue = false;

            // Batched fetch: one query for all selected counters (mirrors Lite's batched read).
            var names = selected.Select(s => s.DisplayName).ToList();
            var trendsByCounter = await (PerfmonTrendsReadOverride?.Invoke(names, startUtc, endUtc)
                ?? _dataService.GetPerfmonTrendsByCountersAsync(_server.ServerId, names, startUtc, endUtc));
            if (gen != _perfmonPickerGen) return;

            for (int i = 0; i < selected.Count; i++)
            {
                if (!trendsByCounter.TryGetValue(selected[i].DisplayName, out var trend) || trend.Count == 0) { noLine.Add(selected[i].DisplayName); continue; }

                var counterName = selected[i].DisplayName;
                /* The series' type is any point's non-null type — a counter's type does not change, and the
                   read reports one only where the point's instance rows agree. Null on every point means
                   pre-rung rows or a mixed-type family: the name proxy decides, as it did before V132. */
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

            if (plottedBases.Count == 0)
            {
                /* Stored points with no rate or value are not an empty window (#13813). */
                if (storedNoValue)
                {
                    _chartHelper.RefreshSentenceChart(PerfmonChart, PickerLimits.NoCounterLineText, "");
                }
                else RefreshEmptyChart(PerfmonChart, "Perfmon", "");
                return;
            }

            PerfmonChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            var rangeStart = startUtc;
            var rangeEnd = endUtc;
            PerfmonChart.Plot.Axes.SetLimitsX(ChartXStart(PerfmonChart.Plot, rangeStart, rangeEnd), rangeEnd.ToOADate());
            ReapplyAxisColors(PerfmonChart);
            PerfmonChart.Plot.YLabel(DeltaSeriesShaping.YAxisLabel(plottedBases));
            SetChartYLimitsWithLegendPadding(PerfmonChart, 0, globalMax > 0 ? globalMax : 100);
            ShowChartLegend(PerfmonChart);

            /* #4476: a chart-chrome title naming how many one-sample Wait Statistics spikes this window's
               plotted counters set aside — null when none, so nothing is shown for the common case. */
            var artifactsSetAside = PerfmonChartArtifactSummary.TotalArtifactsSetAside(
                trendsByCounter, selected.Select(s => s.DisplayName));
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
        catch (Exception ex)
        {
            /* The chart was cleared above, so a failed read reaches the status line, as a slicer's does; a superseded run says nothing. */
            var status = PickerChartReadFailure.StatusText("perfmon", ex, gen, _perfmonPickerGen);
            if (status is not null)
                StatusChanged?.Invoke(status);
        }
    }

    /// <summary>
    /// Tears down the perfmon hover helper so the tooltip popup and chart handlers don't outlive a closed server tab.
    /// Called from the tab's single Dispose path in ViewerServerTab.Charts.cs.
    /// </summary>
    public void DisposePerfmonHelpers()
    {
        _perfmonHover?.Dispose();
    }
}
