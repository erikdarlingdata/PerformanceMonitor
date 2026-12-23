/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The STATEFUL ScottPlot chart-render helpers shared by Lite's and Darling's per-server tabs: legend-panel tracking (so a
/// bottom legend is removed before the next refresh) and the empty-state "No Data" chart. The stateless theme, axis-color and
/// y-limit shapes stay in <see cref="ChartStyle"/>.
/// </summary>
public sealed class ChartRenderHelper
{
    private readonly Dictionary<ScottPlot.WPF.WpfPlot, ScottPlot.IPanel?> _legendPanels = new();

    /// <summary>
    /// #10090: what one chart remembers across redraws. <see cref="User"/> is the view the user zoomed or panned to, put back after
    /// the next render. <see cref="Program"/> is the view the last render drew, so a chart whose limits differ from it at the next
    /// clear was moved by the user. <see cref="Pending"/> is true from a clear until the first render that has data.
    /// </summary>
    private sealed class ViewState
    {
        public ScottPlot.AxisLimits? User;
        public ScottPlot.AxisLimits? Program;
        public bool Pending;
    }

    private readonly System.Runtime.CompilerServices.ConditionalWeakTable<ScottPlot.WPF.WpfPlot, ViewState> _views = new();

    private static bool SameLimits(ScottPlot.AxisLimits a, ScottPlot.AxisLimits b)
        => a.Left == b.Left && a.Right == b.Right && a.Bottom == b.Bottom && a.Top == b.Top;

    /// <summary>
    /// Run before <c>Reset</c> drops the plot: a chart whose limits are not the ones its last render drew was zoomed or panned, so its
    /// view is saved. A chart not rendered since the last clear (a hidden tab) still holds the program's limits, so the saved view stands.
    /// </summary>
    private static void SaveUserView(ScottPlot.WPF.WpfPlot chart, ViewState state)
    {
        if (state.Pending)
        {
            return;
        }

        var current = chart.Plot.Axes.GetLimits();
        if (state.User is not null || (state.Program is { } drawn && !SameLimits(drawn, current)))
        {
            state.User = current;
        }
    }

    /// <summary>
    /// Run after <c>Reset</c>: the first render that has data records the limits the caller set, then puts the user's view over them.
    /// <c>Reset</c> dropped the old plot's handlers, so these go on the new plot, and each runs once so the user can move the chart again.
    /// </summary>
    private static void WatchRender(ScottPlot.WPF.WpfPlot chart, ViewState state)
    {
        state.Pending = true;
        var plot = chart.Plot;
        var applied = false;
        var recorded = false;
        // ScottPlot's render hooks are plain delegate fields, so a handler is not taken off: a flag makes it run once, and the next Reset drops the plot with it.
        plot.RenderManager.RenderStarting += (_, _) =>
        {
            if (applied || plot.PlottableList.Count == 0)
            {
                return; // already applied, or a render before the caller drew anything
            }

            applied = true;
            state.Pending = false;
            if (state.User is { } user)
            {
                plot.Axes.SetLimits(user);
            }
        };
        plot.RenderManager.RenderFinished += (_, _) =>
        {
            if (recorded || !applied)
            {
                return;
            }

            recorded = true;
            state.Program = plot.Axes.GetLimits();
        };
    }

    /// <summary>
    /// #10090: drops the saved view of every chart, so the next render of each takes the program's limits. For a range or display-zone
    /// change on the tab, which is a different window and not a refresh of the one the user zoomed.
    /// </summary>
    public void ForgetUserViews()
    {
        foreach (var (_, state) in _views)
        {
            state.User = null;
            state.Program = null;
        }
    }

    /// <summary>
    /// #10090: the user reset this chart's view. Call after the reset set its limits: those limits are the program's again, so the
    /// next refresh keeps them and a later zoom is told apart from them.
    /// </summary>
    public void ResetUserView(ScottPlot.WPF.WpfPlot chart)
    {
        var state = _views.GetOrCreateValue(chart);
        state.User = null;
        state.Program = chart.Plot.Axes.GetLimits();
    }

    /// <summary>Clears a chart and removes any existing legend panel to prevent duplication.</summary>
    public void ClearChart(ScottPlot.WPF.WpfPlot chart)
    {
        var view = _views.GetOrCreateValue(chart);
        SaveUserView(chart, view);

        if (_legendPanels.TryGetValue(chart, out var existingPanel) && existingPanel != null)
        {
            chart.Plot.Axes.Remove(existingPanel);
            _legendPanels[chart] = null;
        }

        /* Reset fully — Plot.Clear() leaves stale DateTime axes behind,
           and DateTimeTicksBottom() replaces the axis object entirely.
           Resetting the plot object avoids tick generator type mismatches. */
        chart.Reset();
        ChartDisplayScale.Apply(chart); // #6678: Reset swaps in a plot at scale 1
        chart.Plot.Clear();
        WatchRender(chart, view);
    }

    /// <summary>
    /// Shows the legend on a chart and tracks it for cleanup on the next refresh. #8220: placement is not decided here, the chart's
    /// <see cref="WrappedLegendLayout"/> applies the legend rule on every layout. #7385: a legend under the plot wraps only when
    /// it does not fit the chart's width. #8307: with <paramref name="oneRow"/> it keeps to one row and "+N more" at any height.
    /// </summary>
    public void ShowChartLegend(ScottPlot.WPF.WpfPlot chart, bool oneRow = false)
    {
        ChartStyle.FloorAllZeroYAxis(chart.Plot);
        var panel = chart.Plot.ShowLegend(ScottPlot.Edge.Bottom);
        _legendPanels[chart] = panel;
        var legend = chart.Plot.Legend;
        legend.FontSize = 13;
        // No frame and no fill: the legend sits on the figure's own background, outside the plot.
        legend.BackgroundColor = ScottPlot.Colors.Transparent;
        legend.OutlineColor = ScottPlot.Colors.Transparent;
        legend.OutlineWidth = 0;
        legend.ShadowColor = ScottPlot.Colors.Transparent;
        // The engine sets the edge, the orientation, the padding and the alignment for the side it picks, on every layout.
        chart.Plot.Layout.LayoutEngine = new WrappedLegendLayout(panel) { OneRow = oneRow };
    }

    /// <summary>
    /// Records a legend panel a caller created directly (e.g. the Query Heatmap color bar) so
    /// <see cref="ClearChart"/> removes it on the next refresh.
    /// </summary>
    public void SetLegendPanel(ScottPlot.WPF.WpfPlot chart, ScottPlot.IPanel? panel) => _legendPanels[chart] = panel;

    /// <summary>
    /// Sets up an empty chart: one centered, muted sentence and nothing else (#8086): no axes, no grid, no data box and no legend.
    /// <see cref="ChartGroupAligner"/> leaves it out of its group, since there is no plot rectangle to share.
    /// </summary>
    public void RefreshEmptyChart(ScottPlot.WPF.WpfPlot chart, string legendText, string yAxisLabel)
        => RefreshEmptyChart(chart, legendText, yAxisLabel, pinToPlotCenter: false);

    /// <summary>
    /// <see cref="RefreshEmptyChart(ScottPlot.WPF.WpfPlot, string, string)"/>, optionally with the sentence pinned to the plot's
    /// center in pixels (<paramref name="pinToPlotCenter"/>) and not to the data point (0, 0), which would carry it off screen when
    /// the X limits are set afterwards (the Overview lanes share one time ruler).
    /// </summary>
    public void RefreshEmptyChart(ScottPlot.WPF.WpfPlot chart, string legendText, string yAxisLabel, bool pinToPlotCenter)
    {
        var name = string.IsNullOrWhiteSpace(legendText) ? "data" : $"{legendText} data";
        var sentence = $"No {name} in this window";
        /* One sentence; on a narrow chart it breaks before the tail rather than running off the edge. */
        var label = sentence.Length > 36 ? $"No {name}\nin this window" : sentence;
        DrawNote(chart, label, yAxisLabel, pinToPlotCenter);
    }

    /// <summary>An empty chart whose sentence is the caller's own, where "No … data in this window" would mislead.</summary>
    public void RefreshSentenceChart(ScottPlot.WPF.WpfPlot chart, string sentence, string yAxisLabel)
        => DrawNote(chart, sentence, yAxisLabel, pinToPlotCenter: false);

    /// <summary>The sentence a chart shows between the moment its tab is picked and the moment its first read returns (#8647).</summary>
    public const string LoadingSentence = "Loading...";

    /// <summary>
    /// #8647: the empty look with <see cref="LoadingSentence"/> in place of the empty-state sentence, pinned to the plot's center.
    /// "No data in this window" is true only after a read came back with no rows. The next
    /// <see cref="RefreshEmptyChart(ScottPlot.WPF.WpfPlot, string, string)"/> or a drawn plot replaces it, and
    /// <see cref="ResolveLoadingChart"/> turns a loading chart no read replaced into the empty look.
    /// <paramref name="legendText"/> and <paramref name="yAxisLabel"/> are what that empty look will use.
    /// </summary>
    public void RefreshLoadingChart(ScottPlot.WPF.WpfPlot chart, string legendText, string yAxisLabel)
    {
        var note = DrawNote(chart, LoadingSentence, yAxisLabel, pinToPlotCenter: true);
        _loading.Remove(chart);
        _loading.Add(chart, new LoadingMark(note!, legendText, yAxisLabel));
    }

    /// <summary>
    /// #8647: the empty look for a chart whose list has nothing ticked ("No counters picked"). Not the "No data in this window"
    /// sentence: a read has not found the window empty, none was asked for.
    /// </summary>
    public void RefreshNothingPickedChart(ScottPlot.WPF.WpfPlot chart, string noun, string yAxisLabel)
        => DrawNote(chart, $"No {noun} picked", yAxisLabel, pinToPlotCenter: false);

    /// <summary>
    /// #8647: a picker-driven chart (Perfmon counters, Wait Stats, Memory Clerks) with nothing ticked. List not loaded yet: the
    /// loading look. List loaded with no entries: the empty-state sentence. Entries but none ticked: "No <paramref name="noun"/> picked".
    /// </summary>
    public void RefreshNothingToPlotChart(ScottPlot.WPF.WpfPlot chart, bool listLoaded, int listCount, string title, string noun, string yAxisLabel)
    {
        if (!listLoaded)
        {
            RefreshLoadingChart(chart, title, yAxisLabel);
        }
        else if (listCount == 0)
        {
            RefreshEmptyChart(chart, title, yAxisLabel);
        }
        else
        {
            RefreshNothingPickedChart(chart, noun, yAxisLabel);
        }
    }

    /// <summary>True while <paramref name="chart"/> still shows the sentence <see cref="RefreshLoadingChart"/> drew, that is, no read has drawn on it since.</summary>
    public bool IsShowingLoading(ScottPlot.WPF.WpfPlot chart)
        => _loading.TryGetValue(chart, out var mark) && chart.Plot.PlottableList.Contains(mark.Note);

    /// <summary>
    /// #8647: a loading chart whose pass ended without drawing on it (the read failed, or the collector has nothing on this
    /// server) becomes the empty look, so "Loading..." never outlives its read. Returns true when it changed the chart.
    /// </summary>
    public bool ResolveLoadingChart(ScottPlot.WPF.WpfPlot chart)
    {
        if (!_loading.TryGetValue(chart, out var mark))
        {
            return false;
        }

        if (!chart.Plot.PlottableList.Contains(mark.Note))
        {
            _loading.Remove(chart);
            return false;
        }

        RefreshEmptyChart(chart, mark.Legend, mark.YLabel, pinToPlotCenter: true);
        return true;
    }

    private sealed record LoadingMark(ScottPlot.Plottables.Annotation Note, string Legend, string YLabel);

    private readonly System.Runtime.CompilerServices.ConditionalWeakTable<ScottPlot.WPF.WpfPlot, LoadingMark> _loading = new();

    private ScottPlot.Plottables.Annotation? DrawNote(ScottPlot.WPF.WpfPlot chart, string label, string yAxisLabel, bool pinToPlotCenter)
    {
        ChartStyle.ReapplyAxisColors(chart);

        /* A loading sentence still on the plot goes first, so the two sentences are never drawn over each other. */
        if (_loading.TryGetValue(chart, out var loading))
        {
            chart.Plot.Remove(loading.Note);
            _loading.Remove(chart);
        }

        /* #10090: a note sets its own -1..1 limits, so a view saved for the chart's data is not put over it. */
        var view = _views.GetOrCreateValue(chart);
        view.User = null;
        view.Program = null;

        ScottPlot.Plottables.Annotation? pinned = null;
        if (pinToPlotCenter)
        {
            var note = chart.Plot.Add.Annotation(label, ScottPlot.Alignment.MiddleCenter);
            note.LabelFontSize = 14;
            note.LabelFontColor = MutedTextColor();
            note.LabelBackgroundColor = ScottPlot.Colors.Transparent;
            note.LabelBorderColor = ScottPlot.Colors.Transparent;
            note.LabelBorderWidth = 0;
            note.LabelShadowColor = ScottPlot.Colors.Transparent;
            pinned = note;
        }
        else
        {
            var text = chart.Plot.Add.Text(label, 0, 0);
            text.LabelFontColor = MutedTextColor();
            text.LabelFontSize = 14;
            text.LabelItalic = false;
            text.LabelAlignment = ScottPlot.Alignment.MiddleCenter;
        }

        chart.Plot.Axes.SetLimitsX(-1, 1);
        chart.Plot.Axes.SetLimitsY(-1, 1);
        chart.Plot.YLabel(yAxisLabel);
        chart.Plot.HideAxesAndGrid();
        // The data area takes the figure's own color, so no box is left behind the sentence.
        chart.Plot.DataBackground.Color = chart.Plot.FigureBackground.Color;
        ChartGroupAligner.MarkEmpty(chart.Plot);

        chart.Refresh();
        return pinned;
    }

    /// <summary>The theme's muted text color (the one the XAML empty hints use), or the palette's placeholder grey when no theme is loaded.</summary>
    private static ScottPlot.Color MutedTextColor()
    {
        if (System.Windows.Application.Current?.TryFindResource("ForegroundMutedBrush") is System.Windows.Media.SolidColorBrush brush)
        {
            var c = brush.Color;
            return new ScottPlot.Color(c.R, c.G, c.B, c.A);
        }

        return ScottPlot.Color.FromHex(ChartPalette.AccentColor("Placeholder"));
    }
}
