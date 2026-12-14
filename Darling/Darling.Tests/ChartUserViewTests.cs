/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10090: every redraw starts with <see cref="ChartRenderHelper.ClearChart"/>, which swaps in a new plot, and each render then sets its own
/// axis limits, so an auto-refresh snapped a zoomed or panned chart back to the full range. A chart the user moved keeps that view across
/// the clear and the next render, until the view is reset or the tab's range changes. Each fact drives a real chart through an in-memory
/// render (no window layout).
/// </summary>
public sealed class ChartUserViewTests
{
    private static ScottPlot.AxisLimits Wide => new(0, 100, 0, 50);

    private static ScottPlot.AxisLimits Zoomed => new(20, 40, 10, 20);

    private static ScottPlot.AxisLimits Grown => new(0, 120, 0, 60);

    private static ScottPlot.AxisLimits NewRange => new(200, 300, 0, 50);

    private static void Fill(ChartRenderHelper helper, ScottPlot.WPF.WpfPlot chart, ScottPlot.AxisLimits programLimits)
    {
        helper.ClearChart(chart);
        chart.Plot.Add.Scatter(new double[] { 0, 50, 100 }, new double[] { 0, 25, 50 });
        chart.Plot.Axes.SetLimits(programLimits);
    }

    private static void Render(ChartRenderHelper helper, ScottPlot.WPF.WpfPlot chart, ScottPlot.AxisLimits programLimits)
    {
        Fill(helper, chart, programLimits);
        using (chart.Plot.GetImage(800, 400)) { }
    }

    private static void AssertLimits(ScottPlot.AxisLimits expected, ScottPlot.WPF.WpfPlot chart)
    {
        var actual = chart.Plot.Axes.GetLimits();
        Assert.Equal(expected.Left, actual.Left, 6);
        Assert.Equal(expected.Right, actual.Right, 6);
        Assert.Equal(expected.Bottom, actual.Bottom, 6);
        Assert.Equal(expected.Top, actual.Top, 6);
    }

    [Fact]
    public void A_zoomed_chart_keeps_its_view_across_a_redraw() =>
        StaTestThread.Run(() =>
        {
            var helper = new ChartRenderHelper();
            var chart = new ScottPlot.WPF.WpfPlot();
            Render(helper, chart, Wide);
            chart.Plot.Axes.SetLimits(Zoomed); // the user zooms in

            Render(helper, chart, Grown); // the refresh, with a newer point and its own limits

            AssertLimits(Zoomed, chart);
        });

    [Fact]
    public void A_view_that_was_kept_is_kept_again_and_follows_a_further_pan() =>
        StaTestThread.Run(() =>
        {
            var helper = new ChartRenderHelper();
            var chart = new ScottPlot.WPF.WpfPlot();
            Render(helper, chart, Wide);
            chart.Plot.Axes.SetLimits(Zoomed);
            Render(helper, chart, Wide);

            Render(helper, chart, Wide); // a second refresh with no touch
            AssertLimits(Zoomed, chart);

            var panned = new ScottPlot.AxisLimits(25, 45, 10, 20);
            chart.Plot.Axes.SetLimits(panned);
            Render(helper, chart, Wide);
            AssertLimits(panned, chart);
        });

    [Fact]
    public void A_chart_the_user_never_moved_takes_the_limits_the_render_sets() =>
        StaTestThread.Run(() =>
        {
            var helper = new ChartRenderHelper();
            var chart = new ScottPlot.WPF.WpfPlot();
            Render(helper, chart, Wide);

            Render(helper, chart, Grown);

            AssertLimits(Grown, chart);
        });

    [Fact]
    public void A_range_change_drops_the_saved_view_of_every_chart() =>
        StaTestThread.Run(() =>
        {
            var helper = new ChartRenderHelper();
            var chart = new ScottPlot.WPF.WpfPlot();
            Render(helper, chart, Wide);
            chart.Plot.Axes.SetLimits(Zoomed);
            Render(helper, chart, Wide);
            AssertLimits(Zoomed, chart);

            helper.ForgetUserViews();
            Render(helper, chart, NewRange);

            AssertLimits(NewRange, chart);
        });

    [Fact]
    public void A_range_change_drops_a_zoom_the_chart_was_not_yet_redrawn_over() =>
        StaTestThread.Run(() =>
        {
            var helper = new ChartRenderHelper();
            var chart = new ScottPlot.WPF.WpfPlot();
            Render(helper, chart, Wide);
            chart.Plot.Axes.SetLimits(Zoomed);

            helper.ForgetUserViews(); // the picker changed before the chart was redrawn
            Render(helper, chart, NewRange);

            AssertLimits(NewRange, chart);
        });

    [Fact]
    public void Resetting_the_view_keeps_the_reset_view_and_a_later_zoom_is_kept_again() =>
        StaTestThread.Run(() =>
        {
            var helper = new ChartRenderHelper();
            var chart = new ScottPlot.WPF.WpfPlot();
            Render(helper, chart, Wide);
            chart.Plot.Axes.SetLimits(Zoomed);
            Render(helper, chart, Wide);

            chart.Plot.Axes.SetLimits(Wide); // Revert re-pins the window
            helper.ResetUserView(chart);
            Render(helper, chart, Grown);
            AssertLimits(Grown, chart);

            chart.Plot.Axes.SetLimits(Zoomed);
            Render(helper, chart, Grown);
            AssertLimits(Zoomed, chart);
        });

    [Fact]
    public void A_chart_cleared_twice_before_it_was_drawn_keeps_the_view_it_had() =>
        StaTestThread.Run(() =>
        {
            var helper = new ChartRenderHelper();
            var chart = new ScottPlot.WPF.WpfPlot();
            Render(helper, chart, Wide);
            chart.Plot.Axes.SetLimits(Zoomed);

            Fill(helper, chart, Wide); // a chart on a hidden tab is cleared and filled but not drawn
            Render(helper, chart, Wide); // then cleared and filled again

            AssertLimits(Zoomed, chart);
        });

    [Fact]
    public void An_empty_chart_shows_its_note_and_drops_the_saved_view() =>
        StaTestThread.Run(() =>
        {
            var helper = new ChartRenderHelper();
            var chart = new ScottPlot.WPF.WpfPlot();
            Render(helper, chart, Wide);
            chart.Plot.Axes.SetLimits(Zoomed);

            helper.ClearChart(chart);
            helper.RefreshEmptyChart(chart, "CPU", "%");
            using (chart.Plot.GetImage(800, 400)) { }
            AssertLimits(new ScottPlot.AxisLimits(-1, 1, -1, 1), chart);

            Render(helper, chart, Grown);
            AssertLimits(Grown, chart);
        });
}
