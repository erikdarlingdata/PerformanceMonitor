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
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using ScottPlot.WPF;
using Xunit;

namespace Darling.Tests;

/* Writes ViewerTimeHelper.CurrentDisplayMode and ActiveServerClock, process-wide statics, and restores both. */
/// <summary>
/// #10653: the PerfCast tab rendered on an STA thread, for the last #10612 review follow-ups: in Server Time mode the chart's axis and
/// the level step's dates are drawn on the PerfCast server's clock, not the active server tab's, an ended step older than the axis draws
/// no zero-width span and its legend gives its end date, the Y axis starts at 0 with the legend outside the plot (#11074), a limit reached today stands
/// out in the limits table, and the headroom sentence wraps.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class PerfCastTabClockAndDisplayRenderTests
{
    private static readonly DateTime AsOf = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>The PerfCast server's clock, two hours east of UTC.</summary>
    private static readonly ServerClock SelectedClock = ServerClock.FixedOffset(120);

    /// <summary>The active server tab's clock, ten hours west of UTC.</summary>
    private static readonly ServerClock ActiveTabClock = ServerClock.FixedOffset(-600);

    private static CpuProjection Projection(
        PerfCastHeadroomState state, CpuLevelStep? step = null, Func<int, double>? p95 = null, double band = 10)
    {
        var hours = Enumerable.Range(0, 48)
            .Select(i =>
            {
                double v = p95?.Invoke(i) ?? 40 + (i % 24);
                return new CpuProjectionHour(AsOf.AddHours(i), v, Math.Max(0, v - band), Math.Max(0, v - band / 2), v + band / 2, Math.Max(0, v - band), v + band);
            })
            .ToList();
        var summary = new PerfCastSummary(
            new PerfCastSubject("server", "srv-a"),
            52.5,
            new PerfCastLimit("cpu", 80, "percent of today's CPUs", "80% of today's 8 CPUs"),
            new PerfCastHeadroom(state, "queries", state == PerfCastHeadroomState.ReachedAtToday ? 1.0 : null, 1, null,
                "Headroom sentence for " + state + ", long enough that a column narrower than the sentence has to wrap it onto a second line of text to show it whole."),
            new[] { new PerfCastAssumption("weekly_shape", "The workload keeps its weekly shape over the lookahead.") },
            false,
            null);
        return new CpuProjection(null, 8, 4, 1, 63, hours, Array.Empty<CpuCountChange>(), null, step, null, summary, true);
    }

    private static ViewerPerfCastRead Read(CpuProjection projection, ServerClock? clock = null) =>
        new(ViewerPerfCastRead.Data, null, projection, Clock: clock);

    private static IReadOnlyList<ScottPlot.IPlottable> Plottables(PerfCastTab tab) =>
        ((WpfPlot)tab.FindName("ProjectionChart")).Plot.GetPlottables().ToList();

    /// <summary>Runs <paramref name="body"/> in Server Time mode with <see cref="ActiveTabClock"/> active, then restores both statics.</summary>
    private static void InServerTime(Action body)
    {
        var savedMode = ViewerTimeHelper.CurrentDisplayMode;
        var savedClock = ViewerTimeHelper.ActiveServerClock;
        try
        {
            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.ServerTime;
            ViewerTimeHelper.ActiveServerClock = ActiveTabClock;
            body();
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = savedMode;
            ViewerTimeHelper.ActiveServerClock = savedClock;
        }
    }

    /// <summary>The bottom axis's ticks, positions and labels, after a render at 1000 by 400.</summary>
    private static string[] BottomTicks(PerfCastTab tab)
    {
        var plot = ((WpfPlot)tab.FindName("ProjectionChart")).Plot;
        using (plot.GetImage(1000, 400))
        {
        }

        return plot.Axes.Bottom.TickGenerator.Ticks
            .Where(t => t.IsMajor)
            .Select(t => t.Position.ToString("R", System.Globalization.CultureInfo.InvariantCulture) + " " + t.Label)
            .ToArray();
    }

    [Fact]
    public void InServerTime_AStepNearMidnight_RendersOnTheSelectedServersDate_AndTheAxisOnItsClock()
    {
        StaTestThread.Run(() => InServerTime(() =>
        {
            /* 23:00 UTC on 11-10, 20 days and an hour before AsOf: 01:00 on 11-11 on the selected server's clock, 13:00 on 11-10 on the
               active tab's. It starts before the axis, so its legend gives its start date. */
            var step = new CpuLevelStep(AsOf.AddDays(-20).AddHours(-1), null, 20, 45, LevelShiftChoice.SinceStep, "CPU stepped up 20 days ago.");
            var tab = new PerfCastTab();
            tab.Show(Read(Projection(PerfCastHeadroomState.NotReached, step), SelectedClock));

            var span = Assert.Single(Plottables(tab).OfType<ScottPlot.Plottables.HorizontalSpan>());
            Assert.Equal("Level step, started 2026-11-11", span.LegendText);

            /* The axis is drawn on the selected server's clock: another active tab's clock does not move a tick or change a label. */
            var underWestTab = BottomTicks(tab);
            Assert.NotEmpty(underWestTab);
            ViewerTimeHelper.ActiveServerClock = SelectedClock;
            var underSameClock = BottomTicks(tab);
            Assert.Equal(underSameClock, underWestTab);
        }));
    }

    [Fact]
    public void AnEndedStepOlderThanTheAxis_DrawsNoZeroWidthSpan_AndItsLegendGivesItsEndDate()
    {
        StaTestThread.Run(() => InServerTime(() =>
        {
            /* 48 projected hours from AsOf: the axis starts at AsOf minus 48 hours. A step from 20 to 15 days back ended before that. */
            var ended = new CpuLevelStep(AsOf.AddDays(-20), AsOf.AddDays(-15), 20, 45, LevelShiftChoice.SinceStep, "CPU stepped up 20 days ago.");
            var tab = new PerfCastTab();
            tab.Show(Read(Projection(PerfCastHeadroomState.NotReached, ended), SelectedClock));

            Assert.Empty(Plottables(tab).OfType<ScottPlot.Plottables.HorizontalSpan>());
            var edge = Assert.Single(Plottables(tab).OfType<ScottPlot.Plottables.VerticalLine>());
            Assert.Equal(AsOf.AddHours(-48).ToOADate(), edge.X, 9);
            Assert.Equal("Level step, started 2026-11-11, ended 2026-11-16", edge.LegendText);

            /* A step that ended inside the axis keeps its span, and its legend gives its end date too. */
            var recent = ended with { StartUtc = AsOf.AddDays(-1), EndUtc = AsOf.AddHours(-6) };
            tab.Show(Read(Projection(PerfCastHeadroomState.NotReached, recent), SelectedClock));
            var span = Assert.Single(Plottables(tab).OfType<ScottPlot.Plottables.HorizontalSpan>());
            Assert.Equal(AsOf.AddHours(-6).ToOADate(), span.X2, 9);
            Assert.Equal("Level step, ended 2026-11-30", span.LegendText);
        }));
    }

    [Fact]
    public void ALowCpuBand_StartsTheYAxisAtZero_WithTheLegendOutsideThePlot()
    {
        StaTestThread.Run(() =>
        {
            /* #11074: a band from 0 to 9 under an 80% limit. The axis starts at 0, a share of CPUs having no negative part, and the legend
               is a panel outside the data area, so it covers no band. Two draws leave one legend panel, as each draw replaces it. */
            var tab = new PerfCastTab();
            var projection = Projection(PerfCastHeadroomState.NotReached, p95: i => 2 + (i % 3), band: 5);
            tab.Show(Read(projection));
            tab.Show(Read(projection));

            var (low, high) = PerfCastTab.DrawnYRange(projection);
            Assert.Equal(0d, low);
            Assert.Equal(80d, high);
            var plot = ((WpfPlot)tab.FindName("ProjectionChart")).Plot;
            var limits = plot.Axes.GetLimits();
            Assert.Equal(0d, limits.Bottom);
            Assert.True(limits.Top >= high, $"the Y axis ends at {limits.Top}, under the limit line at {high}");
            Assert.Single(plot.Axes.GetPanels().OfType<ScottPlot.Panels.LegendPanel>());
        });
    }

    /// <summary>Shows the tab in an off-screen 1000 by 700 window, then runs <paramref name="body"/> with the tab, its limits table and
    /// a way to draw the table's first row, and closes the window.</summary>
    private static void InWindow(Action<PerfCastTab, DataGrid, Func<DataGridRow>> body)
    {
        StaTestThread.Run(() =>
        {
            Window? window = null;
            try
            {
                var tab = new PerfCastTab();
                window = new Window { Content = tab, Width = 1000, Height = 700 };
                StaTestThread.ShowOffScreen(window);
                var grid = (DataGrid)tab.FindName("LimitsDataGrid");
                DataGridRow FirstRow()
                {
                    window!.UpdateLayout();
                    grid.UpdateLayout();
                    grid.ScrollIntoView(grid.Items[0]);
                    grid.UpdateLayout();
                    var row = grid.ItemContainerGenerator.ContainerFromIndex(0) as DataGridRow;
                    Assert.True(row is not null, "the limits table drew no row");
                    return row!;
                }

                body(tab, grid, FirstRow);
            }
            finally
            {
                window?.Close();
            }
        });
    }

    [Fact]
    public void ALimitReachedToday_StandsOutInTheLimitsTable()
    {
        InWindow((tab, _, firstRow) =>
        {
            tab.Show(Read(Projection(PerfCastHeadroomState.ReachedAtToday)));
            var reached = firstRow();
            Assert.True(((PerfCastLimitRow)reached.Item).IsCurrentProblem);
            Assert.Equal(FontWeights.SemiBold, reached.FontWeight);

            tab.Show(Read(Projection(PerfCastHeadroomState.NotReached)));
            var notReached = firstRow();
            Assert.False(((PerfCastLimitRow)notReached.Item).IsCurrentProblem);
            Assert.NotEqual(FontWeights.SemiBold, notReached.FontWeight);
        });
    }

    [Fact]
    public void TheHeadroomSentence_WrapsInItsColumn()
    {
        InWindow((tab, grid, firstRow) =>
        {
            tab.Show(Read(Projection(PerfCastHeadroomState.NotReached)));
            var row = firstRow();
            var headroomColumn = Assert.Single(grid.Columns, c => (string)c.Header == "Headroom");
            var cell = Assert.IsType<TextBlock>(headroomColumn.GetCellContent(row));
            Assert.Equal(TextWrapping.Wrap, cell.TextWrapping);
        });
    }
}
