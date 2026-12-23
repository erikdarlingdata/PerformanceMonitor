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
using System.Windows.Shapes;

using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Draws <see cref="PgTimelineModel.Model"/> (#12805): one stacked chart per strip and a light canvas per mark row, all over one
/// time window. The plots take no input, so their X axes stay aligned with each other and with the marks.
/// </summary>
public sealed class PgTimelineView : UserControl
{
    private const double LeftGutter = 62;
    private const double RightGutter = 14;
    private const double StripHeight = 110;

    private readonly StackPanel _panel = new() { Margin = new Thickness(8) };

    public PgTimelineView()
    {
        Content = new ScrollViewer
        {
            VerticalScrollBarVisibility = ScrollBarVisibility.Auto,
            HorizontalScrollBarVisibility = ScrollBarVisibility.Disabled,
            Content = _panel,
        };
    }

    /// <summary>The reads the tab asks. Each returns its rows; a test supplies fakes.</summary>
    internal sealed record Source(
        Func<Task<PgTimelineModel.Read<DarlingPgTrendReader.PgWaitLoadBucket>>> Waits,
        Func<Task<PgTimelineModel.Read<DarlingPgCpuUtilizationReader.CpuSample>>> Cpu,
        Func<Task<PgTimelineModel.Read<DarlingPgTrendReader.PgServerTrendPoint>>> Server,
        Func<Task<PgTimelineModel.Read<DarlingPgWriteStatsReader.PgCheckpointTrendPoint>>> Checkpoints,
        Func<Task<PgTimelineModel.Read<DarlingPgBlockingReader.PgBlockingChainRow>>> Blocking,
        Func<Task<PgTimelineModel.Read<DarlingPgDeadlockReader.PgDeadlockRow>>> Deadlocks,
        Func<Task<PgTimelineModel.Read<DarlingPgServerConfigReader.PgConfigChangeRow>>> Config,
        Func<Task<PgTimelineModel.Read<DarlingPgLogEventReader.PgLogEventRow>>> Logs,
        Func<Task<PgTimelineModel.Read<DarlingPgLogEventReader.PgLogEventRow>>> Vacuum,
        Func<Task<PgTimelineModel.Read<DarlingPgInstanceEventsReader.PgInstanceEventRow>>> Events,
        Func<Task<PgTimelineModel.Read<ViewerAlertRow>>> Alerts);

    /// <summary>Runs the reads a few at a time. A failed read says so in its own strip or row and costs no other.</summary>
    internal async Task LoadTimelineAsync(Source source, DateTime startUtc, DateTime endUtc)
    {
        var sections = new List<ViewerServerTab.PgSection>();
        Func<PgTimelineModel.Read<T>> Slot<T>(string label, Func<Task<PgTimelineModel.Read<T>>> load)
        {
            var result = new PgTimelineModel.Read<T>([], $"{label} was not read.");
            sections.Add(new(
                async () => result = await load(),
                ex =>
                {
                    ViewerLogger.Warn("PostgreSQL timeline", $"{label} read failed: {ex.Message}");
                    result = new([], $"{label} could not be read: {ex.Message}");
                }));
            return () => result;
        }

        var waits = Slot("wait load", source.Waits);
        var cpu = Slot("instance CPU", source.Cpu);
        var server = Slot("server transactions", source.Server);
        var checkpoints = Slot("checkpoints", source.Checkpoints);
        var blocking = Slot("blocking", source.Blocking);
        var deadlocks = Slot("deadlocks", source.Deadlocks);
        var config = Slot("configuration changes", source.Config);
        var logs = Slot("log errors", source.Logs);
        var vacuum = Slot("autovacuum runs", source.Vacuum);
        var events = Slot("instance events", source.Events);
        var alerts = Slot("alerts", source.Alerts);

        await ViewerServerTab.RunPgSectionsAsync(sections);

        ShowTimeline(PgTimelineModel.Build(new(waits(), cpu(), server(), checkpoints(), blocking(), deadlocks(), config(), logs(), vacuum(),
            events(), alerts()), startUtc, endUtc), startUtc, endUtc);
    }

    internal void ShowTimeline(PgTimelineModel.Model model, DateTime startUtc, DateTime endUtc)
    {
        _panel.Children.Clear();
        _panel.Children.Add(Muted("Hover a mark for its time and detail."));

        foreach (var strip in model.Strips)
        {
            var header = new DockPanel();
            var keys = new StackPanel { Orientation = Orientation.Horizontal, Margin = new Thickness(0, 0, RightGutter, 0) };
            DockPanel.SetDock(keys, Dock.Right);
            header.Children.Add(keys);
            header.Children.Add(Title($"{strip.Title} ({strip.Unit}{(strip.Bytes ? ", bytes" : "")})"));
            _panel.Children.Add(header);

            if (strip.Note is not null)
            {
                _panel.Children.Add(Muted(strip.Note));
                continue;
            }

            if (strip.Series.Count > 1)
            {
                foreach (var series in strip.Series.Where(s => s.Points.Count > 0))
                {
                    keys.Children.Add(new TextBlock { Text = series.Label, Foreground = Brush(series.Color), FontSize = 11, Margin = new Thickness(10, 0, 0, 0) });
                }
            }

            _panel.Children.Add(BuildStripChart(strip, startUtc, endUtc));
        }

        foreach (var row in model.Rows)
        {
            _panel.Children.Add(Title(row.Title + (row.CapNote is null ? "" : $" ({row.CapNote})")));
            _panel.Children.Add(row.Note is not null ? Muted(row.Note) : BuildMarkCanvas(row, startUtc, endUtc));
        }
    }

    private static ScottPlot.WPF.WpfPlot BuildStripChart(PgTimelineModel.Strip strip, DateTime startUtc, DateTime endUtc)
    {
        var chart = new ScottPlot.WPF.WpfPlot { Height = StripHeight };
        var colors = ChartStyle.GetThemeColors();
        chart.Plot.FigureBackground.Color = colors.FigureBackground;
        chart.Plot.DataBackground.Color = colors.DataBackground;
        chart.Plot.Axes.Color(colors.Text);
        chart.Plot.Grid.MajorLineColor = colors.Grid;
        chart.Plot.Legend.IsVisible = false;

        var high = 0.0;
        foreach (var series in strip.Series.Where(s => s.Points.Count > 0))
        {
            var line = chart.Plot.Add.Scatter(
                series.Points.Select(p => p.TimeUtc.ToOADate()).ToArray(),
                series.Points.Select(p => p.Value).ToArray());
            ChartStyle.StyleScatter(line);
            line.Color = ScottPlot.Color.FromHex(series.Color);
            high = Math.Max(high, series.Points.Max(p => p.Value));
        }

        chart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        chart.Plot.Axes.SetLimits(startUtc.ToOADate(), endUtc.ToOADate(), 0, strip.Max ?? (high > 0 ? high * 1.1 : 1));
        chart.Plot.Layout.Fixed(new ScottPlot.PixelPadding((float)LeftGutter, (float)RightGutter, 20, 4));
        chart.UserInputProcessor.Disable();
        chart.Refresh();
        return chart;
    }

    /// <summary>The row's marks, placed on the charts' time scale and moved when the width changes.</summary>
    private static Canvas BuildMarkCanvas(PgTimelineModel.Row row, DateTime startUtc, DateTime endUtc)
    {
        var canvas = new Canvas { Height = 16, Margin = new Thickness(0, 0, 0, 2), ClipToBounds = true };
        var span = Math.Max(1, (endUtc - startUtc).TotalSeconds);
        var ticks = new List<(Rectangle Tick, double At)>();
        foreach (var mark in row.Marks.Where(m => m.TimeUtc >= startUtc && m.TimeUtc <= endUtc))
        {
            var tick = new Rectangle
            {
                Width = 3,
                Height = 14,
                Fill = Brush(row.Color),
                ToolTip = ViewerTimeHelper.FormatForDisplay(mark.TimeUtc, "yyyy-MM-dd HH:mm:ss") + "  " + mark.Text,
            };
            canvas.Children.Add(tick);
            ticks.Add((tick, (mark.TimeUtc - startUtc).TotalSeconds / span));
        }

        canvas.SizeChanged += (_, e) =>
        {
            var width = Math.Max(0, e.NewSize.Width - LeftGutter - RightGutter);
            foreach (var (tick, at) in ticks)
            {
                Canvas.SetLeft(tick, LeftGutter + at * width - 1);
            }
        };
        return canvas;
    }

    private static TextBlock Title(string text) => new() { Text = text, FontWeight = FontWeights.SemiBold, Margin = new Thickness(0, 8, 0, 2) };

    private static TextBlock Muted(string text)
    {
        var block = new TextBlock { FontSize = 12, TextWrapping = TextWrapping.Wrap };
        block.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundMutedBrush");
        EmptyState.SetMessage(block, text);
        return block;
    }

    private static SolidColorBrush Brush(string hex) => new((Color)ColorConverter.ConvertFromString(hex));
}
