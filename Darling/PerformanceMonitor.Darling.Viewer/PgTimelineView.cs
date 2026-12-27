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
using System.Windows.Documents;
using System.Windows.Input;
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
    private readonly TextBlock _rangeLine = new() { FontSize = 12, Margin = new Thickness(0, 2, 0, 0), Visibility = Visibility.Collapsed };
    private readonly List<Action> _paintSelection = [];
    private (DateTime From, DateTime To)? _selection;
    private DateTime _startUtc;
    private DateTime _endUtc;

    /// <summary>Asks for the top queries of a dragged range (#12805), as naive-UTC bounds.</summary>
    internal event Action<DateTime, DateTime>? TopQueriesRequested;

    /// <summary>The words of the link under the hint, or empty while no range is selected.</summary>
    internal string RangeText => _selection is { } s
        ? $"Show top queries for {ViewerTimeHelper.FormatForDisplay(s.From, "MM-dd HH:mm")} to {ViewerTimeHelper.FormatForDisplay(s.To, "MM-dd HH:mm")}"
        : "";

    /// <summary>The time range between two horizontal positions on a strip of this width, or null for a click or a strip too narrow.</summary>
    internal static (DateTime From, DateTime To)? RangeAt(double x1, double x2, double width, DateTime startUtc, DateTime endUtc)
    {
        var plot = width - LeftGutter - RightGutter;
        if (plot <= 0 || Math.Abs(x2 - x1) < 4)
        {
            return null;
        }

        DateTime At(double x) => startUtc + TimeSpan.FromTicks((long)((endUtc - startUtc).Ticks * Math.Clamp((x - LeftGutter) / plot, 0, 1)));
        var (from, to) = (At(Math.Min(x1, x2)), At(Math.Max(x1, x2)));
        return to > from ? (from, to) : null;
    }

    /// <summary>Selects a range: the strips shade it and the line under the hint offers its top queries.</summary>
    internal void SelectRange((DateTime From, DateTime To)? range)
    {
        _selection = range;
        _rangeLine.Inlines.Clear();
        if (range is { } chosen)
        {
            var link = new Hyperlink(new Run(RangeText));
            link.Click += (_, _) => TopQueriesRequested?.Invoke(chosen.From, chosen.To);
            _rangeLine.Inlines.Add(link);
        }

        _rangeLine.Visibility = range is null ? Visibility.Collapsed : Visibility.Visible;
        foreach (var paint in _paintSelection)
        {
            paint();
        }
    }

    public PgTimelineView()
    {
        Content = new ScrollViewer
        {
            VerticalScrollBarVisibility = ScrollBarVisibility.Auto,
            HorizontalScrollBarVisibility = ScrollBarVisibility.Disabled,
            Content = _panel,
        };

        /* The strips take their colours when drawn, so a theme change draws them again (#12805). A theme picked while the
           view was off screen is caught when it comes back. */
        Loaded += (_, _) =>
        {
            ThemeManager.ThemeChanged -= OnThemeChanged;
            ThemeManager.ThemeChanged += OnThemeChanged;
            if (_drawn is { } last && last.Theme != ThemeManager.CurrentTheme)
            {
                Redraw();
            }
        };
        Unloaded += (_, _) => ThemeManager.ThemeChanged -= OnThemeChanged;
    }

    private (PgTimelineModel.Model Model, DateTime Start, DateTime End, string Theme)? _drawn;

    private void OnThemeChanged(string _) => Redraw();

    private void Redraw()
    {
        if (_drawn is { } last)
        {
            ShowTimeline(last.Model, last.Start, last.End);
        }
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
        Func<Task<PgTimelineModel.Read<DarlingPgSchemaChangesReader.PgSchemaChangeRow>>> Schema,
        Func<Task<PgTimelineModel.Read<DarlingPgLogEventReader.PgLogEventRow>>> Logs,
        Func<Task<PgTimelineModel.Read<DarlingPgLogEventReader.PgLogEventRow>>> Vacuum,
        Func<Task<PgTimelineModel.Read<DarlingPgInstanceEventsReader.PgInstanceEventRow>>> Events,
        Func<Task<PgTimelineModel.Read<ViewerAlertRow>>> Alerts);

    /// <summary>Runs the reads a few at a time. A failed read says so in its own strip or row and costs no other.</summary>
    internal async Task LoadTimelineAsync(Source source, DateTime startUtc, DateTime endUtc)
    {
        if (_panel.Children.Count == 0)
        {
            _panel.Children.Add(Muted("Loading..."));
        }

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
        var schema = Slot("schema changes", source.Schema);
        var logs = Slot("log errors", source.Logs);
        var vacuum = Slot("autovacuum runs", source.Vacuum);
        var events = Slot("instance events", source.Events);
        var alerts = Slot("alerts", source.Alerts);

        await ViewerServerTab.RunPgSectionsAsync(sections);

        ShowTimeline(PgTimelineModel.Build(new(waits(), cpu(), server(), checkpoints(), blocking(), deadlocks(), config(), schema(), logs(), vacuum(),
            events(), alerts()), startUtc, endUtc), startUtc, endUtc);
    }

    internal void ShowTimeline(PgTimelineModel.Model model, DateTime startUtc, DateTime endUtc)
    {
        _panel.Children.Clear();
        _panel.Children.Add(Muted("Hover a mark for its time and detail. Drag across a strip to pick a range."));
        _panel.Children.Add(_rangeLine);
        _paintSelection.Clear();
        (_startUtc, _endUtc) = (startUtc, endUtc);
        _drawn = (model, startUtc, endUtc, ThemeManager.CurrentTheme);

        foreach (var strip in model.Strips)
        {
            var header = new DockPanel();
            var keys = new StackPanel { Orientation = Orientation.Horizontal, Margin = new Thickness(0, 0, RightGutter, 0) };
            DockPanel.SetDock(keys, Dock.Right);
            header.Children.Add(keys);
            header.Children.Add(Title($"{strip.Title} ({strip.Unit}{(strip.Bytes ? ", bytes" : "")})"
                + (strip.SamplerChangedAtUtc is { } changedAt ? $" (from {ViewerTimeHelper.FormatForDisplay(changedAt, "MM-dd HH:mm")}, when the sampler changed)" : "")));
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
                    /* The line's color is on the mark only: it is too pale for text on a light theme. */
                    keys.Children.Add(new Border { Width = 10, Height = 3, Background = Brush(series.Color), VerticalAlignment = VerticalAlignment.Center, Margin = new Thickness(10, 0, 4, 0) });
                    var label = new TextBlock { Text = series.Label, FontSize = 11 };
                    label.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundBrush");
                    keys.Children.Add(label);
                }
            }

            _panel.Children.Add(Selectable(BuildStripChart(strip, startUtc, endUtc)));
        }

        foreach (var row in model.Rows)
        {
            _panel.Children.Add(Title(row.Title + (row.CapNote is null ? "" : $" ({row.CapNote})")));
            _panel.Children.Add(row.Note is not null ? Muted(row.Note) : BuildMarkCanvas(row, startUtc, endUtc));
        }

        /* A refresh keeps a selection the new window still holds. */
        SelectRange(_selection is { } s && s.From >= startUtc && s.To <= endUtc ? s : null);
    }

    /// <summary>The chart under a clear layer that takes the drag and shades the selected range.</summary>
    private Grid Selectable(UIElement chart)
    {
        var shade = new Border { Background = new SolidColorBrush(Color.FromArgb(50, 128, 160, 255)), Height = StripHeight, Visibility = Visibility.Collapsed };
        var layer = new Canvas { Background = Brushes.Transparent, ClipToBounds = true };
        layer.Children.Add(shade);
        double? down = null;

        void Shade(double x1, double x2)
        {
            Canvas.SetLeft(shade, Math.Min(x1, x2));
            shade.Width = Math.Abs(x2 - x1);
            shade.Visibility = Visibility.Visible;
        }

        void Paint()
        {
            var plot = layer.ActualWidth - LeftGutter - RightGutter;
            var span = (_endUtc - _startUtc).TotalSeconds;
            if (_selection is not { } s || plot <= 0 || span <= 0)
            {
                shade.Visibility = Visibility.Collapsed;
                return;
            }

            double X(DateTime at) => LeftGutter + (at - _startUtc).TotalSeconds / span * plot;
            Shade(X(s.From), X(s.To));
        }

        layer.MouseLeftButtonDown += (_, e) =>
        {
            down = e.GetPosition(layer).X;
            layer.CaptureMouse();
        };
        layer.MouseMove += (_, e) =>
        {
            if (down is { } from && e.LeftButton == MouseButtonState.Pressed)
            {
                Shade(from, e.GetPosition(layer).X);
            }
        };
        layer.MouseLeftButtonUp += (_, e) =>
        {
            if (down is not { } from)
            {
                return;
            }

            down = null;
            layer.ReleaseMouseCapture();
            SelectRange(RangeAt(from, e.GetPosition(layer).X, layer.ActualWidth, _startUtc, _endUtc));
        };
        layer.SizeChanged += (_, _) => Paint();
        _paintSelection.Add(Paint);

        var host = new Grid();
        host.Children.Add(chart);
        host.Children.Add(layer);
        return host;
    }

    private static ScottPlot.WPF.WpfPlot BuildStripChart(PgTimelineModel.Strip strip, DateTime startUtc, DateTime endUtc)
    {
        var chart = new ScottPlot.WPF.WpfPlot { Height = StripHeight };
        var colors = ChartStyle.GetThemeColors();
        chart.Plot.FigureBackground.Color = colors.FigureBackground;
        chart.Plot.DataBackground.Color = colors.DataBackground;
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
        chart.Plot.Axes.Color(colors.Text); // after the time axis, which is a new one
        chart.Plot.Axes.SetLimits(startUtc.ToOADate(), endUtc.ToOADate(), 0, strip.Max ?? (high > 0 ? high * 1.1 : 1));
        chart.Plot.Layout.Fixed(new ScottPlot.PixelPadding((float)LeftGutter, (float)RightGutter, 20, 8));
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
