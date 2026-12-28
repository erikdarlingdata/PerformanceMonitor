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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Runs a saved Custom View (#6390 S6). Each composed panel goes through <see cref="ViewerDataService.RunComposedPanelAsync"/>,
/// the call the web makes. A v1 read panel is not run: it says to open the web dashboard. A refusal or error shows the
/// runner's own sentence on that panel.
/// </summary>
public partial class CustomViewRunWindow : Window
{
    private readonly ViewerDataService _dataService;
    private readonly CustomView _view;
    private BackgroundCancelSource? _cts;
    private readonly BackgroundCancelSource _closing = new();

    /// <summary>Reads the server list. A test swaps it to hold the read.</summary>
    internal Func<CancellationToken, Task<List<DarlingServer>>> ReadServers { get; set; }

    /* Kept beside every later status, or the first run would write over why the list has no servers. */
    private string _serverListFailure = "";

    private sealed record ServerChoice(string? Name, string Display);

    public CustomViewRunWindow(ViewerDataService dataService, CustomView view)
    {
        InitializeComponent();
        /* Opens taller than a 768 screen's work area, so cap it to the work area of the monitor it is on the way the Add Server
           dialog does, once there is an HWND to ask which monitor, and again when the window is dragged to another. */
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        LocationChanged += (_, _) => WindowWorkArea.Clamp(this);
        _dataService = dataService ?? throw new ArgumentNullException(nameof(dataService));
        ReadServers = _dataService.GetPickerServersAsync;
        _view = view ?? throw new ArgumentNullException(nameof(view));
        ViewTitle.Text = view.Name;
        Title = $"Run Custom View - {view.Name}";
        Closing += (_, _) =>
        {
            _closing.Cancel();
            _cts?.Cancel();
        };
        Loaded += async (_, _) => await StartAsync();
    }

    /// <summary>Reads the server list, then runs the view. A window that closed during the read starts nothing more (#13646).</summary>
    private async Task StartAsync()
    {
        var choices = new List<ServerChoice> { new(null, "All servers") };
        try
        {
            choices.AddRange((await ReadServers(_closing.Token)).Select(s => new ServerChoice(s.ServerName, s.DisplayName)));
        }
        catch (Exception) when (_closing.IsCancellationRequested)
        {
            return;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _serverListFailure = $" The server list could not be read: {ex.Message}";
        }

        if (_closing.IsCancellationRequested)
        {
            return;
        }

        ServerBox.ItemsSource = choices;
        ServerBox.SelectedIndex = 0;
        await RunAsync();
    }

    private async void Run_Click(object sender, RoutedEventArgs e) => await RunAsync();

    private void Close_Click(object sender, RoutedEventArgs e) => Close();

    private async Task RunAsync()
    {
        _cts?.Cancel();
        var cts = _cts = new BackgroundCancelSource();
        var choice = ServerBox.SelectedItem as ServerChoice;
        var server = choice?.Name;
        var (items, error) = ViewerCustomViewRun.Plan(_view.DefinitionJson, server);
        Panels.Children.Clear();
        if (error is not null)
        {
            RunStatus.Text = error + _serverListFailure;
            return;
        }

        RunButton.IsEnabled = false;
        RunStatus.Text = "Running..." + _serverListFailure;
        try
        {
            foreach (var item in items)
            {
                var host = new StackPanel();
                Panels.Children.Add(Card(item.Title, host));
                if (item.Kind == ViewerRunItemKind.Markdown)
                {
                    host.Children.Add(new TextBlock { Text = item.Text, TextWrapping = TextWrapping.Wrap });
                }
                else if (item.Kind == ViewerRunItemKind.ReadPanel)
                {
                    host.Children.Add(Muted(item.Text!));
                }
                else
                {
                    host.Children.Add(Muted("Running..."));
                    var run = await _dataService.RunComposedPanelAsync(item.Body!, cts.Token);
                    /* A read can answer after its cancel. Its cards are no longer on screen. */
                    cts.Token.ThrowIfCancellationRequested();
                    host.Children.Clear();
                    Show(host, item, run);
                }
            }

            RunStatus.Text = $"{CountText.Plural(items.Count(i => i.Kind == ViewerRunItemKind.Composed), "panel")} run for {choice?.Display ?? "All servers"}.{_serverListFailure}";
        }
        catch (OperationCanceledException)
        {
            /* The window closed, or Run was pressed again. */
        }
        finally
        {
            if (ReferenceEquals(_cts, cts))
            {
                RunButton.IsEnabled = true;
            }
        }
    }

    private void Show(StackPanel host, ViewerRunItem item, ViewerPanelRun run)
    {
        if (!run.Ok)
        {
            host.Children.Add(new TextBlock { Text = run.Error, TextWrapping = TextWrapping.Wrap, Foreground = (Brush)FindResource("WarningTextBrush") });
            return;
        }

        var rows = run.Payload!["rows"] as JsonArray ?? new JsonArray();
        if (rows.Count == 0)
        {
            host.Children.Add(Muted("No data in this window."));
        }
        else if (item.Viz == "stat")
        {
            host.Children.Add(new TextBlock { Text = ViewerCustomViewRun.StatText(rows), FontSize = 32, FontWeight = FontWeights.Bold });
        }
        else if (item.Viz == "bandlist")
        {
            var table = ViewerCustomViewRun.ToTable(rows);
            foreach (System.Data.DataRow row in table.Rows)
            {
                host.Children.Add(new TextBlock { Text = "● " + string.Join("  ", row.ItemArray.Select(c => c is DBNull ? "" : Convert.ToString(c))), Margin = new Thickness(0, 2, 0, 2) });
            }
        }
        else if (ViewerCustomViewRun.IsLineFamily(item.Viz) && ViewerCustomViewRun.Lines(rows) is { Count: > 0 } lines)
        {
            host.Children.Add(Chart(lines));
            if (ViewerCustomViewRun.SeriesCapNotice(lines.Count) is { } capNotice)
            {
                host.Children.Add(Muted(capNotice));
            }
        }
        else
        {
            host.Children.Add(Grid(rows));
        }

        if (run.Payload["notice"] is JsonValue notice && notice.TryGetValue<string>(out var text) && text.Length > 0)
        {
            host.Children.Add(Muted(text));
        }

        if (run.Payload["partial_bucket_note"] is JsonValue partial && partial.TryGetValue<string>(out var partialText))
        {
            host.Children.Add(Muted(partialText));
        }

        /* #7668: the run's warnings for a panel that will not draw what its author meant (a /sec counter charted as its running total). */
        if (run.Payload["warnings"] is JsonArray warnings)
        {
            foreach (var warning in warnings)
            {
                if (warning is JsonValue value && value.TryGetValue<string>(out var warningText) && warningText.Length > 0)
                {
                    host.Children.Add(Muted(warningText));
                }
            }
        }
    }

    private DataGrid Grid(JsonArray rows) => new()
    {
        Style = (Style)FindResource("DarkGrid"),
        ItemsSource = ViewerCustomViewRun.ToTable(rows).DefaultView,
        IsReadOnly = true,
        MaxHeight = 360,
        AutoGenerateColumns = true,
    };

    private static ScottPlot.WPF.WpfPlot Chart(IReadOnlyList<(string Name, IReadOnlyList<(DateTime Bucket, double Value)> Points)> lines)
    {
        var chart = new ScottPlot.WPF.WpfPlot { Height = 280 };
        var palette = ChartPalette.CyclingPalette.ToArray();
        var index = 0;
        foreach (var (name, points) in lines.Take(ViewerCustomViewRun.MaxSeries))
        {
            var scatter = chart.Plot.Add.TimeSeries(points.Select(p => p.Bucket.ToOADate()).ToArray(), points.Select(p => p.Value).ToArray());
            scatter.Color = ScottPlot.Color.FromHex(palette[index++ % palette.Length]);
            scatter.LegendText = name;
            ChartStyle.StyleScatter(scatter);
        }

        chart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.FleetWideZone);
        ChartStyle.ApplyThemeToChart(chart);
        chart.Plot.ShowLegend();
        chart.Refresh();
        return chart;
    }

    private Border Card(string title, UIElement body)
    {
        var stack = new StackPanel();
        if (!string.IsNullOrWhiteSpace(title))
        {
            stack.Children.Add(new TextBlock { Text = title, FontWeight = FontWeights.SemiBold, Margin = new Thickness(0, 0, 0, 6) });
        }

        stack.Children.Add(body);
        return new Border
        {
            Child = stack,
            Padding = new Thickness(10),
            Margin = new Thickness(0, 0, 0, 10),
            BorderThickness = new Thickness(1),
            BorderBrush = (Brush)FindResource("BorderBrush"),
        };
    }

    private TextBlock Muted(string text) => new()
    {
        Text = text,
        TextWrapping = TextWrapping.Wrap,
        Foreground = (Brush)FindResource("ForegroundMutedBrush"),
    };
}
