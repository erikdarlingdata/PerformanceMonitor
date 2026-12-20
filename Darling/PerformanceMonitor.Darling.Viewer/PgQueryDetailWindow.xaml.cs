/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #12273: everything the store knows about one PostgreSQL queryid in the toolbar's window, in one place. It calls the same composite read the
/// <c>get_pg_query_detail</c> tool answers from (<see cref="ViewerDataService.GetPgQueryDetailAsync"/>) and shows each part as a section from
/// <see cref="PgQueryDetailSections"/>: a grid for a part that is ok, its message alone for any other status. The queryid is the text of an int64.
/// </summary>
public partial class PgQueryDetailWindow : Window
{
    private readonly ViewerDataService _dataService;
    private readonly int _serverId;
    private readonly string _queryId;
    private readonly DateTime _startUtc;
    private readonly DateTime _endUtc;
    private ChartHoverHelper? _chartHover;
    private PgQueryDetail? _detail;

    public PgQueryDetailWindow(ViewerDataService dataService, int serverId, string serverName, string queryId, DateTime startUtc, DateTime endUtc)
    {
        InitializeComponent();
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        LocationChanged += (_, _) => WindowWorkArea.Clamp(this);
        _dataService = dataService;
        _serverId = serverId;
        _queryId = queryId;
        _startUtc = startUtc;
        _endUtc = endUtc;

        QueryIdentifierText.Text = $"Query {queryId} on {serverName}";
        SummaryText.Text = "Loading...";
        Loaded += async (_, _) => await LoadAsync();
        ThemeManager.ThemeChanged += OnThemeChanged;
        Closed += (_, _) => ThemeManager.ThemeChanged -= OnThemeChanged;
    }

    private async Task LoadAsync()
    {
        try
        {
            _detail = await _dataService.GetPgQueryDetailAsync(_serverId, _queryId, _startUtc, _endUtc);
        }
        catch (Exception ex)
        {
            SummaryText.Text = $"Error loading the query: {ex.Message}";
            return;
        }

        var d = _detail;
        QueryIdentifierText.Text = PgQueryDetailSections.Header(d);
        SummaryText.Text = PgQueryDetailSections.Summary(d);
        if (!string.IsNullOrWhiteSpace(d.QueryText))
        {
            QueryTextBox.Text = d.QueryText;
            QueryTextBox.Visibility = Visibility.Visible;
        }

        SectionsPanel.Children.Clear();
        foreach (var section in PgQueryDetailSections.Build(d))
        {
            AddSection(section);
        }

        UpdateChart(d);
    }

    private void AddSection(PgQueryDetailSection section)
    {
        SectionsPanel.Children.Add(new TextBlock { Text = section.Heading, FontSize = 14, FontWeight = FontWeights.Bold, Margin = new Thickness(0, 8, 0, 4) });

        if (section.Table is not { } table)
        {
            /* Not ok: the message and nothing else, never an empty grid. */
            var message = new TextBlock { Text = section.Message, TextWrapping = TextWrapping.Wrap };
            message.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundDimBrush");
            SectionsPanel.Children.Add(message);
            return;
        }

        var grid = new DataGrid
        {
            AutoGenerateColumns = false,
            IsReadOnly = true,
            CanUserSortColumns = false,
            MaxHeight = 240,
            ItemsSource = table.Rows,
            HorizontalScrollBarVisibility = ScrollBarVisibility.Auto,
            VerticalScrollBarVisibility = ScrollBarVisibility.Auto,
            Style = (Style)FindResource("DarkGrid"),
        };
        for (var i = 0; i < table.Headers.Count; i++)
        {
            grid.Columns.Add(new DataGridTextColumn { Header = table.Headers[i], Binding = new System.Windows.Data.Binding($"[{i}]") });
        }

        SectionsPanel.Children.Add(grid);
        if (section.Note is { Length: > 0 } note)
        {
            var noteText = new TextBlock { Text = note, TextWrapping = TextWrapping.Wrap, Margin = new Thickness(0, 4, 0, 0) };
            noteText.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundDimBrush");
            SectionsPanel.Children.Add(noteText);
        }
    }

    /// <summary>The mean duration per bucket, drawn only when the series part is ok.</summary>
    private void UpdateChart(PgQueryDetail d)
    {
        DurationChart.Plot.Clear();
        System.Collections.Generic.IReadOnlyList<PerformanceMonitor.Darling.Storage.DarlingPgTrendReader.PgQueryDurationTrendPoint> points =
            d.Series.Status == PgQueryDetailStatus.Ok ? d.Series.Value.Duration : [];
        if (points.Count == 0)
        {
            ChartBorder.Visibility = Visibility.Collapsed;
            DurationChart.Refresh();
            return;
        }

        ChartBorder.Visibility = Visibility.Visible;
        var xs = points.Select(p => p.CollectionTimeUtc.ToOADate()).ToArray();
        var ys = points.Select(p => p.MeanExecMs).ToArray();
        var scatter = DurationChart.Plot.Add.TimeSeries(xs, ys);
        scatter.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("MetricTrend"));
        ChartStyle.StyleScatter(scatter);
        scatter.LegendText = "Mean duration (ms)";

        _chartHover ??= new ChartHoverHelper(DurationChart, "ms", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _chartHover.Clear();
        _chartHover.Add(scatter, "Mean duration (ms)");

        DurationChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        ChartStyle.ApplyMinimalChartTheme(DurationChart);
        DurationChart.Refresh();
    }

    private void OnThemeChanged(string _)
    {
        ChartStyle.ApplyMinimalChartTheme(DurationChart);
        DurationChart.Refresh();
    }

    private void Close_Click(object sender, RoutedEventArgs e) => Close();
}
