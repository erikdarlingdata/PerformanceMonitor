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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #12273: everything the store knows about one PostgreSQL queryid in the toolbar's window, from the composite read behind
/// <c>get_pg_query_detail</c> (<see cref="ViewerDataService.GetPgQueryDetailAsync"/>). The queryid is the text of an int64.
/// </summary>
public partial class PgQueryDetailWindow : Window
{
    private readonly ViewerDataService _dataService;
    private readonly DarlingServer _server;
    private readonly string _queryId;
    private readonly DateTime _startUtc;
    private readonly DateTime _endUtc;
    private ChartHoverHelper? _chartHover;
    private PgQueryDetail? _detail;
    private IReadOnlyList<PgDisplay.CapturedPlanRow> _plans = [];
    private string? _plansError;

    public PgQueryDetailWindow(ViewerDataService dataService, DarlingServer server, string queryId, DateTime startUtc, DateTime endUtc)
    {
        InitializeComponent();
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        LocationChanged += (_, _) => WindowWorkArea.Clamp(this);
        _dataService = dataService;
        _server = server;
        _queryId = queryId;
        _startUtc = startUtc;
        _endUtc = endUtc;

        QueryIdentifierText.Text = $"Query {queryId} on {server.DisplayName}";
        SummaryText.Text = "Loading...";
        Loaded += async (_, _) => await LoadAsync();
        ThemeManager.ThemeChanged += OnThemeChanged;
        Closed += (_, _) => ThemeManager.ThemeChanged -= OnThemeChanged;
    }

    private const int PlanRowCap = 100;

    private async Task LoadAsync()
    {
        try
        {
            _detail = await _dataService.GetPgQueryDetailAsync(_server, _queryId, _startUtc, _endUtc);
        }
        catch (Exception ex)
        {
            SummaryText.Text = $"Error loading the query: {ex.Message}";
            return;
        }

        /* #12805: the plan shapes carry no JSON, so the stored plans are read beside the detail. A failure says so under Plans. */
        _plans = [];
        _plansError = null;
        if (_detail.Plans.Status == PgQueryDetailStatus.Ok && PgQueryDetailSections.TryParseQueryId(_queryId, out var id))
        {
            try
            {
                _plans = (await _dataService.GetPgQueryPlanCapturesAsync(_server.ServerId, id, _startUtc, _endUtc, PlanRowCap))
                    .Select(PgDisplay.CapturedPlan).ToList();
            }
            catch (Exception ex)
            {
                _plansError = $"Error loading the stored plans: {ex.Message}";
            }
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

        if (section.Key == "plans")
        {
            AddPlanButtons();
        }
        else if (section.Key == "plan_changes" && _detail is { } detail)
        {
            AddCompareButtons(detail);
        }
    }

    /// <summary>One "Open plan" button for each stored plan of the statement (#12805).</summary>
    private void AddPlanButtons()
    {
        if (_plansError is not null)
        {
            SectionsPanel.Children.Add(new TextBlock { Text = _plansError, TextWrapping = TextWrapping.Wrap });
            return;
        }

        var panel = new WrapPanel { Margin = new Thickness(0, 4, 0, 0) };
        foreach (var plan in _plans.Where(p => p.PlanJson.Length > 0))
        {
            panel.Children.Add(PlanButton("Open plan " + plan.PlanHash, () => PgPlanTreeWindow.Open(this, plan.PlanJson, plan.IsEstimated)));
        }

        SectionsPanel.Children.Add(panel);
    }

    /// <summary>"Compare plans" for each plan change whose two plans are stored (#12805).</summary>
    private void AddCompareButtons(PgQueryDetail d)
    {
        var panel = new WrapPanel { Margin = new Thickness(0, 4, 0, 0) };
        foreach (var (from, to) in PgQueryDetailSections.ComparablePlans(d.PlanChanges, _plans))
        {
            panel.Children.Add(PlanButton($"Compare plans {from.PlanHash} and {to.PlanHash}", () => PgPlanCompareWindow.Open(this, from, to)));
        }

        SectionsPanel.Children.Add(panel);
    }

    private static Button PlanButton(string text, Action open)
    {
        var button = new Button
        {
            /* An access-key marker would eat an underscore in a hash. */
            Content = text.Replace("_", "__", StringComparison.Ordinal),
            Padding = new Thickness(10, 3, 10, 3),
            Margin = new Thickness(0, 0, 8, 4),
        };
        button.Click += (_, _) => open();
        return button;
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
