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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Queries, Performance Trends sub-tab: a 2x2 grid of trend charts (query, procedure and Query Store duration, execution
/// count). The plot X is naive-UTC <c>collection_time</c>, labelled in <see cref="ViewerTimeHelper.CurrentDisplayZone"/> (#4766).
/// <para>Each chart with a series draws a dashed line per baseline discontinuity (#3653, #3694, #3705): after a restart,
/// failover, rename or statistics reset a delta series steps because it re-baselines, not because the workload moved. The
/// markers are the MCP trend tools' <c>discontinuities[]</c>.</para>
/// </summary>
public partial class ViewerServerTab
{
    private ChartHoverHelper? _queryDurationTrendHover;
    private ChartHoverHelper? _procDurationTrendHover;
    private ChartHoverHelper? _queryStoreDurationTrendHover;
    private ChartHoverHelper? _executionCountTrendHover;

    /// <summary>Themes the four trend charts up front and wires their hover tooltips (Lite's per-chart
    /// units). Called from <see cref="InitializeQueriesTab"/> so the charts don't flash white before the
    /// Performance Trends sub-tab's first load.</summary>
    private void InitializeQueryTrendCharts()
    {
        ApplyTheme(QueryDurationTrendChart);
        QueryDurationTrendChart.Refresh();
        ApplyTheme(ProcDurationTrendChart);
        ProcDurationTrendChart.Refresh();
        ApplyTheme(QueryStoreDurationTrendChart);
        QueryStoreDurationTrendChart.Refresh();
        ApplyTheme(ExecutionCountTrendChart);
        ExecutionCountTrendChart.Refresh();

        _queryDurationTrendHover = new ChartHoverHelper(QueryDurationTrendChart, "ms/sec", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _procDurationTrendHover = new ChartHoverHelper(ProcDurationTrendChart, "ms/sec", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _queryStoreDurationTrendHover = new ChartHoverHelper(QueryStoreDurationTrendChart, "ms/sec", displayZone: ViewerTimeHelper.CurrentDisplayZone);
        _executionCountTrendHover = new ChartHoverHelper(ExecutionCountTrendChart, "/sec", displayZone: ViewerTimeHelper.CurrentDisplayZone);
    }

    private void DisposeQueryTrendHelpers()
    {
        _queryDurationTrendHover?.Dispose();
        _procDurationTrendHover?.Dispose();
        _queryStoreDurationTrendHover?.Dispose();
        _executionCountTrendHover?.Dispose();
    }

    /// <summary>Loads the Performance Trends sub-tab: three per-second trend reads run concurrently
    /// (NpgsqlDataSource pools a connection each), then each result renders into its chart. The query-stats
    /// read carries two charts: its statement returns the duration rate and the execution rate of the same
    /// <c>query_stats</c> rows, so the Query Duration and Executions charts draw from that one read (#8549).</summary>
    private async Task LoadPerformanceTrendsAsync(DateTime startUtc, DateTime endUtc, DateTime? tierNowUtc, ViewerLoadTimer? timer = null)
    {
        timer?.Surface = "Queries > Performance Trends";
        using var readFanOut = ViewerReadFanOut.Of(3);

        var queryTrendsTask = _dataService.GetQueryDurationAndExecutionCountTrendsAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter, nowUtc: tierNowUtc);
        var procDurationTask = _dataService.GetProcedureDurationTrendAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter, nowUtc: tierNowUtc);
        var queryStoreDurationTask = _dataService.GetQueryStoreDurationTrendAsync(_server.ServerId, startUtc, endUtc, databaseNames: SelectedDatabaseFilter);

        /* #8549: each trend read is booked by name (Track hands the task back unchanged), so the slow one is the one the SlowLoad line names. */
        _ = timer?.Track("query duration and execution count trend read", queryTrendsTask);
        _ = timer?.Track("procedure duration trend read", procDurationTask);
        _ = timer?.Track("Query Store duration trend read", queryStoreDurationTask);

        await LoadParts.SettleAsync(Task.WhenAll(queryTrendsTask, procDurationTask, queryStoreDurationTask));

        /* The three are joined; the marker read below runs alone and must not be priced against a contention
           count that is over — release the declared width here rather than at the closing brace, as the
           Memory and PostgreSQL tabs do (ViewerCommandTimeoutTests.NoFanOutScope_OutlivesItsJoin pins it). */
        readFanOut.Release();

        var parts = new LoadParts(this, timer, "Queries > Performance Trends");
        var queryTrends = parts.Answered(queryTrendsTask, "query duration and execution count trend read", QueryDurationTrendChart, ExecutionCountTrendChart)
            ? queryTrendsTask.Result : ((QueryTrendSeries Duration, QueryTrendSeries Executions)?)null;
        var procedures = parts.Answered(procDurationTask, "procedure duration trend read", ProcDurationTrendChart) ? procDurationTask.Result : null;
        var queryStore = parts.Answered(queryStoreDurationTask, "Query Store duration trend read", QueryStoreDurationTrendChart) ? queryStoreDurationTask.Result : null;

        /* #3653 A5: one read for the four charts, after the fan-out (the fan-out is sized at three), and
           never fatal to the tab — a store that cannot answer this read still draws its series, unmarked,
           rather than drawing nothing. */
        IReadOnlyList<BaselineDiscontinuity> discontinuities;
        try
        {
            discontinuities = await Timed(timer, "baseline discontinuity read", _dataService.GetBaselineDiscontinuitiesAsync(_server.ServerId, startUtc, endUtc));
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("ServerTab", $"[{_server.DisplayName}] baseline-discontinuity read failed; trend charts drawn without markers: {ex.Message}");
            discontinuities = Array.Empty<BaselineDiscontinuity>();
        }

        /* #13021: judged before the draw, so a refresh never flashes the plain empty sentence over a range nobody watched. */
        string? queriesUnwatched = null, proceduresUnwatched = null, queryStoreUnwatched = null;
        var (askQueries, askProcedures, askQueryStore) = (queryTrends is { } answered && (answered.Duration.Points.Count == 0 || answered.Executions.Points.Count == 0), procedures is { Points.Count: 0 }, queryStore is { Points.Count: 0 });
        var asked = (askQueries ? 1 : 0) + (askProcedures ? 1 : 0) + (askQueryStore ? 1 : 0);
        if (asked > 0)
        {
            /* #13050: the needed reads run side by side, at their own width. */
            using var unwatchedFanOut = ViewerReadFanOut.Of(asked);
            var nothingAsked = Task.FromResult<string?>(null);
            var queriesTask = askQueries ? Timed(timer, "query trends watched range read", TrendUnwatchedAsync("query_stats", startUtc, endUtc, queryTrends!.Value.Duration.Tier == PerformanceMonitor.Darling.Storage.RetentionTier.Raw)) : nothingAsked;
            var proceduresTask = askProcedures ? Timed(timer, "procedure trend watched range read", TrendUnwatchedAsync("procedure_stats", startUtc, endUtc, procedures!.Tier == PerformanceMonitor.Darling.Storage.RetentionTier.Raw)) : nothingAsked;
            var queryStoreTask = askQueryStore ? Timed(timer, "Query Store trend watched range read", TrendUnwatchedAsync("query_store", startUtc, endUtc, !queryStore!.Route.UseRollup)) : nothingAsked;
            await Task.WhenAll(queriesTask, proceduresTask, queryStoreTask);
            unwatchedFanOut.Release();
            (queriesUnwatched, proceduresUnwatched, queryStoreUnwatched) = (queriesTask.Result, proceduresTask.Result, queryStoreTask.Result);
        }

        if (queryTrends is var (duration, executions))
        {
            ClientStep(timer, "query duration chart draw", () =>
            {
                UpdateQueryDurationTrendChart(duration, startUtc, endUtc, discontinuities);
                PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(QueryDurationTrendChart, duration.Points.Count > 0 ? null : queriesUnwatched);
            });
            ClientStep(timer, "execution count chart draw", () =>
            {
                UpdateExecutionCountTrendChart(executions, startUtc, endUtc, discontinuities);
                PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(ExecutionCountTrendChart, executions.Points.Count > 0 ? null : queriesUnwatched);
            });
        }

        if (procedures is not null)
        {
            ClientStep(timer, "procedure duration chart draw", () =>
            {
                UpdateProcDurationTrendChart(procedures, startUtc, endUtc, discontinuities);
                PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(ProcDurationTrendChart, proceduresUnwatched);
            });
        }

        if (queryStore is not null)
        {
            ClientStep(timer, "Query Store duration chart draw", () =>
            {
                UpdateQueryStoreDurationTrendChart(queryStore, startUtc, endUtc, discontinuities);
                PerformanceMonitor.Ui.ChartPanel.ShowUnwatched(QueryStoreDurationTrendChart, queryStoreUnwatched);
            });
        }

        parts.Finish();
    }

    /// <summary>Why an empty trend chart is not an all-clear, or null (#13021): the engine gap or named skip first, then the watched range.</summary>
    private async Task<string?> TrendUnwatchedAsync(string collectorName, DateTime startUtc, DateTime endUtc, bool readRaw)
    {
        var (text, visibility) = await EngineGapStateAsync(collectorName, 0, (startUtc, endUtc));
        return visibility == System.Windows.Visibility.Visible
            ? text
            : await _dataService.EmptyRangeClaimAsync(_server.ServerId, collectorName, startUtc, endUtc, readRaw, ViewerReadScope.Current);
    }

    /// <summary>
    /// Draws the window's baseline discontinuities on one trend chart (#3653 A5): a dashed vertical line per marker at its UTC
    /// instant, legend-named with the shared sentence, which adds the UTC offset when the wall time happens twice in the display
    /// zone (the repeated autumn hour, #4766). Called after the series is added and before the axis limits and legend are set, as
    /// <see cref="ChartStyle.AddDiscontinuityMarker"/> asks.
    /// </summary>
    private static void MarkDiscontinuities(ScottPlot.WPF.WpfPlot chart, IReadOnlyList<BaselineDiscontinuity> discontinuities)
    {
        var zone = ViewerTimeHelper.CurrentDisplayZone();
        foreach (var discontinuity in discontinuities)
        {
            /* The marker sits at the UTC instant like every other X on the chart; the sentence names it in the display zone,
               with that instant's UTC offset when the wall time repeats. */
            var shown = ViewerTimeHelper.ForDisplay(discontinuity.At);
            ChartStyle.AddDiscontinuityMarker(chart, discontinuity.At.ToOADate(),
                BaselineDiscontinuities.Sentence(shown, discontinuity.Reason, DisplayZone.AmbiguousOffsetSuffix(discontinuity.At, zone)));
        }
    }

    /// <summary>
    /// The chart title saying what a routed trend served (#3653), the chart form of the MCP <c>source</c> / <c>effective_start</c> /
    /// <c>window_truncated</c> triple. It always names the tier, because an hourly-rollup series is a different measurement (bucket
    /// denominator). It names the first served point only when truncated (#1661). A raw series whose
    /// buckets merged collections names its width (#4234).
    /// </summary>
    internal static string DescribeTrendCoverage(QueryTrendSeries series)
        => ComposeTrendCoverage(
            series.Tier == PerformanceMonitor.Darling.Storage.RetentionTier.Raw
                ? series.BucketMinutes > 0
                    ? $"{series.Source} (one point per {DescribeBucketWidth(series.BucketMinutes)})"
                    : $"{series.Source} (one point per collection)"
                : $"{series.Source} rollup (one point per hour){(series.NewestHoursFromRaw ? ", then the newest hours from raw collections" : string.Empty)}",
            series.Truncated ? series.EffectiveStartUtc : null,
            DescribeUnservedHead(series))
            + (series.NewestHoursCanBeMissing ? " " + NewestHoursMissingText : string.Empty);

    /// <summary>The web page's sentence for the same fact (util.js HOURLY_TRAIL_TEXT, #13401).</summary>
    private const string NewestHoursMissingText =
        "The newest two or three hours are not in this chart yet: an hour's totals are added one to two hours after it ends.";

    /// <summary>
    /// Why a raw or hourly trend chart's head was not served (#7416 item 21). A late first point alone proves nothing aged out, so
    /// the chart says the earlier part aged out of the tier, and for how long the tier keeps data, only when the series says the
    /// requested start is older than that.
    /// </summary>
    internal static string DescribeUnservedHead(QueryTrendSeries series)
        => series.StartOlderThanTier
            ? series.TierKeepsDays is int days
                ? $"the earlier part has aged out of this tier, which keeps {days} {(days == 1 ? "day" : "days")} of data"
                : "the earlier part has aged out of this tier"
            : "the store holds nothing earlier in this window at this tier";

    /// <summary>The bucket width named in a raw trend's coverage title (#4234): minutes below an hour, whole hours from it.</summary>
    private static string DescribeBucketWidth(int minutes)
        => minutes == 1 ? "minute" : minutes % 60 == 0 ? (minutes == 60 ? "hour" : $"{minutes / 60} hours") : $"{minutes} minutes";

    /// <summary>
    /// The Query Store duration chart's coverage title (#3653). It says what a point is on each route, because the grain changes
    /// mid-series (#2736): per hour before the raw start, per Query Store interval from it. "Data begins" appears on
    /// <see cref="QueryStoreTrendSeries.HeadUnserved"/>: the rollup has not MATERIALIZED the head, so the remedy is named (#3666). It also
    /// appears where raw or the interval table answered and starts inside the window (#13010). A drawn rollup hour adds
    /// <see cref="StraddlingIntervalNote"/>, and points read only in part add <see cref="QueryStorePartialPoints.Note"/> (#13950).
    /// </summary>
    internal static string DescribeQueryStoreTrendCoverage(QueryStoreTrendSeries series)
        => WithQueryStoreNotes(series, QueryStorePartialPoints.Note(series.PartialPoints, series.HasMarkedPoint), ComposeTrendCoverage(
            series.Route.UseRollup
                ? $"{series.Source} (one point per hour before {ViewerTimeHelper.FormatForDisplay(series.Route.RawStartUtc, "yyyy-MM-dd HH:mm")}, one per Query Store interval from it)"
                : $"{series.Source} (one point per Query Store interval)",
            series.HeadUnserved ? series.EffectiveStartUtc : series.RawStartUtc,
            series.HeadUnserved
                ? "the corrected Query Store rollup has not materialized the rest of this window (--backfill-rollups reaches it)"
                : "the store holds nothing earlier in this window that this chart can show exactly"));

    /// <summary>The coverage words, each note of the series after them as a sentence of its own.</summary>
    private static string WithQueryStoreNotes(QueryStoreTrendSeries series, string partialNote, string words)
    {
        foreach (var note in new[] { series.CountsStraddlingIntervalsTwice ? StraddlingIntervalNote : string.Empty, partialNote })
        {
            words = note.Length == 0 ? words : words.TrimEnd('.') + ". " + note;
        }

        return words;
    }

    /// <summary>#13062: what a drawn rollup hour can get wrong, on the Query Store chart's title and in its tooltip.</summary>
    internal const string StraddlingIntervalNote =
        "A Query Store interval that was collected in more than one hour counts in each of them, so the hourly points can be too high.";

    /// <summary>
    /// The one composition every trend title goes through (#3653): <c>Source: {what served}</c>, and only when the head was not
    /// served, <c>. Data begins {head} because {why}.</c>. One method so the two series types cannot drift in the shape of the
    /// sentence. It is terse in the common case, because a long banner on every chart teaches the eye to skip the one that matters.
    /// </summary>
    private static string ComposeTrendCoverage(string served, DateTime? dataBeginsUtc, string whyUnserved)
    {
        if (dataBeginsUtc is not DateTime head)
        {
            return $"Source: {served}";
        }

        var from = ViewerTimeHelper.FormatForDisplay(head, "yyyy-MM-dd HH:mm");
        return $"Source: {served}. Data begins {from} because {whyUnserved}.";
    }

    /// <summary>Puts <see cref="DescribeTrendCoverage"/> on a chart as its title, coloured like its tick
    /// labels (the heatmap's title idiom) so it reads as chart chrome rather than as a series.</summary>
    private void ShowTrendCoverage(ScottPlot.WPF.WpfPlot chart, QueryTrendSeries series)
        => ShowTrendCoverageTitle(chart, ShortTrendCoverage(series, RangePicker.DataStartUtc), DescribeTrendCoverage(series));

    /// <summary>The Query Store chart's arm of <see cref="ShowTrendCoverage(ScottPlot.WPF.WpfPlot, QueryTrendSeries)"/> (#3653).</summary>
    private void ShowTrendCoverage(ScottPlot.WPF.WpfPlot chart, QueryStoreTrendSeries series)
        => ShowTrendCoverageTitle(chart, ShortTrendCoverage(series, RangePicker.DataStartUtc), DescribeQueryStoreTrendCoverage(series));

    /// <summary>
    /// The chart title's short form (#12805): what a point is, and "Data begins" only when the picker's "Data starts" note does
    /// not already show that instant. <see cref="DescribeTrendCoverage"/> is the tooltip.
    /// </summary>
    internal static string ShortTrendCoverage(QueryTrendSeries series, DateTime? serverDataStartUtc)
        => ComposeShortTrendCoverage(
            series.Tier != PerformanceMonitor.Darling.Storage.RetentionTier.Raw
                ? series.NewestHoursCanBeMissing ? "Hourly averages, the newest hours can be missing" : "Hourly averages"
                : series.BucketMinutes > 0 ? $"One point per {DescribeBucketWidth(series.BucketMinutes)}"
                : "One point per collection",
            series.Truncated && (series.StartOlderThanTier || !NoteShows(serverDataStartUtc, series.EffectiveStartUtc))
                ? series.EffectiveStartUtc : null);

    internal static string ShortTrendCoverage(QueryStoreTrendSeries series, DateTime? serverDataStartUtc)
        => WithQueryStoreNotes(series, QueryStorePartialPoints.ShortNote(series.PartialPoints, series.HasMarkedPoint), ComposeShortTrendCoverage(
            series.Route.UseRollup ? "Hourly averages, then one point per Query Store interval" : "One point per Query Store interval",
            series.HeadUnserved && !NoteShows(serverDataStartUtc, series.EffectiveStartUtc) ? series.EffectiveStartUtc : null));

    /// <summary>The note names the server's data start, so it shows a series head within an hour of it.</summary>
    private static bool NoteShows(DateTime? serverDataStartUtc, DateTime? head)
        => serverDataStartUtc is DateTime start && head is DateTime first && (first - start).Duration() <= TimeSpan.FromHours(1);

    private static string ComposeShortTrendCoverage(string words, DateTime? dataBeginsUtc)
        => dataBeginsUtc is DateTime head
            ? $"{words}. Data begins {ViewerTimeHelper.FormatForDisplay(head, "yyyy-MM-dd HH:mm")}."
            : words;

    /// <summary>The short title on the chart and the whole text in its tooltip.</summary>
    internal static void ShowTrendCoverageTitle(ScottPlot.WPF.WpfPlot chart, string shortText, string fullText)
    {
        ShowTrendCoverageTitle(chart, shortText);
        chart.ToolTip = new System.Windows.Controls.TextBlock { Text = fullText, TextWrapping = System.Windows.TextWrapping.Wrap, MaxWidth = 480 };
        System.Windows.Controls.ToolTipService.SetInitialShowDelay(chart, 1500);
        System.Windows.Automation.AutomationProperties.SetHelpText(chart, fullText);
    }

    /// <summary>An emptied trend chart, without the coverage tooltip its last series left on it.</summary>
    private void RefreshEmptyTrendChart(ScottPlot.WPF.WpfPlot chart, string legendText, string yAxisLabel)
    {
        chart.ClearValue(System.Windows.FrameworkElement.ToolTipProperty);
        chart.ClearValue(System.Windows.Automation.AutomationProperties.HelpTextProperty);
        RefreshEmptyChart(chart, legendText, yAxisLabel);
    }

    /// <summary>The width a chart is taken to have before it is laid out (half of 1366 less the tab's margins, the four trend charts sit two across), so a caption set on a tab that was never shown still wraps.</summary>
    private const double UnlaidChartWidth = 650;

    internal static void ShowTrendCoverageTitle(ScottPlot.WPF.WpfPlot chart, string coverage)
    {
        /* #6832: the title is one centred line, cut at both ends at 1366x768. Break it to the chart's width; every refresh re-wraps it. */
        const float fontSize = 11;
        chart.Plot.Title(PerformanceMonitor.Ui.ChartCaption.Wrap(coverage, chart.ActualWidth > 0 ? chart.ActualWidth : UnlaidChartWidth, fontSize));
        chart.Plot.Axes.Title.Label.ForeColor = chart.Plot.Axes.Bottom.TickLabelStyle.ForeColor;
        chart.Plot.Axes.Title.Label.FontSize = fontSize;
        chart.Plot.Axes.Title.Label.Bold = false;
    }

    private void UpdateQueryDurationTrendChart(QueryTrendSeries series, DateTime startUtc, DateTime endUtc, IReadOnlyList<BaselineDiscontinuity> discontinuities)
    {
        var data = series.Points;
        ClearChart(QueryDurationTrendChart);
        ApplyTheme(QueryDurationTrendChart);

        if (data.Count == 0) { RefreshEmptyTrendChart(QueryDurationTrendChart, "Query Duration", "ms/sec"); return; }
        ShowTrendCoverage(QueryDurationTrendChart, series);

        var rangeStart = startUtc.ToOADate();
        var rangeEnd = endUtc.ToOADate();
        var times = data.Select(d => d.CollectionTime.ToOADate()).ToArray();
        var values = data.Select(d => d.Value).ToArray();

        _queryDurationTrendHover?.Clear();
        var plot = QueryDurationTrendChart.Plot.Add.TimeSeries(times, values);
        plot.LegendText = "Query Duration";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("QueryDuration"));
        ChartStyle.StyleScatter(plot);
        _queryDurationTrendHover?.Add(plot, "Query Duration");
        MarkDiscontinuities(QueryDurationTrendChart, discontinuities);

        QueryDurationTrendChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        QueryDurationTrendChart.Plot.Axes.SetLimitsX(ChartXStart(QueryDurationTrendChart.Plot, rangeStart, rangeEnd), rangeEnd);
        ReapplyAxisColors(QueryDurationTrendChart);
        QueryDurationTrendChart.Plot.YLabel("ms/sec");
        SetChartYLimitsWithLegendPadding(QueryDurationTrendChart, 0, values.Max());
        ShowChartLegend(QueryDurationTrendChart);
        QueryDurationTrendChart.Refresh();
    }

    private void UpdateProcDurationTrendChart(QueryTrendSeries series, DateTime startUtc, DateTime endUtc, IReadOnlyList<BaselineDiscontinuity> discontinuities)
    {
        var data = series.Points;
        ClearChart(ProcDurationTrendChart);
        ApplyTheme(ProcDurationTrendChart);

        if (data.Count == 0) { RefreshEmptyTrendChart(ProcDurationTrendChart, "Procedure Duration", "ms/sec"); return; }
        ShowTrendCoverage(ProcDurationTrendChart, series);

        var rangeStart = startUtc.ToOADate();
        var rangeEnd = endUtc.ToOADate();
        var times = data.Select(d => d.CollectionTime.ToOADate()).ToArray();
        var values = data.Select(d => d.Value).ToArray();

        _procDurationTrendHover?.Clear();
        var plot = ProcDurationTrendChart.Plot.Add.TimeSeries(times, values);
        plot.LegendText = "Procedure Duration";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("ProcedureDuration"));
        ChartStyle.StyleScatter(plot);
        _procDurationTrendHover?.Add(plot, "Procedure Duration");
        MarkDiscontinuities(ProcDurationTrendChart, discontinuities);

        ProcDurationTrendChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        ProcDurationTrendChart.Plot.Axes.SetLimitsX(ChartXStart(ProcDurationTrendChart.Plot, rangeStart, rangeEnd), rangeEnd);
        ReapplyAxisColors(ProcDurationTrendChart);
        ProcDurationTrendChart.Plot.YLabel("ms/sec");
        SetChartYLimitsWithLegendPadding(ProcDurationTrendChart, 0, values.Max());
        ShowChartLegend(ProcDurationTrendChart);
        ProcDurationTrendChart.Refresh();
    }

    private void UpdateQueryStoreDurationTrendChart(QueryStoreTrendSeries series, DateTime startUtc, DateTime endUtc, IReadOnlyList<BaselineDiscontinuity> discontinuities)
    {
        var data = series.Points;
        ClearChart(QueryStoreDurationTrendChart);
        ApplyTheme(QueryStoreDurationTrendChart);

        if (data.Count == 0)
        {
            if (series.PartialPoints > 0)
            {
                /* #13950: rows were read, but too little of each interval for a rate. No coverage words: with nothing drawn, where the data begins is not known. */
                _chartHelper.RefreshSentenceChart(QueryStoreDurationTrendChart, QueryStorePartialPoints.NoRateText, "ms/sec");
                ShowTrendCoverageTitle(QueryStoreDurationTrendChart, QueryStorePartialPoints.ShortNote(series.PartialPoints), QueryStorePartialPoints.Note(series.PartialPoints));
                QueryStoreDurationTrendChart.Refresh();
                return;
            }

            RefreshEmptyTrendChart(QueryStoreDurationTrendChart, "Query Store Duration", "ms/sec");
            return;
        }

        ShowTrendCoverage(QueryStoreDurationTrendChart, series);

        var rangeStart = startUtc.ToOADate();
        var rangeEnd = endUtc.ToOADate();
        var times = data.Select(d => d.CollectionTime.ToOADate()).ToArray();
        var values = data.Select(d => d.Value).ToArray();

        _queryStoreDurationTrendHover?.Clear();
        var marked = Enumerable.Range(0, data.Count).Where(i => data[i].Partial).ToList();
        /* #7508: a rollup+raw series is one point per hour before the raw start and one per interval from it, so the gap rule judges each side by its own spacing. */
        var seamX = series.Route.UseRollup ? series.Route.RawStartUtc.ToOADate() : (double?)null;
        var plot = QueryStoreDurationTrendChart.Plot.Add.TimeSeries(times, values, seamX);
        plot.LegendText = "Query Store Duration";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("QueryStoreDuration"));
        ChartStyle.StyleScatter(plot);
        _queryStoreDurationTrendHover?.Add(plot, "Query Store Duration", PartialPointMarks.Details(times, marked));
        PartialPointMarks.Add(QueryStoreDurationTrendChart.Plot, times, values, marked, ChartPalette.SeriesColor("QueryStoreDuration"));
        MarkDiscontinuities(QueryStoreDurationTrendChart, discontinuities);

        QueryStoreDurationTrendChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        QueryStoreDurationTrendChart.Plot.Axes.SetLimitsX(PerformanceMonitor.Ui.ChartAxisStart.CoverFirstInterval(QueryStoreDurationTrendChart.Plot, ChartXStart(QueryStoreDurationTrendChart.Plot, rangeStart, rangeEnd), rangeStart, rangeEnd), rangeEnd);
        ReapplyAxisColors(QueryStoreDurationTrendChart);
        QueryStoreDurationTrendChart.Plot.YLabel("ms/sec");
        SetChartYLimitsWithLegendPadding(QueryStoreDurationTrendChart, 0, values.Max());
        ShowChartLegend(QueryStoreDurationTrendChart);
        QueryStoreDurationTrendChart.Refresh();
    }

    private void UpdateExecutionCountTrendChart(QueryTrendSeries series, DateTime startUtc, DateTime endUtc, IReadOnlyList<BaselineDiscontinuity> discontinuities)
    {
        var data = series.Points;
        ClearChart(ExecutionCountTrendChart);
        ApplyTheme(ExecutionCountTrendChart);

        if (data.Count == 0) { RefreshEmptyTrendChart(ExecutionCountTrendChart, "Executions", "exec/sec"); return; }
        ShowTrendCoverage(ExecutionCountTrendChart, series);

        var rangeStart = startUtc.ToOADate();
        var rangeEnd = endUtc.ToOADate();
        var times = data.Select(d => d.CollectionTime.ToOADate()).ToArray();
        var values = data.Select(d => d.Value).ToArray();

        _executionCountTrendHover?.Clear();
        var plot = ExecutionCountTrendChart.Plot.Add.TimeSeries(times, values);
        plot.LegendText = "Executions";
        plot.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Executions"));
        ChartStyle.StyleScatter(plot);
        _executionCountTrendHover?.Add(plot, "Executions");
        MarkDiscontinuities(ExecutionCountTrendChart, discontinuities);

        ExecutionCountTrendChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        ExecutionCountTrendChart.Plot.Axes.SetLimitsX(ChartXStart(ExecutionCountTrendChart.Plot, rangeStart, rangeEnd), rangeEnd);
        ReapplyAxisColors(ExecutionCountTrendChart);
        ExecutionCountTrendChart.Plot.YLabel("exec/sec");
        SetChartYLimitsWithLegendPadding(ExecutionCountTrendChart, 0, values.Max());
        ShowChartLegend(ExecutionCountTrendChart);
        ExecutionCountTrendChart.Refresh();
    }
}
