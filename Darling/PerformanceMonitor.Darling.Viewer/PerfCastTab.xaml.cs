/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>One row of the PerfCast limits table (#10529), built from one <see cref="PerfCastSummary"/>.</summary>
public sealed record PerfCastLimitRow(string Subject, string TodayUse, string Limit, string Basis, string State, string Headroom, bool IsCurrentProblem);

/// <summary>
/// PerfCast (#10529): one server's CPU headroom projection, read only, over <see cref="ViewerDataService.ReadPerfCastCpuAsync"/>, the
/// reader and engine <c>get_headroom_projection</c> calls. The chart draws the projected hourly 95th percentile, its inner 80% and outer
/// 95% bands when the band is measured, the limit line and a level step's window, with the X axis held to <see cref="StepAxisSpan"/> when
/// there is a step, and draws the last result again on a theme change. The assumptions are the engine's own sentences, then the
/// read's (<see cref="ViewerPerfCastRead.ReadAssumptions"/>), the list <c>get_headroom_projection</c> gives. The limits table has the
/// CPU row and then one row per SQL Server and edition limit (<see cref="SqlLimitRows"/>), in the MCP section's order and uncapped (the
/// table scrolls). Each picker change cancels the read in flight and starts a new one, and
/// the store read carries the Viewer's interactive command timeout. Load failures surface on the host status bar via
/// <see cref="StatusChanged"/>.
/// </summary>
public partial class PerfCastTab : UserControl
{
    /// <summary>The lookbacks offered, in days: the engine reads at most <see cref="CpuHeadroomEngine.MaxLookbackDays"/>.</summary>
    internal static readonly int[] LookbackDays = { 7, 14, 21, CpuHeadroomEngine.MaxLookbackDays };

    /// <summary>The lookaheads offered, in days: the engine projects at most <see cref="CpuHeadroomEngine.MaxLookaheadDays"/>.</summary>
    internal static readonly int[] LookaheadDays = { 7, 14, 21, CpuHeadroomEngine.MaxLookaheadDays };

    /// <summary>The queries multipliers offered. The engine applies at most what the server offers and says so in an assumption.</summary>
    internal static readonly double[] Multipliers = { 1.0, 1.25, 1.5, 2.0, 3.0 };

    private ViewerDataService? _dataService;
    private Func<ViewerPerfCastQuery, CancellationToken, Task<ViewerPerfCastRead>>? _read;
    private readonly ScopedLoadGenerations _loads = new();
    private CancellationTokenSource? _inFlight;
    private bool _binding;
    private LevelShiftChoice _levelShift = LevelShiftChoice.Unresolved;

    /// <summary>The projection and note the chart last drew, so a theme change redraws them with no new read.</summary>
    private CpuProjection? _chartProjection;
    private string? _chartMessage;

    /// <summary>The theme the chart was last drawn under.</summary>
    private string _drawnTheme = ThemeManager.CurrentTheme;

    /// <summary>Raised with a short status message on load outcomes so the shell can show it.</summary>
    public event Action<string>? StatusChanged;

    public PerfCastTab()
    {
        InitializeComponent();

        /* The chart takes the theme when it is drawn, so a theme change redraws it from the last result. The static event is held
           only while the tab is loaded, the way AvailabilityGroupsTab holds it, and a tab loaded again after a theme change while it
           was away redraws then. */
        Loaded += (_, _) =>
        {
            ThemeManager.ThemeChanged -= OnThemeChanged;
            ThemeManager.ThemeChanged += OnThemeChanged;
            if (_drawnTheme != ThemeManager.CurrentTheme)
            {
                RedrawChart();
            }
        };
        Unloaded += (_, _) => ThemeManager.ThemeChanged -= OnThemeChanged;

        _binding = true;
        try
        {
            LookbackComboBox.ItemsSource = LookbackDays.Select(d => new PickerChoice<int>(d, $"{d} days")).ToList();
            LookbackComboBox.SelectedIndex = LookbackDays.Length - 1;
            LookaheadComboBox.ItemsSource = LookaheadDays.Select(d => new PickerChoice<int>(d, $"{d} days")).ToList();
            LookaheadComboBox.SelectedIndex = LookaheadDays.Length - 1;
            MultiplierComboBox.ItemsSource = Multipliers.Select(m => new PickerChoice<double>(m, string.Create(CultureInfo.InvariantCulture, $"{m:0.##}x"))).ToList();
            MultiplierComboBox.SelectedIndex = 0;
        }
        finally
        {
            _binding = false;
        }

        Show(null);
    }

    /// <summary>Wires the data service.</summary>
    public void Initialize(ViewerDataService dataService)
    {
        _dataService = dataService;
        _read = dataService.ReadPerfCastCpuAsync;
    }

    /// <summary>Wires a read in place of the store, with the servers to pick from (the tests' seam).</summary>
    internal void InitializeWith(IReadOnlyList<DarlingServer> servers, Func<ViewerPerfCastQuery, CancellationToken, Task<ViewerPerfCastRead>> read)
    {
        _read = read;
        _binding = true;
        try
        {
            ServerComboBox.ItemsSource = servers;
            ServerComboBox.SelectedItem = servers.Count > 0 ? servers[0] : null;
        }
        finally
        {
            _binding = false;
        }
    }

    /// <summary>Reloads the server list and the picked server's projection (the shell calls this when the tab becomes visible).</summary>
    public async Task RefreshAsync()
    {
        if (_dataService == null)
        {
            await LoadProjectionAsync();
            return;
        }

        var gen = _loads.Claim(nameof(RefreshAsync));
        var timer = new ViewerLoadTimer();
        try
        {
            var servers = await ViewerServerTab.Timed(timer, "server list read", _dataService.GetPickerServersAsync());
            if (_loads.Superseded(nameof(RefreshAsync), gen)) return;

            var pickedId = (ServerComboBox.SelectedItem as DarlingServer)?.ServerId;
            _binding = true;
            try
            {
                ServerComboBox.ItemsSource = servers;
                ServerComboBox.SelectedItem = servers.FirstOrDefault(s => s.ServerId == pickedId) ?? servers.FirstOrDefault();
            }
            finally
            {
                _binding = false;
            }

            await LoadProjectionAsync();
        }
        catch (Exception ex)
        {
            if (_loads.Superseded(nameof(RefreshAsync), gen)) return;

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("PerfCast", timer, ex));
        }
    }

    /// <summary>The query the pickers make now, or null with no server picked.</summary>
    internal ViewerPerfCastQuery? CurrentQuery() =>
        ServerComboBox.SelectedItem is DarlingServer server
            ? new ViewerPerfCastQuery(
                server,
                DateTime.UtcNow,
                (LookbackComboBox.SelectedItem as PickerChoice<int>)?.Value ?? CpuHeadroomEngine.MaxLookbackDays,
                (LookaheadComboBox.SelectedItem as PickerChoice<int>)?.Value ?? CpuHeadroomEngine.MaxLookaheadDays,
                (MultiplierComboBox.SelectedItem as PickerChoice<double>)?.Value ?? 1.0,
                _levelShift)
            : null;

    /// <summary>Reads and shows the projection for the pickers' query. A newer load, including one with no server to read, cancels
    /// this one's read and supersedes its answer.</summary>
    internal async Task LoadProjectionAsync()
    {
        _inFlight?.Cancel();
        _inFlight?.Dispose();
        _inFlight = null;
        var gen = _loads.Claim(nameof(LoadProjectionAsync));
        var query = CurrentQuery();
        if (_read == null || query == null)
        {
            Show(null);
            return;
        }

        var cts = new CancellationTokenSource();
        _inFlight = cts;
        var timer = new ViewerLoadTimer();
        try
        {
            var read = await ViewerServerTab.Timed(timer, "perfcast projection read", _read(query, cts.Token));
            if (_loads.Superseded(nameof(LoadProjectionAsync), gen)) return;

            Show(read);
            LastRefreshedIndicator.Text = "Last refreshed " + ViewerTimeHelper.RefreshedStamp();
            StatusChanged?.Invoke($"perfcast: refreshed {ViewerTimeHelper.RefreshedStamp()}");
        }
        catch (OperationCanceledException) when (cts.IsCancellationRequested)
        {
            /* A picker changed while this read ran: the newer load shows its own answer. */
        }
        catch (Exception ex)
        {
            if (_loads.Superseded(nameof(LoadProjectionAsync), gen)) return;

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("PerfCast", timer, ex));
        }
    }

    /// <summary>Shows a read: the state line, the low-confidence line, the chart or the sentence in its place, the assumptions and the
    /// limits table. Only a projection with hours, and a state that is not NoData, Quiet or Untested, draws a chart. With no chart the
    /// read's own sentence stands in its place: the state line carries the headroom or quiet sentence, and the note under it carries the
    /// read's reason when that is a different sentence (a NoData projection's reason, or the message of a read with no projection).</summary>
    internal void Show(ViewerPerfCastRead? read)
    {
        var projection = read?.Projection;
        if (read is null || projection is null)
        {
            StateLine.Text = "";
            LowConfidenceLine.Visibility = Visibility.Collapsed;
            LevelStepPanel.Visibility = Visibility.Collapsed;
            AssumptionsList.ItemsSource = Array.Empty<PerfCastAssumption>();
            LimitsDataGrid.ItemsSource = Array.Empty<PerfCastLimitRow>();
            ShowChart(null, read?.Message ?? "Pick a server to see its projection.");
            return;
        }

        var summary = projection.Summary;
        var headroom = summary.Headroom;
        string shown = ShownSentence(summary);
        StateLine.Text = StateText(projection);
        LowConfidenceLine.Text = "Low confidence: the read marks this projection low confidence. The assumptions say why.";
        LowConfidenceLine.Visibility = summary.LowConfidence ? Visibility.Visible : Visibility.Collapsed;
        AssumptionsList.ItemsSource = summary.Assumptions.Concat(read.ReadAssumptions ?? Array.Empty<PerfCastAssumption>()).ToList();
        LimitsDataGrid.ItemsSource = LimitRows(new[] { summary }).Concat(SqlLimitRows(read.Limits)).ToList();
        ShowLevelStep(projection.LevelStep);

        string? noChart = headroom.State switch
        {
            PerfCastHeadroomState.NoData or PerfCastHeadroomState.Untested or PerfCastHeadroomState.Quiet => projection.NoProjectionReason ?? shown,
            _ when projection.Hours.Count == 0 => projection.NoProjectionReason ?? shown,
            _ => null,
        };
        ShowChart(noChart is null ? projection : null, noChart is null || noChart == shown ? null : noChart);
    }

    /// <summary>The sentence the state line shows: the quiet sentence on a quiet answer that has one, else the headroom sentence.</summary>
    private static string ShownSentence(PerfCastSummary summary) =>
        summary.Headroom.State == PerfCastHeadroomState.Quiet && summary.QuietSentence is not null
            ? summary.QuietSentence
            : summary.Headroom.Sentence;

    /// <summary>The line over the chart, labeled as a projection, with a limit reached today called a current problem.</summary>
    internal static string StateText(CpuProjection projection)
    {
        var summary = projection.Summary;
        string sentence = ShownSentence(summary);
        return summary.Headroom.State == PerfCastHeadroomState.ReachedAtToday
            ? "Projection: the limit is reached at today's workload, a current problem. " + sentence
            : "Projection: " + sentence;
    }

    /// <summary>One limits row per summary, in the order given, so another resource's summary adds a row with no change here.</summary>
    internal static IReadOnlyList<PerfCastLimitRow> LimitRows(IEnumerable<PerfCastSummary> summaries) =>
        summaries.Select(s => new PerfCastLimitRow(
            string.IsNullOrEmpty(s.Subject.Name) ? s.Limit.Resource : $"{s.Limit.Resource}: {s.Subject.Name}",
            s.TodayUse is double use ? Amount(use, s.Limit.Unit) : "not measured",
            Amount(s.Limit.Value, s.Limit.Unit),
            s.Limit.Basis,
            StateWords(s.Headroom.State),
            s.Headroom.Sentence,
            s.Headroom.State == PerfCastHeadroomState.ReachedAtToday)).ToList();

    /// <summary>The subject of the one row a limits read with no findings shows (not collected, unavailable, failed, or ok with none).</summary>
    internal const string SqlLimitsSubject = "SQL Server and edition limits";

    /// <summary>The state and sentence of the one row an ok limits read with no findings shows: the facts held no limit to check.</summary>
    internal const string NoFindingsState = "no findings";

    internal const string NoFindingsSentence = "No SQL Server or edition limit was found near: the store's facts for this server gave no limit to check against.";

    /// <summary>
    /// The SQL Server and edition limits rows (#10529): one per summary through <see cref="LimitRows"/>, in
    /// <see cref="SqlLimitsJudge.Ordered"/>'s order (by kind, crossed first, then nearest the limit, the order
    /// <c>get_headroom_projection</c> lists in) and uncapped, with "untested" after the state words of a finding the read labels untested.
    /// A finding whose use is not known shows "not measured" and "no data", never 0 or a verdict. A read with no findings to give (not
    /// collected, unavailable or failed) is one row whose state is the read's word and whose headroom column is the read's own sentence,
    /// and an ok read with no findings is one row saying no limit was found near. None with no read.
    /// </summary>
    internal static IReadOnlyList<PerfCastLimitRow> SqlLimitRows(ViewerPerfCastLimits? limits)
    {
        if (limits is null)
        {
            return Array.Empty<PerfCastLimitRow>();
        }

        if (limits.Status != DarlingSqlLimitsReader.StatusOk)
        {
            return new[] { new PerfCastLimitRow(SqlLimitsSubject, "", "", "", limits.Status.Replace('_', ' '), limits.Message ?? "", false) };
        }

        if (limits.Summaries.Count == 0)
        {
            return new[] { new PerfCastLimitRow(SqlLimitsSubject, "", "", "", NoFindingsState, NoFindingsSentence, false) };
        }

        var ordered = SqlLimitsJudge.Ordered(limits.Summaries).SelectMany(g => g.Ordered).ToList();
        var rows = LimitRows(ordered.Select(s => s.Summary));
        return rows.Select((row, i) => ordered[i].Untested ? row with { State = row.State + ", untested" } : row).ToList();
    }

    /// <summary>A value in its limit's unit, to one decimal with the thousands separator the findings' sentences use: "52.5 percent of
    /// today's CPUs", "10,240 MB".</summary>
    private static string Amount(double value, string unit) => string.Create(CultureInfo.InvariantCulture, $"{value:#,0.#} {unit}");

    internal static string StateWords(PerfCastHeadroomState state) => state switch
    {
        PerfCastHeadroomState.NoData => "no data",
        PerfCastHeadroomState.ReachedAtToday => "reached today, a current problem",
        PerfCastHeadroomState.ReachedWithGrowth => "reached with growth",
        PerfCastHeadroomState.NotReached => "not reached",
        PerfCastHeadroomState.Quiet => "quiet",
        PerfCastHeadroomState.NoDate => "no date",
        PerfCastHeadroomState.Untested => "untested",
        _ => state.ToString(),
    };

    private void ShowLevelStep(CpuLevelStep? step)
    {
        if (step is null)
        {
            LevelStepPanel.Visibility = Visibility.Collapsed;
            return;
        }

        LevelStepPanel.Visibility = Visibility.Visible;
        LevelStepSentence.Text = step.Sentence;
        _binding = true;
        try
        {
            SinceStepChoice.IsChecked = step.Treatment == LevelShiftChoice.SinceStep;
            ExcludeChoice.IsChecked = step.Treatment == LevelShiftChoice.Exclude;
            KeepBothChoice.IsChecked = step.Treatment == LevelShiftChoice.KeepBoth;
        }
        finally
        {
            _binding = false;
        }
    }

    private void OnThemeChanged(string _) => RedrawChart();

    /// <summary>Draws the last result again in the current theme, with no new read.</summary>
    internal void RedrawChart() => ShowChart(_chartProjection, _chartMessage);

    /// <summary>
    /// The X axis of a chart with a level step: the step is in the lookback, left of the projection, so the axis starts at the later of
    /// the step's start and now minus the lookahead's length, and ends at the lookahead's end, and a step far back cannot squeeze the
    /// projection. Now is the first projected hour and the lookahead's end is the end of the last projected hour, so the lookahead's
    /// length is the projected hours' span.
    /// </summary>
    internal static (DateTime Start, DateTime End) StepAxisSpan(CpuLevelStep step, IReadOnlyList<CpuProjectionHour> hours)
    {
        DateTime now = hours[0].HourUtc;
        DateTime end = hours[^1].HourUtc.AddHours(1);
        DateTime earliest = now - (end - now);
        return (step.StartUtc > earliest ? step.StartUtc : earliest, end);
    }

    private void ShowChart(CpuProjection? projection, string? message)
    {
        _chartProjection = projection;
        _chartMessage = message;
        _drawnTheme = ThemeManager.CurrentTheme;
        var plot = ProjectionChart.Plot;
        plot.Clear();
        if (projection is null)
        {
            ProjectionChart.Visibility = Visibility.Collapsed;
            NoChartMessage.Text = message ?? "";
            NoChartMessage.Visibility = string.IsNullOrEmpty(message) ? Visibility.Collapsed : Visibility.Visible;
            ProjectionChart.Refresh();
            return;
        }

        ProjectionChart.Visibility = Visibility.Visible;
        NoChartMessage.Visibility = Visibility.Collapsed;
        var hours = projection.Hours;
        double[] xs = hours.Select(h => h.HourUtc.ToOADate()).ToArray();
        string lineColor = ChartPalette.SeriesColor("MetricTrend");
        if (projection.BandMeasured)
        {
            var outer = plot.Add.FillY(xs, hours.Select(h => h.Lower95).ToArray(), hours.Select(h => h.Upper95).ToArray());
            outer.FillStyle.Color = ScottPlot.Color.FromHex(lineColor).WithAlpha(0.18);
            outer.LegendText = "95% band";
            var inner = plot.Add.FillY(xs, hours.Select(h => h.Lower80).ToArray(), hours.Select(h => h.Upper80).ToArray());
            inner.FillStyle.Color = ScottPlot.Color.FromHex(lineColor).WithAlpha(0.35);
            inner.LegendText = "80% band";
        }

        var line = plot.Add.Scatter(xs, hours.Select(h => h.ProjectedP95).ToArray());
        line.Color = ScottPlot.Color.FromHex(lineColor);
        line.MarkerSize = 0;
        line.LegendText = "Projected hourly 95th percentile";

        var limit = plot.Add.HorizontalLine(projection.Summary.Limit.Value);
        limit.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Threshold"));
        limit.LinePattern = ScottPlot.LinePattern.Dashed;
        limit.LegendText = "Limit: " + projection.Summary.Limit.Basis;

        (DateTime Start, DateTime End)? axis = null;
        if (projection.LevelStep is { } step && xs.Length > 0)
        {
            /* The engine's result carries no measured lookback hours, so the part left of now holds only the step. A step that starts
               before the axis start is drawn from the left edge, marked there, and its label gives its start date. */
            var span = StepAxisSpan(step, hours);
            axis = span;
            DateTime stepEnd = step.EndUtc ?? hours[0].HourUtc;
            DateTime from = step.StartUtc < span.Start ? span.Start : step.StartUtc;
            DateTime to = stepEnd < from ? from : stepEnd;
            string stepColor = ChartPalette.SeriesColor("Threshold");
            var stepSpan = plot.Add.HorizontalSpan(from.ToOADate(), to.ToOADate());
            stepSpan.FillStyle.Color = ScottPlot.Color.FromHex(stepColor).WithAlpha(0.15);
            if (step.StartUtc < span.Start)
            {
                string started = ViewerTimeHelper.FormatForDisplay(step.StartUtc, ViewerTimeHelper.CurrentDisplayZone(), "yyyy-MM-dd");
                stepSpan.LegendText = "Level step, started " + started;
                var edge = plot.Add.VerticalLine(span.Start.ToOADate());
                edge.Color = ScottPlot.Color.FromHex(stepColor);
                edge.LinePattern = ScottPlot.LinePattern.Dotted;
            }
            else
            {
                stepSpan.LegendText = "Level step";
            }
        }

        plot.Title("CPU projection, percent of today's CPUs");
        plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        plot.ShowLegend();
        ChartStyle.ApplyThemeToChart(ProjectionChart);

        /* Every draw scales to its own plottables, so a step axis from an earlier draw never stays on a draw without a step. */
        plot.Axes.AutoScale();
        if (axis is { } x)
        {
            plot.Axes.SetLimitsX(x.Start.ToOADate(), x.End.ToOADate());
        }

        ProjectionChart.Refresh();
    }

    private async void LevelStepChoice_Checked(object sender, RoutedEventArgs e)
    {
        if (_binding) return;

        _levelShift = sender == SinceStepChoice ? LevelShiftChoice.SinceStep
            : sender == ExcludeChoice ? LevelShiftChoice.Exclude
            : LevelShiftChoice.KeepBoth;
        await LoadProjectionAsync();
    }

    private async void Picker_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_binding) return;

        if (sender == ServerComboBox)
        {
            /* A level step belongs to one server's history, so another server starts unresolved. */
            _levelShift = LevelShiftChoice.Unresolved;
        }

        await LoadProjectionAsync();
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e) => await RefreshAsync();

    /// <summary>One picker item: the value and the words shown.</summary>
    internal sealed record PickerChoice<T>(T Value, string Text)
    {
        public override string ToString() => Text;
    }
}
