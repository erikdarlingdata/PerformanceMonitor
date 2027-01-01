/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 *
 * Darling Viewer W1d: a COPY of Lite's Overview control (Lite/Controls/CorrelatedTimelineLanesControl)
 * with only the data layer rewired to Postgres — the five correlated lanes (CPU, total wait ms/sec,
 * blocking + deadlocking, buffer pool MB, file-I/O latency) with baseline bands + anomaly markers, over
 * the shared PerformanceMonitor.Ui CorrelatedCrosshairManager and ChartStyle chrome. The render bodies
 * (UpdateCpuLane / UpdateBlockingLane / UpdateLane / ShowEmpty / SyncXAxes / theme helpers) are Lite's,
 * byte-for-byte. Rewires from Lite:
 *   - LocalDataService (DuckDB) -> ViewerDataService (Npgsql); reads take explicit naive-UTC windows
 *     (serverId, startUtc[, endUtc]) instead of Lite's (serverId, hoursBack, fromDate, toDate), and run
 *     genuinely async (no Task.Run wrap — Npgsql is async), matching the W1a/W1c viewer ports.
 *   - PerformanceMonitorLite.Analysis BaselineBucket + MetricNames -> the structurally-identical
 *     PerformanceMonitor.Darling.Analysis twins (PgBaselineProvider.cs).
 *   - AppLogger -> Debug.WriteLine.
 *   - Time axis: every lane plots collection_time (naive-UTC) as the UTC instant (#4766). The viewer's
 *     mode-aware Server/Local/UTC zone (ViewerTimeHelper.CurrentDisplayZone) only draws the tick labels and
 *     the crosshair label (Server mode uses the collected server time zone or
 *     server_properties.utc_offset_minutes, matching Lite's per-server ServerTimeHelper shift).
 *     The CPU lane plots the UTC time each sample was measured, which GetCpuUtilizationAsync works out in SQL
 *     (CpuSampleTimeSql), so it aligns with the collection_time lanes whatever the server's clock and zone.
 * Deliberately dropped for v1 (noted in the PR): Lite's comparison-range ghost-line overlay (the whole
 * comparisonRange block, AddGhostLine, ComparisonLabel). The "Show Active Queries at This Time"
 * drill-down event is wired by the host ServerTab — ViewerServerTab.xaml.cs subscribes
 * ShowActiveQueriesRequested to OnActiveQueriesDrillDown, which navigates to the Active Queries surface.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

public partial class CorrelatedTimelineLanesControl : UserControl
{
    private ViewerDataService? _dataService;
    private int _serverId;
    private CorrelatedCrosshairManager? _crosshairManager;
    private bool _isRefreshing;

    public CorrelatedTimelineLanesControl()
    {
        InitializeComponent();
        // #6652: the lanes scroll at small sizes; the wheel over a lane stays that lane's zoom.
        PerformanceMonitor.Ui.ChartLayout.KeepWheelOnPlot(CpuChart, WaitStatsChart, BlockingChart, MemoryChart, FileIoChart);
        /* #8104: the lanes grid's Height follows the scroll viewer's viewport, and WPF clamps an explicit Height only by the
           element's own MinHeight, whatever its rows ask for. The floor is therefore the rows' total, the rule the shared
           ChartLayout guard applies to the chart tabs' grids, so the scroll viewer's extent holds every lane and scrolls when
           the viewport is shorter, instead of clipping the last lane under the window with no scrollbar. */
        LanesGrid.MinHeight = LanesGrid.RowDefinitions.Sum(r => r.MinHeight);
        BackCaptions();
        ColorSeriesNames();
        /* No Unloaded → Dispose() handler: WPF fires Unloaded for transient
           reasons (tab virtualization, layout rebuilds) and Dispose() clears
           the crosshair manager's lane list, permanently breaking the crosshair
           until the ServerTab is rebuilt. The manager holds only managed state
           (a Popup + lane references) and listens to the theme only while this
           control is loaded (FollowThemeWhileLoaded, in Initialize), so no static
           event holds it — letting GC clean it up with the control is fine. */
    }

    /// <summary>
    /// Initializes the control with the data service and server ID.
    /// Must be called before RefreshAsync.
    /// </summary>
    public void Initialize(ViewerDataService dataService, int serverId)
    {
        _dataService = dataService;
        _serverId = serverId;

        var charts = new[] { CpuChart, WaitStatsChart, BlockingChart, MemoryChart, FileIoChart };
        var laneNames = new[] { "SQL CPU", "Wait Stats", "Blocking", "Buffer Pool", "I/O Latency" };
        var emptyLook = new ChartRenderHelper();
        for (var lane = 0; lane < charts.Length; lane++)
        {
            var chart = charts[lane];
            ApplyTheme(chart);
            /* #8086: until the first read comes back a lane has the empty chart's look, not ScottPlot's default -10 to 10 axes. Its
               sentence says the lane is loading, not that the window holds no data: the store may hold the window's samples while
               the first read waits on it. The first update resets the chart, which drops this. */
            emptyLook.RefreshEmptyChart(chart, laneNames[lane], "");
            foreach (var sentence in chart.Plot.GetPlottables<ScottPlot.Plottables.Text>())
                sentence.LabelText = LoadingSentence(laneNames[lane]);
            chart.Refresh();
            // Disable zoom/pan/drag but keep mouse events for crosshair
            chart.UserInputProcessor.UserActionResponses.Clear();
            chart.SizeChanged += (_, _) => WrapUnwatchedLane(chart);
            SetupLaneDrillDown(chart);
        }

        _crosshairManager = new CorrelatedCrosshairManager { DisplayZoneProvider = ViewerTimeHelper.CurrentDisplayZone };
        _crosshairManager.FollowThemeWhileLoaded(this);
        _crosshairManager.AddLane(CpuChart, "SQL CPU", "%");
        _crosshairManager.AddLane(WaitStatsChart, "Wait Stats", "ms/sec");
        _crosshairManager.AddLane(BlockingChart, "Blocking", PerformanceMonitor.Ui.BlockingTrendLabels.ReportsUnit);
        _crosshairManager.AddLane(MemoryChart, "Buffer Pool", "MB");
        _crosshairManager.AddLane(FileIoChart, "I/O Latency", "ms");
    }

    /// <summary>
    /// Raised when the user picks "Show Active Queries at This Time" on a lane. The argument is the clicked time, a naive-UTC instant.
    /// </summary>
    public event Action<DateTime>? ShowActiveQueriesRequested;

    /// <summary>
    /// Adds a minimal right-click menu (just the Active Queries drill-down) to a lane. The lanes are a
    /// stripped-chrome view with pan/zoom disabled, so the clicked time is read straight from the X axis.
    /// </summary>
    private void SetupLaneDrillDown(ScottPlot.WPF.WpfPlot chart)
    {
        var menu = new ContextMenu();
        var item = new MenuItem { Header = "Show _Active Queries at This Time" };
        menu.Items.Add(item);

        menu.Opened += (s, _) =>
        {
            try
            {
                var pos = System.Windows.Input.Mouse.GetPosition(chart);
                var dpi = System.Windows.Media.VisualTreeHelper.GetDpi(chart);
                var pixel = new ScottPlot.Pixel((float)(pos.X * dpi.DpiScaleX), (float)(pos.Y * dpi.DpiScaleY));
                var t = DateTime.FromOADate(chart.Plot.GetCoordinates(pixel).X);
                // Empty-state lanes set the X axis to [-1, 1] (~year 1899); only offer the drill-down
                // when the click resolves to a real timestamp.
                bool valid = t.Year >= 2000;
                item.Tag = valid ? t : (DateTime?)null;
                item.IsEnabled = valid;
            }
            catch
            {
                item.Tag = null;
                item.IsEnabled = false;
            }
        };

        item.Click += (s, _) =>
        {
            if (item.Tag is DateTime t)
                ShowActiveQueriesRequested?.Invoke(t);
        };

        chart.PreviewMouseRightButtonDown += (s, e) =>
        {
            e.Handled = true;
            menu.PlacementTarget = chart;
            menu.Placement = System.Windows.Controls.Primitives.PlacementMode.MousePoint;
            menu.IsOpen = true;
        };
    }

    /// <summary>
    /// Refreshes all lanes for a preset or custom range, over explicit naive-UTC windows.
    /// <para>Ten reads go out at once against a ten-permit pool, so the fan-out width is declared below: one read's deadline
    /// does not bound them (#3004).</para>
    /// <para>A failed read costs its lane, drawn as failed (<see cref="ShowFailed"/>). Returns the failed reads
    /// (<see cref="OverviewLaneReadFailures.Summary"/>) so the host does not call the tab refreshed, or null.</para>
    /// </summary>
    /// <param name="hoursBack">The preset window, in hours back from now.</param>
    /// <param name="fromDate">A custom window's start, or null.</param>
    /// <param name="toDate">A custom window's end, or null.</param>
    /// <param name="timer">#8549: books each read by name for the SlowLoad line. Null outside an inner-tab load.</param>
    public async Task<string?> RefreshAsync(int hoursBack, DateTime? fromDate, DateTime? toDate, ViewerLoadTimer? timer = null)
    {
        if (_dataService == null || _isRefreshing) return null;
        _isRefreshing = true;

        try
        {
            _crosshairManager?.PrepareForRefresh();

            /* Explicit naive-UTC window bounds for the viewer's (serverId, startUtc, endUtc) reads. */
            var startUtc = fromDate ?? DateTime.UtcNow.AddHours(-hoursBack);
            var endUtc = toDate ?? DateTime.UtcNow;

            /* Reads run concurrently — NpgsqlDataSource pools a connection for each; genuinely async so
               no Task.Run wrap (matches the W1a/W1c viewer ports). CPU reuses W1a's raw-sample read;
               blocking/deadlock/file-IO reuse W1c's trend reads; total-wait + memory are new (W1d). */
            /* Ten reads, one pool of ten permits: each one contends with the other nine, so each one
               needs the deadline a ten-wide batch was measured to cost rather than a solo read's.
               Declared here, before the first task, so every one of the ten inherits it. */
            using var readFanOut = ViewerReadFanOut.Of(10);

            var cpuTask = ViewerServerTab.Timed(timer, "CPU read", _dataService.GetCpuUtilizationAsync(_serverId, startUtc, endUtc));
            var waitTask = ViewerServerTab.Timed(timer, "wait read", _dataService.GetTotalWaitTrendAsync(_serverId, startUtc, endUtc));
            var blockingTask = ViewerServerTab.Timed(timer, "blocking read", _dataService.GetBlockingTrendAsync(_serverId, startUtc, endUtc));
            var deadlockTask = ViewerServerTab.Timed(timer, "deadlock read", _dataService.GetDeadlockTrendAsync(_serverId, startUtc, endUtc));
            var memoryTask = ViewerServerTab.Timed(timer, "memory read", _dataService.GetMemoryTrendAsync(_serverId, startUtc, endUtc));
            var fileIoTask = ViewerServerTab.Timed(timer, "file I/O read", _dataService.GetFileIoOverviewLatencyTrendAsync(_serverId, startUtc, endUtc));

            // Fetch baselines for band rendering — chart-unit-matched metrics. #7644: each lane's band is one step per local
            // hour of the window (the web Overview's shape), and each point is judged against its own hour's step.
            var cpuBaselineTask = ViewerServerTab.Timed(timer, "CPU baseline read", _dataService.GetBaselineStepsForLaneAsync(_serverId, MetricNames.Cpu, startUtc, endUtc));
            var waitBaselineTask = ViewerServerTab.Timed(timer, "wait baseline read", _dataService.GetBaselineStepsForLaneAsync(_serverId, MetricNames.WaitMsPerSec, startUtc, endUtc));
            var ioBaselineTask = ViewerServerTab.Timed(timer, "I/O baseline read", _dataService.GetBaselineStepsForLaneAsync(_serverId, MetricNames.IoLatencyChart, startUtc, endUtc));
            var blockingBaselineTask = ViewerServerTab.Timed(timer, "blocking baseline read", _dataService.GetBaselineStepsForLaneAsync(_serverId, MetricNames.BlockingPerMinute, startUtc, endUtc));

            /* #11847: each lane is drawn when its own reads return (and its band's read, which it is drawn with), so the CPU lane no
               longer waits for the total-waits lane. A pass whose sub-tab was left (#9194) draws nothing more: the scope's token is
               checked before each draw, so a late read never lands over the pass that replaced it. */
            var cancel = ViewerReadScope.Current;
            void LogFetchFailed(Exception ex) => Debug.WriteLine($"CorrelatedLanes data fetch failed: {ex.Message}");

            /* #11847: a lane drawn before the final sync is held to its own axis window, with the data start (#7386) applied, so the lane
               does not sit on an autoscaled axis until the slowest lane returns. SyncXAxes below sets the one shared start. */
            var (axisFromUtc, axisToUtc) = GetXAxisWindow(hoursBack, fromDate, toDate, DateTime.UtcNow);
            void ApplyLaneAxis(ScottPlot.WPF.WpfPlot chart)
            {
                chart.Plot.Axes.SetLimitsX(
                    ChartAxisStart.XStart(axisFromUtc, axisToUtc, ServerDataStartUtc, chart.Plot).ToOADate(), axisToUtc.ToOADate());
                chart.Refresh();
            }

            // minAnomalyValue: absolute floor below which dots/arrows are suppressed even if outside band.
            // Prevents "1% CPU above 0.5% baseline" false alarms on idle servers.
            var cpuPaint = OverviewProgressivePaint.PaintWhenDoneAsync([cpuTask, cpuBaselineTask], () =>
            {
                var cpuBaseline = cpuBaselineTask.IsCompletedSuccessfully ? cpuBaselineTask.Result : null;
                if (cpuTask.IsCompletedSuccessfully)
                {
                    /* Total non-idle CPU = SQL + other-process (Lite's CpuUtilizationData.TotalCpu). The
                       viewer's raw read exposes the two components; sum them here for the Total series. */
                    var sqlSeries = cpuTask.Result.Select(d => (d.SampleTime.ToOADate(), (double)d.SqlServerCpu)).ToList();
                    /* #7682: a bucket without other-process CPU (SQL Server on Linux before 2025 CU1) has no total. Plot the
                       buckets that have one; with none, the SQL line is all that is known. */
                    var measuredTotals = cpuTask.Result.Where(d => d.TotalCpu.HasValue).ToList();
                    var totalSeries = measuredTotals.Count == 0
                        ? sqlSeries
                        : measuredTotals.Select(d => (d.SampleTime.ToOADate(), d.TotalCpu!.Value)).ToList();
                    ViewerServerTab.ClientStep(timer, "CPU lane draw", () => UpdateCpuLane(sqlSeries, totalSeries, cpuBaseline));
                    ApplyLaneAxis(CpuChart);
                }
                else
                    ShowFailed(CpuChart, "CPU %");
            }, LogFetchFailed, cancel);

            var waitPaint = OverviewProgressivePaint.PaintWhenDoneAsync([waitTask, waitBaselineTask], () =>
            {
                var waitBaseline = waitBaselineTask.IsCompletedSuccessfully ? waitBaselineTask.Result : null;
                if (waitTask.IsCompletedSuccessfully)
                {
                    ViewerServerTab.ClientStep(timer, "wait lane draw", () => UpdateLane(WaitStatsChart, "Wait ms/sec",
                        waitTask.Result.Select(d => (d.CollectionTime.ToOADate(), d.WaitTimeMsPerSecond)).ToList(),
                        "#FFB74D", baseline: waitBaseline, minAnomalyValue: 100));
                    ApplyLaneAxis(WaitStatsChart);
                }
                else
                    ShowFailed(WaitStatsChart, "Wait ms/sec");
            }, LogFetchFailed, cancel);

            var blockingPaint = OverviewProgressivePaint.PaintWhenDoneAsync([blockingTask, deadlockTask, blockingBaselineTask], () =>
            {
                var blockingBaseline = blockingBaselineTask.IsCompletedSuccessfully ? blockingBaselineTask.Result : null;
                var blockingData = blockingTask.IsCompletedSuccessfully
                    ? blockingTask.Result.Select(d => (d.Time.ToOADate(), (double)d.Count)).ToList()
                    : new List<(double, double)>();
                var deadlockData = deadlockTask.IsCompletedSuccessfully
                    ? deadlockTask.Result.Select(d => (d.Time.ToOADate(), (double)d.Count)).ToList()
                    : new List<(double, double)>();
                var blockingUnit = blockingTask.IsCompletedSuccessfully
                    ? PerformanceMonitor.Ui.BlockingTrendLabels.UnitFor(blockingTask.Result.Select(d => d.Source))
                    : PerformanceMonitor.Ui.BlockingTrendLabels.ReportsUnit;
                ViewerServerTab.ClientStep(timer, "blocking lane draw", () => UpdateBlockingLane(blockingData, deadlockData, blockingBaseline, (endUtc - startUtc).TotalDays, blockingUnit));
                ApplyLaneAxis(BlockingChart);
                /* The lane draws the series that read; a series that did not is not "no events", so the lane says so. */
                if (!blockingTask.IsCompletedSuccessfully || !deadlockTask.IsCompletedSuccessfully)
                    MarkFailed(BlockingChart);
            }, LogFetchFailed, cancel);

            var memoryPaint = OverviewProgressivePaint.PaintWhenDoneAsync([memoryTask], () =>
            {
                if (memoryTask.IsCompletedSuccessfully)
                {
                    ViewerServerTab.ClientStep(timer, "memory lane draw", () => UpdateLane(MemoryChart, "Buffer Pool MB",
                        memoryTask.Result.Select(d => (d.CollectionTime.ToOADate(), d.BufferPoolMb)).ToList(),
                        "#CE93D8"));
                    ApplyLaneAxis(MemoryChart);
                }
                else
                    ShowFailed(MemoryChart, "Memory MB");
            }, LogFetchFailed, cancel);

            var fileIoPaint = OverviewProgressivePaint.PaintWhenDoneAsync([fileIoTask, ioBaselineTask], () =>
            {
                var ioBaseline = ioBaselineTask.IsCompletedSuccessfully ? ioBaselineTask.Result : null;
                if (fileIoTask.IsCompletedSuccessfully)
                {
                    /* #6970: the read already returns one weighted point per time, not one per file. */
                    var ioGrouped = fileIoTask.Result
                        .Select(d => (d.CollectionTime.ToOADate(), d.ReadLatencyMs))
                        .ToList();
                    /* #7624: the lane marks a point only when its reads reach the web strip's bar for the span they were counted over. */
                    var ioPoints = fileIoTask.Result;
                    var (ioReads, ioMinReads) = OverviewIoReadFloor.LaneInputs(
                        ioPoints.Select(d => (d.CollectionTime, d.Reads, d.BucketMinutes)).ToList(),
                        PgTargetScorer.IoBaselineBucketMinimumReads);
                    ViewerServerTab.ClientStep(timer, "I/O lane draw", () => UpdateLane(FileIoChart, "I/O ms", ioGrouped, "#81C784", baseline: ioBaseline, minAnomalyValue: 2,
                        pointReads: ioReads, minPointReads: ioMinReads));
                    ApplyLaneAxis(FileIoChart);
                }
                else
                    ShowFailed(FileIoChart, "I/O ms");
            }, LogFetchFailed, cancel);

            await Task.WhenAll(cpuPaint, waitPaint, blockingPaint, memoryPaint, fileIoPaint);

            /* VLines must be re-attached before SyncXAxes so they're part of
               the render set when the chart refreshes. */
            _crosshairManager?.ReattachVLines();
            ViewerServerTab.ClientStep(timer, "lane axis sync", () => SyncXAxes(hoursBack, fromDate, toDate));

            /* #4966: the blocking chart draws event counts, so an empty stretch reads as "nothing happened" and the chart says where
               its data starts. The note comes last, after the charts are drawn and synced, and on its own: the two coverage probes start only after the ten reads above have
               finished (they are not part of that WhenAll, whose ten-wide declaration still covers them), so they add no
               read to that batch, and a probe that fails costs the note and never the bars drawn above. */
            await ShowBlockingLaneDataStartAsync(
                startUtc, endUtc,
                blockingTask.IsCompletedSuccessfully ? blockingTask.Result.Select(d => d.Time) : [],
                deadlockTask.IsCompletedSuccessfully ? deadlockTask.Result.Select(d => d.Time) : [], timer);

            /* #13021: an empty lane says "nothing here" only for a watched range. A lane whose read failed keeps its failure note. */
            List<(ScottPlot.WPF.WpfPlot Chart, (string, string?)[] Sides)> emptyLanes = [];
            if (cpuTask.IsCompletedSuccessfully && cpuTask.Result.Count == 0) emptyLanes.Add((CpuChart, [("cpu_utilization", null)]));
            if (waitTask.IsCompletedSuccessfully && waitTask.Result.Count == 0) emptyLanes.Add((WaitStatsChart, [("wait_stats", null)]));
            if (blockingTask.IsCompletedSuccessfully && deadlockTask.IsCompletedSuccessfully && blockingTask.Result.Count == 0 && deadlockTask.Result.Count == 0)
                emptyLanes.Add((BlockingChart, [("blocked_process_report", "dmv_blocking_snapshot"), ("deadlocks", null)]));
            if (memoryTask.IsCompletedSuccessfully && memoryTask.Result.Count == 0) emptyLanes.Add((MemoryChart, [("memory_stats", null)]));
            if (fileIoTask.IsCompletedSuccessfully && fileIoTask.Result.Count == 0) emptyLanes.Add((FileIoChart, [("file_io_stats", null)]));
            if (emptyLanes.Count > 0) await ViewerServerTab.Timed(timer, "empty lanes watched range read", ShowUnwatchedLanesAsync(emptyLanes, startUtc, endUtc, cancel));

            /* The reads that failed, named in lane order for the host's status line; null when every lane read. A failed baseline
               read alone is logged and is not a failed refresh: its lane drew, and only the band is missing. */
            (string Read, Task Task)[] laneReads =
            [
                ("CPU %", cpuTask), ("Wait ms/sec", waitTask), ("Blocking", blockingTask), ("Deadlocks", deadlockTask),
                ("Buffer Pool MB", memoryTask), ("I/O ms", fileIoTask),
            ];
            (string Read, Task Task)[] baselineReads =
            [
                ("CPU baseline", cpuBaselineTask), ("Wait baseline", waitBaselineTask), ("I/O baseline", ioBaselineTask),
                ("Blocking baseline", blockingBaselineTask),
            ];
            if (OverviewLaneReadFailures.Summary(baselineReads) is { } failedBaselines)
                ViewerLogger.Info("CorrelatedLanes", failedBaselines);
            return OverviewLaneReadFailures.Status(laneReads, baselineReads);
        }
        finally
        {
            /* Safety net: if something threw between PrepareForRefresh() and the
               ReattachVLines() call above, VLines are still null. EnsureVLinesAttached
               creates them only for lanes where VLine is null, so it's idempotent. */
            _crosshairManager?.EnsureVLinesAttached();
            _isRefreshing = false;
        }
    }

    /// <summary>
    /// Raises or hides the blocking chart's "Showing since" note (#4966). The series are event counts, so an empty stretch before a
    /// series starts reads as "nothing happened". A window of 90 minutes or less never earns a note and starts no probe.
    /// </summary>
    private async Task ShowBlockingLaneDataStartAsync(
        DateTime startUtc, DateTime endUtc, IEnumerable<DateTime> blockingBars, IEnumerable<DateTime> deadlockBars, ViewerLoadTimer? timer = null)
    {
        var probed = endUtc - startUtc > DurationTrendRouting.TruncationSlack;
        var blockingProbe = probed
            ? _dataService!.GetBlockingChartDataStartAsync(_serverId, startUtc, endUtc)
            : Task.FromResult<DateTime?>(null);
        var deadlockProbe = probed
            ? _dataService!.GetDeadlocksDataStartAsync(_serverId, startUtc, endUtc)
            : Task.FromResult<DateTime?>(null);
        /* #8549: the probes are store reads after the ten, so a slow one is named instead of counted as client work. */
        if (probed)
        {
            _ = timer?.Track("blocking data start read", blockingProbe);
            _ = timer?.Track("deadlock data start read", deadlockProbe);
        }

        var start = await ViewerBlockingLaneDataStart.ChooseAsync(blockingProbe, deadlockProbe, blockingBars, deadlockBars);
        ViewerServerTab.UpdateTruncationBanner(BlockingLaneDataStartBanner, start, startUtc);
    }

    private const int MaxJudgedAtOnce = 6;

    internal async Task<int> ShowUnwatchedLanesAsync(
        List<(ScottPlot.WPF.WpfPlot Chart, (string, string?)[] Sides)> emptyLanes, DateTime startUtc, DateTime endUtc, System.Threading.CancellationToken cancel)
    {
        if (cancel.IsCancellationRequested)
            return 0;

        DarlingServer? server = null;
        try
        {
            server = (await _dataService!.GetServersAsync(cancel)).FirstOrDefault(s => s.ServerId == _serverId);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("CorrelatedLanes", $"server read for the empty lanes failed: {ex.Message}");
        }

        var width = Math.Min(emptyLanes.Sum(lane => lane.Sides.Length), Math.Min(MaxJudgedAtOnce, ViewerReadFanOut.MaxConcurrentReads));
        using var fanOut = ViewerReadFanOut.Of(width);
        using var gate = new System.Threading.SemaphoreSlim(width);
        var sentences = emptyLanes.Select(lane => SentenceAsync(lane.Chart, lane.Sides)).ToList();
        var all = Task.WhenAll(sentences);
        await ((Task)all).ConfigureAwait(ConfigureAwaitOptions.ContinueOnCapturedContext | ConfigureAwaitOptions.SuppressThrowing);
        for (var i = 0; i < sentences.Count && !cancel.IsCancellationRequested; i++)
        {
            if (sentences[i].IsCompletedSuccessfully)
                ShowUnwatchedLane(emptyLanes[i].Chart, sentences[i].Result);
        }

        await all; // a lane that failed is reported after the others have their sentence
        return cancel.IsCancellationRequested ? 0 : emptyLanes.Count;

        async Task<string?> SentenceAsync(ScottPlot.WPF.WpfPlot chart, (string, string?)[] sides)
        {
            var sentence = await _dataService!.EmptyLaneSentenceAsync(server, _serverId, startUtc, endUtc, ViewerServerTab.BannerTime, gate, sides);
            return sentence is null && chart == BlockingChart && !cancel.IsCancellationRequested
                ? await _dataService!.BlockingLaneLossSentenceAsync(_serverId, EmptySentence(chart), startUtc, endUtc, ViewerServerTab.BannerTime, gate)
                : sentence;
        }
    }

    internal void UpdateBlockingLane(List<(double Time, double Value)> blockingData,
        List<(double Time, double Value)> deadlockData, IReadOnlyList<PerformanceMonitor.Ui.BaselineBand.HourStep>? baseline = null, double windowSpanDays = 0,
        string blockingUnit = PerformanceMonitor.Ui.BlockingTrendLabels.ReportsUnit)
    {
        ClearChart(BlockingChart);
        ApplyTheme(BlockingChart);

        // Register blocking and deadlock as separate named series for the tooltip
        var blockTimes = blockingData.Select(d => d.Time).ToArray();
        var blockValues = blockingData.Select(d => d.Value).ToArray();
        var deadTimes = deadlockData.Select(d => d.Time).ToArray();
        var deadValues = deadlockData.Select(d => d.Value).ToArray();

        // First series clears any previous data
        /* #7219: the blocking lane counts blocked-process reports, or the blocked sessions of each DMV snapshot when the window holds no reports. */
        _crosshairManager?.SetLaneUnit(BlockingChart, blockingUnit);
        _crosshairManager?.SetLaneData(BlockingChart, blockTimes, blockValues, isEventBased: true,
            hoverToleranceDays: EventLaneGeometry.HoverToleranceDays(windowSpanDays));
        // Rename the auto-created series and add the second
        _crosshairManager?.AddLaneSeries(BlockingChart, "Deadlocks", "events",
            deadTimes, deadValues, isEventBased: true,
            hoverToleranceDays: EventLaneGeometry.HoverToleranceDays(windowSpanDays));

        if (blockingData.Count == 0 && deadlockData.Count == 0)
        {
            ShowEmpty(BlockingChart, "Block/Dead");
            return;
        }

        /* #6284: a bar follows the window it is drawn in, and the hover reaches as far as the bar does. A fixed 30-second
           bar is a sub-pixel sliver in a 24-hour window, and a hover that reached one minute read 0 over it. */
        double barWidth = EventLaneGeometry.BarWidthDays(windowSpanDays);
        double maxCount = 0;

        // Baseline band for blocking: added before the bars so it paints behind them (#7433)
        if (baseline is { Count: > 0 })
        {
            _crosshairManager?.SetLaneBaselineSteps(BlockingChart, baseline, isEventBased: true);

            PerformanceMonitor.Ui.BaselineBand.AddBand(BlockingChart.Plot, baseline, ChartPalette.AccentColor("BaselineBlocking"));
        }

        // Blocking bars — red
        if (blockingData.Count > 0)
        {
            var bars = blockingData.Select(d => new ScottPlot.Bar
            {
                Position = d.Time,
                Value = d.Value,
                Size = barWidth,
                FillColor = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Blocking")),
                LineWidth = 0
            }).ToArray();
            BlockingChart.Plot.Add.Bars(bars);
            maxCount = Math.Max(maxCount, blockingData.Max(d => d.Value));
        }

        // Deadlock bars — slightly narrower so both are visible over the blocking bars
        if (deadlockData.Count > 0)
        {
            var bars = deadlockData.Select(d => new ScottPlot.Bar
            {
                Position = d.Time,
                Value = d.Value,
                Size = barWidth * 0.6,
                FillColor = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Deadlocks")),
                LineWidth = 0
            }).ToArray();
            BlockingChart.Plot.Add.Bars(bars);
            maxCount = Math.Max(maxCount, deadlockData.Max(d => d.Value));
        }

        BlockingChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        BlockingChart.Plot.Axes.Bottom.TickLabelStyle.IsVisible = false;
        ReapplyAxisColors(BlockingChart);

        BlockingChart.Plot.Title("");
        BlockingChart.Plot.YLabel("");
        BlockingChart.Plot.Legend.IsVisible = false;
        BlockingChart.Plot.Axes.Margins(bottom: 0);
        ChartStyle.UseCountAxis(BlockingChart); // #8224: events are counted, so the lane labels whole numbers only
        BlockingChart.Plot.Axes.SetLimitsY(0, Math.Max(maxCount * 1.3, 2));

        BlockingChart.Refresh();
    }

    /* Two-series CPU lane: SQL CPU (blue) + Total non-idle CPU (orange).
       Total is what the alert evaluates by default (see CpuAlertMode), so
       plotting it directly avoids the "alert says 95% but chart shows 60%"
       confusion (PM #1004). Baseline band + anomaly markers stay on SQL
       because that's the metric the CPU baseline was computed from. */
    internal void UpdateCpuLane(
        List<(double Time, double Value)> sqlData,
        List<(double Time, double Value)> totalData,
        IReadOnlyList<PerformanceMonitor.Ui.BaselineBand.HourStep>? baseline = null)
    {
        ClearChart(CpuChart);
        ApplyTheme(CpuChart);

        if (sqlData.Count == 0 && totalData.Count == 0)
        {
            ShowEmpty(CpuChart, "CPU %");
            return;
        }

        var sqlTimes = sqlData.Select(d => d.Time).ToArray();
        var sqlValues = sqlData.Select(d => d.Value).ToArray();
        var totalTimes = totalData.Select(d => d.Time).ToArray();
        var totalValues = totalData.Select(d => d.Value).ToArray();

        // Register SQL as the first (lane-default-named) series, Total as a named second series
        _crosshairManager?.SetLaneData(CpuChart, sqlTimes, sqlValues);
        _crosshairManager?.AddLaneSeries(CpuChart, "Total", "%", totalTimes, totalValues);

        // Baseline band — applies to SQL CPU (what the baseline was computed on)
        List<int>? cpuAnomalyIndices = null;
        if (baseline is { Count: > 0 })
        {
            _crosshairManager?.SetLaneBaselineSteps(CpuChart, baseline, 10);

            PerformanceMonitor.Ui.BaselineBand.AddBand(CpuChart.Plot, baseline, ChartPalette.AccentColor("BaselineCpu"));

            // Anomaly markers on SQL series only. #7644: each point is judged against its own hour's step, and a point in an hour with no step is not marked.
            var anomalyIndices = new List<int>();
            for (int i = 0; i < sqlValues.Length; i++)
            {
                var step = PerformanceMonitor.Ui.BaselineBand.HourStep.At(baseline, sqlTimes[i]);
                if (step is not null && ((sqlValues[i] > step.Upper && sqlValues[i] >= 10) || sqlValues[i] < step.Lower))
                    anomalyIndices.Add(i);
            }

            cpuAnomalyIndices = anomalyIndices;
        }

        if (totalValues.Length > 0)
        {
            var totalScatter = CpuChart.Plot.Add.TimeSeries(totalTimes, totalValues);
            totalScatter.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("TotalCpu"));
            totalScatter.MarkerSize = 0;
            totalScatter.LineWidth = 1.5f;
            totalScatter.LegendText = "Total";
            totalScatter.ConnectStyle = ScottPlot.ConnectStyle.Straight;
        }

        if (sqlValues.Length > 0)
        {
            var sqlScatter = CpuChart.Plot.Add.TimeSeries(sqlTimes, sqlValues);
            sqlScatter.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("SqlCpu"));
            sqlScatter.MarkerSize = 0;
            sqlScatter.LineWidth = 1.5f;
            sqlScatter.LegendText = "SQL";
            sqlScatter.ConnectStyle = ScottPlot.ConnectStyle.Straight;
        }

        // #7678: the marks go AFTER the series lines so a run reads as the line's stretch redrawn thicker in the anomaly colour.
        if (cpuAnomalyIndices is not null)
            PerformanceMonitor.Ui.AnomalyMarks.Add(CpuChart.Plot, sqlTimes, sqlValues, cpuAnomalyIndices);

        CpuChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        if (CpuChart != FileIoChart)
            CpuChart.Plot.Axes.Bottom.TickLabelStyle.IsVisible = false;

        ReapplyAxisColors(CpuChart);

        CpuChart.Plot.Title("");
        CpuChart.Plot.YLabel("");
        CpuChart.Plot.Legend.IsVisible = false;
        CpuChart.Plot.Axes.Margins(bottom: 0);
        CpuChart.Plot.Axes.SetLimitsY(0, 105);

        CpuChart.Refresh();
    }

    internal void UpdateLane(ScottPlot.WPF.WpfPlot chart, string title,
        List<(double Time, double Value)> data, string colorHex,
        double? yMin = null, double? yMax = null, IReadOnlyList<PerformanceMonitor.Ui.BaselineBand.HourStep>? baseline = null,
        double minAnomalyValue = 0, IReadOnlyList<long>? pointReads = null, long minPointReads = 0)
    {
        ClearChart(chart);
        ApplyTheme(chart);

        if (data.Count == 0)
        {
            ShowEmpty(chart, title);
            return;
        }

        var times = data.Select(d => d.Time).ToArray();
        var values = data.Select(d => d.Value).ToArray();

        // Render baseline band FIRST (behind the data line)
        List<int>? laneAnomalyIndices = null;
        if (baseline is { Count: > 0 })
        {
            _crosshairManager?.SetLaneBaselineSteps(chart, baseline, minAnomalyValue);

            /* #8224: the Wait lane's amber at the stock opacity is a brown block on Dark and beige on Cool Breeze, so it takes the lighter tint. */
            PerformanceMonitor.Ui.BaselineBand.AddBand(chart.Plot, baseline, colorHex,
                chart == WaitStatsChart ? PerformanceMonitor.Ui.BaselineBand.LightFillAlpha : PerformanceMonitor.Ui.BaselineBand.FillAlpha);

            // Highlight anomalous points (outside ± 2σ band AND above absolute minimum). #7644: each point is judged against its own
            // hour's step, and a point in an hour with no step is not marked.
            var anomalyIndices = new List<int>();
            for (int i = 0; i < values.Length; i++)
            {
                var step = PerformanceMonitor.Ui.BaselineBand.HourStep.At(baseline, times[i]);
                if (step is null)
                    continue;
                /* #7624: a lane with a read floor (I/O) marks only a point whose reads reach it, as the web strip does. */
                var reads = pointReads != null && i < pointReads.Count ? pointReads[i] : 0;
                if (OverviewIoReadFloor.IsAnomaly(values[i], step.Upper, step.Lower, minAnomalyValue, reads, pointReads == null ? 0 : minPointReads))
                    anomalyIndices.Add(i);
            }

            laneAnomalyIndices = anomalyIndices;
        }

        var scatter = chart.Plot.Add.TimeSeries(times, values);
        scatter.Color = ScottPlot.Color.FromHex(colorHex);
        scatter.MarkerSize = 0;
        scatter.LineWidth = 1.5f;
        scatter.LegendText = title;
        scatter.ConnectStyle = ScottPlot.ConnectStyle.Straight;

        // #7678: the marks go AFTER the series line so a run reads as the line's stretch redrawn thicker in the anomaly colour.
        if (laneAnomalyIndices is not null)
            PerformanceMonitor.Ui.AnomalyMarks.Add(chart.Plot, times, values, laneAnomalyIndices);

        _crosshairManager?.SetLaneData(chart, times, values,
            reads: pointReads?.ToArray(), minReads: pointReads == null ? 0 : minPointReads);

        chart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        // Hide bottom tick labels on all lanes except the last (File I/O)
        if (chart != FileIoChart)
            chart.Plot.Axes.Bottom.TickLabelStyle.IsVisible = false;

        ReapplyAxisColors(chart);

        // Compact layout: hide Y label, minimize title, no legend
        chart.Plot.Title("");
        chart.Plot.YLabel("");
        chart.Plot.Legend.IsVisible = false;
        chart.Plot.Axes.Margins(bottom: 0);

        if (yMin.HasValue && yMax.HasValue)
            chart.Plot.Axes.SetLimitsY(yMin.Value, yMax.Value);
        else
        {
            var maxVal = data.Max(d => d.Value);
            var minVal = data.Min(d => d.Value);
            /* #10497: the padded range is held to a floor so a flat series at a large value does not label three ticks alike. */
            PerformanceMonitor.Ui.TimelineLaneYRange.Apply(chart.Plot, minVal, maxVal);
        }

        chart.Refresh();
    }

    /// <summary>
    /// #4766: the X-axis window every lane is pinned to. A preset range is hoursBack REAL hours ending at
    /// <paramref name="utcNow"/> (no wall-clock arithmetic in the display zone, so a clock change cannot move the start).
    /// </summary>
    internal static (DateTime Start, DateTime End) GetXAxisWindow(
        int hoursBack, DateTime? fromDate, DateTime? toDate, DateTime utcNow)
    {
        var custom = fromDate.HasValue && toDate.HasValue;
        var startUtc = custom ? fromDate!.Value : utcNow.AddHours(-hoursBack);
        var endUtc = custom ? toDate!.Value : utcNow;
        return (startUtc, endUtc);
    }

    /// <summary>
    /// Makes the lanes share a time axis: identical X-axis limits and, since #2533, identical left-hand pixel geometry, so the
    /// same instant sits at the same X pixel in all five.
    /// </summary>
    /// <summary>When the server was first collected (#7386), set by the server tab. The shared X axis does not start before it.
    /// Null leaves the axis as picked.</summary>
    internal DateTime? ServerDataStartUtc { get; set; }

    internal void SyncXAxes(int hoursBack, DateTime? fromDate, DateTime? toDate)
    {
        var (xStart, xEnd) = GetXAxisWindow(hoursBack, fromDate, toDate, DateTime.UtcNow);

        var charts = new[] { CpuChart, WaitStatsChart, BlockingChart, MemoryChart, FileIoChart };

        /* #7386: all five lanes get the same start, so they keep one ruler. It is never later than the earliest point any lane
           drew, whichever relation fed that lane. */
        double xMin = ChartAxisStart.XStart(xStart, xEnd, ServerDataStartUtc, charts.Select(c => c.Plot).ToArray()).ToOADate();
        double xMax = xEnd.ToOADate();

        foreach (var chart in charts)
            chart.Plot.Axes.SetLimitsX(xMin, xMax);

        /* #8307: a lane's plot is flush with the lane's top edge, so a Y tick at the top of the range would have its label cut
           there. Each lane's range is given the headroom its top tick label needs, before the gutters are measured from the
           labels the final range gets. */
        LaneTopTickHeadroom.Apply(charts);

        /* #2533: every lane's Y limits and X limits are final by now, so this is the one place that can
           see all five gutters at once and hand them the widest. It has to run on EVERY refresh, not
           once at Initialize: ClearChart() calls WpfPlot.Reset(), which swaps in a fresh Plot and takes
           any axis floor with it. */
        var gutter = LaneAxisAligner.AlignLeftGutters(charts);
        PlaceCaptions(gutter);

        foreach (var chart in charts)
            chart.Refresh();
    }

    private static void ClearChart(ScottPlot.WPF.WpfPlot chart)
    {
        chart.Reset();
        PerformanceMonitor.Ui.ChartDisplayScale.Apply(chart); // #6678: Reset swaps in a plot at scale 1
        chart.Plot.Clear();
    }

    /* An empty lane looks as every empty chart does (#8644): the one muted sentence the other charts use and nothing else, with no
       default axes and no gridlines. The sentence is pinned to the lane's center in pixels, not to a data point, so the X limits
       SyncXAxes sets afterwards (all five lanes share one time ruler) do not carry it off the screen. The title arg is retained
       for call-site readability. */
    private void ShowEmpty(ScottPlot.WPF.WpfPlot chart, string title) =>
        new ChartRenderHelper().RefreshEmptyChart(chart, LaneName(chart), "", pinToPlotCenter: true);

    /// <summary>The sentence a lane shows until its first read comes back.</summary>
    internal static string LoadingSentence(string laneName) => $"Loading {laneName} data...";

    /// <summary>The sentence an empty lane shows, the one the other charts use.</summary>
    private string EmptySentence(ScottPlot.WPF.WpfPlot chart) => $"No {LaneName(chart)} data in this window";

    /// <summary>The empty lanes whose range was not watched or lost events, with the whole sentence each one shows (#13021).</summary>
    private readonly Dictionary<ScottPlot.WPF.WpfPlot, (ScottPlot.Plottables.Annotation Note, string Sentence)> _unwatchedLanes = [];

    /// <summary>Puts <paramref name="unwatched"/> in place of the lane's empty sentence. Null keeps the empty sentence (#13021).</summary>
    internal void ShowUnwatchedLane(ScottPlot.WPF.WpfPlot chart, string? unwatched)
    {
        if (unwatched is null || EmptyNotes(chart).FirstOrDefault() is not { } note)
            return;

        note.LabelFontSize = UnwatchedFontSize;
        _unwatchedLanes[chart] = (note, CollectorWords.InWords(unwatched));
        WrapUnwatchedLane(chart);
    }

    /* A lane is short, so the sentence takes a smaller size than the empty one and breaks to the lane's width. */
    private const float UnwatchedFontSize = 12;

    private void WrapUnwatchedLane(ScottPlot.WPF.WpfPlot chart)
    {
        if (!_unwatchedLanes.TryGetValue(chart, out var lane) || !chart.Plot.PlottableList.Contains(lane.Note))
            return;

        lane.Note.LabelText = ChartCaption.Wrap(lane.Sentence, chart.ActualWidth > 0 ? chart.ActualWidth : 650, UnwatchedFontSize);
        chart.Refresh();
    }

    /// <summary>The lane's note that claims an empty window: the empty sentence, or the one that says the range was not watched.</summary>
    private List<ScottPlot.Plottables.Annotation> EmptyNotes(ScottPlot.WPF.WpfPlot chart) =>
        chart.Plot.GetPlottables<ScottPlot.Plottables.Annotation>()
            .Where(a => a.LabelText == EmptySentence(chart) || (_unwatchedLanes.TryGetValue(chart, out var lane) && ReferenceEquals(lane.Note, a)))
            .ToList();

    /// <summary>The lane's name in its empty sentence, the one Initialize uses before the first read.</summary>
    private string LaneName(ScottPlot.WPF.WpfPlot chart) =>
        chart == CpuChart ? "SQL CPU"
        : chart == WaitStatsChart ? "Wait Stats"
        : chart == BlockingChart ? "Blocking"
        : chart == MemoryChart ? "Buffer Pool"
        : "I/O Latency";

    /* A lane whose read failed is drawn as the empty lane is (no axes, no grid) and says only that the read failed, so it cannot
       pass for a quiet healthy lane. The lane is cleared first, as the data paths clear it: the series the last refresh drew would
       otherwise stay under the note, the crosshair would still read their values, and a lane that fails again would carry two notes. */
    private void ShowFailed(ScottPlot.WPF.WpfPlot chart, string title) => DrawFailed(chart, title, ReadFailedNote);

    private void DrawFailed(ScottPlot.WPF.WpfPlot chart, string title, string failureNote)
    {
        ClearChart(chart);
        ApplyTheme(chart);
        _crosshairManager?.ClearLane(chart);
        ShowEmpty(chart, title);
        AddFailureNote(chart, failureNote);
    }

    /// <summary>The note a lane carries when its read failed.</summary>
    private const string ReadFailedNote = "read failed";

    /// <summary>The sentence a lane shows when the refresh failed before its read ran, in place of its loading sentence.</summary>
    internal static string NotLoadedSentence(string laneName) => $"{laneName} data did not load";

    /// <summary>
    /// A refresh that failed before the lanes read leaves each lane on its loading sentence, which says the read is still to come. Each
    /// lane still on it says it did not load instead. A lane a read drew on keeps its data, and one already marked failed keeps its note.
    /// </summary>
    internal void ShowUnloadedLanesFailed()
    {
        foreach (var chart in new[] { CpuChart, WaitStatsChart, BlockingChart, MemoryChart, FileIoChart })
        {
            var laneName = LaneName(chart);
            if (chart.Plot.GetPlottables<ScottPlot.Plottables.Text>().Any(t => t.LabelText == LoadingSentence(laneName)))
                DrawFailed(chart, laneName, NotLoadedSentence(laneName));
        }
    }

    /* A failed read says only that it failed: the empty sentence the lane may already carry would claim the window holds no data,
       which a read that did not return cannot establish, so it goes before the note is added. The note is anchored to the lane's
       pixels, not its axes, so SyncXAxes leaves it where it is. */
    private void MarkFailed(ScottPlot.WPF.WpfPlot chart) => AddFailureNote(chart, ReadFailedNote);

    private void AddFailureNote(ScottPlot.WPF.WpfPlot chart, string failureNote)
    {
        foreach (var empty in EmptyNotes(chart))
            chart.Plot.Remove(empty);
        var note = chart.Plot.Add.Annotation(failureNote, ScottPlot.Alignment.MiddleCenter);
        note.LabelFontColor = ChartStyle.GetThemeColors().Text;
        note.LabelFontSize = 11;
        note.LabelBackgroundColor = ScottPlot.Colors.Transparent;
        note.LabelBorderColor = ScottPlot.Colors.Transparent;
        note.LabelShadowColor = ScottPlot.Colors.Transparent;
        chart.Refresh();
    }

    /// <summary>
    /// Reapplies theme to all lane charts (call on theme change).
    /// </summary>
    public void ReapplyTheme()
    {
        var charts = new[] { CpuChart, WaitStatsChart, BlockingChart, MemoryChart, FileIoChart };
        foreach (var chart in charts)
        {
            ChartStyle.Restyle(chart, ApplyTheme); // #9109: colours only, the load's axis limits and ticks stay
            chart.Refresh();
        }
        BackCaptions();
    }

    /// <summary>
    /// #8162: each lane's label is a caption at the top left of its lane, clear of the Y tick labels. <paramref name="gutter"/> is in
    /// layout units, not device pixels: at a display scale above 100% dividing it by the scale put "CPU %" over the top Y label.
    /// </summary>
    private void PlaceCaptions(double gutter)
    {
        var margin = new Thickness(gutter + 6, 3, 0, 0);
        foreach (var caption in new[] { CpuCaption, WaitStatsCaption, BlockingCaption, MemoryCaption, FileIoCaption })
            caption.Margin = margin;
    }

    /// <summary>#8224: a caption sits over the plot's top edge, where the top Y tick's gridline ran through its letters; it is drawn on the plot's own background, so the line stops at the text.</summary>
    private void BackCaptions()
    {
        var c = ChartStyle.GetThemeColors().DataBackground;
        var brush = new System.Windows.Media.SolidColorBrush(System.Windows.Media.Color.FromRgb(c.R, c.G, c.B));
        brush.Freeze();
        foreach (var caption in new[] { CpuCaption, WaitStatsCaption, BlockingCaption, MemoryCaption, FileIoCaption })
        {
            caption.Background = brush;
            caption.Padding = new Thickness(4, 0, 4, 0);
        }
    }

    /// <summary>#12805: a two-series lane has no legend, so each name in its caption takes its series' own color.</summary>
    private void ColorSeriesNames()
    {
        CpuCaptionSql.Foreground = SeriesBrush("SqlCpu");
        CpuCaptionTotal.Foreground = SeriesBrush("TotalCpu");
        BlockingCaptionBlocking.Foreground = SeriesBrush("Blocking");
        BlockingCaptionDeadlocks.Foreground = SeriesBrush("Deadlocks");
    }

    private static System.Windows.Media.SolidColorBrush SeriesBrush(string series)
    {
        var c = ScottPlot.Color.FromHex(ChartPalette.SeriesColor(series));
        var brush = new System.Windows.Media.SolidColorBrush(System.Windows.Media.Color.FromRgb(c.R, c.G, c.B));
        brush.Freeze();
        return brush;
    }

    /// <summary>#8162: the height a lane that shows no X labels keeps under its plot: its tick marks.</summary>
    private const float LaneTickRoom = 6f;

    private static void ApplyTheme(ScottPlot.WPF.WpfPlot chart)
    {
        // Lanes are a deliberately stripped chrome variant (legend hidden, no font-size / first-render
        // hook). Colors come from the shared ChartStyle so the per-theme hexes can't drift.
        var c = ChartStyle.GetThemeColors();
        chart.Plot.FigureBackground.Color = c.FigureBackground;
        chart.Plot.DataBackground.Color = c.DataBackground;
        chart.Plot.Axes.Color(c.Text);
        chart.Plot.Grid.MajorLineColor = c.Grid;
        chart.Plot.Legend.IsVisible = false;
        chart.Plot.Axes.Margins(bottom: 0);
        chart.Plot.Axes.Bottom.TickLabelStyle.ForeColor = c.Text;
        chart.Plot.Axes.Left.TickLabelStyle.ForeColor = c.Text;
        chart.Plot.Axes.Bottom.Label.ForeColor = c.Text;
        chart.Plot.Axes.Left.Label.ForeColor = c.Text;

        chart.Background = new System.Windows.Media.SolidColorBrush(
            System.Windows.Media.Color.FromRgb(c.FigureBackground.R, c.FigureBackground.G, c.FigureBackground.B));
    }

    /* #8162: a lane's plot fills its lane. This runs after DateTimeTicksBottomUtc, which swaps in a new bottom axis and takes any
       size limit with it. The lane label is a caption over the lane, so no top axis sits above the plot, and a lane that shows no
       X labels keeps no room for them (ScottPlot reserves the label height even when the labels are hidden, which left a band
       under every lane). The last lane keeps the room its labels need. */
    private void ReapplyAxisColors(ScottPlot.WPF.WpfPlot chart)
    {
        chart.Plot.Axes.Top.IsVisible = false;
        chart.Plot.Axes.Bottom.MaximumSize = chart == FileIoChart ? float.PositiveInfinity : LaneTickRoom;
        var text = ChartStyle.GetThemeColors().Text;
        chart.Plot.Axes.Bottom.TickLabelStyle.ForeColor = text;
        chart.Plot.Axes.Left.TickLabelStyle.ForeColor = text;
        chart.Plot.Axes.Bottom.Label.ForeColor = text;
        chart.Plot.Axes.Left.Label.ForeColor = text;
    }
}
