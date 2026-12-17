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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Collection Health inner tab — a COPY of Lite's 3-sub-tab Collection Health surface
/// (ServerTab.xaml + the <c>RefreshCollectionHealthAsync</c> load, the
/// <c>CollectionHealthGrid_MouseDoubleClick</c> drill, and <c>UpdateCollectorDurationChart</c>), reads
/// rewired to Postgres. It REPLACES the shell's single latest-run-per-collector grid. Health Summary =
/// the 7-day per-collector aggregate (double-click opens the per-collector CollectionLogWindow drill);
/// Collection Log = the recent run log (the newest <see cref="ViewerDataService.CollectionLogRowCap"/> runs of the range);
/// Duration Trends = the per-collector success-duration lines, drawn from their own bucketed read over the whole range (#4966), not
/// from the grid's page: a page of the newest 500 runs ends wherever the 500th falls, and the chart's axis spans the range.
/// The chart's only render-body change from Lite is the time axis: where Lite shifts the raw stored
/// time by its per-server <c>UtcOffsetMinutes</c>, the viewer plots every point at its naive-UTC instant
/// and draws the labels in <see cref="ViewerTimeHelper.CurrentDisplayZone"/> (the convention every Darling
/// chart uses), and line polish flows through the shared <see cref="ChartStyle"/> like the other viewer
/// charts. Lite's per-chart context menu / "Open Log File" button are intentionally not ported.
/// </summary>
public partial class ViewerServerTab
{
    private ChartHoverHelper? _collectorDurationHover;

    /// <summary>
    /// Applies the shared chrome to the Duration Trends chart and wires its hover tooltip. Called from
    /// the constructor after <c>InitializeComponent</c> so it doesn't flash white before its first load,
    /// matching Lite's ServerTab (and the viewer's other chart inits).
    /// </summary>
    private void InitializeCollectionHealthChart()
    {
        ApplyTheme(CollectorDurationChart);
        CollectorDurationChart.Refresh();
        _collectorDurationHover = new ChartHoverHelper(CollectorDurationChart, "ms", displayZone: ViewerTimeHelper.CurrentDisplayZone);
    }

    /// <summary>
    /// Collection Health tab load: the 7-day per-collector health aggregate, the recent collection
    /// log and the Duration Trends chart's own bucketed read (#4966) concurrently (NpgsqlDataSource pools a
    /// connection for each), then each grid goes through
    /// its filter manager's UpdateData so active column filters survive the refresh, and the chart draws its read's
    /// buckets over the whole range rather than the log's page. Mirrors Lite's <c>RefreshCollectionHealthAsync</c> — but the
    /// reads are genuinely async, so there is no Task.Run wrap. LoadInnerTabAsync owns the try/catch that
    /// surfaces failures on the status bar. The chart's read is the one a failure does not fail the load: it is wrapped as Lite's
    /// <c>SafeQueryAsync</c> wraps a read (<see cref="ReadOrEmptyAsync{T}"/>), so it blanks the chart and nothing else. What the
    /// tab draws once its reads are in, and in which order, is <see cref="ShowCollectionHealthAsync"/>.
    /// </summary>
    private async Task LoadHealthAsync(ViewerLoadTimer? timer = null)
    {
        /* Health Summary stays Lite's fixed 7-day per-collector rollup (its staleness banding needs a
           stable horizon regardless of the toolbar window). The Collection Log + Duration Trends honor the
           settable window EXACTLY — a preset or a custom From/To — via GetWindowUtc(), matching the Wait
           Stats / Blocking tabs (the old GetWindowHoursBack() rounded a custom range to a now-relative span). */
        var (startUtc, endUtc) = GetWindowUtc();
        using var readFanOut = ViewerReadFanOut.Of(6);
        var healthTask = _dataService.GetCollectionHealthAsync(_server.ServerId);
        var dataStartTask = _dataService.GetCollectionLogDataStartAsync(_server.ServerId, startUtc, endUtc);
        var logTask = _dataService.GetRecentCollectionLogAsync(_server.ServerId, startUtc, endUtc);
        /* The chart's own read (#4966): the grid's page ends at the 500th newest run, and this chart's axis spans the range. It has no
           row cap, so over a wide range on a busy store it is the read likeliest to time out, and it feeds the chart alone: wrapped as
           Lite wraps a read (SafeQueryAsync), its failure is logged and blanks the chart, where a bare one would fail the join below
           and leave both grids, the note and the caveats undrawn. */
        var durationTask = ReadOrEmptyAsync(() => _dataService.GetCollectorDurationTrendAsync(_server.ServerId, startUtc, endUtc), "Collection Health duration chart");
        var caveatsTask = _dataService.GetCollectionCaveatsAsync(_server.ServerId);
        /* #8913: the extensions this Aurora engine does not offer ride the same width as the other reads, so the gate below never waits on a read of its own. Other engines have nothing to ask. */
        var notOfferedTask = MonitoredEngineKind.IsAurora(_server.EngineKind)
            ? _dataService.GetExtensionsNotOfferedAsync(_server.ServerId)
            : Task.FromResult<System.Collections.Generic.IReadOnlyCollection<string>?>(_extensionsNotOffered);
        /* #8549: each read is booked by name (Track hands the task back unchanged), so a slow Collection Health says which read it was. */
        _ = timer?.Track("health summary read", healthTask);
        _ = timer?.Track("collection log data start read", dataStartTask);
        _ = timer?.Track("collection log read", logTask);
        _ = timer?.Track("duration trend read", durationTask);
        _ = timer?.Track("caveats read", caveatsTask);
        await AwaitReadWatchingProbeAsync(Task.WhenAll(healthTask, logTask, durationTask, caveatsTask, notOfferedTask), dataStartTask, "Collection Log");

        /* The reads are done: end the declared width here, before the data-start note below awaits its probe (#4966), so that
           await is not priced against contention that has already finished. */
        readFanOut.Release();

        _extensionsNotOffered = notOfferedTask.Result;
        /* #12027: a PostgreSQL target's stored role is one keyed row, read on its own after the width above ends, so it adds no lane to the reads priced there. */
        var roleTask = ReadPostgresRoleAsync();
        _ = timer?.Track("postgres role read", roleTask);
        _postgresIsInRecovery = await roleTask;

        ApplyEngineGate(
            healthTask.Result, _server.DisplayName, _server.EngineEdition, _server.EngineKind, _server.AwsRdsKind, _extensionsNotOffered, _server.SqlMajorVersion ?? 0,
            _server.PostgresMajorVersion ?? 0, _postgresIsInRecovery);
        await ShowCollectionHealthAsync(
            healthTask.Result, logTask.Result, durationTask.Result, caveatsTask.Result, dataStartTask, startUtc, CollectionLogTruncationBanner,
            _collectionHealthFilterMgr!.UpdateData, _collectionLogFilterMgr!.UpdateData, RenderCollectorDurationChart, ShowCollectionCaveats);

        ShowServerConnectionState();
        ShowConnectionFailures(healthTask.Result);
        /* #8549: the two reads that follow the join are store reads too, so they are named rather than counted as client work. */
        await Timed(timer, "skipped slots read", ShowSkippedCyclesAsync());
        await Timed(timer, "sweep pressure read", ShowSweepPressureAsync());
    }

    /// <summary>The PostgreSQL role the store holds for this server (<c>servers.is_in_recovery</c>), read with each Collection Health load. Null until read, for a server no connect has reported a role for, and when the read fails, which makes no claim (#12027).</summary>
    private bool? _postgresIsInRecovery;

    /// <summary>#12027: the stored role of a PostgreSQL target, which a failover changes. Null for any other engine, for a role no connect has reported, and when the read fails, so none of them makes a claim.</summary>
    private Task<bool?> ReadPostgresRoleAsync() =>
        PostgresRoleReadOverride is { } read ? read()
        : _server.IsPostgres ? _dataService.GetPostgresIsInRecoveryAsync(_server.ServerId) : Task.FromResult<bool?>(null);

    /// <summary>A test's stand-in for the stored role read, so a test sets the role a load sees; null in the product.</summary>
    internal Func<Task<bool?>>? PostgresRoleReadOverride { get; set; }

    /// <summary>
    /// #8101: one connection failure that reached several collectors in one cycle is worded once above the grid, in the display
    /// zone the rows print their instants in, rather than left as one ERROR on each of their rows with nothing to join them.
    /// Collapsed when the rows' newest errors hold no such event.
    /// </summary>
    private void ShowConnectionFailures(List<CollectorHealthRow> health)
    {
        var line = CollectionConnectionFailures.SummaryLine(
            health.Select(row => new CollectorErrorSample(row.CollectorName, row.LastErrorTime, row.LastError, row.ErrorCount)),
            utc => ViewerTimeHelper.FormatForDisplay(utc, "yyyy-MM-dd HH:mm:ss"));
        ConnectionFailureLine.Text = line ?? string.Empty;
        ConnectionFailureLine.Visibility = line is null ? Visibility.Collapsed : Visibility.Visible;
    }

    /// <summary>The web's tooltip for "Run all collectors now" while the server is unreachable (collector-run.js OFFLINE_TIP).</summary>
    internal const string OfflineRunTip = "This server is offline: the service has no connection to it, so a collector run would be skipped. Collection resumes on its own when the server is reachable again.";

    /// <summary>
    /// #7590: while the service's connect to this server has failed, the Collection Health tab says collection is waiting on the connection
    /// (since when, the last error, the next retry) and "Run all collectors now" is off with the offline tip, since a run would be skipped.
    /// The collector rows are not relabelled. A reachable server shows neither. The button's state comes from
    /// <see cref="ViewerCollectorRun.RunAllState"/>, which says a read-only seat first (#8103).
    /// </summary>
    internal void ShowServerConnectionState()
    {
        var down = _server.ConnectDownSince.HasValue;
        ServerConnectionLine.Text = down
            ? ServerHealthClassifier.WaitingOnConnectionText(_server.ConnectDownSince!.Value, _server.LastConnectError, _server.NextConnectAttemptUtc, DateTime.UtcNow)
            : string.Empty;
        ServerConnectionLine.Visibility = down ? Visibility.Visible : Visibility.Collapsed;
        ApplyButtonState(RunAllCollectorsButton, ViewerCollectorRun.RunAllState(_dataService.IsReadOnly, down, _collectorRunActive));
    }

    /// <summary>
    /// #8103: a read-only seat sees "Purge Now..." and "Run all collectors now" off from the moment the tab is built, with the reason as the
    /// tooltip of the disabled button, as Alert History's Dismiss buttons are. Called from the constructor after <c>InitializeComponent</c>.
    /// A writable seat's buttons are as the XAML draws them. The Health Summary rows' "Run now" take theirs as each is built
    /// (<see cref="RunCollectorNowButton_Initialized"/>). The click handlers' own read of the seat stays as the backstop for grants that
    /// change while the tab is open.
    /// </summary>
    private void InitializeCollectionHealthSeat()
    {
        ApplyButtonState(PurgeNowButton, ViewerCollectorRun.PurgeState(_dataService.IsReadOnly));
        ApplyButtonState(RunAllCollectorsButton, ViewerCollectorRun.RunAllState(_dataService.IsReadOnly, _server.ConnectDownSince.HasValue, _collectorRunActive));
    }

    /// <summary>
    /// #8103: a Health Summary row's "Run now" takes its seat state as the row template builds it. <c>Initialized</c> rather than <c>Loaded</c>:
    /// it fires as the button is made, before the row's first layout, so the state is on the button as soon as the row exists.
    /// </summary>
    private void RunCollectorNowButton_Initialized(object? sender, EventArgs e)
    {
        if (sender is Button button)
        {
            ApplyButtonState(button, ViewerCollectorRun.RunOneState(_dataService.IsReadOnly));
        }
    }

    private static void ApplyButtonState(Button button, (bool IsEnabled, string? ToolTip) state)
    {
        button.IsEnabled = state.IsEnabled;
        button.ToolTip = state.ToolTip;
    }

    /// <summary>
    /// #6912: marks the rows of the collectors this server's engine does not run, so the Status column reads <c>not_collected</c> and the
    /// Note column carries the engine's sentence, as <c>get_collection_health</c> lists them. What such a collector logged before the gate
    /// existed (an Amazon RDS Web or Express server's SESSION_MISSING runs for <c>attention</c>) stays in the seven-day window and bands
    /// FAILING, and a collector that does not run can never replace it. The set is <see cref="FleetEngineGatedCollectors.For"/>, the gate
    /// the status bar, the Overview card and the fleet card count with. An engine not read yet makes no claim, so those rows stand.
    /// </summary>
    internal static void ApplyEngineGate(
        List<CollectorHealthRow> health, string serverName, int engineEdition, string? engineKind, AwsRdsKind awsRdsKind,
        System.Collections.Generic.IReadOnlyCollection<string>? extensionsNotOffered = null, int sqlMajorVersion = 0, int postgresMajorVersion = 0, bool? postgresIsInRecovery = null)
    {
        var gated = FleetEngineGatedCollectors.For(engineEdition, engineKind, awsRdsKind, extensionsNotOffered, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery);
        if (gated.Count == 0)
        {
            return;
        }

        foreach (var row in health)
        {
            if (gated.Contains(row.CollectorName))
            {
                row.EngineGated = true;
                row.EngineNotCollectedMessage = CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind, row.CollectorName, awsRdsKind, extensionsNotOffered, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery);
            }
        }
    }

    /// <summary>
    /// #6384: the Sweep Pressure and Heaviest Collectors panels. Its own read after the tab has drawn, as the skipped-slot line is, so it is
    /// not one of the reads the tab's declared width counts and its failure costs these two panels alone (they say "could not be completed",
    /// which is not the all-clear); a cancellation still throws.
    /// </summary>
    private async Task ShowSweepPressureAsync()
    {
        try
        {
            /* #6912: the same gate get_collection_health leaves the gated collectors' runs out with, so the panel and the tool name the same peak collector. */
            var engineGated = FleetEngineGatedCollectors.For(_server.EngineEdition, _server.EngineKind, _server.AwsRdsKind, _extensionsNotOffered, _server.SqlMajorVersion ?? 0, _server.PostgresMajorVersion ?? 0, _postgresIsInRecovery);
            ShowSweepPressure(await _dataService.GetSweepPressureAsync(_server.ServerId, engineGated: engineGated));
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("Collection Health", $"Sweep pressure read failed: {ex.Message}");
            ShowSweepPressure(null, SweepPressurePanel.Unreadable);
        }
    }

    /// <summary>
    /// Draws both panels from the report: the roll-up lines and the heaviest-collector rows, or, when there is no report (the server has no
    /// collection log rows in the window, which the web answers as unavailable) or the read failed, the one sentence in place of the grids' rows.
    /// </summary>
    /// <param name="report">The report, or null.</param>
    /// <param name="emptyText">What to say when there is no report.</param>
    internal void ShowSweepPressure(SweepPressureReport? report, string emptyText = SweepPressurePanel.NoLogRows)
    {
        if (report is null)
        {
            SweepPressureStatsGrid.ItemsSource = null;
            HeaviestCollectorsGrid.ItemsSource = null;
            SweepPressureNoDataMessage.Text = emptyText;
            SweepPressureNoDataMessage.Visibility = Visibility.Visible;
            return;
        }

        SweepPressureStatsGrid.ItemsSource = SweepPressurePanel.StatRows(report.Pressure);
        var rows = SweepPressurePanel.GridRows(report);
        HeaviestCollectorsGrid.ItemsSource = rows;
        SweepPressureNoDataMessage.Text = SweepPressurePanel.NoTimings;
        SweepPressureNoDataMessage.Visibility = rows.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>
    /// #5735: the skipped-slot line above the Collection Health sub-tabs. Its own read after the tab has drawn, so it is not one of
    /// the reads the tab's declared width counts and its failure costs the line alone: a failed read words "could not be read"
    /// rather than the all-clear, and a cancelled one still throws.
    /// </summary>
    private async Task ShowSkippedCyclesAsync()
    {
        try
        {
            SkippedCyclesLine.Text = SkippedCycleLine.Format(await _dataService.GetSkippedCycleSummaryAsync(_server.ServerId));
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("Collection Health", $"Skipped collection slots read failed: {ex.Message}");
            SkippedCyclesLine.Text = SkippedCycleLine.Unreadable;
        }
    }

    /// <summary>
    /// What the Collection Health load does once its reads are in (#4966), in the order it does it: the two grids, then the chart and
    /// the caveats, then the Collection Log grid's "Showing since" note LAST. The note is the one step that can wait: it awaits the
    /// data-start probe (<see cref="ShowCollectionLogDataStartAsync"/>), and a probe on a slow store must not hold back a chart and a
    /// caveats list whose reads are already in. A step of its own, with the drawing handed in, so a test drives the tab's own order on
    /// real controls and a probe that never answers.
    /// </summary>
    /// <param name="health">The Health Summary rows.</param>
    /// <param name="log">The Collection Log grid's page.</param>
    /// <param name="trend">The Duration Trends chart's buckets (empty when its read failed, <see cref="ReadOrEmptyAsync{T}"/>).</param>
    /// <param name="caveats">The analysis caveats.</param>
    /// <param name="probe">The data-start probe the tab started beside its reads.</param>
    /// <param name="startUtc">The start of the range the grid just drew.</param>
    /// <param name="banner">The Collection Log grid's banner.</param>
    /// <param name="showHealth">Gives the Health Summary grid its rows.</param>
    /// <param name="showLog">Gives the Collection Log grid its page.</param>
    /// <param name="drawChart">Draws the Duration Trends chart.</param>
    /// <param name="showCaveats">Shows the caveats section.</param>
    /// <param name="warn">Takes the log source and message of a failed probe; <see cref="ViewerLogger.Warn"/> by default.</param>
    internal static async Task ShowCollectionHealthAsync(
        List<CollectorHealthRow> health, List<CollectionLogRow> log, List<CollectorDurationBucket> trend, List<CollectionCaveatRow> caveats,
        Task<DateTime?> probe, DateTime startUtc, TextBlock banner,
        Action<List<CollectorHealthRow>> showHealth, Action<List<CollectionLogRow>> showLog, Action<List<CollectorDurationBucket>> drawChart,
        Action<List<CollectionCaveatRow>> showCaveats, Action<string, string>? warn = null)
    {
        showHealth(health);
        showLog(log);
        drawChart(trend);
        showCaveats(caveats);
        await ShowCollectionLogDataStartAsync(banner, probe, startUtc, log, warn);
    }

    /// <summary>
    /// #3691 part a2: collapse the caveats section entirely when there is nothing to report — the common case
    /// (a healthy analysis pass, or a store below V141) — rather than showing an empty grid.
    /// </summary>
    private void ShowCollectionCaveats(List<CollectionCaveatRow> caveats)
    {
        CollectionCaveatsGrid.ItemsSource = caveats;
        CollectionCaveatsExpander.Visibility = caveats.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>
    /// A read whose failure costs only what it feeds, as Lite's <c>ServerTab.SafeQueryAsync</c> wraps a trend read: the failure is
    /// logged (<paramref name="warn"/> takes the log source and the message, <see cref="ViewerLogger.Warn"/> by default) and the read
    /// answers an empty list, so the part of the tab it feeds draws empty and the reads beside it in the same join still draw. A
    /// cancelled read is not a failure and still throws.
    /// </summary>
    /// <param name="read">The read, started by the call.</param>
    /// <param name="surface">The part of the tab the read feeds, for the log line.</param>
    /// <param name="warn">Takes the log source and the message.</param>
    internal static async Task<List<T>> ReadOrEmptyAsync<T>(Func<Task<List<T>>> read, string surface, Action<string, string>? warn = null)
    {
        try
        {
            return await read();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            (warn ?? ViewerLogger.Warn)(
                "ViewerServerTab",
                $"{surface}: its read failed, so it is drawn empty and the rest of the tab is not affected | {ex.GetType().Name}: {ex.Message}");
            return new List<T>();
        }
    }

    /// <summary>
    /// The Collection Log grid's "Showing since" note (#4966): the grid says where the log starts when the range reaches before it.
    /// The read keeps the newest <see cref="ViewerDataService.CollectionLogRowCap"/> runs, so a full page names its oldest run,
    /// whatever the store covers, with no slack; a page under the cap names the earlier of the probe's answer (the later of the
    /// server's first collection and the log's retention edge, never a collector's first run) and its earliest run. A step of its
    /// own so a test drives the tab's banner call on a real store.
    /// <para>A full page does not wait for the probe: its note names its oldest run whatever the probe answers
    /// (<see cref="ViewerEventDataStart.Of"/>), so a probe still running on a slow store would hold back a note that needs nothing
    /// from it. The probe is still watched, so one that fails is logged as any other (<see cref="DataStartAnswerAsync"/>).</para>
    /// </summary>
    /// <param name="banner">The grid's banner.</param>
    /// <param name="probe">The data-start probe the tab started beside its read.</param>
    /// <param name="startUtc">The start of the range the grid just drew.</param>
    /// <param name="shown">The runs the read returned.</param>
    /// <param name="warn">Takes the log source and message of a failed probe; <see cref="ViewerLogger.Warn"/> by default.</param>
    internal static Task ShowCollectionLogDataStartAsync(
        TextBlock banner, Task<DateTime?> probe, DateTime startUtc, IEnumerable<CollectionLogRow> shown, Action<string, string>? warn = null)
    {
        var shownTimes = shown.Select(r => (DateTime?)r.CollectionTime).ToList();
        if (ViewerEventDataStart.ReadHitCap(shownTimes.Count, ViewerDataService.CollectionLogRowCap))
        {
            _ = DataStartAnswerAsync(probe, "Collection Log", warn);
            probe = Task.FromResult<DateTime?>(null);
        }

        return ShowEventDataStartAsync(banner, probe, "Collection Log", startUtc, shownTimes, ViewerDataService.CollectionLogRowCap);
    }

    /// <summary>
    /// "Purge Now" (Collection Health): runs the daily retention purge on demand via the fleet-wide
    /// <c>purge_now</c> control command, after a confirm — it permanently deletes collected data older than the
    /// configured retention horizons across ALL monitored servers (the purge is fleet-wide over the shared
    /// store). A read-only viewer seat can't enqueue commands: its button is off with the reason (#8103,
    /// <see cref="InitializeCollectionHealthSeat"/>), and the seat check here is the backstop for grants that changed while the tab
    /// is open. #4825: a current service starts the purge in the background, paced, and answers
    /// at once, with the time it started; this then watches the collection log for the purge's totals
    /// (<see cref="StartPurgeWatch"/>) and reloads the tab when they turn up. "Already running" shows as it is and
    /// starts no watch. An older service still runs the purge inline and answers with its totals, which are shown,
    /// and the tab is reloaded so the grids/chart reflect the purge.
    /// </summary>
    private async void PurgeNow_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService.IsReadOnly)
        {
            MessageBox.Show(
                "Purging asks the service to run the retention purge, which it does by running a command: a " +
                "read-only viewer seat can't enqueue commands. The command is queued in the MONITORING STORE, " +
                "and the purge only ever deletes from the store, never from a monitored server. Reconnect " +
                "with a read-write store profile to purge.",
                "Read-Only Viewer", MessageBoxButton.OK, MessageBoxImage.Information);
            return;
        }

        var confirm = MessageBox.Show(
            "Run the retention purge now?\n\n" +
            "This permanently deletes collected data older than the configured retention horizons across ALL " +
            "monitored servers (the purge is fleet-wide over the shared store). It is exactly what the service " +
            "does automatically once a day. Running it now just does it immediately. This cannot be undone.",
            "Purge Now", MessageBoxButton.YesNo, MessageBoxImage.Warning);
        if (confirm != MessageBoxResult.Yes)
        {
            return;
        }

        PurgeNowButton.IsEnabled = false;
        PurgeNowIndicator.Text = "Purging...";
        try
        {
            var result = await _dataService.RequestPurgeNowAsync();
            if (result is null)
            {
                PurgeNowIndicator.Text = "The service is running the purge and has not answered yet. Check the collection log later";
            }
            else if (result.Status != ViewerDataService.StatusSucceeded)
            {
                PurgeNowIndicator.Text = $"Purge failed: {result.ResultStatus ?? "unknown error"}";
            }
            else
            {
                PurgeNowIndicator.Text = FormatPurgeSummary(result.ResultJson, out var purgeFinished);
                if (purgeFinished)
                {
                    /* An older service ran the whole purge before answering: reflect it in the grids + chart. */
                    await LoadHealthAsync();
                }
                else if (PurgeNowWatch.TryReadStartedAtUtc(result.ResultJson, out var startedAtUtc))
                {
                    /* #4825: the purge runs in the background; its totals reach the collection log when it ends. */
                    StartPurgeWatch(startedAtUtc);
                }
            }
        }
        catch (ViewerReadOnlyException)
        {
            /* Grants changed under us (the enqueue already threw). */
            PurgeNowIndicator.Text = "Read-only viewer: cannot purge";
        }
        catch (Exception ex)
        {
            PurgeNowIndicator.Text = "";
            StatusChanged?.Invoke($"purge failed: {ex.Message}");
        }
        finally
        {
            PurgeNowButton.IsEnabled = true;
        }
    }

    /* #4825: the watch on a purge the service started in the background (PurgeNowWatch). At most one runs at a
       time; the tab closing or unloading ends it. */
    private CancellationTokenSource? _purgeWatchCts;

    private const string PurgeStartedText =
        "Purge started. It runs in the background, paced; when it finishes, its totals are written to the collection log under (fleet)";

    /// <summary>
    /// Starts watching the collection log for the totals of the purge the service started at
    /// <paramref name="startedAtUtc"/>. Never two at once: a purge started while an earlier one is still being
    /// watched (the earlier one's wait for its raw-table record can outlive the purge itself) takes the indicator
    /// over, so the earlier watch is cancelled first and, having been cancelled, writes nothing more. The
    /// watch ends when the tab is closed (<see cref="DisposeCollectionHealthHelpers"/>) or unloaded
    /// (<see cref="OnPurgeWatchTabUnloaded"/>).
    /// </summary>
    private void StartPurgeWatch(DateTime startedAtUtc)
    {
        _purgeWatchCts?.Cancel();
        var cts = new CancellationTokenSource();
        _purgeWatchCts = cts;

        Unloaded -= OnPurgeWatchTabUnloaded;
        Unloaded += OnPurgeWatchTabUnloaded;

        _ = RunPurgeWatchAsync(startedAtUtc, cts);
    }

    /// <summary>
    /// Runs <see cref="PurgeNowWatch.WatchAsync"/> against the real read, delay and clock, and owns its
    /// <paramref name="cts"/>. The viewer's clock is only used for how long the watch has been going; the read's
    /// lower bound is the service's own <paramref name="startedAtUtc"/>. Nothing awaits this task, so nothing is
    /// allowed to escape it.
    /// </summary>
    private async Task RunPurgeWatchAsync(DateTime startedAtUtc, CancellationTokenSource cts)
    {
        try
        {
            await PurgeNowWatch.WatchAsync(
                startedAtUtc,
                (since, token) => _dataService.GetManualPurgeRunRecordsAsync(since, token),
                (span, token) => Task.Delay(span, token),
                () => DateTime.UtcNow,
                text => PurgeNowIndicator.Text = text,
                async () =>
                {
                    try
                    {
                        await LoadHealthAsync();
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        StatusChanged?.Invoke($"reloading Collection Health after the purge failed: {ex.Message}");
                    }
                },
                cts.Token);
        }
        catch (Exception ex)
        {
            StatusChanged?.Invoke($"watching the purge failed: {ex.Message}");
        }
        finally
        {
            if (ReferenceEquals(_purgeWatchCts, cts))
            {
                _purgeWatchCts = null;
            }

            cts.Dispose();
        }
    }

    /// <summary>
    /// The tab left the visual tree (another server's tab was selected, or it was closed): stop watching. The
    /// indicator goes back to the plain "started" line, which stays true wherever the run has got to.
    /// </summary>
    private void OnPurgeWatchTabUnloaded(object sender, RoutedEventArgs e)
    {
        if (_purgeWatchCts is null)
        {
            return;
        }

        _purgeWatchCts.Cancel();
        PurgeNowIndicator.Text = PurgeStartedText;
    }

    /// <summary>
    /// Formats the <c>purge_now</c> result_json into the one-line summary the indicator shows. #4825: a current
    /// service answers <c>{ started: true }</c> (the purge is running in the background, so
    /// <paramref name="purgeFinished"/> is false) or <c>{ started: false, alreadyRunning: true }</c>; an older
    /// service answers the totals, <c>{ tablesPurged, rowsPurged, ... }</c>, once the purge is done. Degrades to a
    /// plain "Purge complete" if the JSON is missing/unparseable.
    /// </summary>
    internal static string FormatPurgeSummary(string? resultJson, out bool purgeFinished)
    {
        purgeFinished = true;
        if (string.IsNullOrWhiteSpace(resultJson))
        {
            return "Purge complete";
        }

        try
        {
            using var doc = JsonDocument.Parse(resultJson);
            var root = doc.RootElement;
            if (root.TryGetProperty("alreadyRunning", out var running) && running.ValueKind == JsonValueKind.True)
            {
                purgeFinished = false;
                return "A purge is already running in the background; nothing new was started";
            }

            if (root.TryGetProperty("started", out var started) && started.ValueKind == JsonValueKind.True)
            {
                purgeFinished = false;
                return PurgeStartedText;
            }

            var tables = root.TryGetProperty("tablesPurged", out var t) && t.TryGetInt32(out var ti) ? ti : 0;
            var rows = root.TryGetProperty("rowsPurged", out var r) && r.TryGetInt32(out var ri) ? ri : 0;
            return $"Purged {CountText.Plural(rows, "row/chunk", "rows/chunks")} across {CountText.Plural(tables, "table")}";
        }
        catch (JsonException)
        {
            return "Purge complete";
        }
    }

    /// <summary>True while a Collection Health run is going: one at a time on this tab, so the buttons and a second click ignore each other.</summary>
    private bool _collectorRunActive;

    /// <summary>"Run all collectors now" (#6382): every enabled collector for this server, once, now. The web's #5941 button.</summary>
    private async void RunAllCollectors_Click(object sender, RoutedEventArgs e) => await RunCollectorsNowAsync(null);

    /// <summary>The Health Summary row's "Run now" (#6382): that one collector, once, now, even when it is disabled.</summary>
    private async void RunCollectorNow_Click(object sender, RoutedEventArgs e)
    {
        if (sender is Button { DataContext: CollectorHealthRow row } && !string.IsNullOrEmpty(row.CollectorName))
        {
            await RunCollectorsNowAsync(new[] { row.CollectorName });
        }
    }

    /// <summary>
    /// Sends the <c>snapshot_now</c> command for this server (<see cref="ViewerDataService.RequestCollectorRunAsync"/>), the command
    /// the Active Queries "Latest Snapshot" button and the web's run route send, and says the web's words about the result
    /// (<see cref="ViewerCollectorRun"/>). A finished run reloads the tab so its grids show the new rows. A read-only seat cannot send
    /// commands: its buttons are off with the reason (#8103), and the seat check here, which says so on the status line, is the backstop
    /// for grants that changed while the tab is open.
    /// </summary>
    private async Task RunCollectorsNowAsync(IReadOnlyList<string>? collectors)
    {
        if (_collectorRunActive)
        {
            return;
        }

        if (_dataService.IsReadOnly)
        {
            ShowCollectorRunStatus(ViewerCollectorRun.ReadOnlyText);
            return;
        }

        if (_server.ConnectDownSince.HasValue)
        {
            ShowCollectorRunStatus(OfflineRunTip);
            return;
        }

        _collectorRunActive = true;
        RunAllCollectorsButton.IsEnabled = false;
        ShowCollectorRunStatus(ViewerCollectorRun.RunningText(collectors));
        try
        {
            var result = await _dataService.RequestCollectorRunAsync(_server.ServerId, collectors);
            ShowCollectorRunStatus(ViewerCollectorRun.Describe(result, out var succeeded));
            if (succeeded)
            {
                await LoadHealthAsync();
            }
        }
        catch (ViewerReadOnlyException)
        {
            /* Grants changed under us (the enqueue already threw). */
            ShowCollectorRunStatus(ViewerCollectorRun.ReadOnlyText);
        }
        catch (Exception ex)
        {
            ShowCollectorRunStatus("Not run: " + ex.Message);
        }
        finally
        {
            _collectorRunActive = false;
            ApplyButtonState(RunAllCollectorsButton, ViewerCollectorRun.RunAllState(_dataService.IsReadOnly, _server.ConnectDownSince.HasValue, runActive: false));
        }
    }

    private void ShowCollectorRunStatus(string text)
    {
        CollectorRunIndicator.Text = text;
        CollectorRunIndicator.Visibility = text.Length == 0 ? Visibility.Collapsed : Visibility.Visible;
    }

    /// <summary>
    /// Double-click a Health Summary row to open that collector's full collection history. Copied from
    /// Lite's <c>CollectionHealthGrid_MouseDoubleClick</c>, repointed to the viewer's CollectionLogWindow.
    /// A double-click that lands on the row's "Run now" button (#6382) is two clicks on that button, not a drill.
    /// </summary>
    private void CollectionHealthGrid_MouseDoubleClick(object sender, MouseButtonEventArgs e)
    {
        for (var node = e.OriginalSource as DependencyObject; node is not null && node != CollectionHealthGrid; node = System.Windows.Media.VisualTreeHelper.GetParent(node))
        {
            if (node is Button)
            {
                return;
            }
        }

        if (!DataGridRowHit.IsOnRow(e.OriginalSource) || CollectionHealthGrid.SelectedItem is not CollectorHealthRow item) return;

        var window = new CollectionLogWindow(_dataService, _server.ServerId, item.CollectorName)
        {
            Owner = Window.GetWindow(this)
        };
        window.ShowDialog();
    }

    /// <summary>
    /// Per-collector success-duration lines over the window. Copied from Lite's
    /// <c>UpdateCollectorDurationChart</c>: one line per collector (SUCCESS runs with a duration, needing
    /// at least two points), cycling the shared palette. Two changes. The time axis: every point's X
    /// is the naive-UTC instant itself, drawn in <see cref="ViewerTimeHelper.CurrentDisplayZone"/> (Lite
    /// shifts by its per-server UtcOffsetMinutes) — and line polish uses the shared <see cref="ChartStyle.StyleScatter"/>.
    /// And the feed (#4966): the buckets of <see cref="ViewerDataService.GetCollectorDurationTrendAsync"/> over the whole range,
    /// not the Collection Log grid's page of the newest runs, so the lines reach across the axis the range pins. A point is a
    /// bucket and draws its MAXIMUM, so a slow run still shows however wide the bucket is (a minute for 24 hours, ten for 7 days);
    /// a point's hover names the collector, that maximum and the bucket's start, and a fourth line says how many runs the maximum
    /// is the slowest of and what the bucket's average took (<see cref="CollectorDurationSeries.DetailsByX"/>, the words Lite's chart
    /// uses). The lines are drawn by <see cref="PlotCollectorDurationSeries"/>.
    /// </summary>
    private void RenderCollectorDurationChart(List<CollectorDurationBucket> data)
    {
        ClearChart(CollectorDurationChart);
        ApplyTheme(CollectorDurationChart);

        /* The old lines are off the plot: drop them from the hover as well, or an empty range would still tooltip their points. */
        _collectorDurationHover?.Clear();

        /* Pin the X axis to the toolbar's settable window (the same idiom as the wait / tempdb-size charts)
           rather than AutoScale()'ing to the data — an AutoScale fits X to the data plus ScottPlot's ~10%
           side margins, which reads as symmetric dead space. This is the one chart the #1483/#1484/#1487
           window-pin campaign missed. The store is naive-UTC and the chart plots it as is; the labels are drawn in ViewerTimeHelper.CurrentDisplayZone. */
        var (startUtc, endUtc) = GetWindowUtc();
        var rangeStart = startUtc.ToOADate();
        var rangeEnd = endUtc.ToOADate();

        if (data.Count == 0)
        {
            CollectorDurationChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            CollectorDurationChart.Plot.Axes.SetLimitsX(ChartXStart(CollectorDurationChart.Plot, rangeStart, rangeEnd), rangeEnd);
            ReapplyAxisColors(CollectorDurationChart);
            CollectorDurationChart.Refresh();
            return;
        }

        /* Group by collector, plot each as a separate series: its bucket maxima, in collector then time order. */
        PlotCollectorDurationSeries(CollectorDurationChart, _collectorDurationHover, CollectorDurationSeries.Build(data));

        CollectorDurationChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
        ReapplyAxisColors(CollectorDurationChart);
        CollectorDurationChart.Plot.YLabel("ms");
        CollectorDurationChart.Plot.Axes.AutoScaleY();
        CollectorDurationChart.Plot.Axes.SetLimitsX(ChartXStart(CollectorDurationChart.Plot, rangeStart, rangeEnd), rangeEnd);
        ShowChartLegend(CollectorDurationChart);
        CollectorDurationChart.Refresh();
    }

    /// <summary>
    /// Draws the series on <paramref name="chart"/> (the lines only: the axes, the legend and the refresh stay with the render) and
    /// registers each with <paramref name="hover"/> when there is one, with the line that says what stands behind each point
    /// (<see cref="CollectorDurationSeries.DetailsByX"/>, #4966). The details are keyed by X because the line breaks at every collection
    /// gap by inserting a point of its own, so a hover counted by position would say the next bucket's runs after the first break.
    /// <c>internal static</c> so the tests draw the real lines on a real chart and ask the hover what it says.
    /// </summary>
    /// <param name="chart">The Duration Trends chart.</param>
    /// <param name="hover">The chart's hover helper; null draws the lines without a hover.</param>
    /// <param name="series">The lines, one per collector, in collector order (which sets the palette).</param>
    internal static void PlotCollectorDurationSeries(ScottPlot.WPF.WpfPlot chart, ChartHoverHelper? hover, IReadOnlyList<CollectorDurationSeries> series)
    {
        int colorIdx = 0;
        /* #8644: a collector with two or three buckets has no cadence of its own to judge a gap by, so it drew a straight line across
           hours in which nothing was collected. The spans where no collector drew a bucket break every line, as the others do. */
        var outages = TimeSeriesGaps.OutagesAcross(series.Select(s => s.Times));
        foreach (var line in series)
        {
            var (gapXs, gapYs) = TimeSeriesGaps.BreakAtGaps(line.Times, line.MaxMs, outages);
            var scatter = chart.Plot.Add.Scatter(gapXs, gapYs);
            scatter.LegendText = line.Collector;
            scatter.Color = ScottPlot.Color.FromHex(SeriesColors[colorIdx % SeriesColors.Length]);
            ChartStyle.StyleScatter(scatter);
            hover?.Add(scatter, line.Collector, line.DetailsByX());
            colorIdx++;
        }
    }

    /// <summary>Tears down the Duration Trends hover helper and ends any purge watch. Forwarded to from the tab's single Dispose().</summary>
    private void DisposeCollectionHealthHelpers()
    {
        _collectorDurationHover?.Dispose();

        /* #4825: a closed tab must not keep polling. RunPurgeWatchAsync disposes the source when the watch ends. */
        Unloaded -= OnPurgeWatchTabUnloaded;
        _purgeWatchCts?.Cancel();
    }
}
