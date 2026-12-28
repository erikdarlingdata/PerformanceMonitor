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
/// The Collection Health inner tab, a copy of Lite's three-sub-tab surface with reads on Postgres. The chart plots each point at its
/// naive-UTC instant and labels it in <see cref="ViewerTimeHelper.CurrentDisplayZone"/> where Lite shifts by <c>UtcOffsetMinutes</c>.
/// Duration Trends draws from its own bucketed read over the whole range, not the grid's newest-500 page (#4966).
/// </summary>
public partial class ViewerServerTab
{
    private ChartHoverHelper? _collectorDurationHover;

    /// <summary>#13585: the rows the last load listed for collectors with a run time and no run in the window.</summary>
    private List<CollectorHealthRow> _noRunRows = [];

    /// <summary>
    /// Applies the shared chrome to the Duration Trends chart and wires its hover, before its first load so it does not flash white.
    /// </summary>
    private void InitializeCollectionHealthChart()
    {
        ApplyTheme(CollectorDurationChart);
        CollectorDurationChart.Refresh();
        _collectorDurationHover = new ChartHoverHelper(CollectorDurationChart, "ms", displayZone: ViewerTimeHelper.CurrentDisplayZone);
    }

    /// <summary>
    /// Collection Health load: the 7-day health aggregate, the collection log and the Duration Trends buckets (#4966) read
    /// concurrently, each grid through its filter manager's UpdateData so column filters survive. The chart's read is wrapped
    /// (<see cref="ReadOrNullAsync{T}"/>) so its failure costs the chart only, which then says so. What draws, and in which order, is
    /// <see cref="ShowCollectionHealthAsync"/>.
    /// </summary>
    private async Task LoadHealthAsync(ViewerLoadTimer? timer = null)
    {
        /* Health Summary stays Lite's fixed 7-day per-collector rollup (its staleness banding needs a
           stable horizon regardless of the toolbar window). The Collection Log + Duration Trends honor the
           settable window EXACTLY — a preset or a custom From/To — via GetWindowUtc(), matching the Wait
           Stats / Blocking tabs (the old GetWindowHoursBack() rounded a custom range to a now-relative span). */
        var (startUtc, endUtc) = GetWindowUtc();
        /* #13502: a finished collector run or purge reloads beside the tab's own refresh, so the older load stops after each read. */
        var gen = _loads.Claim(nameof(LoadHealthAsync));
        using var readFanOut = ViewerReadFanOut.Of(6);
        var healthTask = _dataService.GetCollectionHealthAsync(_server.ServerId);
        var dataStartTask = _dataService.GetCollectionLogDataStartAsync(_server.ServerId, startUtc, endUtc);
        var logTask = _dataService.GetRecentCollectionLogAsync(_server.ServerId, startUtc, endUtc);
        /* The chart's own read (#4966): the grid's page ends at the 500th newest run, and this chart's axis spans the range. It has no
           row cap, so over a wide range on a busy store it is the read likeliest to time out. It feeds the chart alone, so its failure
           is logged and said on the chart. */
        var durationTask = ReadOrNullAsync(() => _dataService.GetCollectorDurationTrendAsync(_server.ServerId, startUtc, endUtc), "Collection Health duration chart");
        var caveatsTask = ExplainOrAsync<List<CollectionCaveatRow>?>(_dataService.GetCollectionCaveatsAsync(_server.ServerId)!, null, "Collection Health analysis caveats");
        /* #8913: the extensions this Aurora engine does not offer ride the same width as the other reads, so the gate below never waits on a read of its own. Other engines have nothing to ask. */
        var notOfferedTask = MonitoredEngineKind.IsAurora(_server.EngineKind)
            ? ExplainOrAsync(_dataService.GetExtensionsNotOfferedAsync(_server.ServerId), _extensionsNotOffered, "Extensions not offered")
            : Task.FromResult<System.Collections.Generic.IReadOnlyCollection<string>?>(_extensionsNotOffered);
        /* #8549: each read is booked by name (Track hands the task back unchanged), so a slow Collection Health says which read it was. */
        _ = timer?.Track("health summary read", healthTask);
        _ = timer?.Track("collection log data start read", dataStartTask);
        _ = timer?.Track("collection log read", logTask);
        _ = timer?.Track("duration trend read", durationTask);
        _ = timer?.Track("caveats read", caveatsTask);
        await LoadParts.SettleAsync(AwaitReadWatchingProbeAsync(Task.WhenAll(healthTask, logTask, durationTask, caveatsTask, notOfferedTask), dataStartTask, "Collection Log"));

        /* The reads are done: end the declared width here, before the data-start note below awaits its probe (#4966), so that
           await is not priced against contention that has already finished. */
        readFanOut.Release();

        if (_loads.Superseded(nameof(LoadHealthAsync), gen))
        {
            return;
        }

        _extensionsNotOffered = notOfferedTask.Result;
        /* #12027: a PostgreSQL target's stored role is one keyed row, read on its own after the width above ends, so it adds no lane to the reads priced there. */
        var roleTask = ReadPostgresGateFactsAsync();
        _ = timer?.Track("postgres role read", roleTask);
        var role = await roleTask;
        if (_loads.Superseded(nameof(LoadHealthAsync), gen))
        {
            return;
        }

        (_postgresIsInRecovery, _collectorAddresses) = role;
        var parts = new LoadParts(this, timer, "Collection Health");
        var health = parts.Answered(healthTask, "health summary read", CollectionHealthGrid) ? healthTask.Result : null;
        var log = parts.Answered(logTask, "collection log read", CollectionLogGrid, CollectionLogTruncationBanner) ? logTask.Result : null;
        if (health is not null)
        {
            ApplyEngineGate(
                health, _server.DisplayName, _server.EngineEdition, _server.EngineKind, _server.AwsRdsKind, _extensionsNotOffered, _server.SqlMajorVersion ?? 0,
                _server.PostgresMajorVersion ?? 0, _postgresIsInRecovery, _collectorAddresses);
            /* #13585: the last load's rows with no run stay until the run time read below replaces them, so they do not blink. */
            health.AddRange(_noRunRows.Where(r => health.All(h => h.CollectorName != r.CollectorName)).ToList());
        }

        /* ReadOrNullAsync lets a cancelled read through, and one of a load that still runs is a timeout: the chart says it failed. */
        await ShowCollectionHealthAsync(
            health, log, durationTask.IsCompletedSuccessfully ? durationTask.Result : null, caveatsTask.Result, dataStartTask, startUtc, CollectionLogTruncationBanner,
            _collectionHealthFilterMgr!.UpdateData, _collectionLogFilterMgr!.UpdateData, RenderCollectorDurationChart, ShowCollectionCaveats,
            superseded: () => _loads.Superseded(nameof(LoadHealthAsync), gen));
        if (_loads.Superseded(nameof(LoadHealthAsync), gen))
        {
            return;
        }

        /* A failed health read knows no connection failures, so the earlier line goes. */
        ShowConnectionFailures(health ?? []);
        parts.Finish();
        ShowServerConnectionState();
        AskAlertReadsOnce();
        if (health is not null)
        {
            CollapseEmptyCollectorColumns(health, runTimesRead: false);
            /* #12805: the columns the grid shows beside its first rows, read once those are drawn. A failed read leaves them blank. */
            await Timed(timer, "collector cost read", _dataService.ApplyCollectorCostAsync(_server.ServerId, health));
            await Timed(timer, "collector run time read", _dataService.ApplyCollectorRunTimesAsync(_server.ServerId, health));
            if (_loads.Superseded(nameof(LoadHealthAsync), gen))
            {
                return;
            }

            _noRunRows = health.Where(r => r.NoRunInWindow).ToList();
            _collectionHealthFilterMgr!.UpdateData(health);
            CollapseEmptyCollectorColumns(health, runTimesRead: true);
        }

        /* #8549: the two reads that follow the join are store reads too, so they are named rather than counted as client work. */
        await Timed(timer, "skipped slots read", ShowSkippedCyclesAsync(gen));
        await Timed(timer, "sweep pressure read", ShowSweepPressureAsync(gen));
    }

    /// <summary>#12805: Run at, Next run, Run time, Recovered and Read source are hidden while no row fills them, as the web's <c>hideWhenEmpty</c> columns are.
    /// Before the run times are read, their columns keep the last refresh's state, so they do not blink on every refresh.</summary>
    private void CollapseEmptyCollectorColumns(IReadOnlyCollection<CollectorHealthRow> rows, bool runTimesRead)
    {
        if (runTimesRead)
        {
            CollectorRunAtColumn.Visibility = rows.Any(r => r.RunAt is not null) ? Visibility.Visible : Visibility.Collapsed;
            CollectorNextRunColumn.Visibility = rows.Any(r => r.NextRunUtc is not null) ? Visibility.Visible : Visibility.Collapsed;
            CollectorRunTimeNoteColumn.Visibility = rows.Any(r => r.SkippedDayNote is not null) ? Visibility.Visible : Visibility.Collapsed;
        }

        CollectorRecoveredColumn.Visibility = rows.Any(r => !string.IsNullOrEmpty(r.RecoveredNote)) ? Visibility.Visible : Visibility.Collapsed;
        CollectorReadSourceColumn.Visibility = rows.Any(r => !string.IsNullOrEmpty(r.ReadSource)) ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>The PostgreSQL role the store holds for this server (<c>servers.is_in_recovery</c>), read with each Collection Health load. Null until read, for a server no connect has reported a role for, and when the read fails, which makes no claim (#12027).</summary>
    private bool? _postgresIsInRecovery;

    /// <summary>The optional addresses the store holds for this server (#12875), read with the role. Null until read and when the read fails, which makes no claim.</summary>
    private CollectorAddresses? _collectorAddresses;

    /// <summary>#12027: the stored role and addresses, which a failover or a settings edit changes. The role is null on SQL Server, for a role no connect has reported, and when the read fails, so none of them makes a claim.</summary>
    private async Task<(bool? IsInRecovery, CollectorAddresses? Addresses)> ReadPostgresGateFactsAsync() =>
        PostgresRoleReadOverride is { } read ? (await read(), null)
        : await _dataService.GetPostgresGateFactsAsync(_server.ServerId);

    /// <summary>A test's stand-in for the stored role read, so a test sets the role a load sees; null in the product.</summary>
    internal Func<Task<bool?>>? PostgresRoleReadOverride { get; set; }

    /// <summary>
    /// #8101: one connection failure that hit several collectors in a cycle is worded once above the grid, in the display zone.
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
    internal const string OfflineRunTip = "This server is offline, so collector runs are skipped until it is reachable again.";

    /// <summary>
    /// #7590: while the service's connect to this server has failed, the tab says collection is waiting on the connection and
    /// "Run all collectors now" is off with the offline tip. A reachable server shows neither. The button's state comes from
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
    /// #8103: a read-only seat sees "Purge Now..." and "Run all collectors now" off from construction, with the reason as the
    /// tooltip. The Health Summary rows' "Run now" take theirs in <see cref="RunCollectorNowButton_Initialized"/>. The click
    /// handlers' seat check stays as the backstop for grants that change while the tab is open.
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
    /// #6912: marks the rows of collectors this engine does not run as <c>not_collected</c> with the engine's note, as
    /// <c>get_collection_health</c> lists them. Their old runs (an Amazon RDS Web or Express server's SESSION_MISSING for
    /// <c>attention</c>) stay in the window and band FAILING, and a collector that does not run never replaces them. The set is
    /// <see cref="FleetEngineGatedCollectors.For"/>. An engine not read yet makes no claim.
    /// </summary>
    internal static void ApplyEngineGate(
        List<CollectorHealthRow> health, string serverName, int engineEdition, string? engineKind, AwsRdsKind awsRdsKind,
        System.Collections.Generic.IReadOnlyCollection<string>? extensionsNotOffered = null, int sqlMajorVersion = 0, int postgresMajorVersion = 0, bool? postgresIsInRecovery = null,
        CollectorAddresses? addresses = null)
    {
        var gated = FleetEngineGatedCollectors.For(engineEdition, engineKind, awsRdsKind, extensionsNotOffered, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery, addresses);
        if (gated.Count == 0)
        {
            return;
        }

        foreach (var row in health)
        {
            if (gated.Contains(row.CollectorName))
            {
                row.EngineGated = true;
                row.EngineNotCollectedMessage = GooglePostgresCloudGap.Message(serverName, engineKind, row.CollectorName)
                    ?? CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind, row.CollectorName, awsRdsKind, extensionsNotOffered, sqlMajorVersion, postgresMajorVersion, postgresIsInRecovery)
                    ?? CollectorAddresses.MissingMessage(serverName, engineKind, row.CollectorName, addresses);
            }
        }
    }

    /// <summary>
    /// #6384: the Sweep Pressure and Heaviest Collectors panels. Its own read after the tab has drawn, so its failure costs
    /// these two panels alone (they say "could not be completed", not the all-clear). A cancellation still throws.
    /// </summary>
    private async Task ShowSweepPressureAsync(int gen)
    {
        try
        {
            /* #6912: the same gate get_collection_health leaves the gated collectors' runs out with, so the panel and the tool name the same peak collector. */
            var engineGated = FleetEngineGatedCollectors.For(_server.EngineEdition, _server.EngineKind, _server.AwsRdsKind, _extensionsNotOffered, _server.SqlMajorVersion ?? 0, _server.PostgresMajorVersion ?? 0, _postgresIsInRecovery, _collectorAddresses);
            var report = await _dataService.GetSweepPressureAsync(_server.ServerId, engineGated: engineGated);
            if (!_loads.Superseded(nameof(LoadHealthAsync), gen)) ShowSweepPressure(report);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("Collection Health", $"Sweep pressure read failed: {ex.Message}");
            if (!_loads.Superseded(nameof(LoadHealthAsync), gen)) ShowSweepPressure(null, SweepPressurePanel.Unreadable);
        }
    }

    /// <summary>
    /// Draws both panels from the report, or one sentence in place of the rows when there is no report or the read failed.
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
        var rows = SweepPressurePanel.GridRows(report.Heaviest);
        HeaviestCollectorsGrid.ItemsSource = rows;
        SweepPressureNoDataMessage.Text = SweepPressurePanel.NoTimings;
        SweepPressureNoDataMessage.Visibility = rows.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>
    /// #5735: the skipped-slot line above the sub-tabs. Its own read after the tab has drawn, so its failure costs the line alone
    /// ("could not be read", not the all-clear). A cancellation still throws.
    /// </summary>
    private async Task ShowSkippedCyclesAsync(int gen)
    {
        try
        {
            var summary = await _dataService.GetSkippedCycleSummaryAsync(_server.ServerId);
            if (!_loads.Superseded(nameof(LoadHealthAsync), gen)) SkippedCyclesLine.Text = SkippedCycleLine.Format(summary);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("Collection Health", $"Skipped collection slots read failed: {ex.Message}");
            if (!_loads.Superseded(nameof(LoadHealthAsync), gen)) SkippedCyclesLine.Text = SkippedCycleLine.Unreadable;
        }
    }

    /// <summary>
    /// Draws the reads (#4966): grids, chart and caveats, then the "Showing since" note LAST, since it awaits the data-start
    /// probe. The drawing is handed in so a test can drive the order.
    /// </summary>
    /// <param name="health">The Health Summary rows (null when their read failed: the grid is not filled).</param>
    /// <param name="log">The Collection Log grid's page (null when its read failed: neither the grid nor the banner is filled).</param>
    /// <param name="trend">The Duration Trends buckets (null when its read failed).</param>
    /// <param name="caveats">The analysis caveats, null when their read failed.</param>
    /// <param name="probe">The data-start probe.</param>
    /// <param name="startUtc">The start of the range the grid drew.</param>
    /// <param name="banner">The Collection Log grid's banner.</param>
    /// <param name="showHealth">Fills the Health Summary grid.</param>
    /// <param name="showLog">Fills the Collection Log grid.</param>
    /// <param name="drawChart">Draws the Duration Trends chart.</param>
    /// <param name="showCaveats">Shows the caveats section.</param>
    /// <param name="warn">Takes a failed probe's log source and message; <see cref="ViewerLogger.Warn"/> by default.</param>
    /// <param name="superseded">True once a newer load began, whose banner then stays.</param>
    internal static async Task ShowCollectionHealthAsync(
        List<CollectorHealthRow>? health, List<CollectionLogRow>? log, List<CollectorDurationBucket>? trend, List<CollectionCaveatRow>? caveats,
        Task<DateTime?> probe, DateTime startUtc, TextBlock banner,
        Action<List<CollectorHealthRow>> showHealth, Action<List<CollectionLogRow>> showLog, Action<List<CollectorDurationBucket>?> drawChart,
        Action<List<CollectionCaveatRow>?> showCaveats, Action<string, string>? warn = null, Func<bool>? superseded = null)
    {
        if (health is not null)
        {
            showHealth(health);
        }

        if (log is not null)
        {
            showLog(log);
        }

        drawChart(trend);
        showCaveats(caveats);
        if (log is not null)
        {
            await ShowCollectionLogDataStartAsync(banner, probe, startUtc, log, warn, superseded);
        }
    }

    /// <summary>
    /// #3691 part a2: collapse the caveats section entirely when there is nothing to report — the common case
    /// (a healthy analysis pass, or a store below V141) — rather than showing an empty grid.
    /// </summary>
    private void ShowCollectionCaveats(List<CollectionCaveatRow>? caveats) =>
        ShowCaveats(CollectionCaveatsExpander, CollectionCaveatsGrid, caveats);

    /// <summary>Fills one caveats section. A failed read (null) shows the section with no grid and says so (#13660).</summary>
    internal static void ShowCaveats(System.Windows.Controls.Expander section, System.Windows.Controls.DataGrid grid, List<CollectionCaveatRow>? caveats)
    {
        grid.ItemsSource = caveats;
        grid.Visibility = caveats is null ? Visibility.Collapsed : Visibility.Visible;
        section.Header = caveats is null ? "Not known whether analysis missed any data: the read failed" : "Analysis could not read these data families";
        section.Visibility = caveats is null || caveats.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>A started read that only explains the rows: its failure is logged and gives <paramref name="notKnown"/> (#13660).</summary>
    internal static Task<T> ExplainOrAsync<T>(Task<T> read, T notKnown, string what, Action<string, string>? warn = null) =>
        ExplainingRead.OrElseAsync(
            _ => read, notKnown,
            ex => (warn ?? ViewerLogger.Warn)("ViewerServerTab", $"{what}: the read failed, so it is shown as not known | {ex.GetType().Name}: {ex.Message}"),
            ViewerReadScope.Current);

    /// <summary>
    /// A failed read is logged and returns null, so the reads beside it still draw and its own surface can say that it failed (#13606).
    /// Cancellation still throws.
    /// </summary>
    /// <param name="read">The read, started by the call.</param>
    /// <param name="surface">The part of the tab the read feeds, for the log line.</param>
    /// <param name="warn">Takes the log source and the message.</param>
    internal static async Task<List<T>?> ReadOrNullAsync<T>(Func<Task<List<T>>> read, string surface, Action<string, string>? warn = null)
    {
        try
        {
            return await read();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            (warn ?? ViewerLogger.Warn)(
                "ViewerServerTab",
                $"{surface}: its read failed, so it says so and the rest of the tab is not affected | {ex.GetType().Name}: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// The Collection Log's "Showing since" note (#4966). A full page (<see cref="ViewerDataService.CollectionLogRowCap"/>)
    /// names its oldest run without waiting for the probe, which is still watched so a failure is logged. A page under the
    /// cap names the earlier of the probe's answer and its earliest run.
    /// </summary>
    /// <param name="banner">The grid's banner.</param>
    /// <param name="probe">The data-start probe.</param>
    /// <param name="startUtc">The start of the range the grid drew.</param>
    /// <param name="shown">The runs the read returned.</param>
    /// <param name="warn">Takes a failed probe's log source and message; <see cref="ViewerLogger.Warn"/> by default.</param>
    internal static async Task ShowCollectionLogDataStartAsync(
        TextBlock banner, Task<DateTime?> probe, DateTime startUtc, IEnumerable<CollectionLogRow> shown, Action<string, string>? warn = null,
        Func<bool>? superseded = null)
    {
        var shownTimes = shown.Select(r => (DateTime?)r.CollectionTime).ToList();
        if (ViewerEventDataStart.ReadHitCap(shownTimes.Count, ViewerDataService.CollectionLogRowCap))
        {
            _ = DataStartAnswerAsync(probe, "Collection Log", warn);
            probe = Task.FromResult<DateTime?>(null);
        }

        await Task.WhenAny(probe);
        if (superseded?.Invoke() == true)
        {
            return;
        }

        await ShowEventDataStartAsync(banner, probe, "Collection Log", startUtc, shownTimes, ViewerDataService.CollectionLogRowCap);
    }

    /// <summary>
    /// "Purge Now": after a confirm, <c>purge_now</c> deletes data past retention across ALL monitored servers. A read-only
    /// seat's button is off (#8103) and the check here is the backstop. #4825: a current service answers at once and the tab
    /// watches the collection log (<see cref="StartPurgeWatch"/>). "Already running" starts no watch. An older service purges
    /// inline and answers with its totals.
    /// </summary>
    private async void PurgeNow_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService.IsReadOnly)
        {
            MessageBox.Show(
                "This viewer is read-only, so it can't ask the service to purge. A purge deletes only from the monitoring store, "
                + "never from a monitored server. Reconnect with a read-write store profile.",
                "Read-Only Viewer", MessageBoxButton.OK, MessageBoxImage.Information);
            return;
        }

        var confirm = MessageBox.Show(
            "Run the retention purge now?\n\n" +
            "This permanently deletes data older than the retention settings for ALL monitored servers, " +
            "as the daily purge does. It cannot be undone.",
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
    /// Watches the collection log for the totals of the purge the service started at <paramref name="startedAtUtc"/>. A new
    /// purge cancels an earlier watch first, since that watch's wait for its raw-table record can outlive its purge. The watch ends on
    /// close (<see cref="DisposeCollectionHealthHelpers"/>) or unload (<see cref="OnPurgeWatchTabUnloaded"/>).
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
    /// Runs <see cref="PurgeNowWatch.WatchAsync"/> against the real read, delay and clock, and owns <paramref name="cts"/>.
    /// The read's lower bound is the service's <paramref name="startedAtUtc"/>. Nothing awaits this task, so nothing may escape it.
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
    /// Formats the <c>purge_now</c> result_json into the indicator's one-line summary. A current service answers
    /// <c>{ started: true }</c> (#4825, so <paramref name="purgeFinished"/> is false) or <c>{ started: false, alreadyRunning: true }</c>,
    /// an older one the totals. Missing or unparseable JSON gives "Purge complete".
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
    /// Sends the <c>snapshot_now</c> command for this server (<see cref="ViewerDataService.RequestCollectorRunAsync"/>) and says the
    /// web's words about the result (<see cref="ViewerCollectorRun"/>). A finished run reloads the tab. A read-only seat's buttons are
    /// off (#8103), and the seat check here is the backstop for grants that change while the tab is open.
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
    /// Double-click a Health Summary row to open that collector's collection history. A double-click that lands on the row's
    /// "Run now" button (#6382) is two clicks on that button, not a drill.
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
    /// One success-duration line per collector with at least two points, X in <see cref="ViewerTimeHelper.CurrentDisplayZone"/>.
    /// A point draws its bucket's MAXIMUM (#4966) so a slow run shows however wide the bucket is.
    /// </summary>
    private void RenderCollectorDurationChart(List<CollectorDurationBucket>? data)
    {
        ChartPanel.ShowUnwatched(CollectorDurationChart, null);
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

        if (data is not { Count: > 0 })
        {
            CollectorDurationChart.Plot.Axes.DateTimeTicksBottomUtc(ViewerTimeHelper.CurrentDisplayZone);
            CollectorDurationChart.Plot.Axes.SetLimitsX(ChartXStart(CollectorDurationChart.Plot, rangeStart, rangeEnd), rangeEnd);
            ReapplyAxisColors(CollectorDurationChart);
            CollectorDurationChart.Refresh();
            /* #13606: a failed read is no quiet range. */
            ChartPanel.ShowUnwatched(CollectorDurationChart, data is null ? ViewerReadFailure.Text("the collector durations") : null);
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
    /// Draws the series' lines and registers each with <paramref name="hover"/>. Details are keyed by X because the line
    /// breaks at every collection gap with a point of its own, so a hover counted by position would name the wrong bucket (#4966).
    /// </summary>
    /// <param name="chart">The Duration Trends chart.</param>
    /// <param name="hover">The chart's hover helper; null draws without a hover.</param>
    /// <param name="series">One line per collector, in collector order (which sets the palette).</param>
    internal static void PlotCollectorDurationSeries(ScottPlot.WPF.WpfPlot chart, ChartHoverHelper? hover, IReadOnlyList<CollectorDurationSeries> series)
    {
        int colorIdx = 0;
        /* #8644: a collector with two or three buckets has no cadence of its own to judge a gap by, so it drew a straight line across
           hours in which nothing was collected. The spans where no collector drew a bucket break every line, as the others do. */
        var outages = TimeSeriesGaps.OutagesAcross(series.Select(s => s.Times));
        foreach (var line in series)
        {
            var scatter = chart.Plot.Add.TimeSeries(line.Times, line.MaxMs, outages);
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
