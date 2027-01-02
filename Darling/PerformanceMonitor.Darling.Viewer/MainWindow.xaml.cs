/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Input;
using System.Windows.Media;
using System.Windows.Threading;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Darling viewer shell: the server list on the left and one top tab strip on the right with the fixed aggregate tabs (Overview and Alert History
/// span every server, Recommendations and FinOps follow the sidebar selection) plus closable per-server tabs. A double-click opens or focuses a
/// <see cref="ViewerServerTab"/>. Reads go to Postgres via <see cref="ViewerDataService"/>. Only the visible tab loads and refreshes
/// (<see cref="ViewerAppSettings.NocRefreshIntervalSeconds"/>), async.
/// </summary>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1001:Types that own disposable fields should be disposable",
    Justification = "WPF windows are never disposed by the framework; the data service is disposed in OnClosed.")]
public partial class MainWindow : Window
{
    /// <summary>
    /// The fleet auto-refresh cadence, the one operator knob (<see cref="ViewerAppSettings.NocRefreshIntervalSeconds"/>). Both fleet-scope timers use it
    /// and the live timers pick it up when Settings closes.
    /// </summary>
    private TimeSpan _refreshInterval;

    /// <summary>The viewer's connect-timeout preference, applied to the store connection string when the data
    /// service is created (see <see cref="ViewerDataService(string, int?)"/>). Seeded in the constructor.</summary>
    private readonly int _connectionTimeoutSeconds;

    private ViewerDataService? _dataService;
    private DispatcherTimer? _refreshTimer;
    private bool _storeUnavailable;

    /// <summary>True once the data service refused the store. Unlike <see cref="_storeUnavailable"/>, no later read clears it.</summary>
    private bool StoreRefused => _dataService?.StoreRefusal is not null;

    /// <summary>Cancelled when the window closes, which ends the connection attempts.</summary>
    private readonly CancellationTokenSource _closing = new();

    /// <summary>True while the message is up because the server-list reload failed: the one failure the refresh tick
    /// retries, since a later successful list read proves the store is back.</summary>
    private bool _serverListReadFailed;

    /// <summary>Single-flight guard for the tick's retry of the server-list read.</summary>
    private bool _storeRetryInFlight;
    private DispatcherTimer? _overviewTimer;
    /// <summary>#8549: the overlap guard for "refresh the tab on screen", one lane for the fleet tabs and one for the server tabs.</summary>
    private readonly ViewerRefreshLanes _refreshLanes = new();

    /// <summary>Suppresses the Recommendations server combo's SelectionChanged during initial population.</summary>
    private bool _populatingRecoServers;

    /// <summary>
    /// Open per-server tabs keyed by server id, so a double-click on an already-open server focuses its
    /// existing tab instead of opening a duplicate (Lite's dedupe-by-id rule).
    /// </summary>
    private readonly OpenServerTabRegistry<TabItem> _openServerTabs = new();

    /// <summary>The status bar's line for each top-level tab. A tab's load writes its own entry and the bar shows the selected tab's, so a
    /// read that finishes for a tab that is not on screen (the Availability Groups probe behind a hidden tab, a server tab reloading
    /// after Apply to All) does not replace the line of the tab the reader is looking at.</summary>
    private readonly Dictionary<TabItem, string> _tabStatus = new();

    /// <summary>Each open server tab's status writer, by server id, so closing the tab unsubscribes the same delegate.</summary>
    private readonly Dictionary<int, Action<string>> _serverTabStatusWriters = new();

    /// <summary>The fleet: the authoritative full server set plus the filtered subset the sidebar shows.
    /// Consumers asking "what servers exist?" must read <c>_fleet.All</c>, never the bound list — see
    /// <see cref="FleetView"/> for why reading ItemsSource back is the bug this replaces.</summary>
    private readonly FleetView _fleet = new();

    /// <summary>
    /// The viewer's per-user preferences store (a JSON file in %APPDATA%) and its in-memory copy. They are the persisted
    /// defaults that seed each new <see cref="ViewerServerTab"/>'s toolbar (time window and auto-refresh). Loaded once on startup.
    /// </summary>
    private readonly ViewerPreferencesStore _preferencesStore = new();
    private ViewerPreferences _preferences;

    /// <summary>
    /// The viewer's per-user application-settings store (Lite's settings.json twin): the MCP toggle, alert thresholds,
    /// notification options, SMTP and webhook config and the analysis knobs. One shared instance for the Settings dialog.
    /// </summary>
    private readonly ViewerAppSettingsStore _appSettingsStore = new();

    /// <summary>
    /// Settings files present at startup that could not be read at all, each with why (#2434). Reported once from <see cref="OnLoaded"/>, since a dialog
    /// from the constructor has no window. An absent file is not recorded.
    /// </summary>
    private readonly List<string> _unreadableSettingsFiles = new();

    /// <summary>
    /// The individual settings that could not be read, per file, when the rest of that file loaded (#2456). Kept apart from
    /// <see cref="_unreadableSettingsFiles"/> because one says every setting in the file reverted and the other says only these did.
    /// </summary>
    private readonly List<string> _unreadableSettingsValues = new();

    /// <summary>
    /// The system-tray icon + minimize-to-tray behavior (ported from Lite's SystemTrayService, adapted for
    /// the headless viewer). Null until <see cref="OnLoaded"/> initializes it once the store connects.
    /// </summary>
    private SystemTrayService? _trayService;

    /// <summary>
    /// Turns polled alert-history rows into non-duplicated, cooldown-gated tray toasts — the headless
    /// stand-in for Lite's in-process alert-engine toast. Primed at startup so history isn't replayed.
    /// </summary>
    private AlertToastCoordinator? _toastCoordinator;
    private bool _alertPollInFlight;

    /// <summary>
    /// The mute rules this viewer knows (#3570): the enabled, unexpired rules from its latest <c>config_mute_rules</c> read
    /// (<see cref="UpdateServerSilencedAsync"/>), plus any rule it just wrote and has not re-read. Fed to <see cref="AlertToastCoordinator.SelectToasts"/>
    /// so the tray honors a rule before the service reloads its cache. A failed read keeps the last set (#3354). UI thread only.
    /// </summary>
    private List<MuteRule> _viewerMuteRules = new();

    /// <summary>
    /// Restores the window from the tray if a sleep-/lock-driven minimize hid it (Lite #1050). Reachable now
    /// that minimize-to-tray can hide the viewer; paired with the App-startup SoftwareOnly render mode.
    /// </summary>
    private WindowResumeGuard? _resumeGuard;

    /* Live copies of the three ViewerAppSettings values the tray/toast path honors at runtime: seeded in
       the constructor and refreshed when the Settings window closes (mirroring ViewerExportSettings). */
    private bool _minimizeToTray;
    private bool _alertsEnabled;
    private int _alertCooldownMinutes;

    /* #10486: the notify floor and routing knob the service's gate applies, read with the toast knobs from the same store row, so
       the Recommendations cards say why a finding did not page without a read of their own. Null until that row has been read. */
    private PerformanceMonitor.Notifications.FindingRoutingLens? _recommendationsRoutingLens;

    /// <summary>How far back each toast poll reads alert history; the coordinator dedupes the overlap.</summary>
    private static readonly TimeSpan s_alertPollWindow = TimeSpan.FromMinutes(15);

    /// <summary>Seen-row retention (poll window + margin) so a row still inside the window is never pruned early.</summary>
    private static readonly TimeSpan s_alertSeenRetention = TimeSpan.FromMinutes(20);

    /// <summary>The Overview tile sort mode (CPU% descending default / Name): seeded from ViewerAppSettings in
    /// the constructor, persisted back on selector change, and applied by <see cref="ServerOverviewSort.Order"/>
    /// at the fleet bind site so tiles re-sort deterministically every refresh.</summary>
    private ServerOverviewSortMode _overviewSortMode;

    /// <summary>
    /// The full sorted Overview card set behind <see cref="_overviewShown"/>, which is a filtered projection of it (#2424). Consumers read
    /// this, not the bound list.
    /// </summary>
    private List<ServerSummaryItem> _overviewCards = new();
    /// <summary>#13958: the one list <c>OverviewItemsControl</c> is bound to. It is changed in place, so a card that stays on the page is not built again.</summary>
    private readonly ObservableCollection<ServerSummaryItem> _overviewShown = new();
    /* #11954: the first Overview load's clock, the cards its progressive paint last handed over, and whether a repaint of them is waiting. */
    private readonly ViewerFirstOpen _overviewFirstOpen = new();
    private IReadOnlyList<ServerSummaryItem> _overviewProgress = Array.Empty<ServerSummaryItem>();
    private bool _overviewPaintPending;
    private static readonly TimeSpan OverviewPaintInterval = TimeSpan.FromMilliseconds(300);

    /// <summary>Where the first Overview load's slow-load line goes. Null writes it to the Viewer log (a test takes it).</summary>
    internal Action<string>? OverviewSlowLoadSink { get; set; }

    /// <summary>The enabled fleet size that goes with <see cref="_overviewCards"/>. 0 until the first load's totals land.</summary>
    private int _overviewRegisteredCount;

    /* What the parts of the load that filled _overviewCards still read, and what they could not read. Empty when there is none. */
    private string _overviewStillReading = string.Empty;
    private string _overviewNotRead = string.Empty;

    /// <summary>#14125: what the fleet panel is built from without a search: the cards, totals and fleet size of ONE load, replaced together
    /// when that load's totals land. Null before the first load's totals.</summary>
    private OverviewPanel? _overviewPanel;

    private sealed record OverviewPanel(
        IReadOnlyList<ServerSummaryItem> Cards, FleetTotals? Totals, int RegisteredCount, string StillReading, string NotRead);

    /// <summary>
    /// True while the Overview grid is filtered to servers that need attention (#2424). Not persisted like <see cref="_overviewSortMode"/>: an Overview
    /// that opens with most servers hidden would look broken.
    /// </summary>
    private bool _overviewAttentionOnly;

    /// <summary>
    /// The non-secret configuration block shown on every connection or config failure (#1954), built at startup before the load from an allowlist
    /// (<see cref="ViewerConfigDiagnostics"/>), so it never carries credentials.
    /// </summary>
    private string _connectionDiagnostics = "";

    /// <summary>
    /// The effective store connection string (after #1970 certificate anchoring, what Npgsql opens), kept for the failure
    /// overlay's "Run self-test" (#1954). Null until config resolves.
    /// </summary>
    private string? _storeConnectionString;

    public MainWindow()
    {
        InitializeComponent();
        OverviewItemsControl.ItemsSource = _overviewShown;
        _windowState.Attach(this);
        /* Each fleet tab's status line is kept for that tab and shown while it is the tab on screen. */
        AlertsHistoryContent.StatusChanged += StatusWriterFor(AlertsTab);
        JobHistoryContent.StatusChanged += StatusWriterFor(JobHistoryTabItem);
        DatabaseProtectionContent.StatusChanged += StatusWriterFor(DatabaseProtectionTabItem);
        FleetSweepsContent.StatusChanged += StatusWriterFor(FleetSweepsTabItem);
        StoreHealthContent.StatusChanged += StatusWriterFor(StoreHealthTabItem);
        AgentAlertsContent.StatusChanged += StatusWriterFor(AgentAlertsTabItem);
        IdentityCapacityContent.StatusChanged += StatusWriterFor(IdentityCapacityTabItem);
        PerfCastContent.StatusChanged += StatusWriterFor(PerfCastTabItem);
        AvailabilityGroupsContent.StatusChanged += StatusWriterFor(AvailabilityGroupsTabItem);
        FinOpsContent.StatusChanged += StatusWriterFor(FinOpsTab);
        FinOpsContent.StoppedLoadDue += OnStoppedLoadDue;
        /* A rebuild of the layout hides the page for a moment, so the check waits until that has ended. */
        ((UIElement)RecommendationsTab.Content).IsVisibleChanged += (_, _) => _ = Dispatcher.InvokeAsync(OnRecommendationsShownOrHidden);
        /* #8221: a card's brushes are read from the theme when it is bound, so a theme change makes every card read them again. */
        ThemeManager.ThemeChanged += _ =>
        {
            if (_overviewCards.Count > 0)
            {
                _overviewCards.ForEach(card => card.NotifyStamped());
                ApplyOverviewCardFilter();
            }
        };
        _preferences = _preferencesStore.Load();
        NoteUnreadableSettingsFile(_preferencesStore.FilePath, _preferencesStore.LastLoadState, _preferencesStore.LastLoadProblem,
            _preferencesStore.LastLoadUnreadableMembers);
        /* The registry loads in its own field initializer, which has already run by the time the
           constructor body does, so its state is available here — and it is the one of the three worth
           surfacing most: a viewer that opens with no servers because it could not read viewer-servers.json
           looks exactly like a viewer nobody has configured yet. */
        NoteUnreadableSettingsFile(_serverStore.FilePath, _serverStore.LastLoadState, _serverStore.LastLoadProblem,
            _serverStore.LastLoadUnreadableMembers);
        /* Seed the persisted app settings the viewer honors at runtime BEFORE any tab/chart renders: the CSV
           export separator (grid exports) and the Server/Local/UTC time-display mode (every timestamp render
           routes through ViewerTimeHelper, which reads CurrentDisplayMode). UiTimeContext is deliberately left
           at its identity default — Darling charts plot the naive-UTC instant as X and hand their hover, crosshair
           and tick labels ViewerTimeHelper.CurrentDisplayZone (#4766), so those labels never take the UiTimeContext
           path, and wiring it would put a second conversion on any label that did. */
        var appSettings = _appSettingsStore.Load();
        NoteUnreadableSettingsFile(_appSettingsStore.FilePath, _appSettingsStore.LastLoadState, _appSettingsStore.LastLoadProblem,
            _appSettingsStore.LastLoadUnreadableMembers);
        ViewerExportSettings.Apply(appSettings);
        /* Seed the new-mute-rule default expiration preference so every MuteRuleEditDialog opens on it, and the
           dismiss/mute action-logging opt-in the Alerts tab honors. */
        MuteRuleEditDialog.DefaultExpiration = appSettings.MuteRuleDefaultExpiration;
        AlertsHistoryTab.LogDismissals = appSettings.LogAlertDismissals;
        /* Seed the runtime tray/toast knobs. Minimize-to-tray is genuinely viewer-local (ViewerAppSettings).
           The alerts-master and the "Tray notification cooldown" are STORE-backed (AlertSettingsRow.Enabled /
           .CooldownMinutes — the same fields the Settings window's "Enable notifications" + cooldown drive and
           the service honors); these ViewerAppSettings copies are only a pre-connect fallback, overwritten by
           RefreshAlertToastSettingsFromStoreAsync once the store connects and again on Settings close. */
        _minimizeToTray = appSettings.MinimizeToTray;
        _alertsEnabled = appSettings.AlertsEnabled;
        _alertCooldownMinutes = appSettings.AlertCooldownMinutes;
        /* Seed the connect-timeout applied to the store connection (at ViewerDataService creation, on connect)
           and the single fleet-refresh cadence both shell timers run at. */
        _connectionTimeoutSeconds = appSettings.ConnectionTimeoutSeconds;
        _refreshInterval = TimeSpan.FromSeconds(appSettings.NocRefreshIntervalSeconds);
        ApplyTimeDisplayMode(appSettings.TimeDisplayMode);
        /* Overview tile sort: seed the mode from settings and select the matching header-selector item. There is
           deliberately NO XAML default selection, so this is the only pre-load SelectedIndex assignment; the
           handler's IsLoaded guard suppresses the SelectionChanged it raises here. */
        _overviewSortMode = ServerOverviewSort.ParseMode(appSettings.OverviewSortMode);
        OverviewSortSelector.SelectedIndex = _overviewSortMode switch
        {
            ServerOverviewSortMode.Cpu => 1,
            ServerOverviewSortMode.Name => 2,
            _ => 0,
        };
        Loaded += OnLoaded;
        Closed += OnClosed;
    }

    /// <summary>
    /// Records a settings file that is present and could not be read, for the one startup report. When <c>Unreadable</c> means members were dropped (#2456),
    /// <paramref name="members"/> names them and they go on the other list, because only those settings reverted.
    /// </summary>
    private void NoteUnreadableSettingsFile(
        string filePath,
        SettingsFileState state,
        string? problem,
        IReadOnlyList<SettingsMemberProblem> members)
    {
        if (state != SettingsFileState.Unreadable)
        {
            return;
        }

        var fileName = System.IO.Path.GetFileName(filePath);

        if (members.Count > 0)
        {
            _unreadableSettingsValues.Add($"{fileName}: {string.Join(", ", members)}");
            return;
        }

        _unreadableSettingsFiles.Add($"{fileName}: {problem}");
    }

    /// <summary>
    /// One dialog, once, when a settings file fell back to defaults and is still on disk unreadable (#2434). Raised from Loaded so it has a window, and
    /// before the store connect so the connection-failure overlay does not bury it. A whole unreadable file and dropped members are separate paragraphs
    /// because they cost different settings (#2456).
    /// </summary>
    private void ReportUnreadableSettingsFiles()
    {
        if (_unreadableSettingsFiles.Count == 0 && _unreadableSettingsValues.Count == 0)
        {
            return;
        }

        var message = new System.Text.StringBuilder();

        if (_unreadableSettingsFiles.Count > 0)
        {
            message
                .Append("The viewer could not read these settings files, so the settings they hold are at ")
                .Append("their defaults for this session:\n\n")
                .AppendJoin('\n', _unreadableSettingsFiles)
                .Append("\n\n");
        }

        if (_unreadableSettingsValues.Count > 0)
        {
            message
                .Append("These individual settings could not be read and are at their defaults for this ")
                .Append("session. Everything else in their file loaded normally:\n\n")
                .AppendJoin('\n', _unreadableSettingsValues)
                .Append("\n\n");
        }

        message
            .Append("The files have been left exactly as they are. Fix the JSON and restart to get those ")
            .Append("settings back, or save from the Settings window, which copies an unreadable file ")
            .Append("aside as '.unreadable-<timestamp>' before replacing it.");

        MessageBox.Show(message.ToString(), "Settings", MessageBoxButton.OK, MessageBoxImage.Warning);
    }

    private async void OnLoaded(object sender, RoutedEventArgs e)
    {
        Loaded -= OnLoaded;

        ReportUnreadableSettingsFiles();

        /* #1954: say WHERE the config came from before trying to read it, so a missing or unparseable
           darling.json still names the file the viewer looked at and the rule that picked it. Resolving
           here (rather than inside TryLoad) also means the path we report is provably the path we load —
           the resolved path is what gets handed to TryLoad as its explicit path. */
        var configLocation = ViewerSettings.ResolveConfigLocation(ExplicitConfigPathFromArgs());
        LogDiagnostics(ViewerConfigDiagnostics.DescribeConfigLocation(configLocation));
        _connectionDiagnostics = ViewerConfigDiagnostics.BuildDetails(
            configLocation, connectionString: null, managed: false, configLocation.Directory);

        ViewerSettings? settings;
        try
        {
            settings = await Task.Run(() => ViewerSettings.TryLoad(configLocation.Path));
        }
        catch (Exception ex)
        {
            ViewerLogger.Error(ViewerConfigDiagnostics.LogSource, "darling.json could not be read", ex);
            ShowConnectionFailure($"darling.json could not be read: {ex.Message}");
            return;
        }

        if (settings is null)
        {
            ShowConnectionFailure(ViewerConfigDiagnostics.ConfigNotFoundMessage);
            return;
        }

        /* The non-secret parse summary (#1954): host, port, username, database, SSL mode, search path, the
           resolved certificate path and whether it exists, and whether the string was derived or read
           verbatim — everything but the credential. This is what separates "it read the wrong file" from
           "it read the right file and the value in it is wrong".
           Summarized from the CONFIGURED string plus darling.json's directory, so the certificate is reported
           as the operator wrote it AND as the anchor resolves it (#1970) — the same two inputs
           ViewerCertificateAnchor already used to rewrite settings.ConnectionString, so the "resolves to" line
           is the path Npgsql opens by construction, not by agreement. */
        var connectionSummary = ViewerConfigDiagnostics.DescribeConnection(
            settings.ConfiguredConnectionString, settings.Managed, configLocation.Directory);
        LogDiagnostics(connectionSummary);
        _connectionDiagnostics = ViewerConfigDiagnostics.BuildDetails(
            configLocation, settings.ConfiguredConnectionString, settings.Managed, configLocation.Directory);

        _storeConnectionString = settings.ConnectionString;

        /* A store string Npgsql cannot parse is a configuration problem to show and log here, not an exception to
           let escape this async void handler: the unhandled-exception log would write the exception's message and
           its inner exception, and Npgsql's text for a parse failure can quote part of the string. The text
           shown and logged is the formatter's. */
        if (!ViewerDataService.TryCreate(settings.ConnectionString, _connectionTimeoutSeconds, out var dataService, out var unusable))
        {
            ShowConnectionFailure(unusable);
            return;
        }

        _dataService = dataService;

        bool waited = false;
        string? blocked;
        try
        {
            blocked = await StoreConnectRetry.RunAsync(
                ct => ProbeStoreAsync(dataService, ct),
                ct => Task.Delay(StoreConnectRetry.Interval, ct),
                ex =>
                {
                    waited = true;

                    /* NOT ReadOnly (#2117): a read-only status would send the operator to fix a role when the store is down. */
                    ApplySeatState(ViewerSeatState.Unreachable);
                    ViewerLogger.Error("App", "Darling store unreachable", ex);
                    ShowConnectionFailure(ex.Message);
                    MessageRetryText.Visibility = Visibility.Visible;
                },
                _closing.Token);
        }
        catch (Exception) when (_closing.IsCancellationRequested)
        {
            return;
        }
        catch (Exception ex)
        {
            /* Reachable but the first connection failed for another reason (e.g. authentication, or the
               configured database does not exist) — show it rather than dead-ending on a blank window. */
            ApplySeatState(ViewerSeatState.Unreachable);
            ViewerLogger.Error("App", "Darling store connection failed", ex);
            ShowConnectionFailure($"Couldn't connect to the Darling store: {ex.Message}");
            return;
        }

        if (blocked is not null)
        {
            /* The store answered, so this is not Unreachable — but the seat probe never ran, so the
               field stays at "Seat: --" rather than claiming a verdict nothing measured (#2479). */
            ApplySeatState(ViewerSeatState.Unknown);
            ShowConnectionFailure(blocked);
            return;
        }

        if (waited)
        {
            ViewerLogger.Info("App", "The Darling store answered. Loading the Viewer.");
            ClearStoreUnavailable();
        }

        /* #2479 items 3+4: publish the verdict ONCE, globally, instead of letting it be discovered a
           dialog at a time. Same probe, same fail-safe — this only makes the answer visible before a
           write is attempted, which is the whole of #2400. */
        ApplySeatState(dataService.IsReadOnly ? ViewerSeatState.ReadOnly : ViewerSeatState.ReadWrite);
        await LoadAdvancedWebAccessAsync();

        /* #5366: save the store's password key the first time it is seen and say so once. A read-only connection and a
           store without a healthy key show nothing; a changed key is asked about when a password is saved. */
        var passwordKeyNotice = await ViewerPasswordKey.CheckOnConnectAsync(_dataService);
        if (passwordKeyNotice is not null)
        {
            StatusText.Text = passwordKeyNotice;
            ViewerLogger.Info("App", passwordKeyNotice);
        }

        /* #4957: measure the rollup floors in the background now that the store has answered, so the first tab that
           routes by them does not wait on the cold sort. Fire and forget: the warm never throws and changes nothing
           else when it fails. */
        _ = _dataService.WarmRollupCoverageAsync();

        /* A read-only seat cannot command the service, so "Generate now" (analyze_now) is disabled, with the read-only reason as its
           tooltip (#8576), as Collection Health's run buttons have it (#8103). */
        ApplyGenerateNowState(analyzing: false);

        /* The Alerts tab is a self-loading control (all-servers by default); give it the store and let
           it surface load/dismiss/mute outcomes on the shared status bar. */
        AlertsHistoryContent.Initialize(_dataService);
        AlertsHistoryContent.RegisteredServers = JobHistoryContent.RegisteredServers =
            () => _fleet.All.ToDictionary(s => s.ServerId, s => (s.DisplayName, s.ServerName));
        AlertsHistoryContent.FullChainOpener = FullChainOpenerFor;
        AlertsHistoryContent.DetailWindowSizeStore = new AlertDetailWindow.SettingsSizeStore(_appSettingsStore);

        /* The Job History tab is a self-loading all-servers control (retained SQL Agent job-run history);
           give it the store and surface its load outcomes on the shared status bar. */
        JobHistoryContent.Initialize(_dataService);

        /* Database Protection (#6873): a self-loading read-only control over the last backups and CHECKDB of one server. */
        DatabaseProtectionContent.Initialize(_dataService);

        /* Fleet Sweeps (#6390): a self-loading read-only control over the fleet sweep engine's record. */
        FleetSweepsContent.Initialize(_dataService);

        /* Store Health (#8787): a self-loading read-only control over the monitoring store's own tables and indexes. */
        StoreHealthContent.Initialize(_dataService);

        /* Agent Alerts (#6874): a self-loading control over the SQL Server Agent alert setup of one server; it loads on activation and its own Refresh. */
        AgentAlertsContent.Initialize(_dataService);
        /* Identity Capacity (#6875): a self-loading read-only control over the identity column capacity scans. */
        IdentityCapacityContent.Initialize(_dataService);
        PerfCastContent.Initialize(_dataService);

        /* Availability Groups (#991): a self-loading fleet-wide control. Its TabItem ships Collapsed and is
           revealed only once a load finds AG rows, so an Always-On-less fleet never carries a dead tab. */
        AvailabilityGroupsContent.Initialize(_dataService);

        /* The FinOps tab is a self-loading cross-server aggregate control with its own server selector; give
           it the store, surface its load/refresh outcomes on the shared status bar, and route its query grids'
           "View Plan" requests into the standalone Plan Viewer surface (it has no per-server plan host). */
        FinOpsContent.Initialize(_dataService, _serverStore);
        FinOpsContent.PlanRequested += OpenStoredPlanInPlanViewer;

        /* One-time import of any pre-Stage-3 viewer-servers.json definitions into the store, before the first
           list load so imported servers appear immediately. Guarded (marker + ON CONFLICT DO NOTHING) so it
           never double-seeds the service's darling.json seed nor resurrects a removed server. */
        await MigrateViewerServersAsync();

        /* One-time import of any pre-Stage-3b viewer-local operational settings (alerts, analysis, SMTP,
           Teams/Slack, MCP) into the control-plane store — only when the store section is still at defaults,
           so an operator-tuned store is never clobbered. Guarded by a marker; read-only/disconnected skip. */
        await MigrateControlPlaneSettingsAsync();

        await LoadServersAsync();

        /* --open-server <name>: deep-link straight into a server's per-server tab on startup —
           the same tab a double-click opens. Case-insensitive on the registered server name;
           an unknown name is ignored (the window still opens normally). A name that several servers
           answer to opens none of them and says so: databases on one Azure SQL Database server share
           a host name until the service first connects to each, so the first of them is not the one
           the caller meant. */
        var openServer = OpenServerNameFromArgs();
        if (openServer is not null)
        {
            /* Against the whole fleet: a deep link must open a server the current filter is hiding. */
            var choice = ViewerArgs.ChooseServerToOpen(ViewerArgs.ServersNamed(_fleet.All, openServer));
            if (choice.Open is { } toOpen)
            {
                OpenServerTab(toOpen);
            }
            else if (choice.Ambiguous.Count > 0)
            {
                StatusText.Text = $"--open-server '{openServer}' names {choice.Ambiguous.Count} servers "
                    + $"({string.Join(", ", choice.Ambiguous.Select(ViewerArgs.DescribeServer))}); none was opened.";
            }
        }

        /* --add-server (#6480): the MSI's finish page starts the viewer with it, so a new install lands on the same
           add-server dialog the empty state offers. Queued at idle priority so OnLoaded finishes (tray, timers)
           before the modal dialog's loop starts, and the window is on screen behind it. No store connection means
           no dialog (the message overlay already says why). */
        if (_dataService is not null && ViewerArgs.AddServerRequested(Environment.GetCommandLineArgs().Skip(1).ToArray()))
        {
            _ = Dispatcher.BeginInvoke(new Action(() => AddServerButton_Click(this, new RoutedEventArgs())), DispatcherPriority.ContextIdle);
        }

        /* System tray + in-app alert toasts (the ported Lite tray, adapted for headless). The tray icon lives
           for the process; restore shares the single-instance SurfaceWindow path so the tray Restore and a
           second-launch surface behave identically. Minimize-to-tray reads the live _minimizeToTray value. */
        _trayService = new SystemTrayService(this, SurfaceWindow, () => _minimizeToTray);
        _trayService.Initialize();

        /* #1050: restore the window from the tray on resume/unlock if a sleep- or lock-driven minimize hid it.
           ??= so a repeated Loaded can't double-subscribe (static SystemEvents). Shares the SurfaceWindow path. */
        _resumeGuard ??= new WindowResumeGuard(this, SurfaceWindow);

        /* Pull the store-authoritative alerts-master + toast cooldown (AlertSettingsRow) so the toast path
           honors the same "Enable notifications" + "Tray notification cooldown" the service does. */
        await RefreshAlertToastSettingsFromStoreAsync();

        /* Prime the toast watermark with the rows already present so startup doesn't replay history as a
           toast storm — only alerts that arrive after this point can toast. Best-effort: a failed prime just
           means the first poll may toast up to one card per condition in the window (bounded by the cooldown). */
        _toastCoordinator = new AlertToastCoordinator(s_alertSeenRetention);
        try
        {
            var existing = await dataService.GetAlertHistoryAsync(
                DateTime.UtcNow - s_alertPollWindow, serverId: null, limit: 500);
            _toastCoordinator.Prime(existing);

            /* Paint the per-server "needs attention" badges straight away from the same read (they are a
               state indicator, not a nudge, so — unlike the toast prime — startup SHOULD surface them),
               rather than leaving the sidebar/tabs blank until the first refresh tick ~30s later. */
            UpdateServerAttention(existing);
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("AlertToasts", $"Priming the alert-toast watermark failed: {ex.Message}");
        }

        _refreshTimer = new DispatcherTimer { Interval = _refreshInterval };
        _refreshTimer.Tick += OnRefreshTimerTick;
        _refreshTimer.Tick += OnStoreRetryTick;
        _refreshTimer.Tick += OnStoreVersionTick;
        _refreshTimer.Start();

        /* The Overview keeps its own timer so it refreshes when it is the visible tab and the aggregate timer
           skips it; both run at the one configurable fleet interval.

           "They never double-refresh the same GRID" is the whole of the claim, and it is worth stating that
           narrowly: the aggregate timer's Overview early-return is what guarantees it, and that return sits
           BELOW its freshness fan-out. So the grid was never double-refreshed while the freshness reads were,
           on every Overview cycle, until OnOverviewTimerTick stopped duplicating them. */
        _overviewTimer = new DispatcherTimer { Interval = _refreshInterval };
        _overviewTimer.Tick += OnOverviewTimerTick;
        _overviewTimer.Start();
    }

    /// <summary>
    /// One connection attempt: reach the store, check its schema version, probe the seat. Returns the message that blocks the Viewer, or null
    /// when the store is usable. Throws <see cref="ViewerStoreUnreachableException"/> when the store cannot be reached.
    /// </summary>
    private static async Task<string?> ProbeStoreAsync(ViewerDataService dataService, CancellationToken cancellationToken)
    {
        /* Finding B3: one real connect, so an unreachable store is not misread as a read-only seat. */
        await dataService.EnsureStoreReachableAsync(cancellationToken);

        /* Finding B1: the viewer never migrates a store, so an older one is refused before a read or write names a column it lacks.
           An unknown version is let in and asked again on the refresh timer. */
        if (await dataService.CheckStoreVersionAsync(DateTime.UtcNow, cancellationToken) is string refusal)
        {
            return refusal;
        }

        /* The probe fails safe to read-only. The write surfaces gate on ViewerDataService.IsReadOnly, and the write paths
           translate a live 42501 into a friendly message as a backstop. */
        await dataService.DetectReadOnlyAsync(cancellationToken);
        return null;
    }

    /// <summary>The explicit config path from the process arguments, by the shared <see cref="ViewerArgs"/> rule.</summary>
    private static string? ExplicitConfigPathFromArgs()
        => ViewerArgs.ExplicitConfigPath(Environment.GetCommandLineArgs().Skip(1).ToArray());

    /// <summary>The value following --open-server, or null when absent/dangling.</summary>
    private static string? OpenServerNameFromArgs()
        => ViewerArgs.OpenServerName(Environment.GetCommandLineArgs().Skip(1).ToArray());

    private async void OnRefreshTimerTick(object? sender, EventArgs e)
    {
        if (_storeUnavailable)
        {
            return;
        }

        /* Refresh the sidebar status dots + the status bar every cycle regardless of the visible tab, so
           freshness stays current even while a per-server tab is up.

           NOT the "cheap pair of single-query reads" this comment used to claim, which is why all four of
           these are single-flight: RefreshServerStatusAsync is a pair BY ITSELF (the freshness query, then
           UpdateCollectorHealthTextAsync's collector-health read), PollAlertsAsync is another (history, then
           UpdateServerSilencedAsync's mute rules) and SyncServerSetAsync is a third (the config list
           read's seeded check, then the list), so this fan-out is SEVEN store reads before
           RefreshVisibleAsync starts — eight on the fleets that ship with the AG tab hidden, which is most of
           them. They run TOGETHER, so each one's deadline has to cover contending with the other seven for
           the ten-connection pool rather than a solo read's — hence the declared width, on an interval an
           operator can set to 10s. The deadline bounds how long one of them holds a permit and the guards are
           what stop ticks from stacking.

           This is a fan-out without a Task.WhenAll: nothing joins these, they are simply all in flight at
           once. ViewerCommandTimeoutTests can only scan the WhenAll shape, so this site and the connect-path
           pair below are the two the width is declared on by hand.

           The scope deliberately runs to the end of the tick rather than closing after the four starts: the
           visible-tab load below begins while these are still in flight, so it really is contending with
           them, and a tab load that declares its own fan-out nests to the pool ceiling — which is the width
           the concurrent measurement actually covers. */
        using var readFanOut = ViewerReadFanOut.Of(8);

        _ = RefreshServerStatusAsync();
        _ = RefreshStoreSizeAsync();

        /* Poll alert history once, regardless of the visible tab: refresh the per-server "needs attention"
           badges (sidebar + open tabs) and surface genuinely-new rows as tray toasts. */
        _ = PollAlertsAsync();

        /* Pick up servers added or removed outside this window — another viewer, the web viewer, the MCP add
           and remove tools — regardless of the visible tab. Reloads the server list only when the registry's
           set of server ids differs from the one loaded here; an unchanged set does nothing. */
        _ = SyncServerSetAsync();

        /* Probe for Availability Groups while the tab is still hidden, so standing an AG up reveals it without
           a restart. Converge-then-stop: once revealed this does nothing and the tab refreshes through the
           normal visible-tab path, so an AG fleet does not pay for the probe twice. */
        if (AvailabilityGroupsTabItem.Visibility != Visibility.Visible)
        {
            _ = RefreshAvailabilityGroupsAsync();
        }

        /* Four tabs opt out of this timer: Recommendations refreshes on tab-activation only (matching Lite —
           analysis findings change on the service's 30-minute cadence, so an interval auto-refresh is pointless
           churn and would reset the incident expanders' state under the reader); Job History (#4229) refreshes
           on tab-activation and its own Refresh button ONLY — job history changes at job-run cadence, not every
           NocRefreshIntervalSeconds, and polling the whole fleet tab re-ran its costliest read (the per-job
           success average/max join over the window's newest 2,000 rows) for a grid that had not moved since the
           last poll; FinOps (#4227) refreshes on tab-activation, its own sub-tab switch and its own Refresh
           button ONLY — every figure on it moves hourly at the fastest (utilization) or daily (sizes, inventory,
           growth), so polling the whole aggregate tab every NocRefreshIntervalSeconds re-ran its costliest reads
           (including the raw query_stats top-consumer grids and the object-growth bounds scan) for numbers that
           had not moved since the last poll; and the Overview has its OWN timer, so this one skips it (they'd
           otherwise double-refresh the same grid). PerfCast (#11075) refreshes on tab-activation, its pickers and its
           own Refresh button ONLY: its projection is made from whole hours of up to 28 days, and a tick that lands
           while a pick's load runs would queue a second full load behind it. Every other aggregate tab still
           auto-refreshes. */
        if (ReferenceEquals(MainTabs.SelectedItem, RecommendationsTab)
            || ReferenceEquals(MainTabs.SelectedItem, JobHistoryTabItem)
            || ReferenceEquals(MainTabs.SelectedItem, DatabaseProtectionTabItem)
            || ReferenceEquals(MainTabs.SelectedItem, AgentAlertsTabItem)
            || ReferenceEquals(MainTabs.SelectedItem, FinOpsTab)
            || ReferenceEquals(MainTabs.SelectedItem, PerfCastTabItem)
            || ReferenceEquals(MainTabs.SelectedItem, OverviewTab))
        {
            return;
        }

        /* Per-server tabs now self-refresh on their own toolbar auto-refresh timer (at the user's chosen
           interval / on/off), so the global fleet-refresh timer skips them — otherwise both would fire and the
           user's interval choice wouldn't stick. */
        if (MainTabs.SelectedItem is TabItem { Content: ViewerServerTab })
        {
            return;
        }

        await RefreshVisibleAsync();
    }

    /// <summary>
    /// The refresh timer's second handler: while the full-window message is up because the server-list reload failed, retry that read so the shell comes
    /// back when the store does. Separate because <see cref="OnRefreshTimerTick"/> makes no store read while the message is up (#4648).
    /// <see cref="StoreUnavailableShell.RetryServerListOnTick"/> decides when to retry.
    /// </summary>
    private void OnStoreRetryTick(object? sender, EventArgs e)
    {
        if (StoreUnavailableShell.RetryServerListOnTick(_storeUnavailable, _serverListReadFailed, _storeRetryInFlight))
        {
            _ = RetryServerListAsync();
        }
    }

    /// <summary>The refresh timer's third handler: asks for a store version that was unknown, and refuses the store when it turns out to be older.</summary>
    private async void OnStoreVersionTick(object? sender, EventArgs e)
    {
        if (_storeUnavailable || _dataService is not { } dataService)
        {
            return;
        }

        try
        {
            if (await dataService.RecheckUnknownStoreVersionAsync(DateTime.UtcNow, _closing.Token) is string refusal)
            {
                ShowConnectionFailure(refusal);
            }
        }
        catch (OperationCanceledException)
        {
            /* The window is closing. */
        }
    }

    private async void OnOverviewTimerTick(object? sender, EventArgs e)
    {
        if (ReferenceEquals(MainTabs.SelectedItem, OverviewTab))
        {
            /* The sidebar dots are deliberately NOT refreshed here, even though they read the same freshness
               signal the Overview cards do. OnRefreshTimerTick already fans them out unconditionally, at this
               same interval, and its Overview early-return happens AFTER that fan-out — so firing them here
               too issued two concurrent freshness read-pairs per cycle whenever the Overview was the visible
               tab, which is the one tab that ships selected. The dots still track the cards: both timers are
               started back-to-back at the one interval, so the aggregate timer's fan-out lands in the same
               cycle this tick does. Re-adding the call would now be worse than redundant rather than merely
               wasteful — RefreshServerStatusAsync is single-flight, so a periodic caller's second call can
               only be dropped, and one that asked to replay would guarantee the extra pass the guard exists
               to prevent. */
            await RefreshVisibleAsync();
        }
    }

    // ── In-app alert toasts (headless poll of alert history) ─────────────────────────────

    /// <summary>
    /// Refreshes the two store-authoritative toast knobs, the alerts master (<see cref="AlertSettingsRow.Enabled"/>) and the per-condition cooldown
    /// (<see cref="AlertSettingsRow.CooldownMinutes"/>). A null row or a read failure leaves the pre-connect fallbacks.
    /// </summary>
    private async Task RefreshAlertToastSettingsFromStoreAsync()
    {
        if (_dataService is null)
        {
            return;
        }

        try
        {
            var row = await _dataService.GetAlertSettingsAsync();
            if (row is not null)
            {
                _alertsEnabled = row.Enabled;
                _alertCooldownMinutes = row.CooldownMinutes;
                _recommendationsRoutingLens = RecommendationsViewModel.RoutingLensFor(row);
            }
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("AlertToasts", $"Reading alert settings for toasts failed: {ex.Message}");
        }
    }

    /// <summary>
    /// Polls recent, non-dismissed alert history once per fleet-refresh tick and drives the per-server badges and the tray toasts off that one read.
    /// Badges refresh every poll, gated by the ack-until-worse state (<see cref="ViewerAlertStateService"/>). Toasts need notifications enabled and the
    /// tray up, with suppression in <see cref="AlertToastCoordinator"/>. Never throws.
    /// </summary>
    private async Task PollAlertsAsync()
    {
        if (_dataService is null || _toastCoordinator is null)
        {
            return;
        }

        if (_alertPollInFlight)
        {
            return;
        }

        _alertPollInFlight = true;
        try
        {
            var rows = await _dataService.GetAlertHistoryAsync(
                DateTime.UtcNow - s_alertPollWindow, serverId: null, limit: 500);
            if (StoreRefused)
            {
                return;
            }

            /* Per-server badges: always, independent of the toast master switch. */
            UpdateServerAttention(rows);

            /* The sidebar's muted-bell (#2031): same cadence, its own small read (mute rules, not history). The
               same read refreshes _viewerMuteRules for the toast filter below (#3570), so it MUST run before
               SelectToasts: a rule written from another seat, over MCP, or by this viewer's own dialogs reaches
               the tray on the poll that reads it. */
            await UpdateServerSilencedAsync();

            /* Tray toasts: only when notifications are enabled and the tray exists. The viewer's own rule set
               rides along so a snoozed/silenced condition stops toasting NOW, not after the service's reload. */
            if (_alertsEnabled && _trayService is not null)
            {
                var cooldown = TimeSpan.FromMinutes(Math.Max(0, _alertCooldownMinutes));
                foreach (var row in _toastCoordinator.SelectToasts(rows, DateTime.UtcNow, cooldown, _viewerMuteRules))
                {
                    ShowAlertToast(row);
                }
            }
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("AlertToasts", $"Alert poll failed: {ex.Message}");
        }
        finally
        {
            _alertPollInFlight = false;
        }
    }

    /// <summary>
    /// Renders one polled alert row as a tray toast: a green "resolved" card for Cleared, Resolved or Restored, otherwise a snoozable card whose Snooze
    /// writes a scoped mute rule.
    /// </summary>
    private void ShowAlertToast(ViewerAlertRow row)
    {
        if (_trayService is null)
        {
            return;
        }

        /* #8115: a resolution's stored message already opens with the server (the engine writes it that way for the delivery channels). */
        var body = ViewerToastText.WithServer(row.ServerName, row.StoredServerName, ToastBody(row));

        if (row.IsResolved)
        {
            _trayService.ShowStyledNotification(row.MetricName, body, ToastSeverity.Success);
            return;
        }

        var icon = row.IsCritical
            ? Hardcodet.Wpf.TaskbarNotification.BalloonIcon.Error
            : Hardcodet.Wpf.TaskbarNotification.BalloonIcon.Warning;

        /* Capture the identity so the snooze callback scopes the mute rule to THIS alert's server + metric. */
        /* The stored spelling, as ToMuteContext uses, so the rule matches the producer's own context. */
        var serverName = row.StoredServerName.Length > 0 ? row.StoredServerName : row.ServerName;
        var serverId = row.ServerId;
        var metricName = row.MuteMetricName;
        _trayService.ShowSnoozableNotification(
            row.MetricName, body, icon, duration => SnoozeAlertAsync(serverName, serverId, metricName, duration));
    }

    /// <summary>
    /// The toast one-liner: the first meaningful line of the stored detail (the richest summary, the analog
    /// of Lite's per-metric ShortMessage), falling back to the formatted current value.
    /// </summary>
    private static string ToastBody(ViewerAlertRow row)
    {
        /* #5642: the trailing sample-age line is not a summary; a detail text that is only that line (CPU's)
           falls through to the formatted value instead of toasting "Newest CPU sample: ...". */
        var summaryText = AlertDetailText.StripSampleAge(row.DetailText ?? string.Empty);
        if (!string.IsNullOrEmpty(summaryText))
        {
            foreach (var line in summaryText.Split('\n'))
            {
                var trimmed = line.Trim();
                if (!string.IsNullOrEmpty(trimmed))
                {
                    return trimmed;
                }
            }
        }

        return row.CurrentValueDisplay;
    }

    /// <summary>
    /// Persists a tray-toast snooze: a temporary mute rule scoped to the alert's server and metric
    /// (<see cref="ViewerDataService.BuildTraySnoozeRule"/>), written to <c>config_mute_rules</c> with the reload beacon
    /// bumped, then added to <see cref="_viewerMuteRules"/> (#3570).
    /// <para>The tray stops at once, the service's channels within <see cref="ViewerDataService.ServiceReloadTickSeconds"/>.</para>
    /// <para>A failed write is reported in the status line and a closable box (<see cref="AlertActionNotice"/>), as the next
    /// refresh replaces the status line. The local set changes only on success, so an unpersisted snooze cannot suppress toasts.</para>
    /// </summary>
    private async Task SnoozeAlertAsync(string serverName, int serverId, string metricName, TimeSpan duration)
    {
        if (_dataService is null)
        {
            return;
        }

        var rule = ViewerDataService.BuildTraySnoozeRule(serverName, metricName, duration, DateTime.UtcNow, serverId);
        var label = ViewerDataService.FormatSnoozeDuration(duration);

        try
        {
            await _dataService.InsertMuteRuleAsync(rule);
        }
        catch (Exception ex)
        {
            /* #10088: plain words in the status line, and in a box the user closes, since the toast is gone and the next refresh
               replaces the status line. */
            var text = ViewerRefreshFailure.ActionFailed("AlertToasts", $"Snooze of {metricName} on {serverName}",
                $"Could not snooze {metricName} on {serverName}, so it will keep alerting.", ex);
            OnServerTabStatusChanged(text);
            AlertActionNotice.SnoozeFailed(this, text);
            return;
        }

        _viewerMuteRules.Add(rule);
        OnServerTabStatusChanged(
            $"Snoozed {metricName} on {serverName} for {label}: tray toasts stop now; the service applies it within "
            + $"{ViewerDataService.ServiceReloadTickSeconds} s ({ViewerTimeHelper.RefreshedStamp()})");
    }

    /// <summary>
    /// Single-clicking a sidebar server syncs the Recommendations and FinOps pickers and reloads the visible tab. The syncs suppress their own
    /// SelectionChanged, so <see cref="RefreshVisibleAsync"/> loads once.
    /// </summary>
    private bool _suppressSidebarSelection;

    /// <summary>
    /// Sidebar selection. A group header is never a real selection: clicking one toggles it and the selection is restored to a server under the
    /// suppression guard.
    /// </summary>
    private async void ServerList_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_suppressSidebarSelection)
        {
            return;
        }

        if (ServerList.SelectedItem is FleetHeaderRow header)
        {
            /* The header just took the selection, so the previously-selected server is in RemovedItems. */
            var previousServerId = e.RemovedItems.OfType<FleetServerRow>().FirstOrDefault()?.Server.ServerId;
            ToggleGroup(header, previousServerId);
            return;
        }

        if (ServerList.SelectedItem is FleetServerRow row)
        {
            SyncAggregateServerSelectors(row.Server);
            await RefreshVisibleAsync();
        }
    }

    /// <summary>
    /// Points the Recommendations and FinOps pickers at the sidebar-selected server under a suppression guard
    /// (<see cref="_populatingRecoServers"/>, <see cref="FinOpsTab.SelectServer"/>), so the caller reloads the visible tab once. Matched by id.
    /// </summary>
    private void SyncAggregateServerSelectors(DarlingServer server)
    {
        if (RecommendationsServerSelector.ItemsSource is IEnumerable<DarlingServer> recoServers)
        {
            var match = recoServers.FirstOrDefault(s => s.ServerId == server.ServerId);
            if (match is not null && !ReferenceEquals(RecommendationsServerSelector.SelectedItem, match))
            {
                _populatingRecoServers = true;
                RecommendationsServerSelector.SelectedItem = match;
                _populatingRecoServers = false;
                LeaveRecommendationsServer();
            }
        }

        FinOpsContent.SelectServer(server.ServerId);
    }

    /// <summary>Double-click opens (or focuses) the selected server's per-server tab (Lite's rule).</summary>
    private void ServerList_MouseDoubleClick(object sender, MouseButtonEventArgs e) => OpenSelectedServerTab();

    /// <summary>#5763: Enter on the server list opens the selected server's tab, through the same
    /// <see cref="OpenSelectedServerTab"/> the double-click runs. The key is marked handled so the list does not
    /// also beep or move the selection.</summary>
    private void ServerList_KeyDown(object sender, KeyEventArgs e) =>
        ServerListKeyboard.HandleKeyDown(e, OpenSelectedServerTab);

    /// <summary>#6138: the Invoke (default action) an automation client sends a sidebar row selects it and runs the
    /// same <see cref="OpenSelectedServerTab"/> the double-click and Enter run.</summary>
    private void ServerList_ItemInvoked(object? sender, ItemInvokedEventArgs e) =>
        ServerListKeyboard.HandleInvoke(ServerList, e.Item, OpenSelectedServerTab);

    /// <summary>Opens (or focuses) the selected server's per-server tab: the one body behind the list's
    /// double-click and its Enter key. A header row opens nothing.</summary>
    private void OpenSelectedServerTab()
    {
        if (ServerList.SelectedItem is FleetServerRow row)
        {
            OpenServerTab(row.Server);
        }
    }

    /// <summary>
    /// Expands or collapses a sidebar group and re-selects a server so the sidebar never rests on a header, under the suppression guard so it does not
    /// recurse into <see cref="ServerList_SelectionChanged"/>.
    /// </summary>
    private void ToggleGroup(FleetHeaderRow header, int? previousServerId)
    {
        _suppressSidebarSelection = true;
        try
        {
            _fleet.ToggleExpanded(header);
            ServerListKeyboard.Rebind(ServerList, _fleet.Visible);
            ServerList.SelectedItem = _fleet.ResolveSelection(previousServerId);
            PersistCollapseState();
        }
        finally
        {
            _suppressSidebarSelection = false;
        }
    }

    /// <summary>
    /// Puts the sidebar back on <paramref name="row"/> after a rebuild, then loads the visible tab once. The suppression guard keeps
    /// <see cref="ServerList_SelectionChanged"/> and <see cref="SyncAggregateServerSelectors"/> from running, and it also skips that handler's load,
    /// so this starts it. No row selects and loads nothing.
    /// </summary>
    private void RestoreSidebarSelection(FleetServerRow? row)
    {
        _suppressSidebarSelection = true;
        try
        {
            ServerList.SelectedItem = row;
        }
        finally
        {
            _suppressSidebarSelection = false;
        }

        if (row is not null)
        {
            _ = RefreshVisibleAsync();
        }
    }

    /// <summary>
    /// Switching top-level tabs loads the newly visible one. SelectionChanged bubbles from tab content, so only the top TabControl's own is handled.
    /// </summary>
    private async void MainTabs_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!ReferenceEquals(e.OriginalSource, MainTabs))
        {
            return;
        }

        if (_storeUnavailable)
        {
            ApplyStoreUnavailableShell();
            return;
        }

        ShowSelectedTabStatus();

        /* The tab now on screen puts its own server's clock on the process-wide helper before anything renders, so a
           PostgreSQL tab does not format with the clock of the SQL Server tab that was open before it. */
        if (MainTabs.SelectedItem is TabItem { Content: ViewerServerTab activated })
        {
            activated.ApplyServerClockToHelper();
            /* #13806: a range can have been applied while the tab was hidden, and its load may wait behind another tab's. */
            activated.ShowPickedChoice();
            /* #8549: the tab's first-open clock starts here, so a wait behind another tab's refresh counts in a slow first open's line. */
            activated.BeginFirstOpen();
        }
        else if (ReferenceEquals(MainTabs.SelectedItem, AlertsTab))
        {
            AlertsHistoryContent.BeginFirstOpen();
        }
        else if (ReferenceEquals(MainTabs.SelectedItem, FinOpsTab))
        {
            FinOpsContent.BeginFirstOpen();
        }
        else if (ReferenceEquals(MainTabs.SelectedItem, RecommendationsTab))
        {
            _recommendationsLeft = _recommendationsLoadStopped = false; // the refresh below loads the page
        }
        else if (ReferenceEquals(MainTabs.SelectedItem, PerfCastTabItem))
        {
            /* #11075: the open's clock starts here, so a wait behind another tab's refresh counts in a slow open's line. */
            PerfCastContent.BeginOpen();
        }
        else if (ReferenceEquals(MainTabs.SelectedItem, JobHistoryTabItem))
        {
            JobHistoryContent.BeginFirstOpen();
        }
        else if (ReferenceEquals(MainTabs.SelectedItem, AvailabilityGroupsTabItem))
        {
            AvailabilityGroupsContent.BeginFirstOpen();
        }
        else if (ReferenceEquals(MainTabs.SelectedItem, StoreHealthTabItem))
        {
            /* #8819: the cue goes up now, not when the lane gets to the load: another tab's refresh can hold the lane for seconds. */
            StoreHealthContent.BeginFirstOpen();
            StoreHealthContent.ShowRefreshPending();
        }

        await RefreshVisibleAsync();
        /* The status bar's collector-health scope flips with the active tab (a per-server tab shows that
           server; an aggregate tab shows the fleet-cumulative total), so refresh it now rather than waiting
           for the next fleet-refresh tick. */
        await UpdateCollectorHealthTextAsync();
    }

    /// <summary>
    /// Live server-search box (sidebar). Pushes the term into <see cref="FleetView.SetSearch"/> (server name and tag names),
    /// then rebinds the list and updates the count. The filter is a cheap in-memory pass, so it runs per keystroke.
    /// </summary>
    private void ServerSearchBox_TextChanged(object sender, System.Windows.Controls.TextChangedEventArgs e)
    {
        /* #5763: replacing the list's items drops its selection, so a filter keystroke would leave the sidebar on
           no server. The server that was selected is found again BY ID among the rows still showing and re-selected
           under the suppression guard (the tabs already show it, so there is nothing to reload); a server the
           filter hides leaves the list with no selection, as before. */
        var previousServerId = (ServerList.SelectedItem as FleetServerRow)?.Server.ServerId;
        _fleet.SetSearch(ServerSearchBox.Text);
        _suppressSidebarSelection = true;
        try
        {
            ServerListKeyboard.Rebind(ServerList, _fleet.Visible);
            ServerList.SelectedItem = ServerListKeyboard.FindByIdentity(
                _fleet.Visible.OfType<FleetServerRow>(), previousServerId, r => r.Server.ServerId);
        }
        finally
        {
            _suppressSidebarSelection = false;
        }

        UpdateServerCountText();
    }

    /// <summary>The sidebar "Servers: N" label — "N of total" while a search narrows the fleet, plain total
    /// otherwise. Centralised so the load path and the search path can't drift.</summary>
    private void UpdateServerCountText() =>
        ServerCountText.Text = _fleet.IsSearching
            ? $"Servers: {_fleet.VisibleServerCount} of {_fleet.TotalCount}"
            : $"Servers: {_fleet.TotalCount}";

    /// <summary>
    /// The status bar's "Seat:" field (#2479): text, colour and tooltip together.
    ///
    /// <para><c>ErrorBrush</c> for an unreachable store, <c>WarningBrush</c> for a read-only seat, the muted foreground for read-write and not-yet-probed.
    /// <see cref="ViewerDataService.StoreIsOnThisMachine"/> only orders the two tooltip sentences, since a non-loopback host does not prove a remote seat (#2279).</para>
    /// </summary>
    private void ApplySeatState(ViewerSeatState state)
    {
        SeatText.Text = ViewerSeatIndicator.Text(state);
        SeatText.ToolTip = ViewerSeatIndicator.ToolTip(state, _dataService?.StoreIsOnThisMachine ?? true);

        /* A resource reference, so the colour follows a theme changed at run time (#8540): a brush looked up once keeps the
           theme it was read under, and the Dark theme's warning colour is unreadable on the Light and Cool Breeze bars. The key is
           checked with TryFindResource first and falls back to the muted foreground. All three keys exist in all three
           shipped themes, but ApplySeatState is called from INSIDE the catch that handles an unreachable store, and a
           ResourceReferenceKeyNotFoundException thrown from a catch block is unhandled, so a missing key in some future
           theme would turn "the service is down" into "the viewer crashed" - the one moment the viewer most needs to stay
           up and explain itself. Falling back costs a colour and nothing else. */
        var key = state switch
        {
            ViewerSeatState.Unreachable => "ErrorBrush",
            ViewerSeatState.ReadOnly => "WarningBrush",
            _ => "ForegroundMutedBrush",
        };
        SeatText.SetResourceReference(
            System.Windows.Controls.TextBlock.ForegroundProperty,
            TryFindResource(key) is System.Windows.Media.Brush ? key : "ForegroundMutedBrush");
    }

    /// <summary>Stands in for the server list read in tests.</summary>
    internal Func<Task<List<DarlingServer>>>? ReadServers { get; set; }

    /// <summary>#13634: an answer that comes first is drawn, and an older one never replaces it.</summary>
    private readonly ReloadOrder _serversOrder = new();

    private readonly ReloadOrder _recommendationsOrder = new();

    private readonly PickedServerLoads _recommendationsLoads = new();

    /* #13998: the Recommendations page was left and no selection has asked for a load since. A load that was stopped or held back then is due on the return. */
    private bool _recommendationsLeft;
    private bool _recommendationsLoadStopped;

    /* #13998: what "Generate now" has to say about the picked server, with its time. The next load that draws puts it before its own status, once. */
    private string? _generateNowNote;

    /// <summary>#13998: leaving the page stops its reads, so they hold no store connection while the next page loads. The return loads it again.</summary>
    private void OnRecommendationsShownOrHidden()
    {
        _recommendationsLeft = !((UIElement)RecommendationsTab.Content).IsVisible;
        if (_recommendationsLeft)
        {
            _recommendationsLoadStopped |= _recommendationsLoads.Leave();
        }
        else if (_recommendationsLoadStopped)
        {
            OnStoppedLoadDue();
        }
    }

    private async Task LoadServersAsync(bool preserveSelection = false)
    {
        if (_dataService is null || StoreRefused)
        {
            return;
        }

        var load = _serversOrder.Begin();
        try
        {
            /* The DESIRED-state managed set (config_monitored_servers), enriched with the observed
               collect.servers facts by the shared server_id, so a viewer add/remove/enable is reflected at
               once. Stamp the viewer's favorite pins (matched by server id) and sort favorites-first. */
            var servers = ApplyFavoritesAndSort(await (ReadServers?.Invoke() ?? _dataService.GetManagedServersAsync()));
            if (StoreRefused || !_serversOrder.Show(load))
            {
                return;
            }

            /* The read succeeded, so a message put up by an earlier failed reload no longer describes the store. */
            _serverListReadFailed = false;
            var storeIsBack = _storeUnavailable;
            if (storeIsBack)
            {
                ClearStoreUnavailable();
            }

            /* Read the servers to keep AFTER the await: a sidebar or picker change made while the list loads is
               the user's latest choice, and the reload keeps it. */
            var previousSelection = (ServerList.SelectedItem as FleetServerRow)?.Server.ServerId;
            var previousRecoServer = (RecommendationsServerSelector.SelectedItem as DarlingServer)?.ServerId;
            _fleet.SetAll(servers);
            RefreshChangedServerTabs(servers);
            ServerListKeyboard.Rebind(ServerList, _fleet.Visible);
            UpdateServerCountText();

            /* The sidebar's server after this load: the prior one after a server add/edit/remove
               (preserveSelection), so the view doesn't jump back to the first server; the first one on the
               initial load. Resolved by SERVER, never by index: once tag rows share this list, row 0 is a header
               rather than a server. The two pickers below fall back to it. */
            var sidebarRow = _fleet.ResolveSelection(preserveSelection ? previousSelection : null);
            var sidebarServerId = sidebarRow?.Server.ServerId;

            /* The Recommendations tab has its OWN server selector, synced to the sidebar selection on a
               single-click (SyncAggregateServerSelectors) yet independently changeable while the tab is open.
               Populate it from the same list. A reload keeps the server it shows while that server exists, and
               the initial load starts it on the sidebar's server (PickerSelectionAfterReload). The guard
               suppresses its SelectionChanged here, so the load comes from the RefreshVisibleAsync that
               RestoreSidebarSelection starts below (which reads the now-populated combo). */
            _populatingRecoServers = true;
            RecommendationsServerSelector.ItemsSource = servers;
            RecommendationsServerSelector.SelectedItem = ViewerServerSetSync.PickerSelectionAfterReload(
                servers, preserveSelection ? previousRecoServer : null, sidebarServerId);
            _populatingRecoServers = false;
            var recommendationsMoved = (RecommendationsServerSelector.SelectedItem as DarlingServer)?.ServerId != previousRecoServer;
            if (recommendationsMoved)
            {
                LeaveRecommendationsServer();
            }

            /* The FinOps aggregate tab has its OWN server selector too; hand it the same list. It keeps or falls
               back the same way, and suppresses its selector's SelectionChanged during population (like the
               Recommendations selector above), so the first FinOps load comes from tab activation, not this
               call. */
            var finOpsMoved = FinOpsContent.SetServers(servers, sidebarServerId, keepSelection: preserveSelection);

            var hasServers = servers.Count > 0;
            ServersHintText.Visibility = hasServers ? Visibility.Collapsed : Visibility.Visible;
            EmptyStatePanel.Visibility = hasServers ? Visibility.Collapsed : Visibility.Visible;
            MainTabs.Visibility = hasServers ? Visibility.Visible : Visibility.Collapsed;

            if (hasServers)
            {
                /* Selects the sidebar's server and loads the visible tab once, under the suppression guard, so
                   the restore does not move the two pickers populated above to the sidebar's server. */
                RestoreSidebarSelection(sidebarRow);

                /* With no sidebar row the restore loads nothing, so a FinOps or Recommendations tab on screen that moved to another server asks
                   for its load here, and so does any tab when the store is back. */
                if (sidebarRow is null
                    && (storeIsBack
                        || (finOpsMoved && ReferenceEquals(MainTabs.SelectedItem, FinOpsTab))
                        || (recommendationsMoved && ReferenceEquals(MainTabs.SelectedItem, RecommendationsTab))))
                {
                    _ = RefreshVisibleAsync();
                }

                /* Fold the fleet tags into the sidebar (opt-in: no tags => the list stays flat). Done after
                   the selectors are populated and the initial selection is set, so the tag re-projection
                   just preserves that selection under its own suppression guard. */
                await LoadTagsAsync();
            }
            else
            {
                StatusText.Text = $"connected: no servers registered yet ({ViewerTimeHelper.RefreshedStamp()})";
            }

            /* Seed the sidebar status dots + the status bar's collector-health / collection / database-size
               fields.

               replayIfBusy, because this is the one caller whose request a timer's in-flight read cannot
               answer: this path runs on connect and after every add/edit/remove, and a freshness dictionary
               fetched before a server was registered has no entry for it — the row it paints after the fleet
               rebuild reads as never-collected. Dropping that would leave a just-added server's dot wrong for
               a whole interval. The store-size read takes no scope, so it drops like any other caller.

               Three reads in flight together — the freshness pair plus the store size — so the width is
               declared for the same reason the fleet timer's is. */
            using var readFanOut = ViewerReadFanOut.Of(3);

            _ = RefreshServerStatusAsync(replayIfBusy: true);
            _ = RefreshStoreSizeAsync();
        }
        catch (Exception ex)
        {
            if (StoreRefused)
            {
                return;
            }

            if (!_serversOrder.IsNewest(load))
            {
                ViewerLogger.Warn("MainWindow", "An older server list load failed: " + ex.Message);
                return;
            }

            _serverListReadFailed = true;
            ShowConnectionFailure($"Cannot read the Darling store: {ex.Message}");
        }
    }

    /// <summary>
    /// Loads the Availability Groups tab and reveals it once the store has AG rows (#991). The tab ships Collapsed since most fleets run none, and the
    /// reveal is one-way so a collector hiccup that reads zero does not make it vanish.
    /// </summary>
    private async Task RefreshAvailabilityGroupsAsync()
    {
        await AvailabilityGroupsContent.RefreshAgAsync();

        if (AvailabilityGroupsContent.HasAvailabilityGroups
            && AvailabilityGroupsTabItem.Visibility != Visibility.Visible)
        {
            AvailabilityGroupsTabItem.Visibility = Visibility.Visible;
        }
    }

    /// <summary>
    /// Refreshes whichever top-level tab is visible, with an overlap guard: a switch of tab or server mid-load asks the running loop of its own lane
    /// (<see cref="ViewerRefreshLanes"/>) to reload once more. A fleet tab's load and a server tab's load do not wait on each other (#8549).
    /// </summary>
    private async Task RefreshVisibleAsync()
    {
        if (_dataService is null || StoreRefused)
        {
            return;
        }

        await _refreshLanes.RunLaneWithReplayAsync(() => MainTabs.SelectedItem is TabItem { Content: ViewerServerTab }, LoadVisibleTabAsync);
    }

    /// <summary>#13891: the tab on screen is back from the tray and hiding it stopped its load.</summary>
    private async void OnStoppedLoadDue()
    {
        if (!_storeUnavailable)
        {
            await RefreshVisibleAsync();
        }
    }

    /// <summary>Loads the tab on screen. <paramref name="replay"/> is true on a lane pass a trigger asked for while an earlier pass ran
    /// (<see cref="ViewerRefreshLanes"/>): the PerfCast tab starts no load then when the earlier pass's load already answered its picks
    /// (#11075).</summary>
    private async Task LoadVisibleTabAsync(bool replay = false)
    {
        /* The tab whose load this is, read once: the reader may have moved to another tab by the time the load finishes or fails, and
           its stamp or its failure belongs to this one. */
        var selected = MainTabs.SelectedItem as TabItem;
        var loadClock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            switch (selected)
            {
                case TabItem { Content: ViewerServerTab serverTab }:
                    /* The tab writes its own line, "<display name>: refreshed …" or its plain "did not load" line, through the writer wired in OpenServerTab. */
                    if (!serverTab.OweWhileLeft())
                    {
                        await serverTab.RefreshActiveInnerTabAsync();
                    }

                    break;
                case TabItem tab when ReferenceEquals(tab, OverviewTab):
                    await LoadOverviewAsync();
                    break;
                case TabItem tab when ReferenceEquals(tab, RecommendationsTab):
                    await LoadRecommendationsAsync();
                    break;
                /* Each fleet tab below writes its own line through the writer wired to it in the constructor: "<tab>: refreshed …" when
                   its load finishes, or its failure line when a read fails. Its refresh returns normally either way, so nothing here
                   writes after it. */
                case TabItem tab when ReferenceEquals(tab, AlertsTab):
                    AlertsHistoryContent.FirstOpenRefreshStarted();
                    await AlertsHistoryContent.RefreshAlertsAsync();
                    break;
                case TabItem tab when ReferenceEquals(tab, JobHistoryTabItem):
                    JobHistoryContent.FirstOpenRefreshStarted();
                    await JobHistoryContent.RefreshJobsAsync();
                    break;
                case TabItem tab when ReferenceEquals(tab, DatabaseProtectionTabItem):
                    await DatabaseProtectionContent.RefreshAsync();
                    break;
                case TabItem tab when ReferenceEquals(tab, AgentAlertsTabItem):
                    await AgentAlertsContent.RefreshAsync();
                    break;
                case TabItem tab when ReferenceEquals(tab, FleetSweepsTabItem):
                    await FleetSweepsContent.RefreshAsync();
                    break;
                case TabItem tab when ReferenceEquals(tab, StoreHealthTabItem):
                    StoreHealthContent.FirstOpenRefreshStarted();
                    await StoreHealthContent.RefreshAsync();
                    break;
                case TabItem tab when ReferenceEquals(tab, IdentityCapacityTabItem):
                    await IdentityCapacityContent.RefreshAsync();
                    break;
                case TabItem tab when ReferenceEquals(tab, PerfCastTabItem):
                    await PerfCastContent.RefreshAsync(replay);
                    break;
                case TabItem tab when ReferenceEquals(tab, AvailabilityGroupsTabItem):
                    AvailabilityGroupsContent.FirstOpenRefreshStarted();
                    await RefreshAvailabilityGroupsAsync();
                    break;
                case TabItem tab when ReferenceEquals(tab, FinOpsTab):
                    /* The picker lists the servers known when LoadServersAsync last ran; a server added since
                       (by another client) is picked up here, keeping the current selection, or taking the
                       sidebar's server when the selected one is gone. */
                    FinOpsContent.FirstOpenRefreshStarted();
                    var begunBefore = FinOpsContent.RefreshesBegun;
                    var moved = false;
                    if (_dataService is not null)
                    {
                        try
                        {
                            moved = FinOpsContent.SetServers(
                                ApplyFavoritesAndSort(await FinOpsContent.TrackFirstOpenRead("managed servers read", _dataService.GetManagedServersAsync())),
                                (ServerList.SelectedItem as FleetServerRow)?.Server.ServerId);
                        }
                        catch (Exception ex) when (ex is not OperationCanceledException)
                        {
                            /* A failed re-read keeps the current picker; the refresh below still loads the data. */
                            ViewerLogger.Warn("App", $"FinOps picker re-read failed: {ex.Message}");
                        }
                    }
                    /* #13676: a pick made during the list read has its own load: a sidebar click asked for another pass of this lane, and the
                       tab's picker has begun one. A load here would read that server twice. */
                    /* #13891: a tab left during the list read loads on the return. */
                    if (ReferenceEquals(MainTabs.SelectedItem, FinOpsTab) && !_refreshLanes.FleetPassRequested && (moved || FinOpsContent.RefreshesBegun == begunBefore)
                        && !FinOpsContent.OweWhileLeft())
                    {
                        await FinOpsContent.RefreshActiveSubTabAsync();
                    }

                    break;
            }
        }
        catch (Exception ex)
        {
            /* #8133: a failed fleet read must not leave the Overview saying it is loading. */
            OverviewLoadingText.Visibility = Visibility.Collapsed;
            /* #9365: one warning line naming the tab, and plain words in the status bar in place of the driver's text. */
            SetTabStatus(selected, ViewerRefreshFailure.Report(FailedTabName(selected), null, loadClock.ElapsedMilliseconds, ex));
        }
    }

    /// <summary>The name a tab's failed load is reported under: a server tab's server display name, as its slow-load lines name it (its header is
    /// a panel holding the name, the badge and the close button, with no text of its own), and any other tab's header text.</summary>
    internal static string FailedTabName(TabItem? tab) =>
        tab?.Content is ViewerServerTab serverTab ? serverTab.Server.DisplayName : tab?.Header as string ?? "tab";

    // ── Per-server tabs (open / focus / close) ──────────────────────────────────────

    /// <summary>
    /// Opens the given server's per-server tab, or focuses it if open (deduped by server id). Returns the <see cref="ViewerServerTab"/> for the
    /// Recommendations deep link, or null when the data service is not ready.
    /// </summary>
    private ViewerServerTab? OpenServerTab(DarlingServer server)
    {
        if (_dataService is null)
        {
            return null;
        }

        if (_openServerTabs.TryGet(server.ServerId, out var existing))
        {
            MainTabs.SelectedItem = existing;
            return existing.Content as ViewerServerTab;
        }

        var serverTab = new ViewerServerTab(_dataService, server, _preferences, _serverStore);
        serverTab.ApplyTimeRangeRequested += OnApplyTimeRangeToAllRequested;
        serverTab.DisplayModeChanged += OnDisplayModeChanged;
        serverTab.StoppedLoadDue += OnStoppedLoadDue;

        var tabItem = new TabItem
        {
            Header = CreateServerTabHeader(server),
            Content = serverTab
        };
        var statusWriter = StatusWriterFor(tabItem);
        serverTab.StatusChanged += statusWriter;
        _serverTabStatusWriters[server.ServerId] = statusWriter;

        _openServerTabs.Add(server.ServerId, tabItem);
        MainTabs.Items.Add(tabItem);
        MainTabs.SelectedItem = tabItem;
        return serverTab;
    }

    /// <summary>
    /// After a reload, gives every open server tab whose display name (#7212) or engine (#13530) changed the new record and the
    /// header text. A tab for a server the reload no longer lists is left as it is (a removed server's tab stays open).
    /// </summary>
    private void RefreshChangedServerTabs(IReadOnlyList<DarlingServer> servers)
    {
        var open = _openServerTabs.Values
            .Select(tab => tab.Content as ViewerServerTab)
            .OfType<ViewerServerTab>()
            .ToDictionary(serverTab => serverTab.Server.ServerId);

        foreach (var renamed in ViewerServerSetSync.ChangedForOpenTabs(open.Values.Select(serverTab => serverTab.Server), servers))
        {
            open[renamed.ServerId].UpdateServer(renamed);

            if (_openServerTabs.TryGet(renamed.ServerId, out var tab)
                && tab.Header is StackPanel header
                && header.Children.Count > 0
                && header.Children[0] is TextBlock nameText)
            {
                nameText.Text = renamed.DisplayName;
            }
        }
    }

    /// <summary>Removes a per-server tab and unwires it. WPF selects an adjacent tab when the closed one was active.</summary>
    private void CloseServerTab(int serverId)
    {
        if (!_openServerTabs.TryGet(serverId, out var tab))
        {
            return;
        }

        if (tab.Content is ViewerServerTab serverTab)
        {
            if (_serverTabStatusWriters.Remove(serverId, out var statusWriter))
            {
                serverTab.StatusChanged -= statusWriter;
            }

            serverTab.ApplyTimeRangeRequested -= OnApplyTimeRangeToAllRequested;
            serverTab.DisplayModeChanged -= OnDisplayModeChanged;
            /* One dispose path: tears down every chart hover helper the tab's partials own. */
            serverTab.Dispose();
        }

        MainTabs.Items.Remove(tab);
        _openServerTabs.Remove(serverId);
        _tabStatus.Remove(tab);
        /* NOTE: the acknowledgement state is deliberately NOT dropped here — unlike Lite, the viewer's badge also
           lives on the always-present sidebar row, so an ack must survive a tab close. It is cleared only when the
           server is removed from the managed set (see ServerContextMenu_Remove_Click). */
    }

    /// <summary>
    /// The per-server tab header: the server name, the alert badge (hidden until the server has active alerts, left-click or
    /// right-click to acknowledge) and a close button using the shared theme's TabCloseButton style. Mirrors Lite's CreateTabHeader.
    /// </summary>
    private StackPanel CreateServerTabHeader(DarlingServer server)
    {
        var panel = new StackPanel { Orientation = Orientation.Horizontal };

        panel.Children.Add(new TextBlock
        {
            Text = server.DisplayName,
            VerticalAlignment = VerticalAlignment.Center,
            Margin = new Thickness(0, 0, 4, 0)
        });

        /* The per-server alert badge (collapsed until UpdateServerAttention lights it). */
        AttachAlertBadge(panel, server.ServerId);

        var closeButton = new Button
        {
            Cursor = Cursors.Hand,
            ToolTip = "Close tab"
        };
        if (TryFindResource("TabCloseButton") is Style closeStyle)
        {
            closeButton.Style = closeStyle;
        }
        else
        {
            closeButton.Content = "✕";
        }
        closeButton.Click += (s, e) => CloseServerTab(server.ServerId);
        panel.Children.Add(closeButton);

        return panel;
    }

    /// <summary>A status line for the tab on screen.</summary>
    private void OnServerTabStatusChanged(string message) => SetTabStatus(MainTabs.SelectedItem as TabItem, message);

    /// <summary>A writer that keeps every line it is given as <paramref name="tab"/>'s status line.</summary>
    private Action<string> StatusWriterFor(TabItem tab) => message => SetTabStatus(tab, message);

    /// <summary>Keeps <paramref name="message"/> as <paramref name="tab"/>'s status line and shows it when that tab is the one on screen;
    /// with no tab, the line shows at once.</summary>
    private void SetTabStatus(TabItem? tab, string message)
    {
        if (StoreRefused)
        {
            return;
        }

        if (tab is null)
        {
            StatusText.Text = message;
            return;
        }

        _tabStatus[tab] = message;
        if (ReferenceEquals(MainTabs.SelectedItem, tab))
        {
            StatusText.Text = message;
        }
    }

    /// <summary>Shows the selected tab's own status line; a tab that has none yet shows an empty bar until its load stamps it.</summary>
    private void ShowSelectedTabStatus() =>
        StatusText.Text = MainTabs.SelectedItem is TabItem tab && _tabStatus.TryGetValue(tab, out var line) ? line : "";

    /// <summary>
    /// "Apply to All": copies one server tab's range to every other open server tab. A rolling length is copied as is. A fixed range or calendar period
    /// goes as naive-UTC instants, which each tab draws in its own server's zone.
    /// </summary>
    private void OnApplyTimeRangeToAllRequested(ViewerServerTab source, PerformanceMonitor.Ui.TimeRangeSpec range)
    {
        foreach (var tab in _openServerTabs.Values)
        {
            if (tab.Content is ViewerServerTab serverTab && !ReferenceEquals(serverTab, source))
            {
                serverTab.ApplyExternalTimeRange(range);
            }
        }
    }

    // ── Time-display mode (Server / Local / UTC) ─────────────────────────────────────

    /// <summary>
    /// Says that a setting the user just changed did not reach disk (#2434). The time-display and Overview-sort handlers persist on an ordinary click, so
    /// a failure has no Save button to report through. The log says which file and why.
    /// </summary>
    private void WarnSettingNotSaved(string what, string filePath)
    {
        MessageBox.Show(
            $"Your {what} could not be saved to '{System.IO.Path.GetFileName(filePath)}'. It applies for "
            + "the rest of this session but will not survive a restart. The viewer log (sidebar: View Log) "
            + "says why.",
            "Settings", MessageBoxButton.OK, MessageBoxImage.Warning);
    }

    /// <summary>
    /// A server tab's Server/Local/UTC picker changed (the tab already set <see cref="ViewerTimeHelper.CurrentDisplayMode"/> and reloaded). Persists the mode
    /// and syncs every other open tab's picker. A background tab picks it up on activation.
    /// </summary>
    private void OnDisplayModeChanged(TimeDisplayMode mode)
    {
        var settings = _appSettingsStore.Load();
        settings.TimeDisplayMode = mode.ToString();
        if (!_appSettingsStore.Save(settings))
        {
            WarnSettingNotSaved("time display mode", _appSettingsStore.FilePath);
        }

        SyncDisplayModeToOpenTabs(mode);
    }

    /// <summary>Sets every open server tab's toolbar picker to <paramref name="mode"/> without raising a
    /// change (each tab suppresses it), keeping the process-wide mode's UI in sync across tabs.</summary>
    private void SyncDisplayModeToOpenTabs(TimeDisplayMode mode)
    {
        foreach (var tab in _openServerTabs.Values)
        {
            if (tab.Content is ViewerServerTab serverTab)
            {
                serverTab.SetDisplayModeSelection(mode);
            }
        }
    }

    /// <summary>Sets the process-wide display mode from a persisted string ("ServerTime"/"LocalTime"/"UTC");
    /// an invalid/absent value falls to Server-time (Lite's default, matching ViewerAppSettings.Normalize).</summary>
    private static void ApplyTimeDisplayMode(string? modeText)
    {
        ViewerTimeHelper.CurrentDisplayMode =
            Enum.TryParse<TimeDisplayMode>(modeText, ignoreCase: true, out var mode) ? mode : TimeDisplayMode.ServerTime;
    }

    // ── Overview tab (all-servers server cards; refreshes on its own timer at the fleet interval) ──────

    /// <summary>Re-sorts the Overview tiles when the header selector changes and persists the choice to
    /// ViewerAppSettings (mirroring <see cref="OnDisplayModeChanged"/>'s load/set/save). Maps the two fixed
    /// selector positions EXPLICITLY (1 = CPU%, 2 = Name, else Severity) so a transient -1 during seeding is never
    /// treated as an undefined enum. Re-sorts the already-bound list directly — no store round-trip.</summary>
    private void OverviewSortSelector_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!IsLoaded)
        {
            return;
        }

        _overviewSortMode = OverviewSortSelector.SelectedIndex switch
        {
            1 => ServerOverviewSortMode.Cpu,
            2 => ServerOverviewSortMode.Name,
            _ => ServerOverviewSortMode.Severity,
        };

        var settings = _appSettingsStore.Load();
        settings.OverviewSortMode = ServerOverviewSort.ToToken(_overviewSortMode);
        if (!_appSettingsStore.Save(settings))
        {
            WarnSettingNotSaved("Overview sort order", _appSettingsStore.FilePath);
        }

        /* Sorts the FULL card set, never the bound list: with the needs-attention filter on, the bound list is
           a subset, and sorting that would quietly discard every card the filter is hiding. */
        _overviewCards = ServerOverviewSort.Order(
            _overviewCards, _overviewSortMode,
            s => s.CpuPercentForAlert, s => s.DisplayName, s => s.ServerId, OverviewSeverityRank, s => s.HasAdvisoryTile);
        ApplyOverviewCardFilter();
    }

    /// <summary>Severity sort rank, 0 = worst: the band the Needs attention list uses (offline, critical, warning, healthy).</summary>
    private static int OverviewSeverityRank(ServerSummaryItem s) => (int)FleetHealthBand.Offline - (int)FleetRollup.ClassifyBand(s);

    /// <summary>Attaches each server's tags as coloured pills to its Overview summary, joining the loaded tag
    /// list (<c>_tags</c> / <c>_serverTagIds</c>) — the summary carries no tag query of its own. The pills come
    /// from <see cref="OverviewCardView.TagPills"/>: ordered by tag name so a card is stable, each carrying the
    /// names of the tags above it for the search (#7984). A server with no tags gets none, so the pill of a tag that was taken away goes.</summary>
    private void StampTagPills(IReadOnlyList<ServerSummaryItem> summaries)
    {
        foreach (var summary in summaries)
        {
            summary.TagPills = _serverTagIds.TryGetValue(summary.ServerId, out var tagIds) && tagIds.Count > 0
                ? OverviewCardView.TagPills(_tags, tagIds)
                : System.Array.Empty<ServerTagPill>();
        }
    }

    /// <summary>Re-stamps tag pills onto the Overview's cards (after a tag colour / assignment change) and
    /// re-projects so the change renders without a full per-server reload. Stamps the FULL card set rather than
    /// the bound list, so a card the needs-attention filter is hiding does not come back missing its pills.
    /// A no-op unless the Overview is populated.</summary>
    private void RestampOverviewTagPills()
    {
        if (_overviewCards.Count == 0)
        {
            return;
        }

        StampTagPills(_overviewCards);
        _overviewCards.ForEach(card => card.NotifyStamped());
        ApplyOverviewCardFilter();
    }

    /// <summary>The servers the Overview builds cards for: the enabled fleet. A disabled server collects nothing by
    /// the operator's choice, so a card for it would read Offline and rank at the top of Needs Attention for as long
    /// as it stays disabled. The MCP fleet reader scopes its fleet the same way.</summary>
    internal static List<DarlingServer> OverviewServers(IReadOnlyList<DarlingServer> fleet) =>
        fleet.Where(s => s.IsEnabled).ToList();

    /// <summary>
    /// Loads a summary card for every enabled server (Lite's RefreshOverviewAsync), reading each server's latest metrics concurrently. Status comes from
    /// collection freshness (<see cref="ServerSummaryItem.ApplyFreshness"/>), since the viewer has no live ping. Ignores the sidebar selection.
    /// </summary>
    private async Task LoadOverviewAsync()
    {
        if (_dataService is null)
        {
            return;
        }

        var servers = OverviewServers(_fleet.All);
        if (servers.Count == 0)
        {
            ClearOverviewCards();
            return;
        }

        var list = servers.ToList();
        if (list.Count == 0)
        {
            ClearOverviewCards();
            return;
        }

        /* #8133: the first read of a wide fleet can take tens of seconds, and an empty card area reads as an empty fleet. The
           text clears when the cards land, when the Overview is emptied, or when the read fails. */
        OverviewLoadingText.Visibility = FleetOverviewLoadingText.Shows(readInFlight: true, _overviewCards.Count) ? Visibility.Visible : Visibility.Collapsed;

        var service = _dataService;
        var nowUtc = DateTime.UtcNow;

        /* #11954: the first load of the Overview paints a card for every server at once and fills each as its own read returns (see
           FleetOverviewLoad). A refresh, with cards already on screen, repaints them in place when its reads are in, as before. Only the
           first load has a clock: it names every read the Overview waited for in a slow-load line. */
        var progressive = _overviewCards.Count == 0;
        if (progressive)
        {
            _overviewRegisteredCount = 0;
            _overviewPanel = null;
        }

        /* The registry's facts and the freshness band on a card, however it was read (the fleet read and the per-server one stamp the same way). */
        void StampCard(ServerSummaryItem summary, DarlingServer server, DeadlockRateThresholds deadlockTiers, BlockingBandThresholds blockingTiers)
        {
            summary.DeadlockRateThresholds = deadlockTiers;
            summary.BlockingBandThresholds = blockingTiers;
            summary.ServerName = server.ServerName;
            /* #3029: the engine discriminator comes from the REGISTRY row, which already carries it
               (servers.engine_kind, via ManagedServersSql / ServersSql) — the per-server summary
               reads have no engine column and need none. It is what selects which deadlock-source
               collector's band the fleet deadlock total's coverage reads for this card (#3539):
               v_deadlocks holds the SQL Server extended-event capture, pg_database_stats the
               PostgreSQL counter, and the summary read carries both bands because it cannot pick. */
            summary.IsPostgres = server.IsPostgres;
            /* #3267: and the Aurora half of the same discriminator, for the CPU row. Both are
               stamped from the one registry row, so a card cannot end up claiming Aurora-ness the
               engine token does not support. */
            summary.IsAurora = server.IsAurora;
            /* #12299: and the Azure half, so an Azure Monitor reading is named for its source and a server with no resource id says so. */
            summary.IsAzurePostgres = server.IsAzurePostgres;
            summary.HasAzureResourceId = server.HasAzureResourceId;
            summary.IsGooglePostgres = server.IsGooglePostgres;
            summary.HasGoogleResourceName = server.HasGoogleResourceName;
            /* #3967: and the registration, for the same reason — it is a registry fact, and it is what
               tells a server whose history retention has dropped (Offline) from one that has never
               collected. The sidebar dot reads the same field off the same row. */
            summary.RegisteredAt = server.RegisteredAt;
            /* #8464: and whether any collector has run against it, so a server tried and refused on every attempt bands Offline
               and not as awaiting its first collection. */
            summary.Attempted = server.Attempted;
            /* #7590: the sidebar row already carries the registry's failed-connect state from the status poll. */
            summary.ConnectDownSince = server.ConnectDownSince;
            summary.LastConnectError = server.LastConnectError;
            summary.ApplyFreshness(nowUtc);
        }

        var timer = progressive ? _overviewFirstOpen.Take() : null;
        /* #12948: one read for the page. It never throws but for a cancel, and every path that builds a card stamps from it. */
        var cardsWatched = ViewerDataService.BookFleetPartAsync(timer, "cards watched", service.ReadCardsWatchedAsync(
            list.Select(s => s.ServerId).ToList(), list.Where(s => s.IsPostgres).Select(s => s.ServerId).ToHashSet(), nowUtc));
        var reads = new FleetOverviewLoad.Reads(
            () => service.GetDeadlockRateThresholdsAsync(),
            () => service.GetBlockingBandThresholdsAsync(),
            /* #11968: every card from one fleet read, not one summary read per server. The facts that read leaves off come from Extras, each read for the whole fleet beside it. */
            async (fleetServers, deadlockRead, blockingRead) =>
            {
                /* #13938: the statements start beside the tier reads, and the tiers are stamped on the cards here. */
                var read = await service.GetServerSummariesAsync(fleetServers, nowUtc, null, timer, default);
                var deadlockTiers = await deadlockRead;
                var blockingTiers = await blockingRead;
                var stampWatched = await cardsWatched;
                foreach (var server in fleetServers)
                {
                    if (read.Cards.TryGetValue(server.ServerId, out var card))
                    {
                        StampCard(card, server, deadlockTiers, blockingTiers);
                        stampWatched(card);
                    }
                }

                return new FleetOverviewLoad.FleetCards(read.Cards, read.Whole);
            },
            [
                new FleetOverviewLoad.ExtrasPart("extras identity capacity", ids => service.ReadIdentityCapacityExtraAsync(ids.Select(s => s.ServerId).ToList(), nowUtc),
                    card => card.IdentityCapacity = null, "identity capacity"),
                new FleetOverviewLoad.ExtrasPart("extras database states", ids => service.ReadDatabaseStatesExtraAsync(ids.Select(s => s.ServerId).ToList(), nowUtc),
                    card => card.DatabaseStates = null, "database states"),
                /* A fleet with no PostgreSQL server has neither part to read, or to name as still loading. */
                .. list.Any(s => s.IsPostgres)
                    ? new[]
                    {
                        new FleetOverviewLoad.ExtrasPart("extras pg instance", ids => service.ReadPgInstanceExtraAsync(ids.Where(s => s.IsPostgres).Select(s => s.ServerId).ToList(), nowUtc),
                            card => card.PgInstance = null, "PostgreSQL instance readings"),
                        new FleetOverviewLoad.ExtrasPart("extras pg capacity", ids => service.ReadPgCapacityExtraAsync(ids.Where(s => s.IsPostgres).Select(s => s.ServerId).ToList(), nowUtc),
                            card => card.PgCapacity = null, "PostgreSQL capacity"),
                    }
                    : [],
                new FleetOverviewLoad.ExtrasPart("extras agent alerts", ids => service.ReadAgentAlertGapsExtraAsync(ids.Select(s => s.ServerId).ToList(), nowUtc),
                    card => card.AgentAlertGaps = [], "agent alerts"),
                new FleetOverviewLoad.ExtrasPart("extras database protection", ids => service.ReadDatabaseProtectionExtraAsync(ids.Select(s => s.ServerId).ToList(), nowUtc),
                    card =>
                    {
                        card.DatabaseProtectionChipValue = null;
                        card.DatabaseProtectionOverdueCount = 0;
                        card.DatabaseProtectionChipDetail = null;
                    }, "database protection"),
            ],
            async (server, deadlockTiers, blockingTiers) =>
            {
                var summary = await service.GetServerSummaryAsync(server.ServerId, server.DisplayName, deadlockTiers);
                StampCard(summary, server, deadlockTiers, blockingTiers);
                (await cardsWatched)(summary);
                return summary;
            },
            () => service.GetFleetTotalsAsync(nowUtc.AddHours(-1), nowUtc));

        await FleetOverviewLoad.RunAsync(
            list,
            reads,
            progressive,
            PaintOverviewProgress,
            built =>
            {
                /* A first load knows its count when the totals land. A reload has it now, and a count from before a server was disabled would name a missing one. */
                if (!progressive) _overviewRegisteredCount = list.Count;
                ShowOverviewCards(built);
            },
            totals =>
            {
                /* Fleet-wide NOC roll-up above the cards — the cross-server totals SQL aggregate (the read only
                   Darling's central store can serve) plus the band counts / worst-N ranking reduced from the
                   cards' own #1426 banding. The totals use the SAME one-hour window the per-server cards use, so
                   they reconcile with the sum of the card counts. A totals-read failure leaves the totals null, which the
                   roll-up renders as unavailable rather than as zeros, and it does not blank the Overview — the band counts
                   and ranking still render from the cards, and a searched panel sums the matched cards' own counts.

                   #2753: TotalServers must be the enabled fleet size (list.Count, the servers OverviewServers picked), not
                   cards.Count — cards silently drops any server whose per-server summary read failed this cycle, which made
                   the Overview's total wobble against the stable sidebar count. The two counts differ on purpose: the
                   sidebar's "Servers: N" counts every registered server, disabled ones included, so they can be re-enabled
                   from the list, while this counts the enabled servers the Overview reads, and the roll-up's text says so. */
                ShowOverviewTotals(totals, list.Count);
            },
            timer,
            OverviewSlowLoadSink,
            Dispatcher,
            service.OverviewFacts,
            parts => _overviewStillReading = FleetOverviewLoadingText.StillReading(parts),
            parts => _overviewNotRead = FleetOverviewLoadingText.NotRead(parts),
            OverviewItemsControl.UpdateLayout);

        SetTabStatus(OverviewTab, $"overview: refreshed {ViewerTimeHelper.RefreshedStamp()}");
    }

    /// <summary>
    /// Renders the fleet roll-up above the Overview cards: sets the container's DataContext and swaps the "Needs Attention" ranking against the all-clear
    /// line. The container shows only when there are enabled servers to roll up (#7354).
    /// </summary>
    private void ApplyFleetRollup(FleetRollup rollup, string stillReadingText, string notReadText)
    {
        FleetRollupContainer.DataContext = rollup;
        /* #7354: gated on the enabled fleet, not the servers the search left, so a search that matches
           nothing keeps the Search box on screen to be cleared. */
        FleetRollupContainer.Visibility = OverviewCardView.ShowsRollup(rollup) ? Visibility.Visible : Visibility.Collapsed;

        FleetWorstServersList.Visibility = rollup.HasProblems ? Visibility.Visible : Visibility.Collapsed;
        FleetAdditionalProblems.Visibility =
            rollup.AdditionalProblemCount > 0 ? Visibility.Visible : Visibility.Collapsed;
        /* #2753 review: the all-clear line must not claim "All N healthy" while some of those N have no
           summary this cycle at all (IsAllClear, not HasProblems, is the gate) — and that gap gets its own
           line rather than being silently absorbed into either the healthy or the all-clear text. */
        var stillReading = stillReadingText.Length > 0;
        FleetStillReadingText.Text = stillReadingText;
        FleetStillReadingText.Visibility = stillReading ? Visibility.Visible : Visibility.Collapsed;
        var notRead = notReadText.Length > 0;
        FleetNotReadText.Text = notReadText;
        FleetNotReadText.Visibility = notRead ? Visibility.Visible : Visibility.Collapsed;
        FleetUnknownStatusText.Visibility = rollup.UnreportedCount > 0 ? Visibility.Visible : Visibility.Collapsed;
        FleetAllHealthyText.Visibility = OverviewCardView.ShowsAllClear(rollup, stillReading, notRead) ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>Shows the cards a load has read, sorted, through the filter and the search that are on.</summary>
    internal void ShowOverviewCards(List<ServerSummaryItem> built)
    {
        _overviewPaintPending = false;
        StampTagPills(built);

        /* The full set is the authority; the grid shows whatever the needs-attention filter leaves of it. A
           refresh must not silently drop the filter, so this re-applies it. */
        _overviewCards = ServerOverviewSort.Order(
            built,
            _overviewSortMode,
            s => s.CpuPercentForAlert, s => s.DisplayName, s => s.ServerId, OverviewSeverityRank, s => s.HasAdvisoryTile);
        OverviewLoadingText.Visibility = Visibility.Collapsed;
        ApplyOverviewCardFilter();
    }

    /// <summary>Shows a load's fleet totals (null when their read failed) in the panel, with the cards that load has shown.</summary>
    internal void ShowOverviewTotals(FleetTotals? totals, int registeredCount)
    {
        _overviewRegisteredCount = registeredCount;
        _overviewPanel = new OverviewPanel(_overviewCards, totals, registeredCount, _overviewStillReading, _overviewNotRead);
        ApplyOverviewPanel();
        /* The first load knows the enabled count only here, and the line needs it to see that a server has no card. */
        ApplyOverviewAttentionCount(OverviewItemsControl.Items.Count);
    }

    /// <summary>#11954: shows the cards the first load has so far. The first set (all placeholders) paints at once; each filled card after that
    /// asks for a repaint no sooner than <see cref="OverviewPaintInterval"/> after the last, so a burst of returning reads rebinds the grid once, not
    /// once per server.</summary>
    private void PaintOverviewProgress(IReadOnlyList<ServerSummaryItem> cards)
    {
        _overviewProgress = cards;
        if (_overviewCards.Count == 0)
        {
            ShowOverviewProgress();
            return;
        }

        if (!_overviewPaintPending)
        {
            _overviewPaintPending = true;
            _ = PaintOverviewProgressSoonAsync();
        }
    }

    private async Task PaintOverviewProgressSoonAsync()
    {
        await Task.Delay(OverviewPaintInterval);
        if (_overviewPaintPending)
        {
            _overviewPaintPending = false;
            ShowOverviewProgress();
        }
    }

    private void ShowOverviewProgress()
    {
        var cards = _overviewProgress.ToList();
        StampTagPills(cards);
        _overviewCards = cards;
        OverviewLoadingText.Visibility = Visibility.Collapsed;
        ApplyOverviewCardFilter();
    }

    /// <summary>Empties the Overview: no cards, no roll-up, and no stale authority left behind for the filter
    /// or the tag re-stamp to project from.</summary>
    private void ClearOverviewCards()
    {
        _overviewCards = new List<ServerSummaryItem>();
        _overviewPaintPending = false;
        _overviewPanel = null;
        _overviewRegisteredCount = 0;
        _overviewStillReading = string.Empty;
        _overviewNotRead = string.Empty;
        OverviewLoadingText.Visibility = Visibility.Collapsed;
        _overviewShown.Clear();
        FleetRollupContainer.Visibility = Visibility.Collapsed;
        ApplyOverviewAttentionCount(shown: 0);
    }

    /// <summary>
    /// Projects <see cref="_overviewCards"/> onto the grid through the needs-attention filter (#2424), the one place the bound list is filled.
    /// The predicate is <see cref="FleetRollup.NeedsAttention"/>, so the grid holds exactly the servers the "+N more" counted. The search box
    /// narrows the same projection (#5352, <see cref="OverviewCardView.Project"/>).
    /// </summary>
    private void ApplyOverviewCardFilter()
    {
        var shown = OverviewCardView.Project(_overviewCards, _overviewAttentionOnly, OverviewSearchBox?.Text);

        KeyedList.Apply(_overviewShown, shown, card => card.ServerId);
        ApplyOverviewAttentionCount(shown.Count);
        ApplyOverviewPanel();
    }

    /// <summary>Builds the fleet panel above the grid. A search sums the shown cards it matches, so the panel never counts a server the grid hid.
    /// Without one it shows <see cref="_overviewPanel"/>, which stays on the load before until the totals of the shown cards land (#14125).</summary>
    private void ApplyOverviewPanel()
    {
        var search = OverviewSearchBox?.Text;
        var panel = ServerOverviewFilter.Normalize(search) is null
            ? _overviewPanel
            : new OverviewPanel(_overviewCards, null, _overviewRegisteredCount, _overviewStillReading, _overviewNotRead);
        if (panel is { RegisteredCount: > 0 })
        {
            ApplyFleetRollup(
                OverviewCardView.BuildRollup(panel.Cards, panel.Totals, panel.RegisteredCount, search), panel.StillReading, panel.NotRead);
        }
    }

    /// <summary>Live name/tag filter over the Overview cards (#5352). A cheap in-memory pass over the held
    /// card set, so running it per keystroke is fine; clearing the box restores every card.</summary>
    private void OverviewSearchBox_TextChanged(object sender, TextChangedEventArgs e) => ApplyOverviewCardFilter();

    /// <summary>
    /// Shows what the filter did, beside its toggle, only while the filter or search is on. The colour follows the sentence through
    /// SetResourceReference so it tracks a theme change.
    /// </summary>
    private void ApplyOverviewAttentionCount(int shown)
    {
        var search = OverviewSearchBox?.Text;
        var stillReading = _overviewStillReading.Length > 0;
        var notRead = OverviewCardView.NotAllRead(_overviewNotRead.Length > 0, _overviewCards.Count, _overviewRegisteredCount);
        var text = OverviewCardView.CountText(_overviewCards, shown, _overviewAttentionOnly, search, stillReading, notRead);
        if (text is not null)
        {
            OverviewAttentionCountText.Text = text;
            /* A search's own sentence ("No server matches the search.") is neither a count of problems nor an
               all-clear, so it is neutral, as is an empty grid whose facts are still being read or could not be. The attention sentences
               keep their colour-follows-the-sentence rule. */
            OverviewAttentionCountText.SetResourceReference(
                ForegroundProperty,
                OverviewCardView.IsSearchLine(shown, _overviewAttentionOnly, search, _overviewCards.Count) || ((stillReading || notRead) && shown == 0)
                    ? "ForegroundMutedBrush"
                    : shown > 0 ? "WarningBrush" : "SuccessBrush");
            OverviewAttentionCountText.Visibility = Visibility.Visible;
            return;
        }

        OverviewAttentionCountText.Text = string.Empty;
        OverviewAttentionCountText.Visibility = Visibility.Collapsed;
    }

    /// <summary>The needs-attention toggle: re-projects the grid from the unchanged card set, so turning it off restores the full
    /// fleet without a store round-trip. It has no IsLoaded guard, unlike the sort selector, which needs one because seeding the
    /// ComboBox raises SelectionChanged during construction. Nothing seeds this box, and a guard could only drop a real transition
    /// and leave a ticked box over an unfiltered grid.</summary>
    private void OverviewAttentionOnlyCheck_Changed(object sender, RoutedEventArgs e)
    {
        _overviewAttentionOnly = OverviewAttentionOnlyCheck.IsChecked == true;
        ApplyOverviewCardFilter();
    }

    /// <summary>
    /// "+N more need attention": the servers the ranking's cap could not show. Clicking it turns the filter on rather than
    /// filtering itself, so the state lands in the toggle where the reader can see it and turn it off.
    /// </summary>
    private void FleetAdditionalProblems_Click(object sender, MouseButtonEventArgs e)
    {
        OverviewAttentionOnlyCheck.IsChecked = true;
        e.Handled = true;
    }

    /// <summary>Double-clicking an Overview card opens (or focuses) that server's tab (Lite's rule).</summary>
    private void OverviewCard_MouseLeftButtonDown(object sender, MouseButtonEventArgs e)
    {
        if (e.ClickCount == 2
            && sender is FrameworkElement { DataContext: ServerSummaryItem summary })
        {
            OpenOverviewCard(summary);
        }
    }

    /// <summary>#6138: the Invoke (default action) an automation client sends a card runs the same
    /// <see cref="OpenOverviewCard"/> the double-click runs.</summary>
    private void OverviewItemsControl_ItemInvoked(object? sender, ItemInvokedEventArgs e)
    {
        if (e.Item is ServerSummaryItem summary)
        {
            OpenOverviewCard(summary);
        }
    }

    /// <summary>Opens (or focuses) the tab of the server an Overview card shows: the one body behind the card's
    /// double-click and its Invoke.</summary>
    private void OpenOverviewCard(ServerSummaryItem summary)
    {
        /* Resolved against the whole fleet, so a card click still opens a filtered-out server. */
        var server = _fleet.Find(summary.ServerId);
        if (server is not null)
        {
            OpenServerTab(server);
        }
    }

    /// <summary>
    /// Clicking a "Needs Attention" ranking row opens or focuses that server's tab through the same server-id to sidebar-server
    /// to OpenServerTab hop the Overview cards use (#1427).
    /// </summary>
    private void FleetWorstServer_Click(object sender, MouseButtonEventArgs e)
    {
        if (sender is FrameworkElement { DataContext: FleetRankedServer ranked })
        {
            OpenWorstServer(ranked);
        }
    }

    /// <summary>#6138: Enter on a focused Needs Attention row opens its server's tab, as the click does.</summary>
    private void FleetWorstServer_KeyDown(object sender, KeyEventArgs e)
    {
        if (sender is FrameworkElement { DataContext: FleetRankedServer ranked })
        {
            ServerListKeyboard.HandleKeyDown(e, () => OpenWorstServer(ranked));
        }
    }

    /// <summary>#6138: the Invoke (default action) an automation client sends a Needs Attention row runs the same
    /// <see cref="OpenWorstServer"/> the click and Enter run.</summary>
    private void FleetWorstServersList_ItemInvoked(object? sender, ItemInvokedEventArgs e)
    {
        if (e.Item is FleetRankedServer ranked)
        {
            OpenWorstServer(ranked);
        }
    }

    /// <summary>Opens (or focuses) the tab of the server a Needs Attention row ranks: the one body behind the row's click,
    /// its Enter key and its Invoke.</summary>
    private void OpenWorstServer(FleetRankedServer ranked)
    {
        var server = _fleet.Find(ranked.ServerId);
        if (server is not null)
        {
            OpenServerTab(server);
        }
    }

    // ── Recommendations tab (advise-only cards; own server selector, tab-activation refresh) ─────


    /// <summary>
    /// Reads the latest analysis findings and the per-server analysis-state marker (V19) for the Recommendations tab's server and renders advise-only,
    /// incident-grouped cards. The marker separates the zero-finding cases: "still collecting" (the engine skipped for its 24h data-span gate),
    /// "collection appears broken" (span gate passed, nothing collected, #3524, #3551), and a genuine all-clear.
    /// </summary>
    private async Task LoadRecommendationsAsync()
    {
        if (_dataService is null)
        {
            return;
        }

        var load = _recommendationsOrder.Begin();
        if (_recommendationsLoads.Leaving is { } leaving)
        {
            await leaving;
            /* A pick or a load that came during this wait has its own load. */
            if (!_recommendationsOrder.IsNewest(load))
            {
                return;
            }
        }

        _recommendationsLoadStopped = _recommendationsLeft;
        if (_recommendationsLeft)
        {
            return;
        }

        if (RecommendationsServerSelector.SelectedItem is not DarlingServer server)
        {
            ApplyRecommendationsViewModel(
                RecommendationsViewModel.FromFindings(Array.Empty<ViewerFindingRow>(), string.Empty));
            RecommendationsStatusText.Text = string.Empty;
            return;
        }

        ApplyRecommendationsViewModel(RecommendationsViewModel.Loading());
        await _recommendationsLoads.RunAsync(async left =>
        {
            try
            {
                await LoadRecommendationsAsync(_dataService, server, load, left);
            }
            catch (Exception) when (left.IsCancellationRequested)
            {
                /* The driver can report the cancel as a failure of its own. The load that follows, of a picked server or of the return, owns the tab. */
            }
            catch (Exception ex) when (!_recommendationsOrder.IsNewest(load))
            {
                /* The newer load owns the page and the status bar (#13998). */
                ViewerLogger.Warn("Recommendations", $"an older read failed for {server.DisplayName}: {ex.Message}");
            }
            catch (Exception)
            {
                /* The caller reports the failure. The page must not go on saying that it is loading (#13998). */
                ApplyRecommendationsViewModel(RecommendationsViewModel.Failed());
                throw;
            }
        });
    }

    /// <param name="store">The store to read.</param>
    /// <param name="server">The server picked when the load began.</param>
    /// <param name="load">The load's number in <see cref="_recommendationsOrder"/>.</param>
    /// <param name="left">Cancelled when another server is picked (#13688) or the page is left (#13998). Every read takes it.</param>
    private async Task LoadRecommendationsAsync(ViewerDataService store, DarlingServer server, int load, System.Threading.CancellationToken left)
    {
        var rows = await store.GetLatestFindingsAsync(server.ServerId, left);

        /* Read the per-server analysis-state marker (V19) the Darling service persists after each pass, so
           a zero-finding read on a young deployment renders "still collecting" (the engine skipped for its
           24h data-span gate) instead of a false all-clear, and a window-empty pass (#3524/#3551 — the
           marker's false-with-a-message shape) renders "collection appears broken". The marker ends stored
           findings only when it is a later quiet pass (#13771); any other server with findings shows them. Null (no pass
           has finished), a failed read (#12948) and a pass over hours nothing watched (#13021) are no all-clear. */
        var analysisState = await store.GetAnalysisStateAsync(server.ServerId, left);
        (rows, var analyzedUtc) = RecommendationsViewModel.CurrentFindings(rows, analysisState);

        /* #4766: the Ask-AI prompt names each finding's window in the SELECTED server's local time, so the cards
           take that server's own clock (its time zone where SQL Server reported one, else its offset), from the
           per-server source the viewer's other reads use, and convert each end of the window at its own instant.
           This used to be the viewer machine's offset in force now, added to every window: another zone's clock
           for a server elsewhere, and an hour off for a finding from before a daylight saving change. A server
           with no collected clock yet gets the machine's offset, which is what Server mode shows for it, not UTC. So does one whose clock read failed (#13688). */
        var clocks = new Dictionary<int, PerformanceMonitor.Analysis.Baselines.ServerClock>();
        try
        {
            clocks = await store.GetServerClocksAsync(server.ServerId, left);
        }
        catch (Exception ex) when (!left.IsCancellationRequested)
        {
            ViewerLogger.Warn("Recommendations", $"server clock read failed for {server.DisplayName}: {ex.Message}");
        }

        var serverClock = ViewerTimeHelper.ClockForServerOrMachine(clocks, server.ServerId, TimeZoneInfo.Local, DateTime.UtcNow);

        var unwatchedNote = rows.Count == 0 && analysisState is { ReadFailed: false, InsufficientData: false, WindowEmpty: false }
            ? await store.UnwatchedAnalysisNoteAsync(server.ServerId, server.IsPostgres, analysisState,
                at => ViewerTimeHelper.FormatForDisplay(at, ViewerTimeHelper.DisplayZoneFor(ViewerTimeHelper.CurrentDisplayMode, serverClock), "yyyy-MM-dd HH:mm"), left)
            : null;

        /* #5558: the shared note when this server's node holds a secondary availability group copy of any database. */
        var replicaNote = await store.GetSecondaryReplicaNoteAsync(server.ServerId, left);

        /* The store's forcing and automatic-plan-correction state for the force-plan targets these findings carry: a
           card gives no force statement for a plan the store blocks. A failed read does not fail the tab; the states
           are then null and the reason opens each force-plan card's copy-paste text. */
        var (forcePlanStates, forcePlanStateUnavailableReason) =
            await store.GetForcePlanTargetStatesAsync(server.ServerId, rows, left);

        /* #13634: "Generate now" loads beside the tab's own refresh, and a pick makes every running load out of date. */
        if (!_recommendationsOrder.IsNewest(load))
        {
            return;
        }

        ApplyRecommendationsViewModel(
            RecommendationsViewModel.FromFindings(
                rows, server.DisplayName, serverClock,
                insufficientData: analysisState?.InsufficientData == true,
                insufficientDataMessage: analysisState?.Message,
                windowEmpty: analysisState?.WindowEmpty == true,
                windowEmptyMessage: analysisState?.Message,
                isPostgres: server.IsPostgres,
                forcePlanStates: forcePlanStates,
                forcePlanStateUnavailableReason: forcePlanStateUnavailableReason,
                routingLens: _recommendationsRoutingLens,
                noPassYet: analysisState is null,
                stateReadFailed: analysisState?.ReadFailed == true,
                unwatchedNote: unwatchedNote).WithReplicaNote(RecommendationsViewModel.NoteAboveCards(rows, analysisState, replicaNote)));

        /* #4766: the status line's time and the zone named after it both come from the selected server's clock in
           the display mode now in force. It used to end in a fixed "(local)" on a time that follows the display
           mode, so it was wrong in Server and UTC modes; and its time went through the process-wide clock the
           last server tab set, which may be another server's. */
        RecommendationsStatusText.Text = analyzedUtc is { } analyzed
            ? RecommendationsViewModel.FormatLastAnalyzed(analyzed, ViewerTimeHelper.CurrentDisplayMode)
            : string.Empty;
        /* #6135: an offline server's findings are the last it collected; say so beside the time they came from. */
        RecommendationsStatusText.Text = RecommendationsViewModel.WithOfflineNote(
            RecommendationsStatusText.Text, server.CardStatus == ServerCollectionStatus.Offline);
        if (_generateNowNote is { } note)
        {
            RecommendationsStatusText.Text = $"{note} {RecommendationsStatusText.Text}".TrimEnd();
            _generateNowNote = null;
        }

        SetTabStatus(RecommendationsTab, $"{server.DisplayName}: refreshed {ViewerTimeHelper.RefreshedStamp()}");
    }

    /// <summary>
    /// The picker moved to another server (#13688), so the running loads are cancelled and can no longer draw, and nothing of the server before
    /// stays on the tab. The caller starts the new server's load when the tab is on screen. Off screen, opening the tab does.
    /// </summary>
    private void LeaveRecommendationsServer()
    {
        _recommendationsOrder.Begin();
        _recommendationsLoads.Leave();
        _generateNowNote = null;
        ApplyRecommendationsViewModel(RecommendationsServerSelector.SelectedItem is DarlingServer
            ? RecommendationsViewModel.Loading()
            : RecommendationsViewModel.FromFindings(Array.Empty<ViewerFindingRow>(), string.Empty));
        RecommendationsSectionsList.ItemsSource = null;
        RecommendationsStatusText.Text = string.Empty;
        SetTabStatus(RecommendationsTab, string.Empty);
    }

    private bool RecommendationsShows(DarlingServer server) =>
        (RecommendationsServerSelector.SelectedItem as DarlingServer)?.ServerId == server.ServerId;

    /// <summary>Swaps the visible content region to match the view-model's state (mirrors Lite's ApplyViewModel).</summary>
    private void ApplyRecommendationsViewModel(RecommendationsViewModel vm)
    {
        /* #5558: the availability group note rides with the list or the all-clear, never with a state that replaces them. */
        var replicaNote = vm.State is RecommendationsState.Loaded or RecommendationsState.Empty ? vm.ReplicaNote : null;
        RecommendationsReplicaNoteText.Text = replicaNote ?? string.Empty;
        RecommendationsReplicaNoteText.Visibility = replicaNote is null ? Visibility.Collapsed : Visibility.Visible;

        switch (vm.State)
        {
            case RecommendationsState.Loading:
                RecommendationsLoadingText.Visibility = Visibility.Visible;
                RecommendationsScroll.Visibility = Visibility.Collapsed;
                RecommendationsEmptyText.Visibility = Visibility.Collapsed;
                RecommendationsInsufficientText.Visibility = Visibility.Collapsed;
                RecommendationsWindowEmptyText.Visibility = Visibility.Collapsed;
                break;

            case RecommendationsState.InsufficientData:
                RecommendationsLoadingText.Visibility = Visibility.Collapsed;
                RecommendationsSectionsList.ItemsSource = null;
                RecommendationsScroll.Visibility = Visibility.Collapsed;
                RecommendationsEmptyText.Visibility = Visibility.Collapsed;
                RecommendationsWindowEmptyText.Visibility = Visibility.Collapsed;
                RecommendationsInsufficientText.Text = vm.InsufficientDataMessage;
                RecommendationsInsufficientText.Visibility = Visibility.Visible;
                break;

            case RecommendationsState.WindowEmpty:
                RecommendationsLoadingText.Visibility = Visibility.Collapsed;
                RecommendationsSectionsList.ItemsSource = null;
                RecommendationsScroll.Visibility = Visibility.Collapsed;
                RecommendationsEmptyText.Visibility = Visibility.Collapsed;
                RecommendationsInsufficientText.Visibility = Visibility.Collapsed;
                PerformanceMonitor.Ui.EmptyState.SetMessage(RecommendationsWindowEmptyText, vm.WindowEmptyMessage);
                RecommendationsWindowEmptyText.Visibility = Visibility.Visible;
                break;

            case RecommendationsState.Empty:
                RecommendationsLoadingText.Visibility = Visibility.Collapsed;
                RecommendationsSectionsList.ItemsSource = null;
                RecommendationsScroll.Visibility = Visibility.Collapsed;
                RecommendationsInsufficientText.Visibility = Visibility.Collapsed;
                RecommendationsWindowEmptyText.Visibility = Visibility.Collapsed;
                RecommendationsEmptyText.Text = vm.EmptyMessage;
                RecommendationsEmptyText.Visibility = Visibility.Visible;
                break;

            case RecommendationsState.Loaded:
            default:
                RecommendationsLoadingText.Visibility = Visibility.Collapsed;
                RecommendationsEmptyText.Visibility = Visibility.Collapsed;
                RecommendationsInsufficientText.Visibility = Visibility.Collapsed;
                RecommendationsWindowEmptyText.Visibility = Visibility.Collapsed;
                RecommendationsSectionsList.ItemsSource = vm.Sections;
                RecommendationsScroll.Visibility = Visibility.Visible;
                break;
        }
    }

    /// <summary>The tab's own server selector drives it (independent of the sidebar); reload on change.</summary>
    private async void RecommendationsServerSelector_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_populatingRecoServers)
        {
            return;
        }

        LeaveRecommendationsServer();
        await RefreshVisibleAsync();
    }

    private async void RecommendationsRefresh_Click(object sender, RoutedEventArgs e)
        => await RefreshVisibleAsync();

    /// <summary>
    /// "Generate now": asks the Darling service for an immediate analysis pass through <c>analyze_now</c>, then refreshes the cards. Disabled on a
    /// read-only seat. A timeout surfaces a "still running" note. Once another server is picked the pass goes on, and its end writes nothing on the
    /// tab (#13688). A note that comes while the page is left waits for the load of the return (#13998).
    /// </summary>
    private async void RecommendationsGenerateNow_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService is null || _dataService.IsReadOnly)
        {
            return;
        }

        if (RecommendationsServerSelector.SelectedItem is not DarlingServer server)
        {
            return;
        }

        ApplyGenerateNowState(analyzing: true);
        _generateNowNote = null;
        RecommendationsStatusText.Text = $"Analyzing {server.DisplayName}...";
        try
        {
            var result = await _dataService.RequestAnalyzeNowAsync(server.ServerId);
            string? note = null;
            if (result is null)
            {
                note = $"Generate now at {ViewerTimeHelper.RefreshedStamp()}: the analysis was still running. Refresh for its result.";
            }
            else if (result.Status != ViewerDataService.StatusSucceeded)
            {
                note = $"Generate now at {ViewerTimeHelper.RefreshedStamp()}: the analysis did not complete: {result.ResultStatus}.";
                ViewerLogger.Warn("Recommendations", $"{server.DisplayName}: {note}");
            }

            if (RecommendationsShows(server))
            {
                _generateNowNote = note;
                RecommendationsStatusText.Text = note ?? string.Empty; // stays when the load fails
                var clock = System.Diagnostics.Stopwatch.StartNew();
                try
                {
                    await LoadRecommendationsAsync();
                }
                catch (Exception ex)
                {
                    /* The analysis has its result. Only the read of the cards failed (#13998). */
                    SetTabStatus(RecommendationsTab, ViewerRefreshFailure.Report(FailedTabName(RecommendationsTab), null, clock.ElapsedMilliseconds, ex));
                }
            }
        }
        catch (ViewerReadOnlyException ex)
        {
            MessageBox.Show(ex.Message, "Read-only connection", MessageBoxButton.OK, MessageBoxImage.Warning);
        }
        catch (ViewerSchemaSkewException ex)
        {
            MessageBox.Show(ex.Message, "Store out of date", MessageBoxButton.OK, MessageBoxImage.Warning);
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("Recommendations", $"Generate now failed for {server.DisplayName}: {ex.Message}");
            if (RecommendationsShows(server))
            {
                RecommendationsStatusText.Text = $"Generate now at {ViewerTimeHelper.RefreshedStamp()} failed: {ex.Message}";
                _generateNowNote = _recommendationsLeft ? RecommendationsStatusText.Text : null;
                _recommendationsLoadStopped |= _recommendationsLeft; // the return loads the page and shows the note
            }
        }
        finally
        {
            ApplyGenerateNowState(analyzing: false);
        }
    }

    /// <summary>#8576: "Generate now"'s enabled state and tooltip from the seat and whether its own analysis is in flight (<see cref="ViewerCollectorRun.GenerateNowState"/>).
    /// No store yet reads as read-only, as the button's old enabled check did.</summary>
    private void ApplyGenerateNowState(bool analyzing)
    {
        var (isEnabled, toolTip) = ViewerCollectorRun.GenerateNowState(_dataService?.IsReadOnly != false, analyzing);
        RecommendationsGenerateButton.IsEnabled = isEnabled;
        RecommendationsGenerateButton.ToolTip = toolTip;
    }

    /// <summary>
    /// Copies a card's suggested T-SQL to the clipboard (advise-only). SetDataObject with copy=false
    /// avoids WPF's problematic Clipboard.Flush() (matches the Lite convention).
    /// </summary>
    private void CopyFix_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not FrameworkElement fe || fe.DataContext is not RecommendationCardViewModel card)
        {
            return;
        }

        if (string.IsNullOrEmpty(card.CopyPasteSql))
        {
            return;
        }

        if (ClipboardText.TrySetDataObject(card.CopyPasteSql))
        {
            RecommendationsStatusText.Text = "Fix copied to clipboard.";
        }
        else
        {
            RecommendationsStatusText.Text = "Couldn't copy: the clipboard is in use.";
        }
    }

    /// <summary>Copies a card's MCP investigation prompt to the clipboard (mirrors Lite's Ask AI).</summary>
    private void AskAi_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not FrameworkElement fe || fe.DataContext is not RecommendationCardViewModel card)
        {
            return;
        }

        if (ClipboardText.TrySetDataObject(card.AskAiPrompt))
        {
            RecommendationsStatusText.Text = "AI prompt copied to clipboard.";
        }
        else
        {
            RecommendationsStatusText.Text = "Couldn't copy: the clipboard is in use.";
        }
    }

    /// <summary>
    /// "Open in Active Queries" on an incident card: opens or focuses the finding's server tab (the card carries its server id) and navigates it to
    /// Active Queries over the finding's window. Only incident cards show the button.
    /// </summary>
    private async void OpenInActiveQueries_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not FrameworkElement fe || fe.DataContext is not RecommendationCardViewModel card)
        {
            return;
        }

        if (!card.ShowOpenInActiveQueries)
        {
            return;
        }

        var server = FindManagedServerById(card.ServerId);
        if (server is null)
        {
            RecommendationsStatusText.Text = "Cannot open Active Queries: the finding's server is no longer registered.";
            return;
        }

        /* #6134: the engine of the server the link opens decides the tab; a PostgreSQL server never gets a SQL Server one. */
        var target = RecommendationDeepLink.Resolve(server.IsPostgres, card.Item.RootFactKey);
        if (target == RecommendationLinkTarget.None)
        {
            RecommendationsStatusText.Text = "This PostgreSQL server has no view for that finding.";
            return;
        }

        var (fromUtc, toUtc) = card.DeepLinkWindowUtc();
        var serverTab = OpenServerTab(server);
        if (serverTab is null)
        {
            return;
        }

        try
        {
            if (target == RecommendationLinkTarget.SqlServerActiveQueries)
            {
                await serverTab.DeepLinkToActiveQueriesAsync(fromUtc, toUtc);
            }
            else
            {
                await serverTab.DeepLinkToPgActivityAsync(target, fromUtc, toUtc);
            }
        }
        catch (Exception ex)
        {
            RecommendationsStatusText.Text = $"Open in Active Queries failed for {server.DisplayName}: {ex.Message}";
        }
    }

    /// <summary>
    /// #5847: the Alert Details "open the full chain" action for a Blocking or Deadlocks alert: opens the alert's server tab on its Blocked Process
    /// Reports or Deadlocks grid around the alert's time. Null for any other alert, an unregistered server, or a PostgreSQL server (no Blocking tab).
    /// #7554: it runs after the dialog closes (<see cref="AlertsHistoryTab.ShowDetailDialog"/>) and moves keyboard focus into the server tab, so the
    /// Alert History grid regaining focus does not select it again.
    /// </summary>
    private AlertChainOpener? FullChainOpenerFor(ViewerAlertRow row)
    {
        var server = FindManagedServerById(row.ServerId);
        if (server is null)
        {
            return null;
        }

        /* One choice for the target and the link's text (AlertChainLink.TargetFor), so the label names where it opens. */
        var target = AlertChainLink.TargetFor(row.MetricName, server.IsPostgres);
        if (target is null)
        {
            return null;
        }

        var view = target.View;
        var tab = target.Tab;

        /* #6390 S6: every other metric with a server tab (and a PostgreSQL server's Blocking Detected, which has no Blocked Process
           Reports grid) opens that tab over the same window: the viewer's Triage. */
        if (tab != AlertServerTab.None)
        {
            var (tabFrom, tabTo) = AlertChainLink.WindowUtc(row.AlertTime);
            return new AlertChainOpener(target.Text, async () =>
            {
                try
                {
                    var serverTab = OpenServerTab(server);
                    if (serverTab is not null)
                    {
                        serverTab.MoveFocus(new TraversalRequest(FocusNavigationDirection.First));
                        await serverTab.DeepLinkToTabAsync(tab, tabFrom, tabTo);
                    }
                }
                catch (Exception ex)
                {
                    OnServerTabStatusChanged($"Opening the {tab} tab failed: {ex.Message}");
                }
            });
        }

        var (fromUtc, toUtc) = AlertChainLink.WindowUtc(row.AlertTime);
        return new AlertChainOpener(target.Text, async () =>
        {
            try
            {
                var serverTab = OpenServerTab(server);
                if (serverTab is not null)
                {
                    serverTab.MoveFocus(new TraversalRequest(FocusNavigationDirection.First));
                    await serverTab.DeepLinkToIncidentAsync(view, fromUtc, toUtc);
                }
            }
            catch (Exception ex)
            {
                OnServerTabStatusChanged($"Opening the {view} view failed: {ex.Message}");
            }
        });
    }

    /// <summary>Finds a registered server by id in the Recommendations tab's own selector list (populated
    /// from the same managed-server set as the sidebar); null when the server is no longer registered.</summary>
    private DarlingServer? FindManagedServerById(int serverId)
        => RecommendationsServerSelector.ItemsSource is IEnumerable<DarlingServer> servers
            ? servers.FirstOrDefault(s => s.ServerId == serverId)
            : null;

    // ── Settings ─────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Opens the Settings window (port of Lite's SettingsWindow), which persists app settings and Credential Manager secrets
    /// itself. Viewer preferences come back in <see cref="SettingsWindow.Result"/> and seed only newly opened server tabs.
    /// The store connection feeds "Manage Mute Rules" (null disables it).
    /// <para>#2715: persisting the result depends only on whether Save produced one
    /// (<see cref="ShouldPersistViewerPreferences"/>), not on <c>ShowDialog()</c>, so a store-write failure such as
    /// <see cref="ViewerReadOnlyException"/> cannot discard a local preference. The result is captured before the store write.</para>
    /// </summary>
    private void SettingsButton_Click(object sender, RoutedEventArgs e)
    {
        /* Hand the current managed-server list to the collector-schedule editor's per-server scope. */
        /* The schedule editor edits CONFIG, so it must see every server — a filtered sidebar must never
           mean you cannot edit the schedule of a server it happens to be hiding. */
        var settings = new SettingsWindow(_preferences, _appSettingsStore, _dataService, _fleet.All) { Owner = this };
        settings.ShowDialog();
        if (ShouldPersistViewerPreferences(settings.Result))
        {
            _preferences = settings.Result!;
            if (!_preferencesStore.Save(_preferences))
            {
                WarnSettingNotSaved("default time range and auto-refresh", _preferencesStore.FilePath);
            }
        }

        /* Re-seed the runtime settings the viewer honors from whatever the window persisted (it self-saves):
           the CSV export separator (next export) and the Server/Local/UTC time-display mode. If the mode
           changed there, sync every open tab's picker and reload the visible tab so its timestamps re-render. */
        var reloaded = _appSettingsStore.Load();
        ViewerExportSettings.Apply(reloaded);
        /* Re-seed the new-mute-rule default expiration + dismiss/mute logging opt-in in case the operator changed them. */
        MuteRuleEditDialog.DefaultExpiration = reloaded.MuteRuleDefaultExpiration;
        AlertsHistoryTab.LogDismissals = reloaded.LogAlertDismissals;
        /* Re-seed the runtime tray/toast knobs so a change takes effect immediately (the tray reads
           _minimizeToTray live). Minimize-to-tray is viewer-local (the reloaded file); the alerts-master +
           "Tray notification cooldown" the window just wrote to the STORE are re-read from there. */
        _minimizeToTray = reloaded.MinimizeToTray;
        /* The toast-settings read and the display-mode tab reload below are both fired unawaited, so they
           are in flight together whenever the mode changed. */
        using var readFanOut = ViewerReadFanOut.Of(2);
        _ = RefreshAlertToastSettingsFromStoreAsync();
        /* Re-apply the fleet refresh interval to the live shell timers so a change takes effect immediately
           (the connection timeout is a connect-time setting and applies on the next viewer launch). */
        _refreshInterval = TimeSpan.FromSeconds(reloaded.NocRefreshIntervalSeconds);
        if (_refreshTimer is not null)
        {
            _refreshTimer.Interval = _refreshInterval;
        }
        if (_overviewTimer is not null)
        {
            _overviewTimer.Interval = _refreshInterval;
        }
        var previousMode = ViewerTimeHelper.CurrentDisplayMode;
        ApplyTimeDisplayMode(reloaded.TimeDisplayMode);
        if (ViewerTimeHelper.CurrentDisplayMode != previousMode)
        {
            SyncDisplayModeToOpenTabs(ViewerTimeHelper.CurrentDisplayMode);
            _ = LoadVisibleTabAsync();
        }
    }

    /// <summary>
    /// Whether <see cref="SettingsWindow.Result"/> is written to the local <see cref="ViewerPreferencesStore"/> (#2715): only when Save produced one,
    /// whatever the store write did.
    /// </summary>
    internal static bool ShouldPersistViewerPreferences(ViewerPreferences? result) => result is not null;

    // ── About ────────────────────────────────────────────────────────────────────────

    /// <summary>Opens the viewer's About dialog (app name, version, copyright, links).</summary>
    private void AboutButton_Click(object sender, RoutedEventArgs e)
    {
        var about = new AboutWindow { Owner = this };
        about.ShowDialog();
    }

    /// <summary>
    /// The one window-restore path for the tray, minimize-to-tray restore and the single-instance second launch. A tray-hidden window has
    /// Visibility=Hidden, and only <see cref="Window.Show"/> re-runs layout and render (a raw Win32 ShowWindow leaves it blank, Lite #1050). UI thread.
    /// </summary>
    public void SurfaceWindow()
    {
        /* #9735: a minimized window goes back to the state it had before it was minimized (Maximized by default),
           so a window that was Normal does not come back Maximized. A window that is not minimized keeps its state.
           #9886: the window is shown first and its handle restored when it is still minimized, because setting the state on a
           window the tray hid leaves a Normal window minimized. */
        _windowState.ShowRestored(this);
        Activate();
        /* Nudge to the top without pinning topmost. */
        Topmost = true;
        Topmost = false;
    }

    /// <summary>The last non-minimized window state, which <see cref="SurfaceWindow"/> restores to (#9735).</summary>
    private readonly WindowStateMemory _windowState = new();

    /// <summary>
    /// The full-window message state. <paramref name="details"/> is the non-secret configuration block (#1954), null only without configuration context.
    /// Connection and config failures go through <see cref="ShowConnectionFailure"/>, pinned by <c>ViewerConfigDiagnosticsTests</c>.
    /// </summary>
    private void ShowMessage(string message, string? details)
    {
        MessageText.Text = message;
        MessageDetailsText.Text = details ?? "";
        MessageRetryText.Visibility = Visibility.Collapsed;
        MessageDetailsPanel.Visibility = string.IsNullOrWhiteSpace(details) ? Visibility.Collapsed : Visibility.Visible;
        _storeUnavailable = true;
        ApplyStoreUnavailableShell();
        StatusText.Text = "";
    }

    /// <summary>Takes the full-window message down and re-enables the store-dependent shell, after a server-list read
    /// that succeeded while the message was up.</summary>
    private void ClearStoreUnavailable()
    {
        _storeUnavailable = false;
        ApplyStoreUnavailableShell();
    }

    /// <summary>The retry of the server-list read while the message is up for that read's failure. Single-flight: the
    /// guard is tested and claimed here, ahead of the await, so a tick that fires while a retry is still running drops.
    /// A failed retry re-shows the message and the next tick tries again.</summary>
    private async Task RetryServerListAsync()
    {
        if (_storeRetryInFlight)
        {
            return;
        }

        _storeRetryInFlight = true;
        try
        {
            await LoadServersAsync(preserveSelection: true);
        }
        finally
        {
            _storeRetryInFlight = false;
        }
    }

    /// <summary>
    /// Applies <see cref="StoreUnavailableShell"/>: the failure message over the content column unless the Plan
    /// Viewer is showing, and the store-dependent sidebar entries disabled (#4648).
    /// </summary>
    private void ApplyStoreUnavailableShell()
    {
        bool planViewerShowing = MainTabs.Visibility == Visibility.Visible
            && MainWindowPlanViewerTab.Visibility == Visibility.Visible
            && MainWindowPlanViewerTab.IsSelected;
        MessageOverlay.Visibility = StoreUnavailableShell.OverlayVisible(_storeUnavailable, planViewerShowing)
            ? Visibility.Visible : Visibility.Collapsed;
        bool enabled = !_storeUnavailable;
        foreach (UIElement entry in new UIElement[]
                 {
                     AddServerSidebarButton, AddMultipleServersSidebarButton, ManageServersSidebarButton,
                     ManageTagsSidebarButton, ManageQueryTagsSidebarButton, WebAccessGroupsSidebarButton, McpTokensSidebarButton, AdvancedWebAccessCheckBox, ImportSettingsSidebarButton, SettingsSidebarButton,
                     ServerSearchRow, ServerList,
                 })
        {
            entry.IsEnabled = enabled;
        }
    }

    /// <summary>
    /// A connection or configuration failure: the message plus which darling.json the viewer read and what it parsed (#1954).
    /// The log is flushed at once because a stuck viewer is usually killed before the 5-second timer fires.
    /// </summary>
    private void ShowConnectionFailure(string message)
    {
        ViewerLogger.Error(ViewerConfigDiagnostics.LogSource, message);
        ViewerLogger.Flush();

        /* While the page is already up, its details box can hold a self-test report below the configuration block. Keep it. */
        ShowMessage(message, _storeUnavailable ? MessageDetailsText.Text : _connectionDiagnostics);
    }

    /// <summary>Writes one diagnostic line per entry under the shared config tag, so an operator can grep one source.</summary>
    private static void LogDiagnostics(IReadOnlyList<string> lines)
    {
        foreach (var line in lines)
        {
            ViewerLogger.Info(ViewerConfigDiagnostics.LogSource, line);
        }
    }

    /// <summary>
    /// The layered store-connection self-test (#1954): DNS, TCP, TLS, auth, schema gate, against the connection string the failed connect used. A re-run
    /// replaces the report. The probe core never throws, and the catch is a UI-thread backstop.
    /// </summary>
    private async void OnRunSelfTestClick(object sender, RoutedEventArgs e)
    {
        if (string.IsNullOrWhiteSpace(_storeConnectionString))
        {
            /* No connection string means config never resolved (e.g. darling.json missing) — there
               is nothing to probe, and the overlay message already says what to fix. */
            ViewerLogger.Warn(ViewerConfigDiagnostics.LogSource,
                "Self-test requested, but no store connection string resolved. Fix the configuration first.");
            return;
        }

        RunSelfTestButton.IsEnabled = false;
        var originalContent = RunSelfTestButton.Content;
        RunSelfTestButton.Content = "Testing…";
        try
        {
            var results = await StoreConnectionSelfTest.RunAsync(_storeConnectionString);
            var report = StoreConnectionSelfTest.FormatReport(results);

            foreach (var line in report.Split('\n'))
            {
                ViewerLogger.Info(ViewerConfigDiagnostics.LogSource, line.TrimEnd());
            }

            ViewerLogger.Flush();

            /* Splice over a previous run's report (the header is the core's public seam), keep
               whatever configuration block was already showing above it. */
            var current = MessageDetailsText.Text ?? "";
            var previousReport = current.IndexOf(StoreConnectionSelfTest.ReportHeader, StringComparison.Ordinal);
            var baseText = (previousReport >= 0 ? current[..previousReport] : current).TrimEnd();
            MessageDetailsText.Text = baseText.Length == 0
                ? report
                : baseText + Environment.NewLine + Environment.NewLine + report;
            MessageDetailsPanel.Visibility = Visibility.Visible;
        }
        catch (Exception ex)
        {
            ViewerLogger.Error(ViewerConfigDiagnostics.LogSource, "Connection self-test failed to run", ex);
        }
        finally
        {
            RunSelfTestButton.Content = originalContent;
            RunSelfTestButton.IsEnabled = true;
        }
    }

    /// <summary>Copies the failure message plus the configuration block, so a bug report carries both.</summary>
    private void OnCopyDiagnosticsClick(object sender, RoutedEventArgs e)
    {
        try
        {
            if (!ClipboardText.TrySetText(string.Join(Environment.NewLine + Environment.NewLine, MessageText.Text, MessageDetailsText.Text)))
            {
                ViewerLogger.Warn(ViewerConfigDiagnostics.LogSource, "Copying the diagnostics failed: the clipboard is in use.");
            }
        }
        catch (Exception ex)
        {
            /* Another process can hold the clipboard open; a failed copy must not take the window down. */
            ViewerLogger.Warn(ViewerConfigDiagnostics.LogSource, $"Copying the diagnostics failed: {ex.Message}");
        }
    }

    private async void OnClosed(object? sender, EventArgs e)
    {
        _refreshTimer?.Stop();
        _overviewTimer?.Stop();
        _resumeGuard?.Dispose();
        _trayService?.Dispose();
        await _closing.CancelAsync();

        if (_dataService is not null)
        {
            await _dataService.DisposeAsync();
        }
    }
}
