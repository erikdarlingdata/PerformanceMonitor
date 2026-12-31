/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Threading.Tasks;
using System.Linq;
using System.Xml.Linq;
using System.Net;
using System.Threading;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Threading;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
/* Type alias (not a namespace import) so PerformanceMonitor.Alerting's CpuAlertMode enum can never
   collide with this app's own CpuAlertMode. */
using AlertEngine = PerformanceMonitor.Alerting.AlertEngine;
using FailedSendRetryTracker = PerformanceMonitor.Alerting.FailedSendRetryTracker;
using AlertReadFailureCounter = PerformanceMonitor.Alerting.AlertReadFailureCounter;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitorLite;

public partial class MainWindow : Window
{
    private readonly DuckDbInitializer _databaseInitializer;
    private readonly ServerManager _serverManager;
    private readonly ProfileManager _profileManager;
    private readonly ScheduleManager _scheduleManager;
    private RemoteCollectorService? _collectorService;
    private CollectionBackgroundService? _backgroundService;
    private AnalysisNotificationService? _analysisNotificationService;
    /* The app-lifetime token, cancelled once at the close. It exists before the start's first wait, so a tab opened during the start has it (#14064). */
    private readonly CancellationTokenSource _backgroundCts = new();
    private SystemTrayService? _trayService;
    private WindowResumeGuard? _resumeGuard;
    private readonly Dictionary<string, TabItem> _openServerTabs = new();
    private readonly Dictionary<string, Task> _openingServers = new();   // server ids whose tab is not added yet (#13517)

    /// <summary>The connection check an open waits for, the server manager's own unless a test sets it.</summary>
    internal Func<string, Task<ServerConnectionStatus>>? CheckServerOnOpen { get; set; }

    /* What the status bar says after the server's first collection ("Data loaded", or the collection error), by server id.
       Switching to a server's tab words the status bar from this, so "Data loaded" is not lost on the way back (F19). */
    private readonly Dictionary<string, string> _serverStatusSuffix = new();

    private const string ReadyCollectionActive = "Collection active";
    private const string ReadyCollectionStarting = "Collection starting";

    /// <summary>
    /// The status bar's text once the window is up: "Collection active" when a collection cycle has run or is running, else
    /// "Collection starting", so it agrees with the Collection segment beside it instead of calling collection active while that
    /// segment still says it is starting.
    /// </summary>
    private string ReadyStatusText() =>
        _backgroundService is { } service && (service.IsCollecting || service.LastCollectionTime.HasValue) ? ReadyCollectionActive : ReadyCollectionStarting;

    /// <summary>The status timer's promotion of "Collection starting" to "Collection active" once the first cycle runs. Any other text in the bar is left as it is.</summary>
    private void PromoteReadyStatus()
    {
        if (StatusText.Text == ReadyCollectionStarting) StatusText.Text = ReadyCollectionActive;
    }

    /// <summary>
    /// The status bar text for a connected server tab: "Connected to X", plus " - Data loaded" (or the collection error)
    /// once the server's first collection has finished. One wording for the moment the tab opens and every later switch to it.
    /// </summary>
    internal static string ConnectedStatusText(string displayName, string? suffix) =>
        suffix == CollectionOffSuffix ? $"Collection is off for {displayName}"
        : string.IsNullOrEmpty(suffix) ? $"Connected to {displayName}" : $"Connected to {displayName} - {suffix}";

    /// <summary>#12900: the suffix of a server whose collection is off and that has no data: the bar says only that.</summary>
    internal const string CollectionOffSuffix = "Collection is off";

    /// <summary>
    /// The status bar text for a server tab whose server the last connection check could not reach (#8304): the server is named
    /// and called offline, with no "Connected" and no "Data loaded", since the collectors that just ran reached nothing. The
    /// tab still shows the stored data. Kept short on purpose: at the 900 px minimum width with the sidebar open, the bar leaves
    /// this text about 120 px beside its four counters, and a longer sentence lost its ending there.
    /// </summary>
    internal static string OfflineStatusText(string displayName) => $"Offline: {displayName}";

    /// <summary>
    /// The status bar text for a server tab, from the server's cached connection status (#8304): <see cref="OfflineStatusText"/> when
    /// the last check failed, else <see cref="ConnectedStatusText"/> with the tab's collection suffix. Pure, so the three places that
    /// word the bar (a tab switch, the end of the tab's first collection, and the 30-second connection check) cannot disagree.
    /// </summary>
    internal static string ServerTabStatusText(bool? isOnline, string displayName, string? suffix) =>
        isOnline == false && suffix != CollectionOffSuffix ? OfflineStatusText(displayName) : ConnectedStatusText(displayName, suffix);

    /// <summary>The server list and connection-status cache this window reads; the status bar is worded from it.</summary>
    internal ServerManager ServerManager => _serverManager;

    /* #8304: what WordSelectedServerTabStatus last wrote, and the IsOnline it wrote it from. The connection check re-words the bar
       only while it still shows that text, or once the cached IsOnline has moved on from it, so a message another path put there
       (a failed refresh, the server-removal report, "Collecting data from X...") stands until the server's status changes. */
    private string? _wordedStatusText;
    private bool? _wordedStatusIsOnline;

    /// <summary>
    /// Words the status bar for the selected server tab from its server's cached connection status and its collection suffix (#8304),
    /// on a tab switch and when the tab's first collection ends. Another selected tab (Overview, Alerts) leaves the bar as it is.
    /// </summary>
    internal void WordSelectedServerTabStatus()
    {
        if (ServerTabControl.SelectedItem is TabItem { Content: ServerTab serverTab })
        {
            _serverStatusSuffix.TryGetValue(serverTab.Server.Id, out var suffix);
            if (suffix == CollectionOffSuffix && serverTab.Server.IsEnabled)
                suffix = null;
            _wordedStatusIsOnline = _serverManager.GetConnectionStatus(serverTab.Server.Id).IsOnline;
            _wordedStatusText = ServerTabStatusText(_wordedStatusIsOnline, serverTab.Server.DisplayNameWithIntent, suffix);
            StatusText.Text = _wordedStatusText;
        }
    }

    /// <summary>
    /// The connection check's half (#8304): re-words the selected server tab's status bar when the bar still shows the text
    /// <see cref="WordSelectedServerTabStatus"/> last wrote, or when the server's cached IsOnline differs from the value that text
    /// was worded from, so a server that goes down while its tab is open reads Offline on the next check and one that comes back
    /// reads Connected again, while a message another path put on the bar stands until then.
    /// </summary>
    private void FollowSelectedServerTabStatus()
    {
        if (ServerTabControl.SelectedItem is not TabItem { Content: ServerTab serverTab })
        {
            return;
        }

        var isOnline = _serverManager.GetConnectionStatus(serverTab.Server.Id).IsOnline;
        if (StatusText.Text == _wordedStatusText || isOnline != _wordedStatusIsOnline)
        {
            WordSelectedServerTabStatus();
        }
    }

    /// <summary>Runs the connection check the status timer runs, for a test that flips a cached status and reads the bar.</summary>
    internal void RunConnectionCheck() => CheckConnectionsAndNotify();
    private readonly Dictionary<string, (Action<int, int, DateTime?> AlertCounts, Action<PerformanceMonitor.Ui.TimeRangeSpec> ApplyTimeRange, Func<Task> ManualRefresh)> _tabEventHandlers = new();
    /* Server tab badge state for the non-blocking/deadlock conditions (#754/#749), keyed by the
       ServerConnection GUID (the same key as _openServerTabs). The alert sweep sets these; both the
       blocking/deadlock tab refresh and the sweep funnel through UpdateTabBadge, so the badge
       reflects all conditions. _lastBadgeCounts lets the sweep re-render with the last-known
       blocking/deadlock counts seen by the tab refresh. */
    private readonly Dictionary<string, bool> _badgeLowDisk = new();
    private readonly Dictionary<string, bool> _badgeFailedJob = new();
    private readonly Dictionary<string, (int Blocking, int Deadlock, DateTime? LatestEvent)> _lastBadgeCounts = new();
    private readonly Dictionary<string, bool> _previousConnectionStates = new();

    /// <summary>When the last down alert (Lost / AlreadyDownAtFirstSight / StillDown) fired per server —
    /// the re-fire clock for <see cref="PerformanceMonitor.Common.ConnectionAlertPolicy"/> (#1659).
    /// Stamped when a down alert is sent, whatever the send then reports, and cleared on Restored.</summary>
    private readonly Dictionary<string, DateTime> _lastConnectionDownAlertUtc = new();

    /// <summary>When a "Server Unreachable" that no channel delivered is due again, per server (#4795). Passed
    /// to <see cref="PerformanceMonitor.Common.ConnectionAlertPolicy.Decide"/> through
    /// <see cref="_connectionAlertSends"/>, recorded from the send's answer, and cleared on a restore or when the
    /// server is removed.</summary>
    private readonly FailedSendRetryTracker _connectionAlertRetries = new();

    /// <summary>The servers whose "Server Unreachable" send has not answered yet (#4795). While a server is in
    /// here its retry is not offered to the policy, so a slow send is not followed by a second copy of itself on the
    /// next tick. Added right before the send is handed to <see cref="NoteConnectionAlertSentAsync"/>, removed in
    /// that step's <c>finally</c>.</summary>
    private readonly ConnectionAlertSendsInFlight _connectionAlertSends = new();
    private readonly Dictionary<string, bool> _previousCollectorErrorStates = new();
    private readonly Dictionary<string, bool> _previousXeSessionFailureStates = new();
    private readonly DispatcherTimer _statusTimer;
    /* #10946: whether the status timer's tick runs the Overview refresh. */
    private readonly OverviewRefreshGate _overviewRefreshGate = new();
    /* #11847: the post-round alert checks, in sequence. Created on first use, on the UI thread. */
    private AlertSweepRunner? _alertSweeps;

    /* #8533: the collection label's own tick. Its age is worded to the second and a cycle ends once a minute, so the 30 second
       status timer alone would repaint it at the same two points of every cycle. StartCollectionStatus starts it. */
    internal DispatcherTimer CollectionAgeTimer { get; } = new() { Interval = CollectionStatusLabel.AgeTick };

    /* True while the status bar shows that the local database stopped collection: the label's tick leaves the field alone then. */
    private bool _collectionStoppedShown;
    private LocalDataService? _dataService;
    /* Phase-5 slice B: the alert loop's collected-store reads go through this seam (see
       LiteAlertReadAdapter); the shared engine (slice D) consumes the same surface. */
    private LiteAlertReadAdapter? _alertReadAdapter;
    /* Phase-5 forwarding: the shared alert engine — the same evaluation code the headless Darling
       service runs. It owns ALL per-check state the old loop kept in dictionaries here (cooldown
       stamps, active-condition flags, #1091 edge-trigger watermarks, the #754 low-disk worsening
       gate) and the #1145 restart-surviving watermark seed/persist through LiteAlertStateStore;
       Lite-specific delivery (tray/badges/#1141 split) lives behind LiteAlertDeliverer. */
    private AlertEngine? _alertEngine;

    /// <summary>#1696: Availability Group alert state, per AG grain. Not part of the shared AlertEngine
    /// because AG health is judged off the COLLECTED ag_* snapshots rather than the engine's live
    /// per-server snapshot — the same reason Darling keeps it in its self-alert evaluator rather than the
    /// engine. The decisions themselves are the shared PerformanceMonitor.Common.AgAlertPolicy, so both apps
    /// fire on identical rules under identical metric names.</summary>
    private readonly Services.AgAlertEvaluator _agAlertEvaluator;
    private readonly Services.DagAlertEvaluator _dagAlertEvaluator = new();
    private Services.AgentIdentityAlertEvaluator? _agentIdentityAlerts;

    /// <summary>#5642: when the current connection to each server began collecting, the alert snapshot's
    /// <c>WatchingSinceUtc</c>. Keyed by the connection's id, the key <see cref="_previousConnectionStates"/> uses.</summary>
    private readonly Services.WatchingSinceTracker _watchingSince = new();
    private McpHostService? _mcpService;
    private readonly AlertStateService _alertStateService = new();
    private readonly IAlertSettings _alertSettings = new AppAlertSettings();
    private readonly MuteRuleService _muteRuleService;
    /// <summary>#5750: the scoped notification-route store, for the Settings window (its writes invalidate the route cache).</summary>
    internal DuckDbNotificationRouteStore NotificationRouteStore { get; private set; } = null!;
    private Func<IReadOnlyList<NotificationRoute>>? _routeLoader;

    /// <summary>The Level 1 investigation store (#5820): Lite's DuckDB twin of Darling's, behind the shared interface the
    /// route list (its use counts), the dispatcher and the MCP tools read.</summary>
    internal IInvestigationRequestStore InvestigationStore { get; private set; } = null!;

    /// <summary>The approve screen's store (#5903): the same DuckDB store, reached by the Settings window only.</summary>
    internal IInvestigationNoteStore InvestigationNoteStore { get; private set; } = null!;
    /* #5820: the mcp_data_detail level of the running MCP host, for the webhook token's brief; the setting's default (full)
       while no host runs. Set when the host starts and reset when it stops. */
    private McpDataDetail _mcpDataDetail = McpDataDetail.Full;
    /* #6066: Lite's pseudonym key (Windows Credential Manager, PerformanceMonitorLite_PseudonymKey), read the first time a metadataOnly answer or webhook needs it.
       One source for the MCP host and the webhook token, so both show one login as one pseudonym. */
    private readonly Services.LitePseudonymKeySource _pseudonymKeys = new(
        new Services.CredentialManagerPseudonymKeyVault(new Services.CredentialService(new AppLoggerAdapter<Services.CredentialService>())),
        message => AppLogger.Warn("MCP", message));
    /* #5820: the investigation expiry sweep's loop, started with the background service and ended by the same token. */
    private Task? _investigationSweepLoop;
    private EmailAlertService _emailAlertService;

    /// <summary>The webhook service the email service fans out to, held so the status timer can read each
    /// channel's failures in a row (#4750) — the counts were otherwise read only by tests.</summary>
    private readonly WebhookAlertService _webhookAlertService;

    /// <summary>Which webhook channels are currently announced as failing (#4750), by channel name — the edge
    /// state for <see cref="CheckWebhookChannelsAndNotify"/>, the <see cref="_previousConnectionStates"/> idiom.</summary>
    private readonly Dictionary<string, bool> _webhookChannelFailing = new(StringComparer.Ordinal);
    /* Held so the engine's edge-trigger watermark seed/persist (#1145, via LiteAlertStateStore)
       shares one store with the webhook cooldown seeding below. */
    private readonly DuckDbAlertHistoryStore _alertHistoryStore;

    public MainWindow()
    {
        InitializeComponent();
        /* #9853: the phases of this constructor, in the start-up timeline the store open reports. */
        Helpers.StartupTimeline.MarkPhase("MainWindow InitializeComponent");
        _windowState.Attach(this);
        OverviewItemsControl.ItemsSource = _overviewShown;
        LoadOverviewSortMode();
        /* #8221: a card's band brushes are read from the theme when it is bound, so a theme change makes every card read them again. */
        ThemeManager.ThemeChanged += _ => _overviewSummaries.ForEach(card => card.NotifyStamped());

        // Initialize services (with loggers wired to AppLogger)
        _databaseInitializer = new DuckDbInitializer(App.DatabasePath, new AppLoggerAdapter<DuckDbInitializer>());
        /* #12042: a store found damaged stops collection. The status bar says so and so does a tray balloon. Reads fail in many places and none
           shares a catch, so the one process hook sees the DuckDB error where it is thrown. */
        _databaseInitializer.StoreDamaged += OnStoreDamaged;
        AppDomain.CurrentDomain.FirstChanceException += _databaseInitializer.OnFirstChanceException;
        /* Webhook service is constructed first and injected into the email service
           (Plan E E3c): the shared send core fans out to it. The history store is shared
           by both so the webhook service can seed its cooldown across restart (#1145). */
        _alertHistoryStore = new DuckDbAlertHistoryStore(_databaseInitializer);
        /* #7068: the AG Sync Fell Behind seed reads the same history, so a standing lag is not announced again after a restart. */
        _agAlertEvaluator = new Services.AgAlertEvaluator(history: _alertHistoryStore);
        _webhookAlertService = new WebhookAlertService(
            _alertSettings, EmailAlertService.Branding, new AppLoggerAdapter<WebhookAlertService>(), _alertHistoryStore);
        /* #5820: the investigation store is built before the email service, which opens requests in it through the shared
           dispatch core. The core reads the agent routes through _alertSettings (the route cache the route store below
           fills); Lite has no wait tool, so the open signal is null. The webhook token's brief is masked at the running
           MCP host's mcp_data_detail, and at that setting's default (full) while no host runs. */
        var duckInvestigationStore = new DuckDbInvestigationStore(_databaseInitializer,
            serverNames: InvestigationServerNameLookup.FromServerManager(() => _serverManager));
        InvestigationStore = duckInvestigationStore;
        InvestigationNoteStore = duckInvestigationStore;
        var investigationStore = InvestigationStore;
        _emailAlertService = new EmailAlertService(
            _alertSettings,
            _alertHistoryStore,
            _webhookAlertService,
            new AppLoggerAdapter<EmailAlertService>(),
            new InvestigationDispatchCore(
                investigationStore.OpenOrJoinAsync, _alertSettings, new AppLoggerAdapter<InvestigationDispatchCore>(), opened: null, keys: _pseudonymKeys,
                /* #6596: an alert whose story is recurring at this hour opens no request; the skip is journaled. */
                recurringSkipped: duckInvestigationStore.RecordRecurringSkipAsync),
            /* #7217: the alert path can run on the dispatcher, and this read takes the store read lock, which waits without limit
               while an archival holds the write lock. Task.Run keeps that wait off the UI thread. */
            (requestId, token) => Task.Run(() => investigationStore.ReadRequestAsync(requestId, token), token),
            () => _mcpDataDetail);
        _muteRuleService = new MuteRuleService(
            new DuckDbMuteRuleStore(_databaseInitializer),
            new AppLoggerAdapter<MuteRuleService>());
        Helpers.StartupTimeline.MarkPhase("MainWindow alert, investigation and mute services");
        _serverManager = new ServerManager(App.SharedConfigDirectory, logger: new AppLoggerAdapter<ServerManager>()) { MuteRules = _muteRuleService };
        Helpers.StartupTimeline.MarkPhase("ServerManager load");
        /* #5750: the scoped notification routes. Any route, tag or server edit invalidates the cache, which starts one
           background reload (see NotificationRouteCache); a read that still finds it stale reloads on the calling thread.
           Task.Run keeps that reload off the UI thread's synchronization context. */
        /* The route secrets go to CredentialService.TrySaveCredential (RouteSecretAccess), the same write App.SaveWebhookUrl
           uses (#5772), so a refused save names Windows's reason in the edit dialog and the route stays unchanged (#5750);
           a value of up to CredentialStore.MaxSecretLength characters is stored. */
        NotificationRouteStore = new DuckDbNotificationRouteStore(
            _databaseInitializer,
            _serverManager.GetKnownServerIds,
            RouteSecretAccess.CredentialManager());
        var routeStore = NotificationRouteStore;
        /* The loader is installed in MainWindow_Loaded, right after the store is initialized: installing it here primed a load
           against a store that did not have notification_routes yet (#6458). */
        _routeLoader = () => Task.Run(() => routeStore.ListAsync()).GetAwaiter().GetResult();
        /* The edition comes from _engineEditions, the same as the alert sweep's: the live status when it has read
           one, else the edition seeded from the store in MainWindow_Loaded. */
        PerformanceMonitorLite.Analysis.AnalysisService.SeparatelyMonitoredDatabasesProvider = serverId =>
            _engineEditions.SeparatelyMonitoredDatabasesOrNull(
                serverId, _serverManager.GetAllServers(), id => _serverManager.GetConnectionStatus(id).SqlEngineEdition);
        // Two-phase wiring (§3.1): build the ProfileManager (one-way ServerManager injection for the
        // referential-integrity query), then late-inject it back as the ServerManager's IProfileLookup
        // so CheckConnectionAsync resolves profile-backed servers through the same fail-closed logic.
        // Coupling stays acyclic: ServerManager → IProfileLookup ← ProfileManager, ProfileManager → ServerManager.
        _profileManager = new ProfileManager(_serverManager, new AppLoggerAdapter<ProfileManager>());
        _serverManager.ProfileLookup = _profileManager;
        /* #4938: with the app's logger, a run time that is ignored (a value that is not HH:MM, or a time on an hourly collector)
           is written to the log as a warning that names the collector, not dropped without a word. */
        _scheduleManager = new ScheduleManager(App.ConfigDirectory, new AppLoggerAdapter<ScheduleManager>());
        /* #4999: every LocalDataService judges a collector by the interval it is scheduled at on that server, whoever
           builds it (the Collection Health tab builds its own, as do five other places), not only the MCP host's
           instance. Wired once here, beside the managers it answers from, and read by each instance where it is used. */
        LocalDataService.DefaultCollectorFrequencyMinutes = (serverId, collector) =>
            _scheduleManager.GetFrequencyForStorageServer(_serverManager, serverId, collector);
        /* #9139: a collector that is switched off gets no newer reading, so the Overview CPU bound reads it. */
        LocalDataService.DefaultCollectorEnabled = (serverId, collector) =>
            _scheduleManager.IsCollectorEnabledForStorageServer(_serverManager, serverId, collector);

        // Status bar update timer
        _statusTimer = new DispatcherTimer { Interval = TimeSpan.FromSeconds(30) };
        _statusTimer.Tick += async (s, e) =>
        {
            UpdateStatusBar();
            /* #10946: the tick's refresh is skipped when no collector round has finished since the last one. */
            await RefreshOverviewAsync(manual: false);
            CheckConnectionsAndNotify();
            CheckWebhookChannelsAndNotify();

            /* Auto-refresh alert history if the tab is active */
            if (ServerTabControl.SelectedItem == AlertsTab)
                AlertsHistoryContent.RefreshAlerts();

            /* Auto-refresh job history if the tab is active */
            if (ServerTabControl.SelectedItem == JobHistoryTabItem)
                JobHistoryContent.RefreshJobs();
        };

        // Initialize database and UI
        Loaded += MainWindow_Loaded;
        Closing += MainWindow_Closing;
        ServerTabControl.SelectionChanged += ServerTabControl_SelectionChanged;
        Helpers.StartupTimeline.MarkPhase("MainWindow route store, profile and schedule managers, timers");
    }

    /// <summary>
    /// The one window-restore path, for every restore entry point. Only <see cref="Window.Show"/> reconciles the
    /// Visibility that <see cref="Window.Hide"/> sets. A raw Win32 ShowWindow leaves a blank window (#1050).
    /// Must be called on the UI thread.
    /// </summary>
    public void RestoreFromTray()
    {
        /* #9735: a minimized window goes back to the state it had before it was minimized (Maximized by default),
           because forcing Normal brings a maximized window back at its declared 1200x700, past the edge of a small
           screen. A window that is not minimized keeps its state. #9886: the window is shown first and the state is
           applied after it, with the handle restored when it is still minimized. */
        _windowState.ShowRestored(this);
        Activate();
    }

    /// <summary>The last non-minimized window state, which <see cref="RestoreFromTray"/> restores to (#9735).</summary>
    private readonly WindowStateMemory _windowState = new();

    /// <summary>
    /// The server_name values in this user's collector tables: the storage name (host, database and read-only intent) each
    /// server's rows were collected under, so which hosts this user collected from. collection_log is not read: it keeps the
    /// display name. A table that cannot be read counts as none, so its servers wait for their settings to be confirmed
    /// instead of being bound.
    /// </summary>
    private IReadOnlyCollection<string> ReadStoredServerNames()
    {
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        try
        {
            using var readLock = _databaseInitializer.AcquireReadLock();
            using var connection = _databaseInitializer.CreateConnection();
            connection.Open();
            foreach (var table in DuckDbSchemaGenerator.CollectorTableNames())
            {
                try
                {
                    using var command = connection.CreateCommand();
                    command.CommandText = $"SELECT DISTINCT server_name FROM {table} WHERE server_name IS NOT NULL";
                    using var reader = command.ExecuteReader();
                    while (reader.Read())
                        names.Add(reader.GetString(0));
                }
                catch (Exception ex)
                {
                    AppLogger.Debug("ServerHostBindings", $"Could not read the server names in {table}: {ex.Message}");
                }
            }
        }
        catch (Exception ex)
        {
            AppLogger.Debug("ServerHostBindings", $"Could not open the local store to read the server names: {ex.Message}");
        }

        return names;
    }

    private bool _hostRecordProblemShown;

    /// <summary>Shows, once per run, that the record of confirmed server settings could not be written; the status line
    /// carries it every time.</summary>
    private void ShowHostRecordSaveProblem(string message)
    {
        StatusText.Text = message;
        if (_hostRecordProblemShown)
            return;
        _hostRecordProblemShown = true;
        if (HeadlessUi.Skips("the server-settings-not-saved dialog"))
        {
            AppLogger.Warn("MainWindow", message);
            return;
        }

        MessageBox.Show(this, message, "Server settings not saved", MessageBoxButton.OK, MessageBoxImage.Warning);
    }

    private async void MainWindow_Loaded(object sender, RoutedEventArgs e) => await InitializeServicesAsync();

    /// <summary>
    /// #9142: starts the store, collection, alert engine and MCP server of a headless instance. A window that is never shown
    /// never raises Loaded, so <see cref="App"/> calls this in its place. It is the same method Loaded runs.
    /// </summary>
    internal Task StartHeadlessAsync() => InitializeServicesAsync();

    /// <summary>
    /// Opens the store. A headless start has nobody to read an error and Task Scheduler does not restart exit code 3, so
    /// it retries for 30 minutes (#9184). Only this step is retried: the later steps would start collectors twice.
    /// The exit channel is open only while waiting, so <c>--stop</c> ends the retry. It is closed during each attempt,
    /// which may migrate the store and must not be killed by a newer build. A waiting start holds the single-instance lock.
    /// </summary>
    private Task InitializeStoreAsync()
    {
        if (!App.IsHeadless)
            return _databaseInitializer.InitializeAsync();

        var app = (App)Application.Current;
        return HeadlessStartRetry.RunAsync(
            () => _databaseInitializer.InitializeAsync(),
            HeadlessStartRetry.Timing.ForProduction(),
            message => AppLogger.Warn("Headless", message),
            app.EnableUpgradeHandoff,
            app.DisableUpgradeHandoff,
            app.StopRequested);
    }

    private async Task InitializeServicesAsync()
    {
        var rebuildNoticeQueued = false;
        try
        {
            StatusText.Text = "Initializing database...";
            Helpers.StartupTimeline.MarkPhase(Helpers.StartupTimeline.LoadedPhase(App.IsHeadless));

            // Initialize the DuckDB database
            await NotificationRouteCache.InitializeStoreThenConfigureAsync(() => InitializeStoreAsync(), _routeLoader);
            Helpers.StartupTimeline.MarkPhase("store schema check, migrations and sentinel open");
            /* #9853: the one line that names every start-up phase. Null after the first report, so a store reset logs nothing. */
            if (Helpers.StartupTimeline.Report() is { } startupPhases)
            {
                AppLogger.Info("Startup", startupPhases);
            }

            /* #7812: a rebuild that left the new database without the old data says where the old file went. */
            if (_databaseInitializer.RebuildOutcome is { } rebuild)
            {
                rebuildNoticeQueued = true;
                var notice = rebuild.Describe();
                if (HeadlessUi.Skips("the notice that the store was rebuilt"))
                {
                    AppLogger.Warn("MainWindow", notice);
                }
                else
                {
                    _ = Dispatcher.BeginInvoke(() =>
                        MessageBox.Show(this, notice, DatabaseRebuildOutcome.NoticeTitle, MessageBoxButton.OK, MessageBoxImage.Warning));
                }
            }

            /* #9425: one build history row for this start, now that the store is open and before collection starts. It never throws,
               and a write that fails only logs at Debug. */
            var (build, fullVersion) = BuildHistory.CurrentBuild();
            await BuildHistory.RecordStartAsync(
                _databaseInitializer, new BuildHistory(BuildHistory.PathFor(App.DatabasePath)),
                new StoreHousekeepingHistory(StoreHousekeepingHistory.PathFor(App.DatabasePath)), build, fullVersion, DateTime.UtcNow);

            /* The first run of the per-user record of confirmed server settings, before anything below connects: a user who
               used an earlier Lite gets bound the servers whose current host has rows in this store; a new user, and a
               server with only a saved password, confirms each one. A record that cannot be written is shown, not passed over. */
            _serverManager.HostRecordSaveFailed += message => Dispatcher.BeginInvoke(() => ShowHostRecordSaveProblem(message));
            var storedServerNames = App.HadLiteDataAtStart ? await Task.Run(ReadStoredServerNames) : [];
            _serverManager.BindHostsOnFirstRun(App.HadLiteDataAtStart, storedServerNames);

            /* #5775: remove route credentials this database left over (a crash between writing a new generation and the row, or a
               delete that failed). Off the UI thread and not awaited: the sweep takes the write lock briefly, logs only a count
               and never throws. It runs once the file is open, which the store's constructor above cannot wait for. */
            _ = Task.Run(() => NotificationRouteStore.SweepOrphanedSecretsAsync());

            /* The stored engine editions, for the Azure master scope. Awaited here, before anything below that reads
               the scope starts, so the first alert sweep and the first analysis already have them. The wait is
               bounded (KnownEngineEditions.StartupSeedLimit), so a stalled read cannot hold up the start. */
            await SeedKnownEngineEditionsAsync();

            /* Edge-trigger watermark restore (#1145) now happens inside the shared AlertEngine:
               it seeds each server's watermarks from LiteAlertStateStore before that server's
               FIRST sweep (per-key twin of the old bulk SeedEdgeTriggerWatermarksAsync), so a
               restart still cannot re-fire / re-post alerts for events lingering in the window. */

            // Initialize the collection engine (with loggers wired to AppLogger)
            _collectorService = new RemoteCollectorService(
                _databaseInitializer,
                _serverManager,
                _scheduleManager,
                new AppLoggerAdapter<RemoteCollectorService>(),
                /* #4961: the install id lives at the data root. The store resolves it on the first collector's
                   first ask, so parallel first sweeps share one resolve. */
                InstallIdStore.ForCurrentUser(App.DataDirectory));

            /* #8788: the housekeeping history is a file beside the store, so the size reset that replaces the store leaves it alone. */
            var housekeepingHistory = new StoreHousekeepingHistory(StoreHousekeepingHistory.PathFor(App.DatabasePath));
            var archiveService = new ArchiveService(_databaseInitializer, App.ArchiveDirectory, new AppLoggerAdapter<ArchiveService>())
            {
                History = housekeepingHistory
            };
            /* #13367: before the pages, the collectors and the MCP server read the archive. */
            await Task.Run(archiveService.RepairUnfinishedWorkAtStartupAsync);
            var retentionService = new RetentionService(App.ArchiveDirectory, new AppLoggerAdapter<RetentionService>())
            {
                History = housekeepingHistory
            };

            /* #1912 one-time Query Store repair: collapse the split slices stored by pre-#1907 builds, in the
               hot table and in the parquet archive. Runs ONCE per store, records a marker, and never throws —
               a store that cannot be repaired must still start, and the next launch retries. Fired here rather
               than awaited inline so a large archive rewrite cannot hold the window closed; it takes the same
               read lock every other store operation does, so it serializes with collection rather than racing
               it. Automatic by design: gating it behind a button would leave the users least equipped to find
               it holding wrong numbers permanently (v39 / #1832 precedent). */
            var sliceRepair = new QueryStoreSliceRepairService(
                _databaseInitializer, App.ArchiveDirectory, new AppLoggerAdapter<QueryStoreSliceRepairService>());

            /* #2761: hand the repair the app-lifetime token instead of leaving it on CancellationToken.None.
               That default is not merely untidy — DuckDbInitializer.AcquireReadLock BRANCHES on it, taking the
               uninterruptible EnterReadLock() path for a token that cannot be cancelled and the pollable,
               abandonable one otherwise. So every carefully-forwarded token inside this service stopped at the
               door, and a survey queued behind a long archival could not be interrupted by anything: not a
               shutdown, not the operator closing the window. The service is already written to be abandoned
               at every one of those points (#2465) — the marker is withheld and the next launch redoes the
               work — so what was missing was only a token that can actually fire. */
            _ = Task.Run(() => sliceRepair.RepairOnStartupAsync(_backgroundCts.Token));

            /* #5477: build the statement filter's first-call costs off the startup path, so the first alert with a
               large report does not pay them. Never throws, logs nothing. */
            _ = PerformanceMonitor.Alerting.AlertStatementFilter.WarmUpAsync();

            // Routes high-severity analysis findings to email/Slack/Teams; the background
            // service runs scheduled analysis and hands findings to it.
            /* serverId resolver: Lite uses the finding's stable int id as a string (Plan E E3c). */
            /* #3916 PR B: pages wait out a hold-back window, so the flush re-reads the mute registry — a mute
               written inside the window drops the queued page. The read fails OPEN (logged, "not muted"): the
               finding already passed the queue-time mute filter in FindingStore. */
            var muteReadStore = new PerformanceMonitorLite.Analysis.FindingStore(_databaseInitializer);
            var analysisNotificationService = _analysisNotificationService = new AnalysisNotificationService(
                _emailAlertService, _alertSettings, f => f.ServerId.ToString(), new AppLoggerAdapter<AnalysisNotificationService>(),
                /* #12638: a finding carries the store's server id, so the server is looked up before the silence is asked. */
                isServerSilenced: storeId => _alertStateService.IsDeliverySilenced(_serverManager.GetAllServers().FirstOrDefault(s =>
                    RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)).ToString() == storeId)),
                isStoryMuted: async (serverId, storyPathHash) =>
                    (await muteReadStore.GetMutedStoryHashesAsync(serverId)).Contains(storyPathHash),
                /* #7084 part 4: a finding that would page attaches to an engine alert still open on its server. */
                findOpenEngineAlert: _alertHistoryStore.FindOpenEngineAlertAsync,
                /* #8012: a held story whose path loses a leaf is seeded from the wider path's page row. The wider path
                   is found among the distinct paths this server has stored under the same root across the findings
                   retention, so a restart long after the path shortened still finds it. */
                getStoredStoryPaths: muteReadStore.GetStoryPathsAsync,
                /* #8542: the store's forcing state for a finding's force-plan targets, read when its notification
                   is built, so the advice T-SQL gives no force statement for a plan the store blocks. */
                readForcePlanTargetStates: (serverId, targets) => muteReadStore.TryGetForcePlanTargetStatesAsync(
                    serverId,
                    [new PerformanceMonitor.Analysis.AnalysisFinding { Remediation = new PerformanceMonitor.Analysis.RemediationAction("PLAN_REGRESSION", "force", targets) }]));

            _backgroundService = new CollectionBackgroundService(
                _collectorService, _databaseInitializer, archiveService, retentionService, _serverManager,
                analysisNotificationService,
                new AppLoggerAdapter<CollectionBackgroundService>(),
                _scheduleManager);

            /* #9885: the parse cache get_object_usage reads is warmed only while the MCP server is up, so a Lite with MCP off pays nothing. */
            _backgroundService.ObjectUsageWarmEnabled = () => _mcpService != null;

            // Start background collection off the UI thread: DuckDB.NET is synchronous and there is no
            // ConfigureAwait(false), so starting from the Loaded handler would run collection, checkpoint and archive
            // on the dispatcher and freeze the window. The UI reads DuckDB on its own timers.
            _ = Task.Run(() => _backgroundService.StartAsync(_backgroundCts.Token));

            /* #5820: the investigation expiry sweep, every 60 seconds whatever the MCP settings say: a lapsed claim is
               journaled once and an old request expires even while no agent can reach Lite. Ends with the same token. */
            var investigationSweep = new InvestigationSweepService(InvestigationStore, new AppLoggerAdapter<InvestigationSweepService>());
            _investigationSweepLoop = Task.Run(() => investigationSweep.RunAsync(_backgroundCts.Token));

            // Initialize system tray
            /* #9142: no tray icon for a headless start, and none when the icon cannot be created (no taskbar). Either way the
               rest of this start goes on: collection, the alert engine and every non-tray channel do not need it. */
            _trayService = TrayIconStarter.TryStart(
                App.StartupPlan,
                () =>
                {
                    var tray = new SystemTrayService(this, RestoreFromTray, _backgroundService);
                    tray.Initialize();
                    return tray;
                },
                message => AppLogger.Info("Tray", message),
                message => AppLogger.Warn("Tray", message));

            /* #1050: restore the window from the tray on resume/unlock if a sleep- or lock-driven
               minimize hid it. ??= so a repeated Loaded can't double-subscribe (static SystemEvents). */
            if (!App.IsHeadless)
            {
                _resumeGuard ??= new WindowResumeGuard(this, RestoreFromTray);
            }

            // Initialize data service for overview
            _dataService = new LocalDataService(_databaseInitializer)
            {
                RegisteredAtUtcLookup = serverId => Mcp.ServerResolver.RegisteredAtUtc(_serverManager, serverId),
                EngineGatedLookup = (serverId, collector) => Mcp.McpEngineCapability.IsEngineGated(_serverManager, serverId, collector),
                LiveEngineEditionLookup = serverId => Mcp.McpEngineCapability.LiveEngineEditionOf(_serverManager, serverId),
            };

            /* #1812: the adapter's snapshot-freshness bound needs the server's EFFECTIVE running_jobs
               cadence. The adapter keys servers by the deterministic int hash; ScheduleManager keys by
               the connection GUID — the same hash-match FetchFailedJobsForAlertAsync already does. */
            /* #11847: the alert reads go through their own service, whose archive reads take the alert limiter's one slot, so the
               shared two stay for the tabs' reads. */
            _alertReadAdapter = new LiteAlertReadAdapter(
                LocalDataService.ForAlerts(_databaseInitializer),
                serverId => ResolveCollectorCadenceForAlerts(serverId, "running_jobs"),
                /* #1839: the same resolution for the blocking snapshot the total-wait gate reads. */
                serverId => ResolveCollectorCadenceForAlerts(serverId, "dmv_blocking_snapshot"),
                ResolveCollectorCadenceForAlerts);

            /* Phase-5 forwarding: construct the shared alert engine once, over Lite's five seam
               implementations — live App.* thresholds, the DuckDB read adapter, the DuckDB
               watermark store (#1145), the tray/email/history deliverer (#1141/#1236 split
               inside), and the mute check — plus the live-msdb failed-jobs fetcher and the
               tray-only resolution toast. Wired before RefreshServerList() below can trigger the
               first fire-and-forget sweep. */
            _alertEngine = new AlertEngine(
                new AppAlertEngineSettings(),
                _alertReadAdapter,
                new LiteAlertStateStore(_alertHistoryStore),
                new LiteAlertDeliverer(_emailAlertService, _muteRuleService, _serverManager, () => _trayService, Dispatcher),
                _muteRuleService.IsAlertMuted,
                failedJobsFetcher: FetchFailedJobsForAlertAsync,
                /* #3497: the Long-Running Query card's Agent-job name lookup — the failed-jobs
                   fetcher's seam shape, and the same degrade: every failure is an empty map, so a
                   denied or broken msdb read costs a card its job NAME and never the card. */
                agentJobStepResolver: FetchAgentJobStepNamesForAlertAsync,
                resolutionCallback: LiteAlertResolutionRecorder.Callback(_alertHistoryStore, ShowAlertResolutionToastAsync),
                logger: new AppLoggerAdapter<AlertEngine>(),
                /* #5715 part B: a Warning delivered before a restart still lets the Critical through at once. */
                escalationSeedReader: PerformanceMonitor.Alerting.EscalationSeed.ReaderFor(_alertHistoryStore),
                /* #7068: a standing Volume Free Space or PVS condition is not announced again after a restart. */
                openFireReader: PerformanceMonitor.Alerting.EscalationSeed.OpenFireReaderFor(_alertHistoryStore),
                /* #3013: the process counter every swallowed condition read is tallied on, which
                   get_collection_health's alert_read_health block reads back. Lite's alert reads hit the
                   local DuckDB store rather than a Postgres one, so the deadline mechanism #3013 measured
                   does not apply here — but the SURFACE gap does: a swallowed read reached no health read
                   on this SKU either. Passed explicitly rather than defaulted inside the engine so a test
                   constructs its own and cannot pollute this one. */
                readFailures: AlertReadFailureCounter.Shared);

            _agentIdentityAlerts = new Services.AgentIdentityAlertEvaluator(
                new Database.AgentIdentityStore(_databaseInitializer),
                new LiteAlertDeliverer(_emailAlertService, _muteRuleService, _serverManager, () => _trayService, Dispatcher),
                _muteRuleService.IsAlertMuted,
                () => TimeSpan.FromMinutes(App.AlertCooldownMinutes),
                new AppLoggerAdapter<Services.AgentIdentityAlertEvaluator>());

            /* Load mute rules from the local store. A failed read THROWS — the store reports a fault as a
               fault rather than as an empty rule set — and it is swallowed here for the reason Darling
               swallows it: the rules already in force stay in force inside MuteRuleService whatever
               happens out here, and an unhandled throw would abandon the rest of this startup sequence
               over a transient DuckDB read.

               Logged AND counted on #3013's surface, the same two artefacts Darling's
               LoadMuteRulesAsync leaves, because a cache that is correct and STALE is indistinguishable
               from one that is correct and current without them. This is the ONE member of
               AlertReadFailureCounter.FleetScopedReads that both SKUs can actually record — the others
               are Darling store self-alerts — and that constant is concatenated into both SKUs'
               get_collection_health description, so a Lite process that named this read and could never
               increment it would describe a failure mode it cannot surface.

               The elapsed is a plain duration here rather than a deadline comparison: DuckDbMuteRuleStore
               sets no CommandTimeout, which is the gap the counter's own remarks already state for every
               Lite alerting read. */
            var muteReadClock = System.Diagnostics.Stopwatch.StartNew();
            try
            {
                await _muteRuleService.LoadAsync();
            }
            catch (Exception muteEx)
            {
                AppLogger.Warn(
                    "MuteRules",
                    $"Could not load mute rules after {muteReadClock.ElapsedMilliseconds} ms — the "
                    + $"{_muteRuleService.GetRules().Count} rule(s) already in force stay in force until a "
                    + $"read succeeds: {muteEx.Message}");
                AlertReadFailureCounter.Shared.RecordReadFailure(
                    null, "mute-rule reload", muteReadClock.ElapsedMilliseconds);
            }

            // Initialize alerts history tab
            _dataService.DisplayNames = () => LocalDataService.BuildDisplayNameMap(_serverManager.GetAllServers());
            AlertsHistoryContent.Initialize(_dataService, OpenTabClockFor);
            AlertsHistoryContent.MuteRuleService = _muteRuleService;
            AlertsHistoryContent.AlertsDismissed += OnAlertHistoryDismissed;
            AlertsHistoryContent.FullChainOpener = FullChainOpenerFor;
            AlertsHistoryContent.DetailWindowSizeStore = new Windows.AlertDetailWindow.SettingsSizeStore();

            /* Initialize job history tab. The display-name snapshot resolves each row's stored
               server_id back to the operator's alias (#2126's Lite half) — the config layer owns
               display names in Lite (the stored servers.display_name column is unpopulated), so the
               mapping is built from the live server list on every refresh, Overview-style. */
            JobHistoryContent.Initialize(_dataService, () =>
            {
                var map = new Dictionary<int, string>();
                foreach (var s in _serverManager.GetAllServers())
                {
                    map[RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s))] =
                        s.DisplayNameWithIntent;
                }
                return map;
            }, OpenTabClocks);

            // Availability Groups (#991): self-loading, and its tab stays hidden until a load finds AG rows.
            AvailabilityGroupsContent.Initialize(_dataService);

            // Initialize FinOps tab
            FinOpsContent.Initialize(_dataService, _serverManager, OpenTabClockFor);

            // Initialize Recommendations tab (advise-only)
            RecommendationsContent.Initialize(_databaseInitializer, _serverManager, _scheduleManager, OpenTabClockFor);

            // Start MCP server if enabled
            await StartMcpServerAsync();

            // Load servers
            RefreshServerList();

            // Update status
            UpdateStatusBar();
            _statusTimer.Start();
            StartCollectionStatus(_backgroundService, () => DateTime.UtcNow);

            await RefreshOverviewAsync();
            StatusText.Text = ReadyStatusText();

            /* Now past the risky DuckDB init — open the single-instance "exit for upgrade" channel so a
               newer build can ask us to step aside cleanly (#single-instance-upgrade-handoff). */
            (Application.Current as App)?.EnableUpgradeHandoff();

            _ = CheckForUpdatesOnStartupAsync();
        }
        catch (OperationCanceledException) when (App.IsHeadless && (Application.Current as App)?.StopRequested.IsCancellationRequested == true)
        {
            /* #9184: --stop ended a wait to retry the store open. The shutdown it asked for is already under way. */
            AppLogger.Info("MainWindow", "The headless start was stopped while it waited to retry.");
        }
        catch (Exception ex)
        {
            AppLogger.Error("MainWindow", "Failed to initialize the application", ex);
            AppLogger.Flush();
            StatusText.Text = $"Error: {ex.Message}";
            /* #9142: a headless start has no one to read the dialog and no listener, so it ends with a nonzero exit code (see
               LiteStartupPlan.EndsStartAfterInitFailure). A start with a window falls through to the dialog. */
            if ((Application.Current as App)?.EndStartAfterInitFailure() == true)
            {
                return;
            }

            /* #7812: a rebuild that moved the old file aside before the start failed says where it went, in this one message
               (unless the notice for it is already on its way). */
            MessageBox.Show(
                DatabaseRebuildOutcome.StartupFailureMessage(
                    ex.Message, AppLogger.GetCurrentLogFile(), rebuildNoticeQueued ? null : _databaseInitializer.RebuildOutcome),
                "Initialization Error",
                MessageBoxButton.OK,
                MessageBoxImage.Error);
        }
    }


    /// <summary>
    /// Loads the Availability Groups tab and reveals it once the local store has AG rows (#991). Always On is
    /// opt-in, so the tab ships collapsed rather than standing permanently empty. The reveal is one-way within a
    /// session: an install that HAS AGs keeps the tab even if a later sweep reads zero, because a collector
    /// hiccup should not make a tab vanish under the operator mid-look.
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

    private async Task CheckForUpdatesOnStartupAsync()
    {
        try
        {
            await Task.Delay(5000); // Don't slow down startup

            /* #9745: every outcome is one line in the log, which is all a headless instance has to show it. */
            var outcome = await StartupUpdateCheck.RunAsync(
                App.CheckForUpdatesOnStartup,
                App.IsHeadless,
                BuildHistory.CurrentBuild().FullVersion,
                CheckVelopackForUpdateAsync,
                () => UpdateCheckService.CheckForUpdateWithReasonAsync(),
                message => AppLogger.Info("Update", message),
                message => AppLogger.Warn("Update", message));

            if (outcome.Kind == StartupUpdateKind.Available)
            {
                Dispatcher.Invoke(() =>
                {
                    Title = $"Performance Monitor Lite: Update {outcome.Version} available (About in the sidebar)";
                    AnnounceUpdate(outcome.Version);
                });
            }
        }
        catch
        {
            // Never crash on update check failure
        }
    }

    /// <summary>The newer version Velopack finds, as "v1.2.3", or null when it finds none (supports download + apply).</summary>
    private static async Task<string?> CheckVelopackForUpdateAsync()
    {
        var mgr = new Velopack.UpdateManager(
            new Velopack.Sources.GithubSource(
                "https://github.com/erikdarlingdata/PerformanceMonitor", null, false));

        var newVersion = await mgr.CheckForUpdatesAsync();
        return newVersion == null ? null : $"v{newVersion.TargetFullRelease.Version}";
    }

    /// <summary>#12042: the store is damaged. Raised on the thread that found it, so the paint and the balloon go to the UI
    /// thread.</summary>
    private void OnStoreDamaged(LocalDatabaseHealth health)
    {
        Dispatcher.BeginInvoke(() =>
        {
            UpdateStatusBar();
            if (HeadlessUi.Skips("the damaged store balloon"))
            {
                return;
            }

            _trayService?.ShowNotification(
                "Local database damaged",
                $"Lite's local database file is damaged: {health.DamagedPath}. Collection is stopped. Close Lite, then restore the file from a backup or move it aside.",
                Hardcodet.Wpf.TaskbarNotification.BalloonIcon.Error);
        });
    }

    /// <summary>
    /// The update balloon, once per launch (#1832). It and the title-bar suffixes name the About button, not a menu
    /// path: Lite has no menu bar (#2416).
    /// </summary>
    private void AnnounceUpdate(string? version)
    {
        /* #9142: a headless instance cannot show the balloon, and nobody could click About. The update check has already logged the news (#9745). */
        if (HeadlessUi.Skips("the update balloon"))
        {
            return;
        }

        _trayService?.ShowNotification(
            "Update Available",
            $"Performance Monitor Lite {version} is available. Click About in the left sidebar to install it. "
                + "The update installs in place and keeps your data.",
            Hardcodet.Wpf.TaskbarNotification.BalloonIcon.Info);
    }

    /* Set when the closing work starts and completed when it has ended, so every way out waits for the same run (#14088). */
    private TaskCompletionSource? _closingCleanup;
    private bool ClosingCleanupStarted => _closingCleanup is not null;
    private bool ClosingCleanupDone => _closingCleanup is { Task.IsCompleted: true };

    private static readonly TimeSpan s_shutdownWaitLimit = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan s_sessionEndSaveLimit = TimeSpan.FromSeconds(1);

    /* Linked into every wait of the closing work, because Windows ends the process a few seconds after it announces the session end (#14138). */
    private readonly CancellationTokenSource _sessionEndWaits = new();
    private bool _sessionEnding;

    private async void MainWindow_Closing(object? sender, System.ComponentModel.CancelEventArgs e)
    {
        /* async void Closing handler: at the first await WPF would otherwise proceed to close the
           window — and since this is the last window, begin app shutdown — so the cleanup
           continuations below could be abandoned mid-flight (the graceful collector stop was
           effectively dead on the common close path). Cancel this close, run the cleanup to
           completion, then Close() again; the second pass returns early and closes for real. */
        if (ClosingCleanupDone) return;
        e.Cancel = true;
        if (ClosingCleanupStarted) return;

        await RunShutdownCleanupAsync();

        /* Re-close on the next dispatcher cycle, not synchronously here. If the awaits above all
           completed without ever suspending (MCP off, collector already idle), we're still inside
           WPF's Closing event with Window._isClosing == true, and a synchronous Close() re-enters
           InternalClose → VerifyNotClosing() throws "Cannot ... call Close ... while a Window is
           closing" (#1050 follow-up). BeginInvoke lets this Closing event fully unwind — clearing
           _isClosing — before the real close runs; the second pass returns early on
           ClosingCleanupDone and the window closes for real. */
        _ = Dispatcher.BeginInvoke(new Action(Close));
    }

    /// <summary>
    /// The shutdown work: stop the tray, collection, MCP and timers, then close the store. It runs once, and every caller
    /// waits for the end of that run (#14088). It never throws: a failure is logged, and the exit goes on.
    /// </summary>
    internal async Task RunShutdownCleanupAsync()
    {
        if (_closingCleanup is { } running)
        {
            await running.Task;
            return;
        }

        var ended = new TaskCompletionSource();
        _closingCleanup = ended;
        try
        {
            await StopServicesAndCloseStoreAsync();
        }
        catch (Exception ex)
        {
            AppLogger.Error("MainWindow", "The closing work failed. Lite closes anyway.", ex);
        }
        finally
        {
            ended.SetResult();
        }
    }

    /// <summary>
    /// The steps of <see cref="RunShutdownCleanupAsync"/>. A step that gets a longer limit here also needs a longer wait in
    /// <c>SingleInstanceCoordinator</c>, which ends the process of an old build that is not gone in time.
    /// </summary>
    private async Task StopServicesAndCloseStoreAsync()
    {
        /* Not on the tab's Unloaded, which a switch to another main tab also raises. */
        RunClosingStep("index analysis", FinOpsContent.CancelIndexAnalysis);

        RunClosingStep("resume guard", () => _resumeGuard?.Dispose());
        RunClosingStep("system tray", () => _trayService?.Dispose());
        AppDomain.CurrentDomain.FirstChanceException -= _databaseInitializer.OnFirstChanceException;

        RunClosingStep("background cancellation", _backgroundCts.Cancel);

        await RunClosingStepAsync("MCP server", StopMcpServerAsync);

        /* #14064: one limit for the background service and the runs of the server tabs together. They all stop on _backgroundCts. */
        using (var shutdownCts = NewShutdownWaitLimit())
        {
            await RunClosingStepAsync("background service", async () =>
            {
                if (_backgroundService != null)
                {
                    try
                    {
                        await _backgroundService.StopAsync(shutdownCts.Token);
                    }
                    catch (OperationCanceledException)
                    {
                        /* Shutdown timed out, proceeding anyway */
                    }
                }
            });

            await RunClosingStepAsync("server tab collection", async () =>
            {
                if (_collectorService != null && !await _collectorService.WaitForTabRunsAsync(shutdownCts.Token))
                {
                    AppLogger.Warn("MainWindow", "The collection of an open server tab had not ended at the close. What it was storing can be incomplete until its next run.");
                }
            });
        }

        /* #14023: no next pass follows, so state still in memory is written now, unless the store is damaged. The wait has a limit, because a
           long read or export can hold the lock and the window stays open until this returns. */
        await RunClosingStepAsync("collector state", async () =>
        {
            if (_collectorService is { } collectorService
                && !_databaseInitializer.LocalDatabaseHealth.CollectionStopped
                && !await SaveCollectorStateAtCloseAsync(collectorService))
            {
                AppLogger.Warn("MainWindow", "The last collector state could not be stored at the close. The next start goes on from the state before it.");
            }
        });

        /* #5820: the sweep loop ends on _backgroundCts, cancelled above; a pass in flight gets the same five seconds. */
        await RunClosingStepAsync("investigation sweep", async () =>
        {
            if (_investigationSweepLoop != null)
            {
                try
                {
                    await _investigationSweepLoop.WaitAsync(s_shutdownWaitLimit, _sessionEndWaits.Token);
                }
                catch (Exception ex) when (ex is TimeoutException or OperationCanceledException)
                {
                    /* Shutdown timed out, proceeding anyway */
                }
            }
        });

        /* #3916 PR B: drop the analysis hold-back queue unstamped once collection has stopped — a page queued
           at close is not a delivery, so nothing holds its story and the next launch re-attempts it. */
        RunClosingStep("analysis notifications", () => _analysisNotificationService?.Dispose());

        // Stop all server tab refresh timers
        foreach (var tab in _openServerTabs.Values)
        {
            if (tab.Content is ServerTab serverTab)
            {
                RunClosingStep("server tab refresh", serverTab.StopRefresh);
            }
        }

        RunClosingStep("status timer", _statusTimer.Stop);
        RunClosingStep("collection age timer", CollectionAgeTimer.Stop);

        /* Close the sentinel connection (#4262) now that collection/archival can no longer run against
           it — dispose is a write-lock acquire, and by this point nothing should still be holding a read
           lock behind it. */
        await RunClosingStepAsync("local database", async () =>
        {
            if (_sessionEnding)
            {
                /* Its lock wait would hold this thread, and the limit of the session end is a timer on this thread. */
                await Task.Run(_databaseInitializer.Dispose);
            }
            else
            {
                _databaseInitializer.Dispose();
            }
        });
    }

    /// <summary>The Windows session ends: every wait of the closing work ends after half of <paramref name="limit"/>, also in a run that has started.</summary>
    internal void ShortenShutdownWaits(TimeSpan limit)
    {
        _sessionEnding = true;
        _sessionEndWaits.CancelAfter(limit / 2);
    }

    private CancellationTokenSource NewShutdownWaitLimit()
    {
        var source = CancellationTokenSource.CreateLinkedTokenSource(_sessionEndWaits.Token);
        source.CancelAfter(s_shutdownWaitLimit);
        return source;
    }

    /// <summary>Stores the collector state. At the end of a Windows session the write gets one second, also when it waits already.</summary>
    private async Task<bool> SaveCollectorStateAtCloseAsync(RemoteCollectorService collectorService)
    {
        var lockBudget = _sessionEnding ? s_sessionEndSaveLimit : LocalDataService.WriteLockBudget;
        var save = Task.Run(() => collectorService.SaveUnsavedCollectorStateAsync(lockBudget, CancellationToken.None));
        try
        {
            return await save.WaitAsync(_sessionEndWaits.Token);
        }
        catch (OperationCanceledException)
        {
            try
            {
                return await save.WaitAsync(s_sessionEndSaveLimit);
            }
            catch (TimeoutException)
            {
                return false;
            }
        }
    }

    private static void RunClosingStep(string step, Action action)
    {
        try
        {
            action();
        }
        catch (Exception ex)
        {
            LogFailedClosingStep(step, ex);
        }
    }

    private static async Task RunClosingStepAsync(string step, Func<Task> action)
    {
        try
        {
            await action();
        }
        catch (Exception ex)
        {
            LogFailedClosingStep(step, ex);
        }
    }

    private static void LogFailedClosingStep(string step, Exception ex) =>
        AppLogger.Error("MainWindow", $"A step of the closing work failed ({step}). The steps after it still run.", ex);

    private void ServerTabControl_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        // Only respond to tab selection changes, not child control selection events that bubble up
        if (e.OriginalSource != ServerTabControl) return;

        /* Restore the selected tab's server clock so the time text and the slicer labels use the correct server timezone */
        if (ServerTabControl.SelectedItem is TabItem { Content: ServerTab serverTab })
        {
            ServerTimeHelper.ActiveServerClock = serverTab.ServerClock;
            WordSelectedServerTabStatus();
        }

        /* Refresh alerts tab when selected */
        if (ServerTabControl.SelectedItem == AlertsTab)
        {
            AlertsHistoryContent.RefreshAlerts();
        }

        /* Refresh job history tab when selected */
        if (ServerTabControl.SelectedItem == AvailabilityGroupsTabItem)
        {
            _ = RefreshAvailabilityGroupsAsync();
        }

        if (ServerTabControl.SelectedItem == JobHistoryTabItem)
        {
            JobHistoryContent.RefreshJobs();
        }

        /* Refresh recommendations tab when selected (picks up newly-collected findings) */
        if (ServerTabControl.SelectedItem == RecommendationsTab)
        {
            _ = RecommendationsContent.RefreshDataAsync();
        }

        UpdateCollectorHealth();
    }

    private async Task StartMcpServerAsync()
    {
        var mcpSettings = McpSettings.Load(App.ConfigDirectory);

        if (mcpSettings.DisabledByUnreadableSettings)
        {
            /* #2431. This is the only moment Lite ever knows the endpoint went away, and the person it
               matters to is not at this keyboard: they are on another machine watching a connection be
               refused by an app whose own window says everything is fine. So the line names the lost
               CAPABILITY, not the lost settings -- "every setting is at its default" is true and
               useless to someone who is not looking at the app. */
            AppLogger.Error("MCP",
                $"The MCP server is DISABLED because settings.json in {App.ConfigDirectory} could not be read " +
                $"({mcpSettings.Problem}). Nothing is listening on any port. If mcp_enabled was true in that file, " +
                "this endpoint was revoked by a file that could not be parsed and not by anyone's decision, and a " +
                "client connecting to it -- usually from another machine -- sees only a refused connection. The file " +
                "has NOT been changed: fix it and restart Lite to get the endpoint back.");
            return;
        }

        if (!mcpSettings.Enabled) return;

        try
        {
            bool portInUse = await PortUtilityService.IsTcpPortListeningAsync(mcpSettings.Port, IPAddress.Loopback);
            if (portInUse)
            {
                AppLogger.Error("MCP", $"Port {mcpSettings.Port} is already in use — MCP server not started");
                return;
            }

            /* The MCP token (Windows Credential Manager, this user's): read, or made the first time the server starts with
               none, which includes the first start after an upgrade with MCP already on. With mcp_allow_tokenless_loopback
               on there is none and nothing is made. A token that cannot be read or saved stops the start: serving without it
               would drop the check, and a new one would break every client that holds the old one. */
            var mcpToken = McpTokenStore.ForApp(new AppLoggerAdapter<McpTokenStore>())
                .Resolve(mcpSettings, out var tokenFailure, out var tokenCreated);
            if (tokenFailure is not null)
            {
                AppLogger.Error("MCP", $"The MCP server is not started: {tokenFailure}. Its token lives in Windows Credential Manager as PerformanceMonitorLite.Mcp_McpToken. " +
                    $"Fix that entry and restart Lite, or set {McpSettings.AllowTokenlessLoopbackSetting} to true in settings.json to serve without a token.");
                return;
            }

            if (tokenCreated)
            {
                AppLogger.Warn("MCP", "The MCP server now needs a token. A new one was made and saved for this Windows user. " +
                    "Open Settings, Access tab, and use Copy MCP config to give your MCP client the new setup, or add the header Authorization: Bearer <token> to it. " +
                    $"To serve without a token as before, set {McpSettings.AllowTokenlessLoopbackSetting} to true in settings.json.");
            }

            _mcpService = new McpHostService(_dataService!, _serverManager, _muteRuleService, _databaseInitializer, mcpSettings.Port, InvestigationStore, mcpToken, mcpSettings.AllowTokenlessLoopback, _scheduleManager, mcpSettings.AllowWrites, mcpSettings.AllowInvestigations, mcpSettings.DataDetail, _pseudonymKeys, mcpSettings.AllowServerAdmin, McpServerAdminHooksFor(mcpSettings.AllowWindowsAuthOverUnverifiedTls));
            _mcpDataDetail = mcpSettings.DataDetail;
            _ = _mcpService.StartAsync(_backgroundCts.Token);
        }
        catch (Exception ex)
        {
            AppLogger.Error("MCP", $"Failed to start MCP server: {ex.Message}", ex);
        }
    }

    /// <summary>
    /// #9640: what the MCP server admin tools borrow from this window. remove_server runs <see cref="RemoveServerAsync"/>, the removal Manage Servers' Delete
    /// and the sidebar's Remove run, on the UI thread as they do, after closing the server's tab and followed by the same sweep Manage Servers makes
    /// of the collector health and a refresh of the sidebar. add_servers refreshes the sidebar.
    /// </summary>
    private McpServerAdminHooks McpServerAdminHooksFor(bool allowWindowsAuthOverUnverifiedTls) => new()
    {
        AllowWindowsAuthOverUnverifiedTls = allowWindowsAuthOverUnverifiedTls,
        OnUiThread = work => Dispatcher.Invoke(work),
        RemoveServer = async server => await await Dispatcher.InvokeAsync(async () =>
        {
            CloseServerTab(server.Id);
            var clean = await RemoveServerAsync(server);
            if (_collectorService != null)
            {
                var currentServerIds = new HashSet<int>(
                    _serverManager.GetAllServers().Select(s =>
                        RemoteCollectorService.GetDeterministicHashCode(
                            RemoteCollectorService.GetServerNameForStorage(s))));
                _collectorService.ClearHealthExcept(currentServerIds);
            }

            RefreshServerList();
            return clean;
        }),
        ServersChanged = () => Dispatcher.InvokeAsync(RefreshServerList),
    };

    private async Task StopMcpServerAsync()
    {
        if (_mcpService != null)
        {
            try
            {
                using var shutdownCts = NewShutdownWaitLimit();
                await _mcpService.StopAsync(shutdownCts.Token);
            }
            catch (OperationCanceledException)
            {
                /* MCP shutdown timed out */
            }
            _mcpService = null;
            _mcpDataDetail = McpDataDetail.Full;
        }
    }

    private void RefreshServerList()
    {
        var servers = _serverManager.GetAllServers();
        foreach (var server in servers)
        {
            /* #9084: a server whose collection is off has no live status here: the sidebar row says Disabled. */
            var connectionStatus = _serverManager.GetConnectionStatus(server.Id);
            server.IsOnline = server.IsEnabled ? connectionStatus.IsOnline : null;
            server.UnreachableReason = connectionStatus.UnreachableReason;
            server.HostChangeNotice = _serverManager.HostChange(server)?.Describe(server);
            server.HasCollectorErrors = _collectorService != null
                && server.IsOnline == true
                && _collectorService.GetHealthSummary(server).ErroringCollectors > 0;
        }
        /* #2031: stamp the muted-bell state on each connection before the sidebar binds, so a silenced
           server shows the bell on first render, not only after the first poll tick. */
        RefreshSilencedIndicators();

        /* #2020 2b-i-b: the sidebar now binds the FleetView projection (group headers + servers), not the
           flat ServerConnection list. SetAll takes the whole fleet (favourites-first from ServerManager);
           ApplyFleetTagsAndRebind folds in the last-loaded tags, binds Visible, and restores selection. */
        var previousServerId = (ServerListView.SelectedItem as FleetServerRow)?.Server.ServerId;
        _fleet.SetAll(servers.Select(ToFleetServer).ToList());
        ApplyFleetTagsAndRebind(previousServerId);
        RefreshRenamedServerTabs(servers);

        // Update UI based on server count
        if (servers.Count == 0 && _openServerTabs.Count == 0)
        {
            EmptyStatePanel.Visibility = Visibility.Visible;
            ServerTabControl.Visibility = Visibility.Collapsed;
        }
        else
        {
            EmptyStatePanel.Visibility = Visibility.Collapsed;
            ServerTabControl.Visibility = Visibility.Visible;
        }

        ServerCountText.Text = $"Servers: {servers.Count}";

        // Refresh FinOps server dropdown when server list changes
        FinOpsContent.RefreshServerList();
        RecommendationsContent.RefreshServerList();

        // Refresh overview when server list changes
        _ = RefreshOverviewAsync();
    }

    private void UpdateStatusBar()
    {
        // Update database size
        var fileSizeMb = _databaseInitializer.GetDatabaseSizeMb();
        var usedSizeMb = _databaseInitializer.GetUsedDataSizeMb();
        if (fileSizeMb > 0)
        {
            DatabaseSizeText.Text = usedSizeMb.HasValue
                ? $"Database: {usedSizeMb.Value:F1} / {fileSizeMb:F1} MB"
                : $"Database: {fileSizeMb:F1} MB";
        }
        else
        {
            DatabaseSizeText.Text = "Database: New";
        }

        /* Lite's own database after a fatal error. While it is reopening, or after every reopen failed, nothing
           is stored, so the collection status says stopped whatever the collection service reports. */
        var localDatabase = _databaseInitializer.LocalDatabaseHealth;
        LocalDatabaseStatusText.Text = localDatabase.StatusLine ?? string.Empty;
        LocalDatabaseStatusText.Visibility = localDatabase.StatusLine is null ? Visibility.Collapsed : Visibility.Visible;

        // Update collection status
        _collectionStoppedShown = localDatabase.CollectionStopped;
        if (localDatabase.CollectionStopped)
        {
            CollectionStatusText.Text = localDatabase.State == LocalDatabaseState.Damaged
                ? "Collection: Stopped (local database damaged)"
                : "Collection: Stopped (local database failed)";
        }
        else if (_backgroundService != null)
        {
            /* The loop's own states, in the label's words: the text its one-second tick and the cycle signal paint too. */
            CollectionStatusText.Text = CollectionStatusLabel.Text(
                _backgroundService.IsCollecting, _backgroundService.IsPaused, _backgroundService.LastCollectionTime, DateTime.UtcNow);
            if (_backgroundService.IsCollecting || (!_backgroundService.IsPaused && _backgroundService.LastCollectionTime.HasValue))
            {
                PromoteReadyStatus();
            }
        }
        else
        {
            CollectionStatusText.Text = "Collection: Stopped";
        }

        // Update collector health
        UpdateCollectorHealth();
    }

    /// <summary>
    /// #8533: starts the collection field over <paramref name="loop"/>, and is the one place that does. The field repaints on its
    /// own one-second tick and when a cycle starts or ends. The loop raises its signal on its own thread, so that repaint is posted
    /// to this one. The label lives as long as the two signals it subscribes to. The window's load calls this after the status
    /// bar's first paint.
    /// </summary>
    internal void StartCollectionStatus(CollectionBackgroundService loop, Func<DateTime> utcNow)
    {
        _ = new CollectionStatusLabel(
            () => loop.IsCollecting,
            () => loop.IsPaused,
            () => loop.LastCollectionTime,
            utcNow,
            PaintCollectionStatus,
            repaint => CollectionAgeTimer.Tick += (s, e) => repaint(),
            repaint => loop.CycleStateChanged += () => Dispatcher.BeginInvoke(repaint));
        CollectionAgeTimer.Start();
    }

    /// <summary>
    /// #8533: paints the collection field for the label's own tick and the loop's cycle signal. Only the loop's states come
    /// through here, so while the status bar shows that the local database stopped collection the field is left as it is.
    /// </summary>
    private void PaintCollectionStatus(string text)
    {
        if (!_collectionStoppedShown)
        {
            CollectionStatusText.Text = text;
        }
    }

    private void UpdateCollectorHealth()
    {
        if (_collectorService == null)
        {
            CollectorHealthText.Text = "";
            CollectorHealthText.ClearValue(FrameworkElement.ToolTipProperty);
            return;
        }

        int? selectedServerId = null;
        if (ServerTabControl.SelectedItem is TabItem { Content: ServerTab serverTab })
        {
            selectedServerId = serverTab.ServerId;
        }

        PaintCollectorHealth(CollectorHealthText, _collectorService.GetHealthSummary(selectedServerId), allServers: selectedServerId is null);
    }

    /// <summary>
    /// Paints the status bar's collector-health text (#4679). Use <c>SetResourceReference</c>: a copied brush keeps the
    /// old theme's colour after a theme switch. Every Lite and Viewer theme declares <c>CriticalTextBrush</c>.
    /// </summary>
    internal static void PaintCollectorHealth(TextBlock text, CollectorHealthSummary health, bool allServers = false)
    {
        if (health.TotalCollectors == 0)
        {
            text.Text = "";
            text.ClearValue(FrameworkElement.ToolTipProperty);
            return;
        }

        var scope = allServers ? " (all servers)" : "";

        if (health.LoggingFailures > 0)
        {
            text.Text = $"Logging: failing ({health.LoggingFailures})";
            text.SetResourceReference(TextBlock.ForegroundProperty, "CriticalTextBrush");
            text.ToolTip = "Collector errors cannot be saved, so they do not show. Check the log file.";
        }
        else if (health.ErroringCollectors > 0)
        {
            var names = string.Join(", ", health.Errors.Select(e => e.CollectorName));
            text.Text = $"Collectors: {health.ErroringCollectors} erroring{scope}";
            text.SetResourceReference(TextBlock.ForegroundProperty, "CriticalTextBrush");
            text.ToolTip = $"Failing: {names}\n\n" +
                string.Join("\n", health.Errors.Select(e =>
                    $"{e.CollectorName}: {e.ConsecutiveErrors}x consecutive - {e.LastErrorMessage}"));
        }
        else if (health.XeSessionFailures.Count > 0)
        {
            /* XE session couldn't be created (#1086). Permission failures don't
               increment ConsecutiveErrors, so without this branch the status bar
               would show OK while a blocking, deadlock or long-query capture is dead. */
            var names = string.Join(", ", health.XeSessionFailures.Select(e => e.CollectorName));
            text.Text = $"Sessions down: {names}";
            text.SetResourceReference(TextBlock.ForegroundProperty, "CriticalTextBrush");
            text.ToolTip = string.Join("\n", health.XeSessionFailures.Select(e =>
                $"{e.CollectorName}: {e.XeSessionMessage}"));
        }
        else
        {
            text.Text = $"Collectors: {health.TotalCollectors} OK{scope}";
            text.SetResourceReference(TextBlock.ForegroundProperty, "ForegroundBrush");
            /* No tooltip of its own: the status bar part's style shows the whole text while the part is trimmed. */
            text.ClearValue(FrameworkElement.ToolTipProperty);
        }
    }

    /// <summary>
    /// Names the XE captures the "Capture Not Running" notice reports down, by collector (#1086, #4731). An unmapped
    /// collector is named as itself, so it is never announced as a different capture. Two or more join with " and ".
    /// </summary>
    internal static string NameXeCaptures(IEnumerable<string> collectorNames)
        => string.Join(" and ", collectorNames.Select(name => name switch
        {
            "blocked_process_report" => "blocking",
            "deadlocks" => "deadlock",
            "attention" => "client-timeout",
            "long_query_completions" => "long-query",
            _ => name,
        }));

    /// <summary>#13634: an answer that comes first is drawn and checked for alerts, and an older one never replaces it.</summary>
    private readonly ReloadOrder _overviewOrder = new();
    private readonly ReloadOrder _tagsOrder = new();

    /// <param name="manual">True for every caller but the status timer: a refresh somebody asked for always runs. The
    /// timer's tick passes false and is skipped by <see cref="OverviewRefreshGate"/> when no collector round has finished and less than its time floor has passed (#10946).</param>
    private async Task RefreshOverviewAsync(bool manual = true)
    {
        if (_dataService == null) return;

        var round = _backgroundService?.LastCollectionTime;
        if (!_overviewRefreshGate.ShouldRun(
                manual,
                windowMinimized: WindowState == WindowState.Minimized || !IsVisible,
                alertsEnabled: App.AlertsEnabled,
                round))
        {
            return;
        }

        _overviewRefreshGate.NoteRefresh(round);

        var servers = _serverManager.GetAllServers();
        OverviewSortToolbar.Visibility = servers.Count == 0 ? Visibility.Collapsed : Visibility.Visible;
        var load = _overviewOrder.Begin();
        if (servers.Count == 0)
        {
            /* Shown like any answer, so an older refresh that ends later does not put the removed servers back. */
            _overviewOrder.Show(load);
            _overviewSummaries = [];
            ApplyOverviewView();
            return;
        }

        await LoadServerTagsAsync();
        /* #2020 2b-i-b: fold the freshly-loaded tags into the sidebar tree — the flat SetAll in
           RefreshServerList runs before tags are known on the very first load. */
        ApplyFleetTagsAndRebind((ServerListView.SelectedItem as FleetServerRow)?.Server.ServerId);

        try
        {
            var summaries = new List<ServerSummaryItem>();
            /* Each server's clock is read once per refresh, however many cards share its storage id. */
            var refreshClocks = new Dictionary<int, ServerClock>();
            foreach (var server in servers)
            {
                try
                {
                    /* IsCardFor matches a card to its server with GetServerId, so the card is built under that same id. */
                    var serverId = RemoteCollectorService.GetServerId(server);
                    var (serverName, shownName, displayName) = (server.ServerName, server.PickerName, server.DisplayNameWithIntent);
                    var summary = await Task.Run(() => _dataService.GetServerSummaryAsync(serverId, displayName, server.RegisteredAtUtc));
                    if (summary != null)
                    {
                        summary.TakeNames(serverName, shownName);
                        summary.Clock = await ReadOverviewClockAsync(serverId, refreshClocks);
                        summary.IsSilenced = _alertStateService.IsServerSilenced(server.Id);
                        summary.IsEnabled = server.IsEnabled;
                        var connStatus = _serverManager.GetConnectionStatus(server.Id);
                        summary.IsOnline = connStatus.IsOnline;
                        summary.UnreachableReason = connStatus.UnreachableReason;
                        if (_collectorService != null && connStatus.IsOnline == true)
                            summary.HasCollectorErrors = _collectorService.GetHealthSummary(server).ErroringCollectors > 0;
                        summaries.Add(summary);
                    }
                }
                catch (Exception ex)
                {
                    AppLogger.Info("Overview", $"Failed to get summary for {server.DisplayName}: {ex.Message}");
                }
            }

            /* A later refresh already asked for the alert check on fresher cards, so the older cards are dropped whole. */
            if (!_overviewOrder.Show(load)) return;

            StampTagPills(summaries);
            _overviewSummaries = summaries;
            ApplyOverviewView();

            /* A FinOps tab left open while a collection for its server finishes reloads, as it does on a show. */
            foreach (var summary in summaries)
            {
                FinOpsContent.NoteCollection(summary.ServerId, summary.LastCollectionTime);
            }

            /* Alerts run over the WHOLE fleet, never the filtered view — a search box narrowing what's on
               screen must not silence alerts for the servers it hides. */
            /* #9084: a server whose collection is off is not swept: no alert is raised for it and no live msdb read goes to it. */
            /* #11847: one sweep in flight (a round that ends during a sweep leaves one pending, latest wins), so a sweep never overlaps the next.
               The servers' checks run together inside it. Not awaited here: a sweep must not hold the refresh. */
            _ = (_alertSweeps ??= new AlertSweepRunner(CheckPerformanceAlerts, () => _alertReadAdapter?.BeginRound())).RequestAsync(DisabledServerGate.SummariesToSweep(summaries, servers));
        }
        catch (Exception ex)
        {
            /* A failed refresh shows nothing new, so the next tick reads again instead of waiting for the next round. */
            if (!_overviewOrder.Replaced(load))
            {
                _overviewRefreshGate.Forget();
            }

            AppLogger.Info("Overview", $"RefreshOverviewAsync failed: {ex.Message}");
        }
    }

    /// <summary>
    /// The clock one Overview card converts its Last Collect time on, so the card follows "Show timestamps in" like the
    /// Alert History and Job History rows do: the server's own collected clock, else its open tab's, else the machine's
    /// (<see cref="ServerTimeHelper.ClockForServer(ServerClock?, ServerClock?)"/>). A failed clock read leaves the card on
    /// the next clock in the chain rather than dropping the card.
    /// </summary>
    private async Task<ServerClock> ReadOverviewClockAsync(int serverId, Dictionary<int, ServerClock> refreshClocks)
    {
        if (refreshClocks.TryGetValue(serverId, out var cached))
        {
            return cached;
        }

        ServerClock? collected = null;
        try
        {
            var dataService = _dataService;
            collected = dataService == null ? null : await Task.Run(() => dataService.GetServerClockAsync(serverId));
        }
        catch (Exception ex)
        {
            AppLogger.Debug("Overview", $"Server clock read failed for server {serverId}, its card takes its open tab's or the machine's clock: {ex.Message}");
        }

        var clock = ServerTimeHelper.ClockForServer(collected, OpenTabClockFor(serverId));
        refreshClocks[serverId] = clock;
        return clock;
    }

    private void ServerListView_MouseDoubleClick(object sender, MouseButtonEventArgs e) => OpenSelectedServerTab();

    /// <summary>#5763: Enter on the server list opens the selected server's tab, through the same
    /// <see cref="OpenSelectedServerTab"/> the double-click runs. The key is marked handled so the list does not
    /// also beep or move the selection.</summary>
    private void ServerListView_KeyDown(object sender, KeyEventArgs e) =>
        ServerListKeyboard.HandleKeyDown(e, OpenSelectedServerTab);

    /// <summary>#6138: the Invoke (default action) an automation client sends a sidebar row selects it and runs the
    /// same <see cref="OpenSelectedServerTab"/> the double-click and Enter run.</summary>
    private void ServerListView_ItemInvoked(object? sender, ItemInvokedEventArgs e) =>
        ServerListKeyboard.HandleInvoke(ServerListView, e.Item, OpenSelectedServerTab);

    /// <summary>Opens (or focuses) the selected server's tab: the one body behind the list's double-click and its
    /// Enter key.</summary>
    private void OpenSelectedServerTab()
    {
        /* Only a server row connects; a header row's double-click or Enter is a no-op (a single click already
           toggles its expand/collapse via SelectionChanged). */
        if (ServerListView.SelectedItem is FleetServerRow row && row.Server.Connection is { } server)
        {
            ConnectToServer(server);
        }
    }

    private void OverviewCard_MouseLeftButtonDown(object sender, MouseButtonEventArgs e)
    {
        if (e.ClickCount == 2 && sender is FrameworkElement fe && fe.DataContext is ServerSummaryItem summary)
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

    /// <summary>Opens the server an Overview card shows: the one body behind the card's double-click and its Invoke.</summary>
    private void OpenOverviewCard(ServerSummaryItem summary)
    {
        /* By the card's storage server id, never its host name: databases on one Azure SQL Database server
           share a host name, so a name match opens the first of them for every card. */
        var server = summary.FindServer(_serverManager.GetAllServers());
        if (server != null)
        {
            ConnectToServer(server);
        }
    }

    /// <summary>Guards <see cref="OverviewSortCombo_SelectionChanged"/> against the programmatic selection
    /// <see cref="LoadOverviewSortMode"/> makes while seeding the combo at startup.</summary>
    private bool _isLoadingSortMode;

    /// <summary>Selects the Overview sort-selector item whose Tag matches the persisted
    /// <see cref="App.OverviewSortMode"/>; called once after InitializeComponent (mirrors the Settings
    /// window's LoadColorTheme idiom). The guard suppresses the resulting SelectionChanged.</summary>
    private void LoadOverviewSortMode()
    {
        _isLoadingSortMode = true;
        foreach (ComboBoxItem item in OverviewSortCombo.Items)
        {
            if (item.Tag?.ToString() == ServerOverviewSort.ToToken(App.OverviewSortMode))
            {
                OverviewSortCombo.SelectedItem = item;
                break;
            }
        }
        if (OverviewSortCombo.SelectedItem == null)
            OverviewSortCombo.SelectedIndex = 0;
        _isLoadingSortMode = false;
    }

    private void OverviewSortCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_isLoadingSortMode) return;
        if (OverviewSortCombo.SelectedItem is ComboBoxItem it && it.Tag is string tag)
        {
            var mode = ServerOverviewSort.ParseMode(tag);
            App.OverviewSortMode = mode;
            App.WriteSetting("overview sort",
                root => root["overview_sort_mode"] = ServerOverviewSort.ToToken(mode));
            ApplyOverviewView();
        }
    }

    /// <summary>The unfiltered Overview summaries, held so the sort and search controls can recompose the
    /// view off the full fleet without a store round-trip (<see cref="RefreshOverviewAsync"/> refills it).</summary>
    private List<ServerSummaryItem> _overviewSummaries = new();

    /// <summary>#13958: the one list <c>OverviewItemsControl</c> is bound to. It is changed in place, so a card that stays on the page is not built again.</summary>
    private readonly ObservableCollection<ServerSummaryItem> _overviewShown = new();

    /// <summary>Live name filter over the Overview cards. Re-composes the view; the search itself is a cheap
    /// in-memory pass, so running it per keystroke is fine.</summary>
    private void OverviewSearchBox_TextChanged(object sender, TextChangedEventArgs e) => ApplyOverviewView();

    /// <summary>Projects <see cref="_overviewSummaries"/> to the cards: filter by the search box (name AND tag
    /// names), then sort by the current mode. The single place both controls funnel through, so filter and
    /// sort always compose the same way regardless of which the user touched last.</summary>
    private void ApplyOverviewView()
    {
        var filtered = _overviewSummaries
            .Where(s => ServerOverviewFilter.Matches(OverviewSearchBox?.Text, SearchFields(s)))
            .ToList();

        var sorted = ServerOverviewSort.Order(
            filtered, App.OverviewSortMode,
            s => s.ShownCpuPercentForAlert, s => s.DisplayName, s => s.ServerId, s => s.SeverityRank);
        KeyedList.Apply(_overviewShown, sorted, card => card.ServerId);

        /* #5352: a search that matched nothing says so (same sentence as the viewer) rather than leaving a blank grid. */
        var noMatch = _overviewSummaries.Count > 0 && filtered.Count == 0;
        if (OverviewNoMatchText != null)
        {
            OverviewNoMatchText.Text = noMatch ? ServerOverviewFilter.NoMatchText : string.Empty;
            OverviewNoMatchText.Visibility = noMatch ? Visibility.Visible : Visibility.Collapsed;
        }
    }

    /// <summary>The fields a search term matches against for a card: its display and instance names, each of its
    /// tag names, and the names of the tags above each tag (#7984) — so typing "prod" finds <c>sql-prod-01</c>,
    /// every server tagged Production and every server tagged under Production, the same rule the viewer's
    /// Overview and sidebar use.</summary>
    private static string?[] SearchFields(ServerSummaryItem s)
    {
        var fields = new List<string?> { s.DisplayName, s.ServerName, s.ShownName };
        foreach (var pill in s.TagPills)
        {
            fields.Add(pill.Name);
            fields.AddRange(pill.AncestorNames);
        }

        return fields.ToArray();
    }

    // ── Tags on the Overview (#2020 2b-i) ─────────────────────────────────────────────────────────────

    private List<ServerTag> _tags = new();

    /// <summary>serverId → the set of tag ids assigned to it, for pill stamping and tag-name search.</summary>
    private Dictionary<int, HashSet<int>> _serverTagIds = new();

    /// <summary>Loads the fleet tags + assignments into memory (for the Overview pills and tag search). Cheap
    /// — a couple of small reads — so it runs each Overview refresh to stay current with edits.</summary>
    private async Task LoadServerTagsAsync()
    {
        if (_dataService == null) return;

        var load = _tagsOrder.Begin();
        try
        {
            /* #5457: both reads run off the UI thread, in one hop. This runs on every Overview refresh, and a read
               takes the store read lock before it opens a connection: awaited on the dispatcher, it waited there
               whenever archival or compaction was parked on the lock (a parked writer holds back new readers), and
               then ran the query there. Task.Run keeps the lock enter and exit on one pool thread. */
            var dataService = _dataService;
            var (tags, assignments) = await Task.Run(async () =>
                (await dataService.GetServerTagsAsync(), await dataService.GetServerTagAssignmentsAsync()));
            if (!_tagsOrder.Show(load)) return;

            _tags = tags;

            var map = new Dictionary<int, HashSet<int>>();
            foreach (var a in assignments)
            {
                if (!map.TryGetValue(a.ServerId, out var set))
                {
                    set = new HashSet<int>();
                    map[a.ServerId] = set;
                }
                set.Add(a.TagId);
            }
            _serverTagIds = map;
        }
        catch (Exception ex)
        {
            AppLogger.Info("Tags", $"Failed to load fleet tags: {ex.Message}");
        }
    }

    /// <summary>Attaches each server's tags (as coloured pills) to its Overview summary, joining the loaded tag
    /// list through <see cref="ServerTagPill.ForServer"/>: ordered by tag name so a card is stable, each pill
    /// carrying the names of the tags above it for the search (#7984). A server with no tags gets none, so the pill of a tag that was taken away goes.</summary>
    private void StampTagPills(IReadOnlyList<ServerSummaryItem> summaries)
    {
        foreach (var summary in summaries)
        {
            summary.TagPills = _serverTagIds.TryGetValue(summary.ServerId, out var tagIds) && tagIds.Count > 0
                ? ServerTagPill.ForServer(_tags, tagIds)
                : Array.Empty<ServerTagPill>();
        }
    }

    private async void ConnectToServer(ServerConnection server) => await ConnectToServerAsync(server, null);

    /// <summary>
    /// #5847: the Alert Details window's "open the full chain" action for a Blocking or Deadlocks alert: open (or focus) the
    /// alert's server tab and show its Blocked Process Reports or Deadlocks grid over a window around the alert's time.
    /// Null (no link) for any other alert, or a server no longer in the list.
    /// </summary>
    private Action? FullChainOpenerFor(AlertHistoryRow row)
    {
        var view = AlertChainLink.ViewFor(row.MetricName);
        if (view == AlertChainView.None)
        {
            return null;
        }

        var server = _serverManager.GetAllServers().FirstOrDefault(s => RemoteCollectorService.GetServerId(s) == row.ServerId);
        if (server is null)
        {
            return null;
        }

        var (fromUtc, toUtc) = AlertChainLink.WindowUtc(row.AlertTime);
        return async () =>
        {
            try
            {
                await ConnectToServerAsync(server, (view, fromUtc, toUtc));
                /* #7554: keyboard focus into the server tab, so the Alert History grid getting focus back does not select
                   Alert History again (the Viewer's opener does the same). */
                if (_openServerTabs.TryGetValue(server.Id, out var openedTab) && ReferenceEquals(ServerTabControl.SelectedItem, openedTab)
                    && openedTab.Content is UIElement openedContent)
                {
                    openedContent.MoveFocus(new TraversalRequest(FocusNavigationDirection.First));
                }
            }
            catch (Exception ex)
            {
                StatusText.Text = $"Opening the {view} view failed: {ex.Message}";
            }
        };
    }

    /// <param name="server">The server to open or focus.</param>
    /// <param name="incident">#5847: when set, the tab opens on its Blocking or Deadlocks grid over this window.</param>
    internal async Task ConnectToServerAsync(ServerConnection server, (AlertChainView View, DateTime FromUtc, DateTime ToUtc)? incident)
    {
        /* #13517: a second open waits for the first. WhenAny, so the first's failure is not thrown here again. This open can
           resume before the first one does (by dispatcher priority), so it takes the finished entry out itself. */
        while (_openingServers.TryGetValue(server.Id, out var opening))
        {
            await Task.WhenAny(opening);
            ForgetOpening(server.Id, opening);
        }

        /* #14064: the app can close during any wait of this method. The window and the store are then not to be used any more. */
        if (ClosingCleanupStarted)
        {
            return;
        }

        // Check if tab already open
        if (_openServerTabs.TryGetValue(server.Id, out var existingTab))
        {
            ServerTabControl.SelectedItem = existingTab;
            if (incident is { } shown && existingTab.Content is ServerTab openTab)
            {
                await openTab.ShowIncidentAsync(shown.View, shown.FromUtc, shown.ToUtc, reload: true);
            }
            return;
        }

        var adding = AddServerTabAsync(server);
        _openingServers[server.Id] = adding;
        (ServerTab Tab, TabItem Item)? added;
        try
        {
            added = await adding;
        }
        finally
        {
            ForgetOpening(server.Id, adding);
        }

        if (added is not { } opened)
        {
            return;
        }

        var (serverTab, tabItem) = opened;

        /* #8535: DuckDB's own memory beside the process's, so a walk's growth reads as DuckDB or not DuckDB straight from the log. */
        _databaseInitializer.LogServerTabMemoryInBackground(server.DisplayName, opened: true);

        // Show the tab control, hide empty state
        EmptyStatePanel.Visibility = Visibility.Collapsed;
        ServerTabControl.Visibility = Visibility.Visible;

        _serverManager.UpdateLastConnected(server.Id);

        // #5847: a tab opened from an alert's link starts on that alert's view; the first refresh below reads it.
        if (incident is { } first)
        {
            await serverTab.ShowIncidentAsync(first.View, first.FromUtc, first.ToUtc, reload: false);
        }

        if (ClosingCleanupStarted)
        {
            return;
        }

        // Show existing historical data immediately
        serverTab.RefreshData();

        // Then collect fresh data and refresh again
        if (_collectorService != null)
        {
            var collecting = $"Collecting data from {server.DisplayNameWithIntent}...";
            StatusText.Text = collecting;
            try
            {
                await _collectorService.StartTabOpenRunAsync(server, _backgroundCts.Token);
                if (ClosingCleanupStarted) return;
                serverTab.FirstCollectionFinished();
                /* The collectors reached the server, so a connection status the cycle's check has not filled in yet is checked
                   now: the status bar, the Overview card and the sidebar dot then say the same thing about this server. */
                if (_serverManager.GetConnectionStatus(server.Id).IsOnline is null)
                    await _serverManager.CheckConnectionAsync(server.Id);
                if (ClosingCleanupStarted) return;
                var collectionOff = !server.IsEnabled && !await serverTab.HasCollectedAsync();
                if (ClosingCleanupStarted) return;
                _serverStatusSuffix[server.Id] = collectionOff ? CollectionOffSuffix : "Data loaded";
                /* #8304: worded from the connection check, so a server the check could not reach is called offline, not connected:
                   its collectors just ran and reached nothing, and the tab shows stored data. When the person has moved to another
                   tab meanwhile, the collecting line is replaced only while it is still what the bar shows. */
                if (ServerTabControl.SelectedItem == tabItem)
                {
                    WordSelectedServerTabStatus();
                }
                else if (StatusText.Text == collecting)
                {
                    StatusText.Text = ServerTabStatusText(_serverManager.GetConnectionStatus(server.Id).IsOnline, server.DisplayNameWithIntent, _serverStatusSuffix[server.Id]);
                }
                serverTab.RefreshData();
                UpdateCollectorHealth();
                _ = RefreshOverviewAsync();
            }
            catch (Exception) when (ClosingCleanupStarted)
            {
                /* The close stopped the run, or closed the store under a read above: not a collection error. */
            }
            catch (Exception ex)
            {
                serverTab.FirstCollectionFinished();
                serverTab.RefreshData();
                _serverStatusSuffix[server.Id] = $"Collection error: {ex.Message}";
                StatusText.Text = ConnectedStatusText(server.DisplayNameWithIntent, _serverStatusSuffix[server.Id]);
            }
        }
        else
        {
            serverTab.FirstCollectionFinished();
            StatusText.Text = $"Connected to {server.DisplayNameWithIntent}";
        }
    }

    /// <summary>Drops the server's entry only while it is still <paramref name="opening"/>: a later open may have put its own.</summary>
    private void ForgetOpening(string serverId, Task opening)
    {
        if (_openingServers.TryGetValue(serverId, out var held) && ReferenceEquals(held, opening))
        {
            _openingServers.Remove(serverId);
        }
    }

    /// <summary>Connects to a server that has no tab and adds its tab, or returns null when the person did not go on to connect or the app is closing.</summary>
    private async Task<(ServerTab Tab, TabItem Item)?> AddServerTabAsync(ServerConnection server)
    {
        /* A server whose host this user has not confirmed opens Edit Server instead, once, with the sentence saying what
           changed: saving it (with the password entered again where the server has one) confirms the host, and only then
           does this connect. Closing it connects to nothing. */
        if (_serverManager.HostChange(server) is { } hostChange)
        {
            StatusText.Text = hostChange.Describe(server);
            var confirmDialog = new AddServerDialog(_serverManager, _profileManager, server) { Owner = this };
            var saved = confirmDialog.ShowDialog() == true;
            RefreshServerList();
            if (!saved || _serverManager.HostChange(server) != null)
            {
                return null;
            }

            StatusText.Text = string.Empty;
        }

        /* Clear a previously declined interactive sign-in when the user explicitly connects: opening
           a server IS the fresh attempt. Asked about the mode rather than tested against EntraMFA,
           so a new interactive mode is not stuck declined for the session because this line did not
           know about it. */
        var currentStatus = _serverManager.GetConnectionStatus(server.Id);
        if (AuthenticationTypes.RequiresInteractiveSignIn(server.AuthenticationType) && currentStatus.UserCancelledMfa)
        {
            currentStatus.UserCancelledMfa = false;
            StatusText.Text = "Retrying authentication...";
        }

        // Ensure connection status is populated with UTC offset before opening tab
        // This is critical for timezone-correct chart display
        var status = _serverManager.GetConnectionStatus(server.Id);
        if (!status.UtcOffsetMinutes.HasValue)
        {
            StatusText.Text = "Checking server connection...";
            // Allow interactive auth (MFA) when user explicitly opens a server
            status = await (CheckServerOnOpen?.Invoke(server.Id)
                ?? _serverManager.CheckConnectionAsync(server.Id, allowInteractiveAuth: true));
            if (ClosingCleanupStarted)
            {
                return null;
            }
        }

        var utcOffset = status.UtcOffsetMinutes ?? 0;
        var serverTab = new ServerTab(server, _databaseInitializer, _serverManager.CredentialResolver, utcOffset, status.HasMsdbAccess, status.SqlEngineEdition, awsRdsKind: CollectorEngineCapability.AwsRdsKindOf(status.IsAwsRds, status.IsAwsRdsWebOrExpress),
            isLongQueryTraceEnabled: () => _scheduleManager.GetScheduleForServer(server.Id, "long_query_completions")?.Enabled ?? false,
            queryStoreHealthSchedule: () => _scheduleManager.GetScheduleForServer(server.Id, "query_store_health"),
            sqlMajorVersion: status.SqlMajorVersion,
            collectorRunTimes: new Mcp.McpCollectorRunTimes(_scheduleManager, _serverManager),
            isCloudSql: status.IsCloudSql)
        {
            CollectorService = () => _collectorService,
        };
        var tabHeader = CreateTabHeader(server);
        var tabItem = new TabItem
        {
            Header = tabHeader,
            Content = serverTab
        };

        /* Subscribe to events — store handlers so we can unsubscribe on tab close */
        var serverId = server.Id;
        Action<int, int, DateTime?> alertHandler = (blockingCount, deadlockCount, latestEventTime) =>
        {
            Dispatcher.Invoke(() => UpdateTabBadge(tabHeader, serverId, blockingCount, deadlockCount, latestEventTime));
        };
        Action<PerformanceMonitor.Ui.TimeRangeSpec> timeRangeHandler = (range) =>
        {
            Dispatcher.Invoke(() =>
            {
                foreach (var tab in _openServerTabs.Values)
                {
                    if (tab.Content is ServerTab st && st != serverTab)
                    {
                        st.SetTimeRange(range);
                    }
                }
            });
        };
        Func<Task> refreshHandler = () =>
            _collectorService?.StartOnLoadRunAsync(server, _backgroundCts.Token) ?? Task.CompletedTask;

        serverTab.AlertCountsChanged += alertHandler;
        serverTab.ApplyTimeRangeRequested += timeRangeHandler;
        /* #5562: the picker's 'collected every N minutes' note names this server's ACTUAL cadence for the main collector of the
           page on screen (ServerTab.CurrentMainCollector), read from the schedule each time (it can be edited while the tab is
           open) and falling back to the shipped default when the schedule has no entry for it. */
        serverTab.SetSampleIntervalSource(collector => PerformanceMonitorLite.Helpers.LiteTimeRange.SampleIntervalForCollector(
            collector, _scheduleManager.GetScheduleForServer(server.Id, collector)));
        serverTab.ManualRefreshRequested += refreshHandler;
        /* #1319: persist the per-server view database filter (no credential side effects). The handler
           captures only the long-lived _serverManager, so it needs no explicit unsubscribe. */
        serverTab.PersistServerRequested += s => _serverManager.UpdateServerSettings(s);
        _tabEventHandlers[server.Id] = (alertHandler, timeRangeHandler, refreshHandler);

        _openServerTabs[server.Id] = tabItem;
        ServerTabControl.Items.Add(tabItem);
        ServerTabControl.SelectedItem = tabItem;

        return (serverTab, tabItem);
    }

    /// <summary>
    /// After a server list reload, gives every open tab whose label is out of date (#7212) the new header text and the tab's
    /// own server name line. The tab keeps its server record: the Edit Server dialog changes that record in place, and the
    /// tab's store key was fixed from the server name, database and read-only intent when it opened. A server the list no
    /// longer holds keeps its tab as it is.
    /// </summary>
    private void RefreshRenamedServerTabs(IReadOnlyList<ServerConnection> servers)
    {
        var shown = new Dictionary<string, string>();
        foreach (var (serverId, tab) in _openServerTabs)
        {
            if (tab.Header is StackPanel header && header.Children.Count > 0 && header.Children[0] is TextBlock nameText)
            {
                shown[serverId] = nameText.Text;
            }
        }

        foreach (var server in PerformanceMonitorLite.Helpers.ServerTabLabels.NeedingNewLabel(shown, servers))
        {
            var tab = _openServerTabs[server.Id];
            ((TextBlock)((StackPanel)tab.Header).Children[0]).Text = PerformanceMonitorLite.Helpers.ServerTabLabels.HeaderLabel(server);
            (tab.Content as ServerTab)?.ShowServerName(server);
        }
    }

    private StackPanel CreateTabHeader(ServerConnection server)
    {
        var panel = new StackPanel { Orientation = Orientation.Horizontal };
        /* #4678: an empty implicit TextBlock style shadows the theme's app-level one for this header only, so the label inherits the TabItem's Foreground (AccentForegroundBrush on the selected tab) instead of the style's ForegroundBrush. Set here, not on the TabItem style: the tab BODY is also logically parented to the TabItem. */
        panel.Resources.Add(typeof(TextBlock), new Style(typeof(TextBlock)));

        var tabLabel = PerformanceMonitorLite.Helpers.ServerTabLabels.HeaderLabel(server);
        panel.Children.Add(new TextBlock
        {
            Text = tabLabel,
            VerticalAlignment = VerticalAlignment.Center,
            Margin = new Thickness(0, 0, 4, 0)
        });

        /* Alert badge - hidden by default, shown when blocking/deadlocks detected */
        var badge = new System.Windows.Controls.Border
        {
            Background = System.Windows.Media.Brushes.OrangeRed,
            CornerRadius = new CornerRadius(7),
            Padding = new Thickness(5, 1, 5, 1),
            Margin = new Thickness(0, 0, 4, 0),
            VerticalAlignment = VerticalAlignment.Center,
            Visibility = Visibility.Collapsed,
            Cursor = Cursors.Hand,
            Child = new TextBlock
            {
                FontSize = 10,
                FontWeight = FontWeights.Bold,
                Foreground = System.Windows.Media.Brushes.White,
                VerticalAlignment = VerticalAlignment.Center
            }
        };
        badge.Tag = "AlertBadge";

        /* Add context menu to badge for acknowledge/silence functionality */
        var serverId = server.Id;
        var contextMenu = new ContextMenu();

        var acknowledgeItem = new MenuItem
        {
            Header = "_Acknowledge Alert",
            Tag = serverId,
            Icon = new TextBlock { Text = "✓", FontWeight = FontWeights.Bold }
        };
        acknowledgeItem.Click += AcknowledgeServerAlert_Click;

        var silenceItem = new MenuItem
        {
            Header = "_Silence This Server",
            Tag = serverId,
            Icon = new TextBlock { Text = "🔇" }
        };
        silenceItem.Click += SilenceServer_Click;

        var unsilenceItem = new MenuItem
        {
            Header = "_Unsilence",
            Tag = serverId,
            Icon = new TextBlock { Text = "🔔" }
        };
        unsilenceItem.Click += UnsilenceServer_Click;

        contextMenu.Items.Add(acknowledgeItem);
        contextMenu.Items.Add(silenceItem);
        contextMenu.Items.Add(new Separator());
        contextMenu.Items.Add(unsilenceItem);

        /* Update menu items based on state when opened */
        contextMenu.Opened += (s, args) =>
        {
            var isSilenced = _alertStateService.IsServerSilenced(serverId);
            var hasAlert = badge.Visibility == Visibility.Visible;

            acknowledgeItem.IsEnabled = hasAlert;
            silenceItem.IsEnabled = !isSilenced;
            unsilenceItem.IsEnabled = isSilenced;
        };

        badge.ContextMenu = contextMenu;

        /* Left-click the badge to acknowledge/clear it — the right-click menu was
           undiscoverable, so a plain click is the obvious affordance (issue #1092). */
        badge.MouseLeftButtonUp += (s, e) =>
        {
            AcknowledgeServerBadge(serverId);
            e.Handled = true;
        };

        panel.Children.Add(badge);

        var closeButton = new Button
        {
            Content = "x",
            FontSize = 10,
            Padding = new Thickness(4, 0, 4, 0),
            VerticalAlignment = VerticalAlignment.Center,
            Cursor = Cursors.Hand
        };
        closeButton.Click += (s, e) => CloseServerTab(server.Id);
        panel.Children.Add(closeButton);

        return panel;
    }

    private void UpdateTabBadge(StackPanel tabHeader, string serverId, int blockingCount, int deadlockCount, DateTime? latestEventTime)
    {
        var totalAlerts = blockingCount + deadlockCount;

        /* Remember the blocking/deadlock counts so the alert sweep can re-render this badge with
           them when it updates the low-disk / failed-job state (#754/#749). */
        _lastBadgeCounts[serverId] = (blockingCount, deadlockCount, latestEventTime);

        bool hasLowDisk = _badgeLowDisk.TryGetValue(serverId, out var ld) && ld;
        bool hasFailedJob = _badgeFailedJob.TryGetValue(serverId, out var fj) && fj;

        /* Delegate count tracking and acknowledgement clearing to AlertStateService.
           Uses latestEventTime to only clear ack when genuinely new events arrive,
           not when the user just switches time ranges. */
        bool shouldShow = _alertStateService.UpdateAlertCounts(serverId, blockingCount, deadlockCount, hasLowDisk, hasFailedJob, latestEventTime);

        foreach (var child in tabHeader.Children)
        {
            if (child is System.Windows.Controls.Border border && border.Tag as string == "AlertBadge")
            {
                if (shouldShow)
                {
                    border.Visibility = Visibility.Visible;
                    border.Background = deadlockCount > 0
                        ? System.Windows.Media.Brushes.Red
                        : System.Windows.Media.Brushes.OrangeRed;

                    if (border.Child is TextBlock text)
                    {
                        /* Blocking+deadlock count, or "!" when the only live condition is a low-disk
                           breach / failed job (those aren't counts). */
                        text.Text = totalAlerts > 0
                            ? (totalAlerts > 99 ? "99+" : totalAlerts.ToString())
                            : "!";

                        /* #6138: the painted "3" or "!" alone says nothing to a screen reader. */
                        System.Windows.Automation.AutomationProperties.SetName(text, totalAlerts > 0 ? UnreadAlertsName.For(totalAlerts) : "Unread alert");

                        var extras = new System.Collections.Generic.List<string>();
                        if (hasLowDisk) extras.Add("low disk");
                        if (hasFailedJob) extras.Add("failed job");
                        var extraLine = extras.Count > 0 ? $"\n{string.Join(", ", extras)}" : "";
                        text.ToolTip = $"Blocking: {blockingCount}, Deadlocks: {deadlockCount}{extraLine}\nClick to dismiss. Right-click for options.";
                    }
                }
                else
                {
                    border.Visibility = Visibility.Collapsed;
                }
                break;
            }
        }
    }

    /// <summary>
    /// Re-renders a server's tab badge from the alert sweep after its low-disk / failed-job state
    /// changed (#754/#749), reusing the last blocking/deadlock counts the tab refresh saw so the two
    /// inputs stay combined. No-op when the server has no open tab. Keyed by ServerConnection GUID.
    /// </summary>
    private void RefreshServerBadgeExtras(string serverId)
    {
        if (!_openServerTabs.TryGetValue(serverId, out var tab) || tab.Header is not StackPanel tabHeader)
            return;

        var (b, d, ev) = _lastBadgeCounts.TryGetValue(serverId, out var counts)
            ? counts
            : (0, 0, (DateTime?)null);
        UpdateTabBadge(tabHeader, serverId, b, d, ev);
    }

    private void AcknowledgeServerAlert_Click(object sender, RoutedEventArgs e)
    {
        if (sender is MenuItem menuItem && menuItem.Tag is string serverId)
        {
            AcknowledgeServerBadge(serverId);
        }
    }

    /// <summary>
    /// Acknowledges a server's alerts and immediately hides its tab badge.
    /// Shared by the badge left-click, the right-click "Acknowledge" menu, and
    /// Alert History "Dismiss All" so every path clears the badge consistently (issue #1092).
    /// </summary>
    private void AcknowledgeServerBadge(string serverId)
    {
        _alertStateService.AcknowledgeAlert(serverId);
        HideServerBadge(serverId);
    }

    /// <summary>
    /// Collapses the alert badge on a server's tab header, if one is present.
    /// </summary>
    private void HideServerBadge(string serverId)
    {
        if (_openServerTabs.TryGetValue(serverId, out var tab) && tab.Header is StackPanel panel)
        {
            foreach (var child in panel.Children)
            {
                if (child is System.Windows.Controls.Border border && border.Tag as string == "AlertBadge")
                {
                    border.Visibility = Visibility.Collapsed;
                    break;
                }
            }
        }
    }

    /// <summary>
    /// The clock of <paramref name="serverId"/>'s open server tab (#4766), or null. Alerts History and Recommendations
    /// use it when the store holds no clock yet, so they agree with the tab. Reads UI objects: call on the UI thread.
    /// </summary>
    private ServerClock? OpenTabClockFor(int serverId)
    {
        foreach (var tab in _openServerTabs.Values)
        {
            if (tab.Content is ServerTab st && st.ServerId == serverId)
            {
                return st.ServerClock;
            }
        }

        return null;
    }

    /// <summary>
    /// The clock of every open server tab, by server id (#4966): the snapshot the Job History tab hands its read, so a server with
    /// no collected clock yet is windowed on its open tab's clock before the machine's, as <see cref="OpenTabClockFor"/> gives the
    /// Alerts History list. Taken on the UI thread (the open tabs are UI objects) and read off it as a plain dictionary.
    /// </summary>
    private IReadOnlyDictionary<int, ServerClock> OpenTabClocks()
    {
        var clocks = new Dictionary<int, ServerClock>();
        foreach (var tab in _openServerTabs.Values)
        {
            if (tab.Content is ServerTab st)
            {
                clocks[st.ServerId] = st.ServerClock;
            }
        }

        return clocks;
    }

    /// <summary>
    /// "Dismiss All" in Alert History also acknowledges the matching tab badges (#1092). A null id means all servers.
    /// The badge counts blocking/deadlocks, so this uses acknowledge-until-new-event.
    /// </summary>
    private void OnAlertHistoryDismissed(int? dbServerId)
    {
        foreach (var kvp in _openServerTabs)
        {
            if (kvp.Value.Content is ServerTab st && (dbServerId == null || st.ServerId == dbServerId.Value))
            {
                AcknowledgeServerBadge(kvp.Key);
            }
        }
    }

    /// <summary>#12805: points the Overview card's Silence / Unsilence pair at the card's server, so both run the badge menu's handlers.</summary>
    private void OverviewCard_ContextMenuOpening(object sender, ContextMenuEventArgs e)
    {
        if (sender is not FrameworkElement { DataContext: Services.ServerSummaryItem card, ContextMenu: { } menu })
        {
            return;
        }

        var server = card.FindServer(_serverManager.GetAllServers());
        var silenced = server != null && _alertStateService.IsServerSilenced(server.Id);
        var items = menu.Items.OfType<MenuItem>().ToList();
        items[0].Tag = items[1].Tag = server?.Id;
        items[0].IsEnabled = server != null && !silenced;
        items[1].IsEnabled = silenced;
    }

    private void SilenceServer_Click(object sender, RoutedEventArgs e)
    {
        if (sender is MenuItem menuItem && menuItem.Tag is string serverId)
        {
            _alertStateService.SilenceServer(serverId);

            /* Hide the badge for this server (same loop as the acknowledge path). */
            HideServerBadge(serverId);

            /* #2031: flip the sidebar's muted-bell immediately — the poll would catch up anyway. */
            RefreshSilencedIndicators();
        }
    }

    private void UnsilenceServer_Click(object sender, RoutedEventArgs e)
    {
        if (sender is MenuItem menuItem && menuItem.Tag is string serverId)
        {
            _alertStateService.UnsilenceServer(serverId);

            /* The next refresh cycle will show the badge if there are alerts */

            /* #2031: clear the sidebar's muted-bell immediately. */
            RefreshSilencedIndicators();
        }
    }

    private void CloseServerTab(string serverId)
    {
        if (_openServerTabs.TryGetValue(serverId, out var tab))
        {
            if (tab.Content is ServerTab serverTab)
            {
                /* Unsubscribe event handlers to prevent memory leaks */
                if (_tabEventHandlers.TryGetValue(serverId, out var handlers))
                {
                    serverTab.AlertCountsChanged -= handlers.AlertCounts;
                    serverTab.ApplyTimeRangeRequested -= handlers.ApplyTimeRange;
                    serverTab.ManualRefreshRequested -= handlers.ManualRefresh;
                    _tabEventHandlers.Remove(serverId);
                }

                serverTab.StopRefresh();
                serverTab.DisposeChartHelpers();

                /* Clear delta cache for this server to free memory */
                _collectorService?.DeltaCalculator?.ClearServer(serverTab.ServerId);
            }

            ServerTabControl.Items.Remove(tab);
            _openServerTabs.Remove(serverId);
            _serverStatusSuffix.Remove(serverId);

            /* #8535: the line a close leaves, to read against the open's, then a request for a trim: the buffer pool holds what the
               tab read after the tab is gone. Off the UI thread, and the trim never waits on a busy store (the next tick takes it). */
            _databaseInitializer.OnServerTabClosedInBackground(_serverManager.GetServerById(serverId)?.DisplayName ?? serverId);

            /* #12638: the silence outlives the tab, because the server is still monitored. */
            _alertStateService.RemoveAcknowledgement(serverId);

            /* #1128 review fix: drop the per-server badge state so a stale low-disk / failed-job flag
               doesn't flash on reopen, and the dicts don't grow with tab churn. */
            _badgeLowDisk.Remove(serverId);
            _badgeFailedJob.Remove(serverId);
            _lastBadgeCounts.Remove(serverId);

            // Show empty state if no tabs open
            if (_openServerTabs.Count == 0)
            {
                var servers = _serverManager.GetAllServers();
                if (servers.Count == 0)
                {
                    EmptyStatePanel.Visibility = Visibility.Visible;
                    ServerTabControl.Visibility = Visibility.Collapsed;
                }
            }
        }
    }

    private void AddServerButton_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new AddServerDialog(_serverManager, _profileManager) { Owner = this };
        if (dialog.ShowDialog() == true && dialog.AddedServer != null)
        {
            RefreshServerList();
            StatusText.Text = $"Added server: {dialog.AddedServer.DisplayNameWithIntent}";
        }
    }

    private void AddMultipleServersButton_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new AddMultipleServersDialog(_serverManager, _profileManager) { Owner = this };
        dialog.ShowDialog();
        if (dialog.AddedCount > 0)
        {
            RefreshServerList();
            StatusText.Text = dialog.CountsText() + ".";
        }
    }

    private void ManageServersButton_Click(object sender, RoutedEventArgs e)
    {
        /* #2033: hand this door the SAME removal the sidebar Remove runs (health, AG edge state, tag
           assignments, then the registry entry), so the two delete paths cannot drift. The ClearHealthExcept
           sweep below stays as the belt for anything else that changed while the dialog was open. */
        var window = new ManageServersWindow(_serverManager, _profileManager, RemoveServerAsync) { Owner = this };
        window.ShowDialog();

        if (window.ServersChanged)
        {
            // Purge collector health for servers that were removed
            if (_collectorService != null)
            {
                var currentServerIds = new HashSet<int>(
                    _serverManager.GetAllServers().Select(s =>
                        RemoteCollectorService.GetDeterministicHashCode(
                            RemoteCollectorService.GetServerNameForStorage(s))));
                _collectorService.ClearHealthExcept(currentServerIds);
            }

            RefreshServerList();
        }
    }

    /* #5904: the investigations panel. Modeless, so it can stay open beside the servers; it reads through the
       store at Full, as the operator's own window (mcp.dataDetail masks agents over MCP only, so _mcpDataDetail is not used here). */
    private void InvestigationsButton_Click(object sender, RoutedEventArgs e)
    {
        var reader = new PerformanceMonitorLite.Investigations.InvestigationPanelReader(InvestigationStore,
            sharedNames: () => ServerConnection.SharedNames(_serverManager.GetAllServers(), s => s.DisplayNameWithIntent));
        var agentIdentities = _dataService is { } dataService
            ? new PerformanceMonitorLite.Windows.AgentIdentitiesViewModel(
                new Database.AgentIdentityStore(_databaseInitializer),
                () => AgentIdentityServers.CoveredAsync(_serverManager, dataService),
                () => AgentIdentityServers.Names(_serverManager))
            : null;
        new PerformanceMonitorLite.Windows.InvestigationsWindow(reader, agentIdentities) { Owner = this }.Show();
    }

    private async void ManageTagsButton_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService == null)
        {
            return;
        }

        var dialog = new PerformanceMonitorLite.Windows.ManageTagsWindow(
            _dataService, _serverManager.GetAllServers()) { Owner = this };
        dialog.ShowDialog();

        if (dialog.ChangedAny)
        {
            await RefreshOverviewAsync();
        }
    }

    private void ManageQueryTagsButton_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService == null)
        {
            return;
        }

        var dialog = new PerformanceMonitorLite.Windows.ManageQueryTagsWindow(
            _dataService, _serverManager.GetAllServers()) { Owner = this };
        dialog.ShowDialog();
    }

    private async void SettingsButton_Click(object sender, RoutedEventArgs e)
    {
        var window = new SettingsWindow(_scheduleManager, _serverManager, _backgroundService, _mcpService, _muteRuleService, NotificationRouteStore, _dataService, InvestigationNoteStore) { Owner = this };
        window.ShowDialog();
        UpdateStatusBar();

        if (window.McpSettingsChanged)
        {
            await StopMcpServerAsync();
            await StartMcpServerAsync();
        }
    }

    private void AboutButton_Click(object sender, RoutedEventArgs e)
    {
        var window = new Windows.AboutWindow { Owner = this };
        window.ShowDialog();
    }

    private void StoreHealthButton_Click(object sender, RoutedEventArgs e)
    {
        var reader = new StoreHealthReader(_databaseInitializer, new StoreHousekeepingHistory(StoreHousekeepingHistory.PathFor(App.DatabasePath)));
        new Windows.StoreHealthWindow(reader) { Owner = this }.Show();
    }

    private void ViewLogButton_Click(object sender, RoutedEventArgs e)
    {
        var logFile = AppLogger.GetCurrentLogFile();
        try
        {
            if (System.IO.File.Exists(logFile))
            {
                System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo
                {
                    FileName = logFile,
                    UseShellExecute = true
                });
            }
            else
            {
                System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo
                {
                    FileName = AppLogger.GetLogDirectory(),
                    UseShellExecute = true
                });
            }
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Could not open log file: {ex.Message}", "Error",
                MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    private void OpenLogFolderButton_Click(object sender, RoutedEventArgs e)
    {
        var logDir = AppLogger.GetLogDirectory();
        try
        {
            System.IO.Directory.CreateDirectory(logDir);
            System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo
            {
                FileName = logDir,
                UseShellExecute = true
            });
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Could not open log folder: {ex.Message}", "Error",
                MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    private void ImportSettingsButton_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new Microsoft.Win32.OpenFolderDialog
        {
            Title = "Select Previous Lite Install Folder"
        };

        if (dialog.ShowDialog() != true) return;

        var oldConfigDir = System.IO.Path.Combine(dialog.FolderName, "config");
        var serversJsonPath = System.IO.Path.Combine(oldConfigDir, "servers.json");
        if (!System.IO.File.Exists(serversJsonPath))
        {
            MessageBox.Show(
                "No config\\servers.json found in the selected folder.\n\nSelect the root folder of a previous Lite installation.",
                "Import Settings",
                MessageBoxButton.OK,
                MessageBoxImage.Warning);
            return;
        }

        try
        {
            // Import server connections (upsert by server name)
            var (imported, skipped, collided, refused) = _serverManager.ImportServersFromFile(serversJsonPath);

            // Import credential profiles from the SHARED config dir (M-1: NOT the per-user copy loop
            // below — profiles.json, like servers.json, lives in App.SharedConfigDirectory, so it must
            // be imported via ProfileManager which is backed by that dir). Source path is built from
            // the SAME oldConfigDir variable serversJsonPath uses (M1-R2).
            int profilesImported = 0, profilesSkipped = 0, profilesRefused = 0;
            string? profilesProblem = null;
            var profilesJsonPath = System.IO.Path.Combine(oldConfigDir, "profiles.json");
            if (System.IO.File.Exists(profilesJsonPath))
            {
                try
                {
                    (profilesImported, profilesSkipped, profilesRefused) = _profileManager.ImportProfilesFromFile(profilesJsonPath);
                }
                catch (Exception pex)
                {
                    AppLogger.Warn("Import", $"Failed to import profiles.json: {pex.Message}");
                    profilesProblem = pex.Message;
                }
            }

            /* Copy the config files and alert_state.json that don't already exist in the current install. The lists
               live in SettingsImport (#4961), which a test reads: the previous install's install-id.json is never
               among them, because two installs that shared an id would drop each other's Extended Events sessions. */
            var settingsFailed = new List<string>();
            int settingsCopied = SettingsImport.CopyMissing(
                oldConfigDir, dialog.FolderName, App.ConfigDirectory, App.DataDirectory, settingsFailed);

            var outcome = new SettingsImport.Outcome
            {
                Imported = imported,
                Skipped = skipped,
                Collided = collided,
                Refused = refused,
                ProfilesImported = profilesImported,
                ProfilesSkipped = profilesSkipped,
                ProfilesRefused = profilesRefused,
                ProfilesProblem = profilesProblem,
                ServersMissingProfile = _serverManager.GetAllServers().Count(s =>
                    !string.IsNullOrEmpty(s.CredentialProfileId) && _profileManager.GetProfile(s.CredentialProfileId) is null),
                SettingsCopied = settingsCopied,
                SettingsFailed = settingsFailed,
            };

            MessageBox.Show(SettingsImport.ClosingMessage(outcome), "Import Settings", MessageBoxButton.OK,
                outcome.HasProblems ? MessageBoxImage.Warning : MessageBoxImage.Information);

            if (imported > 0)
                RefreshServerList();
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Failed to import settings: {ex.Message}", "Import Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    private async void ImportDataButton_Click(object sender, RoutedEventArgs e)
    {
        /* Open folder browser to select the old Lite install directory */
        var dialog = new Microsoft.Win32.OpenFolderDialog
        {
            Title = "Select Previous Lite Install Folder",
            Multiselect = false
        };

        if (dialog.ShowDialog(this) != true || string.IsNullOrWhiteSpace(dialog.FolderName))
        {
            return;
        }

        var sourceFolder = dialog.FolderName;

        /* Validate that monitor.duckdb exists in the selected folder */
        if (!DataImportService.ValidateSourceFolder(sourceFolder))
        {
            MessageBox.Show(
                "The selected folder does not contain a monitor.duckdb file.\n\n" +
                "Please select the folder where the previous Lite application was installed.",
                "Invalid Folder",
                MessageBoxButton.OK,
                MessageBoxImage.Warning);
            return;
        }

        /* Prevent double-clicks */
        Sidebar.ImportDataMenuItem.IsEnabled = false;
        Sidebar.ImportDataMenuItem.Header = "Importing...";
        StatusText.Text = "Importing data from previous install...";

        try
        {
            var importService = new DataImportService(_databaseInitializer, App.ArchiveDirectory);

            /* The tryLockOldDb callback runs on the UI thread to show the retry dialog */
            var result = await Task.Run(async () =>
                await importService.RunImportAsync(sourceFolder, async _ =>
                {
                    var answer = MessageBoxResult.Cancel;
                    await Dispatcher.InvokeAsync(() =>
                    {
                        answer = MessageBox.Show(
                            "Could not lock the database to flush current data.\n\n" +
                            "Close the previous Lite application and click OK to try again.",
                            "Database Locked",
                            MessageBoxButton.OKCancel,
                            MessageBoxImage.Warning);
                    });
                    return answer == MessageBoxResult.OK;
                }));

            /* The archive views were rebuilt whenever the import reached the copy step, a partial import included: one
               whose old hot database could not be read still copies the old archive folder. So the overview, the server
               list and the status bar re-read the store before the outcome is shown. */
            if (result.ViewsRefreshed)
            {
                StatusText.Text = "Refreshing views after import...";
                await _serverManager.CheckAllConnectionsAsync();
                RefreshServerList();
                UpdateStatusBar();
            }

            if (result.Success)
            {
                StatusText.Text = result.HasFailures ? "Import finished with problems" : "Import complete";

                MessageBox.Show(
                    DataImportService.ClosingMessage(result),
                    result.HasFailures ? "Import Finished With Problems" : "Import Complete",
                    MessageBoxButton.OK,
                    result.HasFailures ? MessageBoxImage.Warning : MessageBoxImage.Information);
            }
            else
            {
                StatusText.Text = "Import cancelled or failed";
                if (!string.IsNullOrEmpty(result.ErrorMessage))
                {
                    MessageBox.Show(
                        result.ErrorMessage,
                        "Import Failed",
                        MessageBoxButton.OK,
                        MessageBoxImage.Error);
                }
            }
        }
        catch (Exception ex)
        {
            AppLogger.Error("DataImport", "Unhandled import error", ex);
            StatusText.Text = "Import failed";
            MessageBox.Show(
                $"An unexpected error occurred during import:\n\n{ex.Message}",
                "Import Error",
                MessageBoxButton.OK,
                MessageBoxImage.Error);
        }
        finally
        {
            Sidebar.ImportDataMenuItem.IsEnabled = true;
            Sidebar.ImportDataMenuItem.Header = "Import Data";
        }
    }

    /// <summary>
    /// Gets the ServerConnection from a context menu click on a server list item.
    /// </summary>
    private ServerConnection? GetServerFromContextMenu(object sender)
    {
        if (sender is not MenuItem menuItem) return null;
        var contextMenu = menuItem.Parent as ContextMenu;
        var border = contextMenu?.PlacementTarget as FrameworkElement;
        /* #2020 2b-i-b: the sidebar row's DataContext is now a FleetServerRow, not a ServerConnection. */
        return (border?.DataContext as FleetServerRow)?.Server.Connection;
    }

    private void ServerContextMenu_Connect_Click(object sender, RoutedEventArgs e)
    {
        var server = GetServerFromContextMenu(sender);
        if (server != null) ConnectToServer(server);
    }

    private void ServerContextMenu_Disconnect_Click(object sender, RoutedEventArgs e)
    {
        var server = GetServerFromContextMenu(sender);
        if (server != null) CloseServerTab(server.Id);
    }

    private void ServerContextMenu_ToggleFavorite_Click(object sender, RoutedEventArgs e)
    {
        var server = GetServerFromContextMenu(sender);
        if (server != null)
        {
            _serverManager.ToggleFavorite(server.Id);
            RefreshServerList();
        }
    }

    private void ServerContextMenu_Edit_Click(object sender, RoutedEventArgs e)
    {
        var server = GetServerFromContextMenu(sender);
        if (server == null) return;

        var dialog = new AddServerDialog(_serverManager, _profileManager, server) { Owner = this };
        if (dialog.ShowDialog() == true)
        {
            RefreshServerList();
        }
    }

    private async void ServerContextMenu_Remove_Click(object sender, RoutedEventArgs e)
    {
        var server = GetServerFromContextMenu(sender);
        if (server == null) return;

        var result = MessageBox.Show(
            $"Remove server '{server.DisplayNameWithIntent}'?",
            "Remove Server",
            MessageBoxButton.YesNo,
            MessageBoxImage.Question);

        if (result == MessageBoxResult.Yes)
        {
            CloseServerTab(server.Id);
            var removedCleanly = await RemoveServerAsync(server);
            RefreshServerList();
            /* #5650: when the tag clear gave up on a busy store, the removal left its own explanation in the status bar
               (what was and was not done). Writing "Removed server" over it, as this used to, hid that. */
            if (removedCleanly)
            {
                StatusText.Text = $"Removed server: {server.DisplayNameWithIntent}";
            }
        }
    }

    /// <summary>
    /// The one removal of a server from monitoring (#2033), used by both Remove and Manage Servers' Delete. State keyed
    /// on the storage-name hash (health, AG edge state #1696, tags #2020) returns if not cleared here, then the registry
    /// entry goes (#4795).
    /// <para>Returns <c>false</c> when the tag clear gave up on a busy database (#5650): the server is still removed, and
    /// the caller must leave the status bar message. Manage Servers ignores the result.</para>
    /// </summary>
    private async Task<bool> RemoveServerAsync(ServerConnection server)
    {
        var statusIsClean = true;
        var removedServerId = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage(server));

        /* The tag clear is the removal's only await, so it runs first, while the server is still whole: nothing
           has been dropped yet for a timer tick to see half-done. */
        if (_dataService != null)
        {
            try
            {
                /* #5650: the clear can wait up to 30 s for the local database, so the status bar says so. There is no
                   control to grey out here (the removal comes from a context menu and from Manage Servers' own window)
                   and the removal is not cancellable once started, so a second Remove of the same server is not
                   refused: the second clear finds nothing to clear. */
                StatusText.Text = StoreBusyReport.WaitingText($"removing '{server.DisplayName}'");
                await Task.Run(() => _dataService.ClearServerTagsForServerAsync(removedServerId));
                await Task.Run(() => _dataService.ClearQueryTagsForServerAsync(removedServerId));
                StatusText.Text = string.Empty;
            }
            catch (StoreLockTimeoutException ex)
            {
                /* The removal goes on without the clear, as it always has on a failure here; what the user needs to
                   know is that this one piece did not happen, and that adding the server again could bring its old tags back. */
                statusIsClean = false;
                StatusText.Text = StoreBusyReport.Report("Tags", $"Remove server '{server.DisplayName}': clear its tag assignments", ex,
                    $"removing '{server.DisplayName}'",
                    "the server was removed but its tag assignments were not cleared, and they come back if it is added again");
            }
            catch (PendingRestoreException ex)
            {
                StatusText.Text = string.Empty;
                AppLogger.Warn("Tags", $"Tags for the removed server were not cleared: {ex.Message}");
            }
            catch (Exception ex)
            {
                StatusText.Text = string.Empty;
                AppLogger.Info("Tags", $"Failed to clear tags for removed server: {ex.Message}");
            }
        }

        /* #4961: the server's long-query trace session is this install's, so it goes with the server. Awaited here, with the
           tag clear, so the block below still awaits nothing: one attempt for the whole step, and a failure or the timeout
           is logged by the drop and never stops the removal. */
        if (_collectorService != null)
        {
            using var sessionDrop = new System.Threading.CancellationTokenSource(RemoteCollectorService.LongQueryTraceRemovalTimeout);
            await _collectorService.DropLongQueryTraceOfRemovedServerAsync(server, sessionDrop.Token);
        }

        /* #4795: from the first drop to the delete nothing is awaited, so this runs on the UI thread without a
           timer tick in between. The state used to be dropped, then the tag clear awaited, then the registry entry
           deleted by the caller: a tick during that await still found the server registered and re-created the
           state that had just been dropped. */
        _collectorService?.ClearHealthForServer(removedServerId);
        _agAlertEvaluator.Forget(removedServerId);
        _dagAlertEvaluator.Forget(removedServerId);
        _agentIdentityAlerts?.Forget(removedServerId);
        _watchingSince.Forget(server.Id);
        _alertStateService.RemoveServerState(server.Id);
        /* #4795: the connection alert keeps its own per-server state, keyed by the connection's id rather than the
           storage-name hash. The pending retry goes with the server, and so do the two marks a send still in
           flight would read when its answer arrives: without the previous-state mark, that answer would find the
           server down and record a retry for a server that is gone, which nothing would ever clear. The tick's
           collector-error and XE-session marks are keyed the same way and go too, so a re-add starts from no mark
           rather than comparing its first readings against the removed server's. */
        _connectionAlertRetries.Clear(server.Id);
        _previousConnectionStates.Remove(server.Id);
        _lastConnectionDownAlertUtc.Remove(server.Id);
        _previousCollectorErrorStates.Remove(server.Id);
        _previousXeSessionFailureStates.Remove(server.Id);
        /* #3540 A4: the delta baselines and pass window too. The tab-close path already drops them, but a
           server deleted from Manage Servers with no tab open kept its cached counters, and a re-add inside
           the gap policy's hour subtracted the new server's counters from the old one's — a fabricated
           delta against a different identity. Same deterministic id, same one deep-cleanup. */
        _collectorService?.DeltaCalculator?.ClearServer(removedServerId);
        if (_collectorService != null)
        {
            _collectorService.DeleteRemovedServer(server);
        }
        else
        {
            _serverManager.DeleteServer(server.Id);
        }

        return statusIsClean;
    }

    private bool _sidebarCollapsed;

    /* #8219: false until the user collapses or opens the sidebar with its button. From then on the window width no longer
       switches it. */
    private bool _sidebarChosenByUser;

    /* The window width (DIPs) below which the sidebar's 280 px leaves too little for the tabs: it shows its rail instead. */
    private const double SidebarAutoCollapseWidth = 1100;

    private void ToggleSidebar_Click(object sender, RoutedEventArgs e)
    {
        _sidebarChosenByUser = true;
        SetSidebarCollapsed(!_sidebarCollapsed);
    }

    private void RootGrid_SizeChanged(object sender, SizeChangedEventArgs e)
    {
        if (_sidebarChosenByUser || !e.WidthChanged)
            return;

        var narrow = e.NewSize.Width < SidebarAutoCollapseWidth;
        if (narrow != _sidebarCollapsed)
            SetSidebarCollapsed(narrow);
    }

    private void SetSidebarCollapsed(bool collapsed)
    {
        _sidebarCollapsed = collapsed;

        if (collapsed)
        {
            SidebarColumn.Width = new GridLength(40);
            SidebarTitle.Visibility = Visibility.Collapsed;
            SidebarSubtitle.Visibility = Visibility.Collapsed;
            ServerSearchRow.Visibility = Visibility.Collapsed;
            SidebarToggleButton.Content = "»";
        }
        else
        {
            SidebarColumn.Width = new GridLength(280);
            SidebarTitle.Visibility = Visibility.Visible;
            SidebarSubtitle.Visibility = Visibility.Visible;
            ServerSearchRow.Visibility = Visibility.Visible;
            SidebarToggleButton.Content = "«";
        }

        /* #8306: the rail is 40 px. The list and the footer draw closer to its edges, each server row keeps only the inset its status
           dot needs and shows the dot alone, and the footer stacks its buttons as icons. The row template reads the two resources
           through DynamicResource, so swapping them here restyles every row at once. */
        ServerListView.Margin = collapsed ? new Thickness(4, 8, 4, 8) : new Thickness(8);
        Resources["SidebarRowPadding"] = collapsed ? new Thickness(3, 6, 3, 6) : new Thickness(8, 6, 8, 6);
        Resources["SidebarRowLabelVisibility"] = collapsed ? Visibility.Collapsed : Visibility.Visible;
        SidebarFooterBorder.Padding = collapsed ? new Thickness(4, 8, 4, 8) : new Thickness(8, 8, 8, 8);
        Sidebar.SetCompact(collapsed);
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e)
    {
        try
        {
            StatusText.Text = "Refreshing...";

            // Check all server connections
            await _serverManager.CheckAllConnectionsAsync();

            RefreshServerList();
            UpdateStatusBar();

            StatusText.Text = "Refresh complete";
        }
        catch (Exception ex)
        {
            StatusText.Text = $"Refresh failed: {ex.Message}";
        }
    }

    /// <summary>Flips each server's muted-bell (#2031) from the persisted whole-server silence set, so a
    /// silenced server shows the bell right of its status dot instead of looking healthy-quiet. In-memory
    /// lookup (no store read); rides the 30-second status poll and every list refresh, and is nudged directly
    /// by the Silence/Unsilence handlers so the bell flips instantly. The Lite twin of the Viewer's
    /// UpdateServerSilencedAsync, keyed on the ServerConnection GUID (what AlertStateService stores).</summary>
    private void RefreshSilencedIndicators()
    {
        var overviewChanged = false;
        foreach (var server in _serverManager.GetAllServers())
        {
            var silenced = _alertStateService.IsServerSilenced(server.Id);
            server.SetSilenced(silenced);

            /* Keep the Overview card's bell in step (matched by storage server id, not host name, so databases
               on one Azure SQL Database server each keep their own bell). Only a real flip triggers a rebind,
               so a quiet 30-second poll never churns the Overview or resets its scroll position. */
            if (ServerSummaryItem.StampSilenced(_overviewSummaries, server, silenced))
            {
                overviewChanged = true;
            }
        }

        if (overviewChanged)
        {
            ApplyOverviewView();
        }
    }

    /// <summary>
    /// Tray notice for a failing webhook channel (#4750): one at <see cref="WebhookAlertService.FailingChannelThreshold"/>
    /// failures, one when it delivers again or is turned off (<see cref="WebhookChannelFailurePolicy"/>, as Darling).
    /// The text never includes the error, which can carry the webhook URL. The edge state advances even with alerts off,
    /// so re-enabling does not announce a standing failure.
    /// </summary>
    private void CheckWebhookChannelsAndNotify()
    {
        try
        {
            /* One entry per destination (the settings row's, and each route's own), remembered by its Key and named by its
               Label, so two routes pointing one channel at two destinations are told apart and the notice names the route.
               The deciding and the remembering are WebhookChannelCheck's, which pins without a window. */
            foreach (var (notice, label, count) in WebhookChannelCheck.Look(_webhookAlertService.GetChannelFailureCounts(), _webhookChannelFailing))
            {
                if (App.AlertsEnabled
                    && WebhookChannelTrayNotice.For(notice, label, count) is { } text)
                {
                    _trayService?.ShowNotification(
                        text.Title,
                        text.Message,
                        notice == WebhookChannelNotice.Failing
                            ? Hardcodet.Wpf.TaskbarNotification.BalloonIcon.Warning
                            : Hardcodet.Wpf.TaskbarNotification.BalloonIcon.Info);
                }
            }
        }
        catch (Exception ex)
        {
            AppLogger.Error("ConnectionAlerts", $"Webhook channel check failed: {ex.Message}", ex);
        }
    }

    private void CheckConnectionsAndNotify()
    {
        try
        {
            RefreshSilencedIndicators();
            var servers = _serverManager.GetAllServers();
            bool needsRefresh = false;
            foreach (var server in servers)
            {
                var status = _serverManager.GetConnectionStatus(server.Id);
                /* #9084: no live status for a server whose collection is off, so no edge from it: no unreachable or restored notice. */
                server.IsOnline = server.IsEnabled ? status?.IsOnline : null;
                server.UnreachableReason = status?.UnreachableReason;
                server.HostChangeNotice = _serverManager.HostChange(server)?.Describe(server);
                if (!server.IsEnabled || status?.IsOnline == null) continue;

                bool isOnline = status.IsOnline == true;
                /* #5642: an offline reading ends the connection, so the next online one is a new "watching since". */
                _watchingSince.Observe(server.Id, isOnline, DateTime.UtcNow);
                var healthSummary = _collectorService != null && isOnline
                    ? _collectorService.GetHealthSummary(server)
                    : null;
                bool hasErrors = healthSummary?.ErroringCollectors > 0;
                server.HasCollectorErrors = hasErrors;

                /* null = never observed: a silent baseline (no edge, but a refresh). */
                bool? previouslyOnline = _previousConnectionStates.TryGetValue(server.Id, out var prev) ? prev : null;
                /* #4732: one clock reading is the policy's "now" and the "now" the retry's due time is clamped against. */
                var nowUtc = DateTime.UtcNow;
                var connectionDecision = ConnectionAlertPolicy.Decide(
                    previouslyOnline,
                    isOnline,
                    App.NotifyConnectionDownAtStartup,
                    App.ConnectionRefireMinutes > 0 ? TimeSpan.FromMinutes(App.ConnectionRefireMinutes) : null,
                    /* #4732: a stamp ahead of the clock (it stepped back) is replaced by this reading, not waited out. */
                    LastFiredStamp.TryGet(_lastConnectionDownAlertUtc, server.Id, nowUtc, out var lastDown) ? lastDown : null,
                    nowUtc,
                    /* #4795: none while this server's last send is still running. The due time only moves when the
                       send's answer is recorded, which can be a whole SMTP timeout after the send began, and until
                       then every tick would find the retry due and send it again. */
                    _connectionAlertSends.RetryDueUtc(server.Id, _connectionAlertRetries, nowUtc));

                /* #4795: a restore ends the outage and any retry still pending for it, whether or not the
                   notify toggles below let the notice out. */
                if (connectionDecision == ConnectionAlertDecision.Restored)
                {
                    _connectionAlertRetries.Clear(server.Id);
                }

                if (App.AlertsEnabled && App.NotifyConnectionChanges)
                {
                    /* Each announcement routes through Lite's alert path — email + webhook + a
                       config_alert_log row (#1506) — alongside the tray balloon it always showed. The shared
                       policy is the trigger: edge-only by default (one "Server Unreachable" per outage), with
                       the two #1659 opt-ins — announce a server already down at first sight, and re-announce
                       a standing outage every N minutes. Every down flavor delivers under the SAME
                       "Server Unreachable" metric name, because downstream automation (the webhook-driven
                       auto-heal loop this exists for) matches on it. */
                    if (connectionDecision is ConnectionAlertDecision.Lost
                        or ConnectionAlertDecision.AlreadyDownAtFirstSight
                        or ConnectionAlertDecision.StillDown)
                    {
                        var reason = status.ErrorMessage ?? "unknown error";
                        var detail = connectionDecision switch
                        {
                            ConnectionAlertDecision.AlreadyDownAtFirstSight =>
                                $"Already unreachable when monitoring started: {reason}",
                            /* #4795: with re-fire off a StillDown can only be the retry of an alert no channel
                               delivered. With re-fire on the text stays as it was. */
                            ConnectionAlertDecision.StillDown when App.ConnectionRefireMinutes <= 0 =>
                                $"Still unreachable (the previous alert reached no channel, so it is sent again): {reason}",
                            ConnectionAlertDecision.StillDown =>
                                $"Still unreachable (re-alerting every {App.ConnectionRefireMinutes} min): {reason}",
                            _ => reason
                        };

                        _trayService?.ShowNotification(
                            "Server Offline",
                            $"{server.DisplayNameWithIntent} is unreachable: {reason}",
                            Hardcodet.Wpf.TaskbarNotification.BalloonIcon.Error);

                        var send = SendConnectionAlert(server, "Server Unreachable", reason, detail);
                        _lastConnectionDownAlertUtc[server.Id] = DateTime.UtcNow;
                        /* #4795: marked running here and unmarked in the note's finally. The retry tracker is NOT
                           cleared at dispatch: that would end the failed-send streak, and a lasting failure would
                           be retried at a minute every time instead of doubling. */
                        _connectionAlertSends.Begin(server.Id);
                        _ = NoteConnectionAlertSentAsync(server.Id, send);
                    }
                    else if (connectionDecision == ConnectionAlertDecision.Restored)
                    {
                        _trayService?.ShowNotification(
                            "Server Online",
                            $"{server.DisplayNameWithIntent} is back online",
                            Hardcodet.Wpf.TaskbarNotification.BalloonIcon.Info);

                        SendConnectionAlert(server, "Server Restored", "Online", "Connection restored");
                        _lastConnectionDownAlertUtc.Remove(server.Id);
                    }
                }

                /* Refresh on a genuine change, and on the first sighting of this server. */
                if (previouslyOnline is null || previouslyOnline != isOnline)
                {
                    needsRefresh = true;
                }

                if (_previousCollectorErrorStates.TryGetValue(server.Id, out var prevHasErrors) && prevHasErrors != hasErrors)
                    needsRefresh = true;

                /* One-time balloon when an Extended Events capture (blocking, deadlock or long-query)
                   can't start because its XE session couldn't be created or read (#1086, #4731).
                   Edge-triggered on the false→true transition so it doesn't re-fire every poll while
                   the condition persists. */
                bool xeSessionDown = healthSummary?.XeSessionFailures.Count > 0;
                _previousXeSessionFailureStates.TryGetValue(server.Id, out var wasXeSessionDown);

                if (App.AlertsEnabled && xeSessionDown && !wasXeSessionDown)
                {
                    var captures = NameXeCaptures(healthSummary!.XeSessionFailures.Select(f => f.CollectorName));
                    var reason = healthSummary.XeSessionFailures[0].XeSessionMessage ?? "unknown error";

                    _trayService?.ShowNotification(
                        "Capture Not Running",
                        $"{server.DisplayNameWithIntent}: {captures} capture can't start ({reason})",
                        Hardcodet.Wpf.TaskbarNotification.BalloonIcon.Warning);
                }

                _previousXeSessionFailureStates[server.Id] = xeSessionDown;
                _previousConnectionStates[server.Id] = isOnline;
                _previousCollectorErrorStates[server.Id] = hasErrors;
            }

            if (needsRefresh)
            {
                RefreshServerList();
            }
        }
        catch (Exception ex)
        {
            AppLogger.Error("ConnectionAlerts", $"Connection check notify failed: {ex.Message}", ex);
        }

        /* #8304: the selected server tab's status bar follows the cached connection status this check reads (the collection loop's
           CheckAllConnectionsAsync, the Refresh button and the connect-time check refresh it): Offline when its server went down,
           Connected when it came back, and otherwise only while the bar still shows the text written for it. */
        FollowSelectedServerTabStatus();
    }

    }
