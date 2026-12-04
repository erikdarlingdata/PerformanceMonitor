/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Runtime.InteropServices;
using System.Security.AccessControl;
using System.Security.Principal;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Interop;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Notifications;
using System.Windows.Threading;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite;

public enum CpuAlertMode
{
    /// <summary>sql_server_cpu + other_process_cpu — matches OS user+system, "is the box in trouble".</summary>
    Total,
    /// <summary>SQL Server scheduler ProcessUtilization only.</summary>
    SqlOnly
}

public partial class App : Application
{
    [DllImport("shell32.dll", SetLastError = true)]
    private static extern void SetCurrentProcessExplicitAppUserModelID([MarshalAs(UnmanagedType.LPWStr)] string appId);

    private const string MutexName = "PerformanceMonitorLite_SingleInstance";
    /* Version-aware single-instance + upgrade handoff (plans/single-instance-upgrade-handoff.md):
       a newer build launched over an older tray-resident one closes it and takes over instead of
       being handed back the stale in-memory version. The coordinator owns the mutex + the exit
       listener for the life of the owning process. */
    private const string ExitForUpgradeEventName = "PerformanceMonitorLite_ExitForUpgrade";
    private SingleInstanceCoordinator? _instanceCoordinator;

    /// <summary>#9184: cancelled when the exit channel (<c>--stop</c> or an upgrade handoff) asks this instance to shut down.</summary>
    private readonly CancellationTokenSource _stopRequested = new();

    /* Single-instance "surface the window" channel (#769, #1050). A second launch signals this named
       event and exits; the owning instance restores its window through WPF's own Show() path
       (MainWindow.RestoreFromTray). The old approach poked the HWND with raw Win32 ShowWindow, which
       leaves a tray-hidden (WPF Visibility.Hidden) window visible but blank — the root cause of the
       "blank window after relaunch" reports. */
    private const string ShowWindowEventName = "PerformanceMonitorLite_ShowWindow";
    private SingleInstanceSignal? _instanceSignal;
    private MainWindow? _mainWindow;

    /// <summary>#9142: what this start does (--headless, --stop), read once from the command line.</summary>
    private LiteStartupPlan _startupPlan = new(Headless: false, Stop: false);

    /// <summary>#9142: the plan of this process, for the parts of the app that build the tray and the window.</summary>
    internal static LiteStartupPlan StartupPlan { get; private set; } = new(Headless: false, Stop: false);

    /// <summary>#9142: true when this process runs with no window and no tray icon (<c>--headless</c>).</summary>
    public static bool IsHeadless => HeadlessUi.IsHeadless;

    /// <summary>
    /// Gets the application data directory where config and data files are stored.
    /// </summary>
    public static string DataDirectory { get; private set; } = string.Empty;

    /// <summary>
    /// Whether this is the first start of this build with a data folder an earlier Lite used (its monitor.duckdb or
    /// settings.json existed). Decides whether the first run of the per-user record of confirmed server settings binds
    /// anything (ServerHostBindings.IsFirstStartInUsedFolder).
    /// </summary>
    public static bool HadLiteDataAtStart { get; private set; }

    /// <summary>
    /// Gets the path to the DuckDB database file.
    /// </summary>
    public static string DatabasePath { get; private set; } = string.Empty;

    /// <summary>
    /// Gets the per-user config directory path. Holds settings.json, schedules, and
    /// other per-user preferences. Lives under the data root, which is deliberately a
    /// SIBLING of the install directory rather than inside it — Velopack's in-place
    /// update left data alone, but re-running Setup.exe deletes the install directory
    /// outright (#1832). See <see cref="Services.DataRootMigration"/>.
    /// </summary>
    public static string ConfigDirectory { get; private set; } = string.Empty;

    /// <summary>
    /// Gets the machine-wide config directory under %ProgramData% used for files that
    /// should be shared across Windows users on the same machine — currently just
    /// servers.json (the list of monitored servers). Credentials remain per-user in
    /// Windows Credential Manager.
    /// </summary>
    public static string SharedConfigDirectory { get; private set; } = string.Empty;

    /// <summary>
    /// Gets the archive directory path for Parquet files.
    /// </summary>
    public static string ArchiveDirectory { get; private set; } = string.Empty;

    /// <summary>
    /// #4535: the plan analyzer's per-rule config, read from settings.json's optional "analyzer" key
    /// (the same shape darling.json's "analyzer" section takes) alongside the other UI defaults
    /// <see cref="LoadDefaultTimeRange"/> reads. Never null; a missing key or malformed settings.json
    /// is <see cref="PerformanceMonitor.PlanAnalysis.AnalyzerConfig.Default"/>.
    /// </summary>
    public static PerformanceMonitor.PlanAnalysis.AnalyzerConfig AnalyzerConfig { get; set; } =
        PerformanceMonitor.PlanAnalysis.AnalyzerConfig.Default;

    /// <summary>
    /// Gets the default time range in hours for new server tabs.
    /// </summary>
    public static int DefaultTimeRangeHours { get; set; } = 4;

    /// <summary>
    /// #5562: the default range as a picker id ("30m", "2d", "previous-week"), read from <c>default_time_range</c> when the
    /// file names a preset or a calendar period the legacy hours key cannot spell. Null means "use
    /// <see cref="DefaultTimeRangeHours"/>". <see cref="DefaultTimeRange"/> is the one place the two meet.
    /// </summary>
    public static string? DefaultTimeRangeId { get; set; }

    /// <summary>The range a new server tab opens on: <see cref="DefaultTimeRangeId"/> when set, else <see cref="DefaultTimeRangeHours"/> (the old key, kept readable).</summary>
    public static PerformanceMonitor.Ui.TimeRangeSpec DefaultTimeRange =>
        Helpers.LiteTimeRange.FromSettings(DefaultTimeRangeId, DefaultTimeRangeHours);

    /// <summary>Holds a chosen default in memory: a whole-hour range in the legacy hours value (clearing the id), anything else in the id.</summary>
    internal static void ApplyDefaultTimeRange(string? rangeId, int? hours)
    {
        if (hours is { } h)
        {
            DefaultTimeRangeHours = h;
            DefaultTimeRangeId = null;
        }
        else
        {
            DefaultTimeRangeId = rangeId;
        }
    }

    /// <summary>Writes a chosen default into the settings document: the same split as <see cref="ApplyDefaultTimeRange"/>, so the two keys never disagree.</summary>
    internal static void WriteDefaultTimeRange(System.Text.Json.Nodes.JsonNode root, string? rangeId, int? hours)
    {
        if (hours is { } h)
        {
            root["default_time_range_hours"] = h;
            if (root is System.Text.Json.Nodes.JsonObject o)
            {
                o.Remove("default_time_range");
            }
        }
        else
        {
            root["default_time_range"] = rangeId;
        }
    }

    /// <summary>
    /// Whether the server-tab auto-refresh timer starts running (#3479). One preference across every
    /// tab, like <see cref="DefaultTimeRangeHours"/> above: the reporter's mental model is "the app's
    /// refresh setting", so a tab opened after the change and a tab restored at the next launch must
    /// both take it — per-tab rows would make the same toggle mean different things in different tabs.
    /// </summary>
    public static bool AutoRefreshEnabled { get; set; } = true;

    /// <summary>
    /// The server-tab auto-refresh interval in seconds (#3479). Stored in its unit rather than as the
    /// toolbar combo's index for the same reason the time range stores hours: an index is a fact about
    /// today's XAML, and reordering the combo would silently re-meaning every settings.json in the
    /// field. <c>ServerTab.AutoRefreshIndexForSeconds</c> maps a value this combo does not offer back
    /// to the XAML default, so a hand-edited 45 cannot pick a fourth interval into existence.
    /// </summary>
    public static int AutoRefreshIntervalSeconds { get; set; } = 60;

    /// <summary>
    /// How far a plan operator's actual row count may diverge from its estimate before the plan viewer
    /// colors the edge feeding it (#4579), matching PerformanceStudio's <c>AccuracyRatioDivergenceLimit</c>
    /// setting. The viewer floors this at <see cref="PerformanceMonitor.PlanAnalysis.PlanEdgeColour.MinDivergenceLimit"/>
    /// when it renders, so a hand-edited settings.json value below that has no effect.
    /// </summary>
    public static double AccuracyRatioDivergenceLimit { get; set; } = PerformanceMonitor.PlanAnalysis.PlanEdgeColour.DefaultDivergenceLimit;

    /* Alert settings */
    public static bool AlertsEnabled { get; set; } = true;
    public static bool NotifyConnectionChanges { get; set; } = true;

    /// <summary>#1659 opt-in: announce a server that is already down on its first-ever observation (an app
    /// started mid-outage otherwise never alerts — there was no edge to see). Default off: the classic
    /// edge-only behavior.</summary>
    public static bool NotifyConnectionDownAtStartup { get; set; }

    /// <summary>#1659 opt-in: re-announce a standing outage every N minutes (0 = off, the classic one-alert-
    /// per-outage behavior). Re-fires deliver under the SAME "Server Unreachable" metric name so
    /// webhook-driven automation keyed on it re-triggers.</summary>
    public static int ConnectionRefireMinutes { get; set; }

    /// <summary>#1696: the master switch for the Availability Group alert family — failover, replica
    /// disconnect/reconnect, sync fell behind, database suspended. Default on, matching Darling's
    /// notify_ag_health: a server with no AGs collects no AG rows so the alerts are silent anyway, and an
    /// operator who DOES run AGs should not have to find a switch to be told about a failover.</summary>
    public static bool NotifyAgHealth { get; set; } = true;

    /// <summary>#1696: "AG Sync Fell Behind" fires when a secondary's secondary_lag_seconds reaches this
    /// (0 = off). Default 300, the same as Darling's ag_lag_alert_seconds.</summary>
    public static int AgLagAlertSeconds { get; set; } = 300;

    /// <summary>#1696: the second, independent "AG Sync Fell Behind" trigger — the secondary's
    /// redo_queue_size in KILOBYTES (0 = off, the default). Off because a healthy redo queue size is entirely
    /// workload-dependent, and because a legitimate post-resume catch-up spike would otherwise page.</summary>
    public static long AgRedoQueueAlertKb { get; set; }

    /// <summary>#2426: re-announce a replica that is STILL disconnected every N minutes (0 = off, the
    /// shipped default, so nothing starts re-alerting on upgrade). "AG Replica Disconnected" is otherwise a
    /// pure edge, which means a replica down for a week announces itself exactly once and a week-long outage
    /// is indistinguishable from a momentary blip in the alert history. Re-fires deliver under the SAME
    /// metric name so webhook automation keyed on it re-triggers. Darling's ag_disconnect_refire_minutes,
    /// same 0-1440 clamp.</summary>
    public static int AgDisconnectRefireMinutes { get; set; }

    public static bool AlertCpuEnabled { get; set; } = true;
    public static int AlertCpuThreshold { get; set; } = 80;
    /// <summary>Which CPU metric the alert evaluates against. Total = sql_server_cpu + other_process_cpu (matches OS user+system). SqlOnly = SQL Server scheduler %.</summary>
    public static CpuAlertMode AlertCpuMode { get; set; } = CpuAlertMode.Total;
    public static bool AlertBlockingEnabled { get; set; } = true;
    public static int AlertBlockingThreshold { get; set; } = BlockingPageRule.CountThresholdDefault;
    /// <summary>
    /// #1839: fire when the latest blocking snapshot's TOTAL blocked wait reaches this many seconds.
    /// 0 = off. It ships at <see cref="BlockingPageRule.WaitSecondsThresholdDefault"/> (60, since #7083), which is also the bar for one
    /// blocked event to page at once. A count threshold can't tell one session blocked for an hour
    /// from one blocked for a second, and this bar can.
    /// </summary>
    public static int AlertBlockingWaitSecondsThreshold { get; set; } = BlockingPageRule.WaitSecondsThresholdDefault;
    public static bool AlertDeadlockEnabled { get; set; } = true;
    public static int AlertDeadlockThreshold { get; set; } = 1;
    public static bool AlertPoisonWaitEnabled { get; set; } = true;
    public static int AlertPoisonWaitThresholdMs { get; set; } = 500;
    /* #5641: the Runnable Queue alert - runnable tasks per visible online scheduler, averaged over the last 5 minutes' collections
       (at least 3, else the newest 3 inside 10 minutes). The pair is
       clamped on read by RunnableQueueEvaluator.ClampBars (Warning at least 1, Critical never below Warning). */
    public static bool AlertRunnableQueueEnabled { get; set; } = true;
    public static int AlertRunnableQueueWarningPerScheduler { get; set; } = PerformanceMonitor.Alerting.RunnableQueueEvaluator.DefaultWarningPerScheduler;
    public static int AlertRunnableQueueCriticalPerScheduler { get; set; } = PerformanceMonitor.Alerting.RunnableQueueEvaluator.DefaultCriticalPerScheduler;
    /* #5640: the Client Timeouts alert - client attentions (cancels and timeouts) per minute over the covered span. ON by default since #5736
       (the bars are relative to each server's own normal rate). The pair is clamped on read by AttentionEvaluator.ClampBars. */
    public static bool AlertClientTimeoutsEnabled { get; set; } = true;
    public static int AlertClientTimeoutsWarningPerMinute { get; set; } = PerformanceMonitor.Alerting.AttentionEvaluator.DefaultWarningPerMinute;
    public static int AlertClientTimeoutsCriticalPerMinute { get; set; } = PerformanceMonitor.Alerting.AttentionEvaluator.DefaultCriticalPerMinute;
    /* #5736: the two bars above are FLOORS. The bar in force for a server is the higher of its floor and the multiple times the server's own
       baseline (the p99.9 of its 3-minute average attention rate over the last 7 days). The pair is clamped on read by AttentionBaselineMath.ClampMultiples. */
    public static int AlertClientTimeoutsWarningMultiple { get; set; } = PerformanceMonitor.Alerting.AttentionBaselineMath.DefaultWarningMultiple;
    public static int AlertClientTimeoutsCriticalMultiple { get; set; } = PerformanceMonitor.Alerting.AttentionBaselineMath.DefaultCriticalMultiple;
    public static bool AlertLongRunningQueryEnabled { get; set; } = true;
    public static int AlertLongRunningQueryThresholdMinutes { get; set; } = 30;
    public static int AlertLongRunningQueryMaxResults { get; set; } = 5;
    public static bool AlertLongRunningQueryExcludeSpServerDiagnostics { get; set; } = true;
    public static bool AlertLongRunningQueryExcludeWaitFor { get; set; } = true;
    public static bool AlertLongRunningQueryExcludeBackups { get; set; } = true;
    public static bool AlertLongRunningQueryExcludeMiscWaits { get; set; } = true;
    public static bool AlertLongRunningQueryExcludeCdc { get; set; } = true;
    /* #3653 (A5, Q5): the Long-Running Query opt-out knob — program_name PREFIXES and exact login_names whose
       sessions the alert does not evaluate (case-insensitive; LongRunningQueryExclusions is the rule and names
       the four classes the production read found). SEEDED: these initial values are the defaults an install
       that has never written the key evaluates with — the SQL Agent job-step program prefix and the two
       NT AUTHORITY service logins. The settings.json reader below REPLACES a list when its key is PRESENT,
       even with an empty array, so an operator who clears a list in the Settings window (which always writes
       both keys) has cleared it for good; a key that is ABSENT leaves the seed standing. Persisted as two JSON
       arrays beside alert_excluded_databases, edited on the Settings window's Alerts tab as comma-separated
       text. */
    public static List<string> AlertLongRunningQueryExcludedProgramNamePrefixes { get; set; } = LongRunningQueryExclusions.DefaultProgramNamePrefixes.ToList();
    public static List<string> AlertLongRunningQueryExcludedLogins { get; set; } = LongRunningQueryExclusions.DefaultLogins.ToList();
    public static List<string> AlertExcludedDatabases { get; set; } = new();
    /* #6098: mount points the Volume Free Space alert ignores on every server (VolumeExclusions is the match
       rule). Empty by default; persisted as the alert_excluded_volumes array, edited on the Alerts tab. */
    public static List<string> AlertExcludedVolumes { get; set; } = new();
    public static bool AlertTempDbSpaceEnabled { get; set; } = true;
    public static bool AlertTempDbGrowthFitEnabled { get; set; } = true;
    public static int AlertTempDbSpaceThresholdPercent { get; set; } = 80;
    public static bool AlertTempDbLogSpaceEnabled { get; set; } = true;
    public static int AlertTempDbLogSpaceThresholdPercent { get; set; } = 80;
    public static bool AlertInstanceRestartedEnabled { get; set; } = true;
    public static bool AlertMemoryDumpsEnabled { get; set; } = true;
    public static bool AlertSevereErrorEnabled { get; set; } = false;
    /* #10153: off by default. The bars are clamped on read by WaitPileupEvaluator.ClampBars (Warning at least 1, Critical never below Warning),
       the window by WaitPileupEvaluator.ClampWindow. */
    public static bool AlertWaitPileupEnabled { get; set; } = false;
    public static int AlertWaitPileupWarningRequests { get; set; } = PerformanceMonitor.Alerting.WaitPileupEvaluator.DefaultWarningRequests;
    public static int AlertWaitPileupCriticalRequests { get; set; } = PerformanceMonitor.Alerting.WaitPileupEvaluator.DefaultCriticalRequests;
    public static int AlertWaitPileupWindowMinutes { get; set; } = PerformanceMonitor.Alerting.WaitPileupEvaluator.DefaultWindowMinutes;
    public static bool AlertLowDiskEnabled { get; set; } = true;
    public static int AlertLowDiskThresholdPercent { get; set; } = 10; // Alert when a volume's free space < X% (0 disables this check)
    public static int AlertLowDiskThresholdGb { get; set; } = 5;        // Alert when a volume's free space < X GB (0 disables this check)
    public static int AlertDiskCriticalFreePercent { get; set; } = 3;   // #2107: at/below this % free the low-disk alert grades CRITICAL (#1136 tier)
    public static int AlertDiskCriticalFreeGb { get; set; } = 2;        // #2107: at/below this many GB free is CRITICAL on any volume (OR-ed with the %)
    public static bool AlertPvsEnabled { get; set; } = true;            // #1984 ADR persistent version store pressure
    public static int AlertPvsThresholdPercent { get; set; } = 40;      // Alert when an ADR database's PVS >= X% of its data files (0 disables this check)
    public static int AlertPvsFloorGb { get; set; } = 1;                // AND-qualifier: the PVS must also be >= X GB (0 removes the floor)
    public static bool AlertFileGrowthEnabled { get; set; }             // #2349 database file growth -- OFF by default
    public static int AlertFileGrowthRiseMb { get; set; } = 10240;      // RISE gate: a file growing >= X MB per HOUR, averaged over the lookback (#3539 A8c; 0 disables this gate)
    public static int AlertFileGrowthVolumePercent { get; set; } = 60;  // LEVEL gate: a file is >= X% of its volume (0 disables this gate)
    public static int AlertFileGrowthLookbackMinutes { get; set; } = 60;// the window the rise rate is averaged over
    public static bool AlertLongRunningJobEnabled { get; set; } = true;
    public static int AlertLongRunningJobMultiplier { get; set; } = 3;
    public static bool AlertFailedJobEnabled { get; set; } = true;
    public static int AlertFailedJobLookbackMinutes { get; set; } = 60;  // Look back this many minutes for failed Agent job runs
    /* Database-state alert: fire when a database's current state deviates from its expected
       (auto-seeded baseline or per-database override) state. Per-database expected states live in the
       config_database_state_expected table, not here — this is only the master enable. */
    public static bool AlertDatabaseStateEnabled { get; set; } = true;
    public static int AlertCooldownMinutes { get; set; } = 5;  // Tray notification cooldown between repeated alerts
    public static int EmailCooldownMinutes { get; set; } = 15; // Email cooldown between repeated alerts
    /* #1141: deadlock/blocking notification delivery — Summary (one batched card per cycle, the default)
       or PerEvent (one notification per distinct incident, capped, for per-incident ticketing). */
    public static AlertNotificationMode AlertDeliveryMode { get; set; } = AlertNotificationMode.Summary;
    public static int AlertPerEventMaxPerCycle { get; set; } = AlertDefaults.PerEventMax; // Max per-event notifications per cycle before "+N more"
    public static string MuteRuleDefaultExpiration { get; set; } = "24 hours"; // Default expiration for new mute rules
    public static bool LogAlertDismissals { get; set; } = true; // Log alert dismiss/mute actions to file

    /* Automated analysis production (D0): run the triage engine and persist findings on
       the independent AnalysisIntervalMinutes cadence. Decoupled from notification delivery
       (AnalysisNotificationsEnabled). Default ON so the recommendations data exists. */
    public static bool AnalysisEnabled { get; set; } = true;

    /* Automated analysis notifications (scheduled triage) */
    public static bool AnalysisNotificationsEnabled { get; set; } = false;  // Delivery gate — analysis runs regardless
    public static int AnalysisIntervalMinutes { get; set; } = 30;           // How often scheduled analysis runs
    public static double AnalysisNotifySeverity { get; set; } = 1.5;        // Minimum finding severity (0.0-2.0) to notify on
    public static int AnalysisNotifyCooldownMinutes { get; set; } = 360;    // Re-notify gap per finding (keyed by StoryPathHash)
    public static int AnalysisTimeoutSeconds { get; set; } = 120;           // Per-server analysis timeout

    /* #3712: where a notify-worthy but UNCORROBORATED finding goes — a lone fact, no second fact in its chain and
       no matched co-fire check. Digest (shipped) keeps it off email, the webhooks and the tray: it is persisted,
       shown in Recommendations with a not-paged marker, and recorded in the alert log as notification_type
       'digest' with the reason. Page restores the pre-#3712 behaviour where every finding at or above
       AnalysisNotifySeverity is delivered. A corroborated finding is delivered under either value. Stored in
       the settings file as analysis_uncorroborated_route ('digest' / 'page') — the same spelling Darling's
       darling.json analysis.uncorroboratedRoute and both MCP surfaces use. */
    public static FindingRoute AnalysisUncorroboratedRoute { get; set; } = FindingRoute.Digest;

    /* Connection settings */
    public static int ConnectionTimeoutSeconds { get; set; } = 5;

    /// <summary>#8146: the max_events_limit the deadlock, blocked-process and long-query sessions are created with (settings.json xe_ring_buffer_max_events), 1000 to 10000.</summary>
    public static int XeRingBufferMaxEvents { get; set; } = RingBufferTarget.DefaultMaxEvents;

    /* CSV export settings */
    public static string CsvSeparator { get; set; } = GetDefaultCsvSeparator();

    private static string GetDefaultCsvSeparator()
    {
        /* Auto-detect: use semicolon when the locale's decimal separator is a comma (Italian, German, French, etc.) */
        return System.Globalization.CultureInfo.CurrentCulture.NumberFormat.NumberDecimalSeparator == "," ? ";" : ",";
    }

    /* Collection settings */
    /* #2167: the Query Store history backfill (#2058) — fills gaps the live path never takes (a
       first-contact tail, an outage hole, a freshly restored database's imported catalog) in bounded
       background slices. Default ON. Turn it off when a heavy catch-up is costing the monitored server
       more than the history is worth; live collection is unaffected and re-enabling resumes exactly
       where the watermarks left off, so nothing is lost by pausing it. Darling's equivalent is a store
       column (V58) because a headless service has no window to click. */
    public static bool QueryStoreBackfillEnabled { get; set; } = true;

    /* System tray settings */
    public static bool MinimizeToTray { get; set; } = true;

    /* Time display mode ("ServerTime", "LocalTime", "UTC") */
    public static string TimeDisplayMode { get; set; } = "ServerTime";

    /* Color theme ("Dark" or "Light") */
    public static string ColorTheme { get; set; } = "Dark";

    /// <summary>The Alert Details window's last size (#5847), so a window enlarged to read a long blocking alert opens at
    /// that size next time. 0 = never resized: the window's own default size.</summary>
    public static double AlertDetailWindowWidth { get; set; }

    /// <summary>The Alert Details window's last height (#5847); see <see cref="AlertDetailWindowWidth"/>.</summary>
    public static double AlertDetailWindowHeight { get; set; }

    /* NOC Overview tile sort ("Cpu" = CPU% descending default, or "Name") */
    public static ServerOverviewSortMode OverviewSortMode { get; set; } = ServerOverviewSort.Default;

    /// <summary>The Settings window tab open when it last closed (#5846), by the tab's name ("AlertRulesTab"). Empty, or
    /// a name no tab has any more, opens the first tab. Written by the Settings window on close.</summary>
    public static string SettingsWindowTab { get; set; } = "";

    /// <summary>Sidebar fleet-tree groups the user has collapsed (#2020 2b-i-b), each a
    /// <c>FleetGroupKey.ToStorageString()</c> value ("Favorites" / "Untagged" / "Tag:{id}"), so expand/collapse
    /// survives a restart — the Lite twin of the viewer's <c>ViewerPreferences.CollapsedFleetGroups</c>.</summary>
    public static List<string> CollapsedFleetGroups { get; set; } = new();

    /* Update check settings */
    public static bool CheckForUpdatesOnStartup { get; set; } = true;

    /* Teams webhook settings */
    public static bool TeamsWebhookEnabled { get; set; } = false;
    public static string TeamsWebhookUrl { get; set; } = "";
    public static string TeamsProxyAddress { get; set; } = "";

    /* Slack webhook settings */
    public static bool SlackWebhookEnabled { get; set; } = false;
    public static string SlackWebhookUrl { get; set; } = "";
    public static string SlackProxyAddress { get; set; } = "";

    /* Generic webhook settings (#1506) — POSTs an operator-authored JSON body to any endpoint, so an
       alert can drive automation we ship no adapter for (PagerDuty, Opsgenie, n8n, or a GitHub
       repository_dispatch that re-runs a workflow). The URL and the headers JSON both carry bearer
       tokens, so — like the Teams/Slack URLs — they live in Credential Manager, never in settings.json;
       only the enable flag, the proxy, and the body template are plain prefs. */
    public static bool GenericWebhookEnabled { get; set; } = false;
    public static string GenericWebhookUrl { get; set; } = "";
    public static string GenericWebhookHeadersJson { get; set; } = "";
    public static string GenericWebhookBodyTemplate { get; set; } = "";
    public static string GenericWebhookProxyAddress { get; set; } = "";

    /* #6012: the settings row's generic signing key. Only these two facts are plain prefs (settings.json): whether a key is saved
       and when the previous key stops signing. The keys themselves are in Credential Manager (LiteWebhookSigningKeys). */
    public static bool GenericSigningSet { get; set; } = false;
    public static DateTime? GenericSigningUntilUtc { get; set; }

    /* PagerDuty webhook settings — Events API v2. The routing key is a bearer secret like the Teams/Slack
       URLs, so it lives in Credential Manager, never in settings.json; only the enable flag and the EU-region
       toggle are plain prefs. */
    public static bool PagerDutyWebhookEnabled { get; set; } = false;
    public static string PagerDutyRoutingKey { get; set; } = "";
    public static bool PagerDutyUseEuRegion { get; set; } = false;
    public static string PagerDutyProxyAddress { get; set; } = "";

    /* Opt-in, PagerDuty-only (the interface member's DIM default false): the closing edge of an edge-type
       alert pair is delivered as a resolve that CLOSES the PagerDuty incident its firing edge's trigger
       opened. Off (the shipped default), the closing edge is an info-level trigger and the incident stays
       open — the tool does not auto-resolve incidents with third parties unless the operator asks. */
    public static bool PagerDutyAutoResolve { get; set; } = false;

    private const string TeamsWebhookCredentialKey = "TeamsWebhook";
    private const string SlackWebhookCredentialKey = "SlackWebhook";
    private const string GenericWebhookCredentialKey = "GenericWebhook";
    private const string GenericWebhookHeadersCredentialKey = "GenericWebhookHeaders";
    private const string PagerDutyWebhookCredentialKey = "PagerDutyWebhook";

    /// <summary>
    /// Gets a webhook URL from Windows Credential Manager.
    /// </summary>
    public static string GetWebhookUrl(string credentialKey)
    {
        try
        {
            var credService = NewCredentialService();
            var cred = credService.GetCredential(credentialKey);
            return cred?.Password ?? "";
        }
        catch (Exception ex)
        {
            AppLogger.Error("App", $"Failed to retrieve webhook URL for {credentialKey}: {ex.Message}", ex);
            return "";
        }
    }

    /// <summary>
    /// A credential service wired to the app log, so a refused or failed Credential Manager write leaves a
    /// log line (#5772). It used to be created bare, which made every failure invisible.
    /// </summary>
    private static Services.CredentialService NewCredentialService() =>
        new(new AppLoggerAdapter<Services.CredentialService>());

    /// <summary>
    /// The name the Settings window shows for a webhook credential key, used in the "was not saved" message.
    /// </summary>
    public static string WebhookDisplayName(string credentialKey) => credentialKey switch
    {
        TeamsWebhookCredentialKey => "Teams webhook URL",
        SlackWebhookCredentialKey => "Slack webhook URL",
        GenericWebhookCredentialKey => "generic webhook URL",
        GenericWebhookHeadersCredentialKey => "generic webhook headers",
        PagerDutyWebhookCredentialKey => "PagerDuty routing key",
        _ => "webhook setting"
    };

    /// <summary>
    /// Saves a webhook URL (or header JSON, or routing key) to Windows Credential Manager, up to the
    /// <see cref="CredentialStore.MaxSecretLength"/> characters Windows allows. A blank value deletes the
    /// entry; an entry that is already gone counts as deleted. Returns null when the value was saved or
    /// deleted, otherwise a sentence saying which webhook was not saved or not removed and why, fit to show
    /// the user (#5772). The log line and the sentence carry the key name and the length, never the value.
    /// </summary>
    public static string? SaveWebhookUrl(string credentialKey, string url)
    {
        var name = WebhookDisplayName(credentialKey);
        try
        {
            var credService = NewCredentialService();
            if (string.IsNullOrWhiteSpace(url))
            {
                /* The blank box is the one way to stop a channel for good: the store is read first at every
                   start, so an entry that could not be removed would come back. Say so instead of
                   reporting a save. */
                var removed = credService.TryDeleteCredential(credentialKey);
                if (removed.Succeeded)
                {
                    return null;
                }

                AppLogger.Error("App", $"Failed to remove {credentialKey}: {removed.Failure}");
                return $"The {name} was not removed because {removed.Failure}.";
            }

            var result = credService.TrySaveCredential(credentialKey, "webhook", url);
            if (result.Succeeded)
            {
                return null;
            }

            AppLogger.Error("App", $"Failed to save {credentialKey} ({url.Length} characters): {result.Failure}");
            return $"The {name} was not saved because {result.Failure}.";
        }
        catch (Exception ex)
        {
            AppLogger.Error("App", $"Failed to save webhook URL for {credentialKey} ({url?.Length ?? 0} characters): {ex.Message}", ex);
            return $"The {name} was not saved because {ex.Message.TrimEnd('.', ' ')}.";
        }
    }

    /* SMTP email alert settings */
    public static bool SmtpEnabled { get; set; } = false;
    public static string SmtpServer { get; set; } = "";
    public static int SmtpPort { get; set; } = 587;
    public static bool SmtpUseSsl { get; set; } = true;
    public static string SmtpUsername { get; set; } = "";
    public static string SmtpFromAddress { get; set; } = "";
    public static string SmtpRecipients { get; set; } = "";

    private const string SmtpCredentialKey = "SMTP";

    /// <summary>
    /// Gets the SMTP password from Windows Credential Manager.
    /// </summary>
    public static string? GetSmtpPassword()
    {
        try
        {
            var credService = NewCredentialService();
            var cred = credService.GetCredential(SmtpCredentialKey);
            return cred?.Password;
        }
        catch (Exception ex)
        {
            AppLogger.Error("App", $"Failed to retrieve SMTP password: {ex.Message}", ex);
            return null;
        }
    }

    /// <summary>
    /// Saves the SMTP password to Windows Credential Manager; a blank password removes the entry. Returns
    /// null when it was saved or removed, otherwise a sentence saying why it was not, fit to show the user
    /// (#5772). The log line and the sentence never carry the password.
    /// </summary>
    public static string? SaveSmtpPassword(string password)
    {
        const string name = "SMTP password";
        try
        {
            var credService = NewCredentialService();
            if (string.IsNullOrEmpty(password))
            {
                var removed = credService.TryDeleteCredential(SmtpCredentialKey);
                if (removed.Succeeded)
                {
                    return null;
                }

                AppLogger.Error("App", $"Failed to remove the SMTP password: {removed.Failure}");
                return $"The {name} was not removed because {removed.Failure}.";
            }

            var result = credService.TrySaveCredential(
                SmtpCredentialKey, string.IsNullOrEmpty(SmtpUsername) ? "smtp" : SmtpUsername, password);
            if (result.Succeeded)
            {
                return null;
            }

            AppLogger.Error("App", $"Failed to save the SMTP password ({password.Length} characters): {result.Failure}");
            return $"The {name} was not saved because {result.Failure}.";
        }
        catch (Exception ex)
        {
            AppLogger.Error("App", $"Failed to save SMTP password: {ex.Message}", ex);
            return $"The {name} was not saved because {ex.Message.TrimEnd('.', ' ')}.";
        }
    }

    private static bool s_keyboardFocusCueInstalled;

    /// <summary>
    /// #8222: makes the themed keyboard focus cue (the theme's KeyboardFocusVisualStyle, a 1 px accent outline) the default
    /// FocusVisualStyle of every control, so charts, combo boxes, buttons and check boxes stop drawing the stock dotted box.
    /// WPF shows a focus visual only when focus arrived by keyboard, so a mouse click shows nothing and Tab still shows the cue.
    /// One call per process: a type's metadata can be overridden once. The brush inside the style is a DynamicResource, so
    /// the one instance follows a theme switch.
    /// </summary>
    public static void InstallKeyboardFocusCue()
    {
        if (s_keyboardFocusCueInstalled || Current?.TryFindResource("KeyboardFocusVisualStyle") is not Style cue)
        {
            return;
        }

        FrameworkElement.FocusVisualStyleProperty.OverrideMetadata(typeof(System.Windows.Controls.Control), new FrameworkPropertyMetadata(cue));
        s_keyboardFocusCueInstalled = true;
    }

    protected override void OnStartup(StartupEventArgs e)
    {
        /* #9853: the timeline's first phase is process start to here. The line is written when the store is open (MainWindow). */
        Helpers.StartupTimeline.Begin("process start to OnStartup");
        SetCurrentProcessExplicitAppUserModelID("DarlingData.PerformanceMonitor.Lite");

        _startupPlan = LiteStartupPlan.FromArgs(e.Args);
        StartupPlan = _startupPlan;
        HeadlessUi.IsHeadless = _startupPlan.Headless;
        HeadlessUi.Info = message => AppLogger.Info("Headless", message);

        /* #9142: --stop asks the running instance to shut down through the exit channel the upgrade handoff uses, so it runs
           its real shutdown (DuckDB close, MCP unbind) where a scheduled task's End would end the process with none of it. It
           starts nothing: no mutex, no window, no data folder. The exit code says what happened (0 stopped, 1 nothing was
           listening, 2 still running after the wait). */
        if (_startupPlan.Stop)
        {
            var stopCode = StopCommand.Run(
                () => SingleInstanceSignal.TrySignal(ExitForUpgradeEventName),
                () => StopCommand.OtherInstanceRunning("PerformanceMonitorLite"),
                TimeSpan.FromSeconds(60),
                System.Threading.Thread.Sleep,
                msg =>
                {
                    System.Diagnostics.Debug.WriteLine(msg);
                    AppLogger.Info("Stop", msg);
                });
            /* #9142: a Release build has no debugger to read Debug.WriteLine, so the outcome goes to the Lite log too, when the log
               folder exists. --stop starts nothing, so it never creates the data folder. */
            StopCommand.FlushLog(Path.Combine(
                Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), Services.DataRootMigration.DataRootName, "logs"));
            Shutdown(stopCode);
            return;
        }

        /* Single-instance with upgrade handoff. Runs synchronously, at the top of OnStartup before
           base.OnStartup and any window/data init, so we only open the shared DuckDB / bind the MCP
           port after any older instance has released them. A newer build closes an older tray-resident
           one and takes over; a same/newer one just surfaces the existing instance (today's behavior);
           an older-but-elevated one raises an actionable error. */
        _instanceCoordinator = new SingleInstanceCoordinator(new SingleInstanceOptions
        {
            MutexName = MutexName,
            ProcessName = "PerformanceMonitorLite",
            ExitEventName = ExitForUpgradeEventName,
            SurfaceRunningInstance = () => SingleInstanceSignal.TrySignal(ShowWindowEventName),
            GracefulSelfExit = () => Dispatcher.BeginInvoke(new Action(RequestShutdown)),
            /* #9142: a headless start has no one to answer a dialog, so it takes over from an older instance without asking and
               never raises a prompt. */
            Prompts = _startupPlan.Headless ? new HeadlessHandoffPrompts() : new MessageBoxHandoffPrompts("Performance Monitor Lite"),
            AutoConfirm = _startupPlan.ConfirmsHandoffWithoutAsking
                || Array.Exists(e.Args, a => string.Equals(a, HandoffArgs.AutoConfirm, StringComparison.OrdinalIgnoreCase)),
            Log = msg => { try { AppLogger.Info("SingleInstance", msg); } catch { /* logger not yet initialized */ } },
        });

        if (!_instanceCoordinator.TryBecomeOwner())
        {
            /* #9197: the mutex could not be created or opened and no other instance is running. That is a failed start, not a
               hand-off to a running Lite: it leaves a reason in the log (AppLogger.Initialize has not run, so the log folder is
               created here) and ends with the init-failed code, where a quiet exit 0 would read as success to a scheduled task.
               A start with a window also shows the reason once. */
            if (_instanceCoordinator.FailureReason is { } startFailure)
            {
                var failureRoot = Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData);
                StartFailureLog.Write(startFailure, Services.DataRootMigration.LogDirectoryForStart(
                    Path.Combine(failureRoot, Services.DataRootMigration.LegacyRootName),
                    Path.Combine(failureRoot, Services.DataRootMigration.DataRootName)));
                Shutdown(_startupPlan.ExitCodeAfterOwnershipFailure(
                    startFailure, reason => MessageBoxHandoffPrompts.ShowStartFailed("Performance Monitor Lite", reason)));
                return;
            }

            Shutdown();
            return;
        }

        /* Own the "surface me" channel before anything slow runs, so a fast second launch finds it.
           The callback null-checks _mainWindow, so a signal that lands before the window exists is a
           harmless no-op (the window is about to show regardless). */
        _instanceSignal = new SingleInstanceSignal(ShowWindowEventName, OnSurfaceWindowRequested);

        /* F17: tabs and column headers made of panels get an accessible name equal to their visible text. */
        PerformanceMonitor.Ui.AccessibleNames.Register();

        /* #6678: chart text is drawn at the window's DPI scale, not at 100% of device pixels. */
        PerformanceMonitor.Ui.ChartDisplayScale.Register();

        base.OnStartup(e);

        /* #5320 N1: the statement filter's judge takes 250-900 ms to build, and the first connection or AG alert
           would build it on the UI thread. Build it now, off the UI thread (the in-process MCP server shares it). */
        _ = Task.Run(SensitiveStatements.WarmUp);

        // Right-click selects the DataGrid row under the cursor app-wide, so context-menu actions
        // (e.g. View Plan) act on the clicked row even after an auto-refresh cleared the selection.
        PerformanceMonitor.Ui.DataGridRowSelectionBehavior.Enable();

        // #1050: WPF's GPU render thread can zombie its surface across sleep/wake or RDP, leaving a
        // live-but-blank window. Software rendering removes the GPU dependency entirely. Charts are
        // unaffected — ScottPlot renders via SkiaSharp (CPU) into a bitmap, not WPF's GPU path.
        System.Windows.Media.RenderOptions.ProcessRenderMode =
            System.Windows.Interop.RenderMode.SoftwareOnly;

        /* Initialize paths. Data lives in %LOCALAPPDATA%\PerformanceMonitorLite-Data, NOT in
           %LOCALAPPDATA%\PerformanceMonitorLite — that second path is Velopack's install root, and
           re-running Setup.exe over an existing install renames it aside and deletes it, taking the
           store, the archive and settings.json with it (#1832). Local rather than roaming: the DuckDB
           store must not be dragged across a roaming profile. Migration runs first, before anything
           reads settings or opens the store; AppLogger buffers until Initialize, so its log lines
           land in the file a few statements later. */
        var localAppData = Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData);
        var appDataRoot = Path.Combine(localAppData, Services.DataRootMigration.DataRootName);

        var migration = Services.DataRootMigration.Migrate(
            Path.Combine(localAppData, Services.DataRootMigration.LegacyRootName),
            appDataRoot,
            message => AppLogger.Info("DataRoot", message));

        if (migration.Failed.Count > 0)
        {
            AppLogger.Error("DataRoot",
                $"{migration.Failed.Count} item(s) could not be moved out of the install directory and are " +
                $"NOT in use: {string.Join(", ", migration.Failed)}. Close any other Lite instance and restart " +
                "to retry.");
        }

        DataDirectory = appDataRoot;
        ConfigDirectory = Path.Combine(appDataRoot, "config");
        DatabasePath = Path.Combine(appDataRoot, "monitor.duckdb");
        ArchiveDirectory = Path.Combine(appDataRoot, "archive");

        /* Read before anything below creates either file: whether this Windows user ran an earlier Lite with this folder. A
           user who did is upgrading, and the servers they collected from are bound to their current settings; a new user
           confirms each one. This only reads: the first-run step in the main window writes the marker once the record is
           written, so a start that stops first (the store would not open) is worked out again on the next start. */
        HadLiteDataAtStart = Services.ServerHostBindings.IsFirstStartInUsedFolder(DatabasePath, ConfigDirectory);

        // Ensure directories exist
        Directory.CreateDirectory(ConfigDirectory);
        Directory.CreateDirectory(Path.Combine(appDataRoot, "archive"));

        // Seed the per-user config dir from the copies bundled next to the exe on first run, so a
        // fresh install/extract has the editable defaults present. Critical for ignored_wait_types.json:
        // without it the wait filter is empty and benign waits flood the wait stats tab (#1240).
        Services.ConfigSeeder.SeedMissing(
            Path.Combine(AppContext.BaseDirectory, "config"),
            ConfigDirectory,
            new[] { "ignored_wait_types.json", "collection_schedule.json" });

        // An install upgraded from an earlier release keeps its per-user ignored_wait_types.json, which the
        // seeder above never touches. Merge the bundled defaults that file has not seen yet (a no-op once merged), before
        // anything calls IgnoredWaitTypes.Load.
        Services.IgnoredWaitTypes.MergeNewDefaults(
            Path.Combine(AppContext.BaseDirectory, "config", "ignored_wait_types.json"),
            Path.Combine(ConfigDirectory, "ignored_wait_types.json"));

        // Load settings. The log level goes first so it governs every line the loaders below buffer.
        LoadLogMinimumLevel();
        LoadDuckDbMemoryLimit();
        LoadHotStoreResetLimit();
        LoadDefaultTimeRange();
        LoadAlertSettings();
        /* An SMTP setup saved before the settings window warned about it is named in the log when it loads. */
        if (LoadedSmtpCleartextWarning(GetSmtpPassword) is { } smtpWarning)
            AppLogger.Warn("SMTP", smtpWarning);

        /* #3577: the operator's per-theme color overrides live beside settings.json, in the same per-user
           config directory, and are read by ThemeManager on every Apply — so the path and the log hooks
           go in BEFORE the first Apply, or the first paint is the stock palette and the second is theirs.
           AppLogger buffers until Initialize (a few statements below), so a warning about a broken file
           still lands in the log. The watcher that re-applies an outside edit starts after the logger. */
        ThemeManager.OverridesFilePath = Path.Combine(ConfigDirectory, ThemeColorOverrides.FileName);
        ThemeManager.LogWarning = message => AppLogger.Warn("Theme", message);
        ThemeManager.LogInfo = message => AppLogger.Info("Theme", message);

        // Apply saved color theme before the main window is shown
        ThemeManager.Apply(ColorTheme);
        InstallKeyboardFocusCue();

        // Initialize logging
        var logDirectory = Path.Combine(appDataRoot, "logs");
        AppLogger.Initialize(logDirectory);
        Helpers.StartupTimeline.MarkPhase("single-instance check, settings and theme, logger initialize");

        /* #5565: the grids' column filters survive a restart, in a file beside settings.json. */
        ColumnFilterStore.Install(Path.Combine(ConfigDirectory, "column-filters.json"), message => AppLogger.Warn("ColumnFilterStore", message));

        // #3577: re-apply the current theme when theme-overrides.json is edited outside the app.
        ThemeManager.WatchOverridesFile();

        // Resolve shared (machine-wide) config directory AFTER logger init so migration/ACL events are logged
        SharedConfigDirectory = ResolveSharedConfigDirectory(ConfigDirectory);
        Helpers.MethodProfiler.Initialize(logDirectory);
        Helpers.QueryLogger.Initialize(logDirectory);
        /* #9745: the informational version names a nightly ("3.14.0-nightly.20261126.750"), which the assembly version (3.14.0.0) cannot tell from the release. */
        AppLogger.Info("App", $"Starting PerformanceMonitorLite v{PerformanceMonitorLite.Database.BuildHistory.CurrentBuild().FullVersion}");
        AppLogger.Info("App", $"Data directory: {DataDirectory}");

        // Register global exception handlers
        AppDomain.CurrentDomain.UnhandledException += OnUnhandledException;
        DispatcherUnhandledException += OnDispatcherUnhandledException;
        TaskScheduler.UnobservedTaskException += OnUnobservedTaskException;

        /* Entra MFA needs a parent window handle for the WAM broker, or interactive auth fails with
           0xwindow_handle_required instead of prompting (#2184). Registered once, before any window
           exists, because SqlAuthenticationProvider installs process-wide: the Add/Edit dialog's Test
           Connection and every collector connection are covered without per-site wiring. The handle
           itself is resolved lazily per prompt, so registering this early is safe. */
        Services.EntraInteractiveAuth.Register(ActiveWindowHandle);
        Helpers.StartupTimeline.MarkPhase("Entra interactive register");

        /* Device code has a human step in the middle of the connection open: the driver calls back
           with a code and a URL and then polls for the token. With no callback installed the driver
           writes the code to a console this process does not have, so the sign-in waits three
           minutes for something nobody was shown. Registered here for the same reason as the line
           above - SqlAuthenticationProvider installs against the METHOD, so this covers Test
           Connection and the Manage Servers connectivity check without per-site wiring. */
        Services.EntraDeviceCodeAuth.Register(ShowDeviceCodePrompt);
        Helpers.StartupTimeline.MarkPhase("Entra device code register");

        // Create and show main window (StartupUri removed for Velopack custom Main)
        _mainWindow = new MainWindow();
        if (_startupPlan.ShowsMainWindow)
        {
            /* #9995: Loaded runs inside Show() and the store open can finish there, which writes the start-up line before Show()
               returns. The show is named by the Loaded handler's first mark, so the only mark here is the one before the call. */
            Helpers.StartupTimeline.MarkPhase(Helpers.StartupTimeline.BeforeWindowShowPhase);
            _mainWindow.Show();
        }
        else
        {
            /* #9142: headless. MainWindow also hosts the collection, alert and MCP wiring, so it is built as that host and
               never shown: no window handle exists, no tray icon is created, and its Loaded event (which would start the
               wiring) never fires, so the wiring is started directly. */
            AppLogger.Info("App", "Headless start: no window is shown and no tray icon is created.");
            _ = _mainWindow.StartHeadlessAsync();
        }

        /* #2425. The log line for this was written back in LoadDefaultTimeRange/LoadAlertSettings and has
           been sitting in AppLogger's buffer since; this is the visible half, and it is here rather than
           beside the loaders so that it has a window behind it and so that startup order is untouched. */
        ReportUnreadableSettingsToUser();
    }

    /// <summary>
    /// Puts one device-code challenge in front of the user.
    ///
    /// <para>Marshaled with <c>BeginInvoke</c> rather than <c>Invoke</c>, and that is the difference
    /// between this and <see cref="ActiveWindowHandle"/> beside it. The driver <b>awaits</b> its
    /// device-code callback before it starts polling for the token, so anything this blocks on is
    /// time taken off the user's own deadline; a fire-and-forget post returns to the driver at once
    /// and the window appears on the next dispatcher turn. The UI thread is free to take it: every
    /// connection open on these paths is awaited, never blocked on.</para>
    ///
    /// <para>Owned by whichever window is in front, for <see cref="ActiveWindowHandle"/>'s reason —
    /// usually the Add/Edit Server dialog, which is modal, and a window it owns stays enabled while
    /// it is. An unowned window would be disabled by that modality and the user could not dismiss
    /// it.</para>
    /// </summary>
    private static void ShowDeviceCodePrompt(Services.EntraDeviceCodeAttempt attempt)
    {
        var app = Current;
        var dispatcher = app?.Dispatcher;

        /* #9142: nobody is there to read the code, so the sign-in cannot finish. Cancelling now beats waiting three minutes. */
        if (HeadlessUi.Skips("the Entra device-code sign-in prompt (sign-in is cancelled)"))
        {
            attempt.Cancel();
            return;
        }

        if (app is null || dispatcher is null)
        {
            /* No dispatcher means no window is possible, and a device-code sign-in with nothing
               displaying the code cannot succeed - so end it now rather than after three minutes of
               polling for a code the user never saw. */
            AppLogger.Warn("App", "No dispatcher to show the device-code prompt on; sign-in cancelled.");
            attempt.Cancel();
            return;
        }

        dispatcher.BeginInvoke(new Action(() =>
        {
            try
            {
                Window? active = null;
                foreach (Window window in app.Windows)
                {
                    if (window.IsActive)
                    {
                        active = window;
                        break;
                    }
                }

                var prompt = new Windows.EntraDeviceCodeWindow(attempt)
                {
                    Owner = active ?? app.MainWindow,
                };
                prompt.Show();
            }
            catch (Exception ex)
            {
                /* This runs on the dispatcher, after the driver's callback has already returned, so
                   there is nobody left to propagate to: an unhandled throw here would reach
                   DispatcherUnhandledException. Cancelling turns a window that failed to open into a
                   failed connection the user is told about, instead of a three-minute wait. */
                AppLogger.Error("App", "Could not show the device-code prompt; sign-in cancelled.", ex);
                attempt.Cancel();
            }
        }));
    }

    /// <summary>
    /// The window that should own an Entra MFA prompt, resolved at the moment MSAL asks (#2184).
    ///
    /// <para>Prefers whichever window is currently active over the main window, because a connection is
    /// usually triggered from the Add/Edit Server dialog — parenting the account picker to the main
    /// window behind it would let the picker appear behind the dialog the user is looking at. Falls back
    /// to the main window, then to <see cref="IntPtr.Zero"/>, which MSAL treats the same as no handle:
    /// the prompt fails rather than the app crashing, which is the right way round for an auth path.</para>
    ///
    /// <para>Resolved per call rather than captured once: a window's HWND does not exist until the
    /// window has been sourced, and the right parent is whichever window is in front now, not the one
    /// that existed at startup.</para>
    ///
    /// <para>Marshaled to the UI thread: MSAL invokes this from whatever thread SqlClient's token
    /// acquisition runs on — collector worker threads included — and WPF enforces dispatcher affinity
    /// on <see cref="Window"/> properties, so an off-thread read would throw rather than merely race.
    /// The blocking Invoke is safe here because no UI-thread path blocks on a SQL connection open
    /// (opens are async throughout; the UI stays pumping). If the dispatcher cannot deliver anyway
    /// (shutdown timing), Zero degrades to MSAL's normal no-handle failure instead of throwing from
    /// inside the auth callback.</para>
    /// </summary>
    private static IntPtr ActiveWindowHandle()
    {
        try
        {
            var dispatcher = Current?.Dispatcher;
            if (dispatcher is null)
                return IntPtr.Zero;

            return dispatcher.CheckAccess()
                ? ActiveWindowHandleOnUIThread()
                : dispatcher.Invoke(ActiveWindowHandleOnUIThread);
        }
        catch (Exception ex)
        {
            /* Zero reproduces the original #2184 symptom (0xwindow_handle_required), so a throw here
               must leave a trace - a silent fallback would be this bug's own shape one layer down. The
               log call is guarded because this can fire during shutdown, after the dispatcher and
               logger are gone, and logging must never be the thing that breaks auth. */
            try { AppLogger.Warn("App", $"Entra parent-window handle resolution failed; WAM will see no handle: {ex.Message}"); } catch { /* nothing left to log to */ }
            return IntPtr.Zero;
        }
    }

    private static IntPtr ActiveWindowHandleOnUIThread()
    {
        var app = Current;
        if (app is null)
            return IntPtr.Zero;

        Window? active = null;
        foreach (Window window in app.Windows)
        {
            if (window.IsActive)
            {
                active = window;
                break;
            }
        }

        var owner = active ?? app.MainWindow;
        return owner is null ? IntPtr.Zero : new WindowInteropHelper(owner).Handle;
    }

    /// <summary>
    /// Invoked on <see cref="SingleInstanceSignal"/>'s background thread when a second launch asks us
    /// to surface the window. Marshals to the UI thread and restores via WPF's Show() path (#1050).
    /// </summary>
    private void OnSurfaceWindowRequested()
    {
        /* #9142: a headless instance has no window to surface. A second normal start finds this one running and asks for it;
           showing a window here would put the headless instance's UI on a desktop nobody is signed in to. */
        if (HeadlessUi.Skips("the request from a second start to show the window"))
            return;

        Dispatcher.BeginInvoke(new Action(() => _mainWindow?.RestoreFromTray()));
    }

    /// <summary>
    /// The shutdown the exit channel asks for (an upgrade handoff or <c>--stop</c>). With a window this is
    /// <see cref="Application.Shutdown()"/>, which closes the window and runs its closing cleanup, as before. A headless
    /// instance has no window to close, so it runs that same cleanup itself and then shuts the application down (#9142).
    /// </summary>
    private async void RequestShutdown()
    {
        if (_startupPlan.Headless)
            AppLogger.Info("App", "Headless instance asked to shut down.");

        /* #9184: a headless start that is waiting to retry its store open ends here, without another attempt. */
        _stopRequested.Cancel();

        await ShutDownAsync(exitCode: 0);
    }

    /// <summary>
    /// #9142: ends a headless start whose initialization failed, with a nonzero exit code, so Task Scheduler sees a failure
    /// and its restart-on-failure setting works. Returns true when it did (a start with a window returns false and keeps its
    /// error dialog). The exception is already in the log.
    /// </summary>
    internal bool EndStartAfterInitFailure() =>
        _startupPlan.EndsStartAfterInitFailure(code =>
        {
            AppLogger.Error("App", $"The headless start failed to initialize, so Lite is exiting with code {code}.");
            _ = ShutDownAsync(code);
        });

    /// <summary>
    /// With a window, <see cref="Application.Shutdown(int)"/> closes the window and runs its closing cleanup. A headless
    /// instance has no window to close, so it runs that same cleanup itself first. Cleanup that throws is logged and the
    /// shutdown goes on: <see cref="Application.Shutdown(int)"/> closes the never-shown window with its Closing cancel ignored
    /// (WPF's <c>Window.InternalClose(shutdown: true, ignoreCancel: true)</c>), so a cleanup that never finished cannot hold
    /// the process open (#9142).
    /// </summary>
    private async Task ShutDownAsync(int exitCode)
    {
        if (_startupPlan.Headless && _mainWindow is { } host)
        {
            try
            {
                await host.RunShutdownCleanupAsync();
            }
            catch (Exception ex)
            {
                AppLogger.Error("App", "Headless shutdown cleanup failed", ex);
            }
        }

        Shutdown(exitCode);
    }

    /// <summary>#9184: ends a headless start's retry wait when the instance is asked to shut down.</summary>
    internal CancellationToken StopRequested => _stopRequested.Token;

    /// <summary>
    /// Opens the upgrade-handoff "exit" channel once startup is past its risky init (DuckDB ready).
    /// Called by <see cref="MainWindow"/> after initialization so a newer build won't signal/kill us
    /// mid-init (#single-instance-upgrade-handoff). Safe to call more than once.
    /// <para>#9184: a headless start also calls it before each wait to retry the store open, so <c>--stop</c> reaches it.</para>
    /// </summary>
    public void EnableUpgradeHandoff() => _instanceCoordinator?.EnableUpgradeHandoff();

    /// <summary>
    /// Closes the channel <see cref="EnableUpgradeHandoff"/> opened. A headless start that retries its store open keeps it
    /// open only while it waits, so a newer build never kills a start that is in the middle of opening the store (#9184).
    /// </summary>
    public void DisableUpgradeHandoff() => _instanceCoordinator?.DisableUpgradeHandoff();

    protected override void OnExit(ExitEventArgs e)
    {
        AppLogger.Info("App", "Shutting down");

        _instanceSignal?.Dispose();

        AppLogger.Shutdown();

        /* Releases the mutex + disposes the exit-for-upgrade listener. */
        _instanceCoordinator?.Dispose();

        base.OnExit(e);
    }

    /// <summary>
    /// Resolves the machine-wide config directory under %ProgramData% (currently used
    /// only for servers.json) so multiple Windows users on the same machine see the
    /// same server list. On first directory creation, grants Authenticated Users
    /// Modify so any user can edit the file. One-time migrates an existing
    /// per-user servers.json from <paramref name="perUserConfigDirectory"/> if no
    /// shared servers.json exists yet; the old file is left in place as a backup.
    /// Credentials remain per-user in Windows Credential Manager.
    /// </summary>
    internal static string ResolveSharedConfigDirectory(string perUserConfigDirectory)
    {
        string sharedDir = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.CommonApplicationData),
            "PerformanceMonitorLite",
            "config");

        bool directoryCreated = !Directory.Exists(sharedDir);
        Directory.CreateDirectory(sharedDir);

        if (directoryCreated)
        {
            TryGrantAuthenticatedUsersModify(sharedDir);
        }

        string sharedServers = Path.Combine(sharedDir, "servers.json");
        if (!File.Exists(sharedServers))
        {
            string legacyServers = Path.Combine(perUserConfigDirectory, "servers.json");
            if (File.Exists(legacyServers))
            {
                try
                {
                    File.Copy(legacyServers, sharedServers);
                    AppLogger.Info("App",
                        $"Migrated servers.json from '{legacyServers}' to '{sharedServers}'. " +
                        "The old file was left in place as a backup. " +
                        "Passwords in Windows Credential Manager remain per-user. Other users on this machine will need to re-enter SQL passwords for each server.");
                }
                catch (Exception ex)
                {
                    AppLogger.Warn("App",
                        $"Failed to migrate servers.json from '{legacyServers}': {ex.Message}");
                }
            }
        }

        return sharedDir;
    }

    private static void TryGrantAuthenticatedUsersModify(string directoryPath)
    {
        try
        {
            var dirInfo = new DirectoryInfo(directoryPath);
            var security = dirInfo.GetAccessControl();
            var authenticatedUsers = new SecurityIdentifier(WellKnownSidType.AuthenticatedUserSid, null);

            security.AddAccessRule(new FileSystemAccessRule(
                authenticatedUsers,
                FileSystemRights.Modify | FileSystemRights.Synchronize,
                InheritanceFlags.ContainerInherit | InheritanceFlags.ObjectInherit,
                PropagationFlags.None,
                AccessControlType.Allow));

            dirInfo.SetAccessControl(security);
            AppLogger.Info("App",
                $"Granted Authenticated Users Modify on '{directoryPath}' so other Windows users on this machine can edit the shared server list.");
        }
        catch (Exception ex)
        {
            AppLogger.Warn("App",
                $"Could not set shared ACL on '{directoryPath}': {ex.Message}. Other Windows users may be unable to edit the server list until permissions are fixed manually.");
        }
    }

    /// <summary>
    /// Why settings.json could not be parsed, set by whichever loader hit it first and consumed once by
    /// <see cref="ReportUnreadableSettingsToUser"/> (#2425).
    ///
    /// <para>Both loaders run about thirteen statements BEFORE <c>AppLogger.Initialize</c>, which reads
    /// like there is nowhere to report this to. There is: <c>AppLogger.Log</c> enqueues unconditionally and
    /// only <c>Flush</c> is gated on initialization, so a line written from here lands in the log file a
    /// few statements later — which is exactly how <c>DataRootMigration</c>'s failure lines above already
    /// reach disk. That is the deferred diagnostic, and it costs no reordering of startup. What cannot be
    /// deferred to a buffer is the VISIBLE signal, which is what this field carries: someone looking at an
    /// app that has forgotten its configuration should not have to find a log to learn why.</para>
    /// </summary>
    private static string? s_unreadableSettingsProblem;

    /// <summary>
    /// Records that settings.json is present but unparseable: to the log immediately (buffered until
    /// <c>AppLogger.Initialize</c>) and to <see cref="s_unreadableSettingsProblem"/> for the single dialog
    /// shown once the main window is up. First caller wins, because all three loaders read the same file
    /// and would otherwise say the same thing three times.
    ///
    /// <para>There is deliberately no counterpart for an ABSENT file. A first run has no settings.json,
    /// defaults are the correct answer, and a warning there would be pure noise — which is precisely why
    /// the old bare catch looked reasonable, since it could not tell the two apart.</para>
    /// </summary>
    private static void ReportUnreadableSettings(string? problem)
    {
        if (s_unreadableSettingsProblem != null)
        {
            return;
        }

        s_unreadableSettingsProblem = problem ?? "the reason could not be determined";

        AppLogger.Error("Settings",
            $"settings.json could not be parsed ({s_unreadableSettingsProblem}). Every setting it holds is " +
            "at its default for this session -- including mcp_enabled, so the MCP server is OFF and nothing is " +
            "listening on its port (#2431). The file has NOT been changed: fix it and restart to get the " +
            "settings back, or save from the Settings window, which copies the unreadable file aside first.");
    }

    /// <summary>
    /// Every settings.json key whose VALUE was the wrong shape, accumulated across all three loaders and
    /// consumed
    /// once by <see cref="ReportUnreadableSettingsToUser"/> (#2444).
    ///
    /// <para>Separate from <see cref="s_unreadableSettingsProblem"/> because they are different failures with
    /// different costs, and the difference is the whole of #2444. An unparseable DOCUMENT costs every setting
    /// and there is nothing to enumerate. A badly-shaped VALUE now costs exactly its own key, so the useful
    /// thing to say is WHICH keys — the message that used to be shown sent someone to proofread an
    /// eighty-seven-key file with no idea which line was wrong.</para>
    ///
    /// <para>They cannot both be set on one run: a document that will not parse never reaches a value read.
    /// Kept as two fields anyway rather than one string, because collapsing them would make the loaders
    /// responsible for deciding which message wins, and that decision belongs where the message is shown.</para>
    /// </summary>
    private static readonly List<string> s_badSettingValues = new();

    /// <summary>
    /// Records the keys a loader could not read (#2444): to the log immediately, and to
    /// <see cref="s_badSettingValues"/> for the one startup dialog.
    ///
    /// <para>Reports the whole SET rather than the first. A user who hand-edited one line probably has one
    /// mistake, but a user who pasted a block out of settings.sample.json has several — and failing on the
    /// first means they fix it, restart, and discover the next one, several times over. The old code could
    /// not have done this even in principle: it threw on the first bad value and never reached the rest.</para>
    /// </summary>
    private static void ReportBadSettingValues(IReadOnlyList<SettingsValueProblem> problems)
    {
        if (problems.Count == 0)
        {
            return;
        }

        foreach (var problem in problems)
        {
            if (!s_badSettingValues.Contains(problem.ToString(), StringComparer.Ordinal))
            {
                s_badSettingValues.Add(problem.ToString());
            }
        }

        /* Says "every other key this loader read", not "every other setting in the file": three loaders
           call this — LoadLogMinimumLevel first, then LoadDefaultTimeRange, then LoadAlertSettings — so a
           claim about the whole file would be written before the later ones had read anything. The dialog
           CAN make the whole-file claim, because it is shown once, after all three have run. */
        AppLogger.Error("Settings",
            $"settings.json parsed, but {problems.Count} value(s) in it could not be read and are at their " +
            "defaults for this session. Only the keys named here fell back -- every other key this loader " +
            "read was applied.\n  " +
            string.Join("\n  ", problems));
    }

    /// <summary>
    /// Shows the one-time modal for an unreadable settings.json. Called after the main window exists so it
    /// cannot be the app's entire first impression, and so a later startup failure still fails the way it
    /// did before.
    ///
    /// <para>Modal rather than a tray balloon on purpose. The app is running on settings the user did not
    /// choose, and the likeliest next move is to reconfigure by hand over a file that still holds the real
    /// answers — a balloon that has already faded does not stop that.</para>
    /// </summary>
    private static void ReportUnreadableSettingsToUser()
    {
        var problem = s_unreadableSettingsProblem;
        if (problem == null)
        {
            /* #2444: the document parsed, so if anything went wrong it was individual VALUES, and this is the
               only place that says so where someone will see it. Deliberately a second message rather than a
               second dialog — the two cannot both happen on one run, and an app that opens two modals before
               its first window is used is an app people click through. */
            ReportBadSettingValuesToUser();
            return;
        }

        if (HeadlessUi.Skips("the settings.json could-not-be-read dialog (the log holds the same text)"))
            return;

        MessageBox.Show(
            "settings.json could not be read, so Performance Monitor Lite started with default settings.\n\n" +
            $"{Path.Combine(ConfigDirectory, "settings.json")}\n{problem}\n\n" +
            "The MCP server is one of those defaults, so it is OFF for this session. If you had it enabled, " +
            "anything that connects to it -- an agent or a client, usually on another machine -- gets a refused " +
            "connection until this is fixed, and nothing over there can tell you why.\n\n" +
            "Your file has not been changed. Fix it and restart to get your settings back. If you save from " +
            "the Settings window instead, the unreadable file is copied aside as " +
            "settings.json.unreadable-<timestamp> first, so it is recoverable either way.",
            "Settings", MessageBoxButton.OK, MessageBoxImage.Warning);
    }

    /// <summary>
    /// The visible half of #2444: the keys that fell back, by name, once the main window is up.
    ///
    /// <para>Visible at all because a log line is not a startup message. The value half used to log and stop
    /// there, so a user whose thresholds had silently reverted had no signal unless they went looking — and
    /// #2425 had already decided, for the document half, that someone looking at an app which has forgotten
    /// its configuration should not have to find a log to learn why. The same argument applies to a setting
    /// that reverted; what is new is that the message can now be specific enough to act on, which is what
    /// makes it worth a dialog rather than noise.</para>
    ///
    /// <para>It says what SURVIVED as well as what did not, because "a value could not be read" over an
    /// eighty-seven-key file reads as "everything is gone" — which is what it used to mean.</para>
    /// </summary>
    private static void ReportBadSettingValuesToUser()
    {
        if (s_badSettingValues.Count == 0)
        {
            return;
        }

        if (HeadlessUi.Skips("the dialog that names the setting values that could not be read"))
            return;

        MessageBox.Show(
            $"{CountText.Plural(s_badSettingValues.Count, "setting")} in settings.json could not be read and {(s_badSettingValues.Count == 1 ? "is at its" : "are at their")} " +
            "defaults for this session. Everything else in the file loaded normally.\n\n" +
            $"{Path.Combine(ConfigDirectory, "settings.json")}\n\n" +
            string.Join("\n", s_badSettingValues) + "\n\n" +
            "Your file has not been changed. Fix these values and restart, or save from the Settings window " +
            "to write the current values back over them.",
            "Settings", MessageBoxButton.OK, MessageBoxImage.Warning);
    }

    /// <summary>
    /// Loads the per-tab UI defaults: the time range, and — since #3479 — the auto-refresh toggle and
    /// interval, which ride here rather than in a fourth loader because they are the same class of
    /// setting (a toolbar default every new <c>ServerTab</c> reads) and the comments around
    /// <see cref="ReportBadSettingValues"/> count exactly three loaders.
    /// </summary>
    private static void LoadDefaultTimeRange()
    {
        var settings = SettingsFileGuard.Read(Path.Combine(ConfigDirectory, "settings.json"));
        if (settings.State == SettingsFileState.Unreadable)
        {
            ReportUnreadableSettings(settings.Problem);
            return;
        }

        if (settings.Text == null)
        {
            return;
        }

        try
        {
            /* Reads through a SettingsReader rather than JsonNode.TryGetPropertyValue, which would be the
               more natural pairing with the guard's parsed Root. Two reasons: it keeps this loader the same
               shape as LoadAlertSettings below, and #2418's SettingsSampleTests extracts the documented key
               list by regexing the TryGetProperty key literals out of this very file. Spelled any other way
               this key silently drops out of that guard, and settings.sample.json is then free to document a
               setting nothing reads. (Which is also why the call is not written out in this comment: the
               extractor cannot tell a comment from code, and would read the example as a real key.) */
            using var doc = System.Text.Json.JsonDocument.Parse(settings.Text);
            var read = new SettingsReader(doc.RootElement);

            if (read.TryGetProperty("default_time_range_hours", out var val))
            {
                DefaultTimeRangeHours = val.WholeNumber(DefaultTimeRangeHours);
            }

            if (read.TryGetProperty("default_time_range", out var rangeId))
            {
                DefaultTimeRangeId = rangeId.Text(DefaultTimeRangeId ?? "");
            }

            /* #3479: written by ServerTab.PersistAutoRefresh when the toolbar controls change, read only
               here. No range check on the seconds — legality is the restore switch's job (a value the
               combo does not offer restores the XAML default), which is the same division of labor
               default_time_range_hours has with the TimeRangeCombo restore switch. */
            if (read.TryGetProperty("auto_refresh_enabled", out var refreshOn))
            {
                AutoRefreshEnabled = refreshOn.Bool(AutoRefreshEnabled);
            }

            if (read.TryGetProperty("auto_refresh_interval_seconds", out var refreshSeconds))
            {
                AutoRefreshIntervalSeconds = refreshSeconds.WholeNumber(AutoRefreshIntervalSeconds);
            }

            /* #4535: "analyzer" is a JSON OBJECT, not a scalar the SettingsReader's Bool/WholeNumber
               helpers handle — read its raw text (when present) through ConfigLoader.Parse, which already
               falls back to AnalyzerConfig.Default on anything malformed. */
            if (read.TryGetProperty("analyzer", out var analyzerValue))
            {
                AnalyzerConfig = PerformanceMonitor.PlanAnalysis.ConfigLoader.Parse(analyzerValue.Element.GetRawText());
            }

            if (read.TryGetProperty("accuracy_ratio_divergence_limit", out var divergenceLimit))
            {
                AccuracyRatioDivergenceLimit = divergenceLimit.Number(AccuracyRatioDivergenceLimit, 2.0, 1000000.0);
            }

            /* #2444: this loader named its keys even when it had only one, which is the behaviour
               LoadAlertSettings could not manage across eighty-seven. It says so through the shared
               reporter instead of its own log line, so the startup dialog can name these keys beside
               the others. */
            ReportBadSettingValues(read.Problems);
        }
        catch (Exception ex)
        {
            /* The document parsed and every value read is shape-checked rather than caught, so nothing
               EXPECTED lands here any more. Kept because an unexpected throw must not take startup down. */
            AppLogger.Warn("Settings",
                $"settings.json tab-default keys could not be read ({ex.Message}); the defaults " +
                $"({DefaultTimeRange.Id} range, auto-refresh {(AutoRefreshEnabled ? "on" : "off")} " +
                $"at {AutoRefreshIntervalSeconds}s) are in use.");
        }
    }

    /// <summary>
    /// Applies the configured log verbosity (#3104). The FIRST settings loader and well before
    /// <see cref="AppLogger.Initialize"/>, so the level governs every line the loaders after it buffer as
    /// well as <c>Initialize</c>'s own — a level applied halfway through startup would leave whichever
    /// lines happened to precede it, which is a verbosity decided by call order.
    ///
    /// <para>No UI: this is the knob that makes the per-database collection timing lines recoverable now
    /// that they sit below the default, and its audience is someone reading a log to diagnose a collection
    /// failure, not someone browsing Settings. An unrecognised token leaves the default in force and is
    /// reported through the shared reporter, so a typo costs its own setting and is named at startup rather
    /// than silently turning logging down.</para>
    /// </summary>
    private static void LoadLogMinimumLevel()
    {
        var settings = SettingsFileGuard.Read(Path.Combine(ConfigDirectory, "settings.json"));
        if (settings.State == SettingsFileState.Unreadable)
        {
            /* Reported by LoadDefaultTimeRange rather than here, so one unreadable file produces one
               report no matter how many loaders meet it. */
            return;
        }

        if (settings.Text == null)
        {
            return;
        }

        try
        {
            using var doc = System.Text.Json.JsonDocument.Parse(settings.Text);
            var read = new SettingsReader(doc.RootElement);

            if (read.TryGetProperty("log_minimum_level", out var val))
            {
                var token = val.TextOrNull();

                if (AppLogger.TryParseMinimumLevel(token, out var level))
                {
                    AppLogger.SetMinimumLevel(level);
                }
                else if (token != null)
                {
                    /* A string that is not one of the level names. TextOrNull has already reported a value
                       that is not a string at all, so only the vocabulary is left to check here — and it
                       goes through the shared reporter so it reaches the startup dialog beside any other
                       key that fell back, rather than only the log. */
                    ReportBadSettingValues(new[]
                    {
                        new SettingsValueProblem(
                            "log_minimum_level",
                            $"holds \"{token}\", which is not one of Trace, Debug, Information, Warning, "
                                + $"Error, Critical or None; {AppLogger.DefaultMinimumLevel} is in use"),
                    });
                }
            }

            ReportBadSettingValues(read.Problems);
        }
        catch (Exception ex)
        {
            /* Every value read is shape-checked rather than caught, so nothing EXPECTED lands here. Kept
               because an unexpected throw must not take startup down — and this runs before the logger
               exists, so there is nowhere to record it other than the buffer Initialize will flush. */
            AppLogger.Warn("Settings",
                $"settings.json key 'log_minimum_level' could not be read ({ex.Message}); " +
                $"{AppLogger.DefaultMinimumLevel} is in use.");
        }
    }

    /// <summary>
    /// #5457: installs the user's DuckDB memory limit from settings.json before the first DuckDB connection is
    /// created (<c>memory_limit</c> is per DuckDB instance, so it is read once at startup and a changed value
    /// takes effect at the next start). A missing, unparsable or out-of-range value is the 2 GB default and
    /// logs one line saying so. An unreadable settings.json is reported by LoadDefaultTimeRange, so this only
    /// takes the default and logs the same line.
    /// </summary>
    private static void LoadDuckDbMemoryLimit()
    {
        var settings = SettingsFileGuard.Read(Path.Combine(ConfigDirectory, "settings.json"));
        Services.DuckDbMemoryLimitSetting.LoadAtStartup(
            settings.State == SettingsFileState.Unreadable ? null : settings.Text);
    }

    /// <summary>
    /// #9238: installs the hot store reset point (settings.json hot_store_reset_mb) before the background service and the
    /// store-health readers are built. An unreadable settings.json is reported by LoadDefaultTimeRange, so this takes the default.
    /// </summary>
    private static void LoadHotStoreResetLimit()
    {
        var settings = SettingsFileGuard.Read(Path.Combine(ConfigDirectory, "settings.json"));
        Services.HotStoreResetSetting.LoadAtStartup(settings.State == SettingsFileState.Unreadable ? null : settings.Text);
    }

    /// <summary>
    /// #5736: writes the Client Timeouts switch beside its marker. The alert turned ON by default, and until then a Settings save wrote the
    /// WHOLE alert block, so every settings.json that was saved even once holds <c>alert_client_timeouts_enabled</c> = false. That value is
    /// the old default and not a choice, because the window never offered the alert any other way (the same reason the Darling store rung
    /// moves its stored FALSE to TRUE). The loader therefore reads a saved switch only when <c>alert_client_timeouts_on_by_default_applied</c>
    /// sits beside it. A file without the marker, saved or not, loads with the alert on. The first save by this build writes the marker, so a
    /// switch turned off from then on stays off.
    /// </summary>
    internal static void WriteClientTimeoutsSwitch(JsonNode root)
    {
        root["alert_client_timeouts_enabled"] = AlertClientTimeoutsEnabled;
        root["alert_client_timeouts_on_by_default_applied"] = true;
    }

    public static void LoadAlertSettings() => LoadAlertSettings(ConfigDirectory, GetWebhookUrl, (key, url) => SaveWebhookUrl(key, url));

    /// <summary>
    /// The settings window's SMTP warning, for the settings just loaded: non-null when SMTP is on, SSL is off and a
    /// username and password are set, so the login would cross the network readable. The password is read only
    /// when the earlier conditions hold, through <paramref name="readPassword"/> so a test needs no credential store.
    /// </summary>
    internal static string? LoadedSmtpCleartextWarning(Func<string?> readPassword)
    {
        if (!SmtpEnabled || SmtpUseSsl || string.IsNullOrWhiteSpace(SmtpUsername))
            return null;

        return EmailSendCore.CleartextCredentialsWarning(SmtpUseSsl, SmtpUsername, !string.IsNullOrEmpty(readPassword()));
    }

    /// <summary>
    /// Path- and secret-store-injected form, so the "secrets load even without settings.json" contract is
    /// testable without touching the process-wide config directory or the real Credential Manager.
    /// <paramref name="writeSecret"/> is required rather than optional on purpose: this method WRITES to the
    /// credential store on the #1506 legacy-plaintext-URL path, and a test that forgot to intercept that
    /// would silently overwrite the operator's real webhook URL.
    /// </summary>
    internal static void LoadAlertSettings(
        string configDirectory,
        Func<string, string> readSecret,
        Action<string, string> writeSecret)
    {
        /* Webhook secrets live in Credential Manager, never in settings.json, so they load FIRST and
           unconditionally — before the early return below. They used to load at the tail of the
           settings.json parse, which meant a missing settings.json (exactly what the #1832 install-root
           wipe produced) left the Settings window's webhook boxes blank while the credentials were still
           there. Saving from that window then wrote the blank back, and SaveWebhookUrl DELETES on blank —
           so opening Settings once after the data loss destroyed the surviving webhook URLs too. */
        TeamsWebhookUrl = readSecret(TeamsWebhookCredentialKey);
        SlackWebhookUrl = readSecret(SlackWebhookCredentialKey);
        GenericWebhookUrl = readSecret(GenericWebhookCredentialKey);
        GenericWebhookHeadersJson = readSecret(GenericWebhookHeadersCredentialKey);
        PagerDutyRoutingKey = readSecret(PagerDutyWebhookCredentialKey);

        /* #2425: the PARSE is decided before the reads below, and separately from them. It used to share
           their single try, so one trailing comma anywhere in the file threw before the first
           TryGetProperty ran and reverted all eighty-eight settings at once, silently. An unreadable file
           is now reported; an absent one still is not, because a first run legitimately has no file. */
        var settings = SettingsFileGuard.Read(Path.Combine(configDirectory, "settings.json"));
        if (settings.State == SettingsFileState.Unreadable)
        {
            ReportUnreadableSettings(settings.Problem);
            return;
        }

        if (settings.Text == null)
        {
            return;
        }

        try
        {
            using var doc = System.Text.Json.JsonDocument.Parse(settings.Text);

            /* #2444: every read below goes through SettingsReader, which checks ValueKind and RECORDS a key
               it cannot read instead of throwing on it. Before this, all eighty-seven shared one try, so one
               key of the wrong shape abandoned every read after it and which settings survived depended on
               where the bad key sat in the file — an implementation detail of this method's line order.

               The reads keep their existing call shape on purpose and not by habit: #2418's
               SettingsSampleTests regexes the key literals out of this file by the method NAME, and requires
               every key it finds to be documented in settings.sample.json and vice versa. A helper spelled
               any other way makes all eighty-seven vanish from that extraction and lets the sample drift
               exactly the way #2418 was filed about -- which is what PR #2428 hit. So SettingsReader's method
               carries the same name deliberately, and the extractor needed no change. (The call is not
               written out here for the reason the sibling loader above gives: the extractor cannot tell a
               comment from code, and would read the example as a real key.)

               The clamps moved into the reader with the reads. They were repeated inline at every call site,
               and two of the forms — (int)Math.Max(0, v.GetInt64()) — narrowed AFTER the floor, so a
               hand-typed value beyond int range wrapped negative. Int(fallback, min, max) clamps first. */
            var read = new SettingsReader(doc.RootElement);

            if (read.TryGetProperty("alerts_enabled", out var v)) AlertsEnabled = v.Bool(AlertsEnabled);
            if (read.TryGetProperty("notify_connection_changes", out v)) NotifyConnectionChanges = v.Bool(NotifyConnectionChanges);
            if (read.TryGetProperty("notify_connection_down_at_startup", out v)) NotifyConnectionDownAtStartup = v.Bool(NotifyConnectionDownAtStartup);
            if (read.TryGetProperty("connection_refire_minutes", out v)) ConnectionRefireMinutes = v.WholeNumber(ConnectionRefireMinutes, 0, 1440);
            /* #1696 AG knobs, clamped on READ to the same ranges Darling clamps, so a hand-edited settings.json
               cannot drive a nonsense threshold in either app. */
            if (read.TryGetProperty("notify_ag_health", out v)) NotifyAgHealth = v.Bool(NotifyAgHealth);
            if (read.TryGetProperty("ag_lag_alert_seconds", out v)) AgLagAlertSeconds = v.WholeNumber(AgLagAlertSeconds, 0, 86400);
            if (read.TryGetProperty("ag_redo_queue_alert_kb", out v)) AgRedoQueueAlertKb = v.BigWholeNumber(AgRedoQueueAlertKb, 0L, 1073741824L);
            if (read.TryGetProperty("ag_disconnect_refire_minutes", out v)) AgDisconnectRefireMinutes = v.WholeNumber(AgDisconnectRefireMinutes, 0, 1440);
            if (read.TryGetProperty("alert_cpu_enabled", out v)) AlertCpuEnabled = v.Bool(AlertCpuEnabled);
            if (read.TryGetProperty("alert_cpu_threshold", out v)) AlertCpuThreshold = v.WholeNumber(AlertCpuThreshold);
            if (read.TryGetProperty("alert_cpu_mode", out v) && Enum.TryParse<CpuAlertMode>(v.TextOrNull(), out var mode))
                AlertCpuMode = mode;
            if (read.TryGetProperty("alert_blocking_enabled", out v)) AlertBlockingEnabled = v.Bool(AlertBlockingEnabled);
            /* #7083: the two blocking bars moved (1 -> 3, 0 -> 60). A Settings save writes the whole block, so a saved 1 or 0
               is usually the old default and not a choice. Beside the marker a saved value is a choice and is kept as it is; without it
               a value equal to the old default loads as the new default, and any other value is kept. */
            var blockingBarsApplied = read.TryGetProperty("alert_blocking_defaults_applied", out v) && v.Bool(false);
            if (read.TryGetProperty("alert_blocking_threshold", out v))
            {
                var savedBlockingCount = v.WholeNumber(AlertBlockingThreshold);
                if (blockingBarsApplied || savedBlockingCount != 1) AlertBlockingThreshold = savedBlockingCount;
            }
            if (read.TryGetProperty("alert_blocking_wait_seconds_threshold", out v))
            {
                var savedBlockingWait = v.WholeNumber(AlertBlockingWaitSecondsThreshold);
                if (blockingBarsApplied || savedBlockingWait != 0) AlertBlockingWaitSecondsThreshold = savedBlockingWait;
            }
            if (read.TryGetProperty("alert_deadlock_enabled", out v)) AlertDeadlockEnabled = v.Bool(AlertDeadlockEnabled);
            if (read.TryGetProperty("alert_deadlock_threshold", out v)) AlertDeadlockThreshold = v.WholeNumber(AlertDeadlockThreshold);
            if (read.TryGetProperty("alert_poison_wait_enabled", out v)) AlertPoisonWaitEnabled = v.Bool(AlertPoisonWaitEnabled);
            if (read.TryGetProperty("alert_poison_wait_threshold_ms", out v)) AlertPoisonWaitThresholdMs = v.WholeNumber(AlertPoisonWaitThresholdMs);
            if (read.TryGetProperty("alert_runnable_queue_enabled", out v)) AlertRunnableQueueEnabled = v.Bool(AlertRunnableQueueEnabled);
            if (read.TryGetProperty("alert_runnable_queue_warning_per_scheduler", out v)) AlertRunnableQueueWarningPerScheduler = v.WholeNumber(AlertRunnableQueueWarningPerScheduler, 1, int.MaxValue);
            if (read.TryGetProperty("alert_runnable_queue_critical_per_scheduler", out v)) AlertRunnableQueueCriticalPerScheduler = v.WholeNumber(AlertRunnableQueueCriticalPerScheduler, 1, int.MaxValue);
            /* #5736: the saved switch counts only beside its marker. See WriteClientTimeoutsSwitch. */
            var clientTimeoutsOnByDefaultApplied = read.TryGetProperty("alert_client_timeouts_on_by_default_applied", out v) && v.Bool(false);
            if (clientTimeoutsOnByDefaultApplied && read.TryGetProperty("alert_client_timeouts_enabled", out v)) AlertClientTimeoutsEnabled = v.Bool(AlertClientTimeoutsEnabled);
            if (read.TryGetProperty("alert_client_timeouts_warning_per_minute", out v)) AlertClientTimeoutsWarningPerMinute = v.WholeNumber(AlertClientTimeoutsWarningPerMinute, 1, int.MaxValue);
            if (read.TryGetProperty("alert_client_timeouts_critical_per_minute", out v)) AlertClientTimeoutsCriticalPerMinute = v.WholeNumber(AlertClientTimeoutsCriticalPerMinute, 1, int.MaxValue);
            if (read.TryGetProperty("alert_client_timeouts_warning_multiple", out v)) AlertClientTimeoutsWarningMultiple = v.WholeNumber(AlertClientTimeoutsWarningMultiple, 1, int.MaxValue);
            if (read.TryGetProperty("alert_client_timeouts_critical_multiple", out v)) AlertClientTimeoutsCriticalMultiple = v.WholeNumber(AlertClientTimeoutsCriticalMultiple, 1, int.MaxValue);
            if (read.TryGetProperty("alert_long_running_query_enabled", out v)) AlertLongRunningQueryEnabled = v.Bool(AlertLongRunningQueryEnabled);
            if (read.TryGetProperty("alert_long_running_query_threshold_minutes", out v)) AlertLongRunningQueryThresholdMinutes = v.WholeNumber(AlertLongRunningQueryThresholdMinutes);
            if (read.TryGetProperty("alert_long_running_query_max_results", out v)) AlertLongRunningQueryMaxResults = v.WholeNumber(AlertLongRunningQueryMaxResults, 1, 1000);
            if (read.TryGetProperty("alert_long_running_query_exclude_sp_server_diagnostics", out v)) AlertLongRunningQueryExcludeSpServerDiagnostics = v.Bool(AlertLongRunningQueryExcludeSpServerDiagnostics);
            if (read.TryGetProperty("alert_long_running_query_exclude_waitfor", out v)) AlertLongRunningQueryExcludeWaitFor = v.Bool(AlertLongRunningQueryExcludeWaitFor);
            if (read.TryGetProperty("alert_long_running_query_exclude_backups", out v)) AlertLongRunningQueryExcludeBackups = v.Bool(AlertLongRunningQueryExcludeBackups);
            if (read.TryGetProperty("alert_long_running_query_exclude_misc_waits", out v)) AlertLongRunningQueryExcludeMiscWaits = v.Bool(AlertLongRunningQueryExcludeMiscWaits);
            if (read.TryGetProperty("alert_long_running_query_exclude_cdc", out v)) AlertLongRunningQueryExcludeCdc = v.Bool(AlertLongRunningQueryExcludeCdc);
            if (read.TryGetProperty("alert_excluded_databases", out v) && v.IsArray())
            {
                AlertExcludedDatabases = new List<string>();

                /* The ELEMENT kind is filtered rather than read, which the fleet-group list below already
                   did: elem.GetString() throws on a number in the array, and inside the old single try that
                   one element cost every setting after it. It is skipped rather than reported — an element
                   has no key to name, and the list itself is not the thing that failed. */
                foreach (var elem in v.Element.EnumerateArray())
                {
                    var db = elem.ValueKind == JsonValueKind.String ? elem.GetString() : null;
                    if (!string.IsNullOrWhiteSpace(db)) AlertExcludedDatabases.Add(db);
                }

                /* #6098 input checks: the same name bounds the MCP write enforces (a name over 128 characters or with a
                   control character is dropped, at most 256 kept), so a hand-edited file and the tools agree. */
                AlertExcludedDatabases = ExcludedDatabaseNames.Normalize(AlertExcludedDatabases).ToList();
            }
            /* #3653 (A5, Q5): the two opt-out lists, read with the same element-kind filter as the database list
               above and normalised through the shared rule so a hand-edited file and the Settings window agree.
               PRESENT replaces (an empty array is the operator clearing the default — honoured); ABSENT leaves
               the seeded default in the static initialiser standing. That is the same absent/present rule the
               database list follows; the only difference is that its default is empty and this one's is not. */
            if (read.TryGetProperty("alert_long_running_query_excluded_program_name_prefixes", out v) && v.IsArray())
            {
                AlertLongRunningQueryExcludedProgramNamePrefixes = LongRunningQueryExclusions.Normalize(
                    v.Element.EnumerateArray().Where(e => e.ValueKind == JsonValueKind.String).Select(e => e.GetString()!)).ToList();
            }
            if (read.TryGetProperty("alert_long_running_query_excluded_logins", out v) && v.IsArray())
            {
                AlertLongRunningQueryExcludedLogins = LongRunningQueryExclusions.Normalize(
                    v.Element.EnumerateArray().Where(e => e.ValueKind == JsonValueKind.String).Select(e => e.GetString()!)).ToList();
            }
            /* #6098: the Volume Free Space alert's fleet-wide excluded mount points, read like the database list
               (element-kind filtered) and normalised through the shared rule (VolumeExclusions). */
            if (read.TryGetProperty("alert_excluded_volumes", out v) && v.IsArray())
            {
                AlertExcludedVolumes = VolumeExclusions.Normalize(
                    v.Element.EnumerateArray().Where(e => e.ValueKind == JsonValueKind.String).Select(e => e.GetString()!)).ToList();
            }
            if (read.TryGetProperty("alert_tempdb_space_enabled", out v)) AlertTempDbSpaceEnabled = v.Bool(AlertTempDbSpaceEnabled);
            if (read.TryGetProperty("alert_tempdb_space_threshold_percent", out v)) AlertTempDbSpaceThresholdPercent = v.WholeNumber(AlertTempDbSpaceThresholdPercent);
            if (read.TryGetProperty("alert_tempdb_log_space_enabled", out v)) AlertTempDbLogSpaceEnabled = v.Bool(AlertTempDbLogSpaceEnabled);
            if (read.TryGetProperty("alert_tempdb_log_space_threshold_percent", out v)) AlertTempDbLogSpaceThresholdPercent = v.WholeNumber(AlertTempDbLogSpaceThresholdPercent, 1, 100);
            if (read.TryGetProperty("alert_tempdb_growth_fit_enabled", out v)) AlertTempDbGrowthFitEnabled = v.Bool(AlertTempDbGrowthFitEnabled);
            if (read.TryGetProperty("alert_instance_restarted_enabled", out v)) AlertInstanceRestartedEnabled = v.Bool(AlertInstanceRestartedEnabled);
            if (read.TryGetProperty("alert_memory_dumps_enabled", out v)) AlertMemoryDumpsEnabled = v.Bool(AlertMemoryDumpsEnabled);
            if (read.TryGetProperty("alert_severe_error_enabled", out v)) AlertSevereErrorEnabled = v.Bool(AlertSevereErrorEnabled);
            if (read.TryGetProperty("alert_wait_pileup_enabled", out v)) AlertWaitPileupEnabled = v.Bool(AlertWaitPileupEnabled);
            if (read.TryGetProperty("alert_wait_pileup_warning_requests", out v)) AlertWaitPileupWarningRequests = v.WholeNumber(AlertWaitPileupWarningRequests, 1, int.MaxValue);
            if (read.TryGetProperty("alert_wait_pileup_critical_requests", out v)) AlertWaitPileupCriticalRequests = v.WholeNumber(AlertWaitPileupCriticalRequests, 1, int.MaxValue);
            if (read.TryGetProperty("alert_wait_pileup_window_minutes", out v)) AlertWaitPileupWindowMinutes = v.WholeNumber(AlertWaitPileupWindowMinutes, PerformanceMonitor.Alerting.WaitPileupEvaluator.MinWindowMinutes, PerformanceMonitor.Alerting.WaitPileupEvaluator.MaxWindowMinutes);
            if (read.TryGetProperty("alert_low_disk_enabled", out v)) AlertLowDiskEnabled = v.Bool(AlertLowDiskEnabled);
            if (read.TryGetProperty("alert_low_disk_threshold_percent", out v)) AlertLowDiskThresholdPercent = v.WholeNumber(AlertLowDiskThresholdPercent, 0, 100);
            if (read.TryGetProperty("alert_low_disk_threshold_gb", out v)) AlertLowDiskThresholdGb = v.WholeNumber(AlertLowDiskThresholdGb, 0, int.MaxValue);
            /* #2107: the CRITICAL tier floors, clamped like the WARNING thresholds above. */
            if (read.TryGetProperty("alert_disk_critical_free_percent", out v)) AlertDiskCriticalFreePercent = v.WholeNumber(AlertDiskCriticalFreePercent, 0, 100);
            if (read.TryGetProperty("alert_disk_critical_free_gb", out v)) AlertDiskCriticalFreeGb = v.WholeNumber(AlertDiskCriticalFreeGb, 0, int.MaxValue);
            if (read.TryGetProperty("alert_pvs_enabled", out v)) AlertPvsEnabled = v.Bool(AlertPvsEnabled);
            if (read.TryGetProperty("alert_pvs_threshold_percent", out v)) AlertPvsThresholdPercent = v.WholeNumber(AlertPvsThresholdPercent, 0, 100);
            if (read.TryGetProperty("alert_file_growth_enabled", out v)) AlertFileGrowthEnabled = v.Bool(AlertFileGrowthEnabled);
            if (read.TryGetProperty("alert_file_growth_rise_mb", out v)) AlertFileGrowthRiseMb = v.WholeNumber(AlertFileGrowthRiseMb, 0, int.MaxValue);
            if (read.TryGetProperty("alert_file_growth_volume_percent", out v)) AlertFileGrowthVolumePercent = v.WholeNumber(AlertFileGrowthVolumePercent, 0, 100);
            if (read.TryGetProperty("alert_file_growth_lookback_minutes", out v)) AlertFileGrowthLookbackMinutes = v.WholeNumber(AlertFileGrowthLookbackMinutes, 5, 1440);
            if (read.TryGetProperty("alert_pvs_floor_gb", out v)) AlertPvsFloorGb = v.WholeNumber(AlertPvsFloorGb, 0, int.MaxValue);
            if (read.TryGetProperty("alert_long_running_job_enabled", out v)) AlertLongRunningJobEnabled = v.Bool(AlertLongRunningJobEnabled);
            if (read.TryGetProperty("alert_long_running_job_multiplier", out v)) AlertLongRunningJobMultiplier = v.WholeNumber(AlertLongRunningJobMultiplier);
            if (read.TryGetProperty("alert_failed_job_enabled", out v)) AlertFailedJobEnabled = v.Bool(AlertFailedJobEnabled);
            if (read.TryGetProperty("alert_failed_job_lookback_minutes", out v)) AlertFailedJobLookbackMinutes = v.WholeNumber(AlertFailedJobLookbackMinutes, 1, 1440);
            if (read.TryGetProperty("alert_database_state_enabled", out v)) AlertDatabaseStateEnabled = v.Bool(AlertDatabaseStateEnabled);
            if (read.TryGetProperty("alert_cooldown_minutes", out v)) AlertCooldownMinutes = v.WholeNumber(AlertCooldownMinutes, 1, 120);
            if (read.TryGetProperty("email_cooldown_minutes", out v)) EmailCooldownMinutes = v.WholeNumber(EmailCooldownMinutes, 1, 120);
            if (read.TryGetProperty("alert_delivery_mode", out v) && Enum.TryParse<AlertNotificationMode>(v.TextOrNull(), out var deliveryMode))
                AlertDeliveryMode = deliveryMode;
            if (read.TryGetProperty("alert_per_event_max_per_cycle", out v)) AlertPerEventMaxPerCycle = v.WholeNumber(AlertPerEventMaxPerCycle, 1, 100);
            if (read.TryGetProperty("mute_rule_default_expiration", out v))
            {
                var exp = v.TextOrNull();
                if (exp is "1 hour" or "24 hours" or "7 days" or "Never")
                    MuteRuleDefaultExpiration = exp;
            }
            if (read.TryGetProperty("log_alert_dismissals", out v)) LogAlertDismissals = v.Bool(LogAlertDismissals);
            /* #9195: a diagnostic, off unless an operator turns it on. DuckDB writes an operator profile of the slow reads to the logs folder. */
            if (read.TryGetProperty("duckdb_profile_slow_reads", out v)) PerformanceMonitorLite.Database.DuckDbReadProfile.Enabled = v.Bool(PerformanceMonitorLite.Database.DuckDbReadProfile.Enabled);

            /* Connection settings */
            if (read.TryGetProperty("connection_timeout_seconds", out v))
            {
                /* Rejected rather than clamped, which is why it does not use the reader's clamping overload:
                   an out-of-range timeout here has always been ignored in favour of the current value. */
                var timeout = v.WholeNumber(ConnectionTimeoutSeconds);
                if (timeout >= 5 && timeout <= 60) ConnectionTimeoutSeconds = timeout;
            }

            /* #8146: the ring-buffer limit of the deadlock, blocked-process and long-query sessions. Clamped to 1000-10000 and
               logged, because a value that is not honoured otherwise looks like a ring buffer that loses events for no reason. Read
               as a long, so a value too large for an int lands on the nearest bound as the guide says; not a number reads as the
               default. */
            if (read.TryGetProperty("xe_ring_buffer_max_events", out v))
            {
                var givenLimit = v.BigWholeNumber(RingBufferTarget.DefaultMaxEvents, long.MinValue, long.MaxValue);
                XeRingBufferMaxEvents = RingBufferTarget.Clamp(givenLimit);
                if (givenLimit != XeRingBufferMaxEvents)
                {
                    AppLogger.Warn("Settings", $"settings.json xe_ring_buffer_max_events is {givenLimit}, outside {RingBufferTarget.MinMaxEvents} to {RingBufferTarget.MaxMaxEvents}; using {XeRingBufferMaxEvents}");
                }
            }

            /* CSV export settings */
            if (read.TryGetProperty("csv_separator", out v))
            {
                var sep = v.TextOrNull();
                if (sep == "," || sep == ";" || sep == "\t") CsvSeparator = sep;
            }

            /* System tray settings */
            if (read.TryGetProperty("minimize_to_tray", out v)) MinimizeToTray = v.Bool(MinimizeToTray);

            /* Time display mode */
            if (read.TryGetProperty("time_display_mode", out v))
            {
                var t = v.TextOrNull();
                if (t == "ServerTime" || t == "LocalTime" || t == "UTC")
                {
                    TimeDisplayMode = t;
                    if (Enum.TryParse<TimeDisplayMode>(t, out var tdm))
                        Services.ServerTimeHelper.CurrentDisplayMode = tdm;
                }
            }

            /* Alert Details window size (#5847) */
            if (read.TryGetProperty("alert_detail_window_width", out v)) AlertDetailWindowWidth = v.Number(0, 0, 10000);
            if (read.TryGetProperty("alert_detail_window_height", out v)) AlertDetailWindowHeight = v.Number(0, 0, 10000);

            /* Color theme */
            if (read.TryGetProperty("color_theme", out v))
            {
                var t = v.TextOrNull();
                if (t == "Dark" || t == "Light" || t == "CoolBreeze") ColorTheme = t;
            }

            /* NOC Overview tile sort */
            if (read.TryGetProperty("overview_sort_mode", out v)) OverviewSortMode = ServerOverviewSort.ParseMode(v.TextOrNull());

            /* Settings window: the tab it reopens on (#5846) */
            if (read.TryGetProperty("settings_window_tab", out v)) SettingsWindowTab = v.TextOrNull() ?? "";

            /* Sidebar fleet-tree collapsed groups (#2020 2b-i-b) */
            if (read.TryGetProperty("collapsed_fleet_groups", out v) && v.IsArray())
            {
                CollapsedFleetGroups = v.Element.EnumerateArray()
                    .Where(e => e.ValueKind == JsonValueKind.String)
                    .Select(e => e.GetString()!)
                    .ToList();
            }

            /* Update check settings */
            if (read.TryGetProperty("check_for_updates_on_startup", out v)) CheckForUpdatesOnStartup = v.Bool(CheckForUpdatesOnStartup);

            /* Teams webhook settings */
            if (read.TryGetProperty("teams_webhook_enabled", out v)) TeamsWebhookEnabled = v.Bool(TeamsWebhookEnabled);
            if (read.TryGetProperty("teams_proxy_address", out v)) TeamsProxyAddress = v.Text(TeamsProxyAddress);

            /* Slack webhook settings */
            if (read.TryGetProperty("slack_webhook_enabled", out v)) SlackWebhookEnabled = v.Bool(SlackWebhookEnabled);
            if (read.TryGetProperty("slack_proxy_address", out v)) SlackProxyAddress = v.Text(SlackProxyAddress);

            /* Generic webhook settings (#1506). The URL + headers JSON are secrets and load from Credential
               Manager below; only these three are plain prefs. */
            if (read.TryGetProperty("generic_webhook_enabled", out v)) GenericWebhookEnabled = v.Bool(GenericWebhookEnabled);
            if (read.TryGetProperty("generic_proxy_address", out v)) GenericWebhookProxyAddress = v.Text(GenericWebhookProxyAddress);
            if (read.TryGetProperty("generic_body_template", out v)) GenericWebhookBodyTemplate = v.Text(GenericWebhookBodyTemplate);
            if (read.TryGetProperty("generic_signing_set", out v)) GenericSigningSet = v.Bool(GenericSigningSet);
            if (read.TryGetProperty("generic_signing_until", out v)
                && DateTime.TryParse(v.TextOrNull(), System.Globalization.CultureInfo.InvariantCulture,
                    System.Globalization.DateTimeStyles.AssumeUniversal | System.Globalization.DateTimeStyles.AdjustToUniversal, out var signingUntil))
            {
                GenericSigningUntilUtc = signingUntil;
            }

            /* PagerDuty webhook settings. The routing key is a secret and loads from Credential Manager below;
               only the enable flag and EU-region toggle are plain prefs. */
            if (read.TryGetProperty("pagerduty_webhook_enabled", out v)) PagerDutyWebhookEnabled = v.Bool(PagerDutyWebhookEnabled);
            if (read.TryGetProperty("pagerduty_use_eu_region", out v)) PagerDutyUseEuRegion = v.Bool(PagerDutyUseEuRegion);
            if (read.TryGetProperty("pagerduty_proxy_address", out v)) PagerDutyProxyAddress = v.Text(PagerDutyProxyAddress);
            if (read.TryGetProperty("pagerduty_auto_resolve", out v)) PagerDutyAutoResolve = v.Bool(PagerDutyAutoResolve);

            /* Migrate webhook URLs from plaintext settings.json to Credential Manager. A legacy plaintext
               URL still wins over whatever the store held, matching the old order (save, then read back);
               the live property is set here rather than re-reading, since we just wrote the value. */
            if (read.TryGetProperty("teams_webhook_url", out v))
            {
                var legacyUrl = v.Text("");
                if (!string.IsNullOrWhiteSpace(legacyUrl))
                {
                    writeSecret(TeamsWebhookCredentialKey, legacyUrl);
                    TeamsWebhookUrl = legacyUrl;
                }
            }
            if (read.TryGetProperty("slack_webhook_url", out v))
            {
                var legacyUrl = v.Text("");
                if (!string.IsNullOrWhiteSpace(legacyUrl))
                {
                    writeSecret(SlackWebhookCredentialKey, legacyUrl);
                    SlackWebhookUrl = legacyUrl;
                }
            }

            /* SMTP settings */
            if (read.TryGetProperty("smtp_enabled", out v)) SmtpEnabled = v.Bool(SmtpEnabled);
            if (read.TryGetProperty("smtp_server", out v)) SmtpServer = v.Text(SmtpServer);
            if (read.TryGetProperty("smtp_port", out v)) SmtpPort = v.WholeNumber(SmtpPort);
            if (read.TryGetProperty("smtp_use_ssl", out v)) SmtpUseSsl = v.Bool(SmtpUseSsl);
            if (read.TryGetProperty("smtp_username", out v)) SmtpUsername = v.Text(SmtpUsername);
            if (read.TryGetProperty("smtp_from_address", out v)) SmtpFromAddress = v.Text(SmtpFromAddress);
            if (read.TryGetProperty("smtp_recipients", out v)) SmtpRecipients = v.Text(SmtpRecipients);

            if (read.TryGetProperty("analysis_enabled", out v)) AnalysisEnabled = v.Bool(AnalysisEnabled);
            if (read.TryGetProperty("query_store_backfill_enabled", out v)) QueryStoreBackfillEnabled = v.Bool(QueryStoreBackfillEnabled);
            if (read.TryGetProperty("analysis_notifications_enabled", out v)) AnalysisNotificationsEnabled = v.Bool(AnalysisNotificationsEnabled);
            if (read.TryGetProperty("analysis_interval_minutes", out v)) AnalysisIntervalMinutes = v.WholeNumber(AnalysisIntervalMinutes, 5, 360);
            if (read.TryGetProperty("analysis_notify_severity", out v)) AnalysisNotifySeverity = v.Number(AnalysisNotifySeverity, 0.0, 2.0);
            if (read.TryGetProperty("analysis_notify_cooldown_minutes", out v)) AnalysisNotifyCooldownMinutes = v.WholeNumber(AnalysisNotifyCooldownMinutes, 30, 10080);
            if (read.TryGetProperty("analysis_timeout_seconds", out v)) AnalysisTimeoutSeconds = v.WholeNumber(AnalysisTimeoutSeconds, 30, 600);
            /* #3712: a value that is neither 'digest' nor 'page' keeps the current setting rather than becoming
               either — the same keep-the-default posture every reader above takes on a malformed value. */
            if (read.TryGetProperty("analysis_uncorroborated_route", out v))
                AnalysisUncorroboratedRoute = FindingRouting.TryParseRoute(v.Text(FindingRouting.RouteText(AnalysisUncorroboratedRoute))) ?? AnalysisUncorroboratedRoute;

            /* #2444: reported AFTER every read, which is the point — the whole set, named, and every key that
               was fine applied. Empty on a healthy file, so this costs nothing on the normal path. */
            ReportBadSettingValues(read.Problems);
        }
        catch (Exception ex)
        {
            /* SettingsFileGuard already parsed this exact text, so nothing reaching here is a document-level
               fault — and since #2444 nothing reaching here is a badly-shaped VALUE either, because those are
               checked by kind and recorded rather than thrown. So this catch no longer has a known cause and
               is kept only so that an unforeseen one cannot take startup down with it. Note what it costs
               when it does fire: the reads are ordered, so anything after the throw is still lost, which is
               the residue this fix removes for every case it can name. */
            AppLogger.Error("Settings",
                "settings.json parsed, but reading its values failed unexpectedly, so some alert settings " +
                "are at their defaults for this session", ex);
        }
    }

    /// <summary>
    /// The JSON object every settings.json writer in Lite merges into — this one, the four Save* methods in
    /// SettingsWindow, and anything added later.
    ///
    /// <para>Every Save here rewrites the WHOLE document, so the read in front of it decides whether a Save
    /// merges or replaces (#2425). When the file is present but unparseable, merging is impossible and
    /// replacing destroys the only copy of what the user actually configured — including through saves
    /// nobody thinks of as saves, such as collapsing a sidebar group. So the unreadable file is copied
    /// aside first and the caller merges into a fresh object.</para>
    ///
    /// <para>When even the copy cannot be made this throws rather than handing back an empty object. Every
    /// call site already wraps its write in a catch that logs, so the file is left exactly as it was and the
    /// failure is reported — which is the right way round when the alternative is permanent loss.</para>
    /// </summary>
    internal static JsonObject SettingsRootForWrite()
    {
        var settingsPath = Path.Combine(ConfigDirectory, "settings.json");
        var forWrite = SettingsFileGuard.RootForWrite(settingsPath, DateTime.Now);

        if (forWrite.Problem == null)
        {
            return forWrite.Root;
        }

        if (forWrite.QuarantinedTo == null)
        {
            throw new IOException(
                $"settings.json cannot be parsed ({forWrite.Problem}) and no copy of it could be made, so it " +
                "has been left untouched rather than overwritten with defaults. Fix it, or move it aside by " +
                "hand, and save again.");
        }

        AppLogger.Warn("Settings",
            $"settings.json could not be parsed ({forWrite.Problem}), so this save rewrites it from defaults. " +
            $"The unreadable original was copied to '{Path.GetFileName(forWrite.QuarantinedTo)}' first — the " +
            "settings it held are recoverable from there.");

        return forWrite.Root;
    }

    /// <summary>
    /// The one place settings.json is written, and the one that answers whether the write happened (#2433).
    ///
    /// <para>Before this, five methods each ended in their own <c>File.WriteAllText</c> inside their own
    /// catch, and not one of them could tell its caller anything. The Settings window said "Settings saved."
    /// whether or not a single byte reached disk, because the only place the truth existed was the log, and
    /// nobody reads a log after a dialog says it worked. A bool is the smallest thing that fixes that, and
    /// having exactly one writer is what makes the bool mean something: there is no longer a save that
    /// half happened.</para>
    ///
    /// <para><paramref name="what"/> names the thing being saved so the log line is about the operator's
    /// action rather than about a filename.</para>
    /// </summary>
    internal static bool WriteSettingsDocument(JsonNode root, string what)
    {
        var settingsPath = Path.Combine(ConfigDirectory, "settings.json");

        try
        {
            File.WriteAllText(settingsPath, root.ToJsonString(new JsonSerializerOptions { WriteIndented = true }));
            return true;
        }
        catch (Exception ex)
        {
            AppLogger.Error("Settings", $"Failed to save {what}: settings.json could not be written ({ex.Message})", ex);
            return false;
        }
    }

    /// <summary>
    /// Applies <paramref name="mutate"/> to settings.json and writes it back indented; logs and swallows any
    /// error under <paramref name="what"/>. This is the SINGLE-VALUE path — MainWindow's Overview sort
    /// selector and anything else that changes one knob outside the Settings window's Save button, which
    /// opens the document once for all of its writers instead (#2433). The read is
    /// <see cref="SettingsRootForWrite"/>, which is what keeps an unparseable file from being replaced
    /// unrecorded.
    /// </summary>
    public static void WriteSetting(string what, Action<JsonNode> mutate) => _ = TryWriteSetting(what, mutate);

    /// <summary>
    /// <see cref="WriteSetting"/> that says whether settings.json was written (#6012): true only when the file was written, false
    /// when the document could not be read for write, <paramref name="mutate"/> threw, or the write failed. The error is logged
    /// the same way. A caller that must not show something the file does not hold (a new signing key) uses this one.
    /// </summary>
    public static bool TryWriteSetting(string what, Action<JsonNode> mutate)
    {
        try
        {
            JsonNode root = SettingsRootForWrite();
            mutate(root);
            return WriteSettingsDocument(root, what);
        }
        catch (Exception ex)
        {
            AppLogger.Error("Settings", $"Failed to save {what}: {ex.Message}", ex);
            return false;
        }
    }

    private void OnUnhandledException(object sender, UnhandledExceptionEventArgs e)
    {
        var exception = e.ExceptionObject as Exception;

        /* Silently swallow Hardcodet TrayToolTip race condition (issue #422) when it
           escapes the Dispatcher path — happens during tray-Exit shutdown when the
           Dispatcher's exception hooks are torn down before the tray library finishes. */
        if (exception != null && IsTrayToolTipCrash(exception))
        {
            AppLogger.Warn("AppDomain", "Suppressed Hardcodet TrayToolTip crash (issue #422)");
            AppLogger.Flush();
            return;
        }

        AppLogger.Error("AppDomain", "Unhandled exception (terminating=" + e.IsTerminating + ")", exception);
        AppLogger.Flush();

        if (HeadlessUi.Skips("the fatal-error dialog (the log holds the exception)"))
            return;

        MessageBox.Show(
            ErrorDialogText.Fatal(exception, AppLogger.GetCurrentLogFile()),
            "Fatal Error",
            MessageBoxButton.OK,
            MessageBoxImage.Error);
    }

    private void OnDispatcherUnhandledException(object sender, DispatcherUnhandledExceptionEventArgs e)
    {
        /* Silently swallow Hardcodet TrayToolTip race condition (issue #422).
           The crash occurs in Popup.CreateWindow when the library shows a custom visual popup
           and is harmless, because the popup simply does not show that one time. SystemTrayService
           sets no TrayToolTip (#9992), so the guard stays as a net for any other popup the library shows. */
        if (IsTrayToolTipCrash(e.Exception))
        {
            AppLogger.Warn("Dispatcher", "Suppressed Hardcodet TrayToolTip crash (issue #422)");
            e.Handled = true;
            return;
        }

        AppLogger.Error("Dispatcher", "Unhandled exception", e.Exception);
        AppLogger.Flush();

        if (HeadlessUi.Skips("the error dialog (the log holds the exception)"))
        {
            e.Handled = true;
            return;
        }

        MessageBox.Show(
            ErrorDialogText.Recoverable(e.Exception, AppLogger.GetCurrentLogFile()),
            "Error",
            MessageBoxButton.OK,
            MessageBoxImage.Error);

        e.Handled = true; /* Prevent application crash */
    }

    private void OnUnobservedTaskException(object? sender, UnobservedTaskExceptionEventArgs e)
    {
        AppLogger.Error("Task", "Unobserved task exception", e.Exception);
        AppLogger.Flush();
        e.SetObserved(); /* Prevent process termination */
    }

    /// <summary>
    /// Detects the Hardcodet TrayToolTip race condition crash (issue #422).
    /// </summary>
    private static bool IsTrayToolTipCrash(Exception ex)
    {
        return ex is System.ArgumentException
            && ex.Message.Contains("VisualTarget")
            && ex.StackTrace?.Contains("TaskbarIcon") == true;
    }
}
