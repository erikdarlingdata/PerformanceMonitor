/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// Which CPU metric the CPU alert evaluates against. The engine, not the caller, selects the collected value:
/// <see cref="SqlProcess"/> compares the scheduler ProcessUtilization %, <see cref="TotalServer"/> compares total
/// non-idle CPU (SQL process + other processes, matching OS user+system). Callers only provide the mode, so the rule
/// cannot drift between hosts.
/// <para>
/// A new enum rather than either app's <c>CpuAlertMode</c> (<c>Total</c>/<c>SqlOnly</c>), because those are persisted
/// in each app's settings store and are mapped to this one at the adapter seam.
/// </para>
/// </summary>
public enum CpuAlertMode
{
    /// <summary>SQL Server scheduler ProcessUtilization only.</summary>
    SqlProcess,

    /// <summary>SQL process + other-process CPU — matches OS user+system.</summary>
    TotalServer
}

/// <summary>
/// The engine threshold surface of the shared alert engine: every enabled flag and threshold the sweep evaluates
/// against. One of the three engine seams (with <see cref="IAlertStateStore"/> and <see cref="IAlertDeliverer"/>).
/// <para>
/// Separate from <c>PerformanceMonitor.Notifications.IAlertSettings</c>, the delivery-only surface (SMTP, webhook,
/// analysis-notify): delivery settings answer "how do I send an alert", this interface answers "when does an alert
/// exist".
/// </para>
/// <para>
/// Blocking and deadlock thresholds are count-based (blocked-process reports and deadlocks in the rolling window). The
/// Dashboard's live engine thresholds blocking on longest-blocked seconds and deadlocks on a since-last-check delta,
/// which stay app-side and are not modeled here.
/// </para>
/// <para>
/// Members are pass-through reads of live values, read every sweep with no caching, so a settings reload shows at once.
/// </para>
/// </summary>
public interface IAlertEngineSettings
{
    /// <summary>Master switch — when false the engine runs no alert sweep at all.</summary>
    bool AlertsEnabled { get; }

    /* Per-alert enabled flags. */
    bool CpuEnabled { get; }
    bool BlockingEnabled { get; }
    bool DeadlockEnabled { get; }
    bool PoisonWaitEnabled { get; }

    /// <summary>
    /// The Runnable Queue alert (#5641): runnable tasks per visible online scheduler, averaged over
    /// <see cref="RunnableQueueEvaluator.WindowMinutes"/> minutes. ON by default, like Poison Wait.
    /// </summary>
    bool RunnableQueueEnabled { get; }

    /// <summary>
    /// The Client Timeouts alert (#5640): client attentions (a client cancelled or timed out a query) per minute, from the
    /// attention collector's <c>attention_events</c>. ON by default since #5736 (V216 on Darling): the bars are relative to each server's own baseline.
    /// </summary>
    bool ClientTimeoutsEnabled { get; }
    bool LongRunningQueryEnabled { get; }
    bool TempDbSpaceEnabled { get; }

    /// <summary>The TempDB Log Space alert (#8881): ON by default. A default member, so a host that predates it keeps the default.</summary>
    bool TempDbLogSpaceEnabled => true;
    /// <summary>The TempDB Growth Won't Fit alert (#8882): ON by default. Not a default member: every host stores or reads it, so a host that forgot it fails to compile instead of silently ignoring the setting.</summary>
    bool TempDbGrowthFitEnabled { get; }
    bool LowDiskEnabled { get; }
    bool LongRunningJobEnabled { get; }
    bool FailedJobEnabled { get; }
    bool PvsEnabled { get; }

    /// <summary>
    /// The database file-growth alert (#2349), off by default. It sits between <c>tempdb Space</c>, whose denominator
    /// grows with autogrowth so its percentage falls as tempdb balloons, and <c>Volume Free Space</c>, which fires on
    /// the consequence and cannot attribute it to a file.
    /// </summary>
    bool FileGrowthEnabled { get; }
    bool DatabaseStateEnabled { get; }

    /// <summary>
    /// The forced-plan-failure alert (#2157), on by default in both apps: it fires only on a counter that rose since
    /// the previous collection, so a quiet fleet is silent without a threshold. Not a store column.
    /// </summary>
    bool ForcePlanFailureEnabled { get; }

    /// <summary>
    /// The Instance Restarted alert (#8884), on by default. An event, raised once when the instance start time moves
    /// later between two collections. A default interface member, so a host without it keeps compiling.
    /// </summary>
    bool InstanceRestartedEnabled => true;

    /// <summary>
    /// The Memory Dumps alert (#8884), on by default. An event, raised when the dump count or the newest dump time rises
    /// between two collections. A default interface member, like <see cref="InstanceRestartedEnabled"/>.
    /// </summary>
    bool MemoryDumpsEnabled => true;

    /// <summary>
    /// The Severe Error alert (#8890), off by default like the other alerts that can fire on upgrade. It pages on each
    /// new <c>error_reported</c> event of severity 20 or higher, or error 823 / 824, that the system_health collector
    /// stored. A default interface member, so a host without it keeps compiling.
    /// </summary>
    bool SevereErrorEnabled => false;

    /// <summary>
    /// The Wait Pile-up alert (#10153), off by default like the other alerts that can fire on upgrade. It pages when many
    /// active requests wait on the same wait type in every <c>query_snapshots</c> collection over
    /// <see cref="WaitPileupWindowMinutes"/>. Required, not a default member (CONTRIBUTING, two-store parity), so a host
    /// without it fails to build.
    /// </summary>
    bool WaitPileupEnabled { get; }

    /* Thresholds. */

    /// <summary>Fire when the selected CPU metric (see <see cref="CpuAlertMode"/>) is at/above this %.</summary>
    int CpuThresholdPercent { get; }

    /// <summary>Fire when the rolling-window blocking-WAIT count (one per blocked session, blocker and wait start, not one per blocked-process report; #5644) reaches this value AND the worst wait among them is 15 s or more (#7083, <see cref="BlockingPageRule"/>). Default 3.</summary>
    int BlockingCountThreshold { get; }

    /// <summary>
    /// Fire when the total blocked wait time in the latest blocking snapshot reaches this many seconds (#1839). 0 is off.
    /// A second gate alongside <see cref="BlockingCountThreshold"/>, which cannot tell one session blocked for an hour
    /// from one blocked for a second (the bar for one blocked event is <see cref="BlockingPageRule"/>). Level-triggered:
    /// re-fires on cooldown and resolves when it drops below. Reports under its own "Blocking Wait Time" metric, and
    /// respects <see cref="BlockingEnabled"/>.
    /// </summary>
    int BlockingWaitSecondsThreshold { get; }

    /// <summary>Fire when the rolling-window deadlock count reaches this value (count-based; see class remarks).</summary>
    int DeadlockCountThreshold { get; }

    /// <summary>
    /// The deadlock rate band's two tiers (#3368), deadlocks per hour, the pair the fleet card, the daily calendar and
    /// <c>get_fleet_overview</c> band a server on. Not a fire threshold: whether "Deadlocks Detected" fires is
    /// <see cref="DeadlockCountThreshold"/>'s business. The engine grades the fire it has decided on with these tiers
    /// (#3653), Warning by default and Critical at <see cref="DeadlockRateThresholds.CriticalPerHour"/>.
    ///
    /// <para>Plumbed rather than read from <see cref="DeadlockRateThresholds.Default"/> because Darling's pair is a V120
    /// store knob (<c>deadlockWarnPerHour</c> / <c>deadlockCriticalPerHour</c>, <c>update_alert_settings</c>), so an
    /// operator who raised the card's Critical tier does not see the alert grade Critical on the shipped one. Lite has no
    /// such knob and returns the shipped pair. The clamp lives on the record, on read.</para>
    /// </summary>
    DeadlockRateThresholds DeadlockRateThresholds { get; }

    /// <summary>
    /// Not a threshold since #3539 A4, kept as a shipped setting. The Poison Wait alert grades accumulated wait over a
    /// ten-minute window against the bars on <see cref="PoisonWaitEvaluator"/>, and
    /// <c>AlertEngine.CheckPoisonWaitsAsync</c> does not read this member. It stays on the contract because both SKUs
    /// persist it (Lite's settings JSON, Darling's darling.json and store control-plane row) and surface it in their
    /// Settings windows and <c>get_alert_settings</c>. Removing it needs a schema rung and a UI change.
    /// </summary>
    int PoisonWaitThresholdMs { get; }

    /// <summary>
    /// Runnable Queue Warning bar (#5641): Warning when the window's average runnable tasks per scheduler is at/above
    /// this. Default <see cref="RunnableQueueEvaluator.DefaultWarningPerScheduler"/>. Both stores apply
    /// <see cref="RunnableQueueEvaluator.ClampBars"/> on read: at least 1, never above the Critical bar.
    /// </summary>
    int RunnableQueueWarningPerScheduler { get; }

    /// <summary>
    /// Runnable Queue Critical bar (#5641): Critical when the window's average is at/above this. Shipped default
    /// <see cref="RunnableQueueEvaluator.DefaultCriticalPerScheduler"/> (16). Never below the Warning bar.
    /// </summary>
    int RunnableQueueCriticalPerScheduler { get; }

    /// <summary>
    /// Wait Pile-up Warning bar (#10153): Warning when one wait type held at least this many active requests in every
    /// collection of the window. Default <see cref="WaitPileupEvaluator.DefaultWarningRequests"/>. Both stores apply
    /// <see cref="WaitPileupEvaluator.ClampBars"/> on read. Required, like <see cref="WaitPileupEnabled"/>.
    /// </summary>
    int WaitPileupWarningRequests { get; }

    /// <summary>
    /// Wait Pile-up Critical bar (#10153). Shipped default <see cref="WaitPileupEvaluator.DefaultCriticalRequests"/> (20). Never below the Warning bar.
    /// </summary>
    int WaitPileupCriticalRequests { get; }

    /// <summary>
    /// Wait Pile-up window (#10153): how many minutes of collections the pile-up has to last. Shipped default
    /// <see cref="WaitPileupEvaluator.DefaultWindowMinutes"/> (5), clamped by <see cref="WaitPileupEvaluator.ClampWindow"/>.
    /// </summary>
    int WaitPileupWindowMinutes { get; }

    /// <summary>
    /// Client Timeouts Warning floor (#5640, #5736): Warning when attentions (client cancels and timeouts) per minute,
    /// averaged over the covered span, are at/above max(this floor, <see cref="ClientTimeoutsWarningMultiple"/> x the
    /// server's baseline). Default <see cref="AttentionEvaluator.DefaultWarningPerMinute"/>. Both stores apply
    /// <see cref="AttentionEvaluator.ClampBars"/> on read: at least 1, never above the Critical floor.
    /// </summary>
    int ClientTimeoutsWarningPerMinute { get; }

    /// <summary>
    /// Client Timeouts Critical floor (#5640, #5736): Critical when the rate is at/above max(this floor,
    /// <see cref="ClientTimeoutsCriticalMultiple"/> x the server's baseline). Default
    /// <see cref="AttentionEvaluator.DefaultCriticalPerMinute"/>. Never below the Warning floor.
    /// </summary>
    int ClientTimeoutsCriticalPerMinute { get; }

    /// <summary>Client Timeouts Warning multiple (#5736): the Warning bar is at least this many times the server's own baseline (the p99.9 of its
    /// 3-minute average attention rate over the last 7 days). Shipped default <see cref="AttentionBaselineMath.DefaultWarningMultiple"/> (3).
    /// At least 1, and never above the Critical multiple.</summary>
    int ClientTimeoutsWarningMultiple { get; }

    /// <summary>Client Timeouts Critical multiple (#5736): the Critical bar is at least this many times the baseline. Shipped default
    /// <see cref="AttentionBaselineMath.DefaultCriticalMultiple"/> (10). Never below the Warning multiple.</summary>
    int ClientTimeoutsCriticalMultiple { get; }

    /// <summary>Fire when a query's elapsed time is at/above this many minutes.</summary>
    int LongRunningQueryThresholdMinutes { get; }

    /* The long-running-query read shape the engine forwards to
       IAlertReadAdapter.GetLongRunningQueriesAsync — Lite exposes all six as real settings
       (App.AlertLongRunningQueryMaxResults + the five opt-out noise filters), so they belong on
       the engine surface for Lite to forward later. Lite/Darling defaults: 5 / all true. */

    /// <summary>Row cap for the long-running-query read (Lite clamps 1–1000; default 5).</summary>
    int LongRunningQueryMaxResults { get; }

    /// <summary>Exclude sessions waiting on SP_SERVER_DIAGNOSTICS (default true).</summary>
    bool LongRunningQueryExcludeSpServerDiagnostics { get; }

    /// <summary>Exclude WAITFOR / BROKER_RECEIVE_WAITFOR sessions (default true).</summary>
    bool LongRunningQueryExcludeWaitFor { get; }

    /// <summary>Exclude backups (default true): requests whose command or statement is BACKUP or RESTORE, and the BACKUPTHREAD and BACKUPIO waits.</summary>
    bool LongRunningQueryExcludeBackups { get; }

    /// <summary>Exclude XE_LIVE_TARGET_TVF sessions (default true).</summary>
    bool LongRunningQueryExcludeMiscWaits { get; }

    /// <summary>Exclude CDC capture sessions (default true).</summary>
    bool LongRunningQueryExcludeCdc { get; }

    /// <summary>
    /// <c>program_name</c> prefixes whose sessions the Long-Running Query alert does not evaluate (#3653 A5), for
    /// permanent background requests that no duration threshold or persistence gate can separate from a runaway query.
    /// Case-insensitive prefix match, no wildcards. See <see cref="LongRunningQueryExclusions"/> for why it is applied in
    /// the read ahead of the row cap. Unlike a mute rule, an excluded session never reaches the decision, is not
    /// fingerprinted and does not hold an incident open.
    ///
    /// <para>Seeded default (<see cref="LongRunningQueryExclusions.DefaultProgramNamePrefixes"/>):
    /// <c>SQLAgent - TSQL JobStep</c>, excluded by prefix because the rest of the value is the job id. The seed is a
    /// default an operator may clear, and an empty list excludes nothing on this arm. A host whose settings store lacks
    /// the key reads the seed. The application's admin login is not excluded by default, because it carries real ad-hoc
    /// long-runners (see <see cref="LongRunningQueryExcludedLogins"/>).</para>
    /// </summary>
    IReadOnlyList<string> LongRunningQueryExcludedProgramNamePrefixes { get; }

    /// <summary>
    /// Exact <c>login_name</c> values whose sessions the Long-Running Query alert does not evaluate (#3653 A5), for
    /// service principals whose <c>program_name</c> is a generic driver string. Case-insensitive, whole value (a prefix
    /// would let <c>svc</c> swallow <c>svc_owner</c>). A session is excluded when either arm matches, and counted once.
    ///
    /// <para>Seeded default (<see cref="LongRunningQueryExclusions.DefaultLogins"/>): <c>NT AUTHORITY\SYSTEM</c> and
    /// <c>NT AUTHORITY\NETWORK SERVICE</c>, the permanent multi-day background sessions (CDC-capture shaped). An operator
    /// clearing the list excludes nothing by login.</para>
    /// </summary>
    IReadOnlyList<string> LongRunningQueryExcludedLogins { get; }

    /// <summary>Fire when tempdb reserved space is at/above this % of total.</summary>
    int TempDbSpaceThresholdPercent { get; }

    /// <summary>Fire when the tempdb log is at/above this % used (#8881). 80 by default.</summary>
    int TempDbLogSpaceThresholdPercent => 80;

    /// <summary>Fire when a volume's free space is below this % (0 disables the percent dimension).</summary>
    int LowDiskThresholdPercent { get; }

    /// <summary>Fire when a volume's free space is below this many GB (0 disables the GB dimension).</summary>
    int LowDiskThresholdGb { get; }

    /// <summary>
    /// The low-disk Critical severity tier's percent floor (#1136, #2107): free space at/below this % grades the Volume
    /// Free Space alert Critical instead of Warning.
    /// </summary>
    int DiskCriticalFreePercent { get; }

    /// <summary>The critical tier's GB floor — at/below this many GB free is CRITICAL on any
    /// volume, OR-ed with the percent floor exactly as before (#1136/#2107).</summary>
    int DiskCriticalFreeGb { get; }

    /// <summary>
    /// The store self-monitoring warning percent (#2107): the monitor's own store volume warns below this % free. Lite
    /// has no headless store volume and returns the shipped default, so the two apps' settings objects stay one shape.
    /// </summary>
    int SelfDiskFreeWarnPercent { get; }

    /// <summary>
    /// The store warning's GB floor (#3528): the percent above also requires free space below this many GB before Store
    /// Disk Pressure fires, so a large volume at a low percent never pages Critical. 0 removes the floor. An AND, unlike
    /// the target-volume pair's OR, where the GB dimension adds fires. On the engine surface for the reason its percent
    /// sibling is.
    /// </summary>
    int SelfDiskFreeWarnGb { get; }

    /// <summary>How long collection may go quiet before Collection Stopped / Agent Not Running
    /// fire (#2107; was a compile-time 30 minutes). Lite returns the default.</summary>
    int CollectionStaleMinutes { get; }

    /// <summary>The Collection Stopped fast path — this many consecutive failures with zero
    /// successes fires without waiting out the staleness window (#2107). Lite returns the default.</summary>
    int CollectionFailureThreshold { get; }

    /// <summary>
    /// Fire when an ADR database's persistent version store reaches this % of the database's data files (#1984). A
    /// percent, because a shipped absolute size is workload-specific and would page half a fleet. Microsoft's
    /// troubleshooting guide reads "close to 50% of the database size" as large. 0 disables the check, since percent is
    /// the alert's only trigger.
    /// </summary>
    int PvsThresholdPercent { get; }

    /// <summary>
    /// A breach also requires the PVS to be at least this many GB (#1984). An AND, unlike the low-disk pair's OR, so a
    /// 10 MB database at 60% does not page. 0 removes the floor.
    /// </summary>
    int PvsFloorGb { get; }

    /// <summary>
    /// The rise gate: a file growing at least this many MB PER HOUR, averaged over
    /// <see cref="FileGrowthLookbackMinutes"/> (#2349, unit fixed by #3539 A8c). Primary rather than the level, for
    /// #2157's reason: a level alone re-pages every cooldown about a size that has been true for a week.
    ///
    /// <para>A rate, not an in-window delta. The name keeps its <c>Mb</c> suffix because the stored column
    /// (<c>config_alert_settings.file_growth_rise_mb</c>) and the MCP key (<c>file_growth.rise_mb</c>) keep theirs. The
    /// unit is stated where the number is shown, with <see cref="AlertContextBuilders.FileGrowthRiseUnit"/>. Compared
    /// through <see cref="AlertContextBuilders.FileGrowthRiseBarMb"/>, which scales it to the window.</para>
    /// </summary>
    int FileGrowthRiseMb { get; }

    /// <summary>
    /// The level gate: a file occupying at least this share of its volume (#2349). Self-scaling, so one global setting
    /// works across servers of very different sizes, where an absolute MB threshold cannot.
    /// </summary>
    int FileGrowthVolumePercent { get; }

    /// <summary>The window the rise rate is averaged over (#2349, #3539 A8c). It does not rescale the per-hour threshold.
    /// The span the samples cover inside it is measured, so a gap in collection cannot make a slow rise look fast.
    /// Growth observed over less than the window is held to the whole window's bar.</summary>
    int FileGrowthLookbackMinutes { get; }

    /// <summary>Fire when a running job exceeds this multiple of its historical average duration.</summary>
    int LongRunningJobMultiplier { get; }

    /// <summary>#10165: also fire when a running job has run at least this many minutes and has at least one successful run in the last 30 days
    /// (an average above zero), whatever its multiple of its average. 0 turns the limit off. A job with no successful history, such as a polling
    /// loop that never ends, is never caught by it.</summary>
    int LongRunningJobMaxMinutes { get; }

    /// <summary>How many minutes back to look for failed Agent job runs.</summary>
    int FailedJobLookbackMinutes { get; }

    /// <summary>Minimum minutes between repeated notifications for the same alert condition.</summary>
    int CooldownMinutes { get; }

    /// <summary>
    /// Databases excluded from database-scoped alert evaluation (blocking/deadlock/long-running-query
    /// rows in these databases don't count toward thresholds). Compared case-insensitively.
    /// </summary>
    IReadOnlyList<string> ExcludedDatabases { get; }

    /// <summary>
    /// Mount points the Volume Free Space alert ignores (#6098), fleet-wide. Matched by <see cref="VolumeExclusions"/>:
    /// the whole mount point, case-insensitive, a trailing <c>\</c> or <c>/</c> on either side ignored. Empty by default.
    /// </summary>
    IReadOnlyList<string> ExcludedVolumes { get; }

    /// <summary>Which CPU value the engine compares against <see cref="CpuThresholdPercent"/>.</summary>
    CpuAlertMode CpuAlertMode { get; }
}
