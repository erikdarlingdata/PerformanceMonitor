/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Darling's settings adapter for the Phase-5 shared alert engine: implements BOTH the engine
/// threshold surface (<see cref="IAlertEngineSettings"/>) and the delivery surface
/// (<see cref="IAlertSettings"/>, consumed by the shared <c>EmailSendCore</c>/
/// <c>WebhookAlertService</c>) over one <see cref="DarlingConfig"/> — the Darling twin of Lite's
/// <c>AppAlertSettings</c>. Pass-through reads (the config object is held by reference, so a
/// future config-reload feature is reflected immediately); the few clamps mirror the ones Lite
/// applies at settings-load time (cooldowns 1–120, failed-job lookback 1–1440, low-disk % 0–100,
/// low-disk GB ≥ 0). SMTP is "enabled" when host + from + to are all configured and a webhook
/// channel when its URL is set — no speculative enable flags.
/// </summary>
public sealed class DarlingAlertSettings : IAlertEngineSettings, IAlertSettings
{
    private readonly DarlingConfig _config;
    private readonly IPasswordKeyRing? _ring;
    private readonly ILogger? _logger;
    private readonly object _openedLock = new();
    private string? _openedSignature;
    private OpenedWebhooks? _opened;
    private HashSet<string> _reportedFailures = new(StringComparer.Ordinal);

    /// <summary>The opened values a delivery snapshot is frozen on (#5366); null on the live settings.</summary>
    private readonly OpenedWebhooks? _pinned;

    public DarlingAlertSettings(DarlingConfig config, ILogger? logger = null, IPasswordKeyRing? ring = null)
    {
        _config = config ?? throw new ArgumentNullException(nameof(config));
        _logger = logger;
        _ring = ring;
    }

    /// <summary>A snapshot: this settings object with its opened webhook values frozen at <paramref name="pinned"/>.</summary>
    private DarlingAlertSettings(DarlingAlertSettings live, OpenedWebhooks pinned)
        : this(live._config, live._logger, live._ring)
    {
        _pinned = pinned;
    }

    /// <summary>One frozen view of the webhook settings for one delivery (#5366): the URLs, headers, body template,
    /// region flag, proxies and routes all come from one opening of the saved values, so a change saved while the delivery
    /// is in flight does not move a later channel of that delivery. The rest of the settings read live, as before.</summary>
    IAlertSettings IAlertSettings.SnapshotForDelivery() => new DarlingAlertSettings(this, Opened);

    /// <summary>
    /// The webhook settings and routes with their sealed values opened (#5366). Opened on the first read and again only
    /// when a stored value, a route or the password key's state changes, so a sealed value is not opened for every read.
    /// A value that will not open turns its channel off and is reported once per change.
    /// </summary>
    private OpenedWebhooks Opened
    {
        get
        {
            if (_pinned is not null)
            {
                return _pinned;
            }

            var ring = _ring ?? DarlingPasswordKey.Current;
            var webhooks = _config.Webhooks;
            var routes = _config.NotificationRoutes;
            var signature = DarlingWebhookSecrets.Signature(webhooks, routes, ring.Status);
            lock (_openedLock)
            {
                if (_opened is not null && string.Equals(_openedSignature, signature, StringComparison.Ordinal))
                {
                    return _opened;
                }

                var opened = DarlingWebhookSecrets.Open(webhooks, routes, ring);
                var now = new HashSet<string>(StringComparer.Ordinal);
                foreach (var failure in opened.Failures)
                {
                    now.Add(failure.Text);
                    if (!_reportedFailures.Contains(failure.Text))
                    {
                        _logger?.LogError("{Failure}", failure.Text);
                    }
                }

                foreach (var warning in opened.Warnings)
                {
                    now.Add(warning);
                    if (!_reportedFailures.Contains(warning))
                    {
                        _logger?.LogWarning("{Warning}", warning);
                    }
                }

                _reportedFailures = now;
                _opened = opened;
                _openedSignature = signature;
                return opened;
            }
        }
    }

    /// <summary>The health text of each webhook channel whose saved value will not open, one entry per value. Empty when
    /// every saved value opens or is not sealed.</summary>
    public IReadOnlyList<string> WebhookChannelProblems
    {
        get
        {
            var texts = new List<string>();
            foreach (var failure in Opened.Failures)
            {
                texts.Add(failure.Text);
            }

            texts.AddRange(Opened.Warnings);
            return texts;
        }
    }

    /* ---------------- IAlertEngineSettings (thresholds) ---------------- */

    public bool AlertsEnabled => _config.Alerts.Enabled;

    public bool CpuEnabled => _config.Alerts.CpuEnabled;
    public bool BlockingEnabled => _config.Alerts.BlockingEnabled;
    public bool DeadlockEnabled => _config.Alerts.DeadlockEnabled;
    public bool PoisonWaitEnabled => _config.Alerts.PoisonWaitEnabled;
    public bool RunnableQueueEnabled => _config.Alerts.RunnableQueueEnabled;
    public bool ClientTimeoutsEnabled => _config.Alerts.ClientTimeoutsEnabled;
    public bool LongRunningQueryEnabled => _config.Alerts.LongRunningQueryEnabled;
    public bool TempDbSpaceEnabled => _config.Alerts.TempDbSpaceEnabled;
    public bool TempDbLogSpaceEnabled => _config.Alerts.TempDbLogSpaceEnabled;
    public bool TempDbGrowthFitEnabled => _config.Alerts.TempDbGrowthFitEnabled;
    public bool LowDiskEnabled => _config.Alerts.LowDiskEnabled;
    public bool LongRunningJobEnabled => _config.Alerts.LongRunningJobEnabled;
    public bool FailedJobEnabled => _config.Alerts.FailedJobEnabled;
    public bool PvsEnabled => _config.Alerts.PvsEnabled;
    public bool DatabaseStateEnabled => _config.Alerts.DatabaseStateEnabled;

    /* #2157: ON with no store column yet — see AppAlertEngineSettings for the reasoning, including why a
       darling.json-only flag would not survive a store reload (ApplyToConfig swaps Alerts wholesale). */
    public bool ForcePlanFailureEnabled => true;

    /* #8884: on by default, switched off in the store (V271 columns) or in darling.json, which seeds a fresh store. */
    public bool InstanceRestartedEnabled => _config.Alerts.InstanceRestartedEnabled;
    public bool MemoryDumpsEnabled => _config.Alerts.MemoryDumpsEnabled;

    /* #8890: off by default, switched on in the store (V328 column) or in darling.json, which seeds a fresh store. */
    public bool SevereErrorEnabled => _config.Alerts.SevereErrorEnabled;

    /* #10153: off by default, switched on in the store (V342 columns) or in darling.json, which seeds a fresh store. The bars are read as the
       engine uses them (Warning at least 1, Critical never below Warning) and the window clamped to its bounds. */
    public bool WaitPileupEnabled => _config.Alerts.WaitPileupEnabled;
    public int WaitPileupWarningRequests =>
        WaitPileupEvaluator.ClampBars(_config.Alerts.WaitPileupWarningRequests, _config.Alerts.WaitPileupCriticalRequests).Warning;
    public int WaitPileupCriticalRequests =>
        WaitPileupEvaluator.ClampBars(_config.Alerts.WaitPileupWarningRequests, _config.Alerts.WaitPileupCriticalRequests).Critical;
    public int WaitPileupWindowMinutes => WaitPileupEvaluator.ClampWindow(_config.Alerts.WaitPileupWindowMinutes);

    public int CpuThresholdPercent => _config.Alerts.CpuThresholdPercent;

    /// <summary>#3528: floored at the same named constant as its PostgreSQL twin below, for the identical
    /// reason — a store row hand-edited to 0 makes the gate's <c>count &gt;= threshold</c> test true for a
    /// count of zero and fires on a server with no blocking. The floor is also the
    /// <c>update_alert_settings</c> lower write bound and the Settings window's save gate, so no value any
    /// writer accepts is a value this clamp then rewrites.</summary>
    public int BlockingCountThreshold => Math.Max(
        PostgresAlertEvaluator.CountThresholdFloor,
        _config.Alerts.BlockingCountThreshold);

    /* #1839: floored at 0 (= off) so a negative in darling.json or the store can't make the
       "is it above threshold" test true for every snapshot. */
    public int BlockingWaitSecondsThreshold => Math.Max(0, _config.Alerts.BlockingWaitSecondsThreshold);

    /// <summary>#3528: floored like <see cref="BlockingCountThreshold"/> above and
    /// <see cref="PgDeadlockCountThreshold"/> below — the constant lives on
    /// <see cref="PostgresAlertEvaluator"/> only by birthplace; the failure it closes is engine-neutral.</summary>
    public int DeadlockCountThreshold => Math.Max(
        PostgresAlertEvaluator.CountThresholdFloor,
        _config.Alerts.DeadlockCountThreshold);
    /* #3539 A4: pass-through of a knob the engine no longer reads — see the interface member's doc. */
    public int PoisonWaitThresholdMs => _config.Alerts.PoisonWaitThresholdMs;
    /* #5641: the pair as the engine reads it - Warning at least 1, Critical never below Warning. The MCP write bound
       is the same floor, so update_alert_settings cannot accept a value this clamp then rewrites. */
    public int RunnableQueueWarningPerScheduler =>
        RunnableQueueEvaluator.ClampBars(_config.Alerts.RunnableQueueWarningPerScheduler, _config.Alerts.RunnableQueueCriticalPerScheduler).Warning;
    public int RunnableQueueCriticalPerScheduler =>
        RunnableQueueEvaluator.ClampBars(_config.Alerts.RunnableQueueWarningPerScheduler, _config.Alerts.RunnableQueueCriticalPerScheduler).Critical;
    /* #5640: the Client Timeouts pair as the engine reads it - Warning at least 1, Critical never below Warning. */
    public int ClientTimeoutsWarningPerMinute =>
        AttentionEvaluator.ClampBars(_config.Alerts.ClientTimeoutsWarningPerMinute, _config.Alerts.ClientTimeoutsCriticalPerMinute).Warning;
    public int ClientTimeoutsCriticalPerMinute =>
        AttentionEvaluator.ClampBars(_config.Alerts.ClientTimeoutsWarningPerMinute, _config.Alerts.ClientTimeoutsCriticalPerMinute).Critical;
    /* #5736: the two multiples of the relative bars, clamped the way the floors are (each at least 1, Critical never below Warning). */
    public int ClientTimeoutsWarningMultiple =>
        AttentionBaselineMath.ClampMultiples(_config.Alerts.ClientTimeoutsWarningMultiple, _config.Alerts.ClientTimeoutsCriticalMultiple).Warning;
    public int ClientTimeoutsCriticalMultiple =>
        AttentionBaselineMath.ClampMultiples(_config.Alerts.ClientTimeoutsWarningMultiple, _config.Alerts.ClientTimeoutsCriticalMultiple).Critical;
    /// <summary>#6875: the Identity Capacity alert's switch. Off by default; not on <see cref="IAlertEngineSettings"/> because Lite has no such alert.</summary>
    public bool IdentityCapacityEnabled => _config.Alerts.IdentityCapacityEnabled;
    /// <summary>#6875: the warning bar, 1 to 100 percent used. The critical bar below never falls under it.</summary>
    public int IdentityCapacityWarningPercent => Math.Clamp(_config.Alerts.IdentityCapacityWarningPercent, 1, 100);
    public int IdentityCapacityCriticalPercent => Math.Clamp(_config.Alerts.IdentityCapacityCriticalPercent, IdentityCapacityWarningPercent, 100);
    /// <summary>#1119: the Report Failure alert's switch. Off by default; not on <see cref="IAlertEngineSettings"/> because Lite has no such alert.</summary>
    public bool ReportFailureEnabled => _config.Alerts.ReportFailureEnabled;
    /// <summary>#1119: the lookback, 1 to 1440 minutes.</summary>
    public int ReportFailureLookbackMinutes => ReportFailureAlert.ClampLookback(_config.Alerts.ReportFailureLookbackMinutes);
    /// <summary>#7041: the Daily Health Report's switch. Off by default; not on <see cref="IAlertEngineSettings"/> because Lite has no such report.</summary>
    public bool DailyReportEnabled => _config.Alerts.DailyReportEnabled;
    /// <summary>#7041: the local time of day the report goes out, in <see cref="DailyReportTimeZone"/>. An unparseable stored value reads as the shipped 07:00.</summary>
    public TimeOnly DailyReportSendAt => Reports.DailyHealthReportSettings.ResolveSendAt(_config.Alerts.DailyReportSendAt);
    /// <summary>#7041: the zone the report is scheduled in: the configured IANA id, or the service host's local zone when unset or unknown to the host.</summary>
    public TimeZoneInfo DailyReportTimeZone => Reports.DailyHealthReportSettings.ResolveZone(_config.Alerts.DailyReportTimeZone);
    /// <summary>#7041: the report's title; the shipped "Daily Health Report" when unset.</summary>
    public string DailyReportTitle => Reports.DailyHealthReportSettings.ResolveTitle(_config.Alerts.DailyReportTitle);
    /// <summary>#6874: the Agent Alert Gaps alert's switch. Off by default; not on <see cref="IAlertEngineSettings"/> because Lite has no such alert.</summary>
    public bool AgentAlertGapsEnabled => _config.Alerts.AgentAlertGapsEnabled;
    /// <summary>#6873: the three database protection alerts' switches. Off by default; not on <see cref="IAlertEngineSettings"/> because Lite has no such alerts.</summary>
    public bool BackupOverdueEnabled => _config.Alerts.BackupOverdueEnabled;
    public bool LogBackupOverdueEnabled => _config.Alerts.LogBackupOverdueEnabled;
    public bool CheckDbOverdueEnabled => _config.Alerts.CheckDbOverdueEnabled;
    /// <summary>#7611: the three overdue ages. The bounds are <c>DarlingThresholdKeys</c>' (a full backup 1 to 1440 hours, a log backup 1 to 86400 minutes, CHECKDB 1 to 8760 hours),
    /// so a hand-edited file cannot give the judgment a zero or a negative age.</summary>
    public int BackupOverdueThresholdHours => DatabaseProtectionThresholdSettings.Clamp(_config.Alerts.BackupOverdueThresholdHours, DatabaseProtectionThresholdSettings.BackupHoursKey);
    public int LogBackupOverdueThresholdMinutes => DatabaseProtectionThresholdSettings.Clamp(_config.Alerts.LogBackupOverdueThresholdMinutes, DatabaseProtectionThresholdSettings.LogBackupMinutesKey);
    public int CheckDbOverdueThresholdHours => DatabaseProtectionThresholdSettings.Clamp(_config.Alerts.CheckDbOverdueThresholdHours, DatabaseProtectionThresholdSettings.CheckDbHoursKey);
    public int LongRunningQueryThresholdMinutes => _config.Alerts.LongRunningQueryThresholdMinutes;
    public int TempDbSpaceThresholdPercent => _config.Alerts.TempDbSpaceThresholdPercent;
    public int TempDbLogSpaceThresholdPercent => Math.Clamp(_config.Alerts.TempDbLogSpaceThresholdPercent, 1, 100);
    public int LowDiskThresholdPercent => Math.Clamp(_config.Alerts.LowDiskThresholdPercent, 0, 100);
    public int LowDiskThresholdGb => Math.Max(0, _config.Alerts.LowDiskThresholdGb);

    /* #2107: the previously-hardcoded thresholds, clamped on read like their siblings so a
       hand-edited store value can't drive a nonsense threshold. The critical floors keep low-disk's
       0-100 percent clamp and 0-floor GB shape; the staleness window and failure fast-path get
       floors that keep the self-alerts meaningful (a 0-minute window would fire on every sweep). */
    public int DiskCriticalFreePercent => Math.Clamp(_config.Alerts.DiskCriticalFreePercent, 0, 100);
    public int DiskCriticalFreeGb => Math.Max(0, _config.Alerts.DiskCriticalFreeGb);
    public int SelfDiskFreeWarnPercent => Math.Clamp(_config.Alerts.SelfDiskFreeWarnPercent, 0, 100);

    /// <summary>#3528: the store warning's GB floor — Store Disk Pressure fires only when the percent above
    /// is breached AND free space is below this many GB, so a large volume at a low percent (400 GB free on
    /// a 4 TB store) stops paging CRITICAL. Zero removes the floor (the percent-only pre-#3528 condition);
    /// the 0-floor GB shape is <see cref="PvsFloorGb"/>'s, whose AND-qualifier composition this mirrors.</summary>
    public int SelfDiskFreeWarnGb => Math.Max(0, _config.Alerts.SelfDiskFreeWarnGb);

    /// <summary>#9000: the Store Growth alert's switch and its two daily growth floors in GB, clamped on read like Store Disk Pressure's floor
    /// (0 removes a floor).</summary>
    public bool SelfStoreGrowthEnabled => _config.Alerts.SelfStoreGrowthEnabled;
    public int SelfStoreGrowthFloorGb => Math.Max(0, _config.Alerts.SelfStoreGrowthFloorGb);
    public int SelfStoreGrowthObjectFloorGb => Math.Max(0, _config.Alerts.SelfStoreGrowthObjectFloorGb);
    public int CollectionStaleMinutes => Math.Clamp(_config.Alerts.CollectionStaleMinutes, 5, 1440);

    /// <summary>#2136: the Store Job Over Cadence warning percent. Clamped [5, 100].
    ///
    /// <para><b>The ceiling is structural.</b> At 100 the Warning tier merges into the fixed Critical tier,
    /// so higher values would only disable the warning silently.</para>
    ///
    /// <para><b>The floor is 5 because the distribution is bimodal, NOT because the worst job runs ~7% of
    /// cadence</b> — #2136 said the latter and it is measurably wrong (#3060). Measured over
    /// <c>collect.store_metrics</c>' <c>object_kind = 'background_job'</c> series on both production
    /// 42-server stores: the store carrying the Query Store workload has p50 0.003%, p90 0.056%, p99 6.1%,
    /// p99.9 69.6% and a MAXIMUM of 369.5% of cadence over 48,030 readings (2026-08-17 to 2026-09-06); its
    /// sibling has p50 0.003%, p90 0.016%, p99 0.29% and a maximum of 62.6% over 64,646 readings
    /// (2026-08-09 to 2026-09-06). So the worst is 53x the figure #2136 cited, and the tail is owned almost
    /// entirely by the continuous-aggregate refresh family.</para>
    ///
    /// <para><b>Which changes the reasoning and not the number.</b> A floor exists to stop a setting that
    /// fires on the healthy body of the distribution, and 5 is still ~90x the 90th percentile and three
    /// orders of magnitude above the median — 1.1% of readings on the busier store reach it at all. Moving
    /// it buys nothing in either direction: only 73 of those 48,030 readings sit in [5, 7), so raising the
    /// floor to the old rationale's own number would change almost no outcome, and lowering it would admit
    /// settings that fire on compression policies doing ordinary work. Left at 5 deliberately — an
    /// operator-facing knob's bound is not something to move as a side effect of correcting the sentence
    /// that justified it.</para></summary>
    public int StoreJobCadenceWarnPercent => Math.Clamp(_config.Alerts.StoreJobCadenceWarnPercent, 5, 100);

    /// <summary>#3297 (V119): the Retention Held WARNING tier, clamped like its siblings so a hand-edited
    /// store value cannot drive a nonsense threshold. Both bounds are named constants shared with the MCP
    /// write bound, because a wider bound there would let <c>update_alert_settings</c> ACCEPT a value this
    /// clamp then rewrites — the "setting did not stick" failure the write-bound parity pins exist for. The
    /// floor's reasoning (it is the shipped default, so the knob raises and cannot lower) and the ceiling's
    /// live on the constants.</summary>
    public double RetentionHoldWarnRatio => Math.Clamp(
        _config.Alerts.RetentionHoldWarnRatio,
        TimescaleSupport.RetentionHoldRatioFloor,
        TimescaleSupport.RetentionHoldRatioCeiling);

    /// <summary>#3297 (V119): the Retention Held CRITICAL tier, clamped to the same bounds as its warning
    /// sibling and INDEPENDENTLY of it. Not floored at the warning ratio: a critical tier below the warning
    /// tier means every fire is Critical and the Warning tier is empty, which is a coherent reading of what
    /// an operator who set it there asked for — where a <c>Math.Max</c> here would silently use a number
    /// other than the one <c>get_alert_settings</c> reports back.</summary>
    public double RetentionHoldCriticalRatio => Math.Clamp(
        _config.Alerts.RetentionHoldCriticalRatio,
        TimescaleSupport.RetentionHoldRatioFloor,
        TimescaleSupport.RetentionHoldRatioCeiling);

    /// <summary>#3444 (V122): the PostgreSQL Deadlocks alert's rolling-window count threshold, floored so a
    /// store row hand-edited to 0 cannot make the gate's <c>count &gt;= threshold</c> test true for a count
    /// of zero and fire on a server with no deadlocks. Its SQL Server twin
    /// (<see cref="DeadlockCountThreshold"/>) floors at the same constant since #3528, so the two engines'
    /// gates are now the one shape. The floor is also the <c>update_alert_settings</c> lower write bound,
    /// so no value the write path accepts is a value this clamp then rewrites — the "setting did not stick"
    /// failure the write-bound parity pins exist for.</summary>
    public int PgDeadlockCountThreshold => Math.Max(
        PostgresAlertEvaluator.CountThresholdFloor,
        _config.Alerts.PgDeadlockCountThreshold);

    /// <summary>#3444 (V122): the PostgreSQL Blocking alert's rolling-window distinct-root-blocker count
    /// threshold, floored on read for the same reason as its deadlock sibling above.</summary>
    public int PgBlockingCountThreshold => Math.Max(
        PostgresAlertEvaluator.CountThresholdFloor,
        _config.Alerts.PgBlockingCountThreshold);

    /// <summary>#3368 (V120): the deadlock health band's tiers as ONE value, because they are only ever read
    /// together and a caller handed two doubles can drop one.
    ///
    /// <para>The clamp lives on <see cref="PerformanceMonitor.Common.DeadlockRateThresholds"/> rather than
    /// here, unlike every neighbour on this class, and that is deliberate: the band is in
    /// <c>PerformanceMonitor.Common</c> and both cards construct the value — so a clamp here would leave the
    /// viewer's card reading raw store values while the service's read clamped ones. The MCP write bound
    /// names the same two constants, so <c>update_alert_settings</c> cannot ACCEPT a value the clamp then
    /// rewrites.</para></summary>
    public DeadlockRateThresholds DeadlockRateThresholds => new(
        _config.Alerts.DeadlockWarnPerHour,
        _config.Alerts.DeadlockCriticalPerHour);

    public int CollectionFailureThreshold => Math.Clamp(_config.Alerts.CollectionFailureThreshold, 1, 1000);

    /* #1984: percent clamped like low-disk's (0 = off); the GB floor merely floored at 0 — unlike
       the percent it has no meaningful upper bound. */
    public int PvsThresholdPercent => Math.Clamp(_config.Alerts.PvsThresholdPercent, 0, 100);
    public int PvsFloorGb => Math.Max(0, _config.Alerts.PvsFloorGb);

    /* #2349: the file-growth gates. Clamped the same way the neighbours are -- a negative threshold would
       make the comparison always true, which for a gate whose whole job is to be quiet until something moves
       is the worst possible default. A ZERO is meaningful here rather than nonsense: it disables that one
       gate, so an operator can run rise-only or level-only without a second switch. The rise is MB per HOUR
       averaged over the lookback (#3539 A8c); the clamp does not care about the unit, the builder does. */
    public bool FileGrowthEnabled => _config.Alerts.FileGrowthEnabled;
    public int FileGrowthRiseMb => Math.Max(0, _config.Alerts.FileGrowthRiseMb);
    public int FileGrowthVolumePercent => Math.Clamp(_config.Alerts.FileGrowthVolumePercent, 0, 100);
    public int FileGrowthLookbackMinutes => Math.Clamp(_config.Alerts.FileGrowthLookbackMinutes, 5, 1440);
    public int LongRunningJobMultiplier => _config.Alerts.LongRunningJobMultiplier;
    /* #10165: clamped like Lite, because the read multiplies this by 60 as an int4 and a value past 35,791,394 would fail it on every sweep. */
    public int LongRunningJobMaxMinutes => Math.Clamp(_config.Alerts.LongRunningJobMaxMinutes, 0, 10080);
    public int FailedJobLookbackMinutes => Math.Clamp(_config.Alerts.FailedJobLookbackMinutes, 1, 1440);
    public int CooldownMinutes => Math.Clamp(_config.Alerts.CooldownMinutes, 1, 120);

    public IReadOnlyList<string> ExcludedDatabases => _config.Alerts.ExcludedDatabases;

    /* #6098: the Volume Free Space alert's fleet-wide excluded mount points, by reference like ExcludedDatabases so
       the store's value (loaded over the file's) is what the engine reads. */
    public IReadOnlyList<string> ExcludedVolumes => _config.Alerts.ExcludedVolumes;

    /// <summary>
    /// The GLOBAL deadlock/blocking delivery mode (#1141), read live through the by-reference config seam so a
    /// store reload reflects immediately. The deliverer resolves a per-server override against this via the
    /// shared <c>AlertDeliveryModeResolver</c>. Not on the shared IAlertSettings surface — it is Darling's
    /// delivery concern, consumed by <see cref="DarlingAlertDeliverer"/> off the concrete type.
    /// </summary>
    public AlertNotificationMode DeliveryMode => _config.Alerts.DeliveryMode;

    /// <summary>Per-event mode's per-cycle incident cap before the "+N more" batch (#1141); clamped 1–100 like
    /// Lite/the viewer so a hand-edited store value can't drive an unbounded fan-out.</summary>
    public int PerEventMax => Math.Clamp(_config.Alerts.PerEventMax, 1, 100);

    /// <summary>
    /// Whether the Server-Unreachable / Server-Restored connect-edge alerts are delivered (V20), read live
    /// through the by-reference config seam. Not on the shared <see cref="IAlertEngineSettings"/> surface — the
    /// connect edge is not a sweep condition; it is Darling's own service-health concern, consumed by
    /// <see cref="DarlingSelfAlertEvaluator"/> off this concrete type (the DeliveryMode precedent). Default true.
    /// </summary>
    public bool NotifyConnectionChanges => _config.Alerts.NotifyConnectionChanges;

    /// <summary>#1659 opt-in (V33), read live like <see cref="NotifyConnectionChanges"/>: announce a server
    /// already down on its first-ever connect attempt. Default false.</summary>
    public bool NotifyConnectionDownAtStartup => _config.Alerts.NotifyConnectionDownAtStartup;

    /// <summary>#1659 opt-in (V33), read live: re-announce a standing outage every N minutes (0 = off).
    /// Clamped 0–1440 like the other store-fed numerics, so a hand-edited row can't drive a per-sweep spam
    /// loop or a never-fires interval.</summary>
    public int ConnectionRefireMinutes => Math.Clamp(_config.Alerts.ConnectionRefireMinutes, 0, 1440);

    /// <summary>#991 master switch (V35), read live like <see cref="NotifyConnectionChanges"/>: whether the
    /// Availability Group alert family evaluates and delivers at all. Default true.</summary>
    public bool NotifyAgHealth => _config.Alerts.NotifyAgHealth;

    /// <summary>#991 (V35), read live: the "AG Sync Fell Behind" lag trigger in seconds (0 = off). Clamped
    /// 0–86400 (one day) like the other store-fed numerics, so a hand-edited row can neither fire on every
    /// sweep for a negative value nor set a window so wide the alert can never fire.</summary>
    public int AgLagAlertSeconds => Math.Clamp(_config.Alerts.AgLagAlertSeconds, 0, 86400);

    /// <summary>#991 (V35), read live: the "AG Sync Fell Behind" redo-queue trigger in KB (0 = off). Clamped
    /// 0–1073741824 (1 TB expressed in KB) — above that the threshold is larger than any real redo queue, so
    /// it is indistinguishable from off, and a negative would fire on every healthy row.</summary>
    public long AgRedoQueueAlertKb => Math.Clamp(_config.Alerts.AgRedoQueueAlertKb, 0L, 1073741824L);

    /// <summary>#1696 (V37), read live: re-announce a still-disconnected AG replica every N minutes
    /// (0 = off). Clamped 0–1440 like the sibling connection re-fire, so a hand-edited row can drive
    /// neither a per-sweep spam loop nor a never-fires interval.</summary>
    public int AgDisconnectRefireMinutes => Math.Clamp(_config.Alerts.AgDisconnectRefireMinutes, 0, 1440);

    /// <summary>"sql" → SqlProcess; anything else (incl. Lite's default "total") → TotalServer.</summary>
    public CpuAlertMode CpuAlertMode =>
        string.Equals(_config.Alerts.CpuMode, "sql", StringComparison.OrdinalIgnoreCase)
            ? CpuAlertMode.SqlProcess
            : CpuAlertMode.TotalServer;

    /* The long-running-query read shape — control-plane knobs since V20, read live through the by-reference
       config seam so a store reload reflects immediately (the read adapter re-clamps max results 1–1000). The
       shipped defaults still match Lite's App.* (5 rows, every filter on), so an un-customized store is
       unchanged from the previously-hardcoded behavior. */
    public int LongRunningQueryMaxResults => _config.Alerts.LongRunningQueryMaxResults;
    public bool LongRunningQueryExcludeSpServerDiagnostics => _config.Alerts.LongRunningQueryExcludeSpServerDiagnostics;
    public bool LongRunningQueryExcludeWaitFor => _config.Alerts.LongRunningQueryExcludeWaitFor;
    public bool LongRunningQueryExcludeBackups => _config.Alerts.LongRunningQueryExcludeBackups;
    public bool LongRunningQueryExcludeMiscWaits => _config.Alerts.LongRunningQueryExcludeMiscWaits;
    public bool LongRunningQueryExcludeCdc => _config.Alerts.LongRunningQueryExcludeCdc;
    /* #3653 (A5, Q5): the opt-out knob's two lists, by reference like ExcludedDatabases so the store's
       hot-reload (ApplyToConfig swaps config.Alerts) reaches the engine on its next sweep. Two text[] columns
       on config_alert_settings (long_running_query_excluded_program_name_prefixes / _logins, V135), read and
       seeded by StoreConfigProvider like every appended knob — a column selected but not read there would
       reset the knob on every worker start. The rung's DEFAULT and the AlertsConfig initialisers are the
       production read's seeds (the job-step program prefix; the two NT AUTHORITY logins), so a pre-rung row
       and a fresh darling.json both read as the same population Lite ships with; an operator clearing a list
       stores an empty array, which is honoured — present-and-empty excludes nothing on that arm. */
    public IReadOnlyList<string> LongRunningQueryExcludedProgramNamePrefixes => _config.Alerts.LongRunningQueryExcludedProgramNamePrefixes;
    public IReadOnlyList<string> LongRunningQueryExcludedLogins => _config.Alerts.LongRunningQueryExcludedLogins;

    /* ---------------- IAlertSettings (delivery) ---------------- */

    /* #4751: host + from only. The default recipient list is no longer part of "SMTP is set up": a notification
       route can name the recipients on its own, and the parent supplies only the host, the from address and the
       credentials. A firing that resolves to no recipients at all is skipped by EmailSendCore, not sent. */
    public bool SmtpEnabled =>
        !string.IsNullOrWhiteSpace(_config.Smtp.Host)
        && !string.IsNullOrWhiteSpace(_config.Smtp.From);

    public string SmtpServer => _config.Smtp.Host;
    public int SmtpPort => _config.Smtp.Port;
    public bool SmtpUseSsl => _config.Smtp.UseSsl;
    public string SmtpUsername => _config.Smtp.Username ?? "";
    public string SmtpFromAddress => _config.Smtp.From;
    public string SmtpRecipients => _config.Smtp.To;

    /// <summary>
    /// The SMTP password: smtp.encryptedPassword (a sealed value, or DPAPI on Windows; preferred) else smtp.password — a
    /// literal or an <c>env:</c>/<c>file:</c> reference (#1804), the only non-Windows email path; null
    /// when neither is set. Called inside EmailSendCore's send try/catch, so a decrypt/dereference
    /// failure surfaces as that alert's send_error rather than killing the sweep.
    /// </summary>
    public string? GetSmtpPassword()
    {
        var blob = _config.Smtp.EncryptedPassword;
        if (!string.IsNullOrWhiteSpace(blob))
        {
            /* #5366: a reference, then a sealed value (opened for this SMTP connection), then an old-format value on Windows
               when darling.json declares it or its pin still matches. Every refusal throws before anything is sent. */
            return DarlingSecrets.ResolveSmtpPassword(_config.Smtp);
        }

        var password = _config.Smtp.Password;
        if (string.IsNullOrWhiteSpace(password))
        {
            return null;
        }

        return DarlingSecretSource.Resolve(password, "smtp.password");
    }

    public int EmailCooldownMinutes => Math.Clamp(_config.Smtp.EmailCooldownMinutes, 1, 120);

    public bool TeamsWebhookEnabled => !string.IsNullOrWhiteSpace(Opened.Webhooks.TeamsUrl);
    public string TeamsWebhookUrl => Opened.Webhooks.TeamsUrl;
    public string TeamsProxyAddress => Opened.Webhooks.TeamsProxy;

    public bool SlackWebhookEnabled => !string.IsNullOrWhiteSpace(Opened.Webhooks.SlackUrl);
    public string SlackWebhookUrl => Opened.Webhooks.SlackUrl;
    public string SlackProxyAddress => Opened.Webhooks.SlackProxy;

    /// <summary>#7656: the opened Slack bot token, empty when none is set or the stored one would not open. Goes only into a bearer header.</summary>
    public string SlackBotToken => Opened.Webhooks.SlackBotToken;

    /// <summary>#7656: the opened Slack app-level token, empty when none is set or the stored one would not open.</summary>
    public string SlackAppToken => Opened.Webhooks.SlackAppToken;

    /* Generic webhook (#1506) — enabled by a non-empty URL, the same no-speculative-enable-flag derivation
       the sibling channels use. */
    public bool GenericWebhookEnabled => !string.IsNullOrWhiteSpace(Opened.Webhooks.GenericUrl);
    public string GenericWebhookUrl => Opened.Webhooks.GenericUrl;
    public string GenericWebhookHeadersJson => Opened.Webhooks.GenericHeaders;

    /* #5998: the settings row's generic URL's signing keys, opened. */
    public WebhookSigningKeys GenericWebhookSigning => Opened.Webhooks.GenericSigning ?? WebhookSigningKeys.None;
    public bool GenericSigningKeyUnreadable => System.Linq.Enumerable.Any(Opened.Failures, f => f.SigningKey);
    public string GenericWebhookBodyTemplate => Opened.Webhooks.GenericBodyTemplate;
    public string GenericWebhookProxyAddress => Opened.Webhooks.GenericProxy;

    /* PagerDuty webhook — enabled by a non-empty routing key, like the sibling channels. */
    public bool PagerDutyEnabled => !string.IsNullOrWhiteSpace(Opened.Webhooks.PagerDutyRoutingKey);
    public string PagerDutyRoutingKey => Opened.Webhooks.PagerDutyRoutingKey;
    public bool PagerDutyUseEuRegion => Opened.Webhooks.PagerDutyUseEuRegion;
    public string PagerDutyProxyAddress => Opened.Webhooks.PagerDutyProxy;
    /* V166: the store column (authoritative), so a Viewer save lands on the next firing without a restart. */
    public bool PagerDutyAutoResolve => Opened.Webhooks.PagerDutyAutoResolve;

    /// <summary>V187 (#5825): the per-channel "send resolutions" flags, read live from the store like the toggle above.
    /// The send path asks <see cref="NotificationRouteResolutions.SendsResolutions"/> with these and the route that
    /// carried the fire.</summary>
    public ResolutionChannelFlags ResolutionFlags => ResolutionChannelFlags.From(Opened.Webhooks, _config.Smtp);

    /// <summary>#3598 (V131): the sparse notification routes, read live through the by-reference config seam
    /// like every sibling — <c>StoreConfigProvider.ApplyToConfig</c> swaps the list on every beacon change,
    /// which the routes table's own trigger bumps, so a route authored in the Viewer lands on the next firing
    /// with no restart. Lite's adapter (<c>AppAlertSettings</c>) overrides the interface's empty default too, from its own
    /// DuckDB routes table (#5750); an adapter with no routes table resolves every firing to its parent channels.</summary>
    public IReadOnlyList<NotificationRoute> NotificationRoutes => Opened.Routes;

    /* Scheduled-analysis notifications (AN3): the shared AnalysisNotificationService's severity floor
       + per-finding re-notify cooldown. The severity floor is now a control-plane knob (config Stage
       1) read through the by-reference config seam — a store reload reflects it immediately; clamped
       0–2 like Lite/Dashboard. The re-notify cooldown stays Lite's hardcoded default (not a knob). */
    public double AnalysisNotifySeverity => Math.Clamp(_config.Analysis.NotifySeverity, 0.0, 2.0);
    /* #2107: was a hardcoded 360 while the shared engine accepts a clamped [30, 10080] value and
       Lite always passed a configured one through — the Darling parity gap gotqn called out. */
    public int AnalysisNotifyCooldownMinutes => Math.Clamp(_config.Alerts.AnalysisNotifyCooldownMinutes, 30, 10080);
    /// <summary>#3916: the analysis page cap per hold-back window IS the per-event cap — the same "how many
    /// separate messages before they batch" knob, so one operator setting governs both.</summary>
    public int AnalysisPageCap => PerEventMax;

    /// <summary>
    /// #3712: where an uncorroborated finding goes — resolved from the knob's TWO homes with <b>store non-NULL
    /// wins over file</b>: <c>config_alert_settings.analysis_uncorroborated_route</c> (V137, read into
    /// <see cref="AnalysisConfig.StoreUncorroboratedRoute"/>) when it holds a route, else darling.json's
    /// <c>analysis.uncorroboratedRoute</c> (<see cref="AnalysisConfig.UncorroboratedRoute"/>, carried across the
    /// store swap), else the shipped <c>digest</c>, which is the interface's default. Read live through the
    /// by-reference seam like every sibling, so the store's hot-reload (<c>ApplyToConfig</c> swaps
    /// <c>config.Analysis</c>) reaches the gate without reconstruction.
    ///
    /// <para><b>Why the store wins.</b> An operator who flips the Viewer's Settings toggle or calls
    /// <c>update_alert_settings</c> expects the change to take effect — without a restart, without a file edit
    /// on the service box, and without knowing which of two places holds the losing value. The file is the
    /// INSTALL-TIME default: it is read once at start, is not hot-reloaded, and on a container install may be
    /// nobody's to edit. The store is the surface the product already hot-reloads for every other alert knob
    /// (V17's statement-level <c>trg_bump_alert_settings</c> bumps <c>config_version</c> on any write to the
    /// row), so a value written there is live within one 15 s beacon tick and is consulted by
    /// <c>AnalysisNotificationService</c> on the next scheduled-analysis delivery. NULL in the store is the
    /// third state — "the file governs" — which is what every existing store reads after the V137 upgrade, so
    /// nothing moved on upgrade day; <c>get_alert_settings</c> says which home decided under
    /// <c>analysis.uncorroborated_route_source</c>. The resolver is <see cref="ResolveUncorroboratedRoute"/>,
    /// shared with that tool so the two never disagree about one row.</para>
    /// </summary>
    public FindingRoute UncorroboratedFindingRoute =>
        ResolveUncorroboratedRoute(_config.Analysis.StoreUncorroboratedRoute, _config.Analysis.UncorroboratedRoute).Route;

    /// <summary>The <c>analysis.uncorroborated_route_source</c> wire word for a route the STORE column decided
    /// (#3712, V137): the column held <c>digest</c> or <c>page</c>.</summary>
    public const string RouteSourceStore = "store";

    /// <summary>The wire word for a route darling.json's <c>analysis.uncorroboratedRoute</c> decided: the store
    /// column was NULL (or, on a store whose CHECK was dropped, unparseable) and the file held a route.</summary>
    public const string RouteSourceFile = "file";

    /// <summary>The wire word for the shipped <c>digest</c> deciding: neither home held a parseable route — the
    /// store column NULL and the file's value missing or misspelled (an MCP host that has not published its file
    /// value reads here too, deliberately: "default" is a true statement there where "file" would not be).</summary>
    public const string RouteSourceDefault = "default";

    /// <summary>
    /// The one resolver for the #3712 route knob's two homes, pure so both the engine seam above and
    /// <c>get_alert_settings</c> / <c>update_alert_settings</c> read one row the same way. Precedence: a store
    /// value that parses (<see cref="FindingRouting.TryParseRoute"/>, case-insensitive) wins; else a file value
    /// that parses; else <see cref="FindingRoute.Digest"/>. <c>StoreValueIgnored</c> is true when the store
    /// held something that is neither route — impossible under the V137 CHECK, possible on a store whose CHECK
    /// was dropped by hand — so the caller that has a logger (<c>StoreConfigProvider.LoadViewAsync</c>) can say
    /// so rather than let a misspelling silently turn an operator's PAGE back into the digest, which is the one
    /// failure the knob exists to make impossible and the reason the rung carries a CHECK at all.
    /// </summary>
    public static UncorroboratedRouteResolution ResolveUncorroboratedRoute(string? storeValue, string? fileValue)
    {
        if (FindingRouting.TryParseRoute(storeValue) is { } fromStore)
        {
            return new UncorroboratedRouteResolution(fromStore, RouteSourceStore, StoreValueIgnored: false);
        }

        var storeValueIgnored = !string.IsNullOrWhiteSpace(storeValue);
        if (FindingRouting.TryParseRoute(fileValue) is { } fromFile)
        {
            return new UncorroboratedRouteResolution(fromFile, RouteSourceFile, storeValueIgnored);
        }

        return new UncorroboratedRouteResolution(FindingRoute.Digest, RouteSourceDefault, storeValueIgnored);
    }

    /// <summary>#2710: the triage-link base — <c>web.publicBaseUrl</c>, read live through the by-reference
    /// config seam like every sibling. File-authoritative on purpose (see the WebConfig doc comment): a store
    /// config reload overwrites only Web.Enabled/Web.Port, so this survives it.
    ///
    /// <para>Ruled (#4220, 2026-09-25): the only reason to omit the link is that there is nothing to open, so
    /// this gates on <c>Web.Enabled</c> (live, for the same reason above) and nothing else. A loopback-only
    /// bind, a host the Host guard would otherwise have rejected (fixed at the guard instead — see
    /// <see cref="PerformanceMonitor.Common.HostHeaderGuard"/>), and a base shaped like it carries a
    /// credential are the operator's own configuration and still get a link; the last of those gets a
    /// one-time startup warning instead (<c>PerformanceMonitor.Notifications.TriageLink.DescribeCredentialShapedBaseWarning</c>).</para>
    /// </summary>
    public string TriageBaseUrl => TriageBaseUrlOf(_config);

    /// <summary>The one definition of <see cref="TriageBaseUrl"/>, for a seat that holds the config and not this object
    /// (the MCP host's brief reader, #5914): <c>web.publicBaseUrl</c> while the dashboard serves, else empty.</summary>
    internal static string TriageBaseUrlOf(DarlingConfig config) => config.Web.Enabled ? (config.Web.PublicBaseUrl ?? "") : "";
}

/// <summary>
/// The outcome of <see cref="DarlingAlertSettings.ResolveUncorroboratedRoute"/> (#3712): the route the gate
/// applies, the wire word for WHICH home decided it (<see cref="DarlingAlertSettings.RouteSourceStore"/> /
/// <see cref="DarlingAlertSettings.RouteSourceFile"/> / <see cref="DarlingAlertSettings.RouteSourceDefault"/>),
/// and whether the store held a value the resolver had to ignore. <c>Source</c> is what
/// <c>get_alert_settings</c> publishes as <c>analysis.uncorroborated_route_source</c>; <c>Route</c> is what it
/// publishes as <c>analysis.uncorroborated_route</c> and what <c>AnalysisNotificationService</c> reads.
/// </summary>
public readonly record struct UncorroboratedRouteResolution(FindingRoute Route, string Source, bool StoreValueIgnored)
{
    /// <summary>The effective route's wire spelling (<c>digest</c> / <c>page</c>) — never null, unlike the
    /// pre-V137 publish, because a resolution always ends somewhere.</summary>
    public string RouteText => FindingRouting.RouteText(Route);
}
