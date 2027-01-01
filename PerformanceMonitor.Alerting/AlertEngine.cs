/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The shared alert engine behind <see cref="IAlertEngineSettings"/>, <see cref="IAlertReadAdapter"/> and
/// <see cref="IAlertStateStore"/>, emitting through <see cref="IAlertDeliverer"/>. Toasts, badges and the delivery split
/// stay app-side (#754, #1141, #1236). Resolutions go through <see cref="AlertResolution"/>.
/// <para>Blocking and deadlock counts come from one fetch so they agree. A failed fetch skips the check with state
/// untouched: a fabricated zero would reset the watermark and re-fire.</para>
/// <para>THREAD-SAFETY: a long-lived singleton per host. Evaluations are serialized per server, and servers may run
/// concurrently.</para>
/// </summary>
public sealed partial class AlertEngine
{
    /* The persisted-watermark row keys (#1145) — Lite's MainWindow.xaml.cs:111-112 constants,
       shared so Lite's existing config_edge_trigger_watermarks rows seed this engine unchanged. */
    public const string BlockingWatermarkMetric = OpenEngineAlerts.BlockingDetectedMetric;

    public const string DeadlockWatermarkMetric = OpenEngineAlerts.DeadlocksDetectedMetric;

    /// <summary>#12630: the watermark row holding the newest long blocking wait a page covered (<see cref="BlockingPageRule"/>).</summary>
    public const string BlockingLongWaitMetric = "Blocking Long Wait Paged";

    /// <summary>#12630: the same mark for the newest 15 second wait a page covered, which the count arm reads.</summary>
    public const string BlockingCountWaitMetric = "Blocking Count Wait Paged";

    /// <summary>#13784: the watermark rows that are 1 while the clear of an open alert waits for a collector run, and after it until a new
    /// event comes. A restart then counts new events from 0 too.</summary>
    public const string BlockingClearWaitingMetric = "Blocking Clear Waiting";

    /// <inheritdoc cref="BlockingClearWaitingMetric"/>
    public const string DeadlockClearWaitingMetric = "Deadlocks Clear Waiting";

    /* #2362: the remaining fingerprinted alerts. Same names their FireAsync/mute contexts use, so the
       accumulator's per-fingerprint state lives under the metric an operator already knows. Forced Plan
       Failing is deliberately absent: it builds a bare context and never calls AlertIncidentRenderer.Apply,
       so it carries no dedup keys for the accumulator to key on. */
    public const string LongRunningQueryWatermarkMetric = "Long-Running Query";

    public const string VolumeFreeSpaceWatermarkMetric = "Volume Free Space";

    public const string PvsWatermarkMetric = "Version Store (PVS)";

    public const string FileGrowthWatermarkMetric = "Database File Growth";

    public const string AnomalousJobWatermarkMetric = "Long-Running Job";

    public const string FailedJobWatermarkMetric = "Failed Agent Job";

    /// <summary>
    /// The rolling window both count gates read, in hours (#1091). #2216's occurrence accumulator uses it as its staleness
    /// horizon: inside the window a persisted row describes events the gauge still counts, outside it the row cannot.
    /// </summary>
    public const int RollingCountWindowHours = 1;

    /* #2216: rows untouched for longer than the read window are treated as absent by the accumulator. */
    private static readonly TimeSpan OccurrenceStaleAfter = TimeSpan.FromHours(RollingCountWindowHours);

    private readonly IAlertEngineSettings _settings;

    /// <summary>#5910: per-server and per-database threshold overrides; null = every threshold is the global setting.</summary>
    private readonly IAlertThresholdOverrides? _overrides;

    private readonly IAlertReadAdapter _readAdapter;

    /* #6005: Darling's deadlock rollup; null in Lite, which then does nothing extra. */
    private readonly IDeadlockRollup? _deadlockRollup;

    private readonly IAlertStateStore _stateStore;

    private readonly IAlertDeliverer _deliverer;

    private readonly Func<AlertMuteContext, bool> _isAlertMuted;

    private readonly Func<AlertMuteContext, string?>? _digestWindowReason;

    private readonly Func<string, int, CancellationToken, Task<List<FailedJobInfo>>>? _failedJobsFetcher;

    private readonly Func<string, IReadOnlyList<AgentJobStepKey>, CancellationToken, Task<IReadOnlyDictionary<AgentJobStepKey, AgentJobStepNames>>>? _agentJobStepResolver;

    private readonly Func<AlertResolution, CancellationToken, Task>? _resolutionCallback;

    /// <summary>
    /// The #3497 degrade value: a resolver that threw gets this instead of null. Null means no resolution was attempted, empty
    /// means a resolution ran and answered nothing, so the card renders the unresolved form.
    /// </summary>
    private static readonly IReadOnlyDictionary<AgentJobStepKey, AgentJobStepNames> s_noAgentJobNames =
        new Dictionary<AgentJobStepKey, AgentJobStepNames>();

    private readonly ILogger? _logger;

    private readonly Func<DateTime> _utcNow;

    /// <summary>
    /// Per-(server, check) failure streaks of the log-and-skip arms, so a persistent store fault logs its stack once per streak
    /// (<see cref="FailureStreakLog{TKey}"/>). A check that reaches the end of its try ends the streak, a skipped sweep leaves it.
    /// </summary>
    private readonly FailureStreakLog<(string Key, string Check)> _checkFailures = new();

    /// <summary>
    /// Writes a check's log-and-skip failure through its (server, check) streak: the exception on the first failure of a
    /// streak, the message alone after that, and the streak's length on every <see cref="FailureStreakLine.CountEvery"/>th.
    /// </summary>
    private void LogCheckFailure(string key, string check, Exception ex, string message, params object?[] args) =>
        _logger.LogFailure(_checkFailures.Failed((key, check)), ex, message, args);

    /* Per-serverKey evaluation gate: serializes EvaluateServerAsync for the SAME server. */
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _serverGates = new();

    /* One-time per-serverKey watermark seeding from the state store (#1145) — the per-key twin of
       Lite's bulk SeedEdgeTriggerWatermarksAsync (MainWindow.xaml.cs:1563). */
    private readonly ConcurrentDictionary<(string Key, string Step), bool> _seededSteps = new();

    private const string FailedJobSeedStep = "failed-job";

    private const string CpuSeedStep = "cpu";

    private const string TempDbSeedStep = "tempdb";

    private const string TempDbLogSeedStep = "tempdb-log";

    private const string TempDbGrowthFitSeedStep = "tempdb-growth-fit";

    private const string BlockingWaitSeedStep = "blocking-wait";

    /* #7295: the blocking and deadlock count watermarks are seeded apart from the rest, and a failed read leaves the key unseeded
       so the next sweep reads again. The failed-job watermark and the three persistence records are seeded one step each
       (_seededSteps) on the same rule. */
    private readonly ConcurrentDictionary<string, bool> _countWatermarksSeeded = new();

    /* #7295 round 3: a failed seed read is retried on the next sweep, but only SeedLoadCap.MaxFailedLoads times in a row for a key and
       a step. The failed read that reaches it seeds the step empty and the check runs, so a state table that stays unreadable
       cannot hold an alert family back for as long as the failure lasts. */
    private readonly SeedLoadCap _seedLoadCap = new();

    private const string CountWatermarkSeedStep = "blocking and deadlock count watermarks";

    /* Cooldown timestamps — Lite's MainWindow.xaml.cs:56-63,90 dictionaries, keyed serverKey.
       In-memory only, exactly like Lite (the restart protection is the persisted watermarks plus
       the deliverer's own email/webhook cooldown seeds, not these). */
    private readonly ConcurrentDictionary<string, DateTime> _lastCpuAlert = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastBlockingAlert = new();

    /* #7083 part 2: the stamp of the last HELD Blocking Detected row per server, kept apart from _lastBlockingAlert so a held row
       never delays a real page (BlockingPageRule.TryHold). _lastBlockingHoldObservation is the start of the newest wait that row was written
       for: the rolling hour keeps one burst in view, and without it every cooldown would re-record the same events. */
    private readonly ConcurrentDictionary<string, DateTime> _lastBlockingHold = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastBlockingHoldObservation = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastBlockingWaitAlert = new();

    /* The servers whose open Blocking Wait Time incident was announced. The cooldown stamp cannot say it: a failed send and the incident
       before this one leave a stamp too. */
    private readonly ConcurrentDictionary<string, bool> _blockingWaitAnnounced = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastDeadlockAlert = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastPoisonWaitAlert = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastRunnableQueueAlert = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastRunnableQueueCollectionTime = new();

    private readonly ConcurrentDictionary<string, bool> _activeRunnableQueueAlert = new();

    /* #7086: a Runnable Queue Warning is held, not paged. Its own stamp and collection marker keep a held row to one per
       cooldown and per new collection, and leave the page cooldown (_lastRunnableQueueAlert) alone. */
    private readonly ConcurrentDictionary<string, DateTime> _lastRunnableQueueHeld = new();

    private readonly ConcurrentDictionary<string, DateTime> _heldRunnableQueueCollectionTime = new();

    /* The sweep time of the last EVALUATED Runnable Queue reading per server (round 1 of #5709): a standing alert
       with no evaluation for RunnableQueueEvaluator.StaleIncidentMinutes is resolved, with the reason stated. */
    private readonly ConcurrentDictionary<string, DateTime> _lastRunnableQueueEvaluation = new();

    /* #5641: the highest tier delivered or held for the open Runnable Queue incident, so a Warning that worsens to Critical
       is delivered at once instead of waiting out the cooldown. Runnable Queue, Client Timeouts (#5640) and the four
       older two-tier alerts (#5715, below) opt in. */
    private readonly TierEscalation _runnableQueueEscalation = new();

    /* #10153: the Wait Pile-up alert, one per server like Poison Wait. The cooldown stamp, the newest collector run fired on (the
       fresh-sample guard), what an open alert is about (#13775, absent when none is open), and the sweep time of the last evaluated
       reading (the stale-incident rule). */
    private readonly ConcurrentDictionary<string, DateTime> _lastWaitPileupAlert = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastWaitPileupRunTime = new();

    private readonly ConcurrentDictionary<string, IReadOnlyList<WaitPileupShare>> _openWaitPileup = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastWaitPileupEvaluation = new();

    /* The first check of this process for an alert the history shows open from before it, until one reading covers every database or the
       stale limit passes. */
    private readonly ConcurrentDictionary<string, DateTime> _waitPileupFromBefore = new();

    /* #5715: the same Warning-to-Critical escalation for the four older two-tier alerts, one instance each, keyed like the
       alert's own cooldown dictionary (per server; Volume Free Space is one alert per server, for its worst volume, so its escalation
       is keyed per server too). A failed escalation (#4752) backs off like any failed send: EscalationOpensGate holds it for the
       retry delay while the family and key have an open failure streak. */
    private readonly TierEscalation _cpuEscalation = new();

    /* The tier an earlier High CPU incident paged before this process started. The email and webhook cooldowns can still run from that
       page, so the open incident's first page goes past them when its tier is higher. */
    private readonly ConcurrentDictionary<string, AlertSeverityLevel> _cpuEarlierPage = new();

    /* #7085: the sample instant that began the current run of samples under the High CPU bar, per server. In memory only: a restart
       begins a new run at the next clear sample, which can only hold an open incident longer, never close it early. */
    private readonly ConcurrentDictionary<string, DateTime> _cpuClearRunStart = new();

    /* #7085: servers whose High CPU incident was already open when this process started (the seeded Firing bit). That page went out
       before the restart, so the first fire this process judges for the key only records its tier and sends nothing. */
    private readonly ConcurrentDictionary<string, bool> _cpuRestoredOpen = new();

    /* #7085: the tier and the instant of the open High CPU incident's last MUTED fire. A muted fire is not a page, so it never
       counts in _cpuEscalation (the tiers actually delivered); it holds back a rise to its own tier for one cooldown only, the way
       a mute held a fire back before #7085, and then the incident is judged on what was delivered. */
    private readonly ConcurrentDictionary<string, (AlertSeverityLevel Tier, DateTime At)> _cpuMutedFire = new();

    /* #7085: when the open High CPU incident began, per server, restored from the store after a restart. The alert history cannot say
       it: an earlier incident's clear row can be missing (a failed history write), and the restart
       seed would count that row for the incident now open. */
    private readonly ConcurrentDictionary<string, DateTime> _cpuIncidentOpenedUtc = new();

    private readonly TierEscalation _deadlockEscalation = new();

    private readonly TierEscalation _poisonWaitEscalation = new();

    private readonly TierEscalation _lowDiskEscalation = new();

    /* #5640: the Client Timeouts alert's per-server state, shaped like Runnable Queue's (cooldown stamp, newest run fired on,
       active flag, last evaluation for the stale resolve, and the escalation tier). */
    private readonly ConcurrentDictionary<string, DateTime> _lastAttentionAlert = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastAttentionRunTime = new();

    private readonly ConcurrentDictionary<string, bool> _activeAttentionAlert = new();

    /* The rate at the last finding of the open alert, so a raised floor ends it at once (#13784). */
    private readonly ConcurrentDictionary<string, double> _attentionStandingRate = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastAttentionEvaluation = new();

    private readonly TierEscalation _attentionEscalation = new();

    /* #5736: the Client Timeouts baseline per server, read at most once per AttentionBaselineMath.RefreshHours (and again after a restart,
       the dictionary being in memory only). A heavy 7-day read must not run on every evaluation. A read that failed is not retried for
       AttentionBaselineMath.RetryAfterFailureMinutes. */
    private readonly ConcurrentDictionary<string, AttentionBaselineEntry> _attentionBaselines = new();

    private sealed record AttentionBaselineEntry(DateTime ReadAt, AttentionBaseline? Baseline, bool Failed);

    /* Round 2 of #5714 (H1): a Muted Client Timeouts fire is not a delivery. The proportional mute changes from one run to the
       next on its own (the sample mix decides it), so a Muted Critical that stamped the delivery cooldown or recorded its tier
       held back the next real Critical and killed the escalation bypass. Muted fires keep a cooldown stamp and a run marker of
       their own, so a muted storm writes one Muted history row per cooldown and not one a minute. */
    private readonly ConcurrentDictionary<string, DateTime> _lastAttentionMutedAlert = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastAttentionMutedRunTime = new();

    /* The collection_time of the newest wait_stats row inside the window last actually fired on. Read
       adapters answer "how much poison wait accumulated over the last 10 minutes, and when was the
       newest row" (#3539 A4 — before that, "what's the newest poison-wait row within the last 10
       minutes"), which is independent of whether anything is NEW since the previous ask — at fleet
       load the collector's delivered cadence can lag the alert cooldown (PerformanceMonitor's own
       dogfooding on <monitor-host> caught byte-identical duplicate alerts ~5-7 minutes apart), so the
       cooldown elapsing is not proof a fresh observation exists. Poison wait is deliberately NOT
       level-triggered like CPU (which resamples live every sweep): the window sum changes only when
       the collector lands a row, and re-reading it between collections is the same computation
       surfacing twice, not two observations of a standing condition. Gate re-fire on BOTH the
       cooldown AND a newer collection_time than last fired.

       #3282 note, so nobody reads the contrast above as "CPU needs no freshness guard": CPU has one
       now too, and for a DIFFERENT reason. Here freshness stops a stale window being re-reported;
       there it makes the persistence gate count SAMPLES rather than sweeps. Poison wait is still not
       behind that gate, and since #3539 for a better reason than the units mismatch: the rolling
       window IS its persistence. Firing needs 600 s of wait to have accumulated inside ten minutes,
       and clearing needs the window's sum to fall back under that bar, which takes up to a full
       window as rows age out — so one quiet delta cannot clear it and one loud delta cannot fire it
       without the volume to back it. The gate would be a second persistence rule over a measure that
       already carries one (A5's gate rollout to other conditions is a separate #3539 item). */
    private readonly ConcurrentDictionary<string, DateTime> _lastPoisonWaitCollectionTime = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastLongRunningQueryAlert = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastTempDbSpaceAlert = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastTempDbLogSpaceAlert = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastTempDbGrowthFitAlert = new();

    /* #8882: the collection time the tempdb growth fit alert last fired on, per server. The collection is hourly and the sweep runs far
       more often, so the gate keeps the incident open on every sweep and the cooldown alone would page the same rows again each time it
       expires. A collection that is not newer than this one is not news; a newer one that still breaches is. Stamped on fire, muted or
       not, put back when no channel received it, dropped when the incident resolves, and seeded after a restart from the open fire, by
       the first history read that answers, the way _lastAlertedFileGrowthObservation is. */
    private readonly ConcurrentDictionary<string, DateTime> _lastAlertedTempDbGrowthFitCollection = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastLowDiskAlert = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastFailedJobAlert = new();

    /* Keyed per job *run* ({serverKey}:{jobId}:{startTime:O}) so it grows without bound; stale
       entries are pruned each pass — Lite's MainWindow.xaml.cs:63 + AlertEngine.cs:564-573. */
    private readonly ConcurrentDictionary<string, DateTime> _lastLongRunningJobAlert = new();

    /* Active-condition flags driving the resolved/cleared transitions —
       Lite's MainWindow.xaml.cs:78-89. */

    /* #3282: CPU's active flag is GONE from this family and replaced by the persistence gate's record,
       which carries the same "an incident is open" bit plus the streak that earned it. Two reasons it
       could not stay a bool here. It has to survive a restart — an in-memory flag meant the first
       post-restart sweep over a standing condition re-announced an incident the operator already had open
       — and the streak has to live in the same value as the flag, because a caller that can advance one
       without the other is a caller that can lose a signal.

       Seeded once per key from IAlertStateStore alongside the watermarks, then written through on change.
       The cache is authoritative WITHIN the process: EvaluateServerAsync serializes per server, so the
       read-modify-write below cannot interleave for one key.

       #3653 (A5): tempdb Space is the SECOND arm behind the gate, and its active flag left this family
       for exactly the reasons CPU's did — the persisted record IS the "incident open" bit, and a bool
       beside it would be a second source of truth for the same fact. One record cache per gated metric,
       each a row under its own metric name in the same (server, metric) persistence table, all driven
       through ObservePersistenceAsync — one mechanism, as AlertPersistenceGate's header asks; a third
       consumer is a third dictionary, a third seed line and a third pair of constants, nothing else.

       #3653 (A5, Q4): Blocking Wait Time is that third consumer. Its _activeBlockingWaitAlert flag left for
       the same reason the other two did — the persisted Firing bit is the one "incident open" fact — and its
       row sits under the alert's own metric name in the same table. */
    private readonly ConcurrentDictionary<string, AlertPersistenceRecord> _cpuPersistence = new();

    private readonly ConcurrentDictionary<string, AlertPersistenceRecord> _tempDbPersistence = new();

    private readonly ConcurrentDictionary<string, AlertPersistenceRecord> _tempDbLogPersistence = new();

    private readonly ConcurrentDictionary<string, AlertPersistenceRecord> _tempDbGrowthFitPersistence = new();

    private readonly ConcurrentDictionary<string, AlertPersistenceRecord> _blockingWaitPersistence = new();

    private readonly ConcurrentDictionary<string, bool> _activeBlockingAlert = new();

    private readonly ConcurrentDictionary<string, bool> _activeDeadlockAlert = new();

    /* #13784: the events of each open blocking, deadlock or client timeout alert by (server, metric), and since when its clear waits for a read. */
    private readonly ConcurrentDictionary<(string Key, string Metric), IReadOnlyList<AlertEventSource>> _openEventSources = new();

    private readonly ConcurrentDictionary<(string Key, string Metric), DateTime> _eventClearDueSince = new();

    /* #13667: the last snapshot over the bar that the Blocking Wait Time streak counted, and its blocked databases, on Azure SQL Database. */
    private readonly ConcurrentDictionary<string, BlockingWaitBreach> _lastBlockingWaitBreach = new();

    /// <param name="SnapshotTime">When the snapshot was taken.</param>
    /// <param name="Databases">The databases that were blocked in it.</param>
    /// <param name="Saved">The databases are in the store, for a restart.</param>
    /// <param name="Restored">It is from before this process started, so no read of an earlier process is known.</param>
    private sealed record BlockingWaitBreach(DateTime SnapshotTime, IReadOnlyList<string> Databases, bool Saved, bool Restored = false);

    /* An open alert whose clear waited, with events since that no page carried. It counts from 0 until its page goes out, and its saved
       watermark stays above 0, so a restart opens the alert again. */
    private readonly ConcurrentDictionary<(string Key, string Metric), bool> _unpagedEpisode = new();

    /* The stored value of the two "clear waiting" rows, by (server, row name). */
    private readonly ConcurrentDictionary<(string Key, string Metric), bool> _savedClearWaiting = new();

    private readonly ConcurrentDictionary<string, bool> _activePoisonWaitAlert = new();

    /* When the open Long-Running Query alert began, null when none is open, absent until the alert history is read (#13779). */
    private readonly ConcurrentDictionary<string, DateTime?> _openLongRunningQueryAlert = new();

    /* Holds a server whose open Long-Running Query alert was sent or muted. One that failed on every channel, or that a channel's
       cooldown held, is not in it. */
    private readonly ConcurrentDictionary<string, bool> _toldLongRunningQueryAlert = new();

    /* The newest capture of the Long-Running Query alert that ended while the read still returned it (#14417). */
    private readonly ConcurrentDictionary<string, DateTime> _endedLongRunningQueryCapture = new();

    private readonly ConcurrentDictionary<string, bool> _activeLowDiskAlert = new();

    private readonly ConcurrentDictionary<string, bool> _activeLongRunningJobAlert = new();

    /* Worst free-% captured at the last low-disk alert (#754 follow-up) — Lite's
       MainWindow.xaml.cs:88; gated by LowDiskAlertGate; removed on resolve. */
    private readonly ConcurrentDictionary<string, Dictionary<string, (double Percent, double FreeGb)>> _lastAlertedLowDisk = new();

    /* #1984 — the PVS twins of the low-disk trio: cooldown watermark, standing-condition flag
       for the resolved transition, and the PvsAlertGate worsening watermark. */
    private readonly ConcurrentDictionary<string, DateTime> _lastPvsAlert = new();

    private readonly ConcurrentDictionary<string, bool> _activePvsAlert = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastFileGrowthAlert = new();

    private readonly ConcurrentDictionary<string, bool> _activeFileGrowthAlert = new();

    /* #3636: per server, the OBSERVATION each breached file was last alerted on — keyed "database|file", the
       same key FileGrowthIncidents fingerprints on — so the RISE gate fires once per collection rather than
       once per cooldown. The file-growth condition had no per-file state before this (its DTO says so: "no
       per-file state to keep, survive a restart, or leak"), only the per-server cooldown clock and active
       flag above; this sits beside them at file grain because files enter and leave the breached set
       independently and a per-server stamp would let a threshold change mid-observation silence a file that
       had never been reported. Stamped on FIRE only — including a muted fire — never on a pass that merely
       saw the file (the #3579 seen ≠ alerted lesson: a collection landing inside the cooldown must still
       fire when it elapses). A file that leaves the breached set loses its entry, and the server's recovery
       clears the map, so a later episode starts with no memory exactly as the cooldown clock does.

       In memory. After a restart the first pass fills it from the alert history (#7068), so an observation is sent
       a second time only when that history cannot be read. */
    private readonly ConcurrentDictionary<string, Dictionary<string, DateTime>> _lastAlertedFileGrowthObservation = new();

    /* #13788: per server, the databases of the files that breached at the newest check, so the resolution can tell a
       recovered file from one whose sizes stopped coming. */
    private readonly ConcurrentDictionary<string, List<string>> _breachedFileGrowthDatabases = new();

    private readonly ConcurrentDictionary<string, Dictionary<string, double>> _lastAlertedPvsPercent = new();

    /* #13785: per server, the databases of the open PVS alert that no later pvs_stats run read below the threshold. */
    private readonly ConcurrentDictionary<string, List<OpenPvsDatabase>> _openPvsDatabases = new();

    /* Rolling-count edge-trigger watermarks (#1091) — Lite's MainWindow.xaml.cs:103-104;
       persisted through IAlertStateStore on change (#1145). */
    private readonly ConcurrentDictionary<string, int> _lastAlertedBlockingCount = new();
    private readonly ConcurrentDictionary<string, int> _pagedBlockingLongWait = new();
    private readonly ConcurrentDictionary<string, int> _pagedBlockingCountWait = new();

    private readonly ConcurrentDictionary<string, int> _lastAlertedDeadlockCount = new();

    /* #4752: consecutive fires per (family, key) whose every channel failed. Grows the retry delay in
       AfterFire (1, 2, 4 ... minutes, capped at the cooldown) and is dropped by the next fire that reached
       an operator, or by a failure more than twice the cooldown after the last one. Every fire site in this
       engine calls AfterFire, so every SQL Server alert family is covered. In memory only: a restart starts
       the backoff over, which is the safe direction. */
    private readonly FailedSendBackoff _failedSends = new();

    /* What the failed-job alert has already reported per server (a SERVER-LOCAL failure end and an msdb row id),
       persisted through IAlertStateStore on change (#1145). */
    private readonly ConcurrentDictionary<string, FailedJobWatermark> _lastAlertedFailedJob = new();

    /* Database-state alert (offline/unhealthy) — a PER-DATABASE standing condition. The active set is
       the databases currently alerting on this server (outer keyed serverKey; the inner set is only
       ever touched under this server's evaluation gate, so a plain HashSet is safe). The cooldown dict
       is keyed per database (serverKey + "|" + dbName) so each database throttles independently, and
       an entry is removed when its database recovers. In-memory only, like the other family state. */
    private readonly ConcurrentDictionary<string, HashSet<string>> _activeDatabaseStateAlerts = new();

    /* #2166: keyed per (server, database, STATE) as a tuple rather than a delimited string. Per-state
       because a chosen state now goes quiet indefinitely, so letting one state's clock rate-limit a
       transition to a DIFFERENT state is a silence rather than a delay — and the state it would silence is
       SUSPECT. Structural rather than concatenated because clearing a database's clocks means matching on
       two of the three parts, and a string key makes that a prefix match: SQL Server permits '|' in a
       database name, so `Foo|Bar` would collide with `Foo` under any delimiter a sysname can contain. */
    private readonly ConcurrentDictionary<(string Server, string Database, string State), DateTime> _lastDatabaseStateAlert = new();

    /* #13544: the state each deviating database was last announced in. A host that persists it reports it as LastAlertedState. */
    private readonly ConcurrentDictionary<(string Server, string Database), string> _announcedDatabaseState = new();

    /* #2157: per-PLAN active set and cooldowns. The alerting unit is one forced plan, not one server —
       two plans failing on the same database are independent conditions that resolve independently.
       Keyed by the internal plan key but VALUED with the plan's identity, because the resolution has to
       name the plan in an operator-readable way: a bare key set left the recovery message reading
       'forceplan:Sales:11:22 no longer failing to force' in every email and webhook (review catch).

       #3579: the value also remembers the OBSERVATION each plan was last alerted on (the newer sighting's
       collection_time), beside the identity rather than in a third dictionary, so the condition keeps one
       per-plan state and one cooldown clock. The two are different memories: LastSeen is overwritten on
       every pass the plan appears (it exists for the recovery message), LastAlertedObservedAtUtc only when
       the plan actually fires (it exists so the same observation cannot fire twice). Folding them into one
       stamp was the tempting shortcut and would have been wrong in the direction of silence: a new
       collection landing INSIDE the cooldown would have been recorded as seen and then never fired.

       In-memory only, like the rest of this family: a restart empties it, so the first pass after one may
       re-fire once for an observation still in the window — which is exactly what the cooldown clock,
       also emptied, already did before #3579, so the guard never makes a restart noisier than it was. */
    private readonly ConcurrentDictionary<string, Dictionary<string, ForcePlanActivePlan>> _activeForcePlanAlerts = new();

    /// <summary>#8884: per server, the newest restart and memory dump the Instance Restarted and Memory Dumps checks fired for, seeded once from
    /// <see cref="IAlertStateStore"/> so a host restart cannot repeat an alert.</summary>
    private readonly ConcurrentDictionary<string, InstanceEventFired> _instanceEventFired = new();

    /// <summary>Per event, the retry clock of an Instance Restarted or Memory Dumps send that reached no channel (<see cref="AfterFire"/>).</summary>
    private readonly ConcurrentDictionary<(string ServerKey, string Metric, int Mark), DateTime> _instanceEventRetries = new();

    /// <summary>#8890: per server and source, the newest collection time the Severe Error check judged, seeded once from <see cref="IAlertStateStore"/> so a
    /// host restart cannot repeat an error.</summary>
    private readonly ConcurrentDictionary<(string ServerKey, SevereErrorSources Source), SevereErrorFired> _severeErrorFired = new();

    /// <summary>#8890: per server and error number, when the Severe Error alert last fired, so a burst of the same error is one message per cooldown.</summary>
    private readonly ConcurrentDictionary<(string ServerKey, int ErrorNumber), DateTime> _lastSevereErrorAlert = new();

    /// <summary>#8890: per server and error number, the errors that arrived while the number was inside its cooldown. The next message for the number carries
    /// them, and they go out on their own when the cooldown ends with no newer error. In memory only: after a host restart they are read again from the store.</summary>
    private readonly ConcurrentDictionary<(string ServerKey, int ErrorNumber), List<SevereErrorEventInfo>> _heldSevereErrors = new();

    private readonly ConcurrentDictionary<string, DateTime> _lastForcePlanAlert = new();

    /// <summary>#7086: how long after a plan's FIRST failure a second failure of the same plan counts as a repeat and pages.</summary>
    public static readonly TimeSpan ForcePlanRepeatWindow = TimeSpan.FromHours(24);

    /* #7086: the observation each plan first failed on, keyed like _lastForcePlanAlert. It outlives the plan's active
       entry on purpose: "failed once, recovered, failed again the next day" is a repeat only if the first failure is
       remembered across the recovery. In memory like the rest of this family, so a restart forgets it and the first
       failure after a restart is held again. */
    private readonly ConcurrentDictionary<string, DateTime> _forcePlanFirstFailure = new();

    /// <param name="settings">Live threshold surface, read every sweep, never cached.</param>
    /// <param name="readAdapter">The collected alert feeds.</param>
    /// <param name="stateStore">Restart-surviving watermark persistence (#1145).</param>
    /// <param name="deliverer">Record-and-send seam. The engine never touches SMTP or history itself.</param>
    /// <param name="isAlertMuted">
    /// Mute check. A muted alert is still delivered (flagged <see cref="AlertOutcome.Muted"/>) so the host records it unsent.
    /// </param>
    /// <param name="digestWindowReason">
    /// #7083: a fire inside an open digest window with no matching mute rule is delivered with <see cref="AlertOutcome.Hold"/>
    /// and recorded as a digest row. Null (Lite) never holds.
    /// </param>
    /// <param name="failedJobsFetcher">
    /// Live msdb failed-jobs feed (<see cref="FailedJobsQuery"/>), failures degraded to an empty list. Null disables the check.
    /// </param>
    /// <param name="agentJobStepResolver">
    /// Live msdb job-name lookup (<see cref="AgentJobStepQuery.BuildSql"/>, #3497), failures degraded to an empty map, called
    /// only when a Long-Running Query fires on an Agent job step. Null disables the annotation.
    /// </param>
    /// <param name="resolutionCallback">
    /// Optional condition-recovered hook (<see cref="AlertResolution"/>). Null tracks resolutions without reporting them.
    /// </param>
    /// <param name="logger">Optional diagnostics logger.</param>
    /// <param name="utcNow">Test seam for the cooldown clock. Null means UtcNow.</param>
    /// <param name="readFailures">
    /// Counts swallowed condition reads (#3013), since firing or resolving on absent evidence fabricates an alert or recovery.
    /// Null leaves counting off.
    /// </param>
    /// <param name="escalationSeedReader">
    /// Alert-history read that seeds the <see cref="TierEscalation"/> instances after a restart
    /// (<see cref="EscalationSeed.ReaderFor"/>, #5715), once per server key and family. A throw is logged, counted and retried
    /// on later sweeps. Null leaves the tier in memory only.
    /// </param>
    /// <param name="overrides">
    /// Per-server and per-database threshold overrides (#5910), through <see cref="IAlertThresholdOverrides.Resolve"/>. Null
    /// (Lite) means every threshold is global.
    /// </param>
    public AlertEngine(
        IAlertEngineSettings settings,
        IAlertReadAdapter readAdapter,
        IAlertStateStore stateStore,
        IAlertDeliverer deliverer,
        Func<AlertMuteContext, bool> isAlertMuted,
        Func<string, int, CancellationToken, Task<List<FailedJobInfo>>>? failedJobsFetcher = null,
        Func<string, IReadOnlyList<AgentJobStepKey>, CancellationToken, Task<IReadOnlyDictionary<AgentJobStepKey, AgentJobStepNames>>>? agentJobStepResolver = null,
        Func<AlertResolution, CancellationToken, Task>? resolutionCallback = null,
        ILogger? logger = null,
        Func<DateTime>? utcNow = null,
        AlertReadFailureCounter? readFailures = null,
        Func<EscalationSeedQuery, CancellationToken, Task<AlertSeverityLevel?>>? escalationSeedReader = null,
        IAlertThresholdOverrides? overrides = null,
        IDeadlockRollup? deadlockRollup = null,
        Func<OpenFireQuery, CancellationToken, Task<AlertHistoryStanding>>? openFireReader = null,
        Func<AlertMuteContext, string?>? digestWindowReason = null)
    {
        _digestWindowReason = digestWindowReason;
        _openFireReader = openFireReader;
        _deadlockRollup = deadlockRollup;
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));
        _readAdapter = readAdapter ?? throw new ArgumentNullException(nameof(readAdapter));
        _stateStore = stateStore ?? throw new ArgumentNullException(nameof(stateStore));
        _deliverer = deliverer ?? throw new ArgumentNullException(nameof(deliverer));
        _isAlertMuted = isAlertMuted ?? throw new ArgumentNullException(nameof(isAlertMuted));
        _failedJobsFetcher = failedJobsFetcher;
        _agentJobStepResolver = agentJobStepResolver;
        _resolutionCallback = resolutionCallback;
        _logger = logger;
        _utcNow = utcNow ?? (() => DateTime.UtcNow);
        _readFailures = readFailures;
        _escalationSeedReader = escalationSeedReader;
        _overrides = overrides;
        /* #5715 round 1: the restart seed counts only history rows from before this engine existed; construction is the
           process start for both hosts, which build the engine once at startup. */
        _engineStartUtc = _utcNow();
        /* #5715 part B: the six opted-in families, each with the resolution title its history row is stored under. */
        _escalationSeedFamilies = new (string Metric, string ResolutionTitle, bool CountMuted, bool TierlessRowIsWarning, TierEscalation Escalation)[]
        {
            /* #7085: _cpuEscalation holds the tiers DELIVERED, so a muted High CPU fire is not counted (it holds back a rise for one cooldown in process). */
            (CpuPersistenceMetric, EscalationSeed.CpuResolvedTitle, false, false, _cpuEscalation),
            (DeadlockWatermarkMetric, EscalationSeed.DeadlocksClearedTitle, true, false, _deadlockEscalation),
            (PostgresAlertEvaluator.PoisonWaitMetric, EscalationSeed.PoisonWaitsClearedTitle, true, false, _poisonWaitEscalation),
            (RunnableQueueEvaluator.MetricName, EscalationSeed.RunnableQueueClearedTitle, true, false, _runnableQueueEscalation),
            /* A muted Client Timeouts fire is tracked on its own stamp and does not record the tier (see CheckAttentionAsync). */
            (AttentionEvaluator.MetricName, EscalationSeed.ClientTimeoutsClearedTitle, false, false, _attentionEscalation),
            /* Volume Free Space persists a tier only for a Critical fire, so its Warning rows are tierless by design: the
               only family where a tierless history row means Warning. */
            (VolumeFreeSpaceWatermarkMetric, EscalationSeed.VolumeFreeSpaceResolvedTitle, true, true, _lowDiskEscalation),
        };
    }

    /// <summary>
    /// #5910: the value of a tunable threshold for <paramref name="serverKey"/>, or for <paramref name="database"/> on that
    /// server. The database is passed only for a key whose scope allows one. A throwing override is logged and the global
    /// value applies, because losing the whole sweep to one bad override would hide more than it protects.
    /// </summary>
    private int Threshold(AlertThresholdKey thresholdKey, string serverKey, string? database = null)
    {
        int globalValue = _settings.GlobalValue(thresholdKey);
        if (_overrides is null)
        {
            return globalValue;
        }

        string? scopedDatabase = AlertThresholdKeys.ScopeOf(thresholdKey) == AlertThresholdScope.ServerAndDatabase ? database : null;
        try
        {
            return _overrides.Resolve(thresholdKey, serverKey, scopedDatabase, globalValue);
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("The threshold override for {Key} on {Server} failed, so the global value {Value} applies: {Message}",
                thresholdKey, serverKey, globalValue, ex.Message);
            return globalValue;
        }
    }

    /// <summary>#5910: the file growth rise and level bars for one database on one server.</summary>
    private (int RiseMbPerHour, int VolumePercent) FileGrowthBars(string serverKey, string database) =>
        (Threshold(AlertThresholdKey.FileGrowthRiseMb, serverKey, database),
         Threshold(AlertThresholdKey.FileGrowthVolumePercent, serverKey, database));

    /// <summary>#5715 round 1: when this engine was built. History rows at or after it are this process's own; the seed reads
    /// only rows before it, and a family's seed ends one seed window after it (every earlier row is then outside the window).</summary>
    private readonly DateTime _engineStartUtc;

    /// <summary>(server key, metric) pairs whose seed read has completed, so each is read once per process. A failed read is not added.</summary>
    private readonly ConcurrentDictionary<(string Key, string Metric), bool> _escalationSeeded = new();

    /// <summary>#3013: the swallowed-read counter, or null when nothing is counting.</summary>
    private readonly AlertReadFailureCounter? _readFailures;

    /// <summary>
    /// Runs one alert sweep for one server, serialized per server. Channel, store and per-check fetch failures are logged and
    /// skip that check, and only cancellation propagates. Returns what the sweep observed (<see cref="AlertSweepResult"/>).
    /// </summary>
    public async Task<AlertSweepResult> EvaluateServerAsync(AlertServerSnapshot snapshot, CancellationToken cancellationToken = default)
    {
        if (snapshot is null)
        {
            throw new ArgumentNullException(nameof(snapshot));
        }

        /* Master switch — Lite's AlertEngine.cs:38 (the _trayService null gate is UI-only).
           NotEvaluated mirrors Lite's early return: the host leaves badge state untouched. */
        if (!_settings.AlertsEnabled)
        {
            return AlertSweepResult.NotEvaluated;
        }

        var gate = _serverGates.GetOrAdd(snapshot.ServerKey, _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken);
        try
        {
            return await EvaluateCoreAsync(snapshot, cancellationToken);
        }
        finally
        {
            gate.Release();
        }
    }

    private async Task<AlertSweepResult> EvaluateCoreAsync(AlertServerSnapshot snapshot, CancellationToken ct)
    {
        var key = snapshot.ServerKey;
        var serverName = snapshot.ServerName;
        var now = _utcNow();                                                        /* Lite AlertEngine.cs:41 */
        var alertCooldown = TimeSpan.FromMinutes(_settings.CooldownMinutes);        /* :57 */
        bool suppressed = snapshot.Suppressed;                                      /* :60 (suppressPopups) */

        /* #3013: the denominator for this server's swallowed-read count, recorded HERE rather than in
           EvaluateServerAsync so the master-switch-off early return does not count a pass that never
           looked at the store. */
        _readFailures?.RecordPass(key);

        await EnsureEscalationSeededAsync(key, now, alertCooldown, ct);
        /* #13784: a PostgreSQL server's own blocking and deadlock checks load and save these rows. */
        if (!snapshot.IsPostgreSql)
        {
            await EnsureCountWatermarksSeededAsync(key, ct);
        }

        await EnsureWatermarksSeededAsync(key, ct);
        await SeedOwedClearsAsync(key, ct);
        if (!suppressed)
        {
            /* Before every check, so an old incident closes before a new one of the same alert opens. */
            await SendOwedClearsAsync(key, ct);
        }

        await CheckCpuAsync(snapshot, key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        /* On an Azure SQL Database master target, blocking and deadlock events for databases monitored as
           their own targets alert on those targets; the user's excluded list is extended with them here. */
        IReadOnlyList<string> blockingDeadlockExcluded = snapshot.SeparatelyMonitoredDatabases is { Count: > 0 } separate
            ? _settings.ExcludedDatabases.Concat(separate).Distinct(StringComparer.OrdinalIgnoreCase).ToList()
            : _settings.ExcludedDatabases;
        if (!snapshot.IsPostgreSql)
        {
            await CheckBlockingAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, blockingDeadlockExcluded, snapshot.IsAzureSqlDb, ct);
            await CheckDeadlocksAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, blockingDeadlockExcluded, ct);
        }

        await CheckPoisonWaitsAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckRunnableQueueAsync(snapshot, key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckWaitPileupAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckAttentionAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        /* A PostgreSQL server's own check writes the same alert under the same key, so its open alert is not this one's to end. */
        if (!snapshot.IsPostgreSql)
        {
            await CheckLongRunningQueriesAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        }

        await CheckTempDbSpaceAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckTempDbLogSpaceAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckTempDbGrowthFitAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        bool lowDiskConditionPresent = await CheckLowDiskAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        await CheckPvsPressureAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        await CheckFileGrowthAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        await CheckAnomalousJobsAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        bool failedJobConditionPresent = await CheckFailedJobsAsync(snapshot, key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        await CheckDatabaseStateAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        await CheckForcePlanFailuresAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        await CheckInstanceEventsAsync(snapshot, key, serverName, snapshot.ServerId, alertCooldown, suppressed, ct);
        await CheckSevereErrorsAsync(snapshot, key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);

        return new AlertSweepResult(true, lowDiskConditionPresent, failedJobConditionPresent);
    }

    /// <summary>
    /// How long CPU must stay under the bar, in sample time, before an open SQL Server High CPU incident clears (#7085).
    /// Time, not a sample count, so it does not depend on collector cadence. A short clear would close an incident that the
    /// next breaching samples reopen. While held open, only a rise to a higher tier pages (see <c>FireCpuAsync</c>).
    /// </summary>
    public static readonly TimeSpan SqlCpuClearHold = TimeSpan.FromMinutes(15);

    /// <summary>
    /// The <c>Fired By</c> detail value when the delivered snapshot alone is at or above
    /// <see cref="BlockingWaitSingleSnapshotMultiplier"/> x the bar (#3653 A5). Built from the constant so the token follows it.
    /// </summary>
    public static readonly string BlockingWaitFiredBySingleSnapshot = $"single_snapshot_{BlockingWaitSingleSnapshotMultiplier}x";

    /// <summary>
    /// The <c>Fired By</c> detail value when the delivered snapshot is over the bar but under the single-snapshot multiple
    /// (#3653 A5). On a cooldown reminder it describes the snapshot delivered.
    /// </summary>
    public static readonly string BlockingWaitFiredByConsecutive = $"consecutive_k{BlockingWaitBreachSamples}";

    /// <summary>The CPU persistence gate's lookback (#5642): the PostgreSQL check's bound, so a reconnect
    /// backfill folds at most this far back.</summary>
    internal static readonly TimeSpan CpuSampleLookback = TimeSpan.FromMinutes(15);

    private static readonly IReadOnlyDictionary<string, IncidentOccurrenceState> EmptyOccurrenceStates =
        new Dictionary<string, IncidentOccurrenceState>(StringComparer.Ordinal);

    /* The watermark is an int, so the two instants are kept as whole seconds since this base. It reaches into 2088, where Unix seconds stop at 2038. */
    private static readonly DateTime InstanceEventMarkBase = new(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc);
}
