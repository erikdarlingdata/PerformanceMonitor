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
/// The Phase-5 shared alert engine (slice D): Lite's <c>MainWindow.CheckPerformanceAlerts</c>
/// TRANSPLANTED behind the three seams — <see cref="IAlertEngineSettings"/> (thresholds),
/// <see cref="IAlertReadAdapter"/> (collected feeds), <see cref="IAlertStateStore"/>
/// (restart-surviving watermarks) — with every fired alert emitted through
/// <see cref="IAlertDeliverer"/>. Same alert order, same gating order per alert
/// (enabled flag → data fetch → threshold compare → edge-trigger state → mute check → cooldown →
/// deliver → record state), same edge-trigger/cooldown/mute semantics, line-cited per check.
/// The headless Darling service is the first consumer; Lite forwards in a later slice.
/// <para>
/// Deliberate NON-transplants (UI-coupled Lite behavior that stays app-side):
/// tray toast RENDERING and the <c>_trayService</c> null gate (the per-metric toast BODY ships as
/// <see cref="AlertOutcome.ShortMessage"/> because it needs per-row data the other display fields
/// don't carry); the server-tab badge flags (#754/#749 <c>_badgeLowDisk</c>/<c>_badgeFailedJob</c>
/// + acknowledgement clearing — the two standing conditions they derive from are surfaced on the
/// returned <see cref="AlertSweepResult"/>); the #1141 Summary-vs-Per-event delivery split (an
/// <see cref="IAlertDeliverer"/> concern per its contract); and the #1236 per-server delivery-mode
/// override (same seam). Lite's tray-only "Resolved"/"Cleared" toasts surface through the optional
/// resolution callback (<see cref="AlertResolution"/>) with Lite's exact strings — they never
/// touch the deliverer because Lite records no history row for them. Line citations per check
/// refer to the pre-forwarding Lite loop (the transplant source, retrievable from git history).
/// </para>
/// <para>
/// Two documented adaptations of the store reads: (1) Lite's loop received precomputed rolling
/// blocking/deadlock counts from its overview summary query; the engine derives them from ONE
/// adapter fetch instead (blocking keeps Lite's XE-preferred count semantics — the XE row count,
/// falling back to the merged count when zero XE rows — and the fetched rows then serve the
/// excluded-database recount and the fired alert's context, so the numbers can't disagree within
/// a sweep). Counts therefore inherit the adapter caps (200/50) and the deadlock read's
/// collection-time window. (2) When the blocking/deadlock fetch itself fails, the engine skips
/// that check for the sweep (state untouched) — mirroring the try/catch-and-move-on shape of
/// Lite's other checks — rather than running the gate against a fabricated zero count, which
/// would reset the watermark and later re-fire.
/// </para>
/// <para>
/// THREAD-SAFETY: the engine is a long-lived singleton per host. Evaluations for the SAME server
/// are serialized internally (per-key gate), so a host that overlaps sweeps cannot interleave one
/// server's state updates; DIFFERENT servers may evaluate concurrently (all state lives in
/// concurrent dictionaries). Hosts should still call sequentially per server — the gate is a
/// guarantee, not an invitation.
/// </para>
/// </summary>
public sealed class AlertEngine
{
    /* The persisted-watermark row keys (#1145) — Lite's MainWindow.xaml.cs:111-112 constants,
       shared so Lite's existing config_edge_trigger_watermarks rows seed this engine unchanged. */
    public const string BlockingWatermarkMetric = OpenEngineAlerts.BlockingDetectedMetric;
    public const string DeadlockWatermarkMetric = OpenEngineAlerts.DeadlocksDetectedMetric;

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
    /// The rolling window both count gates read, in hours (#1091's "in the last hour"). Named because
    /// #2216's occurrence accumulator has to agree with it: its staleness horizon is what stops a row
    /// stranded by a crash from being trusted on the same fingerprint's NEXT incident, and the only value
    /// that makes that judgement correct is the window itself — inside the window a persisted row is
    /// describing the very events the gauge is still counting, outside it the row cannot be. Two literals
    /// that must match are two literals that will eventually not.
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
    /// The #3497 degrade arm's value: a resolver that THREW gets this instead of null, because the two
    /// mean different things to the card — null says "no resolution was attempted" (render exactly as
    /// before #3497), empty says "a resolution ran and answered nothing" (render the unresolved form,
    /// which still states the Agent-job fact the parse alone establishes and carries the raw marker).
    /// </summary>
    private static readonly IReadOnlyDictionary<AgentJobStepKey, AgentJobStepNames> s_noAgentJobNames =
        new Dictionary<AgentJobStepKey, AgentJobStepNames>();
    private readonly ILogger? _logger;
    private readonly Func<DateTime> _utcNow;

    /// <summary>
    /// Per-(server, check) failure streaks of the log-and-skip arms below, so a store fault that persists writes its stack
    /// once per streak rather than for every check of every server on every sweep (<see cref="FailureStreakLog{TKey}"/>).
    /// The check is named as the read-failure counter names it. A check that runs to the end of its try ends its streak;
    /// a check that skips the sweep (disabled, no row, waiting out a back-off) leaves it as it is.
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
    private readonly ConcurrentDictionary<string, DateTime> _lastDeadlockAlert = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastPoisonWaitAlert = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastRunnableQueueAlert = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastRunnableQueueCollectionTime = new();
    private readonly ConcurrentDictionary<string, bool> _activeRunnableQueueAlert = new();
    /* #7086: a Runnable Queue Warning is held, not paged. Its own stamp and collection marker keep a held row to one per
       cooldown and per new collection, and leave the page cooldown (_lastRunnableQueueAlert) and the escalation tier alone,
       so a Critical right after a held Warning pages at once. */
    private readonly ConcurrentDictionary<string, DateTime> _lastRunnableQueueHeld = new();
    private readonly ConcurrentDictionary<string, DateTime> _heldRunnableQueueCollectionTime = new();
    /* The sweep time of the last EVALUATED Runnable Queue reading per server (round 1 of #5709): a standing alert
       with no evaluation for RunnableQueueEvaluator.StaleIncidentMinutes is resolved, with the reason stated. */
    private readonly ConcurrentDictionary<string, DateTime> _lastRunnableQueueEvaluation = new();
    /* #5641: the highest tier delivered for the open Runnable Queue incident, so a Warning that worsens to Critical
       is delivered at once instead of waiting out the cooldown. Runnable Queue, Client Timeouts (#5640) and the four
       older two-tier alerts (#5715, below) opt in. */
    private readonly TierEscalation _runnableQueueEscalation = new();

    /* #10153: the Wait Pile-up alert, one per server like Poison Wait. The cooldown stamp, the newest collector run fired on (the
       fresh-sample guard), whether an alert stands, and the sweep time of the last evaluated reading (the stale-incident rule). */
    private readonly ConcurrentDictionary<string, DateTime> _lastWaitPileupAlert = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastWaitPileupRunTime = new();
    private readonly ConcurrentDictionary<string, bool> _activeWaitPileupAlert = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastWaitPileupEvaluation = new();

    /* #5715: the same Warning-to-Critical escalation for the four older two-tier alerts, one instance each, keyed like the
       alert's own cooldown dictionary (per server; Volume Free Space is one alert per server, for its worst volume, so its escalation
       is keyed per server too). A failed escalation (#4752) backs off like any failed send: EscalationOpensGate holds it for the
       retry delay while the family and key have an open failure streak. */
    private readonly TierEscalation _cpuEscalation = new();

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
       it: an earlier incident that ended while alerts were suppressed leaves a fire row with no clear row behind it, and the restart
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
       not, put back when no channel received it, dropped when the incident resolves, and seeded on the first sweep after a restart from
       the open fire in the history, the way _lastAlertedFileGrowthObservation is. */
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
    private readonly ConcurrentDictionary<string, bool> _activePoisonWaitAlert = new();
    private readonly ConcurrentDictionary<string, bool> _activeLongRunningQueryAlert = new();
    private readonly ConcurrentDictionary<string, bool> _activeLowDiskAlert = new();
    private readonly ConcurrentDictionary<string, bool> _activeLongRunningJobAlert = new();

    /* Worst free-% captured at the last low-disk alert (#754 follow-up) — Lite's
       MainWindow.xaml.cs:88; gated by LowDiskAlertGate; removed on resolve. */
    private readonly ConcurrentDictionary<string, double> _lastAlertedLowDiskPercent = new();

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

       In-memory only, like the forced-plan memory it copies: a restart empties it, so the first pass after
       one may re-fire once for an observation still in the window — which is exactly what the cooldown
       clock, also emptied, already did before #3636, so the guard never makes a restart noisier than it was. */
    private readonly ConcurrentDictionary<string, Dictionary<string, DateTime>> _lastAlertedFileGrowthObservation = new();
    private readonly ConcurrentDictionary<string, double> _lastAlertedPvsPercent = new();

    /* Rolling-count edge-trigger watermarks (#1091) — Lite's MainWindow.xaml.cs:103-104;
       persisted through IAlertStateStore on change (#1145). */
    private readonly ConcurrentDictionary<string, int> _lastAlertedBlockingCount = new();
    private readonly ConcurrentDictionary<string, int> _lastAlertedDeadlockCount = new();

    /* #4752: consecutive fires per (family, key) whose every channel failed. Grows the retry delay in
       AfterFire (1, 2, 4 ... minutes, capped at the cooldown) and is dropped by the next fire that reached
       an operator, or by a failure more than twice the cooldown after the last one. Every fire site in this
       engine calls AfterFire, so every SQL Server alert family is covered. In memory only: a restart starts
       the backoff over, which is the safe direction. */
    private readonly FailedSendBackoff _failedSends = new();

    /* Newest already-alerted failed-job run time (SERVER-LOCAL) — Lite's MainWindow.xaml.cs:96;
       persisted through IAlertStateStore on change (#1145 parity). */
    private readonly ConcurrentDictionary<string, DateTime> _lastAlertedFailedJobTime = new();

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

    /// <summary>#8890: per server, the newest error time the Severe Error check fired for, seeded once from <see cref="IAlertStateStore"/> so a host restart
    /// cannot repeat an error.</summary>
    private readonly ConcurrentDictionary<string, SevereErrorFired> _severeErrorFired = new();

    /// <summary>#8890: per server and error number, when the Severe Error alert last fired, so a burst of the same error is one message per cooldown.</summary>
    private readonly ConcurrentDictionary<(string ServerKey, int ErrorNumber), DateTime> _lastSevereErrorAlert = new();

    /// <summary>#8890: per server and error number, the errors that arrived while the number was inside its cooldown. The next message for the number carries
    /// them, and they go out on their own when the cooldown ends with no newer error. In memory only: a host restart drops them.</summary>
    private readonly ConcurrentDictionary<(string ServerKey, int ErrorNumber), List<SevereErrorEventInfo>> _heldSevereErrors = new();
    private readonly ConcurrentDictionary<string, DateTime> _lastForcePlanAlert = new();

    /// <summary>#7086: how long after a plan's FIRST failure a second failure of the same plan counts as a repeat and pages.</summary>
    public static readonly TimeSpan ForcePlanRepeatWindow = TimeSpan.FromHours(24);

    /* #7086: the observation each plan first failed on, keyed like _lastForcePlanAlert. It outlives the plan's active
       entry on purpose: "failed once, recovered, failed again the next day" is a repeat only if the first failure is
       remembered across the recovery. In memory like the rest of this family, so a restart forgets it and the first
       failure after a restart is held again. */
    private readonly ConcurrentDictionary<string, DateTime> _forcePlanFirstFailure = new();

    /// <summary>
    /// One forced plan the engine currently holds active (#2157), with the #3579 observation memory. Mutable
    /// by design: the pass updates it in place under the per-server evaluation gate, the same way the
    /// database-state family mutates its per-server HashSet.
    /// </summary>
    private sealed class ForcePlanActivePlan
    {
        public ForcePlanActivePlan(ForcePlanFailureInfo lastSeen)
        {
            LastSeen = lastSeen;
        }

        /// <summary>The row most recently returned for this plan — the identity the recovery message is
        /// named from. Refreshed every pass the plan appears.</summary>
        public ForcePlanFailureInfo LastSeen { get; set; }

        /// <summary>The <see cref="ForcePlanFailureInfo.ObservedAtUtc"/> of the row this plan last FIRED on
        /// (#3579), or null when it has not fired since it entered the active set or the adapter supplied no
        /// stamp. Set on fire only — including a muted fire, which stamps it exactly as it stamps the
        /// cooldown — never on a pass that merely saw the plan.</summary>
        public DateTime? LastAlertedObservedAtUtc { get; set; }

        /// <summary>#7086: true once a page went out for this plan (a muted fire counts, as it stamps the cooldown).
        /// A recovery is announced only for a plan somebody was told about.</summary>
        public bool Paged { get; set; }

        /// <summary>#7086: the observation this plan was last held on, so one held row is written per collection.</summary>
        public DateTime? LastHeldObservedAtUtc { get; set; }

        /// <summary>#7086: the newest observation judged for repetition, and the verdict, so a re-read of the same
        /// collection keeps the verdict instead of counting itself as a second failure.</summary>
        public DateTime? LastJudgedObservedAtUtc { get; set; }

        public bool IsRepeat { get; set; }
    }

    /// <param name="settings">Live threshold surface — read every sweep, never cached.</param>
    /// <param name="readAdapter">The collected alert feeds (slice B seam).</param>
    /// <param name="stateStore">Restart-surviving watermark persistence (#1145).</param>
    /// <param name="deliverer">Record-and-send seam — the engine never touches SMTP/history itself.</param>
    /// <param name="isAlertMuted">
    /// Mute check — Lite/Darling pass <c>MuteRuleService.IsAlertMuted</c>. A muted alert is still
    /// delivered to the deliverer (flagged <see cref="AlertOutcome.Muted"/>) so the host records
    /// it without sending, exactly Lite's flow.
    /// </param>
    /// <param name="digestWindowReason">
    /// #7083: Darling passes <c>MuteRuleService.DigestWindowReason</c>. When a digest rule's window is open for the fire and no
    /// mute rule matched, the fire is delivered with <see cref="AlertOutcome.Hold"/> set to that reason and recorded as a digest
    /// row instead of paging. Null (Lite, whose mute rules have no schedule) never holds.
    /// </param>
    /// <param name="failedJobsFetcher">
    /// The live msdb failed-jobs feed (serverKey, lookbackMinutes, ct) — NOT a collected read, so
    /// it stays host-supplied: hosts run <see cref="FailedJobsQuery"/> on their own connections
    /// and degrade failures to an empty list. Null disables the failed-jobs check entirely.
    /// </param>
    /// <param name="agentJobStepResolver">
    /// #3497's live msdb job-name lookup (serverKey, parsed job/step keys, ct) — host-supplied for the
    /// same reason as <paramref name="failedJobsFetcher"/>: job names live in the monitored server's
    /// msdb, not in any collected table. Hosts run <see cref="AgentJobStepQuery.BuildSql"/> on their own
    /// connections and degrade every failure (permission denied, transient, deleted job) to an empty
    /// map. Called only inside the Long-Running Query FIRE branch — one msdb round trip per delivered
    /// card, never per sweep — and only for sessions whose program_name parses as an Agent job step.
    /// Null disables the annotation entirely: the card renders byte-identically to before #3497.
    /// </param>
    /// <param name="resolutionCallback">
    /// Optional condition-recovered hook (see <see cref="AlertResolution"/>). Null = resolutions
    /// are tracked but not reported (state transitions still occur).
    /// </param>
    /// <param name="logger">Optional diagnostics logger.</param>
    /// <param name="utcNow">Test seam for the cooldown clock; production leaves it null (UtcNow).</param>
    /// <param name="readFailures">
    /// Where a SWALLOWED condition read is counted (#3013). Every per-check catch below logs and skips —
    /// correctly, because firing on absent evidence fabricates an alert and resolving on it fabricates a
    /// recovery — but the skip reached no surface a person reads, so the alert pass could go blind one
    /// condition at a time behind a green health read. Null leaves the counting off and changes nothing
    /// else; production passes <see cref="AlertReadFailureCounter.Shared"/>, and tests that want to
    /// observe the counting pass their own instance rather than touching that one.
    /// </param>
    /// <param name="escalationSeedReader">
    /// #5715 part B: the alert-history read that seeds the six <see cref="TierEscalation"/> instances across a restart
    /// (<see cref="EscalationSeed.ReaderFor"/> over the host's <see cref="IAlertHistoryStore"/>). Called once per server key
    /// and family per process, at the start of that server's sweep. A throw is logged and counted, seeds nothing and is
    /// retried on the next sweep until the seed ends (a read succeeds, the process touches the key, or one cooldown passes
    /// since the engine was built); null leaves the tier in memory only.
    /// </param>
    /// <param name="overrides">
    /// #5910: per-server and per-database threshold overrides. Every <see cref="AlertThresholdKey"/> member of
    /// <paramref name="settings"/> is read through <see cref="IAlertThresholdOverrides.Resolve"/>, with the database
    /// passed only for a key whose scope allows one. Null (Lite, which stays advise-only) is the engine before #5910:
    /// every threshold is the global setting.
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
    /// #5910: the value of a tunable threshold for <paramref name="serverKey"/>, or for <paramref name="database"/> on
    /// that server. Every read of an <see cref="AlertThresholdKey"/> member goes through here. With no overrides it is
    /// the global setting, exactly as before. With overrides it is what <see cref="IAlertThresholdOverrides.Resolve"/>
    /// answers, and the database is passed on only for a key whose scope allows one, so a database-level override
    /// can never move a server-scoped check. A throwing override is logged and the global value applies: losing the
    /// whole check, or the whole sweep for a read outside a check's catch, to one bad override would hide more than
    /// it protects.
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

    /// <summary>#5715 part B: the history reader that seeds <see cref="TierEscalation"/> across a restart; null leaves the tier in-memory only.</summary>
    private readonly Func<EscalationSeedQuery, CancellationToken, Task<AlertSeverityLevel?>>? _escalationSeedReader;

    private readonly (string Metric, string ResolutionTitle, bool CountMuted, bool TierlessRowIsWarning, TierEscalation Escalation)[] _escalationSeedFamilies;

    /// <summary>#7068: the history reader that tells a worsening-gated alert (Volume Free Space, Version Store (PVS)) its
    /// incident is already open after a restart; null leaves that state in memory only.</summary>
    private readonly Func<OpenFireQuery, CancellationToken, Task<AlertHistoryStanding>>? _openFireReader;

    /// <summary>
    /// #7068: the fire row of an incident that was open when this engine started, for the first sweep that finds the
    /// condition. The worsening gate's last-alerted level, its cooldown stamp and (Volume Free Space) its tier are all
    /// in memory, so a service restart in the middle of a standing condition read it as new and wrote a fresh history row,
    /// logged a fresh trigger and sent it again. Returns null when no reader is wired, when the history holds no open fire,
    /// or when the read failed (logged and counted: an annotation, never a suppression). The caller applies the row only when
    /// it names the volume or database now being judged, and runs this only on the first sweep of the process that sees the
    /// condition, so a fire this process made, or a clear it saw, always wins.
    /// </summary>
    private async Task<AlertHistoryFire?> ReadStandingFireAsync(string key, string metric, string resolutionTitle, CancellationToken ct) =>
        (await ReadStandingAsync(key, metric, resolutionTitle, ct))?.NewestOpen();

    /// <summary>#7068: the same read as <see cref="ReadStandingFireAsync"/> with every fire and clear row, for the alerts that judge
    /// each file or plan by its own row (<see cref="AlertHistoryStanding.OpenFor"/>). Null on no reader or a failed read.</summary>
    private async Task<AlertHistoryStanding?> ReadStandingAsync(
        string key, string metric, string resolutionTitle, CancellationToken ct, bool countMuted = true)
    {
        if (_openFireReader is null)
        {
            return null;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            return await _openFireReader(new OpenFireQuery(key, metric, new[] { resolutionTitle }, _engineStartUtc, countMuted), ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Could not read the open {Metric} incident from alert history for {ServerKey} after {ElapsedMs} ms; a standing condition may be announced again after this restart: {Message}", metric, key, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "standing incident seed", readClock.ElapsedMilliseconds);
            return null;
        }
    }

    /// <summary>#7068: the metrics (with their server key) whose observation guard has been seeded, or has seen the condition clear, this process.</summary>
    private readonly ConcurrentDictionary<string, bool> _observationGuardSeeded = new(StringComparer.Ordinal);

    /// <summary>
    /// #7068: the open fire of a per-observation alert (Force Plan Failures, Database File Growth) for the FIRST sweep of this
    /// process that finds the condition, or null on every later one. The guard that keeps a standing condition from firing again
    /// (the observation each plan or file last fired on) and the cooldown stamp are in memory, so a restart read every standing
    /// plan or file as news. One read per server and metric, of every fire and clear row: each plan or file is judged by the
    /// newest open row that names it (<see cref="AlertHistoryStanding.OpenFor"/>), and one the history does not name is news.
    /// </summary>
    private async Task<AlertHistoryStanding?> ReadFirstStandingAsync(string key, string metric, string resolutionTitle, CancellationToken ct) =>
        _observationGuardSeeded.TryAdd(metric + "|" + key, true)
            ? await ReadStandingAsync(key, metric, resolutionTitle, ct)
            : null;

    /// <summary>#7068: the condition did not stand on this sweep, so a row left open in the history from before this process
    /// is not its own (a clear while the service was down writes none). Returns true so it can lead the clear branch's condition.</summary>
    private bool NoteObservationClear(string key, string metric)
    {
        _observationGuardSeeded.TryAdd(metric + "|" + key, true);
        return true;
    }

    /// <summary>#7068: true when the fire row's context carries the dedup key of the volume or database now being judged.</summary>
    private static bool FireNamesIncident(AlertHistoryFire fire, IReadOnlyList<AlertIncident> incidents) =>
        incidents.Count > 0 && AlertContextSerializer.ContextJsonContainsDedupKey(fire.ContextJson, incidents[0].DedupKey);

    /// <summary>#5715 round 1: when this engine was built. History rows at or after it are this process's own; the seed reads
    /// only rows before it, and a family's seed ends one cooldown after it (every earlier row is then outside the window).</summary>
    private readonly DateTime _engineStartUtc;

    /// <summary>(server key, metric) pairs whose seed read has completed, so each is read once per process. A failed read is not added.</summary>
    private readonly ConcurrentDictionary<(string Key, string Metric), bool> _escalationSeeded = new();

    /// <summary>#3013: the swallowed-read counter, or null when nothing is counting.</summary>
    private readonly AlertReadFailureCounter? _readFailures;

    /// <summary>
    /// Runs one full alert sweep for one server — Lite's <c>CheckPerformanceAlerts(summary)</c>.
    /// Per-server serialized (see class remarks). Channel/store failures never escape (the
    /// deliverer and state store contracts absorb them; per-check fetch failures are logged and
    /// skip that check for the sweep); only cancellation propagates. Returns what the sweep
    /// OBSERVED (see <see cref="AlertSweepResult"/>) so interactive hosts can drive their
    /// standing-condition badges; headless hosts ignore the result.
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
        await EnsureWatermarksSeededAsync(key, ct);

        await CheckCpuAsync(snapshot, key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        /* On an Azure SQL Database master target, blocking and deadlock events for databases monitored as
           their own targets alert on those targets; the user's excluded list is extended with them here. */
        IReadOnlyList<string> blockingDeadlockExcluded = snapshot.SeparatelyMonitoredDatabases is { Count: > 0 } separate
            ? _settings.ExcludedDatabases.Concat(separate).Distinct(StringComparer.OrdinalIgnoreCase).ToList()
            : _settings.ExcludedDatabases;
        await CheckBlockingAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, blockingDeadlockExcluded, ct);
        await CheckDeadlocksAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, blockingDeadlockExcluded, ct);
        await CheckPoisonWaitsAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckRunnableQueueAsync(snapshot, key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckWaitPileupAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckAttentionAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckLongRunningQueriesAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        await CheckTempDbSpaceAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckTempDbLogSpaceAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckTempDbGrowthFitAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        bool lowDiskConditionPresent = await CheckLowDiskAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        await CheckPvsPressureAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        await CheckFileGrowthAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        await CheckAnomalousJobsAsync(key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        bool failedJobConditionPresent = await CheckFailedJobsAsync(snapshot, key, serverName, snapshot.ServerId, snapshot.FingerprintServerName, now, alertCooldown, suppressed, ct);
        await CheckDatabaseStateAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckForcePlanFailuresAsync(key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);
        await CheckInstanceEventsAsync(snapshot, key, serverName, snapshot.ServerId, suppressed, ct);
        await CheckSevereErrorsAsync(snapshot, key, serverName, snapshot.ServerId, now, alertCooldown, suppressed, ct);

        return new AlertSweepResult(true, lowDiskConditionPresent, failedJobConditionPresent);
    }

    /* ---------------- watermark seeding (#1145) ---------------- */

    /// <summary>
    /// Per-key twin of Lite's startup <c>SeedEdgeTriggerWatermarksAsync</c>
    /// (MainWindow.xaml.cs:1563-1594): loads the persisted blocking/deadlock count watermarks and
    /// the failed-job time watermark before this server's first sweep, so a host restart doesn't
    /// re-fire (and re-post webhooks for) events still lingering in the rolling window. Seeded
    /// once per key. A failure of the failed-job and persistence reads logs and proceeds unseeded, exactly like Lite. The blocking
    /// and deadlock count watermarks are the exception (#7295): they are seeded by <see cref="EnsureCountWatermarksSeededAsync"/>,
    /// which does not give up on a failed read.
    /// </summary>
    private async Task EnsureWatermarksSeededAsync(string key, CancellationToken ct)
    {
        await EnsureCountWatermarksSeededAsync(key, ct);

        /* #7295: each of these seeds is marked done only after its own load worked (a row or no row). A load that cannot read the
           store leaves its step open, the check that depends on it skips this sweep, and the load is tried again on the next. */
        await SeedStepAsync(key, FailedJobSeedStep, "failed-job watermark", async () =>
        {
            var failedJob = await _stateStore.LoadFailedJobWatermarkAsync(key);
            if (failedJob.HasValue)
            {
                _lastAlertedFailedJobTime[key] = failedJob.Value;
            }
        }, ct);

        /* #3282: the CPU persistence gate's record, seeded here for the same reason the watermarks
           are, so the first post-restart sweep knows an incident is already open (and does not
           re-announce it) and resumes the streak instead of restarting it. A store with no row hands
           back null and the subject starts at AlertPersistenceRecord.Initial, which is also what a
           host with no persistence gets; either way the gate arms from zero rather than misfiring. */
        await SeedStepAsync(key, CpuSeedStep, "CPU persistence record", async () =>
        {
            var cpuPersistence = await _stateStore.LoadAlertPersistenceAsync(key, CpuPersistenceMetric);
            if (!cpuPersistence.HasValue)
            {
                return;
            }

            _cpuPersistence[key] = cpuPersistence.Value;

            /* An incident that was ALREADY OPEN gets its cooldown clock stamped as if it had just been
               announced. The persisted Firing bit stops the gate producing a second rising edge, but
               the cooldown dictionaries are in-memory by design (see their field comment), so an empty
               clock plus a still-breaching condition would deliver the standing-condition REMINDER on
               the first post-restart sweep: an identical High CPU message seconds after a restart,
               which is a re-announcement whatever it is called internally. Stamping makes the
               reminder wait a full cooldown, which is what an operator who already has the incident
               open would expect. Nothing can be lost: if the condition is still breaching when the
               cooldown elapses the reminder fires then, and if it cleared while the service was down
               the first ClearSamples clear samples resolve it. */
            if (cpuPersistence.Value.State.Firing)
            {
                _lastCpuAlert[key] = _utcNow();
                _cpuRestoredOpen[key] = true;

                int? openedMinutes = null;
                var openedClock = Stopwatch.StartNew();
                try
                {
                    openedMinutes = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, CpuIncidentOpenedMetric);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    /* #7295: the load throws on a failed read now. A missing opened time was always survivable (the incident then
                       reads as opened at its first sweep here), and it must not cost the CPU record already restored above. */
                    _logger?.LogError(ex, "Could not read when the CPU incident for {ServerKey} opened after {ElapsedMs} ms: {Message}", key, openedClock.ElapsedMilliseconds, ex.Message);
                    _readFailures?.RecordReadFailure(key, "CPU incident opened-time seed", openedClock.ElapsedMilliseconds);
                }

                if (openedMinutes is > 0)
                {
                    _cpuIncidentOpenedUtc[key] = DateTime.UnixEpoch.AddMinutes(openedMinutes.Value);
                }
            }
        }, ct);

        /* #3653 (A5): the tempdb Space gate's record: the same seed, the same cooldown stamp on an
           already-open incident, for the same reasons the CPU block above states; a second metric name
           is a second row in the same (server, metric) table, so nothing new is stored and no rung was
           needed. */
        await SeedStepAsync(key, TempDbSeedStep, "tempdb space persistence record", async () =>
        {
            var tempDbPersistence = await _stateStore.LoadAlertPersistenceAsync(key, TempDbSpacePersistenceMetric);
            if (tempDbPersistence.HasValue)
            {
                _tempDbPersistence[key] = tempDbPersistence.Value;
                if (tempDbPersistence.Value.State.Firing)
                {
                    _lastTempDbSpaceAlert[key] = _utcNow();
                }
            }
        }, ct);

        /* #8881: the TempDB Log Space gate's record, seeded the same way under its own metric name: a second row in the same
           (server, metric) table, so nothing new is stored and no rung was needed for the state. */
        await SeedStepAsync(key, TempDbLogSeedStep, "tempdb log space persistence record", async () =>
        {
            var tempDbLogPersistence = await _stateStore.LoadAlertPersistenceAsync(key, TempDbLogSpacePersistenceMetric);
            if (tempDbLogPersistence.HasValue)
            {
                _tempDbLogPersistence[key] = tempDbLogPersistence.Value;
                if (tempDbLogPersistence.Value.State.Firing)
                {
                    _lastTempDbLogSpaceAlert[key] = _utcNow();
                }
            }
        }, ct);

        /* #8882: the TempDB Growth Won't Fit gate's record, seeded the same way under its own metric name: another row in the same
           (server, metric) table, so nothing new is stored and no rung was needed for the state. */
        await SeedStepAsync(key, TempDbGrowthFitSeedStep, "tempdb growth fit persistence record", async () =>
        {
            var growthFitPersistence = await _stateStore.LoadAlertPersistenceAsync(key, TempDbGrowthFitPersistenceMetric);
            if (growthFitPersistence.HasValue)
            {
                _tempDbGrowthFitPersistence[key] = growthFitPersistence.Value;
                if (growthFitPersistence.Value.State.Firing)
                {
                    _lastTempDbGrowthFitAlert[key] = _utcNow();
                }
            }
        }, ct);

        /* #3653 (A5, Q4): the Blocking Wait Time gate's record: the third row under the third metric name,
           same seed, same cooldown stamp on an already-open incident, same reasons. */
        await SeedStepAsync(key, BlockingWaitSeedStep, "blocking wait persistence record", async () =>
        {
            var blockingWaitPersistence = await _stateStore.LoadAlertPersistenceAsync(key, BlockingWaitPersistenceMetric);
            if (blockingWaitPersistence.HasValue)
            {
                _blockingWaitPersistence[key] = blockingWaitPersistence.Value;
                if (blockingWaitPersistence.Value.State.Firing)
                {
                    _lastBlockingWaitAlert[key] = _utcNow();
                }
            }
        }, ct);
    }

    /// <summary>
    /// #7295: runs one seed load and marks the step done for the key only when it worked. A store that cannot be read is logged and
    /// counted, leaves the step open, and the check that depends on it skips the sweep (<see cref="IsSeeded"/>). The
    /// <see cref="SeedLoadCap.MaxFailedLoads"/>th failed read in a row for the step marks it done with nothing loaded, so the check
    /// runs from an empty seed (at worst one duplicate page) instead of waiting out the failure. Only cancellation propagates.
    /// </summary>
    private async Task SeedStepAsync(string key, string step, string what, Func<Task> load, CancellationToken ct)
    {
        if (_seededSteps.ContainsKey((key, step)))
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            await load();
            _seededSteps[(key, step)] = true;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to seed the {What} for {ServerKey} after {ElapsedMs} ms; the check that needs it is skipped and the read is tried again on the next sweep: {Message}", what, key, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "edge-trigger watermark seed", readClock.ElapsedMilliseconds);
            if (_seedLoadCap.RecordFailedLoad(_logger, _stateStore.GetType().Name, key, what, ex))
            {
                _seededSteps[(key, step)] = true;
            }
        }
    }

    private bool IsSeeded(string key, string step) => _seededSteps.ContainsKey((key, step));

    /// <summary>
    /// #7295: loads the saved blocking and deadlock count watermarks, both before either is applied, and marks the key seeded
    /// only when both reads worked (a row or no row). A store that cannot be read throws, and an empty store answers null; the two
    /// used to look the same, so the key was marked seeded with a watermark of 0 and counts a page had carried were paged again once
    /// the cooldown ran out. A failed read is logged and counted, leaves the key unseeded, and the sweep skips this server's blocking
    /// and deadlock checks (<see cref="CheckBlockingAsync"/>, <see cref="CheckDeadlocksAsync"/>) until a later sweep reads them. The
    /// <see cref="SeedLoadCap.MaxFailedLoads"/>th failed sweep in a row marks the key seeded with both watermarks left empty, so the two
    /// checks run (at worst one duplicate page) instead of waiting out a standing failure.
    /// Nothing else is held back: the other checks do not depend on these two values. Only cancellation propagates.
    /// </summary>
    private async Task EnsureCountWatermarksSeededAsync(string key, CancellationToken ct)
    {
        if (_countWatermarksSeeded.ContainsKey(key))
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            var blocking = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, BlockingWatermarkMetric);
            readClock.Restart();
            var deadlock = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, DeadlockWatermarkMetric);
            if (blocking.HasValue)
            {
                _lastAlertedBlockingCount[key] = blocking.Value;
            }

            if (deadlock.HasValue)
            {
                _lastAlertedDeadlockCount[key] = deadlock.Value;
            }

            _countWatermarksSeeded[key] = true;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to seed the blocking and deadlock count watermarks for {ServerKey} after {ElapsedMs} ms; those two checks are skipped and the read is tried again on the next sweep: {Message}", key, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "blocking and deadlock count watermark seed", readClock.ElapsedMilliseconds);
            if (_seedLoadCap.RecordFailedLoad(_logger, _stateStore.GetType().Name, key, CountWatermarkSeedStep, ex))
            {
                _countWatermarksSeeded[key] = true;
            }
        }
    }

    /// <summary>
    /// #5715 part B: seeds the six <see cref="TierEscalation"/> instances from the alert history, once per server key
    /// per process, at the start of that server's sweep and before any family evaluates. After a restart in the middle
    /// of an incident the engine would otherwise not know a Warning was delivered, and the email and webhook cooldowns
    /// (seeded from the same history) would hold the first Critical for the rest of the Warning's window.
    /// <para>The window is the family's cooldown: older than that the bypass changes nothing, so nothing older is read.
    /// Only rows from before the engine started count (<c>_engineStartUtc</c>, exclusive), only a Warning seeds, and the
    /// seed for a key ends when a read succeeds, when this process has touched the key (<see cref="TierEscalation.IsTouched"/>),
    /// or one cooldown after the engine started. A fire this process already made therefore always wins.</para>
    /// <para>A failed read is an annotation, never a suppression: it is logged and counted, seeds nothing, and does not
    /// stop the sweep; that family is read again on the next sweep. Only cancellation propagates.</para>
    /// </summary>
    private async Task EnsureEscalationSeededAsync(string key, DateTime now, TimeSpan alertCooldown, CancellationToken ct)
    {
        if (_escalationSeedReader is null || alertCooldown <= TimeSpan.Zero)
        {
            return;
        }

        var sinceUtc = now - alertCooldown;
        foreach (var (metric, resolutionTitle, countMuted, tierlessRowIsWarning, escalation) in _escalationSeedFamilies)
        {
            if (_escalationSeeded.ContainsKey((key, metric)))
            {
                continue;
            }

            /* The seed for (key, family) ends at the first of: a read succeeds; this process Recorded or Closed the key
               (an incident it already ran or finished, which a late success must not reach into); one cooldown since the
               engine started (every row from before it is now outside the window, so a read could only return nothing).
               That also bounds the retry when the store is unreachable. */
            if (escalation.IsTouched(key) || now - _engineStartUtc >= alertCooldown)
            {
                _escalationSeeded[(key, metric)] = true;
                continue;
            }

            var readClock = Stopwatch.StartNew();
            try
            {
                var tier = await _escalationSeedReader(
                    new EscalationSeedQuery(key, metric, resolutionTitle, sinceUtc, _engineStartUtc, countMuted, tierlessRowIsWarning), ct);

                /* Only a Warning seeds: a seeded Critical never creates an escalation (IsEscalation is tier > highest) and,
                   because Record keeps the higher tier, could only cancel the NEXT incident's Warning-to-Critical one. A
                   repeated Critical after a restart is a plain first fire, which the history-seeded email and webhook
                   cooldowns already hold. The engine drops anything else here, whatever the reader hands back. */
                /* #7085: High CPU is the exception. It no longer repeats after a cooldown, so an incident whose Critical went out
                   before the restart must remember it, or a dip to Warning and a return to Critical would page that Critical twice. */
                if (tier is { } seeded
                    && (seeded == AlertSeverityLevel.Warning || (seeded == AlertSeverityLevel.Critical && metric == CpuPersistenceMetric))
                    && !escalation.IsTouched(key))
                {
                    escalation.Restore(key, seeded);
                }

                _escalationSeeded[(key, metric)] = true;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Could not read the {Metric} tier from alert history for {ServerKey} after {ElapsedMs} ms; a Warning-to-Critical escalation across a restart is not seeded this sweep: {Message}", metric, key, readClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(key, "escalation tier seed", readClock.ElapsedMilliseconds);
            }
        }
    }

    /* ---------------- CPU (Lite AlertEngine.cs:62-114) ---------------- */

    /// <summary>
    /// Consecutive breaching CPU SAMPLES required before High CPU is an incident (#3282). Three, which is
    /// about three minutes: the SQL Server figure comes off the SCHEDULER_MONITOR ring buffer, whose
    /// entries are about a minute apart (<c>CpuUtilizationCollector</c>'s own #2749 note measures "a real
    /// ~60s gap to the next"), and the <c>cpu_utilization</c> collector is scheduled every minute.
    ///
    /// <para><b>Derived from the measured excursion lengths, not picked.</b> Every High CPU / CPU Resolved
    /// pair delivered on a 42-server fleet in the 24 hours to 2026-09-11 was between 42 and 147 seconds
    /// long, median 87 s; the worst of them held at or above the 80% bar for exactly two consecutive
    /// one-minute samples before falling back to a 20% baseline. #3282 measured the same shape
    /// independently (55 s and 87 s on SQL Server, a 30-second pair, and one target at 99% back to 23%
    /// inside two minutes). Three samples is therefore the first bar above all of it, and the shortest
    /// excursion that could still be TRUE when a human opens the message — which is the only thing that
    /// makes a CPU page actionable rather than archaeology.</para>
    ///
    /// <para>Deliberately a constant rather than a setting, following <c>PostgresAlertEvaluator</c>'s
    /// stated position for its own thresholds: the product adds configuration when someone wants a
    /// different number, not speculatively, and a knob here means a new <c>config_alert_settings</c>
    /// column, a migration, a required <see cref="IAlertEngineSettings"/> member, Settings-window work and
    /// MCP plumbing. Half of that is worse than none: #3314 is open precisely because a
    /// delivery-governing number exists in the store and is unreachable from
    /// <c>get_alert_settings</c>/<c>update_alert_settings</c>, and adding a second such number is the one
    /// outcome to avoid. Public so it can be cited and pinned, and so raising it is a one-line diff.</para>
    /// </summary>
    public const int CpuBreachSamples = 3;

    /// <summary>
    /// Consecutive clearing CPU samples required to resolve an open High CPU incident (#3282). Two, and
    /// deliberately fewer than <see cref="CpuBreachSamples"/>: the two costs are not symmetric. A late
    /// resolve leaves a stale open incident, which is mildly annoying; an early resolve announces a
    /// recovery that the next sample contradicts, and a resolve/fire pair is exactly the noise this issue
    /// exists to remove. Two is the smallest value that survives one sample dipping under the bar during a
    /// real saturation event (#3282's "fired at 99% and resolved to 23% within two minutes" is that shape);
    /// three would hold incidents open a further minute and buy nothing.
    /// </summary>
    public const int CpuClearSamples = 2;

    /// <summary>
    /// Consecutive breaching samples that open a SQL Server High CPU incident (#7085): five, which at the
    /// one-minute CPU sample cadence is five minutes of CPU at or over the bar. Three (<see cref="CpuBreachSamples"/>)
    /// still paged on isolated spikes of one to six minutes that ended on their own: 19 of the 58 High CPU
    /// pages in a 14-day field review of one store. <see cref="CpuBreachSamples"/> keeps its 3 for the
    /// PostgreSQL target gate, which has its own cadence and its own issue.
    /// </summary>
    public const int SqlCpuBreachSamples = 5;

    /// <summary>
    /// Consecutive samples with capacity at or over the bar and instance CPU under it that open a "Capacity at ceiling" incident
    /// on a serverless PostgreSQL target (#9501). Five, like <see cref="SqlCpuBreachSamples"/>: a touch of one or two minutes
    /// is how the platform scales and is not worth an alert, a ceiling held for five is. It clears after
    /// <see cref="CpuClearSamples"/>. The High CPU gate keeps <see cref="CpuBreachSamples"/> for the case where instance CPU is
    /// also at the bar.
    /// </summary>
    public const int PgCapacityCeilingSamples = 5;

    /// <summary>The (server, metric) key the "Capacity at ceiling" gate is persisted under, the same string the mute context and the
    /// history row use (#9501).</summary>
    public const string PgCapacityCeilingMetric = AlertFamily.CapacityAtCeilingMetric;

    /// <summary>
    /// How long CPU must stay under the bar, in sample time, before an open SQL Server High CPU incident
    /// clears and CPU Resolved goes out (#7085). Time, not a sample count, so it does not depend on the
    /// collector's cadence. Measured from the first sample under the bar to the sample that completes the
    /// span, so at a one-minute cadence it is sixteen samples in a row. One server paged 22 times in three
    /// mornings because two clear samples closed the incident and the next three breaching samples
    /// opened it again. While the incident is held open, a new run over the bar does not page; only a rise to
    /// a higher tier does (see <c>FireCpuAsync</c>).
    /// </summary>
    public static readonly TimeSpan SqlCpuClearHold = TimeSpan.FromMinutes(15);

    /// <summary>
    /// The (server, metric) key the CPU gate's state is persisted under. The SAME string the mute context,
    /// the history row and the resolve all use, so an operator reading <c>config_alert_log</c> and an
    /// operator reading the persistence table are looking at one metric, not two spellings of it.
    /// </summary>
    public const string CpuPersistenceMetric = OpenEngineAlerts.HighCpuMetric;

    /// <summary>
    /// #7085: the edge-trigger watermark row that holds when the open High CPU incident began, as whole minutes since the Unix epoch
    /// (an int, so no column or rung is needed). Written at the incident's rising edge and read after a restart, so the restart seed
    /// counts only the delivered rows of the incident that is open, not an older one that closed without a clear row.
    /// </summary>
    public const string CpuIncidentOpenedMetric = "High CPU incident opened";

    /// <summary>
    /// Consecutive breaching tempdb Space SAMPLES required before the reserved percentage is an incident
    /// (#3653 A5). Three collected samples: at the shipped <c>tempdb_stats</c> cadence of one minute that is
    /// about three minutes, and at the light tier's five-minute cadence about fifteen — the count is per
    /// COLLECTION, never per 30 s alert sweep, because <see cref="TempDbSpaceInfo.CollectionTimeUtc"/>
    /// keeps a re-read of the last row from counting twice (the same fresh-sample rule the CPU gate uses).
    ///
    /// <para><b>Derived from the measured flap, not picked.</b> Measured on one production store class —
    /// 43 servers over 14 days: one server fired tempdb Space at or above the 80% bar 22 times, and EVERY
    /// run was 1–4 breaching samples spanning at most 206 seconds before the percentage fell back under the
    /// bar. Twenty-two pages and twenty-two resolves in two weeks about a tempdb that was never in trouble
    /// for longer than three and a half minutes. K = 3 keeps 2 of those 22: the two runs that held for
    /// three or more consecutive collections, which are the only two an operator could still have seen
    /// as TRUE when the message arrived. K = 2 would have kept the two-sample runs too, which is most of
    /// the noise; K = 4 would have dropped both real ones and bought nothing the measurement asked for.</para>
    ///
    /// <para>The pre-gate arm fired on the FIRST breaching read and resolved on the first clear one, which
    /// is precisely the shape the 22 fire/resolve pairs describe. Same reasoning as
    /// <see cref="CpuBreachSamples"/> for why this is a constant and not a knob: the number is a
    /// measurement, not a preference, and a setting here is a store column, a rung, a settings member and
    /// MCP plumbing that #3314 already shows the cost of doing by halves.</para>
    /// </summary>
    public const int TempDbSpaceBreachSamples = 3;

    /// <summary>
    /// Consecutive clearing tempdb Space samples required to resolve an open incident (#3653 A5). ONE,
    /// which is the pre-gate behaviour kept on purpose: the arm has always announced the resolve on the
    /// first read under the bar, and this change touches only the rising edge.
    ///
    /// <para><b>Why not the CPU gate's two.</b> <see cref="CpuClearSamples"/> is 2 because #3282 MEASURED the
    /// shape it guards against — a 99% sample followed one minute later by 23% inside a real saturation
    /// event, i.e. one sample dipping under the bar mid-incident. No such measurement exists for tempdb:
    /// the #3653 read counted breach RUNS (1–4 consecutive breaching samples, 22 of them) and said
    /// nothing about dips inside a run, so there is no evidence that a resolve here is ever contradicted
    /// by the next sample. Reserved tempdb is also a slower gauge than scheduler CPU — it moves when
    /// allocation units are freed, not per ring-buffer tick — which is a reason to expect fewer mid-incident
    /// dips, not more. Picking 2 anyway would be the folklore constant the lineage rule exists to refuse.
    /// If the fleet shows resolve/re-fire pairs inside one tempdb event, this is the number that moves,
    /// with the measurement beside it.</para>
    /// </summary>
    public const int TempDbSpaceClearSamples = 1;

    /// <summary>
    /// The (server, metric) key the tempdb Space gate's state is persisted under — the same string the mute
    /// context, the history row and the resolve use, for the reason <see cref="CpuPersistenceMetric"/>
    /// gives. A second metric name is a second row in the existing persistence table (V118 keyed it
    /// <c>(server_id, metric_name)</c> for exactly this), so the rollout needed no rung.
    /// </summary>
    public const string TempDbSpacePersistenceMetric = "tempdb Space";

    /// <summary>Consecutive breaching tempdb LOG samples required before the log's used percent is an incident (#8881). The same gate
    /// shape and count as <see cref="TempDbSpaceBreachSamples"/>: a log that crosses the bar for one collection and drops back is the
    /// flap the data-file alert already gates against.</summary>
    public const int TempDbLogSpaceBreachSamples = 3;

    /// <summary>Consecutive clearing samples that resolve an open tempdb log incident (#8881). One, like <see cref="TempDbSpaceClearSamples"/>.</summary>
    public const int TempDbLogSpaceClearSamples = 1;

    /// <summary>The metric name the TempDB Log Space alert fires, mutes and persists under (#8881).</summary>
    public const string TempDbLogSpacePersistenceMetric = "tempdb Log Space";
    /// <summary>Consecutive breaching tempdb file collections required before a growth that won't fit is an incident (#8882). One: the
    /// collection runs hourly, and the condition is a fact about the settings and the volume, not a flap.</summary>
    public const int TempDbGrowthFitBreachSamples = 1;

    /// <summary>Consecutive clearing collections that resolve an open growth-fit incident (#8882). One.</summary>
    public const int TempDbGrowthFitClearSamples = 1;

    /// <summary>The metric name the TempDB Growth Won't Fit alert fires, mutes and persists under (#8882).</summary>
    public const string TempDbGrowthFitPersistenceMetric = "tempdb Growth Fit";

    /// <summary>
    /// Consecutive breaching blocking SNAPSHOTS required before a total blocked wait at or above
    /// <see cref="IAlertEngineSettings.BlockingWaitSecondsThreshold"/> is an incident — unless one snapshot
    /// alone clears <see cref="BlockingWaitSingleSnapshotMultiplier"/> times the bar, which fires at once
    /// (#3653 A5, ruling Q4). Three collected snapshots at the shipped one-minute <c>dmv_blocking_snapshot</c>
    /// cadence is about three minutes of blocking; the count is per COLLECTION (the snapshot's
    /// <c>collection_time</c> is the observation identity), never per 30 s alert sweep.
    ///
    /// <para><b>Why a disjunction and not the tempdb gate's plain K.</b> Measured on one production store
    /// class — 43 servers: 102 Blocking Wait Time episodes, and 97 of them were a SINGLE snapshot at the
    /// collector's ~72 s cadence, including the p99 event: 1,509 s of summed blocked wait across 145
    /// sessions, gone by the next collection. A pure consecutive gate keeps only whichever of the remaining
    /// five ran three collections or more and drops exactly the episodes an operator most needs to hear
    /// about — the short, severe pile-ups. The
    /// twin fleet's hour-quantised arcs DO run consecutive, so K = 3 is right for them and wrong for the
    /// severe singles; the single-snapshot arm at 3× the bar is what admits those. Erik ruled N = 3× and
    /// K = 3 on #3653; neither is a knob, for the reason <see cref="CpuBreachSamples"/> gives.</para>
    ///
    /// <para><b>Consecutive means adjacent collections, and the collector makes that harder here than for
    /// tempdb.</b> <c>dmv_blocking_snapshot</c> writes rows only while something is blocked, so a quiet
    /// cycle writes nothing and the store's "latest snapshot" simply stops advancing. Two breaching snapshots
    /// with a quiet cycle between them are two episodes, and counting them as consecutive would re-create
    /// the single-snapshot flap three episodes at a time. The arm therefore restarts a partial streak when a
    /// breaching snapshot lands more than <see cref="BlockingWaitEpisodeGapFactor"/> cadences after the last
    /// one it counted (<see cref="CurrentBlockingWaitResult.CadenceMinutes"/>); an OPEN incident is not
    /// restarted by a short gap — it holds, as the level-triggered arm always held, until a fresh snapshot
    /// under the bar or a stale one resolves it.</para>
    /// </summary>
    public const int BlockingWaitBreachSamples = 3;

    /// <summary>
    /// Consecutive clearing blocking observations required to resolve an open Blocking Wait Time incident
    /// (#3653 A5). ONE, the pre-gate behaviour kept on purpose and for the same reason
    /// <see cref="TempDbSpaceClearSamples"/> gives: the #3653 read counted breach episodes and said nothing
    /// about mid-incident dips, so a larger number here would be a constant without a measurement. A clear
    /// is EITHER a fresh snapshot under the bar OR a stale snapshot — the #1812 rule this arm has always
    /// had (see <see cref="CurrentBlockingWaitResult"/>): rows exist only while blocking exists, so a
    /// snapshot that has aged past three cycles is the collector saying the blocking ended, not an absence
    /// of evidence. A stale clear has no collection time of its own to be keyed on (the stale row's is the
    /// one already counted), so it is observed per sweep — which with a clear count of one is the same
    /// instant the arm resolved at before the gate.
    /// </summary>
    public const int BlockingWaitClearSamples = 1;

    /// <summary>
    /// The single-snapshot arm's multiplier (#3653 A5, ruling Q4): ONE fresh snapshot whose total blocked
    /// wait is at or above this many times <see cref="IAlertEngineSettings.BlockingWaitSecondsThreshold"/>
    /// fires immediately, without waiting for <see cref="BlockingWaitBreachSamples"/>. It still goes
    /// THROUGH the gate — as an observation whose bar is one sample — so the record opens the incident the
    /// same way the consecutive arm would, and the subsequent clear is honest: the operator gets one
    /// Cleared for one page, whichever arm produced it.
    /// </summary>
    public const int BlockingWaitSingleSnapshotMultiplier = 3;

    /// <summary>
    /// How many collector cadences may separate two breaching snapshots before the second is a NEW episode
    /// rather than the next consecutive collection (#3653 A5) — see <see cref="BlockingWaitBreachSamples"/>
    /// for why this arm needs the rule at all. 1.5: a skipped quiet cycle puts the next snapshot at least two
    /// cadences out (2.0 ×), and the measured collector ran at ~72 s against a 60 s schedule (1.2 ×), so the
    /// bar sits between the two shapes it has to separate. A collector that overruns past 1.5 × restarts a
    /// streak that was in fact consecutive, which UNDER-fires — the direction every gate in this class
    /// chooses when it must choose, and the single-snapshot arm still covers the severe case regardless.
    /// </summary>
    public const double BlockingWaitEpisodeGapFactor = 1.5;

    /// <summary>
    /// The (server, metric) key the Blocking Wait Time gate's state is persisted under — the alert's own
    /// metric name, the spelling its mute context, history row and resolve already use, for the reason
    /// <see cref="CpuPersistenceMetric"/> gives. A third metric name is a third row in the existing
    /// persistence table (V118 keyed it <c>(server_id, metric_name)</c>), so the rollout needed no rung.
    /// </summary>
    public const string BlockingWaitPersistenceMetric = OpenEngineAlerts.BlockingWaitTimeMetric;

    /// <summary>
    /// The <c>Fired By</c> detail value when the delivered snapshot alone is at or above
    /// <see cref="BlockingWaitSingleSnapshotMultiplier"/> × the bar (#3653 A5). Built from the constant so the
    /// token cannot say <c>3x</c> after the multiplier moves; pinned to the literal Erik ruled on in the tests.
    /// </summary>
    public static readonly string BlockingWaitFiredBySingleSnapshot = $"single_snapshot_{BlockingWaitSingleSnapshotMultiplier}x";

    /// <summary>
    /// The <c>Fired By</c> detail value when the delivered snapshot is over the bar but under the single-snapshot
    /// multiple, so the incident is open through the K-consecutive arm (#3653 A5). On the opening edge this is
    /// exact — the bar the gate was handed was <see cref="BlockingWaitBreachSamples"/>. On a cooldown reminder it
    /// describes the snapshot being delivered: an incident that opened at 3× and is now continuing at 1.5× is
    /// being HELD by the gate on a breaching sample, which is the consecutive arm's rule, so the token names
    /// the rule that admitted this delivery rather than a history the record does not keep.
    /// </summary>
    public static readonly string BlockingWaitFiredByConsecutive = $"consecutive_k{BlockingWaitBreachSamples}";

    /// <summary>
    /// Row budget for the #3495 fire-time active-session probe. The read orders by elapsed DESC and the
    /// maintenance shapes are long-running by nature — a backup or rebuild burning enough CPU to matter
    /// has been at it for minutes while an OLTP session's elapsed is milliseconds — so the sessions this
    /// probe exists to find sort to the FRONT and fifty rows is generous headroom over any plausible
    /// concurrent-maintenance count, not a coverage bet. Bounded at all because the probe runs inside
    /// the fire branch of a paging alert: the page must never wait on an unbounded read of a busy
    /// server's whole session list.
    /// </summary>
    public const int ActiveMaintenanceProbeMaxRows = 50;

    private async Task CheckCpuAsync(
        AlertServerSnapshot snapshot, string key, string serverName, int? serverId,
        DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        /* Mode selection INSIDE the engine — ServerSummaryItem.CpuPercentForAlert semantics
           (Lite LocalDataService.Overview.cs:143-144): Total → TotalCpuPercent ?? CpuPercent;
           SqlOnly → CpuPercent. Applied per observation (CpuValueFor). */
        string cpuMetricLabel = _settings.CpuAlertMode == CpuAlertMode.TotalServer ? "Total CPU" : "SQL CPU"; /* :64 */

        if (!_settings.CpuEnabled)
        {
            /* The disabled case is not an observation and never was: flipping the feature off is not the
               CPU recovering, so the gate is left exactly as it stands and no resolve is announced (the
               pre-#3282 code reached the same outcome through its own _settings.CpuEnabled guard on the
               resolve arm). Re-enabling resumes from the streak that was there. */
            return;
        }

        /* The observation is the ring-buffer SAMPLE, identified by snapshot.CpuSampleTimeUtc: the sweep runs
           on s_alertSweepInterval (30 s) while that sample advances about once a minute, so without the
           instant the SAME sample would advance the streak on consecutive sweeps and CpuBreachSamples would
           be reached inside 90 seconds — shorter than every excursion #3282 measured, i.e. the defect intact
           behind a gate that looked like it fixed it. The fresh-sample rule, the null-instant fallback and
           the skip-a-write-when-nothing-moved rule live in ObservePersistenceAsync since #3653 (A5) put a
           second arm behind the same gate. The instant is the row's UTC twin where the store has one and the
           target's local stamp before V134 (#3744); the gate compares it for EQUALITY, so which clock stamped
           it is not a gate input — see ObservePersistenceAsync for why order was the wrong test. */
        /* #7295: without the saved CPU persistence record this check would run from an empty record and page or stay quiet on a streak the
           last life already counted. Skipped until the seed has read it; the next sweep reads again. */
        if (!IsSeeded(key, CpuSeedStep))
        {
            return;
        }

        int cpuThreshold = Threshold(AlertThresholdKey.CpuThresholdPercent, key);
        var observations = SelectCpuObservations(snapshot, key, now);
        var events = new List<(bool IsFire, double Value, DateTime? ReadingUtc)>();
        foreach (var obs in observations)
        {
            var sampleValue = CpuValueFor(obs);
            if (!sampleValue.HasValue)
            {
                /* NO-DATA FREEZES THE GATE — never a breach, never a clear. The pre-#3282 code fell through to
                   its resolve arm here, so a CPU sample that simply went missing announced a recovery nobody
                   measured, rendered "<server>: Total CPU back to %" because the value it interpolated was
                   null. Freezing is the same call CustomAlertEvaluator makes on a null scalar, and the same
                   reason every per-check catch in this class logs and skips: resolving on absent evidence
                   fabricates a recovery exactly as firing on it fabricates an alert. */
                continue;
            }

            bool breaching = sampleValue.Value >= cpuThreshold;      /* :65-67 */

            /* #7085: the incident clears on TIME under the bar, not a sample count. The gate is handed an unreachable clear bar
               until the run of clear samples has lasted SqlCpuClearHold by the samples' own instants, then a bar of one so
               that sample resolves. A breaching sample ends the run; a sample with no value never reaches here. */
            int clearBar = int.MaxValue;
            if (breaching)
            {
                _cpuClearRunStart.TryRemove(key, out _);
            }
            else if (_cpuPersistence.TryGetValue(key, out var cpuPrior) && cpuPrior.State.Firing)
            {
                /* UTC instants only: obs.Instant can be the target's LOCAL stamp on a pre-V134 row, and a difference of local stamps
                   moves with DST (a spring-forward gap shortens the hold by an hour, a fall-back lengthens it). Where the observation has
                   no UTC instant the hold runs on the sweep's own UTC clock (now) instead: it never mixes frames and no DST shift moves
                   it, and it differs from the sample-time span only by the collector's lag (about a minute). */
                var sampleAt = obs.UtcInstant ?? now;
                var runStart = _cpuClearRunStart.GetOrAdd(key, sampleAt);
                if (sampleAt - runStart >= SqlCpuClearHold)
                {
                    clearBar = 1;
                }
            }

            var (outcome, incidentOpen) = await ObservePersistenceAsync(
                _cpuPersistence, CpuPersistenceMetric, key, obs.Instant, breaching,
                SqlCpuBreachSamples, clearBar);
            if (outcome == PersistenceOutcome.Resolve)
            {
                _cpuClearRunStart.TryRemove(key, out _);
            }
            else if (outcome == PersistenceOutcome.Fire)
            {
                /* #7085: the incident begins here, paged or not. The instant is what lets a restart count only this incident's delivered
                   rows (SeedRestoredCpuIncidentAsync). Whole minutes in the watermark's int, rounded down, which is safe because the
                   previous incident's last fire row is at least the 15 minute clear hold older than this edge. */
                var openedAt = now;
                _cpuIncidentOpenedUtc[key] = openedAt;
                try
                {
                    await _stateStore.SaveEdgeTriggerWatermarkAsync(
                        key, CpuIncidentOpenedMetric, (int)Math.Floor((openedAt - DateTime.UnixEpoch).TotalMinutes));
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    /* The save sits between the gate's persisted rising edge and the queued fire, so a store write that throws here
                       would lose the opening page for good: the gate already holds Firing and never produces that edge again. Log and
                       carry on. With no stored instant a restart seeds this incident unbounded, as for a legacy one. */
                    _logger?.LogError(ex, "Could not save the High CPU incident's opening instant for {ServerKey}; the opening page still goes out, and a restart will read this incident unbounded: {Message}", key, ex.Message);
                }
            }

            if (incidentOpen && breaching)
            {
                /* Consecutive fire candidates collapse to the last one: one announcement per batch, carrying
                   the newest breaching reading. The cooldown inside FireCpuAsync still decides delivery. */
                if (events.Count > 0 && events[^1].IsFire)
                {
                    events[^1] = (true, sampleValue.Value, obs.UtcInstant);
                }
                else
                {
                    events.Add((true, sampleValue.Value, obs.UtcInstant));
                }
            }
            else if (outcome == PersistenceOutcome.Resolve)                          /* :101 */
            {
                events.Add((false, sampleValue.Value, obs.UtcInstant));
            }
        }

        /* #7085: events go out in sample order. A resolve is only ever produced by a completed clear hold (SqlCpuClearHold of sample
           time under the bar), so a fire behind it in the same batch is a NEW incident that took SqlCpuBreachSamples breaching
           samples to open: the old incident closed (Resolved, tier closed) and the new one pages as an opening page. #5642 cancelled
           such a pair, which was right when two clear samples closed an incident; with the hold it dropped the resolve, never closed
           the tier and left the new incident inheriting the old one's. Consecutive fires already collapsed to the later one above. */
        foreach (var (isFire, eventValue, readingUtc) in events)
        {
            if (isFire)
            {
                await FireCpuAsync(key, serverName, serverId, now, alertCooldown, suppressed, eventValue, cpuMetricLabel, readingUtc, ct);
            }
            else
            {
                /* #5715: the incident is over whether or not anyone is told, so the next one starts from nothing delivered. */
                _cpuEscalation.Close(key);
                _cpuRestoredOpen.TryRemove(key, out _);
                _cpuMutedFire.TryRemove(key, out _);
                _cpuIncidentOpenedUtc.TryRemove(key, out _);
                /* The cooldown stamp belongs to the incident that just closed: a new incident in this same batch, or any time after,
                   is an opening page and must not wait out a cooldown the old incident's last page started. */
                _lastCpuAlert.TryRemove(key, out _);
                if (suppressed)
                {
                    continue;
                }

                /* The FALLING EDGE comes from the gate rather than from a single sample dropping under the
                   bar, which is the other half of #3282: the pre-gate code resolved on the first clear sample,
                   so a 93%-for-two-minutes excursion produced a fire and a resolve 147 seconds apart and an
                   operator got both before either meant anything. The gate fires this exactly once, after
                   CpuClearSamples consecutive clears. Still gated on !suppressed, exactly as before. */
                await NotifyResolutionAsync(new AlertResolution(
                    key, serverName, CpuPersistenceMetric,
                    EscalationSeed.CpuResolvedTitle,                                                 /* :110 */
                    $"{serverName}: {cpuMetricLabel} back to {eventValue:F0}%"), ct); /* :111 */
            }
        }
    }

    private double? CpuValueFor(CpuObservation obs) =>
        _settings.CpuAlertMode == CpuAlertMode.TotalServer ? (obs.Total ?? obs.Sql) : obs.Sql;

    /// <summary>The CPU persistence gate's lookback (#5642): the PostgreSQL check's bound, so a reconnect
    /// backfill folds at most this far back.</summary>
    internal static readonly TimeSpan CpuSampleLookback = TimeSpan.FromMinutes(15);

    /// <summary>The most samples one sweep feeds the CPU gate (#5642): the PostgreSQL check's bound.</summary>
    internal const int CpuSampleBatchLimit = 32;

    /// <summary>The age carrier's label on a High CPU alert (#5642): the reading the gate fired on. The
    /// percentage on the card is the last BREACHING reading of the batch, which is not always the newest sample
    /// (a clear sample can follow it in the same batch), so the line says "CPU reading", not "Newest CPU sample":
    /// the value and the instant describe one measurement.</summary>
    internal const string CpuReadingSource = "CPU reading";

    private readonly record struct CpuObservation(double? Sql, double? Total, DateTime? Instant, DateTime? UtcInstant);

    /// <summary>
    /// The observations the CPU gate sees this sweep (#5642), oldest first. Every sample of the host's recent
    /// list that was collected while we were watching (at or after <see cref="AlertServerSnapshot.WatchingSinceUtc"/>)
    /// and is newer than the persisted watermark goes through the gate one by one, so three readings over the
    /// line fire as soon as the third lands, however the collector batched them. Bounded to
    /// <see cref="CpuSampleLookback"/> and <see cref="CpuSampleBatchLimit"/>; a sample later than now is ignored.
    /// NO REPLAY: older, backfilled samples are never judged one by one (a spike that ended before a restart
    /// or reconnect must not alert, an episode already announced must not be announced again), and a snapshot
    /// with no <see cref="AlertServerSnapshot.WatchingSinceUtc"/> has no sample that is individually eligible; they collapse
    /// to the single latest sample, which is today's path with today's equality reasoning (see
    /// <see cref="ObservePersistenceAsync"/>). A persisted watermark LATER than the newest sample (a frame or
    /// clock skew, or a pre-V134 local stamp east of UTC) takes that path too, which re-anchors it once.
    /// </summary>
    private IReadOnlyList<CpuObservation> SelectCpuObservations(AlertServerSnapshot snapshot, string key, DateTime now)
    {
        var singleUtc = snapshot.CpuSampleUtcOnly
            ?? (snapshot.RecentCpuSamples is { Count: > 0 } recentForAge ? recentForAge.Max(s => s.SampleTimeUtc) : (DateTime?)null);
        var single = new[] { new CpuObservation(snapshot.SqlCpuPercent, snapshot.TotalCpuPercent, snapshot.CpuSampleTimeUtc, singleUtc) };
        if (snapshot.RecentCpuSamples is not { Count: > 0 } recent)
        {
            return single;
        }

        /* An UNKNOWN watching-since collapses to the single newest sample (#5642), the same path a missing list
           takes: unknown is never "every sample eligible". A host that cannot say when it began watching cannot
           tell the samples collected while it watched from the backfilled history of a spike that ended before
           it started, and judging those one by one would open an incident nobody saw happen. */
        if (snapshot.WatchingSinceUtc is not { } watchingSince)
        {
            return single;
        }

        var floor = now - CpuSampleLookback;
        if (watchingSince > floor)
        {
            floor = watchingSince;
        }

        var inBounds = recent
            .Where(s => s.SampleTimeUtc <= now)
            .OrderBy(s => s.SampleTimeUtc)
            .ToList();
        if (inBounds.Count == 0)
        {
            return single;
        }

        DateTime? watermark = _cpuPersistence.TryGetValue(key, out var prior) ? prior.LastObservedSampleUtc : null;
        if (watermark.HasValue && watermark.Value > inBounds[^1].SampleTimeUtc)
        {
            return single;
        }

        var live = inBounds
            .Where(s => s.SampleTimeUtc >= floor && (!watermark.HasValue || s.SampleTimeUtc > watermark.Value))
            .TakeLast(CpuSampleBatchLimit)
            .Select(s => new CpuObservation(s.SqlCpuPercent, s.TotalCpuPercent, s.SampleTimeUtc, s.SampleTimeUtc))
            .ToList();
        return live.Count == 0 ? single : live;
    }

    /// <summary>#7083: the one mute question every fire site asks. A mute rule wins; else a digest rule's window holds the fire back
    /// for the daily digest (Lite passes no digest delegate, so it never holds). See <see cref="MuteJudgment"/>.</summary>
    private MuteJudgment JudgeMute(AlertMuteContext context) => MuteJudgment.Judge(_isAlertMuted, _digestWindowReason, context);

    /// <summary>
    /// #7085: decides, from the alert history, whether the High CPU incident that was open when this process started was ever PAGED,
    /// at the first unsuppressed fire after the restart. "Did I send" is not "was it delivered" (#3633): the persisted Firing bit is set
    /// under suppression and after an every-channel-failed send, and neither wrote a delivered row. The rows are the ones
    /// <see cref="IAlertHistoryStore.GetStandingAsync"/> answers (a fire whose every channel failed left out, a muted fire left out because a mute
    /// is not a page, and nothing older than the instant the open incident began when the store holds one), read the way the standing-incident
    /// seeds of #7068 read them:
    /// <list type="bullet">
    /// <item>An open delivered fire exists: the incident paged. The highest tier among the incident's open fire rows, however old, is
    /// restored (a tierless legacy row counts as Warning), so only a rise above it pages. The one-cooldown window seed
    /// (<see cref="EnsureEscalationSeededAsync"/>) misses a Warning older than the cooldown, which lost a later Critical.</item>
    /// <item>No open delivered fire: nothing paged. The restart's cooldown stamp is dropped, and the fire falls through as an opening page.</item>
    /// <item>No reader, or the read failed (logged and counted, an annotation never a suppression): unknown. The stamp stays, so the
    /// opening page comes one cooldown after the restart rather than never.</item>
    /// </list>
    /// </summary>
    private async Task SeedRestoredCpuIncidentAsync(string key, CancellationToken ct)
    {
        var standing = await ReadStandingAsync(key, CpuPersistenceMetric, EscalationSeed.CpuResolvedTitle, ct, countMuted: false);
        if (standing is null)
        {
            return;
        }

        DateTime? newestClear = null;
        foreach (var clear in standing.Clears)
        {
            if (newestClear is null || clear.AtUtc > newestClear)
            {
                newestClear = clear.AtUtc;
            }
        }

        _cpuIncidentOpenedUtc.TryGetValue(key, out var openedAt);
        AlertSeverityLevel? highest = null;
        foreach (var fire in standing.Fires)
        {
            /* Only this incident's rows: an earlier incident that ended while alerts were suppressed wrote no clear row, so its fire
               row would otherwise stand for this one. Without a stored opening instant (an incident that opened before this build)
               the read is unbounded, as it was. */
            if (!AlertHistoryEscalationSeed.IsOpen(fire.FireAtUtc, newestClear)
                || (openedAt != default && fire.FireAtUtc < openedAt))
            {
                continue;
            }

            var tier = AlertContextSerializer.TryReadSeverity(fire.ContextJson) ?? AlertSeverityLevel.Warning;
            if (highest is null || tier > highest)
            {
                highest = tier;
            }
        }

        if (highest is null)
        {
            _lastCpuAlert.TryRemove(key, out _);
            return;
        }

        var current = _cpuEscalation.Highest(key);
        _cpuEscalation.Restore(key, current is { } seeded && seeded > highest ? seeded : highest);
    }

    private async Task FireCpuAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed,
        double alertCpuValue, string cpuMetricLabel, DateTime? readingUtc, CancellationToken ct)
    {
        /* #7085: an incident that has already paged is held open until CPU stays under the bar for SqlCpuClearHold, so
           inside it only an escalation pages: no cooldown reminder, no page for a new run over the bar after a dip. A fire whose
           every channel failed put its tier back, so the incident has not paged yet and the cooldown path retries it. */
        if (!suppressed && _cpuRestoredOpen.TryRemove(key, out _))
        {
            /* The incident was open when this process started, and the persisted Firing bit says nothing about whether a page
               REACHED anyone (the gate advances under suppression and after an every-channel-failed send): the alert history does. */
            await SeedRestoredCpuIncidentAsync(key, ct);
        }

        /* #5715: the tier is graded BEFORE the gate (GradeCpuFire is pure) and that one value is the fire's tier, so the
           escalation test and the card cannot disagree. A Warning incident now graded Critical is delivered past the
           cooldown; the stamp below restarts it, and the context's flag lets the email and webhook cooldowns through. */
        var cpuGrade = GradeCpuFire(alertCpuValue);
        var escalation = _cpuEscalation.IsEscalation(key, cpuGrade);

        /* #7085: _cpuEscalation holds what was DELIVERED. A muted fire is not a page, so it counts for one cooldown only: while that
           cooldown lasts a rise has to beat its tier too (a mute that spans the incident writes at most one muted fire per cooldown,
           plus one per rise, as before #7085), and once it has run out the incident is judged on what was delivered, so the open
           incident pages once after the mute is lifted and holds again from there. */
        var delivered = _cpuEscalation.Highest(key);
        var held = delivered;
        if (_cpuMutedFire.TryGetValue(key, out var mutedFire))
        {
            if (now - mutedFire.At < alertCooldown)
            {
                held = held is { } deliveredTier && deliveredTier >= mutedFire.Tier ? deliveredTier : mutedFire.Tier;
            }
            else
            {
                _cpuMutedFire.TryRemove(key, out _);
            }
        }

        bool rise = held is { } heldTier && cpuGrade > heldTier;
        bool incidentPaged = delivered is not null;
        /* An escalation whose every channel failed waits out the back-dated stamp (#5715), the same backoff as any failed send. */
        bool opensGate = incidentPaged
            ? rise && EscalationOpensGate(CpuPersistenceMetric, key, rise, _lastCpuAlert, now, alertCooldown)
            : EscalationOpensGate(CpuPersistenceMetric, key, rise, _lastCpuAlert, now, alertCooldown);

        if (!suppressed && opensGate) /* :72 */
        {
            var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = CpuPersistenceMetric }; /* :74 */
            var mute = JudgeMute(muteCtx);                              /* :75 */
            _lastCpuAlert[key] = now;                                           /* :76 — stamped even when muted */
            /* Recorded before the send (the history row must not be late), put back below when every channel failed. A muted fire,
               or one held for the digest, records its tier as muted, not as delivered (nothing was sent). */
            var priorTier = delivered;
            if (mute.Silenced)
            {
                _cpuMutedFire[key] = (cpuGrade, now);
            }
            else
            {
                _cpuEscalation.Record(key, cpuGrade);
                _cpuMutedFire.TryRemove(key, out _);
            }

            /* #3495: name the active backup on the card. Everything the annotation needs was knowable
               at fire time from the same active-session surface the operator ended up reading by hand
               (get_active_queries' underlying table — the query_snapshots read the LRQ alert already
               rides), so this is one read of data the store already holds on the same sweep: no new
               collector, no new cadence. Inside the fire branch deliberately — cooldown-bounded, so a
               quiet sweep pays nothing — and taken for muted fires too, so the history row carries the
               same detail the delivered card would have.

               ANNOTATION, NEVER SUPPRESSION: the threshold compare, the persistence gate, the tiers and
               the fire above are all decided before this read exists; it can only ever ADD a line.

               Every filter is off and the exclusion list empty, on purpose: the LRQ alert's noise
               opt-outs exist to keep maintenance OFF that alert (excludeBackups drops BACKUPTHREAD/
               BACKUPIO waits), and this probe wants exactly the population those filters remove — the
               backup filtered out of the long-running alert is precisely what this line names. An
               excluded DATABASE stays visible too: the exclusion setting governs alert noise, and a
               backup of an excluded database still burns this server's CPU. Threshold 0 = every session
               in the latest fresh snapshot; the read's own 10-minute staleness floor still applies, so a
               dead collector cannot dress an old backup up as a live one. The #3653 (Q5) opt-out knob is
               passed as None for the same reason the five filters are off: an operator excludes their
               permanent background requests from the LONG-RUNNING alert, and a backup run by an excluded
               service login is still the thing burning this server's CPU.

               Log-and-degrade: a failed annotation read costs the card its maintenance line and NOTHING
               else — the alert already fired above this read in every sense that matters, and the empty
               string leaves cpuDetailText byte-identical to the pre-#3495 card. Counted on #3013's
               surface because it IS a store read the alert pass swallowed; Warning rather than Error
               because the CONDITION was evaluated correctly — only the annotation went blind. */
            string maintenanceDetail = "";
            var maintenanceClock = Stopwatch.StartNew();
            try
            {
                var activeSessions = await _readAdapter.GetLongRunningQueriesAsync(
                    key,
                    thresholdMinutes: 0,
                    maxResults: ActiveMaintenanceProbeMaxRows,
                    excludeSpServerDiagnostics: false,
                    excludeWaitFor: false,
                    excludeBackups: false,
                    excludeMiscWaits: false,
                    excludeCdc: false,
                    Array.Empty<string>(),
                    LongRunningQueryExclusions.None,
                    cancellationToken: ct);
                maintenanceDetail = AlertContextBuilders.BuildActiveMaintenanceDetail(activeSessions.Sessions);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Could not read active sessions for the High CPU card's maintenance annotation on {Server} after {ElapsedMs} ms — the alert fires without it: {Message}",
                    serverName, maintenanceClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(key, "CPU maintenance annotation", maintenanceClock.ElapsedMilliseconds);
            }

            int cpuThreshold = Threshold(AlertThresholdKey.CpuThresholdPercent, key);
            var cpuDetailText = $"  {cpuMetricLabel}: {alertCpuValue:F0}%\n  Threshold: {cpuThreshold}%{maintenanceDetail}"; /* :89 + #3495 */

            /* :91-98 — ShortMessage = the toast body of :84 minus the server-name prefix. The numerics
               are REQUIRED, not optional (#1830): the ported no-numerics form left the history stores
               parsing "87% (Total CPU)", which fails on the parenthesized label, so every High CPU row
               stored current_value 0 in Lite AND Darling while the toast/email/webhook text stayed
               correct. alertCpuValue.HasValue is guaranteed here — the null arm above returns.

               #3653 (A8e): CPU used to pass NO context, and so no tier — every row rendered amber by
               name, a 100% fire indistinguishable from an 80% one while the card beside it was red. The
               context now exists for exactly one member: the grade (GradeCpuFire — the CPU health
               band's Critical bar). Details stay empty and DetailText stays the hand-built block above,
               byte-identical, so every channel renders what it rendered before plus the tier. Set on
               BOTH the context and the outcome for the reason the deadlock and Poison Wait sites give:
               Lite's deliverer persists only the context, Darling's folds the outcome in. */
            var cpuContext = AlertSampleAge.Stamp(
                new AlertContext { SeverityOverride = cpuGrade, EscalationBypassesCooldown = escalation }, CpuReadingSource, readingUtc, now);
            /* #5642: the context holds no Details, so the typed field alone would not reach a text channel; the
               hand-built text carries the age line (AlertDetailText.SampleAgeLine, appended once), and the
               channel renderers print the typed field only when the prose does not already carry it. */
            cpuDetailText = AlertDetailText.WithSampleAge(cpuDetailText, cpuContext) ?? cpuDetailText;
            var delivery = await FireAsync(new AlertOutcome(
                key, serverName, CpuPersistenceMetric,
                $"{alertCpuValue:F0}% ({cpuMetricLabel})",
                $"{cpuThreshold}%",
                Context: cpuContext, DetailText: cpuDetailText,
                NumericCurrentValue: alertCpuValue, NumericThresholdValue: cpuThreshold,
                Muted: mute.Muted, Hold: mute.Hold, Severity: cpuGrade,
                ShortMessage: $"{cpuMetricLabel} at {alertCpuValue:F0}% (threshold: {cpuThreshold}%)"), ct);
            AfterFire(CpuPersistenceMetric, _lastCpuAlert, key, now, alertCooldown, delivery);

            /* A fire nobody received has not delivered this tier: the retry is still the escalation (#5709 round 2). */
            if (EveryChannelFailed(delivery))
            {
                _cpuEscalation.Restore(key, priorTier);
            }
        }
    }

    /// <summary>
    /// Advances one gated metric's persistence record by one observation and returns the edge it produced
    /// plus whether an incident is open afterwards. The ONE consumer-side mechanism over
    /// <see cref="AlertPersistenceGate"/> for every built-in arm this engine gates — High CPU (#3282), tempdb
    /// Space (#3653 A5) and Blocking Wait Time (#3653 A5, Q4) today — so the rules below are stated once and
    /// cannot drift between arms. The bar is a PARAMETER per observation, not per arm: the blocking arm hands
    /// in a bar of one sample for a snapshot that clears its single-snapshot multiple and its K otherwise, which
    /// is how a disjunction rides one gate without the gate learning a second rule.
    ///
    /// <para><b>An observation counts only when it is a sample this subject has not counted yet.</b> The
    /// gate counts consecutive breaching SAMPLES, the sweep runs on <c>s_alertSweepInterval</c> (30 s), and
    /// every gated reading here comes off a collected row that advances at the collector's cadence (CPU's
    /// ring-buffer sample about once a minute; <c>tempdb_stats</c> once a minute at the shipped default,
    /// every five at the light tier). Without <paramref name="sampleUtc"/> the SAME row would advance the
    /// streak on consecutive sweeps and a K-sample bar would be reached inside K × 30 s of wall clock
    /// regardless of how many samples were actually taken — the measured flap intact behind a gate that
    /// looked like it fixed it. A sample instant EQUAL to
    /// <see cref="AlertPersistenceRecord.LastObservedSampleUtc"/> is therefore not an observation at all:
    /// the streak holds, nothing is written, and the caller still learns whether an incident is open so the
    /// standing-condition reminder can run on a sweep that brought no new sample.</para>
    ///
    /// <para><b>"Not counted yet" is decided by EQUALITY, not by order (#3744).</b> Until #3744 the rule was
    /// <c>sampleUtc &gt; LastObservedSampleUtc</c>, and the difference between the two predicates is exactly
    /// the set of observations whose instant reads OLDER than the one recorded. Every caller hands this method
    /// the identity of the NEWEST stored row (each read is an <c>ORDER BY … DESC LIMIT 1</c> or a
    /// <c>MAX(collection_time)</c> over a table its collector only ever appends to — at the store's clock, or
    /// above its watermark), so between two sweeps that identity can stay equal
    /// (the same row — not fresh) or change to a different row's; the only way it can change to an EARLIER
    /// value is a clock running backwards behind the stamp, and both real cases of that are new samples that
    /// MUST count. The first is the autumn fall-back: <c>cpu_utilization_stats.sample_time</c> is the monitored
    /// server's LOCAL wall clock, which repeats an hour once a year, so under <c>&gt;</c> every sample in the
    /// repeated hour read as stale and the CPU gate neither advanced a streak nor cleared an incident for that
    /// hour on every non-UTC server — at the one instant nobody is watching. The second is the frame change at
    /// the V134 upgrade (#3730): the CPU reads now prefer the row's UTC twin (<c>sample_time_utc</c>) as the
    /// identity, so a record persisted by a pre-#3744 build holds a LOCAL instant and the first post-upgrade
    /// sweep hands over a UTC one — east of UTC that reads older by the offset, and <c>&gt;</c> would have frozen
    /// the gate for one offset's worth of hours on the half of the world where it is morning, which is why
    /// #3730 left the identity on the local stamp and wrote the trap down. Equality is frame-blind: a
    /// different instant is a different observation whichever clock stamped it, so the frame switch costs at
    /// most ONE extra count of one sample per server, once (the same sample read as local 12:00 and then as
    /// UTC 17:00 is two identities — the accepted one-time re-anchor), and a fall-back costs nothing at all.
    /// No persisted frame tag was needed for that, which matters because
    /// <c>config.alert_persistence_state</c> cannot grow a column without a rung. The residual failure was
    /// weighed and is stated: should a NEWEST row ever be deleted from under the gate (nothing does that —
    /// retention removes the oldest), the read would fall back to an older row, equality would count it once,
    /// and the streak would run ONE sample ahead, where <c>&gt;</c> would have held it until a newer row landed.
    /// One extra count in a path that does not exist against an hour of silence in one that runs every year is
    /// not a close call. Pinned in both directions by <c>AlertEngineTests</c>' fall-back and upgrade fixtures
    /// (fresh) and its repeated-instant fixture (not fresh).</para>
    ///
    /// <para><b>A null sample instant counts every sweep instead</b> (see
    /// <see cref="AlertServerSnapshot.CpuSampleTimeUtc"/> and <see cref="TempDbSpaceInfo.CollectionTimeUtc"/>
    /// for which hosts supply none): the persistence is then weaker, but the alert still fires, and silence
    /// is the one failure a monitoring product cannot distinguish from health.</para>
    ///
    /// <para><b>Where two samples land between sweeps, the CPU arm feeds BOTH (#5642).</b> The collector lands
    /// its samples in batches, so counting only the newest row of a batch made "three samples" mean three
    /// collection passes, and an excursion of five minutes could page ten minutes late. The CPU check now hands
    /// this method every new sample of the host's recent list, oldest first (<c>SelectCpuObservations</c>), so
    /// the bar is K consecutive SAMPLES again. Equality still decides what is fresh; the order of the list is
    /// the only order the gate relies on. Samples collected before the connection began (a restart or
    /// reconnect backfill) are never fed one by one, so nothing is judged twice.</para>
    ///
    /// <para><b>The write is skipped when nothing moved.</b> Value equality on the record is what makes
    /// that safe: on the vast majority of sweeps nothing about the subject changes, and a store write per
    /// server per gated metric per sweep would be 84 pointless upserts a minute on the measured fleet.</para>
    ///
    /// <para>NOT the gate for absent data. A caller with no reading must return BEFORE calling this — a
    /// null is neither a breach nor a clear, and both arms say so at their own null check.</para>
    /// </summary>
    /// <param name="records">The per-server record cache for this metric, seeded from the store at startup.</param>
    /// <param name="metricName">The <c>(server, metric)</c> key the record is persisted under.</param>
    /// <param name="sampleUtc">
    /// The observation's sample instant — the NEWEST stored row's identity, compared for equality only — or
    /// null for a host that has none. Naive UTC for every arm today, except the CPU arm on a row written before
    /// V134 (the target's local clock; see <see cref="AlertServerSnapshot.CpuSampleTimeUtc"/>).
    /// </param>
    /// <returns>The edge this observation produced, and whether the subject is firing after it.</returns>
    private async Task<(PersistenceOutcome Outcome, bool IncidentOpen)> ObservePersistenceAsync(
        ConcurrentDictionary<string, AlertPersistenceRecord> records, string metricName, string key,
        DateTime? sampleUtc, bool breaching, int breachSamples, int clearSamples)
    {
        var priorRecord = records.TryGetValue(key, out var cached) ? cached : AlertPersistenceRecord.Initial;

        /* != and not > — a different instant is a different sample whichever clock stamped it; the summary
           above says why order was the wrong test (#3744). */
        bool freshSample = !sampleUtc.HasValue
            || !priorRecord.LastObservedSampleUtc.HasValue
            || sampleUtc.Value != priorRecord.LastObservedSampleUtc.Value;

        if (!freshSample)
        {
            return (PersistenceOutcome.None, priorRecord.State.Firing);
        }

        var evaluation = AlertPersistenceGate.Evaluate(priorRecord.State, breaching, breachSamples, clearSamples);
        var nextRecord = new AlertPersistenceRecord(evaluation.State, sampleUtc ?? priorRecord.LastObservedSampleUtc);

        if (!nextRecord.Equals(priorRecord))
        {
            records[key] = nextRecord;
            await SavePersistenceAsync(key, metricName, nextRecord);
        }

        return (evaluation.Outcome, nextRecord.State.Firing);
    }

    /// <summary>
    /// Persists one server's gate record for one metric (#3282; generalised over the metric for #3653 A5),
    /// absorbing store failures the way every other state write in this class does: the gate has already
    /// decided this observation from the in-memory record, so a dropped write costs the streak across a
    /// restart and never an alert.
    /// </summary>
    private async Task SavePersistenceAsync(string key, string metricName, AlertPersistenceRecord record)
    {
        try
        {
            await _stateStore.SaveAlertPersistenceAsync(key, metricName, record);
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's counter, and Warning rather than Error — the same call
               SaveOccurrencesAsync makes for the same reason. That counter is about READS the alert pass
               performs and swallows, measured against a denominator of alert passes; a write in its
               numerator would read as the pass going blind on a condition when in fact the condition was
               evaluated correctly and only the memory of it was lost. The seed LOAD above is a read and is
               counted there. One catch block for every gated metric, so the census exemption is one entry. */
            _logger?.LogWarning("Could not persist the {Metric} persistence gate for {ServerKey}: {Message}", metricName, key, ex.Message);
        }
    }

    /* ---------------- blocking (Lite AlertEngine.cs:116-194) ---------------- */

    private async Task CheckBlockingAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed,
        IReadOnlyList<string> excludedDatabases, CancellationToken ct)
    {
        /* #7295: without the saved count watermark the gate would run from 0 and page counts a page already carried. Read again next sweep. */
        if (!_countWatermarksSeeded.ContainsKey(key))
        {
            return;
        }

        List<BlockedProcessAlertRow>? blockingRows = null;
        int effectiveBlockingCount = 0;
        long worstBlockingWaitMs = 0;
        IReadOnlyList<BlockedProcessAlertRow> blockingEvents = Array.Empty<BlockedProcessAlertRow>();

        if (_settings.BlockingEnabled)
        {
            var readClock = Stopwatch.StartNew();
            try
            {
                /* ONE fetch serves the rolling count, the excluded-database recount (:118-133),
                   and the fired alert's context (:172) — see class remarks adaptation (1). */
                blockingRows = await _readAdapter.GetRecentBlockedProcessReportsAsync(key, hoursBack: RollingCountWindowHours, ct);

                /* #5644 W1/W2: the value is the number of blocking WAITS, not blocked-process reports.
                   SQL Server reports a still-blocked session every threshold seconds, so a one-minute wait
                   is about eleven report rows; counting rows alerted on one wait eleven times over. One
                   event is one blocked session, blocker and wait start, with its longest wait time.
                   BlockingWaitRows is the one place that set is built, and the card's "Blocking chain (xN)"
                   groups are drawn from the SAME list, so the value is the sum of the chain counts. It also
                   carries Lite's overview semantics (LocalDataService.Overview.cs:74-77): the XE
                   blocked-process-report waits when there are any, else the DMV-snapshot waits (AWS RDS /
                   unset blocked-process threshold), and the excluded-database filter (:118-127), whose rows
                   with no database always pass. The XE-or-DMV choice is made on the rows BEFORE the excluded
                   filter, as before: XE reports that sit only in excluded databases count zero and
                   do not fall back to DMV waits. The old shape counted every row, then recounted outside
                   the excluded set only once the raw count reached the threshold; filtering before counting
                   keeps that fire decision and gives a watermark that tracks the filtered count throughout. */
                var blockingWaits = AlertContextBuilders.BlockingWaitRows(blockingRows, excludedDatabases);
                effectiveBlockingCount = blockingWaits.Count;
                blockingEvents = blockingWaits;
                /* #7083: the page rule needs the longest wait among these events (BlockingPageRule). */
                worstBlockingWaitMs = blockingWaits.Count == 0 ? 0 : blockingWaits.Max(w => w.WaitTimeMs);
                _checkFailures.Succeeded((key, "blocking"));
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                /* :129-132 shape — log and skip this check for the sweep (class remarks
                   adaptation (2)): never run the gate on a fabricated zero count. */
                LogCheckFailure(key, "blocking", ex, "Failed to check blocking for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(key, "blocking", readClock.ElapsedMilliseconds);
                return;
            }
        }

        /* Edge-trigger the rolling 1-hour count (#1091) — :135-150. */
        int blockingWatermark = _lastAlertedBlockingCount.TryGetValue(key, out var labc) ? labc : 0; /* :138 */
        bool blockingCooldownElapsed = CooldownElapsed(_lastBlockingAlert, key, now, alertCooldown); /* :139 */
        int blockingThreshold = Threshold(AlertThresholdKey.BlockingCountThreshold, key);
        int blockingWaitBarSeconds = Threshold(AlertThresholdKey.BlockingWaitSecondsThreshold, key);
        bool wasBlockingActiveBefore = _activeBlockingAlert.TryGetValue(key, out var wasBlockingBefore) && wasBlockingBefore;
        /* #7083: pages on the count arm (threshold events AND a 15 s worst wait) or on one event at the wait bar. */
        var blockingDecision = _settings.BlockingEnabled
            ? BlockingPageRule.Evaluate(effectiveBlockingCount, blockingThreshold, worstBlockingWaitMs, blockingWaitBarSeconds,
                blockingWatermark, blockingCooldownElapsed, suppressed, wasBlockingActiveBefore)
            : new RollingCountAlertGate.Decision(false, false, 0);                  /* :140-142 */
        _lastAlertedBlockingCount[key] = blockingDecision.Watermark;                /* :143 */
        if (blockingDecision.Watermark != blockingWatermark)                        /* :147 — persist on change (#1145) */
        {
            await _stateStore.SaveEdgeTriggerWatermarkAsync(key, BlockingWatermarkMetric, blockingDecision.Watermark); /* :149 */
        }

        bool wasBlockingActive = _activeBlockingAlert.TryGetValue(key, out var wasBlocking) && wasBlocking; /* :152 */
        _activeBlockingAlert[key] = blockingDecision.Active;                        /* :153 */

        /* #2216: observe THIS sweep's fingerprints, whether or not an alert is delivered. Outside the Fire
           branch deliberately — see ObserveOccurrencesAsync: counting only at delivery time lets an event
           that ages out during a cooldown mask an arrival, and the total undercounts by exactly the number
           of events the window retired while nobody was looking. Skipped when the gate is disabled or the
           fetch failed (blockingRows null), because there is no observation to make. */
        var blockingOccurrences = default(OccurrenceTotals);
        if (blockingRows is not null)
        {
            blockingOccurrences = await ObserveOccurrencesAsync(
                key, BlockingWatermarkMetric,
                AlertContextBuilders.BlockingIncidents(fingerprintServer, blockingRows, excludedDatabases),
                now);
        }

        if (blockingDecision.Fire)                                                  /* :155 */
        {
            var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = BlockingWatermarkMetric }; /* :157 */
            var mute = JudgeMute(muteCtx);                                  /* :158 */
            _lastBlockingAlert[key] = now;                                          /* :159 */

            /* :172-173 — Lite's BuildBlockingContextAsync refetches the same rows; the engine
               reuses this sweep's fetch (identical query/window). */
            var blockingContext = AlertContextBuilders.BuildBlockingContext(
                fingerprintServer, blockingRows, excludedDatabases, blockingOccurrences.Decorate);
            blockingContext = AlertSampleAge.Stamp(blockingContext, "blocked process", AlertSampleAge.Newest(blockingRows!.Select(r => r.EventTime)), now);
            var detailText = AlertContextBuilders.ContextToDetailText(blockingContext);

            /* :175-183 — SendDetectedAlertAsync's #1141/#1236 delivery-mode fan-out is an
               IAlertDeliverer concern; the engine emits one outcome. ShortMessage = the toast body
               of :167. Numerics carried explicitly (#1830): the count text happens to parse today,
               but the stored value must not depend on parse luck. */
            var delivery = await FireAsync(new AlertOutcome(
                key, serverName, BlockingWatermarkMetric,
                effectiveBlockingCount.ToString(),
                blockingThreshold.ToString(),
                blockingContext, detailText,
                NumericCurrentValue: effectiveBlockingCount, NumericThresholdValue: blockingThreshold,
                Muted: mute.Muted, Hold: mute.Hold, Severity: blockingContext?.SeverityOverride,
                ShortMessage: $"{effectiveBlockingCount} blocking {(effectiveBlockingCount == 1 ? "session" : "sessions")}"), ct);
            AfterFire(BlockingWatermarkMetric, _lastBlockingAlert, key, now, alertCooldown, delivery);

            /* #4752: the gate advanced the watermark to this count, and it was saved, BEFORE delivery. A fire
               whose every channel failed would leave the retry sweep seeing no new blocking, and the alert
               would stay lost until the count rose. Put the watermark back to its decayed pre-fire value (the
               gate's own rule: a watermark above the current count drops to it) and save that, so the retry
               sees the count above the watermark and fires again. */
            if (EveryChannelFailed(delivery))
            {
                var unannouncedWatermark = Math.Min(blockingWatermark, effectiveBlockingCount);
                _lastAlertedBlockingCount[key] = unannouncedWatermark;
                await _stateStore.SaveEdgeTriggerWatermarkAsync(key, BlockingWatermarkMetric, unannouncedWatermark);
            }
        }
        else if (!blockingDecision.Active && wasBlockingActive)                     /* :185 */
        {
            /* #2216: the incident is over, so its per-fingerprint counters are too — the next incident's
               total should start from 1 with a start time that says so. When this sweep OBSERVED (rows
               fetched), the observation above already recorded that: an empty window yields an empty state
               set, which the replace-the-set contract writes as a delete. Rows are null only when the gate
               is DISABLED — a fetch failure returns before reaching here — and turning the alert off should
               still drop the counters rather than leave them for the staleness horizon. */
            if (blockingRows is null)
            {
                await ClearOccurrencesAsync(key, BlockingWatermarkMetric);
            }

            if (!suppressed && _settings.BlockingEnabled)                           /* :187 */
            {
                await NotifyResolutionAsync(new AlertResolution(
                    key, serverName, BlockingWatermarkMetric,
                    OpenEngineAlerts.BlockingClearedTitle,                                            /* :190 */
                    BlockingPageRule.ClearedMessage(serverName, blockingThreshold, blockingWaitBarSeconds)), ct);  /* :191, #7083 */
            }
        }
        else if (_settings.BlockingEnabled && blockingRows is not null
            && BlockingPageRule.IsHeldBack(effectiveBlockingCount, blockingThreshold, worstBlockingWaitMs, blockingWaitBarSeconds,
                wasBlockingActive, suppressed))
        {
            /* #7083 part 2: the count reached the bar and nothing pages (every wait under the 15 s floor, none at the one-event
               bar, no Blocking Detected incident open). Record one held row for the digest per cooldown, and only when the window holds a
               wait newer than the last held row's (one burst is one row, not one per cooldown for the hour it stays in the window). It stamps
               _lastBlockingHold, never _lastBlockingAlert, and records no escalation tier, so a real page right after goes out at once.
               A mute rule still wins: a muted server gets no digest line. */
            var holdMute = JudgeMute(new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = BlockingWatermarkMetric });
            if (!holdMute.Muted
                && BlockingPageRule.TryHold(_lastBlockingHold, _lastBlockingHoldObservation, key, now, alertCooldown,
                    BlockingPageRule.NewestWaitStart(blockingEvents), effectiveBlockingCount, blockingThreshold,
                    worstBlockingWaitMs, blockingWaitBarSeconds, wasBlockingActive, suppressed))
            {
                var holdContext = AlertContextBuilders.BuildBlockingContext(
                    fingerprintServer, blockingRows, excludedDatabases, blockingOccurrences.Decorate);
                holdContext = AlertSampleAge.Stamp(holdContext, "blocked process", AlertSampleAge.Newest(blockingRows.Select(r => r.EventTime)), now);
                var chain = BlockingPageRule.LongestChain(blockingEvents.Select(e => (e.BlockedSpid, e.BlockingSpid)));
                var holdReason = BlockingPageRule.HoldReason(effectiveBlockingCount, worstBlockingWaitMs, chain);
                await FireAsync(new AlertOutcome(
                    key, serverName, "Blocking Detected",
                    effectiveBlockingCount.ToString(),
                    blockingThreshold.ToString(),
                    holdContext, AlertContextBuilders.ContextToDetailText(holdContext),
                    NumericCurrentValue: effectiveBlockingCount, NumericThresholdValue: blockingThreshold,
                    Muted: false, Hold: new AlertHold(holdReason), Severity: holdContext?.SeverityOverride,
                    ShortMessage: holdReason), ct);
            }
        }

        /* #1839 — the second, independent blocking gate, evaluated here so it can reuse THIS sweep's
           blocked-process rows for its content instead of refetching them. Deliberately downstream of
           the count gate's fetch-failure `return` above: when the store can't answer for blocked
           processes it can't answer for blocking snapshots either, and firing a wait alert with no
           incident content is worse than skipping the sweep (state untouched, same as every other
           check's failure shape). */
        await CheckBlockingWaitAsync(key, serverName, serverId, fingerprintServer, now, alertCooldown, suppressed, blockingRows, excludedDatabases, ct);
    }

    /* ---------------- per-fingerprint occurrence counters (#2216) ---------------- */

    /// <summary>
    /// Observes one sweep's incidents for a metric: loads the persisted per-fingerprint state, accumulates
    /// this sweep's window counts into it, persists when there is something to write, and returns the totals
    /// for the fired alert to attach.
    ///
    /// <para>Called on EVERY sweep that successfully fetched rows — NOT only the sweeps that deliver. That is
    /// the whole reason the accumulator keeps a mark separate from
    /// <see cref="RollingCountAlertGate"/>'s: observing only at delivery time makes the two marks advance at
    /// the same cadence, and then every event that ages out of the window during a cooldown masks an arrival
    /// and the total silently undercounts. A sweep's grouping is UNCAPPED for the same reason the observation
    /// is unconditional — the render path's top-N cap is a display budget, and a fingerprint outside it still
    /// has a live incident whose state must not be dropped.</para>
    ///
    /// <para>Failure-isolated at both ends: a store that cannot answer yields an empty map, which the
    /// accumulator treats as first contact — every total equals its window count, exactly the pre-#2216
    /// information. An alert that is already firing must never be lost to bookkeeping.</para>
    /// </summary>
    private async Task<OccurrenceTotals> ObserveOccurrencesAsync(
        string key, string metricName, IReadOnlyList<AlertIncident> incidents, DateTime now)
    {
        IReadOnlyDictionary<string, IncidentOccurrenceState> persisted;
        try
        {
            persisted = await _stateStore.LoadIncidentOccurrencesAsync(key, metricName)
                ?? EmptyOccurrenceStates;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: an occurrence total is bookkeeping ABOUT an alert,
               not the condition read the alert is judged on. The check still fires or resolves on its own
               evidence when this fails, so alerting did not go blind — it lost a count. */
            _logger?.LogWarning("Could not load incident occurrences for {Metric}: {Message}", metricName, ex.Message);
            persisted = EmptyOccurrenceStates;
        }

        var result = IncidentOccurrenceAccumulator.Accumulate(incidents, persisted, now, OccurrenceStaleAfter);

        if (result.Changed)
        {
            await SaveOccurrencesAsync(key, metricName, result.States);
        }

        return new OccurrenceTotals(result.States);
    }

    /// <summary>
    /// Records the falling edge: the metric has no incidents left, so its counters are cleared and the next
    /// incident starts from 1 with a fresh start time. An empty set IS the clear — see
    /// <see cref="IAlertStateStore.SaveIncidentOccurrencesAsync"/>.
    /// </summary>
    private Task ClearOccurrencesAsync(string key, string metricName) =>
        SaveOccurrencesAsync(key, metricName, EmptyOccurrenceStates);

    private async Task SaveOccurrencesAsync(
        string key, string metricName, IReadOnlyDictionary<string, IncidentOccurrenceState> states)
    {
        try
        {
            await _stateStore.SaveIncidentOccurrencesAsync(key, metricName, states);
        }
        catch (Exception ex)
        {
            /* A dropped write costs accuracy on the next delivery's total — that fingerprint reads as new
               and restarts, with a start time saying so — never a missed or duplicated alert. */
            /* NOT counted by #3013's counter: a WRITE, and the counter is about reads the alert pass performs
               and swallows. Logged at Warning for the same reason. */
            _logger?.LogWarning("Could not persist incident occurrences for {Metric}: {Message}", metricName, ex.Message);
        }
    }

    private static readonly IReadOnlyDictionary<string, IncidentOccurrenceState> EmptyOccurrenceStates =
        new Dictionary<string, IncidentOccurrenceState>(StringComparer.Ordinal);

    /// <summary>
    /// This sweep's per-fingerprint totals, ready for the fired alert's incidents to pick up.
    ///
    /// <para>The accounting is already DONE by the time this exists — <see cref="Decorate"/> is a pure
    /// lookup, not a second accumulation. That split is what keeps the arithmetic honest: the counting
    /// happens once per sweep against the store, and the render path merely reads it. An earlier shape had
    /// the builder's decorator do the accumulating, which meant it only ran on the sweeps that delivered an
    /// alert and only for the incidents that survived the render cap.</para>
    /// </summary>
    private readonly struct OccurrenceTotals
    {
        private readonly IReadOnlyDictionary<string, IncidentOccurrenceState> _states;

        internal OccurrenceTotals(IReadOnlyDictionary<string, IncidentOccurrenceState> states) =>
            _states = states;

        /// <summary>
        /// The builder's pre-render hook. Attaches each incident's total; an incident with no state (a blank
        /// fingerprint, or the vanishingly unlikely case of the render path grouping to a key the sweep's
        /// grouping did not produce) is passed through carrying null, which reads as "no total available"
        /// rather than a fabricated zero.
        /// </summary>
        internal IReadOnlyList<AlertIncident> Decorate(IReadOnlyList<AlertIncident> incidents)
        {
            if (_states is null || _states.Count == 0)
            {
                return incidents;
            }

            var decorated = new List<AlertIncident>(incidents.Count);
            foreach (var incident in incidents)
            {
                decorated.Add(
                    incident is not null
                    && !string.IsNullOrEmpty(incident.DedupKey)
                    && _states.TryGetValue(incident.DedupKey, out var state)
                        ? incident with
                        {
                            TotalOccurrences = state.TotalOccurrences,
                            IncidentStartedUtc = state.IncidentStartedUtc,
                            /* #2361: LastObservedUtc already exists on the state -- it is the value the
                               staleness horizon compares against so a flat incident does not expire itself.
                               It simply never reached the incident. This is a projection, not a new
                               measurement, which is why it rides the same hook as the two above it. */
                            LastEventUtc = state.LastObservedUtc,
                        }
                        : incident!);
            }

            return decorated;
        }
    }

    /* ---------------- blocking wait time (#1839) ---------------- */

    /// <summary>
    /// The total-blocked-wait gate: LEVEL-triggered on the sum of <c>wait_time_ms</c> in the latest
    /// blocking snapshot, mirroring the High CPU mechanism above (incident open → cooldown re-fire while
    /// still above → resolve on the way down) rather than the count gate's rolling-window edge trigger.
    /// The two answer different questions — a count cannot distinguish one session blocked for an hour
    /// from one blocked for a second — so this reports under its OWN metric name, keeping mute rules,
    /// history rows and cooldown state from tangling with "Blocking Detected".
    /// <para>
    /// Both gates sit under <see cref="IAlertEngineSettings.BlockingEnabled"/>: turning blocking alerts
    /// off must silence both, exactly as a user reading one toggle would expect. With the threshold at
    /// its shipped 0 the adapter read never happens at all.
    /// </para>
    /// <para>
    /// Since #3653 (A5, ruling Q4) the FIRE decision sits behind the shared <see cref="AlertPersistenceGate"/>
    /// as a DISJUNCTION: one fresh snapshot at or above <see cref="BlockingWaitSingleSnapshotMultiplier"/> × the
    /// bar fires at once; anything between the bar and that multiple must hold for
    /// <see cref="BlockingWaitBreachSamples"/> consecutive collections. The pre-gate arm fired on the first
    /// snapshot over the bar and resolved on the first under it, which on the measured store class was 102
    /// episodes, 97 of them one snapshot long — a page and a Cleared per collector cycle. The fire names the
    /// arm that admitted it (<c>Fired By</c>) so a reader of the card, the history row or
    /// <c>get_alert_history</c> can tell a severe pile-up from a sustained one.
    /// </para>
    /// </summary>
    private async Task CheckBlockingWaitAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed,
        List<BlockedProcessAlertRow>? blockingRows, IReadOnlyList<string> excludedDatabases, CancellationToken ct)
    {
        int thresholdSeconds = Threshold(AlertThresholdKey.BlockingWaitSecondsThreshold, key);
        bool enabled = _settings.BlockingEnabled && thresholdSeconds > 0;

        if (!enabled)
        {
            /* Not an observation (the CPU arm's rule): switching blocking alerts off, or zeroing this
               threshold, is not the blocking clearing. The gate is left exactly as it stands — an open
               incident stays open and un-announced, a partial streak keeps its count — and re-enabling
               resumes from there. The pre-gate arm reached the same silence through its `!suppressed &&
               enabled` guard on the resolve, but forgot the incident while doing so; the persisted record
               does not. */
            return;
        }

        /* #7295: without the saved blocking wait persistence record this check would run from an empty record and page or stay quiet on a streak the
           last life already counted. Skipped until the seed has read it; the next sweep reads again. */
        if (!IsSeeded(key, BlockingWaitSeedStep))
        {
            return;
        }

        CurrentBlockingWaitResult? current;
        var readClock = Stopwatch.StartNew();
        try
        {
            current = await _readAdapter.GetCurrentBlockingWaitAsync(key, ct);
            _checkFailures.Succeeded((key, "blocking wait time"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Log and skip for the sweep — state untouched, so a transient store error neither
               fires nor resolves (the same adaptation (2) shape as the count gate). */
            LogCheckFailure(key, "blocking wait time", ex, "Failed to check blocking wait time for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "blocking wait time", readClock.ElapsedMilliseconds);
            return;
        }

        if (current is null)
        {
            /* NO-DATA FREEZES THE GATE — never a breach, never a clear (#3653 A5, the tempdb arm's rule). A
               store with no blocking snapshot for this server at all is the shipped state of a server that
               has never blocked, and for one with an open incident it means the rows went away (a retention
               pass, a reset store) — an absence of evidence either way. The pre-gate arm read null as "not
               above" and would have announced a Cleared off it; resolving on absent evidence fabricates a
               recovery exactly as firing on it would fabricate an alert. Distinct from a STALE snapshot,
               which is evidence and is handled below. */
            return;
        }

        long thresholdMs = (long)thresholdSeconds * 1000L;

        /* THE TWO KINDS OF CLEAR, and why a stale snapshot is one of them here when a missing tempdb row is
           not (#1812's rule, kept through the gate). dmv_blocking_snapshot writes rows only while something
           is blocked, so "the latest snapshot" after the blocking ends never advances again — it just ages.
           A snapshot older than three cycles is therefore the collector's only way of saying the blocking is
           over, and holding a level-triggered incident open on it would re-page every cooldown about
           blocking that ended an hour ago (the failure CurrentBlockingWaitResult names). A stale clear has no
           collection instant of its own — the stale row's is the breach already counted — so it is observed
           with a null instant, i.e. per sweep, and with BlockingWaitClearSamples = 1 the first stale sweep
           resolves: the same instant the arm resolved at before the gate. The resolve message keeps the
           threshold rather than quoting the stale total, which is not a current number. Observed only for a
           subject the gate has actually counted (a partial streak or an open incident): a server whose only
           snapshot is a week-old one it never breached on has nothing to clear, and observing it anyway
           would write one "0 breaches, 1 clear" row per such server for no reader. */
        if (!current.SnapshotIsFresh)
        {
            if (!_blockingWaitPersistence.TryGetValue(key, out var stalePrior)
                || (!stalePrior.State.Firing && stalePrior.State.ConsecutiveBreaches == 0))
            {
                return;
            }

            var (staleOutcome, _) = await ObservePersistenceAsync(
                _blockingWaitPersistence, BlockingWaitPersistenceMetric, key, sampleUtc: null, breaching: false,
                BlockingWaitBreachSamples, BlockingWaitClearSamples);

            if (staleOutcome == PersistenceOutcome.Resolve && !suppressed)
            {
                await NotifyResolutionAsync(new AlertResolution(
                    key, serverName, BlockingWaitPersistenceMetric,
                    OpenEngineAlerts.BlockingWaitClearedTitle,
                    $"{serverName}: Total blocked wait back under {thresholdSeconds}s"), ct);
            }

            return;
        }

        bool breaching = current.TotalWaitMs >= thresholdMs;
        bool singleSnapshot = breaching && current.TotalWaitMs >= thresholdMs * BlockingWaitSingleSnapshotMultiplier;

        /* CONSECUTIVE MEANS ADJACENT. A breaching snapshot that lands more than BlockingWaitEpisodeGapFactor
           cadences after the last one this gate counted had at least one quiet collection between them — a
           cycle in which the collector found nothing to write — so it starts a NEW episode and the partial
           streak restarts at this sample. Only a streak that has not fired is restarted: an OPEN incident
           holds across a short gap exactly as the level-triggered arm always held it (its clears are a fresh
           sub-bar snapshot or a stale one, above), so a sustained event with one quiet minute inside it is
           still one incident. Reset in place rather than through the gate because the gate has no "start
           over" primitive and adding one for a rule only this collector's row shape needs would be the
           general mechanism bending to one arm. The record's LastObservedSampleUtc is kept so the freshness
           rule below still sees THIS snapshot as new. A host that supplies no cadence never restarts, and
           the streak degrades to "breaching snapshots inside the freshness window" — stated, not silent. */
        if (breaching
            && current.CadenceMinutes is int cadenceMinutes && cadenceMinutes > 0
            && _blockingWaitPersistence.TryGetValue(key, out var priorRecord)
            && !priorRecord.State.Firing
            && priorRecord.State.ConsecutiveBreaches > 0
            && priorRecord.LastObservedSampleUtc is DateTime lastCounted
            && current.SnapshotTime - lastCounted > TimeSpan.FromMinutes(cadenceMinutes * BlockingWaitEpisodeGapFactor))
        {
            _blockingWaitPersistence[key] = new AlertPersistenceRecord(PersistenceState.Initial, priorRecord.LastObservedSampleUtc);
        }

        /* THE DISJUNCTION, through one gate: the bar handed to the gate is ONE sample when this snapshot alone
           is at or above the single-snapshot multiple and BlockingWaitBreachSamples otherwise. A one-sample bar
           fires on the first fresh breaching observation and opens the incident on the same record the
           consecutive arm would have opened it on, so the clear that follows is the same clear — the
           "still RECORDS the observation" half of the ruling. The gate caps the running breach count at the
           bar it was handed, so a 3× fire leaves ConsecutiveBreaches at 1 in the persisted row; the count is
           the gate's working memory and nothing renders it, and the Firing bit is what a restart reads. */
        var (outcome, incidentOpen) = await ObservePersistenceAsync(
            _blockingWaitPersistence, BlockingWaitPersistenceMetric, key, current.SnapshotTime, breaching,
            singleSnapshot ? 1 : BlockingWaitBreachSamples, BlockingWaitClearSamples);

        if (incidentOpen && breaching)
        {
            if (!suppressed && CooldownElapsed(_lastBlockingWaitAlert, key, now, alertCooldown))
            {
                var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = BlockingWaitPersistenceMetric };
                var mute = JudgeMute(muteCtx);
                _lastBlockingWaitAlert[key] = now;                                  /* stamped even when muted */

                /* Same incident content the count gate ships, built from the rows this sweep already
                   fetched — an operator who gets this alert gets today's Blocking Detected detail. The gate
                   item is PREPENDED so the first thing a reader of the card or of get_alert_history's
                   context_json sees is which arm admitted this delivery and the numbers it was judged on;
                   the blocked-process rows may be absent (a DMV-only episode has no report), and the item
                   exists regardless, so the context is never null on a fire from this arm. */
                var blockingContext = AlertContextBuilders.BuildBlockingContext(fingerprintServer, blockingRows, excludedDatabases)
                    ?? new AlertContext();
                blockingContext.Details.Insert(0, AlertContextBuilders.BuildBlockingWaitGateItem(
                    current, thresholdSeconds, singleSnapshot ? BlockingWaitFiredBySingleSnapshot : BlockingWaitFiredByConsecutive));
                AlertSampleAge.Stamp(blockingContext, "blocking wait", current.SnapshotTime, now);
                var detailText = AlertContextBuilders.ContextToDetailText(blockingContext);

                /* REAL numerics (#1830): the display text is prose ("745s across 3 blocked sessions"),
                   which no history-store parser could turn back into a number — the value has to travel
                   as a number or every history row lands at 0, which is the defect #1830 just fixed. */
                double totalWaitSeconds = current.TotalWaitSeconds;
                var delivery = await FireAsync(new AlertOutcome(
                    key, serverName, BlockingWaitPersistenceMetric,
                    $"{totalWaitSeconds:F0}s across {current.BlockedSessionCount} blocked {(current.BlockedSessionCount == 1 ? "session" : "sessions")}",
                    $"{thresholdSeconds}s",
                    blockingContext, detailText,
                    NumericCurrentValue: totalWaitSeconds, NumericThresholdValue: thresholdSeconds,
                    Muted: mute.Muted, Hold: mute.Hold, Severity: blockingContext.SeverityOverride,
                    ShortMessage: $"{totalWaitSeconds:F0}s total blocked wait across {current.BlockedSessionCount} {(current.BlockedSessionCount == 1 ? "session" : "sessions")} (threshold: {thresholdSeconds}s)"), ct);
                AfterFire(BlockingWaitPersistenceMetric, _lastBlockingWaitAlert, key, now, alertCooldown, delivery);
            }
        }
        else if (outcome == PersistenceOutcome.Resolve)
        {
            /* The falling edge, from the gate: produced exactly once, on the first fresh snapshot under the
               bar while an incident is open (BlockingWaitClearSamples). Still gated on !suppressed, exactly
               as before; `enabled` is true here by construction (the disabled arm returned above). */
            if (!suppressed)
            {
                await NotifyResolutionAsync(new AlertResolution(
                    key, serverName, BlockingWaitPersistenceMetric,
                    OpenEngineAlerts.BlockingWaitClearedTitle,
                    $"{serverName}: Total blocked wait back under {thresholdSeconds}s"), ct);
            }
        }
    }

    /* ---------------- deadlocks (Lite AlertEngine.cs:196-271) ---------------- */

    private async Task CheckDeadlocksAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed,
        IReadOnlyList<string> excludedDatabases, CancellationToken ct)
    {
        /* #7295: same skip as CheckBlockingAsync. */
        if (!_countWatermarksSeeded.ContainsKey(key))
        {
            return;
        }

        List<DeadlockAlertRow>? deadlockRows = null;
        int deadlockThreshold = Threshold(AlertThresholdKey.DeadlockCountThreshold, key);
        int effectiveDeadlockCount = 0;

        if (_settings.DeadlockEnabled)
        {
            var readClock = Stopwatch.StartNew();
            try
            {
                /* ONE fetch serves the rolling count, the excluded-database recount (:198-211),
                   and the fired alert's context (:249) — class remarks adaptation (1). */
                deadlockRows = await _readAdapter.GetRecentDeadlocksAsync(key, hoursBack: RollingCountWindowHours, ct);

                /* #7086: a deadlock whose VICTIM is the monitor's own session (its collectors connect as the Darling or
                   Lite application name) is stored and shown but is not the operator's to act on. It leaves the
                   count, the rollup, the occurrence tally and the card. A deadlock where a user session was the
                   victim stays in, even with a monitor session in the graph: the monitor cost the operator work. */
                deadlockRows = deadlockRows
                    .Where(r => !PerformanceMonitor.Common.MonitorApplicationNames.VictimIsMonitorSession(r.DeadlockGraphXml, r.VictimProcessId))
                    .ToList();
                effectiveDeadlockCount = deadlockRows.Count;

                /* :198-205 — recount excluding deadlocks whose processes ALL ran in excluded
                   databases (graph-XML parse via the shared IsDeadlockExcluded). */
                if (excludedDatabases.Count > 0
                    && effectiveDeadlockCount >= deadlockThreshold)
                {
                    effectiveDeadlockCount = deadlockRows
                        .Count(r => !AlertContextBuilders.IsDeadlockExcluded(r, excludedDatabases));
                }
                _checkFailures.Succeeded((key, "deadlocks"));
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                /* :207-210 shape — log and skip (class remarks adaptation (2)). */
                LogCheckFailure(key, "deadlocks", ex, "Failed to check deadlocks for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(key, "deadlocks", readClock.ElapsedMilliseconds);
                return;
            }
        }

        /* #6005: the daily rollup of per-graph signatures, written on every sweep that read the window (not only a fire), so
           the counts the agent gate and the digest read are the day's. A failure is the sink's own to absorb. */
        if (deadlockRows is not null && _deadlockRollup is not null)
        {
            try
            {
                var counted = excludedDatabases.Count == 0
                    ? deadlockRows
                    : deadlockRows.Where(r => !AlertContextBuilders.IsDeadlockExcluded(r, excludedDatabases)).ToList();
                await _deadlockRollup.RecordAsync(key, counted, now, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("The deadlock rollup failed for {Server}: {Message}", serverName, ex.Message);
            }
        }

        /* Edge-trigger the rolling 1-hour count (#1091) — :213-227. */
        int deadlockWatermark = _lastAlertedDeadlockCount.TryGetValue(key, out var ladc) ? ladc : 0; /* :216 */
        /* #5715: graded BEFORE the gate (GradeDeadlockFire is pure) and that one value is the fire's tier, so the
           escalation test and the card cannot disagree. A Warning incident now graded Critical is a fire past the
           cooldown. The gate's own new-event test stays: a Critical rate is a higher count than the Warning's, so
           the watermark the Warning fire left is below it. */
        var deadlockTier = GradeDeadlockFire(effectiveDeadlockCount, _settings.DeadlockRateThresholds);
        var deadlockEscalation = _settings.DeadlockEnabled && _deadlockEscalation.IsEscalation(key, deadlockTier);
        bool deadlockCooldownElapsed = EscalationOpensGate(DeadlockWatermarkMetric, key, deadlockEscalation, _lastDeadlockAlert, now, alertCooldown); /* :217 */
        var deadlockDecision = _settings.DeadlockEnabled
            ? RollingCountAlertGate.Evaluate(effectiveDeadlockCount, deadlockThreshold, deadlockWatermark, deadlockCooldownElapsed, suppressed)
            : new RollingCountAlertGate.Decision(false, false, 0);                  /* :218-220 */
        /* #7086: one page per episode. A watermark above zero means this episode already took its page (the gate
           moves it only on a fire and resets it to zero when the count falls below the threshold, the "Cleared"
           below), so a further count increase inside the episode is not a page. A tier escalation still is. The
           watermark follows the count so the rise is consumed. */
        if (deadlockDecision.Fire && deadlockWatermark > 0 && !deadlockEscalation)
        {
            deadlockDecision = deadlockDecision with { Fire = false, Watermark = effectiveDeadlockCount };
        }
        _lastAlertedDeadlockCount[key] = deadlockDecision.Watermark;                /* :221 */
        if (deadlockDecision.Watermark != deadlockWatermark)                        /* :224 — persist on change (#1145) */
        {
            await _stateStore.SaveEdgeTriggerWatermarkAsync(key, DeadlockWatermarkMetric, deadlockDecision.Watermark); /* :226 */
        }

        bool wasDeadlockActive = _activeDeadlockAlert.TryGetValue(key, out var wasDeadlock) && wasDeadlock; /* :229 */
        _activeDeadlockAlert[key] = deadlockDecision.Active;                        /* :230 */
        if (!deadlockDecision.Active)
        {
            /* #5715: the window emptied (or the alert was switched off): the incident is over, announced or not. */
            _deadlockEscalation.Close(key);
        }

        /* #2216: observe every sweep — see the blocking twin above for why this cannot sit inside Fire. */
        var deadlockOccurrences = default(OccurrenceTotals);
        if (deadlockRows is not null)
        {
            deadlockOccurrences = await ObserveOccurrencesAsync(
                key, DeadlockWatermarkMetric,
                AlertContextBuilders.DeadlockIncidents(fingerprintServer, deadlockRows, excludedDatabases),
                now);
        }

        if (deadlockDecision.Fire)                                                  /* :232 */
        {
            var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = DeadlockWatermarkMetric }; /* :234 */
            var mute = JudgeMute(muteCtx);                                  /* :235 */
            _lastDeadlockAlert[key] = now;                                          /* :236 */
            var priorDeadlockTier = _deadlockEscalation.Highest(key);
            _deadlockEscalation.Record(key, deadlockTier);

            /* :249-250 — context from this sweep's fetch. */
            var deadlockContext = AlertContextBuilders.BuildDeadlockContext(
                fingerprintServer, deadlockRows, excludedDatabases, deadlockOccurrences.Decorate);

            /* #3653 (A8e): GRADE the fire the gate already decided on. Until now this alert carried no tier,
               so every row rendered by NAME — red for one deadlock and red for a hundred — while the fleet
               card beside it banded the same hour Healthy / Warning / Critical on the measured rate tiers
               (#3368: 5/hr is the 99.94th percentile of 14,448 measured server-hours; 20/hr sits inside the
               empty interval between the routine mode's ceiling of 15 and the smallest storm's 90). One
               instrument, both surfaces: the same classifier, the same window the count was taken over
               (RollingCountWindowHours — one hour, so count and rate are one number here and the band's
               one-hour minimum window is met by construction), the same store-tunable pair. The COUNT knob
               still decides WHETHER it fires; the rate tiers decide only how it is coloured, so an operator
               with a count threshold of 1 keeps every fire and a run of 25 in an hour finally reads as the
               storm it is. Warning is the floor rather than the band's Healthy: a fire the operator asked
               for is never rendered as nothing. The tier rides on the context (the #3635 row projection the
               grids and get_alert_history read) AND on the outcome (Lite's deliverer does not fold the
               outcome's severity into the context; Darling's does — setting both makes the two SKUs agree
               by construction, the Poison Wait precedent). */
            deadlockContext ??= new AlertContext();
            deadlockContext.SeverityOverride = deadlockTier;
            deadlockContext.EscalationBypassesCooldown = deadlockEscalation;
            AlertSampleAge.Stamp(deadlockContext, "deadlock", AlertSampleAge.Newest(deadlockRows!.Select(r => r.NewestSampleUtc)), now);
            var detailText = AlertContextBuilders.ContextToDetailText(deadlockContext);

            /* :252-260 — ShortMessage = the toast body of :244. Numerics carried explicitly (#1830):
               the count text happens to parse today, but the stored value must not depend on parse luck. */
            var delivery = await FireAsync(new AlertOutcome(
                key, serverName, DeadlockWatermarkMetric,
                effectiveDeadlockCount.ToString(),
                deadlockThreshold.ToString(),
                deadlockContext, detailText,
                NumericCurrentValue: effectiveDeadlockCount, NumericThresholdValue: deadlockThreshold,
                Muted: mute.Muted, Hold: mute.Hold, Severity: deadlockContext.SeverityOverride,
                ShortMessage: $"{effectiveDeadlockCount} {(effectiveDeadlockCount == 1 ? "deadlock" : "deadlocks")} in the last hour"), ct);
            AfterFire(DeadlockWatermarkMetric, _lastDeadlockAlert, key, now, alertCooldown, delivery);

            /* #4752: the blocking twin above explains it — the watermark moved to this count, and was saved,
               before delivery, so a fire whose every channel failed goes back to the decayed pre-fire value
               and the retry sweep fires again at the same count. */
            if (EveryChannelFailed(delivery))
            {
                /* #5715: the tier goes back with the watermark, so the retry is still the escalation. */
                _deadlockEscalation.Restore(key, priorDeadlockTier);
                var unannouncedWatermark = Math.Min(deadlockWatermark, effectiveDeadlockCount);
                _lastAlertedDeadlockCount[key] = unannouncedWatermark;
                await _stateStore.SaveEdgeTriggerWatermarkAsync(key, DeadlockWatermarkMetric, unannouncedWatermark);
            }
        }
        else if (!deadlockDecision.Active && wasDeadlockActive)                     /* :262 */
        {
            /* #2216: the falling edge — see the blocking twin above for why this is only the disabled-gate
               case; an observed empty window already cleared itself. */
            if (deadlockRows is null)
            {
                await ClearOccurrencesAsync(key, DeadlockWatermarkMetric);
            }

            if (!suppressed && _settings.DeadlockEnabled)                           /* :264 */
            {
                await NotifyResolutionAsync(new AlertResolution(
                    key, serverName, DeadlockWatermarkMetric,
                    EscalationSeed.DeadlocksClearedTitle,                                            /* :267 */
                    $"{serverName}: No deadlocks in the last hour"), ct);           /* :268 */
            }
        }
    }

    /* ---------------- poison waits (Lite AlertEngine.cs:273-339; reshaped by #3539 A4) ---------------- */

    /// <summary>
    /// The SQL Server Poison Wait alert, since #3539 A4 the accumulation shape its PostgreSQL twin
    /// (<c>DarlingWorker.EvaluatePgPoisonWaitAsync</c>) has fired on since #2711: the read sums every
    /// collector delta inside <see cref="PoisonWaitEvaluator.WindowMinutes"/> per poison wait type, and
    /// <see cref="PoisonWaitEvaluator.EvaluateSqlServer(IReadOnlyList{PoisonWaitAccumulation})"/> grades the
    /// sum against the shared bars — Warning at one task continuously starved across the window, Critical at
    /// ten. The retired shape judged ONE collector row's avg-ms-per-wait against
    /// <see cref="IAlertEngineSettings.PoisonWaitThresholdMs"/>, presence-flat CRITICAL: a single 600 ms wait
    /// paged and a storm of thousands of 8 ms THREADPOOL waits slept. The measured basis is on the evaluator.
    ///
    /// <para><b>One alert per server, as before</b>, not one per wait type like the PostgreSQL host: the
    /// delivery shape (metric-level cooldown fallback, detail items with no incidents, mute keyed on the worst
    /// wait type — Lite's documented limitation) is what every downstream reader of this alert already
    /// understands, and the graded severity is the worst wait type's. Changing the per-server contract is a
    /// separate decision from changing what the number means.</para>
    ///
    /// <para><b>The clear arm requires an observation.</b> A standing alert clears when the window holds at
    /// least one poison-type collector row AND no type is over the bar — which, because the sum is rolling,
    /// happens only once enough of the wait has aged out, up to a full window late (the PostgreSQL twin
    /// accepts the same lateness). An EMPTY read — no wait_stats rows for any poison type in ten minutes — is
    /// the collector not delivering, not the server going quiet: THREADPOOL has lifetime wait on any server
    /// that has been up long enough to fire this alert, so its row is written every cycle. An absent
    /// measurement holds the flag where it is (the #3282 rule for a CPU reading that stops arriving); the
    /// retired shape announced "Cleared" on that same silence.</para>
    /// </summary>
    private async Task CheckPoisonWaitsAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.PoisonWaitEnabled)                                           /* :274 */
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            var accumulated = await _readAdapter.GetPoisonWaitAccumulationAsync(key, PoisonWaitEvaluator.WindowMinutes, ct);
            readClock.Restart();

            var findings = PoisonWaitEvaluator.EvaluateSqlServer(accumulated);

            if (findings.Count > 0)
            {
                _activePoisonWaitAlert[key] = true;                                 /* :282 */

                /* The read adapter's window can hand back the SAME newest row across multiple sweeps when
                   the collector lags the cooldown — see the field's own doc comment. Only a collection_time
                   newer than the one last fired on counts as a fresh observation; a cooldown-elapsed re-ask
                   against an unrefreshed window must wait for the NEXT collector row rather than re-fire on
                   a sum it already reported. Taken over the FIRING types only, as before: a quiet type's
                   newer row is not a new observation of the type that is over the bar. */
                var newestCollectionTime = findings.Max(f => f.NewestCollectionTime);
                bool hasFreshCollection = !_lastPoisonWaitCollectionTime.TryGetValue(key, out var lastCollectionTime)
                    || newestCollectionTime > lastCollectionTime;

                /* #5715: the worst finding's tier (findings[0], worst-first from the evaluator) is read before the gate and is
                   the fire's tier. A Warning incident now graded Critical is delivered past the cooldown; the fresh-collection
                   guard still applies, so the escalation rests on a reading newer than the one the Warning went out on. */
                var worst = findings[0];                                            /* :285 — worst-first from the evaluator */
                var escalation = _poisonWaitEscalation.IsEscalation(key, worst.Severity);

                if (!suppressed && hasFreshCollection && EscalationOpensGate("Poison Wait", key, escalation, _lastPoisonWaitAlert, now, alertCooldown)) /* :283 */
                {
                    var allWaitNames = string.Join(", ", findings.ConvertAll(f => f.CurrentValueClause)); /* :286 */

                    /* :288-293 — mute keys on the worst (highest severity, then most accumulated wait)
                       firing wait type; same documented limitation as Lite. */
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = "Poison Wait", WaitType = worst.WaitType };
                    var mute = JudgeMute(muteCtx);
                    _lastPoisonWaitAlert[key] = now;                                /* :294 */
                    _lastPoisonWaitCollectionTime[key] = newestCollectionTime;
                    var priorTier = _poisonWaitEscalation.Highest(key);
                    _poisonWaitEscalation.Record(key, worst.Severity);

                    /* One detail item per firing type, no incidents — the shape IncidentDeliveryFilter
                       documents for this metric (metric-level cooldown fallback). The severity rides on the
                       context's override as well as the outcome, because the channel builders read the
                       context (the #1136 low-disk grading path) while Darling's deliverer folds the outcome's
                       in only when the context has none (#2090); setting both makes the two agree by
                       construction on both SKUs. */
                    /* #4223: the worst-graded wait type as structured data, the same value the mute
                       context above already keys on — an alert-notebook reader can branch on it without
                       parsing the detail heading or the prose. */
                    var poisonContext = new AlertContext { SeverityOverride = worst.Severity, WaitType = worst.WaitType, EscalationBypassesCooldown = escalation };
                    AlertSampleAge.Stamp(poisonContext, "wait stats", newestCollectionTime, now);
                    foreach (var finding in findings)
                    {
                        poisonContext.Details.Add(new AlertDetailItem
                        {
                            Heading = finding.WaitType,
                            Fields = new()
                            {
                                ("Accumulated wait", string.Create(CultureInfo.InvariantCulture,
                                    $"{finding.AccumulatedSeconds:N0} s over the last {PoisonWaitEvaluator.WindowMinutes} min")),
                                ("Avg tasks stuck", string.Create(CultureInfo.InvariantCulture, $"{finding.AvgWaiters:N2}")),
                                ("Waits completed", string.Create(CultureInfo.InvariantCulture, $"{finding.AccumulatedWaits:N0}")),
                                ("Severity", finding.Severity == AlertSeverityLevel.Critical ? "CRITICAL" : "WARNING"),
                                ("Remedy", PoisonWaitEvaluator.SqlServerRemedyFor(finding.WaitType)),
                            }
                        });
                    }
                    var detailText = AlertContextBuilders.ContextToDetailText(poisonContext);   /* :308 */

                    /* :310-320. ShortMessage = the toast body of :302. Numerics are the worst type's
                       accumulated milliseconds against the bar it crossed, also in milliseconds — the unit
                       the history formatter already renders this metric in, and the PostgreSQL twin's
                       exact numeric pair. */
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Poison Wait",
                        allWaitNames,
                        worst.ThresholdValue,
                        poisonContext, detailText,
                        NumericCurrentValue: worst.AccumulatedWaitMs,
                        NumericThresholdValue: worst.NumericThresholdValue,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: worst.Severity,
                        ShortMessage: worst.ShortMessage), ct);
                    AfterFire("Poison Wait", _lastPoisonWaitAlert, key, now, alertCooldown, delivery);

                    /* #4752: the newest-collection marker was written before delivery too, and the retry
                       sweep would see the same collection as already reported. A fire nobody received
                       forgets it, so the retry counts the window as fresh. */
                    if (EveryChannelFailed(delivery))
                    {
                        _lastPoisonWaitCollectionTime.TryRemove(key, out _);
                        _poisonWaitEscalation.Restore(key, priorTier);
                    }
                    readClock.Restart();
                }
            }
            else if (accumulated.Count > 0                                          /* observed AND quiet — see the doc comment */
                && _activePoisonWaitAlert.TryGetValue(key, out var wasPoisonWait) && wasPoisonWait) /* :323 */
            {
                _activePoisonWaitAlert[key] = false;                                /* :325 */
                _poisonWaitEscalation.Close(key);                                   /* #5715 */
                if (!suppressed)                                                    /* :326 */
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, "Poison Wait",
                        EscalationSeed.PoisonWaitsClearedTitle,                                     /* :329 */
                        string.Create(CultureInfo.InvariantCulture,
                            $"{serverName}: Poison wait accumulated over the last {PoisonWaitEvaluator.WindowMinutes} minutes back below threshold")), ct); /* :330 */
                    readClock.Restart();
                }
            }
            _checkFailures.Succeeded((key, "poison waits"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "poison waits", ex, "Failed to check poison waits for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message); /* :337 */
            _readFailures?.RecordReadFailure(key, "poison waits", readClock.ElapsedMilliseconds);
        }
    }

    /* ---------------- runnable queue (#5641) ---------------- */

    /// <summary>
    /// The Runnable Queue alert (#5641): runnable tasks per visible online scheduler, the AVERAGE of the stored
    /// <c>cpu_scheduler_stats</c> collections, graded like Poison Wait: Warning at or above the
    /// Warning bar (8 by default), Critical at or above the Critical bar (16). No alert read scheduler queue depth
    /// before this one: on 2026-10-09 a 4-vCPU read replica sat at about 57 runnable tasks per scheduler and client
    /// timeouts began about six minutes before the first (High CPU) alert. The bars and their measurement are on
    /// <see cref="RunnableQueueEvaluator"/>.
    ///
    /// <para><b>The window rule</b> is <see cref="RunnableQueueEvaluator.Read"/>'s: 3 or more collections in the last
    /// 5 minutes, else the newest 3 if all are inside the cadence-scaled fallback window (10 minutes, or 4 times the median of the newest 5 collection gaps when that is longer: the Low-Impact preset collects every 5 minutes, and the cadence is read from the newest gaps so a switch to it registers within three collections). Anything else is not an observation. The check does
    /// not evaluate: it fires nothing and clears nothing, so a collection gap cannot page on one busy sample and
    /// cannot announce "Cleared" on silence (the #3282 rule Poison Wait applies to an empty read). A standing alert
    /// clears only when an evaluated reading sits under the Warning bar, or after 30 minutes with no evaluation, when it resolves with that reason stated. The 30-minute clock runs from the last evaluated reading (a null reading never restarts it), not from the last fire or from the first null.</para>
    ///
    /// <para>Cooldown, mute, the fresh-sample guard and the resolution notice are Poison Wait's, with one addition:
    /// a Warning that worsens to Critical is delivered at once, past the cooldown (<see cref="TierEscalation"/>,
    /// this alert's opt-in; the email and webhook cooldowns let it through on the context's flag). The alert
    /// is one per server; its mute context carries no wait type.</para>
    /// </summary>
    private async Task CheckRunnableQueueAsync(
        AlertServerSnapshot snapshot, string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.RunnableQueueEnabled)
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            var samples = await _readAdapter.GetRunnableQueueSamplesAsync(key, RunnableQueueEvaluator.ReadLookbackMinutes, ct);
            readClock.Restart();

            /* Neither 3 collections in 5 minutes nor the newest 3 inside the fallback window (10 minutes, or 4 times
               the collection cadence when longer): not an observation, so neither a fire nor a clear. The one
               exception is a standing alert that has gone unevaluated for 30 minutes (below). */
            var reading = RunnableQueueEvaluator.Read(samples, now);
            if (reading is null)
            {
                if (_activeRunnableQueueAlert.TryGetValue(key, out var standing) && standing
                    && _lastRunnableQueueEvaluation.TryGetValue(key, out var lastEvaluated)
                    && now - lastEvaluated >= TimeSpan.FromMinutes(RunnableQueueEvaluator.StaleIncidentMinutes))
                {
                    /* Round 1 of #5709: the collector was disabled, slowed past the window, or keeps failing while the
                       alert stood, so no reading can ever clear it. It resolves through the normal resolve path with
                       the reason in the text; never a silent clear. */
                    _activeRunnableQueueAlert[key] = false;
                    _runnableQueueEscalation.Close(key);
                    _lastRunnableQueueEvaluation.TryRemove(key, out _);
                    if (!suppressed)
                    {
                        await NotifyResolutionAsync(new AlertResolution(
                            key, serverName, RunnableQueueEvaluator.MetricName,
                            EscalationSeed.RunnableQueueClearedTitle,
                            string.Create(CultureInfo.InvariantCulture,
                                $"{serverName}: Runnable Queue alert resolved - no fresh scheduler data for {RunnableQueueEvaluator.StaleIncidentMinutes} minutes, so the queue could not be re-checked (the cpu_scheduler_stats collector may be disabled, slow or failing)")), ct);
                        readClock.Restart();
                    }
                }
                return;
            }

            _lastRunnableQueueEvaluation[key] = now;

            var finding = RunnableQueueEvaluator.Evaluate(
                reading, Threshold(AlertThresholdKey.RunnableQueueWarningPerScheduler, key), Threshold(AlertThresholdKey.RunnableQueueCriticalPerScheduler, key));

            if (finding is not null)
            {
                _activeRunnableQueueAlert[key] = true;

                /* The reading is a rolling average, so a cooldown-elapsed re-ask against an unrefreshed store hands
                   back the SAME newest collection (Poison Wait's guard, same reasoning): a fire waits for a
                   collection newer than the one last fired on. The cadence-scaled fallback window keeps the guard right: a late
                   collector holds the same newest collection for minutes, and the standing alert stays standing
                   without re-firing until a new collection arrives. */
                bool hasFreshCollection = !_lastRunnableQueueCollectionTime.TryGetValue(key, out var lastCollectionTime)
                    || finding.NewestCollectionTime > lastCollectionTime;

                /* #5641: a Warning incident that is now graded Critical is delivered at once. The cooldown stamp it
                   leaves (set below, like any fire) restarts the clock, and queueContext carries the flag so the
                   email and webhook cooldowns let it through as well. A fresh collection is still required: the
                   escalation must rest on a reading newer than the one the Warning was delivered on. */
                var escalation = _runnableQueueEscalation.IsEscalation(key, finding.Severity);

                /* #7086: only Critical pages. All 23 field rows sat inside High CPU incidents, 8 of the 14 pages were Warnings
                   repeating a CPU incident that had already paged, and the 4 real pages were all Critical. A Warning is held:
                   recorded as a digest row with the reason, sent nowhere. */
                bool holdWarning = finding.Severity != AlertSeverityLevel.Critical;

                if (!suppressed && !holdWarning && hasFreshCollection
                    && EscalationOpensGate(RunnableQueueEvaluator.MetricName, key, escalation, _lastRunnableQueueAlert, now, alertCooldown))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = RunnableQueueEvaluator.MetricName };
                    var mute = JudgeMute(muteCtx);
                    _lastRunnableQueueAlert[key] = now;
                    _lastRunnableQueueCollectionTime[key] = finding.NewestCollectionTime;

                    /* Severity rides on the context override as well as the outcome, for the reason the Poison Wait
                       site gives (the channel builders read the context; Darling's deliverer folds the outcome's in
                       only when the context has none). */
                    var queueContext = new AlertContext
                    {
                        SeverityOverride = finding.Severity,
                        EscalationBypassesCooldown = escalation,
                    };
                    /* The tier is recorded before the send (the history row of a muted fire must not be late), and put
                       back below when every channel failed: a fire nobody received has not delivered this tier. */
                    var priorTier = _runnableQueueEscalation.Highest(key);
                    _runnableQueueEscalation.Record(key, finding.Severity);
                    AlertSampleAge.Stamp(queueContext, "scheduler stats", finding.NewestCollectionTime, now);

                    /* #5641: the card's detail, in AlertContext.Details so every channel that renders another
                       alert's details (both email bodies, the webhook, the toast text, the history row) renders
                       it. CPU percent for the same minutes comes from the samples the snapshot already holds (the
                       5-minute window, or the longer span when the fallback window judged the queue, clamped to the 15 minutes
                       the CPU samples cover);
                       the top requests come from the newest query snapshot, through the same unfiltered
                       threshold-zero read the High CPU card's maintenance probe uses. ANNOTATION, NEVER
                       SUPPRESSION: the fire is decided before this read, a failed read costs the card its
                       request items and nothing else (logged and counted on the #3013 surface, Warning because
                       the condition was evaluated correctly), and the read sits inside the cooldown-bounded fire
                       branch, so a quiet sweep pays nothing. Taken for muted fires too, so the history row
                       carries the detail the delivered card would have. */
                    var cpuItem = AlertContextBuilders.BuildRunnableQueueCpuItem(
                        snapshot.RecentCpuSamples, snapshot.SqlCpuPercent, snapshot.TotalCpuPercent,
                        now, Math.Max(RunnableQueueEvaluator.WindowMinutes, finding.SpanMinutes));
                    if (cpuItem is not null)
                    {
                        queueContext.Details.Add(cpuItem);
                    }

                    await AddRunnableQueueRequestItemsAsync(queueContext, key, serverName, ct);
                    readClock.Restart();

                    var detailText = AlertContextBuilders.ContextToDetailText(queueContext);

                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, RunnableQueueEvaluator.MetricName,
                        finding.CurrentValueText,
                        finding.ThresholdText,
                        queueContext, detailText,
                        NumericCurrentValue: finding.AveragePerScheduler,
                        NumericThresholdValue: finding.BarCrossed,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: finding.Severity,
                        ShortMessage: finding.Summary), ct);
                    AfterFire(RunnableQueueEvaluator.MetricName, _lastRunnableQueueAlert, key, now, alertCooldown, delivery);

                    /* A fire nobody received forgets the sample marker, so the retry counts the window as fresh (#4752). */
                    if (EveryChannelFailed(delivery))
                    {
                        _lastRunnableQueueCollectionTime.TryRemove(key, out _);

                        /* Round 2 of #5709: the tier goes back too (AfterFire's note: a second "already reported" marker
                           is put back at the call site). Left at Critical, the retry a minute later would not be an
                           escalation, would go out without the bypass flag, and the email and webhook cooldowns the
                           Warning stamped would hold the Critical for the rest of their window. */
                        _runnableQueueEscalation.Restore(key, priorTier);
                    }
                    readClock.Restart();
                }
                else if (!suppressed && holdWarning
                    && (!_heldRunnableQueueCollectionTime.TryGetValue(key, out var lastHeldCollection)
                        || finding.NewestCollectionTime > lastHeldCollection)
                    && CooldownElapsed(_lastRunnableQueueHeld, key, now, alertCooldown))
                {
                    _lastRunnableQueueHeld[key] = now;
                    _heldRunnableQueueCollectionTime[key] = finding.NewestCollectionTime;

                    var heldContext = new AlertContext { SeverityOverride = finding.Severity };
                    AlertSampleAge.Stamp(heldContext, "scheduler stats", finding.NewestCollectionTime, now);
                    var heldCpuItem = AlertContextBuilders.BuildRunnableQueueCpuItem(
                        snapshot.RecentCpuSamples, snapshot.SqlCpuPercent, snapshot.TotalCpuPercent,
                        now, Math.Max(RunnableQueueEvaluator.WindowMinutes, finding.SpanMinutes));
                    if (heldCpuItem is not null)
                    {
                        heldContext.Details.Add(heldCpuItem);
                    }

                    var inCpuIncident = _cpuPersistence.TryGetValue(key, out var cpuRecord) && cpuRecord.State.Firing;
                    var heldReason = inCpuIncident
                        ? "inside a High CPU incident"
                        : "Warning: pages at Critical only";
                    var isHeldMuted = _isAlertMuted(new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = RunnableQueueEvaluator.MetricName });

                    await FireAsync(new AlertOutcome(
                        key, serverName, RunnableQueueEvaluator.MetricName,
                        finding.CurrentValueText,
                        finding.ThresholdText,
                        heldContext, AlertContextBuilders.ContextToDetailText(heldContext),
                        NumericCurrentValue: finding.AveragePerScheduler,
                        NumericThresholdValue: finding.BarCrossed,
                        Muted: isHeldMuted, Severity: finding.Severity,
                        ShortMessage: finding.Summary,
                        Hold: new AlertHold(heldReason)), ct);
                    readClock.Restart();
                }
            }
            else if (_activeRunnableQueueAlert.TryGetValue(key, out var wasActive) && wasActive)
            {
                _activeRunnableQueueAlert[key] = false;
                _runnableQueueEscalation.Close(key);
                if (!suppressed)
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, RunnableQueueEvaluator.MetricName,
                        EscalationSeed.RunnableQueueClearedTitle,
                        string.Create(CultureInfo.InvariantCulture,
                            $"{serverName}: Runnable tasks per scheduler averaged over the last {reading.SampleCount} collections are back below threshold")), ct);
                    readClock.Restart();
                }
            }
            _checkFailures.Succeeded((key, "runnable queue"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "runnable queue", ex, "Failed to check runnable queue for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "runnable queue", readClock.ElapsedMilliseconds);
        }
    }

    /* ---------------- wait pile-up (#10153) ---------------- */

    /// <summary>
    /// The Wait Pile-up alert (#10153): many active requests waiting on the same wait type in every <c>query_snapshots</c> collection over the
    /// window, Warning at the Warning bar (10 by default) and Critical at the Critical bar (20). OFF by default. The rule and the
    /// reason for it are on <see cref="WaitPileupEvaluator"/>.
    ///
    /// <para><b>Shape.</b> One alert per server, like Poison Wait: one detail item per firing wait type, the outcome's severity the worst
    /// one's, the mute keyed on the worst wait type, and a Warning pages like a Poison Wait Warning does. The window rules are Runnable Queue's: a
    /// window that is not an observation neither fires nor clears, a standing alert unevaluated for <see cref="WaitPileupEvaluator.StaleIncidentMinutes"/>
    /// resolves with the reason stated, and a fire waits for a collector run newer than the one last fired on. Two of Runnable Queue's later
    /// additions are left out on purpose, for a first version with no field data to tune them on: Warnings are not held (#7086 held Runnable
    /// Queue's on field rows that sat inside High CPU incidents; a pile-up on one wait type has no such companion alert), and there is no
    /// <see cref="TierEscalation"/> opt-in (#5641, #5715), so a Warning that worsens to Critical waits for the cooldown.</para>
    ///
    /// <para><b>Off.</b> Turning the alert off forgets whether an alert stands, the last evaluation and the run last fired on, so turning it on
    /// again cannot announce a resolution for an incident it stopped watching. The cooldown stamp is kept, as every alert keeps it.</para>
    /// </summary>
    private async Task CheckWaitPileupAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.WaitPileupEnabled)
        {
            _activeWaitPileupAlert.TryRemove(key, out _);
            _lastWaitPileupEvaluation.TryRemove(key, out _);
            _lastWaitPileupRunTime.TryRemove(key, out _);
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            /* The read is handed this pass's time and window so its counts floor matches the runs Read judges (#10153). */
            var windowMinutes = Threshold(AlertThresholdKey.WaitPileupWindowMinutes, key);
            var window = await _readAdapter.GetWaitPileupWindowAsync(key, WaitPileupEvaluator.ReadLookbackMinutes, now, windowMinutes, ct);
            readClock.Restart();

            var reading = WaitPileupEvaluator.Read(window, now, windowMinutes, _settings.ExcludedDatabases);
            if (reading is null)
            {
                /* Not an observation: no fire and no clear, except a standing alert that has gone unevaluated for the stale limit
                   (the collector was disabled, slowed past the window or keeps failing), which resolves with the reason stated. */
                if (_activeWaitPileupAlert.TryGetValue(key, out var standing) && standing
                    && _lastWaitPileupEvaluation.TryGetValue(key, out var lastEvaluated)
                    && now - lastEvaluated >= TimeSpan.FromMinutes(WaitPileupEvaluator.StaleIncidentMinutes))
                {
                    _activeWaitPileupAlert[key] = false;
                    _lastWaitPileupEvaluation.TryRemove(key, out _);
                    if (!suppressed)
                    {
                        await NotifyResolutionAsync(new AlertResolution(
                            key, serverName, WaitPileupEvaluator.MetricName,
                            WaitPileupEvaluator.ClearedTitle,
                            string.Create(CultureInfo.InvariantCulture,
                                $"{serverName}: Wait Pile-up alert resolved - no fresh active query snapshots for {WaitPileupEvaluator.StaleIncidentMinutes} minutes, so the waits could not be re-checked (the query_snapshots collector may be disabled, slow or failing)")), ct);
                        readClock.Restart();
                    }
                }

                _checkFailures.Succeeded((key, "wait pile-up"));
                return;
            }

            _lastWaitPileupEvaluation[key] = now;

            var findings = WaitPileupEvaluator.Evaluate(
                reading, Threshold(AlertThresholdKey.WaitPileupWarningRequests, key), Threshold(AlertThresholdKey.WaitPileupCriticalRequests, key));

            if (findings.Count > 0)
            {
                _activeWaitPileupAlert[key] = true;

                /* A cooldown-elapsed re-ask against an unrefreshed store hands back the same newest run: a fire waits for a newer one. */
                bool hasFreshRun = !_lastWaitPileupRunTime.TryGetValue(key, out var lastRunTime) || reading.NewestRunTime > lastRunTime;
                var worst = findings[0];

                if (!suppressed && hasFreshRun && CooldownElapsed(_lastWaitPileupAlert, key, now, alertCooldown))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = WaitPileupEvaluator.MetricName, WaitType = worst.WaitType };
                    var mute = JudgeMute(muteCtx);
                    _lastWaitPileupAlert[key] = now;
                    _lastWaitPileupRunTime[key] = reading.NewestRunTime;

                    /* Severity rides on the context override as well as the outcome, for the reason the Poison Wait site gives. */
                    var pileupContext = new AlertContext { SeverityOverride = worst.Severity, WaitType = worst.WaitType };
                    AlertSampleAge.Stamp(pileupContext, "active query snapshots", reading.NewestCollectionTime ?? reading.NewestRunTime, now);

                    var requests = await ReadWaitPileupRequestsAsync(key, serverName, reading, findings, ct);
                    readClock.Restart();
                    foreach (var finding in findings)
                    {
                        pileupContext.Details.Add(AlertContextBuilders.BuildWaitPileupItem(
                            finding,
                            requests is null ? null : WaitPileupEvaluator.BuildDetail(finding.WaitType, requests, _settings.ExcludedDatabases)));
                    }

                    var detailText = AlertContextBuilders.ContextToDetailText(pileupContext);

                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, WaitPileupEvaluator.MetricName,
                        string.Join(", ", findings.Select(f => f.CurrentValueText)),
                        worst.ThresholdText,
                        pileupContext, detailText,
                        NumericCurrentValue: worst.FewestRequests,
                        NumericThresholdValue: worst.BarCrossed,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: worst.Severity,
                        ShortMessage: worst.Summary), ct);
                    AfterFire(WaitPileupEvaluator.MetricName, _lastWaitPileupAlert, key, now, alertCooldown, delivery);

                    /* #4752: a fire nobody received forgets the run marker, so the retry counts the window as fresh. */
                    if (EveryChannelFailed(delivery))
                    {
                        _lastWaitPileupRunTime.TryRemove(key, out _);
                    }

                    readClock.Restart();
                }
            }
            else if (_activeWaitPileupAlert.TryGetValue(key, out var wasActive) && wasActive)
            {
                _activeWaitPileupAlert[key] = false;
                if (!suppressed)
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, WaitPileupEvaluator.MetricName,
                        WaitPileupEvaluator.ClearedTitle,
                        string.Create(CultureInfo.InvariantCulture,
                            $"{serverName}: No wait type held the Wait Pile-up bar in every one of the last {reading.RunCount} collections")), ct);
                    readClock.Restart();
                }
            }

            _checkFailures.Succeeded((key, "wait pile-up"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "wait pile-up", ex, "Failed to check wait pile-up for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "wait pile-up", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>
    /// The Wait Pile-up card's requests (#10153): the requests on the firing wait types in the snapshot collection matched to the newest judged run
    /// (<see cref="WaitPileupReading.NewestCollectionTime"/>). Annotation, never suppression: the fire
    /// is decided before this read, and a failed read costs the card its lists and nothing else (logged as a Warning and counted on the #3013 surface,
    /// like the Runnable Queue card's top requests). Null when the read failed.
    /// </summary>
    private async Task<IReadOnlyList<WaitPileupRequest>?> ReadWaitPileupRequestsAsync(
        string key, string serverName, WaitPileupReading reading, IReadOnlyList<WaitPileupEvaluator.Finding> findings, CancellationToken ct)
    {
        /* A finding needs requests in every judged run, the newest included, so the newest run always has its collection here. */
        if (reading.NewestCollectionTime is not { } collectionTime)
        {
            return null;
        }

        var requestClock = Stopwatch.StartNew();
        try
        {
            return await _readAdapter.GetWaitPileupRequestsAsync(
                key, collectionTime, findings.Select(f => f.WaitType).ToList(), _settings.ExcludedDatabases, WaitPileupEvaluator.DetailMaxRows, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read the requests for the Wait Pile-up card on {Server} after {ElapsedMs} ms - the alert fires without them: {Message}",
                serverName, requestClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "wait pile-up requests", requestClock.ElapsedMilliseconds);
            return null;
        }
    }

    /* ---------------- client timeouts (#5640) ---------------- */

    /// <summary>
    /// The Client Timeouts alert (#5640): client attentions (a client cancelled or timed out a query) per minute, from the
    /// attention collector's <c>attention_events</c>, graded Warning at the Warning bar (the higher of the 10 per minute floor and 3 times the baseline by default) and Critical
    /// at the Critical bar (60), where each bar is the higher of its floor and a multiple of the server's own baseline (#5736). ON by default since #5736. The count model, the rate rule, the not-observed rule and the proportional
    /// mute are on <see cref="AttentionEvaluator"/>.
    ///
    /// <para>Everything around the grade is Runnable Queue's: a window that is not an observation neither fires nor clears
    /// (a collector gap cannot announce "Cleared" on silence), a standing alert unevaluated for
    /// <see cref="AttentionEvaluator.StaleIncidentMinutes"/> resolves with that reason stated, a fire waits for a collector run
    /// newer than the one last fired on, and a Warning that worsens to Critical is delivered past the cooldown
    /// (<see cref="TierEscalation"/>).</para>
    ///
    /// <para><b>Mute.</b> The mute check runs per sampled (database, client application) group, inside the evaluation
    /// (<see cref="AttentionEvaluator.Evaluate"/>), because the judged count depends on which groups are muted. A fire whose
    /// rate after the built-in filters crossed a bar but whose unmuted share did not is recorded Muted, like any muted fire. A Muted finding is not
    /// a delivery: it neither starts the delivery cooldown nor records an escalation tier, and it is throttled by a cooldown of
    /// its own (round 2 of #5714).</para>
    ///
    /// <para><b>Filtered.</b> A crossing that the built-in filters alone (SSMS IntelliSense, VS Code mssql metadata, events under 1 s,
    /// Azure Data Studio and dbatools metadata) take under the Warning bar is a Filtered finding (#8971). It is handled as a reading under the bar:
    /// nothing is recorded, no alert stands, and a standing alert resolves. A storm of filtered noise therefore writes no alert-log rows.</para>
    /// </summary>
    private async Task CheckAttentionAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.ClientTimeoutsEnabled)
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            var window = await _readAdapter.GetAttentionWindowAsync(key, AttentionEvaluator.ReadLookbackMinutes, ct);
            readClock.Restart();

            var reading = AttentionEvaluator.Read(window, now);
            if (reading is null)
            {
                if (_activeAttentionAlert.TryGetValue(key, out var standing) && standing
                    && _lastAttentionEvaluation.TryGetValue(key, out var lastEvaluated)
                    && now - lastEvaluated >= TimeSpan.FromMinutes(AttentionEvaluator.StaleIncidentMinutes))
                {
                    /* The collector was disabled, slowed past the window, or keeps failing while the alert stood, so no
                       reading can ever clear it. It resolves through the normal resolve path with the reason in the text. */
                    _activeAttentionAlert[key] = false;
                    _attentionEscalation.Close(key);
                    _lastAttentionEvaluation.TryRemove(key, out _);
                    if (!suppressed)
                    {
                        await NotifyResolutionAsync(new AlertResolution(
                            key, serverName, AttentionEvaluator.MetricName,
                            EscalationSeed.ClientTimeoutsClearedTitle,
                            string.Create(CultureInfo.InvariantCulture,
                                $"{serverName}: Client Timeouts alert resolved - no fresh attention collector runs for {AttentionEvaluator.StaleIncidentMinutes} minutes, so the rate could not be re-checked (the attention collector may be disabled, slow or failing)")), ct);
                        readClock.Restart();
                    }
                }

                return;
            }

            _lastAttentionEvaluation[key] = now;

            var warningFloor = Threshold(AlertThresholdKey.ClientTimeoutsWarningPerMinute, key);
            var criticalFloor = Threshold(AlertThresholdKey.ClientTimeoutsCriticalPerMinute, key);
            var multiples = AttentionBaselineMath.ClampMultiples(_settings.ClientTimeoutsWarningMultiple, _settings.ClientTimeoutsCriticalMultiple);

            /* #5736: a relative bar is never below its floor, so a rate under the Warning floor fires nothing and the baseline is not
               needed: the heavy read happens only for a server whose rate has reached the floor, and then at most once a day. */
            AttentionBaseline? baseline = null;
            if (AttentionEvaluator.ReachesFloor(reading, warningFloor))
            {
                readClock.Restart();
                var held = await GetAttentionBaselineAsync(key, now, ct);
                if (held.SkipEvaluation)
                {
                    /* A recent failed read is waiting out its back-off: no read happened this sweep, so it is not a fresh read failure
                       and the server is skipped (a noisy server must not be graded on the floors because the read failed). */
                    return;
                }

                baseline = held.Baseline;
                readClock.Restart();
            }

            /* #7083: a group a digest window covers counts as silenced, the way a mute does, so the count and the stamps agree. Whether
               the silence came from a mute rule or only from a window decides the row: a mute rule anywhere wins and records Muted,
               else the fire is a digest row. */
            var attentionMuteSeen = false;
            AlertHold? attentionWindowHold = null;
            var finding = AttentionEvaluator.Evaluate(
                reading, warningFloor, criticalFloor,
                (database, app) =>
                {
                    var groupJudgment = JudgeMute(new AlertMuteContext
                    {
                        ServerName = serverName,
                        ServerId = serverId,
                        MetricName = AttentionEvaluator.MetricName,
                        DatabaseName = database,
                        ClientAppName = app,
                    });
                    attentionMuteSeen |= groupJudgment.Muted;
                    attentionWindowHold ??= groupJudgment.Hold;
                    return groupJudgment.Silenced;
                },
                new AttentionRelativeBars(baseline?.P999ThreeMinuteAverage, multiples.Warning, multiples.Critical));

            /* #8971: a crossing the built-in filters alone take under the bar is not a fire and not a mute. It is handled as a reading
               under the bar: no row and no standing alert, and a standing alert it follows resolves the usual way. */
            if (finding is { Filtered: true })
            {
                finding = null;
            }

            if (finding is not null)
            {
                _activeAttentionAlert[key] = true;

                /* The rate is a rolling reading, so a cooldown-elapsed re-ask against an unrefreshed store hands back the same
                   newest run: a fire waits for a run newer than the one last fired on (Runnable Queue's guard).

                   A Muted finding (round 2 of #5714, H1) is judged against its own stamp and run marker and is never an
                   escalation: it is recorded for the history, but it is not a delivery, so it neither starts the delivery
                   cooldown nor records a tier. An unmuted fire right after a Muted one goes out at once, and a later
                   Warning-to-Critical worsening keeps its bypass. (Runnable Queue's mute changes only when a user edits a
                   rule, so it keeps its single stamp.) */
                var stamps = finding.Muted ? _lastAttentionMutedAlert : _lastAttentionAlert;
                var runTimes = finding.Muted ? _lastAttentionMutedRunTime : _lastAttentionRunTime;
                bool hasFreshRun = !runTimes.TryGetValue(key, out var lastRun)
                    || finding.NewestRunTime > lastRun;

                var escalation = !finding.Muted && _attentionEscalation.IsEscalation(key, finding.Severity);

                if (!suppressed && hasFreshRun
                    && EscalationOpensGate(AttentionEvaluator.MetricName, key, escalation, stamps, now, alertCooldown))
                {
                    stamps[key] = now;
                    runTimes[key] = finding.NewestRunTime;

                    /* Severity rides on the context override as well as the outcome (the channel builders read the context). */
                    var attentionContext = new AlertContext
                    {
                        SeverityOverride = finding.Severity,
                        EscalationBypassesCooldown = escalation,
                    };
                    var priorTier = _attentionEscalation.Highest(key);
                    if (!finding.Muted)
                    {
                        _attentionEscalation.Record(key, finding.Severity);
                    }

                    AlertSampleAge.Stamp(attentionContext, "attention collector runs", finding.NewestRunTime, now);

                    foreach (var item in AlertContextBuilders.BuildClientTimeoutItems(finding, window))
                    {
                        attentionContext.Details.Add(item);
                    }

                    var detailText = AlertContextBuilders.ContextToDetailText(attentionContext);

                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, AttentionEvaluator.MetricName,
                        finding.CurrentValueText,
                        finding.ThresholdText,
                        attentionContext, detailText,
                        NumericCurrentValue: finding.RatePerMinute,
                        NumericThresholdValue: finding.BarCrossed,
                        Muted: finding.Muted && (attentionMuteSeen || attentionWindowHold is null),
                        Hold: finding.Muted && !attentionMuteSeen ? attentionWindowHold : null,
                        Severity: finding.Severity,
                        ShortMessage: finding.Summary), ct);
                    /* Final round of #5714 (L1): a Muted fire has no channel to back off, so it neither resets nor advances the
                       unmuted path's failed-send streak (same family and key). Its own stamp was set above. */
                    if (!finding.Muted)
                    {
                        AfterFire(AttentionEvaluator.MetricName, stamps, key, now, alertCooldown, delivery);
                    }

                    /* A fire nobody received forgets the run marker and puts the tier back, so the retry counts as fresh and
                       is still the escalation (Runnable Queue's reasoning, rounds 1 and 2 of #5709). */
                    if (EveryChannelFailed(delivery))
                    {
                        runTimes.TryRemove(key, out _);
                        _attentionEscalation.Restore(key, priorTier);
                    }

                    readClock.Restart();
                }
            }
            else if (_activeAttentionAlert.TryGetValue(key, out var wasActive) && wasActive)
            {
                _activeAttentionAlert[key] = false;
                _attentionEscalation.Close(key);
                if (!suppressed)
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, AttentionEvaluator.MetricName,
                        EscalationSeed.ClientTimeoutsClearedTitle,
                        string.Create(CultureInfo.InvariantCulture,
                            $"{serverName}: Client timeouts over the last {reading.CoveredMinutes:N0} minutes are back below threshold")), ct);
                    readClock.Restart();
                }
            }
            _checkFailures.Succeeded((key, "client timeouts"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "client timeouts", ex, "Failed to check client timeouts for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "client timeouts", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>
    /// The server's Client Timeouts baseline (#5736), from the in-memory cache while it is under <see cref="AttentionBaselineMath.RefreshHours"/> old,
    /// else read once through <see cref="IAlertReadAdapter.GetAttentionBaselineAsync"/>. Null is a server without a baseline yet (the floors
    /// alone grade it), and that answer is kept only <see cref="AttentionBaselineMath.NoBaselineRefreshMinutes"/> minutes, so a server that crosses
    /// the capture minimum is graded on its baseline within the hour. A failed read throws, so the sweep records a read failure and fires nothing
    /// for the server (a noisy server must not be graded on the floors because a read failed). It is not retried for
    /// <see cref="AttentionBaselineMath.RetryAfterFailureMinutes"/>, and while it waits the answer is the skip sentinel: no read happened, so no
    /// further failure is recorded.
    /// </summary>
    private async Task<(bool SkipEvaluation, AttentionBaseline? Baseline)> GetAttentionBaselineAsync(string key, DateTime now, CancellationToken ct)
    {
        if (_attentionBaselines.TryGetValue(key, out var held))
        {
            if (held.Failed && now - held.ReadAt < TimeSpan.FromMinutes(AttentionBaselineMath.RetryAfterFailureMinutes))
            {
                return (true, null);
            }

            var keptFor = held.Baseline is null
                ? TimeSpan.FromMinutes(AttentionBaselineMath.NoBaselineRefreshMinutes)
                : TimeSpan.FromHours(AttentionBaselineMath.RefreshHours);
            if (!held.Failed && now - held.ReadAt < keptFor)
            {
                return (false, held.Baseline);
            }
        }

        try
        {
            var baseline = await _readAdapter.GetAttentionBaselineAsync(key, now, ct);
            _attentionBaselines[key] = new AttentionBaselineEntry(now, baseline, Failed: false);
            return (false, baseline);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch
        {
            _attentionBaselines[key] = new AttentionBaselineEntry(now, null, Failed: true);
            throw;
        }
    }

    /// <summary>
    /// Adds the Runnable Queue card's top-request items (#5641) from the newest query snapshot: the unfiltered,
    /// threshold-zero active-session read the High CPU card's maintenance probe uses, ranked by CPU time in
    /// <see cref="AlertContextBuilders.BuildRunnableQueueRequestItems"/>. Its own method with its own clock, like the
    /// High CPU probe, so a fault here records the time THIS read ran and not the window read's.
    ///
    /// <para>Log-and-degrade, never suppress: a failed read costs the card its request items and nothing else. The
    /// condition was evaluated correctly and the fire has been decided, so Warning rather than Error, counted on the
    /// #3013 surface because it IS a store read the alert pass swallowed.</para>
    /// </summary>
    private async Task AddRunnableQueueRequestItemsAsync(
        AlertContext queueContext, string key, string serverName, CancellationToken ct)
    {
        var requestClock = Stopwatch.StartNew();
        try
        {
            var activeRequests = await _readAdapter.GetLongRunningQueriesAsync(
                key,
                thresholdMinutes: 0,
                maxResults: ActiveMaintenanceProbeMaxRows,
                excludeSpServerDiagnostics: false,
                excludeWaitFor: false,
                excludeBackups: false,
                excludeMiscWaits: false,
                excludeCdc: false,
                Array.Empty<string>(),
                LongRunningQueryExclusions.None,
                orderByCpu: true,
                cancellationToken: ct);
            /* The read is CPU-ranked ahead of its cap (round 1 of #5709), so the top 3 are the top 3 of the whole
               snapshot. A full page means rows beyond it exist, so the trailer says "at least N more". */
            foreach (var requestItem in AlertContextBuilders.BuildRunnableQueueRequestItems(
                activeRequests.Sessions, readHitCap: activeRequests.Sessions.Count >= ActiveMaintenanceProbeMaxRows))
            {
                queueContext.Details.Add(requestItem);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Could not read active sessions for the Runnable Queue card's top requests on {Server} after {ElapsedMs} ms - the alert fires without them: {Message}",
                serverName, requestClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "runnable queue top requests", requestClock.ElapsedMilliseconds);
        }
    }

    /* ---------------- long-running queries (Lite AlertEngine.cs:341-411) ---------------- */

    private async Task CheckLongRunningQueriesAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.LongRunningQueryEnabled)                                     /* :342 */
        {
            return;
        }

        int lrqThresholdMinutes = Threshold(AlertThresholdKey.LongRunningQueryThresholdMinutes, key);
        var readClock = Stopwatch.StartNew();
        try
        {
            /* #3653 (A5, Q5): the opt-out knob rides INTO the read, ahead of the row cap — see
               LongRunningQueryExclusions for why a post-read filter would blind the alert. Normalised here
               from the two raw settings lists on every sweep (trim, blanks dropped, case-insensitive dedupe)
               so a Settings-window string and an MCP array mean the same thing to both stores. The lists
               arrive SEEDED from each host (the job-step program prefix and the two NT AUTHORITY logins the
               production read found) unless an operator cleared them; the engine does not re-seed an empty
               list, because present-and-empty is the operator's decision. */
            var exclusions = LongRunningQueryExclusions.From(
                _settings.LongRunningQueryExcludedProgramNamePrefixes, _settings.LongRunningQueryExcludedLogins);
            var read = await _readAdapter.GetLongRunningQueriesAsync(              /* :346 */
                key,
                lrqThresholdMinutes,
                _settings.LongRunningQueryMaxResults,
                _settings.LongRunningQueryExcludeSpServerDiagnostics,
                _settings.LongRunningQueryExcludeWaitFor,
                _settings.LongRunningQueryExcludeBackups,
                _settings.LongRunningQueryExcludeMiscWaits,
                _settings.LongRunningQueryExcludeCdc,
                _settings.ExcludedDatabases,
                exclusions,
                cancellationToken: ct);
            var longRunning = read.Sessions;
            readClock.Restart();

            /* #2362: observe every sweep, OUTSIDE the fire branch — the #2216 reasoning, which applies
               identically here: counting only at delivery lets an event that ages out during a cooldown mask
               an arrival. The list is UNCAPPED while the render below is capped, so a fingerprint outside the
               displayed top N keeps its total instead of restarting. */
            var lrqOccurrences = await ObserveOccurrencesAsync(
                key, LongRunningQueryWatermarkMetric, AlertContextBuilders.LongRunningQueryIncidents(fingerprintServer, longRunning), now);
            readClock.Restart();
            if (longRunning.Count > 0)
            {
                _activeLongRunningQueryAlert[key] = true;                           /* :350 */
                if (!suppressed && CooldownElapsed(_lastLongRunningQueryAlert, key, now, alertCooldown)) /* :351 */
                {
                    var worst = longRunning[0];                                     /* :353 */
                    var elapsedMinutes = worst.ElapsedSeconds / 60;                 /* :354 — integer division, exactly Lite */
                    /* :355-356 — the query-text preview feeds ShortMessage (the toast body). */
                    var preview = AlertContextBuilders.TruncateStatement(worst.QueryText, 80);
                    var previewSuffix = string.IsNullOrEmpty(preview) ? "" : $": {preview}";

                    var muteCtx = new AlertMuteContext                              /* :358-364 */
                    {
                        ServerName = serverName,
                        ServerId = serverId,
                        MetricName = "Long-Running Query",
                        DatabaseName = worst.DatabaseName,
                        QueryText = worst.QueryText
                    };
                    var mute = JudgeMute(muteCtx);                          /* :365 */
                    _lastLongRunningQueryAlert[key] = now;                          /* :366 */

                    /* #3497: name the Agent job on the card. FIRE-time resolution, deliberately, over
                       capture-time: no schema change on either store, and the degrade is per-card rather
                       than baked into collected rows — a failed msdb lookup costs THIS card the job name
                       and the next fire tries again. Only the sessions the card will SHOW are parsed (the
                       builder's own display cap), deduped so N sessions of one job cost one key, and the
                       host answers all keys in ONE msdb round trip (AgentJobStepQuery.BuildSql). Inside
                       the cooldown-gated fire branch, so a quiet sweep pays nothing.

                       ANNOTATION, NEVER SUPPRESSION — the #3495 contract, sibling card: the read above,
                       the threshold, the fingerprint observation and the fire decision are all made before
                       this exists; it can only ever add a field. The keys never reach
                       LongRunningQueryIncidents, so the fingerprint (query_hash) is untouched by
                       construction — a card that re-fires with a different elapsed, or with the job name
                       freshly resolved, folds into the same incident it always did.

                       Degrade arms, each distinct on purpose: no resolver wired, or no Agent sessions
                       shown → agentJobNames stays NULL and the builder renders the pre-#3497 card
                       byte-identically; a resolver that THREW → the empty map, so parsed sessions render
                       the unresolved form with the raw job-id marker (the host's own permission arm
                       already degrades a denied msdb read to an empty map before it can throw — this
                       catch is the belt over resolver bugs and transport faults). NOT counted on #3013's
                       surface: that counter is store reads, and this reads the MONITORED SERVER's msdb —
                       the same exemption FetchFailedJobsAsync documents. */
                    IReadOnlyDictionary<AgentJobStepKey, AgentJobStepNames>? agentJobNames = null;
                    if (_agentJobStepResolver is not null)
                    {
                        var agentKeys = new List<AgentJobStepKey>();
                        int shownCount = Math.Min(AlertContextBuilders.LongRunningQueryDisplayCap, longRunning.Count);
                        for (int i = 0; i < shownCount; i++)
                        {
                            if (AgentJobStepQuery.TryParseProgramName(longRunning[i].ProgramName, out var jobKey)
                                && !agentKeys.Contains(jobKey))
                            {
                                agentKeys.Add(jobKey);
                            }
                        }

                        if (agentKeys.Count > 0)
                        {
                            /* The resolver is its own timed operation: without a Restart, a resolver
                               fault would record the store read's elapsed on top of its own — the
                               clock-to-itself rule the census holds every counted block to. */
                            readClock.Restart();
                            try
                            {
                                agentJobNames = await _agentJobStepResolver(key, agentKeys, ct);
                            }
                            catch (OperationCanceledException) when (ct.IsCancellationRequested)
                            {
                                throw;
                            }
                            catch (Exception ex)
                            {
                                _logger?.LogWarning("Could not resolve Agent job names for the Long-Running Query card on {Server} — the card renders the unresolved form: {Message}",
                                    serverName, ex.Message);
                                agentJobNames = s_noAgentJobNames;
                            }
                        }
                    }

                    /* The resolver's time must not ride into whatever the block awaits next: a delivery
                       fault after this point should record its own elapsed, not the msdb lookup's on top
                       — the clock-to-itself rule, applied on the operation's EXIT as well as its entry. */
                    readClock.Restart();

                    var lrqContext = AlertContextBuilders.BuildLongRunningQueryContext(fingerprintServer, longRunning, lrqOccurrences.Decorate, agentJobNames); /* :379 + #3497 */

                    /* #3653 (A5, Q5): the knob's own evidence on the card — how many sessions it removed this
                       evaluation, split by the arm that removed them — so an operator can see it working and
                       see which default did the work; a setting whose only effect is a page NOT arriving is
                       one nobody can verify. Only when the knob is SET (it is, by default, on both SKUs — the
                       seeds are set): an operator who cleared BOTH lists has said "evaluate everything", and an
                       "Excluded: 0" line on their every card would be noise about nothing. Appended, never
                       prepended — the sessions are the alert; this is a footnote about the ones that are not.
                       ANNOTATION, NEVER SUPPRESSION, like #3497's job names: the fire is decided above and
                       this can only add a line. */
                    if (!exclusions.IsEmpty && lrqContext is not null)
                    {
                        lrqContext.Details.Add(AlertContextBuilders.BuildLongRunningQueryExclusionItem(exclusions, read.ExcludedByProgramPrefix, read.ExcludedByLogin));
                    }

                    /* #3742: the shared excludedDatabases list's own receipt, beside the knob's. The read now
                       applies that list AHEAD of the cap too (it used to be dropped client-side after LIMIT, so
                       an excluded database's sessions could consume the whole page and the alert came back
                       short or empty while matches existed), and a page that is short for that reason should
                       say so. Only when the list is SET — it is empty by default, so a fresh install's card is
                       unchanged — and, like the knob's item, rendered even at 0 for an operator who set it: a
                       setting whose only effect is an absence needs a line that says the absence was nothing.
                       Appended after the knob's item: the sessions are the alert; these are footnotes about the
                       ones that are not. ANNOTATION, NEVER SUPPRESSION. */
                    if (_settings.ExcludedDatabases.Count > 0 && lrqContext is not null)
                    {
                        lrqContext.Details.Add(AlertContextBuilders.BuildLongRunningQueryExcludedDatabasesItem(_settings.ExcludedDatabases, read.ExcludedByDatabase));
                    }

                    lrqContext = AlertSampleAge.Stamp(lrqContext, "query snapshot", AlertSampleAge.Newest(longRunning.Select(q => q.NewestSampleUtc)), now);
                    var detailText = AlertContextBuilders.ContextToDetailText(lrqContext);                       /* :380 */

                    /* :382-392. ShortMessage = the toast body of :374. */
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Long-Running Query",
                        AlertContextBuilders.FormatLongRunningQueryValue(longRunning.Count, elapsedMinutes),
                        $"{lrqThresholdMinutes}m",
                        lrqContext, detailText,
                        NumericCurrentValue: elapsedMinutes,
                        NumericThresholdValue: lrqThresholdMinutes,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: lrqContext?.SeverityOverride,
                        ShortMessage: $"Session #{worst.SessionId} running {elapsedMinutes}m{previewSuffix}"), ct);
                    AfterFire("Long-Running Query", _lastLongRunningQueryAlert, key, now, alertCooldown, delivery);
                    readClock.Restart();
                }
            }
            else if (_activeLongRunningQueryAlert.TryGetValue(key, out var wasLongRunning) && wasLongRunning) /* :395 */
            {
                _activeLongRunningQueryAlert[key] = false;
                await ClearOccurrencesAsync(key, LongRunningQueryWatermarkMetric);                          /* :397 */
                readClock.Restart();
                if (!suppressed)                                                    /* :398 */
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, "Long-Running Query",
                        "Long-Running Queries Cleared",                             /* :401 */
                        $"{serverName}: No queries over threshold"), ct);           /* :402 */
                }
            }
            _checkFailures.Succeeded((key, "long-running queries"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "long-running queries", ex, "Failed to check long-running queries for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message); /* :409 */
            _readFailures?.RecordReadFailure(key, "long-running queries", readClock.ElapsedMilliseconds);
        }
    }

    /* ---------------- tempdb space (Lite AlertEngine.cs:413-473) ---------------- */

    private async Task CheckTempDbSpaceAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.TempDbSpaceEnabled)                                          /* :414 */
        {
            return;
        }

        /* #7295: without the saved tempdb space persistence record this check would run from an empty record and page or stay quiet on a streak the
           last life already counted. Skipped until the seed has read it; the next sweep reads again. */
        if (!IsSeeded(key, TempDbSeedStep))
        {
            return;
        }

        int tempDbThreshold = Threshold(AlertThresholdKey.TempDbSpaceThresholdPercent, key);
        var readClock = Stopwatch.StartNew();
        try
        {
            var tempDb = await _readAdapter.GetTempDbSpaceAsync(key, ct);           /* :418 */
            readClock.Restart();

            if (tempDb == null)
            {
                /* NO-DATA FREEZES THE GATE — never a breach, never a clear (#3653 A5). The pre-gate arm fell
                   through to its resolve branch here and announced "tempdb reserved space back to N/A": a
                   recovery nobody measured, rendered with the value it could not read. A store with no
                   tempdb_stats row for this server (a collector that stopped, a server whose tempdb collector
                   is off) is an absence of evidence, and resolving on absent evidence fabricates a recovery
                   exactly as firing on it would fabricate an alert — the same call the CPU arm makes on a
                   null sample and every per-check catch in this class makes by logging and skipping. The
                   streak (and an open incident) hold until a real row arrives. */
                return;
            }

            /* #3653 (A5): the FIRE decision sits behind the shared persistence gate, K = TempDbSpaceBreachSamples
               consecutive breaching COLLECTIONS, identified by the row's collection_time so a 30 s sweep that
               re-reads the last collected row is not a second observation (the measured flap is 1–4 samples;
               three sweeps of one sample would have re-created it behind the gate). Everything downstream of
               the decision is unchanged: the threshold compare, the Warning grade, the cooldown-governed
               reminder, the card, and the resolve's falling edge — which now comes from the gate rather than
               from the first sub-threshold read, though with TempDbSpaceClearSamples = 1 that is the same
               instant it always was. The in-memory active flag is gone; the record's Firing bit is the one
               "incident open" fact, and it survives a restart. */
            bool breaching = tempDb.ReservedPercent >= tempDbThreshold; /* :420 */
            var (outcome, incidentOpen) = await ObservePersistenceAsync(
                _tempDbPersistence, TempDbSpacePersistenceMetric, key, tempDb.CollectionTimeUtc, breaching,
                TempDbSpaceBreachSamples, TempDbSpaceClearSamples);
            readClock.Restart();

            if (incidentOpen && breaching)
            {
                if (!suppressed && CooldownElapsed(_lastTempDbSpaceAlert, key, now, alertCooldown)) /* :423 */
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = "tempdb Space" }; /* :425 */
                    var mute = JudgeMute(muteCtx);                          /* :426 */
                    _lastTempDbSpaceAlert[key] = now;                               /* :427 */

                    var tempDbContext = AlertContextBuilders.BuildTempDbSpaceContext(tempDb); /* :440 */

                    /* #3653 (A8e): graded WARNING explicitly, and ONLY Warning — stated rather than left to the
                       by-name map, so the row carries the tier it fired at like every other graded site and
                       the map's arm styles only pre-#3653 replays. No Critical tier, on purpose: the product
                       has no measured "tempdb nearly full" bar to cite. The candidates were checked and
                       declined — the target-volume family's DiskCriticalFreePercent / DiskCriticalFreeGb are
                       operator knobs about a VOLUME's free space (and the tempdb volume is already that
                       alert's business); the store's Disk Pressure percent + GB floor (#3528) is a fire bar
                       for the monitor's own disk, not a tier; and the percent this alert measures has two
                       denominators (#2515: the growth ceiling where one exists, the allocation where not),
                       so a single "95% reserved" would mean two different distances from failure. Inventing
                       one would be exactly the folklore constant the repo's lineage rule exists to refuse.
                       When a measured bar exists it lands here as a second tier; until then 100% reserved is
                       a Warning the operator configured at TempDbSpaceThresholdPercent, honestly labelled. */
                    tempDbContext ??= new AlertContext();
                    tempDbContext.SeverityOverride = AlertSeverityLevel.Warning;
                    /* #8882: when no data file can grow, a full tempdb is the end state, not a stage. Say so here. */
                    await AddTempDbCannotGrowItemAsync(tempDbContext, key, ct);
                    readClock.Restart();
                    AlertSampleAge.Stamp(tempDbContext, "tempdb", tempDb.CollectionTimeUtc, now);
                    var detailText = AlertContextBuilders.ContextToDetailText(tempDbContext); /* :441 */

                    /* :443-453. ShortMessage = the toast body of :435. */
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "tempdb Space",
                        $"{tempDb.ReservedPercent:F0}% reserved ({tempDb.TotalReservedMb:F0} MB)",
                        $"{tempDbThreshold}%",
                        tempDbContext, detailText,
                        NumericCurrentValue: tempDb.ReservedPercent,
                        NumericThresholdValue: tempDbThreshold,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: tempDbContext.SeverityOverride,
                        ShortMessage: $"tempdb {tempDb.ReservedPercent:F0}% reserved"), ct);
                    AfterFire("tempdb Space", _lastTempDbSpaceAlert, key, now, alertCooldown, delivery);
                    readClock.Restart();
                }
            }
            else if (outcome == PersistenceOutcome.Resolve)                          /* :456 */
            {
                /* The falling edge, from the gate: produced exactly once, on the first fresh clear sample of
                   an open incident (TempDbSpaceClearSamples). Still gated on !suppressed, exactly as before.
                   The "N/A" arm of the old message is gone with the null-resolve above — tempDb is non-null
                   here by construction, so the percentage is always the one that was measured. */
                if (!suppressed)                                                    /* :459 */
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, "tempdb Space",
                        "tempdb Space Resolved",                                    /* :463 */
                        $"{serverName}: tempdb reserved space back to {tempDb.ReservedPercent:F0}%"), ct); /* :461,:464 */
                }
            }
            _checkFailures.Succeeded((key, "TempDB space"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "TempDB space", ex, "Failed to check TempDB space for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message); /* :471 */
            _readFailures?.RecordReadFailure(key, "TempDB space", readClock.ElapsedMilliseconds);
        }
    }

    /* ---------------- tempdb log space (#8881) ---------------- */

    /// <summary>True when tempdb's Log Reuse Wait is exactly NOTHING and the collector captured no holder (#9247). An unknown wait is false.</summary>
    private static bool IsTempDbLogReusableWithNoHolder(TempDbSpaceInfo tempDb) =>
        string.Equals(tempDb.LogReuseWaitDesc?.Trim(), "NOTHING", StringComparison.OrdinalIgnoreCase)
        && tempDb.HolderSessionId is null && tempDb.HolderBeginTimeUtc is null && tempDb.HolderLogBytesUsed is null;

    /// <summary>
    /// The TempDB Log Space alert (#8881): a sibling of tempdb Space for the tempdb LOG. A full tempdb log stops every session that writes
    /// to tempdb, and until this alert the first sign was error 9002. It reads the same latest tempdb snapshot as the data-file check
    /// through the same adapter call, judges <see cref="TempDbSpaceInfo.LogUsedPercent"/> against its own threshold, and sits behind the
    /// same persistence gate (three consecutive collected samples to fire, one to resolve).
    ///
    /// <para>A NULL used percent is no measurement (an engine without the view, a row stored before the log columns existed). It freezes
    /// the gate, exactly as a missing row does for the data-file alert: it is never a breach and never a clear.</para>
    ///
    /// <para>#9247: a sample whose Log Reuse Wait is NOTHING with no captured holder is not a breach at any used percent (the percent is
    /// then only the active VLF of a small log). It counts as a clearing sample. An unknown wait is judged on the percent alone.</para>
    ///
    /// <para>The message names the used percent, the truncation holdup reason and, when the collector captured one, the holder: the
    /// oldest active tempdb transaction, with its session, login, program, age and log bytes.</para>
    /// </summary>
    private async Task CheckTempDbLogSpaceAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.TempDbLogSpaceEnabled)
        {
            return;
        }

        if (!IsSeeded(key, TempDbLogSeedStep))
        {
            return;
        }

        int logThreshold = Threshold(AlertThresholdKey.TempDbLogSpaceThresholdPercent, key);
        var readClock = Stopwatch.StartNew();
        try
        {
            var tempDb = await _readAdapter.GetTempDbSpaceAsync(key, ct);
            readClock.Restart();

            if (tempDb == null || tempDb.LogUsedPercent is not { } usedPercent)
            {
                /* No row, or a row with no log measurement: an absence of evidence freezes the gate, never a breach and never a
                   clear. Resolving on it would announce a recovery nobody measured. */
                return;
            }

            /* #9247: a high used percent with Log Reuse Wait NOTHING and no captured holder is the active VLF of a small log, not a
               holdup: the log can be reused and tempdb writes are not stopped. Such a sample is a clearing one. An unknown reuse wait
               (null or empty) is never read as NOTHING, so those rows keep judging on the percent alone. */
            bool logReusable = IsTempDbLogReusableWithNoHolder(tempDb);
            bool breaching = usedPercent >= logThreshold && !logReusable;
            var (outcome, incidentOpen) = await ObservePersistenceAsync(
                _tempDbLogPersistence, TempDbLogSpacePersistenceMetric, key, tempDb.CollectionTimeUtc, breaching,
                TempDbLogSpaceBreachSamples, TempDbLogSpaceClearSamples);
            readClock.Restart();

            if (incidentOpen && breaching)
            {
                if (!suppressed && CooldownElapsed(_lastTempDbLogSpaceAlert, key, now, alertCooldown))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = TempDbLogSpacePersistenceMetric };
                    var mute = JudgeMute(muteCtx);
                    _lastTempDbLogSpaceAlert[key] = now;

                    var logContext = AlertContextBuilders.BuildTempDbLogSpaceContext(tempDb, now) ?? new AlertContext();
                    /* Warning only, for the reason the data-file alert states: the product has no measured "tempdb log nearly full"
                       bar to cite for a second tier. */
                    logContext.SeverityOverride = AlertSeverityLevel.Warning;
                    AlertSampleAge.Stamp(logContext, "tempdb", tempDb.CollectionTimeUtc, now);
                    var detailText = AlertContextBuilders.ContextToDetailText(logContext);

                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, TempDbLogSpacePersistenceMetric,
                        AlertContextBuilders.TempDbLogSpaceMessage(tempDb, now),
                        $"{logThreshold}%",
                        logContext, detailText,
                        NumericCurrentValue: usedPercent,
                        NumericThresholdValue: logThreshold,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: logContext.SeverityOverride,
                        ShortMessage: $"tempdb log at {usedPercent:F0}% of its size"), ct);
                    AfterFire(TempDbLogSpacePersistenceMetric, _lastTempDbLogSpaceAlert, key, now, alertCooldown, delivery);
                    readClock.Restart();
                }
            }
            else if (outcome == PersistenceOutcome.Resolve)
            {
                if (!suppressed)
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, TempDbLogSpacePersistenceMetric,
                        "tempdb Log Space Resolved",
                        logReusable && usedPercent >= logThreshold
                            ? $"{serverName}: tempdb log can be reused again (Log Reuse Wait NOTHING, no transaction holding it, {usedPercent:F0}% of its size is the active part)"
                            : $"{serverName}: tempdb log back to {usedPercent:F0}% of its size"), ct);
                }
            }
            _checkFailures.Succeeded((key, "TempDB log space"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "TempDB log space", ex, "Failed to check TempDB log space for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "TempDB log space", readClock.ElapsedMilliseconds);
        }
    }

    /* ---------------- tempdb growth fit (#8882) ---------------- */

    /// <summary>
    /// The TempDB Growth Won't Fit alert (#8882): fires when a tempdb file's next autogrowth, as configured, is larger than the free space
    /// on its volume. Judged on the newest <c>database_size_stats</c> collection only (<see cref="TempDbGrowthFit"/> holds the arithmetic).
    ///
    /// <para><b>Files that cannot grow do not fire.</b> A fixed-size, pre-sized tempdb is a deliberate setup, and TempDB Space already
    /// alerts when it fills. The count, and "no data file can grow", go into this alert's context and into TempDB Space's.</para>
    ///
    /// <para><b>Gate.</b> One breaching collection opens an incident and one clearing collection resolves it. The collection runs hourly,
    /// so a longer streak would take hours to page about a condition that is already true. The row's <c>collection_time</c> is the
    /// observation identity, so a sweep that re-reads the last collection is not a second observation.</para>
    ///
    /// <para>No rows, or rows with no readable volume or no growth figure, are no measurement: the gate holds, never a breach and never a
    /// clear (Azure SQL Database, a login without the volume permission, a row stored before the growth columns were read).</para>
    /// </summary>
    private async Task CheckTempDbGrowthFitAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.TempDbGrowthFitEnabled)
        {
            return;
        }

        if (!IsSeeded(key, TempDbGrowthFitSeedStep))
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            var files = await _readAdapter.GetTempDbFilesAsync(key, ct);
            readClock.Restart();

            if (files == null || files.Count == 0)
            {
                return;
            }

            var fit = TempDbGrowthFit.Evaluate(files);
            if (fit.JudgedFileCount == 0)
            {
                return;
            }

            bool breaching = fit.Shortfalls.Count > 0;
            var (outcome, incidentOpen) = await ObservePersistenceAsync(
                _tempDbGrowthFitPersistence, TempDbGrowthFitPersistenceMetric, key, fit.CollectionTimeUtc, breaching,
                TempDbGrowthFitBreachSamples, TempDbGrowthFitClearSamples);
            readClock.Restart();

            if (incidentOpen && breaching)
            {
                /* The first sweep of this process that finds the incident open: a fire the history shows open is a standing one, and
                   the collection it was told on counts as reported (its fire time is at or after that collection's time). */
                var standingRead = await ReadFirstStandingAsync(key, TempDbGrowthFitPersistenceMetric, "tempdb Growth Fit Resolved", ct);
                readClock.Restart();
                if (standingRead?.NewestOpen() is { } standingFire)
                {
                    _lastAlertedTempDbGrowthFitCollection.TryAdd(key, standingFire.FireAtUtc);
                }

                /* "Not newer" rather than "equal", and a stampless collection never matches, so it keeps the cooldown repeat. */
                bool newCollection = !(fit.CollectionTimeUtc is { } collectedAt
                    && _lastAlertedTempDbGrowthFitCollection.TryGetValue(key, out var lastAlertedCollection)
                    && collectedAt <= lastAlertedCollection);

                if (!suppressed && newCollection && CooldownElapsed(_lastTempDbGrowthFitAlert, key, now, alertCooldown))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = TempDbGrowthFitPersistenceMetric };
                    var mute = JudgeMute(muteCtx);
                    _lastTempDbGrowthFitAlert[key] = now;
                    DateTime? priorCollection = _lastAlertedTempDbGrowthFitCollection.TryGetValue(key, out var before) ? before : null;
                    if (fit.CollectionTimeUtc is { } reportedCollection)
                    {
                        _lastAlertedTempDbGrowthFitCollection[key] = reportedCollection;
                    }

                    var worst = fit.Shortfalls[0];
                    var fitContext = AlertContextBuilders.BuildTempDbGrowthFitContext(fit) ?? new AlertContext();
                    /* Warning only: the growth has not failed, it is configured to fail when it is next needed. */
                    fitContext.SeverityOverride = AlertSeverityLevel.Warning;
                    AlertSampleAge.Stamp(fitContext, "tempdb files", fit.CollectionTimeUtc, now);
                    var detailText = AlertContextBuilders.ContextToDetailText(fitContext);

                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, TempDbGrowthFitPersistenceMetric,
                        AlertContextBuilders.TempDbGrowthFitMessage(fit),
                        $"{worst.FreeMb:F0} MB free",
                        fitContext, detailText,
                        NumericCurrentValue: worst.NeededMb,
                        NumericThresholdValue: worst.FreeMb,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: fitContext.SeverityOverride,
                        ShortMessage: $"tempdb next growth of {worst.NeededMb:F0} MB won't fit on {worst.Volume}"), ct);
                    AfterFire(TempDbGrowthFitPersistenceMetric, _lastTempDbGrowthFitAlert, key, now, alertCooldown, delivery);
                    /* A fire no channel received puts the memory back, so the retry sweep still reads the collection as news. */
                    if (EveryChannelFailed(delivery))
                    {
                        if (priorCollection is { } told)
                        {
                            _lastAlertedTempDbGrowthFitCollection[key] = told;
                        }
                        else
                        {
                            _lastAlertedTempDbGrowthFitCollection.TryRemove(key, out _);
                        }
                    }
                    readClock.Restart();
                }
            }
            else if (outcome == PersistenceOutcome.Resolve)
            {
                /* The incident ended: the next breach is a new episode with no memory, as the cooldown clock's does. */
                _lastAlertedTempDbGrowthFitCollection.TryRemove(key, out _);
                if (!suppressed)
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, TempDbGrowthFitPersistenceMetric,
                        "tempdb Growth Fit Resolved",
                        $"{serverName}: the next tempdb growth fits on its volume again"), ct);
                }
            }
            _checkFailures.Succeeded((key, "TempDB growth fit"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "TempDB growth fit", ex, "Failed to check TempDB growth fit for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "TempDB growth fit", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>
    /// Adds the "no data file can grow" item to a TempDB Space context (#8882). The read is best effort: it runs only when that alert is
    /// about to fire, and a failure leaves the context as it was, because the alert is the point and this line is a footnote.
    /// </summary>
    private async Task AddTempDbCannotGrowItemAsync(AlertContext context, string key, CancellationToken ct)
    {
        try
        {
            var files = await _readAdapter.GetTempDbFilesAsync(key, ct);
            if (files is { Count: > 0 })
            {
                var item = AlertContextBuilders.BuildTempDbCannotGrowItem(TempDbGrowthFit.Evaluate(files), onlyWhenNoDataFileCanGrow: true);
                if (item is not null)
                {
                    context.Details.Add(item);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "The tempdb file read for the TempDB Space context failed for {Server}: {Message}", key, ex.Message);
        }
    }

    /* ---------------- volume free space (Lite AlertEngine.cs:475-555) ---------------- */

    /// <returns>
    /// True when at least one volume is breached this sweep — the standing condition Lite's #754
    /// tab badge derives from (:487 <c>curBadgeLowDisk</c>), computed BEFORE the worsening/cooldown/
    /// suppression gates. False when the check is disabled or the read failed.
    /// </returns>
    private async Task<bool> CheckLowDiskAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.LowDiskEnabled)                                              /* :476 */
        {
            return false;
        }

        int lowDiskPercent = Threshold(AlertThresholdKey.LowDiskThresholdPercent, key);
        int lowDiskGb = Threshold(AlertThresholdKey.LowDiskThresholdGb, key);
        int diskCriticalPercent = Threshold(AlertThresholdKey.DiskCriticalFreePercent, key);
        int diskCriticalGb = Threshold(AlertThresholdKey.DiskCriticalFreeGb, key);
        bool conditionPresent = false;
        var readClock = Stopwatch.StartNew();
        try
        {
            var volumes = await _readAdapter.GetVolumeFreeSpaceAsync(key, ct);      /* :480 */
            readClock.Restart();
            /* #6098: the fleet-wide excluded volumes go BEFORE the breach test, so the worst-volume pick, the tier and the
               context all come from the volumes that remain, and a server whose only low volumes are excluded resolves. */
            volumes = VolumeExclusions.Filter(volumes, _settings.ExcludedVolumes);
            var breached = AlertContextBuilders.GetBreachedVolumes(volumes, lowDiskPercent, lowDiskGb); /* :481 */
            conditionPresent = breached.Count > 0;                                  /* :487 — feeds the sweep result */

            /* #2362: observe every sweep, OUTSIDE the fire branch — the #2216 reasoning, which applies
               identically here: counting only at delivery lets an event that ages out during a cooldown mask
               an arrival. The list is UNCAPPED while the render below is capped, so a fingerprint outside the
               displayed top N keeps its total instead of restarting. */
            var lowDiskOccurrences = await ObserveOccurrencesAsync(
                key, VolumeFreeSpaceWatermarkMetric, AlertContextBuilders.VolumeFreeSpaceIncidents(fingerprintServer, breached), now);
            readClock.Restart();
            if (breached.Count > 0)
            {
                var worst = breached[0];                                            /* :489 */
                /* #7068: the first sweep of this process that finds the condition. An incident the history shows open for this
                   very volume is a standing one: seed the level, the cooldown stamp and the tier it was told at, so it is
                   not announced again. A different volume, a cleared incident (a resolution row, or this process having
                   already seen the volumes clear) and a failed read all leave the state empty, and the fire follows. */
                if (!_activeLowDiskAlert.ContainsKey(key))
                {
                    var standing = await ReadStandingFireAsync(key, VolumeFreeSpaceWatermarkMetric, EscalationSeed.VolumeFreeSpaceResolvedTitle, ct);
                    readClock.Restart();
                    if (standing is not null && FireNamesIncident(standing, AlertContextBuilders.VolumeFreeSpaceIncidents(fingerprintServer, new[] { worst })))
                    {
                        _lastAlertedLowDiskPercent[key] = standing.CurrentValue;
                        _lastLowDiskAlert[key] = standing.FireAtUtc;
                        /* Volume Free Space persists a tier only for a Critical fire, so a row with none was a Warning. */
                        _lowDiskEscalation.Restore(key, AlertContextSerializer.TryReadSeverity(standing.ContextJson) ?? AlertSeverityLevel.Warning);
                    }
                }

                _activeLowDiskAlert[key] = true;                                    /* :490 */
                double? lastLowDiskPercent =
                    _lastAlertedLowDiskPercent.TryGetValue(key, out var lowDiskPct) ? lowDiskPct : (double?)null; /* :491-492 */
                /* :493-497 — #754 follow-up: notify only on a fresh or worsening breach. */
                /* #5715: the tier is decided BEFORE the gate (the worst volume's, the same call that grades the fire below)
                   and is the fire's tier. A Warning incident now critically low is an escalation, and reaching Critical is
                   new information even when the free space did not drop by the worsening step, so an escalation passes the
                   worsening check and the cooldown. The alert is one per server (its cooldown and last-alerted level are
                   keyed by server and its tier comes from the worst volume), so the escalation is keyed the same way. */
                var lowDiskTier = LowDiskAlertGate.IsCriticallyLow(
                    worst.FreePercent, worst.FreeGb, diskCriticalPercent, diskCriticalGb)
                    ? AlertSeverityLevel.Critical
                    : AlertSeverityLevel.Warning;
                var escalation = _lowDiskEscalation.IsEscalation(key, lowDiskTier);

                if (!suppressed
                    && EscalationOpensGate("Volume Free Space", key, escalation, _lastLowDiskAlert, now, alertCooldown)
                    && (escalation || LowDiskAlertGate.ShouldAlert(worst.FreePercent, lastLowDiskPercent)))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = "Volume Free Space" }; /* :499 */
                    var mute = JudgeMute(muteCtx);                          /* :500 */
                    _lastLowDiskAlert[key] = now;                                   /* :501 */
                    _lastAlertedLowDiskPercent[key] = worst.FreePercent;            /* :502 */
                    var priorTier = _lowDiskEscalation.Highest(key);
                    _lowDiskEscalation.Record(key, lowDiskTier);

                    var lowDiskContext = AlertContextBuilders.BuildVolumeFreeSpaceContext(fingerprintServer, breached, lowDiskOccurrences.Decorate); /* :515 */
                    /* :516-522 — #1136: grade WARNING normally, CRITICAL when critically low. */
                    if (lowDiskContext is not null)
                    {
                        if (lowDiskTier == AlertSeverityLevel.Critical)
                        {
                            lowDiskContext.SeverityOverride = AlertSeverityLevel.Critical;
                        }

                        lowDiskContext.EscalationBypassesCooldown = escalation;
                    }
                    lowDiskContext = AlertSampleAge.Stamp(lowDiskContext, "volume", AlertSampleAge.Newest(breached.Select(v => v.NewestSampleUtc)), now);
                    var detailText = AlertContextBuilders.ContextToDetailText(lowDiskContext); /* :523 */

                    /* :525-535. ShortMessage = the toast body of :510. */
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Volume Free Space",
                        $"{worst.MountPoint} {worst.FreePercent:F0}% free ({worst.FreeGb:F1} GB)",
                        AlertContextBuilders.FormatLowDiskThreshold(lowDiskPercent, lowDiskGb),
                        lowDiskContext, detailText,
                        NumericCurrentValue: worst.FreePercent,
                        NumericThresholdValue: lowDiskPercent,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: lowDiskContext?.SeverityOverride,
                        ShortMessage: $"{worst.MountPoint} {worst.FreePercent:F0}% free ({worst.FreeGb:F1} GB)"), ct);
                    AfterFire("Volume Free Space", _lastLowDiskAlert, key, now, alertCooldown, delivery);

                    /* #4752: the worsening gate's last-alerted level was written before delivery. A fire
                       nobody received puts back the level the operator was last told about, so the retry
                       is still a fresh or worsening breach against it. */
                    if (EveryChannelFailed(delivery))
                    {
                        RestoreAlertedLevel(_lastAlertedLowDiskPercent, key, lastLowDiskPercent);
                        _lowDiskEscalation.Restore(key, priorTier);
                    }
                    readClock.Restart();
                }
            }
            else if (!_activeLowDiskAlert.ContainsKey(key))
            {
                /* #7068: this process saw the volumes clear before it ever saw them breached, so an open fire row left in the
                   history (nothing wrote its resolution while the service was down) is not this condition's. */
                _activeLowDiskAlert[key] = false;
            }
            else if (_activeLowDiskAlert.TryGetValue(key, out var wasLowDisk) && wasLowDisk) /* :538 */
            {
                _activeLowDiskAlert[key] = false;
                _lowDiskEscalation.Close(key);                                      /* #5715 */
                await ClearOccurrencesAsync(key, VolumeFreeSpaceWatermarkMetric);                                   /* :540 */
                readClock.Restart();
                _lastAlertedLowDiskPercent.TryRemove(key, out _);                   /* :541 */
                if (!suppressed)                                                    /* :542 */
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, "Volume Free Space",
                        EscalationSeed.VolumeFreeSpaceResolvedTitle,                               /* :545 */
                        $"{serverName}: All volumes back above threshold"), ct);    /* :546 */
                }
            }
            _checkFailures.Succeeded((key, "volume free space"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "volume free space", ex, "Failed to check volume free space for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message); /* :553 */
            _readFailures?.RecordReadFailure(key, "volume free space", readClock.ElapsedMilliseconds);
        }

        return conditionPresent;
    }

    /* ---------------- persistent version store (#1984) ---------------- */

    /// <summary>
    /// The ADR persistent-version-store twin of <see cref="CheckLowDiskAsync"/>: reads the newest
    /// pvs_stats snapshot's ADR databases, breaches on PVS percent-of-database AND the GB floor
    /// (<see cref="AlertContextBuilders.GetBreachedPvsDatabases"/>), names the worst database with
    /// up to five breaching in the context, and re-fires only on a fresh or worsening breach
    /// (<see cref="PvsAlertGate"/>) — a large PVS stays allocated even after its cause clears, so
    /// without the gate a recovered incident would re-notify every cooldown for hours. No severity
    /// tier: MS documents no "critical" PVS level, and inventing one is the folklore the collector
    /// deliberately avoided. Level-triggered with a resolved transition when no database breaches.
    /// </summary>
    private async Task CheckPvsPressureAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        /* #5910: the server-level percent gates the read (0 is off for this server); each database is then
           held to its own pair, and a database whose percent resolves to 0 never breaches. */
        int pvsPercent = Threshold(AlertThresholdKey.PvsThresholdPercent, key);
        if (!_settings.PvsEnabled || pvsPercent <= 0)
        {
            return;
        }

        var readClock = Stopwatch.StartNew();
        try
        {
            var databases = await _readAdapter.GetPvsPressureAsync(key, ct);
            readClock.Restart();
            var breached = AlertContextBuilders.GetBreachedPvsDatabases(
                databases, d => (Threshold(AlertThresholdKey.PvsThresholdPercent, key, d.DatabaseName), Threshold(AlertThresholdKey.PvsFloorGb, key, d.DatabaseName)));

            /* #2362: observe every sweep, OUTSIDE the fire branch — the #2216 reasoning, which applies
               identically here: counting only at delivery lets an event that ages out during a cooldown mask
               an arrival. The list is UNCAPPED while the render below is capped, so a fingerprint outside the
               displayed top N keeps its total instead of restarting. */
            var pvsOccurrences = await ObserveOccurrencesAsync(
                key, PvsWatermarkMetric, AlertContextBuilders.PvsPressureIncidents(fingerprintServer, breached), now);
            readClock.Restart();
            if (breached.Count > 0)
            {
                var worst = breached[0];
                /* #7068: as the low-disk twin: the first sweep of this process that finds the condition seeds the level and the
                   cooldown stamp from an open fire row that names this database. */
                if (!_activePvsAlert.ContainsKey(key))
                {
                    var standing = await ReadStandingFireAsync(key, "Version Store (PVS)", EscalationSeed.PvsResolvedTitle, ct);
                    readClock.Restart();
                    if (standing is not null && FireNamesIncident(standing, AlertContextBuilders.PvsPressureIncidents(fingerprintServer, new[] { worst })))
                    {
                        _lastAlertedPvsPercent[key] = standing.CurrentValue;
                        _lastPvsAlert[key] = standing.FireAtUtc;
                    }
                }

                _activePvsAlert[key] = true;
                double? lastPvsPercent =
                    _lastAlertedPvsPercent.TryGetValue(key, out var pvsPct) ? pvsPct : (double?)null;
                if (!suppressed
                    && PvsAlertGate.ShouldAlert(worst.PvsPercent, lastPvsPercent)
                    && CooldownElapsed(_lastPvsAlert, key, now, alertCooldown))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = "Version Store (PVS)" };
                    var mute = JudgeMute(muteCtx);
                    _lastPvsAlert[key] = now;
                    _lastAlertedPvsPercent[key] = worst.PvsPercent;

                    var pvsContext = AlertContextBuilders.BuildPvsPressureContext(fingerprintServer, breached, pvsOccurrences.Decorate);
                    pvsContext = AlertSampleAge.Stamp(pvsContext, "PVS", AlertSampleAge.Newest(breached.Select(v => v.NewestSampleUtc)), now);
                    var detailText = AlertContextBuilders.ContextToDetailText(pvsContext);

                    /* #5910: the card states the pair the worst database was held to. */
                    int worstPvsPercent = Threshold(AlertThresholdKey.PvsThresholdPercent, key, worst.DatabaseName);
                    int worstPvsFloorGb = Threshold(AlertThresholdKey.PvsFloorGb, key, worst.DatabaseName);
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Version Store (PVS)",
                        $"{worst.DatabaseName} PVS {worst.PvsPercent:F0}% of database ({worst.PvsGb:F1} GB)",
                        AlertContextBuilders.FormatPvsThreshold(worstPvsPercent, worstPvsFloorGb),
                        pvsContext, detailText,
                        NumericCurrentValue: worst.PvsPercent,
                        NumericThresholdValue: worstPvsPercent,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: null,
                        ShortMessage: $"{worst.DatabaseName} PVS {worst.PvsPercent:F0}% of database ({worst.PvsGb:F1} GB)"), ct);
                    AfterFire("Version Store (PVS)", _lastPvsAlert, key, now, alertCooldown, delivery);

                    /* #4752: same as the low-disk twin — the last-alerted level goes back to what the
                       operator was last told, so the retry is still a fresh or worsening breach. */
                    if (EveryChannelFailed(delivery))
                    {
                        RestoreAlertedLevel(_lastAlertedPvsPercent, key, lastPvsPercent);
                    }
                    readClock.Restart();
                }
            }
            else if (!_activePvsAlert.ContainsKey(key))
            {
                _activePvsAlert[key] = false;                                       /* #7068: see the low-disk twin */
            }
            else if (_activePvsAlert.TryGetValue(key, out var wasPvs) && wasPvs)
            {
                _activePvsAlert[key] = false;
                await ClearOccurrencesAsync(key, PvsWatermarkMetric);
                readClock.Restart();
                _lastAlertedPvsPercent.TryRemove(key, out _);
                if (!suppressed)
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, "Version Store (PVS)",
                        "Version Store (PVS) Resolved",
                        $"{serverName}: All version stores back below threshold"), ct);
                }
            }
            _checkFailures.Succeeded((key, "PVS pressure"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "PVS pressure", ex, "Failed to check PVS pressure for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "PVS pressure", readClock.ElapsedMilliseconds);
        }
    }

    /* ---------------- database file growth (#2349) ---------------- */

    /// <summary>
    /// The gap between <c>tempdb Space</c> and <c>Volume Free Space</c>: a file that has grown large but has
    /// not yet filled its disk.
    ///
    /// <para><b>Why neither existing alert can express it.</b> <c>tempdb Space</c> fires on
    /// reserved ÷ (reserved + unallocated) — autogrowth adds unallocated extents, so the denominator grows with
    /// the file and the percentage FALLS as tempdb balloons. It answers "is tempdb internally full right now",
    /// which is a real question and structurally not this one. <c>Volume Free Space</c> fires on the
    /// consequence, by which point a restart is already overdue, and cannot attribute the space to one file.</para>
    ///
    /// <para><b>Two gates, both graded per server.</b> <c>config_alert_settings</c> is a single global row, so
    /// an absolute MB threshold is unusable across a fleet whose normal tempdb sizes differ by an order of
    /// magnitude. The RISE gate is the event (#2157's reasoning: a level alone re-pages every cooldown about a
    /// size that has been true since Tuesday, which trains people to mute it); the LEVEL gate is the file as a
    /// share of its volume, which self-scales to each server's disk layout.</para>
    ///
    /// <para>Observation sits OUTSIDE the fire branch, like blocking's (#2216/#2362): counting only at delivery
    /// lets a file that stops breaching during a cooldown mask the next one.</para>
    ///
    /// <para><b>The RISE gate fires once per OBSERVATION, not once per cooldown (#3636).</b> The rise is a stored
    /// fact about two collections — the newest sample and the oldest inside the window — and the
    /// <c>database_size_stats</c> collector lands one per HOUR, while this check runs every ~30 s and the
    /// cooldown is 5 minutes: at pass granularity "still growing" and "no new data yet" are indistinguishable,
    /// so the pre-#3636 loop re-fired on every cooldown expiry against the SAME two rows — up to twelve cards
    /// for one growth event before the next collection replaced the observation. #3579 found this mechanism
    /// first in the forced-plan alert (5-minute cadence, six cards measured on one production store) and its
    /// <c>CheckForcePlanFailuresAsync</c> remarks carry the fuller explanation; this is that guard one
    /// condition over. The contract now: <b>a file whose only breach is the rise gate fires once per new
    /// <see cref="DatabaseFileGrowthInfo.ObservedAtUtc"/></b> — the engine remembers, per (server, database,
    /// file), the stamp it last fired on and declines to fire the same stamp again regardless of cooldown; a
    /// newer stamp with a rise fires (a file growing across successive hourly collections still re-fires, each
    /// collection being a new observation), the cooldown still rate-limits those, and recovery is unchanged.
    /// A file breaching the LEVEL gate is a standing level and re-fires on the cooldown exactly as before — the
    /// guard never consults it. A row without a stamp falls back to the pre-#3636 cooldown-repeat rather than to
    /// silence.</para>
    /// </summary>
    private async Task CheckFileGrowthAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.FileGrowthEnabled)
        {
            return;
        }

        int fileGrowthLookback = Threshold(AlertThresholdKey.FileGrowthLookbackMinutes, key);
        var readClock = Stopwatch.StartNew();
        try
        {
            var files = await _readAdapter.GetDatabaseFileGrowthAsync(
                key, fileGrowthLookback, ct);
            readClock.Restart();

            /* #3539 A8c: the rise knob is MB per HOUR and the lookback is the window that rate is averaged over,
               so the builder scales the bar to the window rather than comparing the raw in-window delta against
               a number whose meaning would otherwise change with the other knob. */
            var breached = AlertContextBuilders.GetBreachedFiles(
                files, f => FileGrowthBars(key, f.DatabaseName), fileGrowthLookback);

            var fileGrowthOccurrences = await ObserveOccurrencesAsync(
                key, FileGrowthWatermarkMetric,
                AlertContextBuilders.FileGrowthIncidents(fingerprintServer, breached), now);
            readClock.Restart();

            if (breached.Count > 0)
            {
                var worst = breached[0];
                _activeFileGrowthAlert[key] = true;

                /* #3636: the observation guard, per file. A file that leaves the breached set loses its memory
                   here (a later re-entry is a new episode, like a forced plan that recovers and fails again); a
                   file that stays is news when it breaches the LEVEL gate — a standing level, re-fired by design
                   — or when its rise carries a stamp NEWER than the one this file last fired on. "Not newer"
                   rather than "equal", so an older stamp (nothing produces one today; a deleted newest row or a
                   clock step would) is not mistaken for news, and a null on either side never matches: a
                   stampless row keeps the cooldown-repeat, and a file that has not fired yet is always eligible.
                   The card is per server and carries every breached file, so ONE file with news is enough to
                   send it and every file on it is then stamped as reported. */
                var alertedObservations = _lastAlertedFileGrowthObservation.GetOrAdd(key, _ => new Dictionary<string, DateTime>(StringComparer.Ordinal));
                /* #7068: a fire left open in the history from before this process is the same incident: the files it names
                   count as already reported at its time, and its time is the cooldown stamp, so only a rise observed after it
                   (or a file it does not name) is news. */
                var standingRead = await ReadFirstStandingAsync(key, FileGrowthWatermarkMetric, "Database File Growth Resolved", ct);
                readClock.Restart();
                if (standingRead is { } standing)
                {
                    /* Each file is judged by the newest open row that names it, not by the newest row alone: two files standing
                       on one server were written by different rows. The resolution ends the whole alert (it names no file). */
                    DateTime? newestSeed = null;
                    foreach (var f in breached)
                    {
                        /* The stored file list answers for files past the five the card shows; a row from before the list
                           existed is answered from its details. */
                        if (standing.OpenFor(fire => AlertContextSerializer.ContextJsonNamesFile(
                            fire.ContextJson, f.DatabaseName, f.FileName)) is { } standingFire)
                        {
                            alertedObservations.TryAdd(FileGrowthObservationKey(f), standingFire.FireAtUtc);
                            if (newestSeed is not { } seen || standingFire.FireAtUtc > seen)
                            {
                                newestSeed = standingFire.FireAtUtc;
                            }
                        }
                    }

                    if (newestSeed is { } seeded)
                    {
                        _lastFileGrowthAlert.TryAdd(key, seeded);
                    }
                }

                var breachedKeys = new HashSet<string>(breached.Select(FileGrowthObservationKey), StringComparer.Ordinal);
                foreach (var departed in alertedObservations.Keys.Where(k => !breachedKeys.Contains(k)).ToList())
                {
                    alertedObservations.Remove(departed);
                }

                bool anyNewObservation = breached.Any(f =>
                    AlertContextBuilders.BreachesLevelGate(f, Threshold(AlertThresholdKey.FileGrowthVolumePercent, key, f.DatabaseName))
                    || !(f.ObservedAtUtc is { } observedAt
                         && alertedObservations.TryGetValue(FileGrowthObservationKey(f), out var lastAlertedAt)
                         && observedAt <= lastAlertedAt));

                if (!suppressed && anyNewObservation && CooldownElapsed(_lastFileGrowthAlert, key, now, alertCooldown))
                {
                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = "Database File Growth" };
                    var mute = JudgeMute(muteCtx);
                    _lastFileGrowthAlert[key] = now;

                    /* #4752: what each file's memory held before this fire (or that it held none), so a fire
                       nobody received can put it back. If two files ever shared a key, the first prior wins. */
                    var priorObservations = new Dictionary<string, DateTime?>(StringComparer.Ordinal);
                    foreach (var f in breached)
                    {
                        /* #3636: stamped even when muted, like the cooldown — the operator muted the server's
                           file growth, not the engine's memory of which observation it already reported. */
                        if (f.ObservedAtUtc is { } reported)
                        {
                            var observationKey = FileGrowthObservationKey(f);
                            priorObservations.TryAdd(
                                observationKey,
                                alertedObservations.TryGetValue(observationKey, out var before) ? before : (DateTime?)null);
                            alertedObservations[observationKey] = reported;
                        }
                    }

                    var context = AlertContextBuilders.BuildFileGrowthContext(
                        fingerprintServer, breached, fileGrowthOccurrences.Decorate);
                    context = AlertSampleAge.Stamp(context, "file growth", AlertSampleAge.Newest(breached.Select(f => f.ObservedAtUtc)), now);
                    var detailText = AlertContextBuilders.ContextToDetailText(context);

                    /* The headline names the file, its size and its share of the volume — the three facts that
                       decide whether this is worth getting up for. The rise is in the card. */
                    var headline =
                        $"{worst.DatabaseName}.{worst.FileName} is {worst.TotalSizeGb:F1} GB "
                        + $"({(worst.VolumeTotalMb is double worstTotal && worstTotal > 0 ? $"{worst.VolumePercent:F0}% of {(string.IsNullOrEmpty(worst.VolumeMountPoint) ? "(unknown)" : worst.VolumeMountPoint)}" : "volume unknown")}), "
                        + $"grew {worst.GrowthGb:F1} GB in {worst.GrowthWindowMinutes:F0} min";

                    /* The threshold line states the rate AND the window it was averaged over, in the same unit
                       phrase the Settings windows and the card use (#3539 A8c) — and the megabytes that rate
                       amounts to inside the window, which is the number the card's "Growth" figure was held to.
                       The card's own rate is over the MEASURED span, which can be narrower than the window on a
                       server that started collecting recently; naming the in-window bar is what lets the two be
                       compared without knowing that. */
                    /* #5910: the threshold line states the bars the worst file's database was held to. */
                    var worstBars = FileGrowthBars(key, worst.DatabaseName);
                    var riseBarMb = AlertContextBuilders.FileGrowthRiseBarMb(
                        worstBars.RiseMbPerHour, fileGrowthLookback);
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Database File Growth",
                        headline,
                        $"rise ≥ {worstBars.RiseMbPerHour} {AlertContextBuilders.FileGrowthRiseUnit} averaged over {fileGrowthLookback} min "
                        + $"(≥ {riseBarMb:F0} MB in the window) or file ≥ {worstBars.VolumePercent}% of volume",
                        context, detailText,
                        NumericCurrentValue: worst.VolumePercent,
                        NumericThresholdValue: worstBars.VolumePercent,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: null,
                        ShortMessage: headline), ct);
                    AfterFire("Database File Growth", _lastFileGrowthAlert, key, now, alertCooldown, delivery);

                    /* #4752: the observation stamps above were written before delivery. A fire nobody received
                       puts each file's memory back (no entry for a file that had none), so the retry sweep still
                       reads a file whose rise is under the level gate as news; with the stamp left in place,
                       "not newer than the one this file last fired on" would hold it silent for the cooldown. */
                    if (EveryChannelFailed(delivery))
                    {
                        foreach (var (observationKey, prior) in priorObservations)
                        {
                            if (prior is { } told)
                            {
                                alertedObservations[observationKey] = told;
                            }
                            else
                            {
                                alertedObservations.Remove(observationKey);
                            }
                        }
                    }
                    readClock.Restart();
                }
            }
            else if (NoteObservationClear(key, FileGrowthWatermarkMetric) && _activeFileGrowthAlert.TryGetValue(key, out var wasGrowing) && wasGrowing)
            {
                _activeFileGrowthAlert[key] = false;
                /* #3636: the recovery drops the server's observation memory with it, deliberately — a file
                   that recovers and later grows again is a new episode and starts with no memory, exactly as
                   the cooldown clock beside it does when the condition next fires. */
                _lastAlertedFileGrowthObservation.TryRemove(key, out _);
                await ClearOccurrencesAsync(key, FileGrowthWatermarkMetric);
                readClock.Restart();

                if (!suppressed)
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, "Database File Growth",
                        "Database File Growth Resolved",
                        $"{serverName}: no file is growing past the threshold or filling its volume"), ct);
                }
            }
            _checkFailures.Succeeded((key, "database file growth"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "database file growth", ex, "Failed to check database file growth for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "database file growth", readClock.ElapsedMilliseconds);
        }
    }

    /// <summary>#3636: the per-file key of the observation memory — <c>database|file</c>, the same key
    /// <see cref="AlertContextBuilders.FileGrowthIncidents"/> fingerprints on, so the memory and the occurrence
    /// accumulator agree about what a "file" is (eight tempdb data files are eight files; a log file running
    /// away is a different incident from its data files).</summary>
    private static string FileGrowthObservationKey(DatabaseFileGrowthInfo f) => f.DatabaseName + "|" + f.FileName;

    /* ---------------- anomalous Agent jobs (Lite AlertEngine.cs:557-632) ---------------- */

    private async Task CheckAnomalousJobsAsync(
        string key, string serverName, int? serverId, string fingerprintServer, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.LongRunningJobEnabled)                                       /* :558 */
        {
            return;
        }

        int jobMultiplier = Threshold(AlertThresholdKey.LongRunningJobMultiplier, key);
        /* #10165: the absolute limit, 0 off. */
        int jobMaxMinutes = Threshold(AlertThresholdKey.LongRunningJobMaxMinutes, key);
        var readClock = Stopwatch.StartNew();
        try
        {
            var jobsResult = await _readAdapter.GetAnomalousJobsAsync(key, jobMultiplier, jobMaxMinutes, ct); /* :562 */
            readClock.Restart();

            /* #1812: a stale latest snapshot is NO evidence, in either direction. Firing on it re-alerts
               a historical run every cooldown forever (the per-run cooldown key deliberately expires each
               pass below); resolving on it fabricates "jobs cleared" out of a collector that merely
               stopped reporting. Leave the active-state flag untouched — when a fresh snapshot returns,
               evaluation resumes and fires or resolves from real evidence. */
            if (!jobsResult.SnapshotIsFresh)
            {
                _logger?.LogDebug("Long-running-job check skipped for {Server}: the latest running_jobs snapshot is stale (no current evidence)", serverName);
                return;
            }

            var anomalousJobs = jobsResult.Jobs;

            /* :564-573 — the per-run cooldown dict grows without bound; drop entries aged past
               the cooldown each pass (scans ALL servers' entries, exactly like Lite). */
            foreach (var staleJobKey in _lastLongRunningJobAlert
                         .Where(kv => now - kv.Value >= alertCooldown)
                         .Select(kv => kv.Key)
                         .ToList())
            {
                _lastLongRunningJobAlert.TryRemove(staleJobKey, out _);
            }

            /* #2362: observe every sweep, OUTSIDE the fire branch — the #2216 reasoning, which applies
               identically here: counting only at delivery lets an event that ages out during a cooldown mask
               an arrival. The list is UNCAPPED while the render below is capped, so a fingerprint outside the
               displayed top N keeps its total instead of restarting. */
            var jobOccurrences = await ObserveOccurrencesAsync(
                key, AnomalousJobWatermarkMetric, AlertContextBuilders.AnomalousJobIncidents(fingerprintServer, anomalousJobs), now);
            readClock.Restart();
            if (anomalousJobs.Count > 0)
            {
                _activeLongRunningJobAlert[key] = true;                             /* :577 */
                /* #10165: the mute is judged for each job in rank order and the first job that is not muted is the fire's worst, so muting one
                   job no longer hides every other job on the server. When every job is muted the first job stands, which is the fire that is
                   dropped or held as before. JudgeMute is a pure call, so judging jobs that are not chosen has no side effect. */
                var worst = anomalousJobs[0];                                       /* :578 */
                var mute = JudgeMute(LongRunningJobMuteContext(serverName, serverId, worst));
                /* #11170: the detail, the incidents, the sample age and the headline count describe the jobs this fire is about. When the walk
                   moved past muted jobs those are the unmuted jobs in rank order, so the chosen worst is first and shown, and a muted job is
                   neither rendered nor counted nor named in an incident. With every job muted the whole list stands. */
                var fireJobs = anomalousJobs;
                if (mute.Muted)
                {
                    var unmuted = new List<AnomalousJobInfo>();
                    foreach (var candidate in anomalousJobs.Skip(1))
                    {
                        var candidateMute = JudgeMute(LongRunningJobMuteContext(serverName, serverId, candidate));
                        if (candidateMute.Muted)
                        {
                            continue;
                        }
                        if (unmuted.Count == 0)
                        {
                            worst = candidate;
                            mute = candidateMute;
                        }
                        unmuted.Add(candidate);
                    }
                    if (unmuted.Count > 0)
                    {
                        fireJobs = unmuted;
                    }
                }

                var jobKey = $"{key}:{worst.JobId}:{worst.StartTime:O}";            /* :579 */

                if (!suppressed && CooldownElapsed(_lastLongRunningJobAlert, jobKey, now, alertCooldown)) /* :581 */
                {
                    var currentMinutes = worst.CurrentDurationSeconds / 60;         /* :583 — feeds ShortMessage (the toast body) */
                    _lastLongRunningJobAlert[jobKey] = now;                         /* :587 */

                    var jobContext = AlertContextBuilders.BuildAnomalousJobContext(fingerprintServer, fireJobs, jobOccurrences.Decorate); /* :600 */
                    jobContext = AlertSampleAge.Stamp(jobContext, "running job", AlertSampleAge.Newest(fireJobs.Select(j => j.NewestSampleUtc)), now);
                    var detailText = AlertContextBuilders.ContextToDetailText(jobContext);                     /* :601 */

                    /* #10165: a job that crossed the absolute limit and not the multiple is stated in minutes against the limit. The ratio
                       reads exactly as before for every other fire, and with the limit off the fire is the one the multiple always gave. */
                    var limitOnly = jobMaxMinutes > 0
                        && worst.CurrentDurationSeconds >= jobMaxMinutes * 60L
                        && !(worst.AvgDurationSeconds >= 60 && worst.PercentOfAverage >= jobMultiplier * 100);
                    var jobHeadline = jobMaxMinutes > 0
                        ? $"{fireJobs.Count} {(fireJobs.Count == 1 ? "job" : "jobs")} exceeding {jobMultiplier}x average or {jobMaxMinutes}m"
                        : $"{fireJobs.Count} {(fireJobs.Count == 1 ? "job" : "jobs")} exceeding {jobMultiplier}x average";
                    var jobThresholdText = jobMaxMinutes > 0 ? $"{jobMultiplier}x historical avg or {jobMaxMinutes}m" : $"{jobMultiplier}x historical avg";

                    /* :603-613. ShortMessage = the toast body of :595. */
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Long-Running Job",
                        jobHeadline,
                        jobThresholdText,
                        jobContext, detailText,
                        NumericCurrentValue: limitOnly ? worst.CurrentDurationSeconds / 60.0 : (double)(worst.PercentOfAverage ?? 0),
                        NumericThresholdValue: limitOnly ? jobMaxMinutes : jobMultiplier * 100,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: jobContext?.SeverityOverride,
                        ShortMessage: limitOnly
                            ? (worst.PercentOfAverage.HasValue
                                ? $"{worst.JobName} running {currentMinutes}m (limit {jobMaxMinutes}m, {worst.PercentOfAverage:F0}% of avg)"
                                : $"{worst.JobName} running {currentMinutes}m (limit {jobMaxMinutes}m)")
                            : $"{worst.JobName} at {worst.PercentOfAverage:F0}% of avg ({currentMinutes}m)"), ct);

                    /* #4752: the cooldown is per RUN and there is no second marker to put back. The back-dated
                       stamp of a fire nobody received is dropped by the stale-entry pass above once
                       `delay` has gone by, which is when the gate opens for this run again. */
                    AfterFire("Long-Running Job", _lastLongRunningJobAlert, jobKey, now, alertCooldown, delivery);
                    readClock.Restart();
                }
            }
            else if (_activeLongRunningJobAlert.TryGetValue(key, out var wasJob) && wasJob) /* :616 */
            {
                _activeLongRunningJobAlert[key] = false;
                await ClearOccurrencesAsync(key, AnomalousJobWatermarkMetric);                            /* :618 */
                readClock.Restart();
                if (!suppressed)                                                    /* :619 */
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, "Long-Running Job",
                        "Long-Running Jobs Cleared",                                /* :622 */
                        $"{serverName}: No jobs exceeding threshold"), ct);         /* :623 */
                }
            }
            _checkFailures.Succeeded((key, "anomalous jobs"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "anomalous jobs", ex, "Failed to check anomalous jobs for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message); /* :630 */
            _readFailures?.RecordReadFailure(key, "anomalous jobs", readClock.ElapsedMilliseconds);
        }
    }

    private static AlertMuteContext LongRunningJobMuteContext(string serverName, int? serverId, AnomalousJobInfo job) /* :585 */
        => new() { ServerName = serverName, ServerId = serverId, MetricName = "Long-Running Job", JobName = job.JobName };

    /* ---------------- failed Agent jobs (Lite AlertEngine.cs:634-717) ---------------- */

    /// <returns>
    /// True when the fetcher returned at least one failure in the lookback window — the standing
    /// condition Lite's #749 tab badge derives from (:663 <c>curBadgeFailedJob</c>), computed
    /// BEFORE the watermark/cooldown/suppression gates. False when the check is disabled, the
    /// server is offline/Azure SQL DB, or the fetch failed.
    /// </returns>
    private async Task<bool> CheckFailedJobsAsync(
        AlertServerSnapshot snapshot, string key, string serverName, int? serverId, string fingerprintServer,
        DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.FailedJobEnabled || _failedJobsFetcher is null)              /* :639 */
        {
            return false;
        }

        /* #7295: without the saved failed-job watermark this check would run from an empty record and page or stay quiet on a streak the
           last life already counted. Skipped until the seed has read it; the next sweep reads again. */
        if (!IsSeeded(key, FailedJobSeedStep))
        {
            return false;
        }

        int failedJobLookbackMinutes = Threshold(AlertThresholdKey.FailedJobLookbackMinutes, key);
        bool conditionPresent = false;
        try
        {
            /* :649-653 — Lite gates on online + non-Azure-SQL-DB + HasMsdbAccess. The engine
               gates on the snapshot's online + IsAzureSqlDb flags; the msdb-access probe is
               deliberately NOT part of the seam (Phase-5 review F11) — hosts degrade a denied
               msdb read to an empty list inside the fetcher instead. Failures are point-in-time
               events: no "cleared" notification, watermark-dedup only (:634-638). */
            if (!snapshot.IsOnline || snapshot.IsAzureSqlDb)
            {
                return false;
            }

            /* #10162: a run is selected by when it FAILED (its outcome row is written at the end), not by when it started, so a
               run longer than the lookback is still read the moment it fails. The read also covers the cooldown, plus a minute for the
               sweep that lands just after it: a failure that ends while the cooldown is holding the alert must still be in the window
               when the cooldown ends, or a cooldown close to the lookback ages it out unreported. */
            int failedJobReadMinutes = Math.Max(failedJobLookbackMinutes, (int)Math.Ceiling(alertCooldown.TotalMinutes)) + 1;
            var fetchedJobs = await _failedJobsFetcher(key, failedJobReadMinutes, ct); /* :657 */
            var inLookback = fetchedJobs.Where(j => j.FailedWithin(now, failedJobLookbackMinutes)).ToList();
            conditionPresent = inLookback.Count > 0;                                /* :663 — feeds the sweep result */

            /* #2362: observe every sweep, OUTSIDE the fire branch — the #2216 reasoning, which applies
               identically here: counting only at delivery lets an event that ages out during a cooldown mask
               an arrival. The list is UNCAPPED while the render below is capped, so a fingerprint outside the
               displayed top N keeps its total instead of restarting. */
            var failedJobOccurrences = await ObserveOccurrencesAsync(
                key, FailedJobWatermarkMetric, AlertContextBuilders.FailedJobIncidents(fingerprintServer, fetchedJobs), now);

            /* No ClearOccurrencesAsync counterpart, and that is not an omission: a failed job is an EVENT,
               not a condition that resolves, so this check has no else-branch to clear from. The accumulator's
               staleness horizon is the cleanup path here -- a fingerprint whose gauge stops moving for longer
               than the horizon expires itself, which is exactly the shape an event stream needs. */
            bool hasWatermark = _lastAlertedFailedJobTime.TryGetValue(key, out var lastFailure); /* :666 */

            /* #10162: the watermark is the instant the newest reported failure ENDED (the start where no duration came back), so the
               list is the failures that ended after it, newest first, and a run that started before an already-reported failure and
               failed after it is new. With no watermark (first run) the list is the whole lookback, as before. */
            var failedJobs = (hasWatermark ? fetchedJobs.Where(j => j.FailureInstant > lastFailure) : inLookback)
                .OrderByDescending(j => j.FailureInstant)
                .ToList();
            /* The window the alert states is the window the list covers: with a watermark the list reaches back the whole read
               (the larger of the lookback and the cooldown, plus the minute for the sweep after it), so the title, the "last Nm" text and
               the Failure Window heading say that. Without one the list is the lookback. */
            int failedJobWindowMinutes = hasWatermark
                ? failedJobReadMinutes
                : failedJobLookbackMinutes;

            if (failedJobs.Count > 0)
            {
                var newestFailure = failedJobs[0].FailureInstant;                   /* :665 */

                /* The list holds only failures past the watermark, so a non-empty list is the new-failure test (:667). */
                if (!suppressed &&
                    CooldownElapsed(_lastFailedJobAlert, key, now, alertCooldown))  /* :669-670 */
                {
                    var mostRecent = failedJobs[0]; /* newest failure first — :672 */
                    var jobNames = string.Join(", ", failedJobs.Select(j => j.JobName).Distinct().Take(3)); /* :673 */

                    var muteCtx = new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = "Failed Agent Job", JobName = mostRecent.JobName }; /* :675 */
                    var mute = JudgeMute(muteCtx);                          /* :676 */
                    DateTime? priorWatermark = hasWatermark ? lastFailure : null;   /* #4752: what a fire nobody received puts back in memory */
                    _lastFailedJobAlert[key] = now;                                 /* :677 */
                    _lastAlertedFailedJobTime[key] = newestFailure;                 /* :678 */

                    var failedJobContext = AlertContextBuilders.BuildFailedJobContext(
                        fingerprintServer, failedJobs, failedJobOccurrences.Decorate,
                        windowEndUtc: now, lookbackMinutes: failedJobWindowMinutes); /* :695 */
                    var detailText = AlertContextBuilders.ContextToDetailText(failedJobContext);               /* :696 */

                    /* :698-708. ShortMessage = the toast body of :690. */
                    var delivery = await FireAsync(new AlertOutcome(
                        key, serverName, "Failed Agent Job",
                        $"{failedJobs.Count} job {(failedJobs.Count == 1 ? "failure" : "failures")} in last {failedJobWindowMinutes}m: {jobNames}",
                        $"last {failedJobWindowMinutes}m",
                        failedJobContext, detailText,
                        NumericCurrentValue: failedJobs.Count,
                        NumericThresholdValue: 0,
                        Muted: mute.Muted, Hold: mute.Hold, Severity: failedJobContext?.SeverityOverride,
                        ShortMessage: $"{failedJobs.Count} job {(failedJobs.Count == 1 ? "failure" : "failures")}: {jobNames}"), ct);
                    AfterFire("Failed Agent Job", _lastFailedJobAlert, key, now, alertCooldown, delivery);

                    /* #4752: the in-memory watermark moved to the newest failure BEFORE the fire; the saved one
                       moves only AFTER it, and not at all when every channel failed. A fire nobody received
                       puts the in-memory entry back to the value the operator was last told about, or removes
                       it when there was none, so the retry sweep still sees a failure above it. The saved row
                       never received the new value, so there is nothing to put back there: it still holds the
                       prior value, or none, and a restart inside the retry delay reads the failure as not yet
                       announced instead of losing it. The gate is the failed delivery alone, not the mute: a
                       muted fire attempts no channel, is not "every channel failed", and saves as it always did.
                       The trade is that this family is at-least-once: a crash after a send and before this save
                       can send the same failure again after the restart, where saving first lost a failure no
                       channel had received. */
                    if (EveryChannelFailed(delivery))
                    {
                        if (priorWatermark is { } prior)
                        {
                            _lastAlertedFailedJobTime[key] = prior;
                        }
                        else
                        {
                            _lastAlertedFailedJobTime.TryRemove(key, out _);
                        }
                    }
                    else
                    {
                        /* :679-682 — persist the SERVER-LOCAL watermark on-change only (#1145 parity). */
                        await _stateStore.SaveFailedJobWatermarkAsync(key, newestFailure);
                    }
                }
            }
            _checkFailures.Succeeded((key, "failed jobs"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter, and the only counted-looking site that is
               deliberately not counted. Nothing reachable in this try is a STORE read. The fetcher reads
               the MONITORED SERVER's msdb over its own connection and timeout - the same population
               DarlingWorker.FetchFailedJobsAsync is exempted for, and counting it here while exempting it
               there would put a target-side outage into a number an operator reads as store contention.
               The one store operation in the block is SaveFailedJobWatermarkAsync, a WRITE, and both
               implementations swallow it (PgAlertStateStore and DuckDbAlertHistoryStore each log "Could
               not persist failed-job watermark" without rethrowing), so it cannot reach this catch at
               all. The write sitting inside this try where the blocking, deadlock and database-state
               checks keep theirs outside is a real asymmetry and an inert one. */
            LogCheckFailure(key, "failed jobs", ex, "Failed to check failed jobs for {Server}: {Message}", serverName, ex.Message); /* :715 */
        }

        return conditionPresent;
    }

    /* ---------------- database state (offline / unhealthy) ---------------- */

    /// <summary>
    /// Fires when a monitored database's current state DEVIATES from its expected state — the
    /// expected state being the auto-seeded first-observation baseline or the operator's per-database
    /// override (a log-shipping secondary baselines at STANDBY and so never alerts; an "ignore"
    /// override opts a database out entirely). The store computes the deviating set (a two-sample rule)
    /// and does the baseline/ignore comparison (see <see cref="IAlertReadAdapter.GetDatabaseStatesAsync"/>); this
    /// method owns the per-database fire/cooldown/resolution and mute gating. PER-DATABASE: each
    /// deviating database fires and cools down independently, and emits a "recovered" resolution when
    /// its state returns to expected. Severity is graded at the fire site
    /// (<see cref="DatabaseStateTokens.SeverityFor"/>): CRITICAL for the integrity-failure states,
    /// WARNING otherwise. The shared <see cref="IAlertEngineSettings.ExcludedDatabases"/> list is
    /// honoured (parity with the other database-scoped alerts). A null read is "no verdict" and changes
    /// nothing here (no fire, no resolve); otherwise the read has no freshness limit (a standing condition).
    /// </summary>
    private async Task CheckDatabaseStateAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.DatabaseStateEnabled)
        {
            return;
        }

        List<DatabaseStateInfo>? deviations;
        var readClock = Stopwatch.StartNew();
        try
        {
            deviations = await _readAdapter.GetDatabaseStatesAsync(key, ct);
            _checkFailures.Succeeded((key, "database state"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Log-and-skip, like the other collected reads: never resolve an active database on a
               failed fetch (that would fabricate a recovery), and never fire on absent evidence. */
            LogCheckFailure(key, "database state", ex, "Failed to check database state for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "database state", readClock.ElapsedMilliseconds);
            return;
        }

        if (deviations is null)
        {
            /* No verdict this pass (see IAlertReadAdapter.GetDatabaseStatesAsync): fire nothing, resolve nothing. */
            return;
        }

        var excluded = _settings.ExcludedDatabases;

        /* The store already filtered to deviations (current != expected, not ignored); here we only
           drop databases on the shared excluded list, for parity with the other database-scoped alerts.
           Per-database keys (this dict and the active set below) are ORDINAL — case-sensitive — to match
           the stores' case-sensitive expected-state joins, so a database can't key differently here than
           it does in the baseline table. The excluded-databases list stays case-insensitive, matching the
           other alerts' treatment of that user-facing list. */
        var current = new Dictionary<string, DatabaseStateInfo>(StringComparer.Ordinal);
        foreach (var db in deviations)
        {
            if (string.IsNullOrWhiteSpace(db.StateDesc) || string.IsNullOrWhiteSpace(db.DatabaseName))
            {
                continue;
            }

            if (excluded.Count > 0 && PerformanceMonitor.Common.DatabaseNamePattern.MatchesAny(excluded, db.DatabaseName))
            {
                continue;
            }

            current[db.DatabaseName] = db;
        }

        /* Inner set is only touched under this server's evaluation gate (see class remarks), so a
           plain HashSet is safe; the outer dictionary is concurrent across servers. */
        var active = _activeDatabaseStateAlerts.GetOrAdd(key, _ => new HashSet<string>(StringComparer.Ordinal));

        foreach (var (dbName, db) in current)
        {
            active.Add(dbName);
            /* Keyed per database AND per STATE (#2166). It used to be per database, which was survivable when
               every deviation re-fired every cooldown: a transition suppressed by the previous state's
               cooldown re-announced on the next tick anyway. Now that a chosen state goes quiet
               indefinitely, that suppression would be permanent for the length of a cooldown window — so a
               database going OFFLINE and then SUSPECT inside one window could have its SUSPECT transition
               swallowed, which is precisely the integrity case this alert must never go quiet about. Each
               state now rate-limits itself and cannot borrow another's clock. */
            var cooldownKey = (Server: key, Database: dbName, State: db.StateDesc);
            /* #2166: for the states an operator usually CHOSE (a parked OFFLINE, a secondary flickering
               RESTORING), repetition is noise — alert on the transition and stay quiet until the state
               changes. Compared against the PERSISTED last-alerted state, so a service restart cannot
               re-announce every parked database. The integrity states skip this entirely: nobody parks a
               database in SUSPECT, so their repetition is the signal and the cooldown still governs.

               A host that does not persist the memory (Lite today) reports empty here, every deviation
               reads as new, and behavior is exactly as it was before this change. */
            var alreadyAnnounced =
                DatabaseStateTokens.RepeatsAreNoise(db.StateDesc)
                && string.Equals(db.LastAlertedState, db.StateDesc, StringComparison.OrdinalIgnoreCase);

            if (!suppressed && !alreadyAnnounced && CooldownElapsed(_lastDatabaseStateAlert, cooldownKey, now, alertCooldown))
            {
                var severity = DatabaseStateTokens.SeverityFor(db.StateDesc);
                var stateText = DatabaseStateTokens.Humanize(db.StateDesc);
                /* An empty expected state means this database was first observed in a critical state and
                   has no accepted baseline yet (see IAlertReadAdapter.GetDatabaseStatesAsync) — surface it
                   as a first-observation alert rather than "expected UNKNOWN". */
                bool pending = string.IsNullOrEmpty(db.ExpectedState);
                var expectedText = pending ? "(no baseline yet)" : DatabaseStateTokens.Humanize(db.ExpectedState);
                var muteCtx = new AlertMuteContext
                {
                    ServerName = serverName,
                    ServerId = serverId,
                    MetricName = DatabaseStateTokens.MetricName,
                    DatabaseName = dbName
                };
                var mute = JudgeMute(muteCtx);
                _lastDatabaseStateAlert[cooldownKey] = now; /* stamped even when muted, like the others */

                var shortMessage = pending
                    ? $"{dbName} first observed {stateText} (no baseline yet)"
                    : $"{dbName} changed to {stateText} (expected {expectedText})";

                /* #2109: the same facts as discrete fields — this alert fired with Context: null, which
                   left the database name reachable only by parsing the title. These three fields are the
                   canonical copy and the detail text is their flattening, as at every other engine fire
                   site, so no channel receives the same fact under two labels. The no-baseline case needs
                   no field of its own: expectedText above IS "(no baseline yet)" whenever pending, and
                   ShortMessage says it too. */
                var stateContext = new AlertContext();
                stateContext.Details.Add(new AlertDetailItem
                {
                    Heading = dbName,
                    Fields = new()
                    {
                        ("Database", dbName),
                        ("Current State", stateText),
                        ("Expected State", expectedText)
                    }
                });

                AlertSampleAge.Stamp(stateContext, "database state", db.NewestSampleUtc, now);
                var detailText = AlertContextBuilders.ContextToDetailText(stateContext);

                var delivery = await FireAsync(new AlertOutcome(
                    key, serverName, DatabaseStateTokens.MetricName,
                    $"{dbName}: {stateText}",
                    expectedText,
                    Context: stateContext, DetailText: detailText,
                    /* #7646: an explicit 0 for both, as the other state alerts pass (#1881). A null here let
                       AlertValueParser read the first digit out of "{dbName}: {stateText}", so a database named
                       Sales2024 stored 2024 as its current value. 0 is the state-only sentinel. */
                    NumericCurrentValue: 0, NumericThresholdValue: 0,
                    Muted: mute.Muted, Hold: mute.Hold, Severity: severity,
                    ShortMessage: shortMessage), ct);
                AfterFire(DatabaseStateTokens.MetricName, _lastDatabaseStateAlert, cooldownKey, now, alertCooldown, delivery);

                /* Stamped AFTER delivery so a fire whose every channel failed (#4752) is retried after the
                   backoff rather than silenced: it is not stamped, so the retry reads an edge-triggered state
                   as not yet announced. Written for every state rather than only the edge-triggered ones, so
                   that reclassifying a state later has correct history to work from.

                   NOT stamped when MUTED, which is the one place this memory and the cooldown beside it must
                   disagree. The cooldown is rate limiting and applies whether or not anyone was told; this
                   memory means "the operator has been told about this state", and under a mute they have not.
                   Stamping it anyway made a mute permanent: the four edge-triggered states gate all future
                   firing on this value, so muting a parked database, then REMOVING the mute, left
                   LastAlertedState equal to the current state forever and the alert never returned — the
                   operator's mute silently became irreversible for as long as the state held. Skipping the
                   stamp costs a repeat inside the mute (invisible by definition, and exactly the pre-#2166
                   cooldown behavior) and keeps unmuting meaningful. */
                if (!mute.Silenced && !FailedSendBackoff.EveryChannelFailed(delivery))
                {
                    await _stateStore.SaveDatabaseStateAlertedAsync(key, dbName, db.StateDesc);
                }
            }
        }

        /* Databases that were alerting but no longer deviate (state returned to expected, or the
           operator re-baselined / set the override to match) — announce a per-database recovery and
           drop their cooldown. Guarded by the master enable (we're past the early return), matching
           the other families' "only announce recovery while still enabled". */
        if (active.Count > 0)
        {
            var recovered = active.Where(d => !current.ContainsKey(d)).ToList();

            /* Every recovered database's clocks are dropped in ONE pass over the cooldown map, not one pass
               each (#2166). The key is per-state, so a single removal per database would leave its other
               states' stamps behind to rate-limit a future episode against a cooldown that started before the
               recovery — but the map holds every server's entries, so scanning it per database made the sweep
               O(recovered x everything tracked) where the old string key was an O(1) remove. Hoisting it back
               to one scan keeps the correctness and drops a factor. Matching on two tuple parts rather than a
               string prefix is what keeps a database named 'Foo|Bar' from being swept when 'Foo' recovers. */
            if (recovered.Count > 0)
            {
                /* ORDINAL, like `current` and `active` above and for the same reason: per-database keys here
                   must be case-SENSITIVE to match the stores' case-sensitive expected-state joins. A
                   case-insensitive set would let recovering `Foo` clear `foo`'s per-state stamps on a
                   case-sensitive collation where both exist — resetting the only quiet mechanism an integrity
                   state has, which is the same collision class the tuple key just removed for '|'. */
                var recoveredSet = new HashSet<string>(recovered, StringComparer.Ordinal);
                foreach (var stamped in _lastDatabaseStateAlert.Keys)
                {
                    if (string.Equals(stamped.Server, key, StringComparison.Ordinal)
                        && recoveredSet.Contains(stamped.Database))
                    {
                        _lastDatabaseStateAlert.TryRemove(stamped, out _);
                    }
                }
            }

            foreach (var dbName in recovered)
            {
                active.Remove(dbName);

                /* #2166 falling edge: forget the announced state as well as the in-memory cooldown, or the
                   edge only ever triggers once per database. Cleared even when suppressed — suppression
                   governs whether operators are TOLD about a transition, never whether the engine keeps
                   accurate state, and leaving a stale memory behind would swallow the next real episode. */
                await _stateStore.ClearDatabaseStateAlertedAsync(key, dbName);

                if (!suppressed)
                {
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, DatabaseStateTokens.MetricName,
                        "Database State Resolved",
                        $"{serverName}: {dbName} back to expected state"), ct);
                }
            }
        }
    }

    /// <summary>The metric name of the Instance Restarted alert (#8884). A webhook automation key like every metric name.</summary>
    public const string InstanceRestartedMetric = "Instance Restarted";

    /// <summary>The metric name of the Memory Dumps alert (#8884).</summary>
    public const string MemoryDumpsMetric = "Memory Dumps";

    /// <summary>How old, in minutes, the collectors' persisted change may be and still fire (#8884). A restart or a dump the store recorded longer ago than this is
    /// history, so turning an alert on later, or starting the host, never announces an old event.</summary>
    public const int InstanceEventFreshMinutes = 15;

    /// <summary>Dumps created inside <see cref="MemoryDumpBurstMinutes"/> that make the Memory Dumps alert Critical (#8884).</summary>
    public const int MemoryDumpBurstCount = 3;

    /// <summary>The window, in minutes, the collector counts recent dumps in (#8884). It is <c>InstanceEvents.RecentWindowMinutes</c> in the collector project, which this
    /// project does not reference, so a test holds the two equal.</summary>
    public const int MemoryDumpBurstMinutes = 10;

    /// <summary>The edge-trigger watermark row that remembers the newest start time the Instance Restarted alert fired for (#8884), so a host restart does not repeat it.</summary>
    public const string InstanceRestartedFiredMetric = "Instance Restarted fired start";

    /// <summary>The edge-trigger watermark row that remembers the newest dump time the Memory Dumps alert fired for (#8884).</summary>
    public const string MemoryDumpsFiredMetric = "Memory Dumps fired newest";

    /* The watermark is an int, so the two instants are kept as whole seconds since this base. It reaches into 2088, where Unix seconds stop at 2038. */
    private static readonly DateTime InstanceEventMarkBase = new(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    internal static int InstanceEventMark(DateTime instant) => (int)Math.Floor((instant - InstanceEventMarkBase).TotalSeconds);

    /// <summary>Per-server memory of what the instance-event checks fired for (#8884), as <see cref="InstanceEventMark"/> values.</summary>
    private sealed class InstanceEventFired
    {
        public bool Seeded;
        public int? RestartMark;
        public int? DumpMark;
    }

    /// <summary>
    /// The Instance Restarted and Memory Dumps alerts (#8884). Both are EVENTS the collectors already recorded in <c>collector_state</c>: the instance identity
    /// pair <c>wait_stats</c> and <c>cpu_utilization</c> keep (a start time that moved later, the name unchanged, is a restart), and the memory dump stamp
    /// <c>cpu_utilization</c> keeps (a newest dump time that moved later is a dump). The adapter reads the rows and says what they hold. This check decides, for
    /// both hosts alike:
    /// <list type="bullet">
    /// <item>the record must be no older than <see cref="InstanceEventFreshMinutes"/>, so a late switch-on or a host restart never fires an old event;</item>
    /// <item>it fires once per new start time and once per new newest dump time. The mark of what fired is saved through <see cref="IAlertStateStore"/>, so a host
    /// restart inside the window does not repeat it;</item>
    /// <item>a failover or rename never reaches here (the adapter does not call it a restart), and the first observation has no previous record, so it never fires.</item>
    /// </list>
    /// There is no standing condition, so no resolution and no cooldown. A muted event is still recorded as muted, like every other family. Azure SQL Database is
    /// skipped. A failed read, or a failed seed read, logs and skips the pass, and the next pass judges the same record.
    /// </summary>
    private async Task CheckInstanceEventsAsync(
        AlertServerSnapshot snapshot, string key, string serverName, int? serverId, bool suppressed, CancellationToken ct)
    {
        bool restartOn = _settings.InstanceRestartedEnabled;
        bool dumpsOn = _settings.MemoryDumpsEnabled;
        if ((!restartOn && !dumpsOn) || snapshot.IsAzureSqlDb)
        {
            return;
        }

        InstanceEventInfo info;
        var readClock = Stopwatch.StartNew();
        try
        {
            info = await _readAdapter.GetInstanceEventsAsync(key, ct);
            _checkFailures.Succeeded((key, "instance events"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "instance events", ex, "Failed to check instance restart and memory dumps for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "instance events", readClock.ElapsedMilliseconds);
            return;
        }

        var now = _utcNow();
        var fresh = TimeSpan.FromMinutes(InstanceEventFreshMinutes);
        var restartDue = restartOn && !suppressed && info.Restart is { } r0 && now - r0.ObservedAtUtc <= fresh;
        var dumpsDue = dumpsOn && !suppressed && info.MemoryDumps is { } d0 && now - d0.ObservedAtUtc <= fresh;
        if (!restartDue && !dumpsDue)
        {
            return;
        }

        /* What fired is read only when a fresh record is in hand, which is rare: an ordinary sweep reads the record and nothing else. */
        var fired = _instanceEventFired.GetOrAdd(key, _ => new InstanceEventFired());
        if (!fired.Seeded)
        {
            var seedClock = Stopwatch.StartNew();
            try
            {
                fired.RestartMark = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, InstanceRestartedFiredMetric);
                seedClock.Restart();
                fired.DumpMark = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, MemoryDumpsFiredMetric);
                fired.Seeded = true;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                LogCheckFailure(key, "instance events seed", ex, "Failed to read what the restart and memory dump alerts fired for {Server} after {ElapsedMs} ms: {Message}", serverName, seedClock.ElapsedMilliseconds, ex.Message);
                _readFailures?.RecordReadFailure(key, "instance events seed", seedClock.ElapsedMilliseconds);
                return;
            }
        }

        if (restartDue
            && info.Restart is { } restart)
        {
            var mark = InstanceEventMark(restart.NewStartTime);
            if (fired.RestartMark is not { } lastMark || mark > lastMark)
            {
                await FireInstanceRestartedAsync(key, serverName, serverId, restart, now, ct);
                fired.RestartMark = mark;
                await SaveInstanceEventMarkAsync(key, InstanceRestartedFiredMetric, mark, ct);
            }
        }

        if (dumpsDue
            && info.MemoryDumps is { } dumps)
        {
            var mark = InstanceEventMark(dumps.NewestDumpUtc);
            if (fired.DumpMark is not { } lastMark || mark > lastMark)
            {
                await FireMemoryDumpsAsync(key, serverName, serverId, dumps, now, ct);
                fired.DumpMark = mark;
                await SaveInstanceEventMarkAsync(key, MemoryDumpsFiredMetric, mark, ct);
            }
        }
    }

    /// <summary>Saves what an instance-event alert fired for. A failed save is logged and does not undo the alert: the in-memory mark still stops a repeat in this process,
    /// and a host restart inside the window is the only way the alert can then repeat.</summary>
    private async Task<bool> SaveInstanceEventMarkAsync(string key, string metric, int mark, CancellationToken ct)
    {
        try
        {
            await _stateStore.SaveEdgeTriggerWatermarkAsync(key, metric, mark);
            return true;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Could not save what the {Metric} alert fired for on {ServerKey}: {Message}", metric, key, ex.Message);
            return false;
        }
    }

    private async Task FireInstanceRestartedAsync(
        string key, string serverName, int? serverId, InstanceRestartInfo restart, DateTime now, CancellationToken ct)
    {
        const string format = "yyyy-MM-dd HH:mm:ss";
        /* #12098: a PostgreSQL restart seen against a sample written before the start time was recorded has no previous start to show. */
        string? oldStart = restart.PreviousStartTime?.ToString(format, CultureInfo.InvariantCulture);
        string newStart = restart.NewStartTime.ToString(format, CultureInfo.InvariantCulture);
        var context = new AlertContext { SeverityOverride = AlertSeverityLevel.Warning };
        context.Details.Add(new AlertDetailItem
        {
            Heading = "Instance restarted",
            Fields = new()
            {
                ("Previous Start Time", oldStart is null ? "not recorded" : oldStart + " (server clock)"),
                ("New Start Time", newStart + " (server clock)"),
            }
        });
        AlertSampleAge.Stamp(context, "instance identity", restart.ObservedAtUtc, now);
        var mute = JudgeMute(new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = InstanceRestartedMetric });
        await FireAsync(new AlertOutcome(
            key, serverName, InstanceRestartedMetric,
            oldStart is null ? $"Restarted at {newStart}, server clock" : $"Restarted at {newStart} (was up since {oldStart}), server clock",
            "Start time later than the last collection",
            context, AlertContextBuilders.ContextToDetailText(context),
            /* #9583: a state, not a measurement. Null here sent "Restarted at 2026-..." to the text scan, which stored 2026. */
            NumericCurrentValue: 0, NumericThresholdValue: 0,
            Muted: mute.Muted, Severity: AlertSeverityLevel.Warning,
            ShortMessage: oldStart is null
                ? $"Instance restarted at {newStart} (server clock)"
                : $"Instance restarted at {newStart} (server clock), was up since {oldStart}",
            Hold: mute.Hold), ct);
    }

    private async Task FireMemoryDumpsAsync(
        string key, string serverName, int? serverId, MemoryDumpInfo dumps, DateTime now, CancellationToken ct)
    {
        const string format = "yyyy-MM-dd HH:mm:ss";
        var severity = dumps.RecentCount >= MemoryDumpBurstCount ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning;
        string newest = dumps.NewestDumpUtc.ToString(format, CultureInfo.InvariantCulture) + " UTC";
        string total = dumps.TotalCount.ToString(CultureInfo.InvariantCulture);
        string recent = dumps.RecentCount.ToString(CultureInfo.InvariantCulture);
        var context = new AlertContext { SeverityOverride = severity };
        context.Details.Add(new AlertDetailItem
        {
            Heading = "Memory dumps",
            Fields = new()
            {
                ("Dump Count", total),
                ("Newest Dump Time", newest),
                ("Dumps In The Last 10 Minutes", recent),
            }
        });
        AlertSampleAge.Stamp(context, "memory dump record", dumps.ObservedAtUtc, now);
        var mute = JudgeMute(new AlertMuteContext { ServerName = serverName, ServerId = serverId, MetricName = MemoryDumpsMetric });
        await FireAsync(new AlertOutcome(
            key, serverName, MemoryDumpsMetric,
            $"{total} dumps, newest {newest}, {recent} in the last {MemoryDumpBurstMinutes} minutes",
            $"{MemoryDumpBurstCount} dumps in {MemoryDumpBurstMinutes} minutes is Critical",
            context, AlertContextBuilders.ContextToDetailText(context),
            NumericCurrentValue: dumps.RecentCount, NumericThresholdValue: MemoryDumpBurstCount,
            Muted: mute.Muted, Severity: severity,
            ShortMessage: $"New memory dump, {total} in total, newest {newest}, {recent} in the last {MemoryDumpBurstMinutes} minutes",
            Hold: mute.Hold), ct);
    }

    /// <summary>The metric name of the Severe Error alert (#8890). A webhook automation key like every metric name.</summary>
    public const string SevereErrorMetric = "Severe Error";

    /// <summary>How far back, in minutes, each pass reads the errors the system_health collector STORED (#8890). The collector runs every 5 minutes by
    /// default, so this covers several of its runs and a late one. An error stored longer ago than this is history: turning the alert on later, or starting
    /// the host, never announces an old error.</summary>
    public const int SevereErrorLookbackMinutes = 30;

    /// <summary>The most databases one message lists in its detail (#8890). The rest are named as a count; the count line still counts every error.</summary>
    public const int SevereErrorDetailDatabases = 10;

    /// <summary>The edge-trigger watermark row that remembers the newest collection time of the errors the Severe Error alert judged (#8890), so a host
    /// restart does not repeat an error. The value is an <see cref="InstanceEventMark"/>.</summary>
    public const string SevereErrorFiredMetric = "Severe Error fired newest";

    /// <summary>Per-server memory of the newest collection time the Severe Error check judged (#8890), as an <see cref="InstanceEventMark"/>.</summary>
    private sealed class SevereErrorFired
    {
        public bool Seeded;
        public int? Mark;

        /// <summary>#10179: per error number, the mark just below the collection time of a group whose every channel failed. The group stays held and the retry
        /// sends it. The saved mark never goes above the lowest of these, so a host restart before the retry reads the errors again.</summary>
        public readonly Dictionary<int, int> UnsentFloor = new();

        /// <summary>The value last written to (or read from) the state store, so a pass saves only when the value to save changed.</summary>
        public int? Saved;
    }

    /// <summary>#10179: saves <c>min(Mark, floors)</c> when it differs from what the store holds. Called at the end of every pass, so a floor that appears or
    /// clears with no new error is saved too, and a quiet pass writes nothing. A failed save leaves <see cref="SevereErrorFired.Saved"/> alone, so the next pass retries.</summary>
    private async Task SaveSevereErrorMarkIfChangedAsync(SevereErrorFired fired, string key, CancellationToken ct)
    {
        if (fired.Mark is not { } mark)
        {
            return;
        }

        var save = fired.UnsentFloor.Count > 0 ? Math.Min(mark, fired.UnsentFloor.Values.Min()) : mark;
        if (fired.Saved != save && await SaveInstanceEventMarkAsync(key, SevereErrorFiredMetric, save, ct))
        {
            fired.Saved = save;
        }
    }

    /// <summary>
    /// The Severe Error alert (#8890), off by default. The system_health session records every error of severity 20 or higher, which includes 823 and 824
    /// (severity 24), and the system_health collector stores them. This check pages on them through the normal channels, so a server with no Database Mail
    /// still hears about a corruption or a fatal error:
    /// <list type="bullet">
    /// <item>each pass reads the errors stored in the last <see cref="SevereErrorLookbackMinutes"/> and keeps the ones the collector stored after the newest
    /// collection it already judged. The mark is saved through <see cref="IAlertStateStore"/>, so a host restart does not repeat an error;</item>
    /// <item>new errors are grouped by error number: one message per number, with the count, the first and last time, the databases and the newest message
    /// text. A number inside its alert cooldown is not sent again: its errors are held, and the next message for the number carries them, or they go out on
    /// their own when the cooldown ends. Held errors live in memory only, so a host restart drops them;</item>
    /// <item>823, 824 and severity 22 or higher are Critical, the rest Warning;</item>
    /// <item>a send that reaches no channel is tried again like every other family (#10179, <see cref="AfterFire"/>): the errors stay held. Errors held for a
    /// cooldown stay held too. For both, the saved mark stays below them until a send for the number reaches a channel, so a host restart reads them again (a
    /// restart in a cooldown sends them at once, as the cooldown is in memory). The mark is saved whenever the value to save changes. A switched-off alert or
    /// a suppressed server drops the held errors and the floors, and saves the mark, so they never go out late.</item>
    /// </list>
    /// An error is an event, not a standing condition, so there is no resolution. A muted error is still recorded as muted, like every other family. Azure SQL
    /// Database is skipped. A failed read, or a failed seed read, logs and skips the pass, and the next pass reads the same window again.
    /// </summary>
    private async Task CheckSevereErrorsAsync(
        AlertServerSnapshot snapshot, string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.SevereErrorEnabled || suppressed || snapshot.IsAzureSqlDb)
        {
            /* #10179: errors held for a cooldown or a failed send do not wait out a switched-off alert. They would go out, however old, on the first pass
               after it is turned on again. Dropped, and with them the floor that kept the saved mark below them. */
            foreach (var heldKey in _heldSevereErrors.Keys.Where(k => k.ServerKey == key).ToList())
            {
                _heldSevereErrors.TryRemove(heldKey, out _);
            }

            if (_severeErrorFired.TryGetValue(key, out var off))
            {
                off.UnsentFloor.Clear();
                await SaveSevereErrorMarkIfChangedAsync(off, key, ct);
            }

            return;
        }

        List<SevereErrorEventInfo> errors;
        var readClock = Stopwatch.StartNew();
        try
        {
            errors = await _readAdapter.GetSevereErrorsAsync(key, now.AddMinutes(-SevereErrorLookbackMinutes), ct);
            _checkFailures.Succeeded((key, "severe errors"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            LogCheckFailure(key, "severe errors", ex, "Failed to check severe errors for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "severe errors", readClock.ElapsedMilliseconds);
            return;
        }

        var fresh = new List<SevereErrorEventInfo>();
        int? newMark = null;
        var fired = _severeErrorFired.GetOrAdd(key, _ => new SevereErrorFired());
        if (errors.Count > 0)
        {
            /* What was judged is read only when an error is in hand, which is rare: an ordinary sweep reads the window and nothing else. */
            if (!fired.Seeded)
            {
                var seedClock = Stopwatch.StartNew();
                try
                {
                    fired.Mark = await _stateStore.LoadEdgeTriggerWatermarkAsync(key, SevereErrorFiredMetric);
                    fired.Saved = fired.Mark;
                    fired.Seeded = true;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    LogCheckFailure(key, "severe errors seed", ex, "Failed to read what the severe error alert fired for {Server} after {ElapsedMs} ms: {Message}", serverName, seedClock.ElapsedMilliseconds, ex.Message);
                    _readFailures?.RecordReadFailure(key, "severe errors seed", seedClock.ElapsedMilliseconds);
                    return;
                }
            }

            /* The mark is the collection time: each collector run stores its batch at one time, minutes apart, while two runs can each store errors of the
               same second, so an error-time mark in whole seconds would pass over the second run's errors. */
            var lastMark = fired.Mark;
            fresh = errors.Where(e => lastMark is not { } m || InstanceEventMark(e.CollectedAtUtc) > m).ToList();
            if (fresh.Count > 0)
            {
                newMark = fresh.Max(e => InstanceEventMark(e.CollectedAtUtc));
                fired.Mark = newMark;
            }
        }

        /* The numbers to judge: those of the new errors, and those held from an earlier cooldown, which go out once it ends even with no newer error. */
        var numbers = fresh.Select(e => e.ErrorNumber)
            .Concat(_heldSevereErrors.Keys.Where(k => k.ServerKey == key).Select(k => k.ErrorNumber))
            .Distinct()
            .ToList();
        var groups = new List<(int Number, List<SevereErrorEventInfo> Errors)>();
        foreach (var number in numbers)
        {
            var group = fresh.Where(e => e.ErrorNumber == number).ToList();
            if (_heldSevereErrors.TryGetValue((key, number), out var held))
            {
                group.InsertRange(0, held);
            }

            groups.Add((number, group));
        }

        foreach (var (number, group) in groups.OrderBy(g => g.Errors.Min(e => e.EventTimeUtc)))
        {
            var cooldownKey = (key, number);
            if (_lastSevereErrorAlert.TryGetValue(cooldownKey, out var lastAlert) && now - lastAlert < alertCooldown)
            {
                /* #10179: held in memory only, so the saved mark stays below it until it is sent. A restart in the cooldown reads it again. */
                _heldSevereErrors[cooldownKey] = group;
                fired.UnsentFloor[number] = group.Min(e => InstanceEventMark(e.CollectedAtUtc)) - 1;
                continue;
            }

            var delivery = await FireSevereErrorAsync(key, serverName, serverId, number, group, now, ct);
            _lastSevereErrorAlert[cooldownKey] = now;
            AfterFire(SevereErrorMetric, _lastSevereErrorAlert, cooldownKey, now, alertCooldown, delivery);
            if (EveryChannelFailed(delivery))
            {
                /* #10179: nothing reached an operator, so the errors stay held for the retry and the saved mark stays below them. */
                _heldSevereErrors[cooldownKey] = group;
                fired.UnsentFloor[number] = group.Min(e => InstanceEventMark(e.CollectedAtUtc)) - 1;
                continue;
            }

            _heldSevereErrors.TryRemove(cooldownKey, out _);
            fired.UnsentFloor.Remove(number);
        }

        await SaveSevereErrorMarkIfChangedAsync(fired, key, ct);
    }

    private async Task<AlertDelivery?> FireSevereErrorAsync(
        string key, string serverName, int? serverId, int errorNumber, List<SevereErrorEventInfo> errors, DateTime now, CancellationToken ct)
    {
        const string format = "yyyy-MM-dd HH:mm:ss";
        var ordered = errors.OrderBy(e => e.EventTimeUtc).ToList();
        var newest = ordered[^1];
        var maxSeverity = ordered.Max(e => e.Severity);
        var severity = SevereErrorAlertRule.IsCritical(errorNumber, maxSeverity) ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning;
        var databases = ordered.Select(e => e.DatabaseName).Where(d => !string.IsNullOrEmpty(d)).Distinct(StringComparer.Ordinal).ToList();
        string number = errorNumber.ToString(CultureInfo.InvariantCulture);
        string count = ordered.Count.ToString(CultureInfo.InvariantCulture);
        string first = ordered[0].EventTimeUtc.ToString(format, CultureInfo.InvariantCulture) + " UTC";
        string last = newest.EventTimeUtc.ToString(format, CultureInfo.InvariantCulture) + " UTC";
        string message = string.IsNullOrWhiteSpace(newest.Message) ? "(no message)" : newest.Message.Trim();
        string databaseText = databases.Count == 0
            ? "(none)"
            : string.Join(", ", databases.Take(SevereErrorDetailDatabases))
                + (databases.Count > SevereErrorDetailDatabases
                    ? string.Format(CultureInfo.InvariantCulture, " (+{0} more)", databases.Count - SevereErrorDetailDatabases)
                    : "");

        var context = new AlertContext { SeverityOverride = severity };
        context.Details.Add(new AlertDetailItem
        {
            Heading = $"Error {number}",
            Fields = new()
            {
                ("Error Number", number),
                ("Severity", maxSeverity.ToString(CultureInfo.InvariantCulture)),
                ("State", newest.State?.ToString(CultureInfo.InvariantCulture) ?? ""),
                ("Count", count),
                ("First Seen", first),
                ("Last Seen", last),
                ("Databases", databaseText),
                ("Message", message),
            }
        });
        AlertSampleAge.Stamp(context, "severe error", newest.CollectedAtUtc, now);

        /* A database-scoped mute rule matches when every error of the number is in that one database. */
        var mute = JudgeMute(new AlertMuteContext
        {
            ServerName = serverName,
            ServerId = serverId,
            MetricName = SevereErrorMetric,
            DatabaseName = databases.Count == 1 && ordered.All(e => !string.IsNullOrEmpty(e.DatabaseName)) ? databases[0] : null,
        });
        return await FireAsync(new AlertOutcome(
            key, serverName, SevereErrorMetric,
            $"Error {number}, severity {maxSeverity}, {count}x, last {last}",
            $"Severity {SevereErrorAlertRule.MinimumSeverity}+ or error 823/824",
            context, AlertContextBuilders.ContextToDetailText(context),
            NumericCurrentValue: ordered.Count, NumericThresholdValue: null,
            Muted: mute.Muted, Severity: severity,
            ShortMessage: $"Error {number} (severity {maxSeverity}) {count}x, last {last}: {AlertContextBuilders.TruncateStatement(message, 200)}",
            Hold: mute.Hold), ct);
    }

    /// <summary>
    /// Forced Query Store plans the engine is currently failing to reproduce (#2157). The adapter returns
    /// only plans whose <c>force_failure_count</c> ROSE since the previous collection, so every row here is
    /// a live failure rather than accumulated history — see
    /// <see cref="IAlertReadAdapter.GetForcePlanFailuresAsync"/> for why a level would be wrong.
    ///
    /// <para>Why it deserves an alert at all: when a force fails, the query keeps running on whatever plan
    /// the optimizer picks. Nothing else in the product witnesses that — the operator's mitigation is
    /// silently not in effect, and the only trace is a counter climbing inside Query Store.</para>
    ///
    /// <para><b>Standing condition with per-plan resolution, firing once per OBSERVATION (#3579).</b> The
    /// original contract read "while a plan keeps failing it re-fires on the cooldown, mirroring the
    /// database-state family", and that is the right contract for a condition whose input is re-measured
    /// every pass. This condition's input is not: it is a stored delta between the two newest COLLECTIONS,
    /// which changes only when the collector lands a row (the query_store cadence, 5 minutes by default and
    /// ~15 on the store that found this), while the engine re-asks every ~30 s and the cooldown is 5 minutes.
    /// Cooldown shorter than cadence means the cooldown expires several times against the SAME two rows, and
    /// at pass granularity "still failing" and "no new data yet" are indistinguishable — the pre-#3579 loop
    /// took the second for the first. Measured on one production store, one plan: the raw series was
    /// 0, 0, 1 (forced AUTO), 0, 0 across five collections at 03:47 / 04:02 / 04:18 / 04:50 / 05:01, and the
    /// engine fired SIX times between the 04:18 and 04:50 collections — 04:18:53, 04:24:31, 04:30:04,
    /// 04:35:33, 04:40:49, 04:46:03, one per cooldown — every card honestly reading New 1 / Total 1, because
    /// every pass re-read the same 04:02→04:18 rise. The arithmetic was right; the repetition was the defect.
    /// The channel saw two of the six only because webhook-side throttling ate the rest.</para>
    ///
    /// <para>The contract now: <b>a plan fires once per new observation that shows a rise</b> — the engine
    /// remembers, per plan, the <see cref="ForcePlanFailureInfo.ObservedAtUtc"/> it last fired on and
    /// declines to fire the same stamp again regardless of cooldown; a newer stamp with a rise fires (a plan
    /// failing across successive collections still re-fires, each collection being a new observation), the
    /// cooldown still rate-limits those, and a plan that stops appearing announces a recovery exactly as
    /// before. The poison-wait family took the same guard for the same shape under #2704; this is that
    /// guard at plan grain. A row without a stamp falls back to the pre-#3579 cooldown-repeat rather than
    /// to silence.</para>
    /// </summary>
    private async Task CheckForcePlanFailuresAsync(
        string key, string serverName, int? serverId, DateTime now, TimeSpan alertCooldown, bool suppressed, CancellationToken ct)
    {
        if (!_settings.ForcePlanFailureEnabled)
        {
            return;
        }

        List<ForcePlanFailureInfo> failures;
        var readClock = Stopwatch.StartNew();
        try
        {
            failures = await _readAdapter.GetForcePlanFailuresAsync(key, ct);
            _checkFailures.Succeeded((key, "forced-plan failures"));
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* Log-and-skip, like every other collected read: never resolve an active plan on a failed
               fetch (that would fabricate a recovery), and never fire on absent evidence. */
            LogCheckFailure(key, "forced-plan failures", ex, "Failed to check forced-plan failures for {Server} after {ElapsedMs} ms: {Message}", serverName, readClock.ElapsedMilliseconds, ex.Message);
            _readFailures?.RecordReadFailure(key, "forced-plan failures", readClock.ElapsedMilliseconds);
            return;
        }

        var excluded = _settings.ExcludedDatabases;

        /* Per-PLAN keys are ORDINAL for the same reason the database-state family's are: the stores compare
           database names case-sensitively, so a plan must not key differently here than it does there. The
           excluded-databases list stays case-insensitive, matching how every alert treats that user list. */
        var current = new Dictionary<string, ForcePlanFailureInfo>(StringComparer.Ordinal);
        foreach (var failure in failures)
        {
            if (string.IsNullOrWhiteSpace(failure.DatabaseName) || failure.PlanId <= 0)
            {
                continue;
            }

            if (excluded.Count > 0 && PerformanceMonitor.Common.DatabaseNamePattern.MatchesAny(excluded, failure.DatabaseName))
            {
                continue;
            }

            current[ForcePlanTokens.PlanKey(failure.DatabaseName, failure.QueryId, failure.PlanId)] = failure;
        }

        var active = _activeForcePlanAlerts.GetOrAdd(key, _ => new Dictionary<string, ForcePlanActivePlan>(StringComparer.Ordinal));

        /* #7068: the first sweep of this process that finds a failing plan reads the open fire (none when it found nothing:
           a clear while the service was down left its row open). */
        AlertHistoryStanding? standing = null;
        if (current.Count > 0)
        {
            standing = await ReadFirstStandingAsync(key, ForcePlanTokens.MetricName, "Forced Plan Failing Resolved", ct);
        }
        else
        {
            NoteObservationClear(key, ForcePlanTokens.MetricName);
        }

        foreach (var (planKey, failure) in current)
        {
            if (active.TryGetValue(planKey, out var plan))
            {
                plan.LastSeen = failure;
            }
            else
            {
                plan = new ForcePlanActivePlan(failure);
                active[planKey] = plan;

                /* #7068: a plan the open fire names was announced before the restart: its observation is that fire's time and its
                   cooldown clock starts there, so only an observation made after it is news. */
                var planName = $"{failure.DatabaseName} query {failure.QueryId} plan {failure.PlanId}";
                /* Judged by the newest open row that names THIS plan (database, query and plan id each equal): its clear names it
                   too ("...: db query Q plan P no longer failing to force", the plan id ended by the words that follow it), so
                   another plan's clear, plan 22's for plan 2, leaves this one's fire open. */
                if (standing?.OpenFor(
                        fire => AlertContextSerializer.ContextJsonHasDetailFields(
                            fire.ContextJson,
                            ("Database", failure.DatabaseName),
                            ("Query ID", failure.QueryId.ToString(CultureInfo.InvariantCulture)),
                            ("Plan ID", failure.PlanId.ToString(CultureInfo.InvariantCulture))),
                        clear => clear.DetailText is { } text && text.Contains($": {planName} no longer failing to force", StringComparison.Ordinal)) is { } standingFire)
                {
                    plan.LastAlertedObservedAtUtc = standingFire.FireAtUtc;
                    plan.Paged = true;
                    _lastForcePlanAlert.TryAdd(key + "|" + planKey, standingFire.FireAtUtc);
                }
            }

            /* #3579: the observation guard. The row's stamp is the collection that produced the rise; if it
               is not NEWER than the one this plan last fired on, this pass is re-reading an observation the
               operator already has a card for, and no amount of elapsed cooldown makes it a second event.
               "Not newer" rather than "equal" so the contract reads as stated — fire once per NEW
               observation — and an older stamp (nothing produces one today; a deleted newest row or a clock
               step would) is not mistaken for news. A null on either side never matches: a stampless row
               keeps the cooldown-repeat, and a plan that has not fired yet is always eligible. */
            bool sameObservation =
                failure.ObservedAtUtc is { } observedAt
                && plan.LastAlertedObservedAtUtc is { } lastAlertedAt
                && observedAt <= lastAlertedAt;

            var cooldownKey = key + "|" + planKey;

            /* #7086: a plan pages when it fails AGAIN. All 5 field pages were automatically forced plans that failed once and
               recovered on their own. The first failure of a plan is held (a digest row, nothing sent); a second observation
               that shows a rise within 24 hours of the first (the next collection, or the same plan failing again after
               it recovered) pages. Judged once per collection. A row with no collection stamp cannot be judged and pages as
               it did before. */
            if (failure.ObservedAtUtc is { } judgedAt)
            {
                if (plan.LastJudgedObservedAtUtc is not { } judgedBefore || judgedAt > judgedBefore)
                {
                    plan.LastJudgedObservedAtUtc = judgedAt;
                    var firstFailureKey = key + "|" + planKey;
                    if (_forcePlanFirstFailure.TryGetValue(firstFailureKey, out var firstFailureAt)
                        && judgedAt > firstFailureAt && judgedAt - firstFailureAt <= ForcePlanRepeatWindow)
                    {
                        plan.IsRepeat = true;
                    }
                    else
                    {
                        plan.IsRepeat = false;
                        _forcePlanFirstFailure[firstFailureKey] = judgedAt;
                    }
                }
            }
            else
            {
                plan.IsRepeat = true;
            }

            /* An observation the plan's standing fire already covers (a restart seeded it from the open row) is neither
               held nor paged: that card is the operator's, and a second digest line for it would be noise. */
            if (!suppressed && !plan.IsRepeat && !sameObservation
                && (plan.LastHeldObservedAtUtc is not { } lastHeld || failure.ObservedAtUtc > lastHeld))
            {
                plan.LastHeldObservedAtUtc = failure.ObservedAtUtc;
                var heldReasonText = ForcePlanTokens.HumanizeReason(failure.FailureReason);
                var heldContext = new AlertContext();
                heldContext.Details.Add(new AlertDetailItem
                {
                    Heading = $"{failure.DatabaseName} query {failure.QueryId} plan {failure.PlanId}",
                    Fields = new()
                    {
                        ("Database", failure.DatabaseName),
                        ("Query ID", failure.QueryId.ToString(CultureInfo.InvariantCulture)),
                        ("Plan ID", failure.PlanId.ToString(CultureInfo.InvariantCulture)),
                        ("Forcing Type", string.IsNullOrWhiteSpace(failure.ForcingType) ? "unknown" : failure.ForcingType.Trim()),
                        ("Failure Reason", heldReasonText),
                        ("New Failures", failure.FailureDelta.ToString(CultureInfo.InvariantCulture)),
                        ("Total Failures", failure.TotalFailures.ToString(CultureInfo.InvariantCulture)),
                    }
                });
                AlertSampleAge.Stamp(heldContext, "query store", failure.ObservedAtUtc, now);

                await FireAsync(new AlertOutcome(
                    key, serverName, ForcePlanTokens.MetricName,
                    $"{failure.DatabaseName}: plan {failure.PlanId} failing to force ({heldReasonText})",
                    heldReasonText,
                    Context: heldContext, DetailText: AlertContextBuilders.ContextToDetailText(heldContext),
                    NumericCurrentValue: failure.FailureDelta, NumericThresholdValue: null,
                    Muted: _isAlertMuted(new AlertMuteContext
                    {
                        ServerName = serverName,
                        ServerId = serverId,
                        MetricName = ForcePlanTokens.MetricName,
                        DatabaseName = failure.DatabaseName
                    }),
                    Severity: ForcePlanTokens.SeverityFor(failure),
                    ShortMessage: $"{failure.DatabaseName} plan {failure.PlanId} failed to force {failure.FailureDelta}x ({heldReasonText})",
                    Hold: new AlertHold("failed once, pages if it fails again within 24 hours")), ct);
            }
            else if (!suppressed && !sameObservation && plan.IsRepeat && CooldownElapsed(_lastForcePlanAlert, cooldownKey, now, alertCooldown))
            {
                var reasonText = ForcePlanTokens.HumanizeReason(failure.FailureReason);
                var forcingText = string.IsNullOrWhiteSpace(failure.ForcingType) ? "unknown" : failure.ForcingType.Trim();
                var muteCtx = new AlertMuteContext
                {
                    ServerName = serverName,
                    ServerId = serverId,
                    MetricName = ForcePlanTokens.MetricName,
                    DatabaseName = failure.DatabaseName
                };
                var mute = JudgeMute(muteCtx);
                var priorObservedAtUtc = plan.LastAlertedObservedAtUtc; /* #4752: what a fire nobody received puts back */
                var priorPaged = plan.Paged;
                plan.Paged = true;
                _lastForcePlanAlert[cooldownKey] = now; /* stamped even when muted, like the others */
                plan.LastAlertedObservedAtUtc = failure.ObservedAtUtc; /* #3579: and so is the observation */

                /* #2109 discipline: the same facts the prose carries, as discrete fields, so a consumer
                   never has to parse the title to learn which plan this is about.
                   #3297: and the fields are now the only carrier — the detail text is their flattening, as
                   at every other engine fire site, rather than a hand-authored restatement that would
                   deliver the same facts twice on every channel. The consequence the prose stated and the
                   fields did not is a field now. */
                var context = new AlertContext();
                context.Details.Add(new AlertDetailItem
                {
                    Heading = $"{failure.DatabaseName} query {failure.QueryId} plan {failure.PlanId}",
                    Fields = new()
                    {
                        ("Database", failure.DatabaseName),
                        ("Query ID", failure.QueryId.ToString(CultureInfo.InvariantCulture)),
                        ("Plan ID", failure.PlanId.ToString(CultureInfo.InvariantCulture)),
                        ("Forcing Type", forcingText),
                        ("Failure Reason", reasonText),
                        ("New Failures", failure.FailureDelta.ToString(CultureInfo.InvariantCulture)),
                        ("Total Failures", failure.TotalFailures.ToString(CultureInfo.InvariantCulture)),
                        ("Effect", "the query is running on the optimizer's plan, not the forced one")
                    }
                });

                AlertSampleAge.Stamp(context, "query store", failure.ObservedAtUtc, now);
                var detailText = AlertContextBuilders.ContextToDetailText(context);

                var delivery = await FireAsync(new AlertOutcome(
                    key, serverName, ForcePlanTokens.MetricName,
                    $"{failure.DatabaseName}: plan {failure.PlanId} failing to force ({reasonText})",
                    reasonText,
                    Context: context, DetailText: detailText,
                    NumericCurrentValue: failure.FailureDelta, NumericThresholdValue: null,
                    Muted: mute.Muted, Hold: mute.Hold, Severity: ForcePlanTokens.SeverityFor(failure),
                    ShortMessage: $"{failure.DatabaseName} plan {failure.PlanId} failed to force {failure.FailureDelta}x ({reasonText})"), ct);
                AfterFire(ForcePlanTokens.MetricName, _lastForcePlanAlert, cooldownKey, now, alertCooldown, delivery);

                /* #4752: the observation was stamped before delivery. A fire nobody received puts back the
                   one this plan last fired on, so the retry reads the same observation as news rather than
                   as one the operator already has a card for. */
                if (EveryChannelFailed(delivery))
                {
                    plan.LastAlertedObservedAtUtc = priorObservedAtUtc;
                    plan.Paged = priorPaged;
                }
            }
        }

        /* Plans that were alerting and no longer are: the counter stopped rising, because the force was
           removed, the plan became reproducible again, or the query stopped running. All three mean "no
           longer failing", which is what the recovery says — deliberately not claiming it was fixed. */
        if (active.Count > 0)
        {
            var recovered = active.Where(p => !current.ContainsKey(p.Key)).ToList();
            foreach (var (planKey, recoveredPlan) in recovered)
            {
                var lastSeen = recoveredPlan.LastSeen;
                /* Removing the plan drops its #3579 observation memory with it, deliberately: a plan that
                   recovers and later fails again is a new episode and starts with no memory, exactly as the
                   cooldown clock beside it does. */
                active.Remove(planKey);
                _lastForcePlanAlert.TryRemove(key + "|" + planKey, out _);
                /* #7086: the first-failure memory stays (see its field); a plan only ever held has no page to resolve. */
                if (!suppressed && recoveredPlan.Paged)
                {
                    /* Named from the identity we stored when it fired, never from the internal key: an
                       operator reads this in a toast, an email and a history row. */
                    await NotifyResolutionAsync(new AlertResolution(
                        key, serverName, ForcePlanTokens.MetricName,
                        "Forced Plan Failing Resolved",
                        $"{serverName}: {lastSeen.DatabaseName} query {lastSeen.QueryId} plan {lastSeen.PlanId} no longer failing to force"), ct);
                }
            }
        }
    }

    /* ---------------- helpers ---------------- */

    /// <summary>
    /// Lite's per-check cooldown test: no prior fire, or the cooldown has elapsed.
    ///
    /// <para>Generic in the KEY type only (#2166) so a family whose cooldown is scoped by more than one thing
    /// can key it structurally instead of concatenating a string. Every existing caller is string-keyed and
    /// infers unchanged; the database-state family keys by (server, database, state), where a string key
    /// would need a delimiter no <c>sysname</c> can contain — and SQL Server permits <c>|</c>.</para>
    ///
    /// <para>#4732: a stamp AHEAD of <paramref name="now"/> (the wall clock stepped back since it was written) is
    /// replaced by <paramref name="now"/> in <paramref name="lastFired"/> and counted from there, by
    /// <see cref="LastFiredStamp.TryGet"/>, so the repeat is due one cooldown after the first check that sees the
    /// step, not the step plus the cooldown. A cooldown of zero or less still never holds.</para>
    /// </summary>
    private static bool CooldownElapsed<TKey>(
        ConcurrentDictionary<TKey, DateTime> lastFired, TKey key, DateTime now, TimeSpan cooldown)
        where TKey : notnull =>
        !LastFiredStamp.TryGet(lastFired, key, now, out var last) || now - last >= cooldown;

    /// <summary>
    /// The tier a "Deadlocks Detected" fire wears (#3653, A8e): Critical when the window's deadlock RATE
    /// reaches the deadlock health band's Critical tier, Warning otherwise. The band's own classifier,
    /// over the engine's own window — <see cref="RollingCountWindowHours"/> is one hour, so the count IS
    /// the hourly rate and the band's one-hour minimum window is met — and the same store-tunable pair the
    /// fleet card and calendar band on (<see cref="IAlertEngineSettings.DeadlockRateThresholds"/>). The
    /// band's Healthy and Warning both map to Warning here: the count knob already decided this fire was
    /// asked for, and a delivered alert is never rendered as nothing. Its Unknown arm is unreachable on a
    /// non-null count over a window at the minimum, and would map to Warning too.
    /// </summary>
    public static AlertSeverityLevel GradeDeadlockFire(int deadlockCount, DeadlockRateThresholds tiers) =>
        ServerHealthClassifier.DeadlockSeverity(deadlockCount, TimeSpan.FromHours(RollingCountWindowHours), tiers)
            == HealthSeverity.Critical
            ? AlertSeverityLevel.Critical
            : AlertSeverityLevel.Warning;

    /// <summary>
    /// The tier a "High CPU" fire wears (#3653, A8e): Critical at the CPU health band's Critical bar
    /// (<see cref="ServerHealthThresholds.CpuCriticalPercent"/>, 95% of a fixed host), Warning otherwise.
    ///
    /// <para><b>Which bar, and what its lineage is.</b> The product has two CPU ladders: the analysis
    /// scorer's <c>CPU_SQL_PERCENT</c> pair (75, 95), a scoring formula with no stated measurement, and the
    /// health band's (80, 95), the ONE ladder the fleet card, <c>get_fleet_overview</c>, <c>/api/fleet</c>
    /// and the Performance Calendar's high-CPU day count all band on, pinned across both SKUs by #3539 A2 so
    /// "high CPU" means one thing on the card and the day cell. Neither pair is a fleet percentile the way the
    /// deadlock tiers are (#3368) — the band's own doc states its cutoffs against a quantity, not a
    /// distribution — so this is not a claim that 95% is measured; it is the claim that the alert row and
    /// the card must not disagree about the colour of the same minute. Before #3653 a 100% fire rendered the
    /// same amber as an 80% one while the card beside it was red. If a measured CPU Critical bar is ever
    /// established, the band's constant is where it lands, and this follows it.</para>
    ///
    /// <para>The quantity is the engine's <c>alertCpuValue</c> — SQL Server's ring-buffer percent of a FIXED
    /// host (this arm never sees a PostgreSQL target: the PI/ACU reading is banded by the Darling host's own
    /// CPU arm, and <c>cpu_utilization</c> has no row for one). The operator's <c>CpuThresholdPercent</c>
    /// still decides WHETHER it fires — an operator who set 97 sees every fire Critical, which is a coherent
    /// reading of a threshold above the Critical bar, the same way the deadlock record's Critical tier is
    /// not floored at its Warning tier.</para>
    /// </summary>
    public static AlertSeverityLevel GradeCpuFire(double cpuPercent) =>
        cpuPercent >= ServerHealthThresholds.CpuCriticalPercent
            ? AlertSeverityLevel.Critical
            : AlertSeverityLevel.Warning;

    /// <summary>
    /// Delivers one fired alert AND logs it (#1681). Every family routes through here rather than calling
    /// the deliverer directly, so a tenth family cannot be added that silently skips the log — which is
    /// exactly how the nine below ended up firing silently while their RESOLUTIONS were logged, leaving an
    /// operator's log showing "… Cleared" with nothing before it.
    ///
    /// <para>Logged at Warning: a fired alert is by definition something wrong on a monitored server, and it
    /// has to stand out from the Information-level resolution it will eventually pair with. The wording comes
    /// from the shared <see cref="AlertFiringLog"/> so the engine, Darling's self-alerts and Lite's direct
    /// senders all read identically.</para>
    ///
    /// <para>The log happens BEFORE delivery on purpose. Delivery does I/O (SMTP, webhooks, a history-row
    /// write) and swallows its own failures, so logging afterwards would lose the record of an alert whose
    /// delivery hung or failed — and that alert is precisely the one an operator later goes looking for.</para>
    ///
    /// <para>Returns what the channels did (#4752): the deliverer's <see cref="IAlertDeliverer.DeliverAndReportAsync"/>
    /// answer, so a family can tell "every channel failed" from "delivered" and retry the first
    /// (<see cref="AfterFire"/>). Delivery itself is unchanged. A per-event split reports the one delivery
    /// <see cref="FailedSendBackoff.ReportForSplit"/> picks (#4822). <c>null</c> — a split in which no send was
    /// attempted, a throw outside the channels — is "unreported" and reads as delivered.</para>
    /// </summary>
    private async Task<AlertDelivery?> FireAsync(AlertOutcome outcome, CancellationToken ct)
    {
        /* #5320 (part of #4348): the statement filter runs on every fire, before the log line and before any
           deliverer sees the outcome. Mute rules were evaluated by the family on the RAW text and arrive as
           outcome.Muted, so a rule keyed on a statement still matches; only what leaves the process (the log,
           the channels, the history row) is filtered. Both deliverers re-derive their text from the context, so
           the context is rewritten, not just DetailText. */
        /* #5484: when the start-up warm-up is still running, wait for it here, asynchronously (Lite fires from its UI
           thread), so the filter's own blocking wait finds the warm-up done or the 3 s deadline passed. */
        await SensitiveStatements.WhenWarmAsync();
        outcome = AlertStatementFilter.MarkJudged(AlertStatementFilter.Apply(outcome));

        /* #10047: a recovery name is logged at Information as RESOLVED, every other firing at Warning as before. */
        var entry = AlertFiringLine.For(
            outcome.ServerName,
            outcome.MetricName,
            outcome.Severity?.ToString() ?? "Warning",
            outcome.ShortMessage,
            outcome.Muted,
            outcome.Hold is not null,
            recoveryMessage: outcome.ShortMessage ?? outcome.DetailText);
        if (entry.IsRecovery)
        {
            _logger?.LogInformation("{Line}", entry.Line);
        }
        else
        {
            _logger?.LogWarning("{Line}", entry.Line);
        }

        return await _deliverer.DeliverAndReportAsync(outcome, ct);
    }

    /// <summary>
    /// True when the send was attempted and NOTHING reached an operator (#4752). The rule lives in
    /// <see cref="FailedSendBackoff.EveryChannelFailed"/>, so the engine's fire sites and every other caller of
    /// that class read a delivery the same way; this is its short name here.
    /// </summary>
    private static bool EveryChannelFailed(AlertDelivery? delivery) =>
        FailedSendBackoff.EveryChannelFailed(delivery);

    /// <summary>
    /// How long to wait before the alert whose <paramref name="consecutiveFailures"/>-th consecutive send
    /// failed is tried again (#4752): a minute, doubling with each further failure (1, 2, 4, 8 ... minutes),
    /// never longer than the family's own <paramref name="cooldown"/> — the wait a failed alert used to get
    /// in every case. The exponent is bounded so a channel that stays down for days cannot overflow the
    /// arithmetic.
    /// </summary>
    public static TimeSpan ChannelFailureRetryDelay(int consecutiveFailures, TimeSpan cooldown)
    {
        var exponent = Math.Clamp(consecutiveFailures - 1, 0, 20);
        var delay = TimeSpan.FromMinutes(1L << exponent);
        return delay < cooldown ? delay : (cooldown < TimeSpan.Zero ? TimeSpan.Zero : cooldown);
    }

    /// <summary>
    /// The cooldown gate of a family that lets a Warning-to-Critical escalation (#5715) skip the cooldown, written
    /// once for every such site. An escalation opens the gate at once only while the family and key have NO open
    /// failure streak in <c>_failedSends</c>. While a streak is open (the escalation's last send reached no
    /// channel, #4752), the gate waits for <see cref="CooldownElapsed"/>: <see cref="AfterFire"/> back-dated the
    /// stamp, so that is the retry delay (1, 2, 4, 8 ... minutes). Without this, <c>Restore</c> keeps the next
    /// evaluation an escalation and a Critical retried at every evaluation while every channel was down. The fire
    /// that goes after the wait still carries <c>EscalationBypassesCooldown</c>, so the email and webhook cooldowns
    /// let it through. <paramref name="family"/> is the string the site passes to <see cref="AfterFire"/>.
    /// </summary>
    private bool EscalationOpensGate<TKey>(
        string family, TKey key, bool escalation, ConcurrentDictionary<TKey, DateTime> stamps, DateTime now,
        TimeSpan cooldown)
        where TKey : notnull
    {
        if (escalation
            && !_failedSends.HasOpenStreak(family, Convert.ToString(key, CultureInfo.InvariantCulture) ?? string.Empty, now))
        {
            return true;
        }

        return CooldownElapsed(stamps, key, now, cooldown);
    }

    /// <summary>
    /// Runs after a family's fire (#4752), and every fire site in this engine calls it. The families stamp
    /// their cooldown BEFORE delivery, so an alert whose every channel failed (an HTTP 429 or 5xx, a timeout,
    /// an unreachable mail server) used to be silent for the whole cooldown. When <see cref="EveryChannelFailed"/>,
    /// this counts the failure in <c>_failedSends</c> and back-dates the stamp so the cooldown opens again after
    /// <see cref="ChannelFailureRetryDelay"/>: <c>CooldownElapsed</c> is <c>now - last &gt;= cooldown</c>, so
    /// <c>last = now - cooldown + delay</c> opens exactly <c>delay</c> after this fire. The next sweep that still
    /// sees the condition fires it again. Any other result — delivered, muted, unreported — ends the failure
    /// streak.
    /// </summary>
    private void AfterFire<TKey>(
        string family, ConcurrentDictionary<TKey, DateTime> stamps, TKey key, DateTime now,
        TimeSpan cooldown, AlertDelivery? delivery)
        where TKey : notnull
    {
        /* Families with a second "already reported" marker (a count watermark, a collection time, a
           last-alerted level, a saved watermark) put it back at their own call site: this method only
           knows the cooldown. */
        var streakKey = Convert.ToString(key, CultureInfo.InvariantCulture) ?? string.Empty;
        if (!EveryChannelFailed(delivery))
        {
            _failedSends.RecordDelivered(family, streakKey);
            return;
        }

        var delay = _failedSends.RecordFailure(family, streakKey, now, cooldown, out var failures);
        stamps[key] = now - cooldown + delay;
        _logger?.LogInformation(
            "Every channel failed for {Family} on {Key} (failure {Failures}); trying again in {Delay}",
            family, streakKey, failures, delay);
    }

    /// <summary>
    /// Puts a worsening gate's last-alerted level back to what it was before a fire (#4752): the prior
    /// level when there was one, no entry when the failed fire was the first.
    /// </summary>
    private static void RestoreAlertedLevel(ConcurrentDictionary<string, double> levels, string key, double? prior)
    {
        if (prior is { } level)
        {
            levels[key] = level;
        }
        else
        {
            levels.TryRemove(key, out _);
        }
    }

    /// <summary>
    /// Reports a condition-recovered transition to the optional host callback. Callback failures
    /// are logged and swallowed — a broken toast/log hook must not abort the sweep.
    /// </summary>
    private async Task NotifyResolutionAsync(AlertResolution resolution, CancellationToken ct)
    {
        if (_resolutionCallback is null)
        {
            return;
        }

        try
        {
            await _resolutionCallback(resolution, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* NOT counted by #3013's swallowed-read counter: this is the DELIVERY path, not a condition read.
               A failed delivery is a different fact with a different remedy, and #3013 deliberately left
               alerting on the alerting out of scope as its own decision. */
            _logger?.LogError(ex, "Alert resolution callback failed for {Server} / {Metric}: {Message}",
                resolution.ServerName, resolution.MetricName, ex.Message);
        }
    }
}
